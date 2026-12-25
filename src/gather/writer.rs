use backon::{ExponentialBuilder, Retryable};
use base64::{Engine as _, prelude::BASE64_STANDARD};
use flate2::{Compression, write::GzEncoder};
use snafu::{FromString, ResultExt, Whatever, whatever};

use chrono::Utc;
use futures::{
    StreamExt as _, TryStreamExt as _,
    future::{self},
    stream, try_join,
};
use json_patch::diff;
use k8s_openapi::serde_json;
use oci_client::{
    Client, Reference,
    client::{ClientConfig, Config},
    errors::OciDistributionError,
    manifest::{
        IMAGE_LAYER_MEDIA_TYPE, OCI_IMAGE_MEDIA_TYPE, OciDescriptor, OciImageManifest, OciManifest,
    },
    secrets::RegistryAuth,
};
use serde::{Deserialize, Serialize};
use sha2::Digest as _;
use std::{
    borrow::Cow,
    collections::BTreeMap,
    ffi::OsStr,
    fmt::Display,
    fs::{DirBuilder, File},
    io::{Read as _, Write as _},
    ops::Deref,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tar::{Builder, Header};
use tokio::sync::Mutex;
use tokio_util::bytes;
use tracing::{debug, info, instrument};
use walkdir::WalkDir;
use zip::{ZipWriter, result::ZipError, write::SimpleFileOptions};

use crate::cli::DEFAULT_OCI_BUFFER_SIZE;
use crate::gather::{
    json_resource::ReadState,
    reader::{ArchiveReader, Reader},
    storage::Storage,
};
use crate::scanners::interface::Extension;

use super::representation::{ArchivePath, Representation};

#[derive(Clone, Deserialize)]
pub struct ArchiveSearch(PathBuf);

impl ArchiveSearch {
    #[must_use]
    pub fn path(&self) -> PathBuf {
        self.0.clone()
    }
}

impl Default for ArchiveSearch {
    fn default() -> Self {
        Self("crust-gather".into())
    }
}

impl From<ArchiveSearch> for PathBuf {
    fn from(val: ArchiveSearch) -> Self {
        val.0
    }
}

impl Display for ArchiveSearch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0.display())
    }
}

impl From<&str> for ArchiveSearch {
    fn from(value: &str) -> Self {
        Self(PathBuf::from(value))
    }
}

impl From<ArchiveSearch> for Vec<Archive> {
    fn from(value: ArchiveSearch) -> Self {
        WalkDir::new(value.0)
            .max_depth(5)
            .same_file_system(true)
            .into_iter()
            .filter_map(Result::ok)
            .filter(|f| f.file_name() == "version.yaml")
            .map(|f| {
                f.path()
                    .parent()
                    .unwrap_or(PathBuf::from("snapshot").as_path())
                    .to_path_buf()
            })
            .map(Into::into)
            .collect()
    }
}

#[derive(Clone, Deserialize)]
pub struct Archive(PathBuf);

/// Creates a new Archive instance with the given path.
impl Archive {
    #[must_use]
    pub const fn new(path: PathBuf) -> Self {
        Self(path)
    }

    #[must_use]
    pub fn path(&self) -> PathBuf {
        self.0.clone()
    }

    #[must_use]
    pub fn name(&self) -> &OsStr {
        self.0
            .components()
            .next_back()
            .map_or(OsStr::new("snapshot"), std::path::Component::as_os_str)
    }

    #[must_use]
    pub fn join(&self, path: ArchivePath) -> PathBuf {
        match path {
            ArchivePath::Empty => self.path(),
            ArchivePath::Cluster(path) => self.path().join(path),
            ArchivePath::Namespaced(path) => self.path().join(path),
            ArchivePath::NamespacedList(path) => self.path().join(path),
            ArchivePath::ClusterList(path) => self.path().join(path),
            ArchivePath::Logs(path) => self.path().join(path),
            ArchivePath::Custom(path) => self.path().join(path),
        }
    }
}

impl Default for Archive {
    fn default() -> Self {
        Self("crust-gather".into())
    }
}

impl From<Archive> for PathBuf {
    fn from(val: Archive) -> Self {
        val.0
    }
}

impl From<PathBuf> for Archive {
    fn from(val: PathBuf) -> Self {
        Self(val)
    }
}

impl Display for Archive {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0.display())
    }
}

impl From<&str> for Archive {
    fn from(value: &str) -> Self {
        Self(PathBuf::from(value))
    }
}

#[derive(Clone, Default, Deserialize)]
/// The Encoding enum represents the supported archive encoding formats.
/// - Path indicates no encoding.
/// - Gzip indicates gzip compression should be used.
/// - Zip indicates zip compression should be used.
pub enum Encoding {
    #[default]
    Path,
    Gzip,
    Zip,
    Oci(Reference),
}

impl From<&str> for Encoding {
    fn from(value: &str) -> Self {
        match value {
            "zip" => Self::Zip,
            "gzip" => Self::Gzip,
            _ => Self::Path,
        }
    }
}

/// The Writer enum represents the different archive writer implementations.
///
/// Gzip uses the gzip compression format.
/// Zip uses the zip compression format.
/// Oci uses the remote image reference as a destination.
pub enum Writer {
    Path(Archive),
    Gzip(Archive, Box<Builder<GzEncoder<File>>>),
    Zip(Archive, Box<ZipWriter<File>>),
    Oci(OCIState),
}

// OCIState holds current OCI writer destination state
pub struct OCIState {
    archive: Archive,
    client: Client,
    config: ManifestConfig,
    image_ref: Box<Reference>,
    auth: RegistryAuth,
    buffer_size: usize,
}

// JsonPath contains a full path in the json file in archive
// and a range of bytes to extract json from a list
#[derive(Serialize, Deserialize)]
pub struct JsonPath {
    pub path: PathBuf,
    pub from: usize,
    pub to: usize,
}

#[derive(Serialize, Deserialize, Default, Clone)]
pub struct ManifestConfig {
    #[serde(default)]
    pub compressed: bool,
    /// True when the collection deadline elapsed before every scanner finished.
    #[serde(default)]
    pub truncated: bool,
    #[serde(default)]
    pub extension: Extension,
}

impl ManifestConfig {
    pub fn extension(&self) -> Extension {
        self.extension
    }
}

impl From<Writer> for Arc<Mutex<Writer>> {
    fn from(val: Writer) -> Self {
        Self::new(Mutex::new(val))
    }
}

impl Writer {
    /// Records that the collection deadline cut this archive short. A reader can
    /// then tell a partial archive from a complete one.
    pub fn mark_truncated(&mut self) {
        if let Self::Oci(state) = self {
            state.config.truncated = true;
        }
    }

    /// Finish zip archive
    pub fn finish_zip(self) -> Result<(), Whatever> {
        let Self::Zip(_, builder) = self else {
            return Ok(());
        };

        builder.finish().whatever_context("failed to finish zip")?;
        Ok(())
    }

    /// Finish gzip archive
    pub fn finish_gzip(&mut self) -> Result<(), Whatever> {
        let Self::Gzip(_, builder) = self else {
            return Ok(());
        };

        builder.finish().whatever_context("failed to finish gzip")
    }

    /// Finish writing the archive, finalizing any compression and flushing buffers.
    pub async fn finish_oci(&self) -> Result<(), Whatever> {
        if let Self::Oci(ocistate) = self {
            return ocistate.publish_image().await;
        }

        Ok(())
    }

    /// Adds a representation data to the archive under the representation path
    #[instrument(skip_all, fields(repr = repr.path().to_string()))]
    pub async fn store(&mut self, repr: &Representation) -> Result<(), Whatever> {
        tracing::debug!("Writing...");

        let archive_path: String = repr
            .path()
            .try_into()
            .whatever_context("failed to convert path")?;
        let data = repr.data();

        match self {
            Self::Path(Archive(archive))
            | Self::Oci(OCIState {
                archive: Archive(archive),
                ..
            }) => {
                let file = archive.join(archive_path);
                if !file.exists() {
                    DirBuilder::new()
                        .recursive(true)
                        .create(file.parent().unwrap())
                        .whatever_context("failed to create directory")?;
                    let mut file = File::create(file).whatever_context("failed to create file")?;
                    file.write_all(data.as_bytes())
                        .whatever_context("failed to write data")?;
                }
            }
            Self::Gzip(Archive(archive), builder) => {
                let mut header = Header::new_gnu();
                let size = data.len();
                header.set_size(size.try_into().whatever_context("failed to convert size")?);
                header.set_cksum();
                header.set_mode(0o644);

                let root_prefix = archive.file_stem().unwrap();
                let file = PathBuf::from(root_prefix).join(archive_path);
                builder
                    .append_data(&mut header, file, data.as_bytes())
                    .whatever_context("failed to append data")?;
            }
            Self::Zip(Archive(archive), writer) => {
                let path = repr.path();
                let path = path.parent().unwrap().to_str().unwrap();
                writer
                    .add_directory(path, SimpleFileOptions::default())
                    .or_else(|err| match err {
                        ZipError::InvalidArchive(Cow::Borrowed("Duplicate filename")) => Ok(()),
                        other => Err(other),
                    })
                    .whatever_context("failed to add directory")?;

                let root_prefix = archive.file_stem().unwrap();
                let file = PathBuf::from(root_prefix).join(archive_path);
                let file = file.to_str().unwrap();
                writer
                    .start_file(file, SimpleFileOptions::default())
                    .or_else(|err| match err {
                        ZipError::InvalidArchive(Cow::Borrowed("Duplicate filename")) => Ok(()),
                        other => Err(other),
                    })
                    .whatever_context("failed to start file")?;
                writer
                    .write_all(data.as_bytes())
                    .whatever_context("failed to write data")?;
            }
        }
        Ok(())
    }

    /// Adds a representation data to the archive under the representation path
    #[instrument(skip_all, fields(repr = repr.path().to_string()))]
    pub async fn sync(&mut self, repr: &Representation) -> Result<(), Whatever> {
        tracing::debug!("Writing...");

        let archive_path: String = repr.path().try_into()?;

        match self {
            Self::Path(archive) => {
                let file_path = archive.0.join(archive_path);

                // generate diff and write
                let original = Reader::new(
                    ArchiveReader::new(
                        Arc::new(archive.clone()),
                        Arc::new(Storage::FS),
                        DEFAULT_OCI_BUFFER_SIZE,
                        false,
                    )
                    .await,
                    Utc::now(),
                )
                .await?
                .read(file_path.clone(), ReadState::TableView)
                .await?;
                let updated = serde_saphyr::from_str(repr.data())
                    .whatever_context("failed to deserialize")?;
                let patch = &diff(&original.json, &updated);
                if !patch.deref().is_empty() {
                    let mut patches = File::options()
                        .create(true)
                        .append(true)
                        .open(file_path.with_extension("patch"))
                        .whatever_context("failed to open patch file")?;
                    serde_json::to_writer(
                        patches
                            .try_clone()
                            .whatever_context("failed to clone patches")?,
                        patch,
                    )
                    .whatever_context("failed to write patch")?;
                    patches
                        .write_all(b"\n")
                        .whatever_context("failed to write newline")?;
                }
                self.store(repr).await?;
            }
            Self::Gzip(Archive(_archive), _builder) => {
                unimplemented!();
            }
            Self::Zip(Archive(_archive), _writer) => {
                unimplemented!();
            }
            Self::Oci(..) => {
                unimplemented!();
            }
        }
        Ok(())
    }

    /// Creates a new `Writer` for the given `Archive` and `Encoding`.
    pub async fn new(
        archive: &Archive,
        encoding: &Encoding,
        client_config: Option<ClientConfig>,
        auth: Option<RegistryAuth>,
        buffer_size: usize,
    ) -> Result<Self, Whatever> {
        let buffer_size = buffer_size.max(1);
        match archive.0.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => {
                DirBuilder::new()
                    .recursive(true)
                    .create(parent)
                    .whatever_context("failed to create directory")?;
            }
            Some(_) | None => (),
        }

        Ok(match encoding {
            Encoding::Path => Self::Path(archive.clone()),
            Encoding::Gzip => Self::Gzip(
                archive.clone(),
                Box::new(Builder::new(GzEncoder::new(
                    File::create(archive.0.with_extension("tar.gz"))
                        .whatever_context("failed to create file")?,
                    Compression::default(),
                ))),
            ),
            Encoding::Zip => Self::Zip(
                archive.clone(),
                Box::new(ZipWriter::new(
                    File::create(archive.0.with_extension("zip"))
                        .whatever_context("failed to create file")?,
                )),
            ),
            Encoding::Oci(image_ref) => Self::Oci(OCIState {
                archive: archive.clone(),
                client: Client::new(client_config.unwrap_or_default()),
                config: ManifestConfig {
                    compressed: true,
                    truncated: false,
                    extension: Extension::Json,
                },
                image_ref: image_ref.clone().into(),
                auth: auth.unwrap_or(RegistryAuth::Anonymous),
                buffer_size,
            }),
        })
    }

    pub fn extension(&self) -> Extension {
        match self {
            Writer::Path(_) => Extension::Yaml,
            Writer::Gzip(..) => Extension::Yaml,
            Writer::Zip(..) => Extension::Yaml,
            Writer::Oci(_) => Extension::Json,
        }
    }
}

impl OCIState {
    #[instrument(skip_all, err)]
    async fn publish_image(&self) -> Result<(), Whatever> {
        info!("Pushing image: {:?}", self.image_ref);
        self.client
            .store_auth_if_needed(self.image_ref.resolve_registry(), &self.auth)
            .await;

        let config = Config::new(
            serde_json::to_vec(&self.config).whatever_context("failed to serialize config")?,
            OCI_IMAGE_MEDIA_TYPE.to_string(),
            None,
        );
        let pattern = format!(
            "{}/**/*",
            self.archive
                .path()
                .to_str()
                .ok_or(Whatever::without_source(
                    "archive path is not convertable to string".to_string()
                ))?,
        );

        // Pushing an empty archive replaces whatever the tag already holds with
        // nothing. This glob short circuits on the first file, so it stays cheap.
        if !glob::glob(&pattern)
            .whatever_context("failed to glob paths")?
            .filter_map(Result::ok)
            .any(|path| path.is_file())
        {
            whatever!("collected nothing, refusing to push an empty archive");
        }

        let paths = glob::glob(&pattern).whatever_context("failed to glob paths")?;

        let resource_paths = Arc::new(Mutex::new(BTreeMap::default()));
        let non_resource_paths: Vec<PathBuf> = stream::iter(paths.into_iter())
            .filter_map(|path| self.prepare_resource_layer(path, resource_paths.clone()))
            .collect()
            .await;

        // Upload layers
        let layers = Arc::new(Mutex::new(vec![]));
        let raw_layers = stream::iter(non_resource_paths.into_iter())
            .map(|path| self.push_oci_archive_layer(path, layers.clone()))
            .buffer_unordered(self.buffer_size)
            .try_for_each(future::ok::<(), Whatever>);

        let resource_layer_entries = { resource_paths.lock().await.clone() };
        let resources = stream::iter(resource_layer_entries)
            .filter_map(|(p, jsons)| {
                future::ready(
                    Self::combined_oci_archive_layer(&jsons)
                        .ok()
                        .map(|data| (format!("{p}.{}", self.config.extension()), data)),
                )
            })
            .map(|(p, data)| self.push_oci_layer(p, data, layers.clone()))
            .buffer_unordered(self.buffer_size)
            .try_for_each(future::ok::<(), Whatever>);

        let jsons = Self::prepare_index(resource_paths.lock().await.values().cloned().collect())?;
        let jsons = serde_saphyr::to_string(&jsons)
            .whatever_context("unable to collect json index file")?;

        let index_layer = self.push_oci_layer("index.yaml".to_string(), jsons, layers.clone());

        try_join!(resources, raw_layers, index_layer)
            .whatever_context("failed to upload OCI layers")?;

        info!("Pushing config: {}", self.image_ref);
        let (digest, size) = self.push_blob(config.data).await?;

        let mut manifest = OciImageManifest::default();
        manifest.config.media_type = config.media_type.clone();
        manifest.layers = layers.lock().await.clone();
        manifest.layers.sort_by(|a, b| a.digest.cmp(&b.digest));
        manifest.config.digest = digest;
        manifest.config.size = size.try_into().whatever_context("failed to convert size")?;

        info!("Pushing manifest: {}", self.image_ref);
        let manifest = manifest.into();
        self.push_manifest(&manifest).await
    }

    async fn push_manifest(&self, manifest: &OciManifest) -> Result<(), Whatever> {
        let push = || self.client.push_manifest(&self.image_ref, manifest);
        push.retry(
            ExponentialBuilder::default()
                .with_max_times(20)
                .with_max_delay(Duration::from_secs(10))
                .with_jitter(),
        )
        .when(|e| matches!(e, OciDistributionError::ServerError { code, .. } if *code == 429 ))
        .await
        .whatever_context("failed to push manifest")?;

        Ok(())
    }

    async fn push_blob(
        &self,
        data: impl Into<bytes::Bytes> + Clone,
    ) -> Result<(String, usize), Whatever> {
        let mut enc = GzEncoder::new(vec![], Compression::best());
        enc.write_all(&data.into())
            .whatever_context("failed to write compressed data")?;
        let data = BASE64_STANDARD.encode(
            enc.finish()
                .whatever_context("failed to finish compression")?,
        );

        let digest = format!("sha256:{}", hex::encode(sha2::Sha256::digest(&data)));
        let push = || {
            let data = data.clone();
            self.client.push_blob(&self.image_ref, data, &digest)
        };
        push.retry(
            ExponentialBuilder::default()
                .with_max_times(20)
                .with_max_delay(Duration::from_secs(10))
                .with_jitter(),
        )
        .when(|e| matches!(e, OciDistributionError::ServerError { code, .. } if *code == 429 ))
        .await
        .whatever_context("failed to push blob")?;

        Ok((digest, data.len()))
    }

    fn prepare_index(jsons: Vec<Vec<PathBuf>>) -> Result<Vec<JsonPath>, Whatever> {
        let mut list = vec![];
        for json_list in jsons {
            let mut index = 1;
            for json in json_list {
                let path = json.to_string_lossy();
                let mut file = File::open(&json)
                    .with_whatever_context(|_| format!("failed to open file {path}"))?;
                list.push(JsonPath {
                    path: json,
                    from: index,
                    to: {
                        let mut data = vec![];
                        file.read_to_end(&mut data)
                            .whatever_context("failed to read file")?;
                        index += data.len();
                        index
                    },
                });
                index += 1;
            }
        }

        Ok(list)
    }

    async fn prepare_resource_layer(
        &self,
        path: glob::GlobResult,
        resource_layers: Arc<Mutex<BTreeMap<String, Vec<PathBuf>>>>,
    ) -> Option<PathBuf> {
        let path = path.ok()?;

        if path.is_dir() {
            return Some(path);
        }

        let Some(parent) = path.parent() else {
            return Some(path);
        };

        let Some(ext) = path.extension() else {
            return Some(path);
        };

        if (ext != "yaml" && ext != "json") || path.parent() == Some(self.archive.path().as_path())
        {
            return Some(path);
        }

        let parent = parent.to_str()?;

        debug!("Inserting path {:?} with parent {:?}", path, parent);
        resource_layers
            .lock()
            .await
            .entry(parent.to_string())
            .or_default()
            .push(path);

        None
    }

    async fn push_oci_layer(
        &self,
        archive_path: String,
        mut data: String,
        layers: Arc<Mutex<Vec<OciDescriptor>>>,
    ) -> Result<(), Whatever> {
        if data.is_empty() {
            // That could only happen for empty logs, so we publish an empty json instead
            // as ghcr doesn't allow empty layers
            data = "{}".to_string();
        }

        info!("Pushing layer: {:?}", archive_path);
        let (digest, size) = self.push_blob(data).await?;
        {
            layers.lock().await.push(OciDescriptor {
                artifact_type: None,
                urls: None,
                media_type: IMAGE_LAYER_MEDIA_TYPE.to_string(),
                digest,
                size: size.try_into().whatever_context("failed to convert size")?,
                annotations: Some(
                    [(
                        "org.opencontainers.image.title".to_string(),
                        archive_path.clone(),
                    )]
                    .into(),
                ),
            });
        }

        Ok(())
    }

    #[instrument(skip_all, err)]
    fn combined_oci_archive_layer(jsons: &Vec<PathBuf>) -> Result<String, Whatever> {
        let mut files: Vec<serde_json::Value> = vec![];
        for json in jsons {
            let path = json.to_string_lossy();
            let file = File::open(json)
                .with_whatever_context(|_| format!("failed to open file {path}"))?;
            files.push(
                serde_json::from_reader(file)
                    .with_whatever_context(|_| format!("failed to read file {path}"))?,
            );
        }

        let data = serde_json::to_string(&files)
            .whatever_context("failed to serialize a list of jsons")?;
        Ok(data)
    }

    async fn push_oci_archive_layer(
        &self,
        path: PathBuf,
        layers: Arc<Mutex<Vec<OciDescriptor>>>,
    ) -> Result<(), Whatever> {
        if path.is_dir() {
            return Ok(());
        }
        let archive_path = path.clone();
        let archive_path = archive_path.to_str().ok_or(Whatever::without_source(
            "file path is not convertable to string".to_string(),
        ))?;
        let mut file = File::open(path)
            .with_whatever_context(|_| format!("failed to open file {archive_path}"))?;
        let mut data = String::new();
        File::read_to_string(&mut file, &mut data)
            .with_whatever_context(|_| format!("failed to read file {archive_path}"))?;

        self.push_oci_layer(archive_path.to_string(), data, layers)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::{
        env,
        fs::{self},
        io::Read as _,
    };

    use tempfile::TempDir;

    use crate::{
        cli::DEFAULT_OCI_BUFFER_SIZE,
        gather::{config::Secrets, representation::ArchivePath, writer::Representation},
    };

    use super::{Archive, Encoding, Writer};

    #[tokio::test]
    async fn test_new_gzip() {
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let archive = tmp_dir.path().join("test.tar.gz");
        let archive = Archive::new(archive);
        let result = Writer::new(
            &archive,
            &Encoding::Gzip,
            None,
            None,
            DEFAULT_OCI_BUFFER_SIZE,
        );

        assert!(result.await.is_ok());
    }

    #[tokio::test]
    async fn test_new_zip() {
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let archive = tmp_dir.path().join("test.zip");
        let archive = Archive::new(archive);
        let result = Writer::new(
            &archive,
            &Encoding::Zip,
            None,
            None,
            DEFAULT_OCI_BUFFER_SIZE,
        );

        assert!(result.await.is_ok());
    }

    #[tokio::test]
    async fn test_add_gzip() {
        use crate::gather::representation::ArchivePath;

        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let archive = tmp_dir.path().join("test");
        let mut writer = Writer::new(
            &Archive::new(archive.clone()),
            &Encoding::Gzip,
            None,
            None,
            DEFAULT_OCI_BUFFER_SIZE,
        )
        .await
        .unwrap();

        let repr = Representation::new()
            .with_data("content")
            .with_path(ArchivePath::Custom("test.txt".into()));

        assert!(writer.store(&repr).await.is_ok());
        assert!(writer.finish_gzip().is_ok());
        assert!(archive.with_file_name("test.tar.gz").exists());
    }

    /// Tar pads an entry to 512 bytes, so an entry of exactly that size shows a wrong
    /// size in the header: every entry after it is lost.
    #[tokio::test]
    async fn test_gzip_entries_are_readable() {
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let archive = tmp_dir.path().join("test");
        let mut writer = Writer::new(
            &Archive::new(archive.clone()),
            &Encoding::Gzip,
            None,
            None,
            DEFAULT_OCI_BUFFER_SIZE,
        )
        .await
        .expect("failed to create builder");

        let expected = [100, 512, 300].map(|size| "x".repeat(size));
        for data in &expected {
            let name = format!("{}.yaml", data.len());
            let repr = Representation::new()
                .with_path(ArchivePath::Custom(name.into()))
                .with_data(data);
            writer.store(&repr).await.expect("failed to store");
        }
        writer.finish_gzip().expect("failed to finish");
        drop(writer);

        let file = fs::File::open(archive.with_extension("tar.gz")).expect("failed to open");
        let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(file));
        let entries: Vec<String> = archive
            .entries()
            .expect("failed to read entries")
            .map(|entry| {
                let mut data = String::new();
                entry
                    .expect("failed to read entry")
                    .read_to_string(&mut data)
                    .expect("failed to read data");
                data
            })
            .collect();

        assert_eq!(entries, expected);
    }

    #[tokio::test]
    async fn test_add_zip() {
        use std::{
            fs::File,
            io::{Read, Seek},
        };

        use crate::gather::representation::ArchivePath;

        unsafe {
            env::set_var("SECRET", "secret");
        }

        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let archive = tmp_dir.path().join("test.zip");
        let mut writer = Writer::new(
            &Archive::new(archive.clone()),
            &Encoding::Zip,
            None,
            None,
            DEFAULT_OCI_BUFFER_SIZE,
        )
        .await
        .unwrap();

        let repr = Representation::new()
            .with_path(ArchivePath::Custom("test.txt".into()))
            .with_data("content with secret");

        let secret: Secrets = vec!["SECRET".into()].into();
        assert!(writer.store(&secret.strip(&repr)).await.is_ok());
        assert!(writer.finish_zip().is_ok());
        assert!(archive.exists());

        fn check_zip_contents(reader: impl Read + Seek) {
            let mut zip = zip::ZipArchive::new(reader).unwrap();
            let mut file = zip.by_name("test/test.txt").unwrap();

            let mut data = String::new();
            file.read_to_string(&mut data).unwrap();
            assert_eq!(data, "content with xxx");
        }

        check_zip_contents(File::open(archive).unwrap());
    }

    #[tokio::test]
    async fn test_add_path() {
        unsafe { env::set_var("SECRET", "secret") };

        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let archive = tmp_dir.path().join("cluster1/collected");
        let mut writer = Writer::new(
            &Archive::new(archive.clone()),
            &Encoding::Path,
            None,
            None,
            DEFAULT_OCI_BUFFER_SIZE,
        )
        .await
        .unwrap();

        let repr = Representation::new()
            .with_data("content with secret")
            .with_path(ArchivePath::Namespaced("test.txt".into()));

        let secret: Secrets = vec!["SECRET".into()].into();
        assert!(writer.store(&secret.strip(&repr)).await.is_ok());
        assert!(archive.exists());
        assert!(archive.join("test.txt").exists());
        let data = fs::read_to_string(archive.join("test.txt")).unwrap();
        assert_eq!(data, "content with xxx");
    }

    #[tokio::test]
    async fn test_try_into_nested_file_success() {
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let tmp_dir = tmp_dir.path();
        Writer::new(
            &Archive::new(tmp_dir.join("nested/output.zip")),
            &Encoding::Zip,
            None,
            None,
            DEFAULT_OCI_BUFFER_SIZE,
        )
        .await
        .unwrap();

        assert!(tmp_dir.join("nested/output.zip").exists());
    }

    #[tokio::test]
    async fn test_try_into_writer_empty_path() {
        assert!(
            Writer::new(
                &Archive::new("".into()),
                &Encoding::Zip,
                None,
                None,
                DEFAULT_OCI_BUFFER_SIZE,
            )
            .await
            .is_err()
        );
    }
}
