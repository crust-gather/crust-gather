use std::fmt::Display;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{env, fs};

use base64::prelude::*;
use duration_string::DurationString;
use futures::future::join_all;
use k8s_openapi::api::core::v1::{ConfigMap, Node, Pod, Secret};
use kube::api::ListParams;
use kube::config::Kubeconfig;
use kube::core::ApiResource;
use kube::core::discovery::verbs::{LIST, WATCH};
use kube::{Api, Client, ResourceExt, discovery};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_saphyr::ser_options;
use snafu::prelude::*;
use snafu::{FromString, Whatever};
use tokio::sync::Mutex;
use tokio::time::timeout;
use tracing::instrument;

use crate::cli::DebugPod;
use crate::filters::filter::FilterGroup;
use crate::scanners::dynamic::Dynamic;
use crate::scanners::host_logs::HostLogs;
use crate::scanners::info::Info;
use crate::scanners::interface::{Collect, Extension};
use crate::scanners::logs::{LogSelection, Logs};

use super::representation::{CustomLog, NamespaceName, Representation};
use super::writer::Writer;

#[derive(Default, Clone, Debug)]
pub struct Secrets(pub Vec<String>);

#[derive(Default, Clone, Deserialize)]
pub struct SecretsFile(pub PathBuf);

impl Secrets {
    /// Replaces any secrets in representation data with xxx.
    #[must_use]
    pub fn strip(&self, repr: &Representation) -> Representation {
        let mut data = repr.data().to_string();
        for secret in &self.0 {
            data = data.replace(secret.as_str(), "xxx");
            let b64 = BASE64_STANDARD.encode(secret);
            data = data.replace(b64.as_str(), "xxx");
            data = data.replace(BASE64_STANDARD.encode(b64).as_str(), "xxx");
        }

        Representation::new()
            .with_path(repr.path())
            .with_data(data.as_str())
    }
}

impl From<Vec<String>> for Secrets {
    /// Gets a list of secret environment variable values to exclude from the collected artifacts.
    fn from(val: Vec<String>) -> Self {
        Self(
            val.iter()
                .map(|s| env::var(s).unwrap_or_default())
                .filter(|s| !s.is_empty())
                .collect(),
        )
    }
}

impl TryFrom<SecretsFile> for Secrets {
    type Error = snafu::Whatever;

    fn try_from(file: SecretsFile) -> Result<Self, Self::Error> {
        let file = file.0;
        Ok(Self(
            fs::read_to_string(file.as_path())
                .whatever_context("failed to read secrets file")?
                .lines()
                .map(Into::into)
                .collect(),
        ))
    }
}

impl TryFrom<&str> for SecretsFile {
    type Error = snafu::Whatever;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        File::open(value).whatever_context("failed to open secrets file")?;
        Ok(Self(Path::new(value).into()))
    }
}

impl Display for SecretsFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.0)
    }
}

#[derive(Clone, Deserialize)]
pub struct ConfigFromConfigMap(pub String);

impl ConfigFromConfigMap {
    pub async fn get_config<D: DeserializeOwned>(&self, client: Client) -> Result<D, Whatever> {
        let api: Api<ConfigMap> = Api::all(client);
        api.list(&ListParams::default())
            .await
            .whatever_context("failed to list configmaps")?
            .iter()
            .filter(|cm| cm.name_any() == self.0)
            .find_map(|cm| self.config_from_cm(cm))
            .ok_or_else(|| Whatever::without_source("No configuration map found".to_string()))
    }

    fn config_from_cm<D: DeserializeOwned>(&self, cm: &ConfigMap) -> Option<D> {
        // Retrieve the deserialized configuration from the ConfigMap data key
        cm.data
            .clone()?
            .values()
            .find_map(|v| serde_saphyr::from_str(v).ok())
    }
}

impl From<String> for ConfigFromConfigMap {
    fn from(val: String) -> Self {
        Self(val)
    }
}

#[derive(Default, Clone)]
/// `KubeconfigFile` wraps a Kubeconfig struct used to instantiate a Kubernetes client.
pub struct KubeconfigFile(pub Kubeconfig);

impl KubeconfigFile {
    pub fn with_context(mut self, context: Option<&str>) -> Result<Self, Whatever> {
        let Some(context) = context else {
            return Ok(self);
        };

        if !self
            .0
            .contexts
            .iter()
            .any(|candidate| candidate.name == context)
        {
            whatever!("context not found in kubeconfig: {context}");
        }

        self.0.current_context = Some(context.to_string());
        Ok(self)
    }

    pub fn infer_file() -> Result<Self, Whatever> {
        Ok(Self(
            Kubeconfig::read().whatever_context("failed to read kubeconfig")?,
        ))
    }

    pub fn write_to_path(&self, path: &Path) -> Result<(), Whatever> {
        serde_saphyr::to_io_writer(
            &mut File::create(path).whatever_context("failed to create path")?,
            &self.0,
        )
        .whatever_context("failed to write kubeconfig")?;
        Ok(())
    }

    /// Creates a new Kubernetes client from the `KubeconfigFile`.
    pub async fn client(&self, insecure: bool) -> Result<Client, kube::Error> {
        let kubeconfig = match insecure {
            true => Self::insecure(self.into()),
            false => self.into(),
        };

        kubeconfig.try_into()
    }

    /// Creates a new Kubernetes client from the inferred config.
    pub async fn infer(insecure: bool) -> Result<Client, kube::Error> {
        let kubeconfig = match insecure {
            true => Self::insecure(Kubeconfig::read()?),
            false => Kubeconfig::read()?,
        };

        kubeconfig.try_into()
    }

    fn insecure(config: kube::config::Kubeconfig) -> kube::config::Kubeconfig {
        let mut config = config;
        Kubeconfig {
            clusters: config
                .clusters
                .iter_mut()
                .map(|c| {
                    match c.cluster.as_mut() {
                        Some(cluster) => {
                            cluster.insecure_skip_tls_verify = Some(true);
                            c
                        }
                        _ => c,
                    }
                    .clone()
                })
                .collect(),
            ..config
        }
    }
}

impl<'de> Deserialize<'de> for KubeconfigFile {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let path = String::deserialize(deserializer)?;
        path.as_str().try_into().map_err(serde::de::Error::custom)
    }
}

impl TryFrom<&str> for KubeconfigFile {
    type Error = snafu::Whatever;

    fn try_from(s: &str) -> Result<Self, Self::Error> {
        Ok(Self(
            serde_saphyr::from_reader(
                File::open(s).whatever_context("failed to open kubeconfig file")?,
            )
            .whatever_context("failed to parse kubeconfig file")?,
        ))
    }
}

impl From<&KubeconfigFile> for Kubeconfig {
    fn from(val: &KubeconfigFile) -> Self {
        val.0.clone()
    }
}

#[derive(Default, Clone, Deserialize, Debug)]
/// `KubeconfigSecretLabel` wraps a Kubeconfig secret label used to search a secret to instantiate a Kubernetes client.
pub struct KubeconfigSecretLabel(pub String);

impl KubeconfigSecretLabel {
    pub async fn get_config<D: DeserializeOwned>(
        &self,
        client: Client,
    ) -> Result<Vec<D>, Whatever> {
        let api: Api<Secret> = Api::all(client);
        Ok(SecretSearch(
            api.list(&ListParams {
                label_selector: Some(self.0.clone()),
                ..Default::default()
            })
            .await
            .whatever_context("failed to list secrets")?
            .items,
        )
        .lookup())
    }
}

impl From<String> for KubeconfigSecretLabel {
    fn from(value: String) -> Self {
        Self(value)
    }
}

#[derive(Default, Clone, Deserialize, Debug)]
/// `KubeconfigSecretNamespaceName` wraps a Kubeconfig secret namespace/name used to instantiate a Kubernetes client.
pub struct KubeconfigSecretNamespaceName(pub NamespaceName);

impl KubeconfigSecretNamespaceName {
    pub async fn get_config<D: DeserializeOwned>(
        &self,
        client: Client,
    ) -> Result<Vec<D>, Whatever> {
        let search = match self.0.clone() {
            NamespaceName {
                name: Some(name),
                namespace: Some(namespace),
            } => {
                let api: Api<Secret> = Api::namespaced(client, &namespace);
                SecretSearch(vec![
                    api.get(&name)
                        .await
                        .whatever_context("failed to get secret")?,
                ])
            }
            NamespaceName {
                name: Some(name), ..
            } => {
                let api: Api<Secret> = Api::all(client);
                SecretSearch(
                    api.list(&ListParams::default())
                        .await
                        .whatever_context("failed to list secrets")?
                        .items
                        .into_iter()
                        .filter(|s| s.name_any() == name)
                        .collect(),
                )
            }
            NamespaceName { .. } => SecretSearch(vec![]),
        };

        Ok(search.lookup())
    }
}

impl From<String> for KubeconfigSecretNamespaceName {
    fn from(value: String) -> Self {
        Self(value.into())
    }
}

pub struct SecretSearch(Vec<Secret>);

impl SecretSearch {
    #[must_use]
    pub fn lookup<D: DeserializeOwned>(&self) -> Vec<D> {
        self.0
            .iter()
            .filter_map(|s| self.config_from_secret(s))
            .collect()
    }

    fn config_from_secret<D: DeserializeOwned>(&self, s: &Secret) -> Option<D> {
        // Retrieve the deserialized configuration from the Secret data key
        s.data
            .clone()?
            .values()
            .filter_map(|v| {
                serde_saphyr::to_string_with_options(
                    v,
                    ser_options! {
                        quote_all: true,
                    },
                )
                .ok()
            })
            .filter_map(|v| BASE64_STANDARD.decode(v.replace('\'', "").trim_end()).ok())
            .filter_map(|v| String::from_utf8(v).ok())
            .find_map(|v| serde_saphyr::from_str(&v).ok())
    }
}

#[derive(Clone, Deserialize, Copy)]
pub struct RunDuration(DurationString);

impl TryFrom<&str> for RunDuration {
    type Error = snafu::Whatever;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Ok(Self(match DurationString::try_from(value.to_string()) {
            Ok(duration) => duration,
            Err(error) => whatever!("DurationString parse failed: {error}"),
        }))
    }
}

impl Default for RunDuration {
    fn default() -> Self {
        Self(DurationString::from(Duration::new(60, 0)))
    }
}

impl From<RunDuration> for Duration {
    fn from(value: RunDuration) -> Self {
        value.0.into()
    }
}

/// The API server rejects `sinceSeconds` below 1, and journalctl rejects cutoffs
/// before the Unix epoch, so a window reaching past the epoch collects everything.
#[must_use]
pub fn logs_window(since: Duration) -> Option<Duration> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    (since < elapsed).then(|| since.max(Duration::from_secs(1)))
}

impl Display for RunDuration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Clone, Default, Deserialize)]
pub enum GatherMode {
    #[default]
    Collect,
    Record,
}

#[derive(Clone)]
pub struct Config {
    pub client: Client,
    pub filter: Arc<FilterGroup>,
    pub writer: Arc<Mutex<Writer>>,
    pub secrets: Secrets,
    pub mode: GatherMode,
    pub additional_logs: Vec<CustomLog>,
    pub duration: RunDuration,
    pub logs_since: Option<Duration>,
    pub systemd_units: Vec<String>,
    pub debug_pod: DebugPod,
    pub extension: Extension,

    pub disable_additional_logs: bool,
    pub skip_logs_collection: bool,
}

impl Config {
    /// Collect representations for resources from discovery to the specified archive file.
    #[instrument(skip_all, err)]
    pub async fn collect(&self) -> Result<(), Whatever> {
        let discovery = match discovery::Discovery::new(self.client.clone())
            .run_aggregated()
            .await
        {
            Ok(discovery) => discovery,
            Err(error) => {
                tracing::warn!(
                    %error,
                    "Aggregated discovery failed, falling back to standard discovery"
                );
                discovery::Discovery::new(self.client.clone())
                    .run()
                    .await
                    .whatever_context("discovery failed")?
            }
        };

        let mode = match self.mode {
            GatherMode::Collect => LIST,
            GatherMode::Record => WATCH,
        };
        let collectables = discovery
            .groups()
            .flat_map(kube::discovery::ApiGroup::resources_by_stability)
            .filter_map(|r| r.1.supports_operation(mode).then_some(r.0.into()))
            .flat_map(|group: Group| group.into_collectable(self.clone()));

        let mut deadline = None;
        match self.mode {
            GatherMode::Collect => {
                tracing::info!("Collecting resources...");
                let budget: Duration = self.duration.0.into();
                let started = Instant::now();

                // `crust-gather serve` cannot open an archive without the files the
                // `Info` scanner writes. Collect them before the timed phase, so a
                // scanner that never finishes cannot starve them.
                if let Err(error) = timeout(budget, Info::new(self.clone()).collect_retry()).await {
                    tracing::warn!("Deadline reached while writing archive metadata");
                    deadline = Some(error);
                }

                let remaining = budget.saturating_sub(started.elapsed());
                if let Err(error) =
                    timeout(remaining, self.iterate_until_completion(collectables)).await
                {
                    tracing::warn!("Deadline reached. Writing the partial archive.");
                    deadline = Some(error);
                }
            }
            GatherMode::Record => {
                tracing::info!("Recording resources...");
                self.iterate_until_completion(collectables).await;
            }
        }

        if deadline.is_some() {
            self.writer.lock().await.mark_truncated();
        }

        let finished = self.finish().await;

        // The deadline is the more useful error, so it outranks a failure to write.
        if let Some(error) = deadline {
            if let Err(error) = finished {
                tracing::error!(%error, "Failed to write the archive");
            }
            return Err(error).whatever_context("deadline has elapsed");
        }

        finished
    }

    async fn finish(&self) -> Result<(), Whatever> {
        let writer = &self.writer;
        writer.lock().await.finish_oci().await?;
        writer.lock().await.finish_gzip()?;
        drop(writer.lock().await);
        Ok(())
    }

    async fn iterate_until_completion(&self, collectables: impl Iterator<Item = Collectable>) {
        join_all(collectables.map(|c| async move { c.collect().await })).await;
    }
}

#[derive(Clone)]
enum Group {
    Nodes(ApiResource),
    Pods(ApiResource),
    Dynamic(ApiResource),
}

impl From<ApiResource> for Group {
    fn from(val: ApiResource) -> Self {
        match val {
            r if r == ApiResource::erase::<Pod>(&()) => Self::Pods(r),
            r if r == ApiResource::erase::<Node>(&()) => Self::Nodes(r),
            r => Self::Dynamic(r),
        }
    }
}

#[derive(Debug, Clone)]
enum Collectable {
    WatchDynamic(Dynamic),
    Dynamic(Dynamic),
    Pods(Logs),
    HostLogs(HostLogs),
    Info(Info),
}

impl Collectable {
    async fn collect(&self) {
        match self {
            Self::WatchDynamic(o) => o.watch_retry(),
            Self::Dynamic(o) => o.collect_retry(),
            Self::Pods(l) => l.collect_retry(),
            Self::HostLogs(u) => u.collect_retry(),
            Self::Info(i) => i.collect_retry(),
        }
        .await;
    }
}

impl Group {
    fn into_collectable(self, gather: Config) -> Vec<Collectable> {
        match gather.mode {
            GatherMode::Collect => match self {
                Self::Nodes(resource) => vec![
                    Collectable::Dynamic(Dynamic::new(gather.clone(), resource)),
                    Collectable::HostLogs(HostLogs::from(gather)),
                ],
                Self::Pods(resource) => vec![
                    Collectable::Pods(Logs::new(gather.clone(), LogSelection::Current)),
                    Collectable::Pods(Logs::new(gather.clone(), LogSelection::Previous)),
                    Collectable::Dynamic(Dynamic::new(gather, resource)),
                ],
                Self::Dynamic(resource) => {
                    vec![Collectable::Dynamic(Dynamic::new(gather, resource))]
                }
            },
            GatherMode::Record => match self {
                Self::Nodes(resource) | Self::Pods(resource) | Self::Dynamic(resource) => {
                    vec![
                        Collectable::Info(Info::new(gather.clone())),
                        Collectable::WatchDynamic(Dynamic::new(gather, resource)),
                    ]
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {

    use tempfile::TempDir;

    use crate::{
        cli::DEFAULT_OCI_BUFFER_SIZE,
        filters::filter::{FilterList, Include},
        gather::writer::{Archive, Encoding},
    };

    use crate::filters::namespace::Namespace;
    use kube::api::PostParams;
    use std::io::Read;

    use super::*;

    #[test]
    fn logs_window_limits() {
        assert_eq!(
            logs_window(Duration::from_millis(500)),
            Some(Duration::from_secs(1))
        );
        assert_eq!(
            logs_window(Duration::from_secs(86_400)),
            Some(Duration::from_secs(86_400))
        );
        assert_eq!(logs_window(Duration::from_secs(876_000 * 3600)), None);
    }

    #[test]
    fn test_secrets_empty() {
        let secrets: Secrets = vec![].into();

        assert!(secrets.0.is_empty());
    }

    #[test]
    fn test_secrets_populated() {
        unsafe { env::set_var("FOO", "foo") };
        unsafe { env::set_var("BAR", "bar") };

        let secrets: Secrets = vec!["FOO".into(), "BAR".into(), "OTHER".into()].into();

        assert_eq!(secrets.0, vec!["foo", "bar"]);
    }

    #[test]
    fn test_strip_secrets() {
        unsafe { env::set_var("KEY", "password") };

        let data = "omit password string".to_string();
        let secrets: Secrets = vec!["KEY".to_string()].into();
        let result = secrets.strip(&Representation::new().with_data(data.as_str()));

        assert_eq!(result.data(), "omit xxx string");
    }

    #[test]
    fn test_strip_b64_secrets() {
        unsafe { env::set_var("KEY", "password") };

        let data = "omit cGFzc3dvcmQ= string".to_string();
        let secrets: Secrets = vec!["KEY".to_string()].into();
        let result = secrets.strip(&Representation::new().with_data(data.as_str()));

        assert_eq!(result.data(), "omit xxx string");

        // Double encoded
        let data = "omit Y0dGemMzZHZjbVE9 string".to_string();
        let secrets: Secrets = vec!["KEY".to_string()].into();
        let result = secrets.strip(&Representation::new().with_data(data.as_str()));

        assert_eq!(result.data(), "omit xxx string");
    }

    #[test]
    fn test_strip_secrets_from_file() {
        let data = "omit password string with ip 10.10.10.10".to_string();

        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let file_path = tmp_dir.path().join("secrets");
        fs::write(file_path.clone(), "password\n10.10.10.10").unwrap();
        let secrets = SecretsFile(file_path);
        let secrets: Secrets = secrets.try_into().unwrap();
        let result = secrets.strip(&Representation::new().with_data(data.as_str()));

        assert_eq!(result.data(), "omit xxx string with ip xxx");
    }

    #[tokio::test]
    async fn test_gzip_collect() {
        let test_env = envtest::Environment::default()
            .create()
            .await
            .expect("cluster");
        let client = test_env.client().expect("client");
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let file_path = tmp_dir.path().join("crust-gather-test.zip");
        let f = Namespace::<Include>::try_from("default").unwrap();
        let config = Config {
            client,
            filter: Arc::new(FilterGroup(vec![FilterList(vec![vec![f].into()])])),
            writer: Writer::new(
                &Archive::new(file_path),
                &Encoding::Zip,
                None,
                None,
                DEFAULT_OCI_BUFFER_SIZE,
            )
            .await
            .expect("failed to create builder")
            .into(),
            secrets: Secrets::default(),
            mode: GatherMode::Collect,
            duration: "10s".try_into().unwrap(),
            additional_logs: Vec::default(),
            logs_since: None,
            systemd_units: Vec::default(),
            debug_pod: DebugPod::default(),
            disable_additional_logs: false,
            skip_logs_collection: false,
            extension: Extension::Yaml,
        };

        // Gzip archive is failing due to timeout.
        // As the archive can't be consumed, it can't be closed other way... (TODO)
        let result = config.collect().await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_zip_collect() {
        let test_env = envtest::Environment::default()
            .create()
            .await
            .expect("cluster");
        let client = test_env.client().expect("client");

        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let file_path = tmp_dir.path().join("crust-gather-test.tar.gz");
        let config = Config {
            client,
            filter: Arc::new(FilterGroup(vec![FilterList(vec![])])),
            writer: Writer::new(
                &Archive::new(file_path),
                &Encoding::Gzip,
                None,
                None,
                DEFAULT_OCI_BUFFER_SIZE,
            )
            .await
            .expect("failed to create builder")
            .into(),
            duration: "1m".try_into().unwrap(),
            mode: GatherMode::Collect,
            secrets: Secrets::default(),
            additional_logs: Vec::default(),
            logs_since: None,
            systemd_units: Vec::default(),
            debug_pod: DebugPod::default(),
            disable_additional_logs: false,
            skip_logs_collection: false,
            extension: Extension::Yaml,
        };

        let result = config.collect().await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_path_collect() {
        let test_env = envtest::Environment::default()
            .create()
            .await
            .expect("cluster");
        let client = test_env.client().expect("client");

        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let file_path = tmp_dir.path().join("crust-gather-test");
        let config = Config {
            client,
            filter: Arc::new(FilterGroup(vec![FilterList(vec![])])),
            writer: Writer::new(
                &Archive::new(file_path),
                &Encoding::Path,
                None,
                None,
                DEFAULT_OCI_BUFFER_SIZE,
            )
            .await
            .expect("failed to create builder")
            .into(),
            duration: "1m".try_into().unwrap(),
            mode: GatherMode::Collect,
            secrets: Secrets::default(),
            additional_logs: Vec::default(),
            logs_since: None,
            systemd_units: Vec::default(),
            debug_pod: DebugPod::default(),
            disable_additional_logs: false,
            skip_logs_collection: false,
            extension: Extension::Yaml,
        };

        let result = config.collect().await;
        assert!(result.is_ok());
    }

    /// The `Info` scanner writes these four files. `crust-gather serve` needs them
    /// to rebuild discovery, so an archive without them cannot be opened.
    const METADATA_FILES: [&str; 4] = [
        "version.yaml",
        "api.json",
        "apis.json",
        "collected.timestamp",
    ];

    /// The test control plane runs no kubelet, so a debug pod on this node never
    /// turns ready. The `HostLogs` scanner waits ten seconds for it and then
    /// retries without limit, which outlasts the deadlines used below.
    async fn create_stuck_node(client: Client) {
        Api::<Node>::all(client)
            .create(
                &PostParams::default(),
                &Node {
                    metadata: kube::core::ObjectMeta {
                        name: Some("stuck-host-logs".into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await
            .expect("create the node");
    }

    /// Gives the `HostLogs` scanner an `exec` to run, which is what wedges it.
    fn wedged_log() -> Vec<CustomLog> {
        vec![CustomLog {
            path: "test.log".into(),
            command: "cat /test.log".into(),
        }]
    }

    async fn timed_collect_config(
        client: Client,
        archive: &Path,
        encoding: &Encoding,
        duration: &str,
        additional_logs: Vec<CustomLog>,
    ) -> Config {
        Config {
            client,
            filter: Arc::new(FilterGroup(vec![FilterList(vec![])])),
            writer: Writer::new(
                &Archive::new(archive.to_path_buf()),
                encoding,
                None,
                None,
                DEFAULT_OCI_BUFFER_SIZE,
            )
            .await
            .expect("failed to create builder")
            .into(),
            duration: duration.try_into().unwrap(),
            mode: GatherMode::Collect,
            secrets: Secrets::default(),
            additional_logs,
            logs_since: None,
            systemd_units: Vec::default(),
            debug_pod: DebugPod::default(),
            disable_additional_logs: false,
            skip_logs_collection: false,
            extension: Extension::Json,
        }
    }

    // Production runs a multi thread runtime, so these tests match it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_collect_timeout_writes_partial_archive() {
        let test_env = envtest::Environment::default()
            .create()
            .await
            .expect("cluster");
        let client = test_env.client().expect("client");
        create_stuck_node(client.clone()).await;

        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let archive = tmp_dir.path().join("crust-gather-test");
        let config =
            timed_collect_config(client, &archive, &Encoding::Path, "3s", wedged_log()).await;

        config
            .collect()
            .await
            .expect_err("the collection should hit its deadline");

        for name in METADATA_FILES {
            assert!(
                archive.join(name).exists(),
                "{name} is missing from the partial archive"
            );
        }

        let collected = glob::glob(&format!("{}/**/*", archive.display()))
            .expect("glob the archive")
            .filter_map(Result::ok)
            .filter(|path| path.is_file())
            .count();
        assert!(
            collected > METADATA_FILES.len(),
            "expected resources alongside the metadata, found {collected} files"
        );
    }

    /// `HostLogs` must not block the only thread of the runtime when it is cancelled.
    #[tokio::test]
    async fn test_collect_timeout_deletes_debug_pod_on_a_single_thread() {
        let test_env = envtest::Environment::default()
            .create()
            .await
            .expect("cluster");
        let client = test_env.client().expect("client");
        create_stuck_node(client.clone()).await;

        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let archive = tmp_dir.path().join("crust-gather-test");
        let config = timed_collect_config(
            client.clone(),
            &archive,
            &Encoding::Path,
            "3s",
            wedged_log(),
        )
        .await;

        let pods = Api::<Pod>::namespaced(client, "default");
        let created = async {
            while pods
                .get_opt("stuck-host-logs")
                .await
                .expect("get the debug pod")
                .is_none()
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        let (result, ()) = tokio::join!(config.collect(), created);
        result.expect_err("the collection should hit its deadline");

        timeout(Duration::from_secs(5), async {
            while pods
                .get_opt("stuck-host-logs")
                .await
                .expect("get the debug pod")
                .is_some()
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the debug pod should be deleted");
    }

    /// A deadline now runs `finish()`, which calls `finish_gzip()` to write the tar
    /// trailer. Reading the stream to its end proves the archive was closed rather
    /// than left mid write.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_gzip_stream_is_complete_after_a_deadline() {
        let test_env = envtest::Environment::default()
            .create()
            .await
            .expect("cluster");
        let client = test_env.client().expect("client");
        create_stuck_node(client.clone()).await;

        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let archive = tmp_dir.path().join("crust-gather-test");
        let config =
            timed_collect_config(client, &archive, &Encoding::Gzip, "3s", wedged_log()).await;

        config
            .collect()
            .await
            .expect_err("the collection should hit its deadline");

        // Dropping the writer flushes the gzip trailer, which `finish_gzip()` leaves
        // to the encoder.
        drop(config);

        let file = File::open(archive.with_extension("tar.gz")).expect("open the archive");
        let mut decoded = Vec::new();
        flate2::read::GzDecoder::new(file)
            .read_to_end(&mut decoded)
            .expect("the gzip stream should decode to its end");

        for name in METADATA_FILES {
            assert!(
                decoded
                    .windows(name.len())
                    .any(|window| window == name.as_bytes()),
                "{name} is missing from the archive"
            );
        }
    }

    #[tokio::test]
    async fn test_collect_writes_metadata_when_it_completes() {
        let test_env = envtest::Environment::default()
            .create()
            .await
            .expect("cluster");
        let client = test_env.client().expect("client");

        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let archive = tmp_dir.path().join("crust-gather-test");
        let config =
            timed_collect_config(client, &archive, &Encoding::Path, "1m", Vec::default()).await;

        config
            .collect()
            .await
            .expect("the collection should finish");

        for name in METADATA_FILES {
            assert!(
                archive.join(name).exists(),
                "{name} is missing from the archive"
            );
        }
    }
}
