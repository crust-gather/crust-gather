use std::collections::{HashMap, HashSet};
use std::{
    fmt::Display, fs::File, net::SocketAddr, ops::Deref, path::PathBuf, str::FromStr, sync::Arc,
    time::Duration,
};

use actix_web::{
    App, HttpRequest, HttpResponse, HttpServer, Responder, error, get,
    http::{
        KeepAlive,
        header::{Accept, CONTENT_TYPE, HeaderValue, QualityItem, SEC_WEBSOCKET_PROTOCOL, VARY},
    },
    post,
    web::{self, Bytes, Header, Path, Payload, Query},
};
use async_stream::stream;
use base64::{Engine as _, prelude::BASE64_STANDARD};
use chrono::{DateTime, SecondsFormat, Utc};
use clap::Parser;
use k8s_openapi::serde_json::{self, json};
use kube::{
    api::{TypeMeta, WatchEvent},
    config::{Cluster, Context, Kubeconfig, NamedAuthInfo, NamedCluster, NamedContext},
    core::{
        discovery::v2,
        watch::{Bookmark, BookmarkMeta},
    },
};
use oci_client::{Client, Reference, manifest::OciImageManifest};
use serde::{Deserialize, Serialize};
use snafu::Whatever;
use snafu::prelude::*;
use snafu::{FromString, ResultExt};
use tokio::sync::oneshot;
use tokio::time::{Instant, sleep};

use crate::{
    cli::{DEFAULT_OCI_BUFFER_SIZE, OCISettings},
    gather::{
        json_resource::JsonResource,
        reader::{
            ArchiveReader, Destination, Get, List, ListResponse, Log, NamedObject, Reader, Watch,
            WatchResponse,
        },
        representation::TypeMetaGetter,
        storage::{Descriptor, OCIState, Storage, pull_blob_cached},
        writer::{Archive, JsonPath, ManifestConfig},
    },
};

use super::{representation::ArchivePath, selector::Selector, writer::ArchiveSearch};

#[derive(Clone, Deserialize)]
pub struct Socket(SocketAddr);

impl Default for Socket {
    fn default() -> Self {
        Self("0.0.0.0:9095".parse().unwrap())
    }
}

impl Display for Socket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl TryFrom<&str> for Socket {
    type Error = snafu::Whatever;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Ok(Self(
            value
                .parse()
                .whatever_context("failed to parse socket address")?,
        ))
    }
}

#[derive(Parser, Clone, Default, Deserialize)]
pub struct Server {
    /// Path to a kubeconfig file.
    /// If not provided, will attempt to use the default config for the environment.
    /// This can be defined by KUBECONFIG env variable.
    ///
    /// Example:
    ///     --kubeconfig=./kubeconfig
    #[arg(short, long, value_name = "KUBECONFIG")]
    kubeconfig: Option<PathBuf>,

    /// The input archive path. Will be used as a recursive search directory for
    /// snapshot locations.
    ///
    /// Defaults to a new archive with name "crust-gather".
    ///
    /// Example:
    ///     --archive=./artifacts
    #[arg(short, long, value_name = "PATH", default_value_t = Default::default())]
    #[serde(default)]
    #[arg(conflicts_with = "references")]
    archive: ArchiveSearch,

    /// OCI source for crust gather archive serving. Reads cluster state directly from the provided image reference
    /// with optional authentication.
    #[clap(flatten)]
    #[serde(flatten)]
    #[serde(default)]
    oci: OCISettings,

    /// The socket address to bind the HTTP server to.
    ///
    /// Defaults to 0.0.0.0:8080.
    ///
    /// Example:
    ///     --socket=192.168.1.100:8088
    #[arg(short, long, value_name = "SOCKET", default_value_t = Default::default(),
       value_parser = |arg: &str| -> Result<Socket, Whatever> {Socket::try_from(arg)})]
    #[serde(default)]
    socket: Socket,

    /// Only serve custom resource versions marked as both served and storage
    /// in the archived CRD.
    #[arg(long)]
    #[serde(default)]
    served_crs_only: bool,
}

impl Server {
    pub async fn get_api(&self) -> Result<Api, Whatever> {
        let socket = self.socket.clone();
        let kubeconfig = self.kubeconfig.clone();
        if self.oci.references.is_empty() {
            let archives: Vec<_> = self.archive.clone().into();
            Api::new(archives, socket, kubeconfig, self.served_crs_only).await
        } else {
            Api::new_oci(self.oci.clone(), socket, kubeconfig, self.served_crs_only).await
        }
    }
}

pub struct Api {
    state: ApiState,
    socket: SocketAddr,
}

#[derive(Clone)]
struct ApiState {
    archives: HashMap<String, ArchiveReader>,
    kubeconfig_path: PathBuf,
    previous_context: Option<String>,
    serve_time: DateTime<Utc>,
}

impl ApiState {
    pub async fn to_reader(&self, archive: ArchiveReader) -> Result<Reader, Whatever> {
        Reader::new(archive, self.serve_time)
            .await
            .whatever_context("failed to open storage reader")
    }
}

impl Api {
    pub async fn new(
        archives: impl IntoIterator<Item = Archive> + Clone,
        socket: Socket,
        kubeconfig: Option<PathBuf>,
        served_crs_only: bool,
    ) -> Result<Self, Whatever> {
        let Socket(socket) = socket;

        let names = archives
            .clone()
            .into_iter()
            .map(|a| a.name().to_string_lossy().to_string());

        let (kubeconfig_path, previous_context) =
            Self::setup_kubeconfig(socket, kubeconfig, names)?;

        let mut readers = HashMap::new();
        for archive in archives {
            readers.insert(
                Self::convert_name(archive.name().to_string_lossy().to_string()),
                ArchiveReader::new(
                    Arc::new(archive),
                    Arc::new(Storage::FS),
                    DEFAULT_OCI_BUFFER_SIZE,
                    served_crs_only,
                )
                .await,
            );
        }

        Ok(Self {
            state: ApiState {
                archives: readers,
                kubeconfig_path,
                previous_context,
                serve_time: Utc::now(),
            },
            socket,
        })
    }

    pub(crate) async fn new_oci(
        oci: OCISettings,
        socket: Socket,
        kubeconfig: Option<PathBuf>,
        served_crs_only: bool,
    ) -> Result<Self, Whatever> {
        let references: Vec<Reference> = oci.references.iter().cloned().map(Into::into).collect();
        ensure_whatever!(!references.is_empty(), "missing reference");

        // A single auth set applies to every reference, so all of them must
        // resolve to the same registry; fail fast instead of a 401 mid-pull.
        // Each reference is also served under its own `/{repository}` server,
        // so the same repository cannot be served twice (e.g. two tags of one repo).
        let registry = references[0].registry();
        let mut repositories = HashSet::new();
        for reference in &references {
            ensure_whatever!(
                reference.registry() == registry,
                "all references must use the same registry: {reference}"
            );
            ensure_whatever!(
                repositories.insert(reference.repository().to_string()),
                "duplicate repository in references: {reference}"
            );
        }
        let Socket(socket) = socket;

        let (kubeconfig_path, previous_context) = Self::setup_kubeconfig(
            socket,
            kubeconfig,
            references.iter().map(|r| r.repository().to_string()),
        )?;

        let client = Client::new(oci.to_client_config());
        let auth = oci.to_auth();
        let archive = Arc::new(Archive::new(ArchiveSearch::default().path()));

        let mut archives = HashMap::new();
        for reference in references {
            let name = Self::convert_name(reference.repository().to_string());
            let (manifest, _) = client
                .pull_image_manifest(&reference, &auth)
                .await
                .whatever_context(format!("failed to pull image manifest for {reference}"))?;
            let config = pull_blob_cached(&client, &reference, &auth, &manifest.config, true)
                .await
                .whatever_context("failed to pull blob cache")?;
            let config: ManifestConfig = serde_json::from_slice(&config)
                .whatever_context("failed to deserialize manifest config")?;
            let index =
                Arc::new(Self::collect_index(&client, &reference, &auth, manifest, &config).await?);

            // Each archive carries its own storage (own reference/config/index),
            // so readers of different archives never mix up their manifests.
            let storage = Arc::new(Storage::new(Some(OCIState {
                reference,
                client: client.clone(),
                config,
                index,
                auth: auth.clone(),
            })));

            archives.insert(
                name,
                ArchiveReader::new(archive.clone(), storage, oci.buffer_size, served_crs_only)
                    .await,
            );
        }

        Ok(Self {
            state: ApiState {
                archives,
                kubeconfig_path,
                previous_context,
                serve_time: Utc::now(),
            },
            socket,
        })
    }

    async fn collect_index(
        client: &Client,
        reference: &Reference,
        auth: &oci_client::secrets::RegistryAuth,
        manifest: OciImageManifest,
        config: &ManifestConfig,
    ) -> Result<HashMap<PathBuf, Descriptor>, Whatever> {
        let mut index = HashMap::new();

        for layer in manifest.layers {
            let Some(annotations) = layer.annotations.clone() else {
                whatever!("manifest layer contains no org.opencontainers.image.title annoation")
            };
            let path = annotations
                .get("org.opencontainers.image.title")
                .ok_or_else(|| {
                    Whatever::without_source("missing org.opencontainers.image title".to_string())
                })?;
            index.insert(PathBuf::from(path), Descriptor::OciDescriptor(layer));
        }

        let Some(index_layer) = index.get(&PathBuf::from("index.yaml")) else {
            return Ok(index);
        };

        let data = pull_blob_cached(client, reference, auth, index_layer, true).await?;
        let resource_paths: Vec<JsonPath> = serde_saphyr::from_slice(&data)
            .whatever_context("failed to deserialize resource paths")?;
        for json_path in resource_paths {
            let resource_path = json_path.path;
            let Some(parent_path) = resource_path.parent() else {
                whatever!("index layer must reference a parent list object: {resource_path:?}")
            };

            let extension = config.extension();
            let Some(parent) = index.get(&parent_path.with_extension(extension.to_string())) else {
                whatever!("index layer must reference a {extension} list object: {resource_path:?}")
            };

            index.insert(
                resource_path,
                Descriptor::ListOciDescriptor(parent.deref().clone(), json_path.from, json_path.to),
            );
        }

        Ok(index)
    }

    fn convert_name(name: String) -> String {
        name.replace('/', "-")
    }

    fn prepare_kubeconfig(name: String, socket: SocketAddr) -> Kubeconfig {
        let name = Self::convert_name(name);
        Kubeconfig {
            current_context: Some(name.clone()),
            auth_infos: vec![NamedAuthInfo {
                name: name.clone(),
                ..Default::default()
            }],
            contexts: vec![NamedContext {
                name: name.clone(),
                context: Some(Context {
                    cluster: name.clone(),
                    user: name.clone().into(),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            clusters: vec![NamedCluster {
                name: name.clone(),
                cluster: Some(Cluster {
                    server: Some(format!("http://{socket}/{name}")),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    /// Resolves the kubeconfig file, merges one serving context per name into it
    /// and writes the result back. Returns the file path and the previous current
    /// context.
    fn setup_kubeconfig(
        socket: SocketAddr,
        kubeconfig: Option<PathBuf>,
        names: impl IntoIterator<Item = String>,
    ) -> Result<(PathBuf, Option<String>), Whatever> {
        let kubeconfig_path = kubeconfig.unwrap_or(std::path::PathBuf::from(
            std::env::var("KUBECONFIG").unwrap_or(format!(
                "{}/.kube/config",
                std::env::var("HOME").whatever_context("failed to read HOME env var")?
            )),
        ));

        let mut config = match File::open(&kubeconfig_path) {
            Ok(file) => {
                serde_saphyr::from_reader(file).whatever_context("failed to read kubeconfig")?
            }
            _ => Kubeconfig::default(),
        };

        let previous_context = config.current_context;
        config.current_context = None;

        let config = names
            .into_iter()
            .map(|name| Self::prepare_kubeconfig(name, socket))
            .try_fold(config, Kubeconfig::merge)
            .whatever_context("failed to merge kubeconfig")?;

        serde_saphyr::to_io_writer(
            &mut File::create(&kubeconfig_path)
                .whatever_context("failed to create kubeconfig file")?,
            &config,
        )
        .whatever_context("failed to write kubeconfig")?;

        Ok((kubeconfig_path, previous_context))
    }

    fn clean_kubeconfig(state: ApiState) -> Result<(), Whatever> {
        let mut config = Kubeconfig::read_from(&state.kubeconfig_path)
            .whatever_context("failed to read existing kubeconfig")?;

        let contexts = state.archives.into_keys().collect::<Vec<_>>();

        config.contexts.retain(|c| !contexts.contains(&c.name));
        config.clusters.retain(|c| !contexts.contains(&c.name));
        config.auth_infos.retain(|ai| !contexts.contains(&ai.name));

        config.current_context = match config
            .contexts
            .iter()
            .find(|c| Some(c.name.as_str()) == state.previous_context.as_deref())
        {
            Some(context) => Some(context.name.clone()),
            None => config.contexts.first().map(|c| c.name.clone()),
        };

        serde_saphyr::to_io_writer(
            &mut File::create(state.kubeconfig_path)
                .whatever_context("failed to create kubeconfig file")?,
            &config,
        )
        .whatever_context("failed to write kubeconfig")?;

        Ok(())
    }

    pub async fn serve(self) -> Result<(), Whatever> {
        self.serve_with_shutdown(oneshot::channel::<()>().1).await
    }

    pub async fn serve_with_shutdown(
        self,
        shutdown: oneshot::Receiver<()>,
    ) -> Result<(), Whatever> {
        let state = self.state.clone();

        let server = HttpServer::new(move || {
            App::new()
                .app_data(web::Data::new(self.state.clone()))
                .service(version)
                .service(healthz)
                .service(ssar_stub)
                .service(ssrr_stub)
                .service(api)
                .service(apis)
                .service(api_list)
                .service(apis_list)
                .service(api_namespaced_list)
                .service(apis_namespaced_list)
                .service(cluster_get)
                .service(cluster_apis_get)
                .service(namespaced_get)
                .service(namespaced_apis_get)
                .service(logs_get)
        })
        .keep_alive(KeepAlive::Timeout(Duration::from_secs(30)))
        .client_disconnect_timeout(Duration::from_secs(5))
        .bind_auto_h2c(self.socket)
        .whatever_context("failed to bind server socket")?
        .run();

        let handle = server.handle();

        tokio::spawn(async move {
            let _ = shutdown.await;
            handle.stop(true).await;
        });

        server
            .await
            .whatever_context("failed to wait for server to finish")?;

        Self::clean_kubeconfig(state)?;

        Ok(())
    }
}

#[get("{server}/healthz")]
async fn healthz(_: Path<Destination>) -> actix_web::Result<HttpResponse> {
    Ok(HttpResponse::Ok().content_type("text/plain").body("ok"))
}

#[get("{server}/version")]
async fn version(
    server: Path<Destination>,
    state: web::Data<ApiState>,
) -> actix_web::Result<impl Responder> {
    let archive = state
        .archives
        .get(server.get_server())
        .ok_or(error::ErrorNotFound(Whatever::without_source(
            "Server not found".to_string(),
        )))?;
    let reader = state
        .to_reader(archive.clone())
        .await
        .map_err(error::ErrorServiceUnavailable)?;
    let path = reader
        .load_raw(ArchivePath::Custom("version.yaml".into()))
        .await
        .map_err(error::ErrorNotFound)?;
    let version: serde_json::Value =
        serde_saphyr::from_str(&path).map_err(error::ErrorUnprocessableEntity)?;

    Ok(web::Json(version))
}

#[post("{server}/apis/authorization.k8s.io/v1/selfsubjectaccessreviews")]
async fn ssar_stub() -> impl Responder {
    web::Json(json!({
        "kind": "SelfSubjectAccessReview",
        "apiVersion": "authorization.k8s.io/v1",
        "spec": {
            "resourceAttributes": {
                "verb": "*",
                "resource": "*"
            }
        },
        "status": {
            "allowed": true
        }
    }))
}

#[post("{server}/apis/authorization.k8s.io/v1/selfsubjectrulesreviews")]
async fn ssrr_stub() -> impl Responder {
    web::Json(json!({
      "kind": "SelfSubjectRulesReview",
      "apiVersion": "authorization.k8s.io/v1",
      "metadata": {
        "creationTimestamp": null
      },
      "spec": {
        "namespace": "default"
      },
      "status": {
        "resourceRules": [
          {
            "verbs": ["*"],
            "apiGroups": ["*"],
            "resources": ["*"],
            "resourceNames": []
          }
        ],
        "nonResourceRules": [
          {
            "verbs": ["*"],
            "nonResourceURLs": ["*"]
          }
        ],
        "incomplete": false
      }
    }))
}

#[get("{server}/api")]
async fn api(
    server: Path<Destination>,
    state: web::Data<ApiState>,
) -> actix_web::Result<impl Responder> {
    let archive = state
        .archives
        .get(server.get_server())
        .ok_or(error::ErrorNotFound(Whatever::without_source(
            "Server not found".to_string(),
        )))?;

    let latest_discovery_version = v2::ACCEPT_AGGREGATED_DISCOVERY_V2
        .split(',')
        .next()
        .unwrap_or(v2::ACCEPT_AGGREGATED_DISCOVERY_V2)
        .trim();

    let reader = state
        .to_reader(archive.clone())
        .await
        .map_err(error::ErrorServiceUnavailable)?;

    Ok(reader
        .load_raw(ArchivePath::Custom("api.json".into()))
        .await
        .map_err(error::ErrorNotFound)?
        .customize()
        .insert_header((CONTENT_TYPE, latest_discovery_version))
        .insert_header((VARY, "Accept"))
        .insert_header(("X-Varied-Accept", v2::ACCEPT_AGGREGATED_DISCOVERY_V2)))
}

#[get("{server}/apis")]
async fn apis(
    server: Path<Destination>,
    state: web::Data<ApiState>,
) -> actix_web::Result<impl Responder> {
    let archive = state
        .archives
        .get(server.get_server())
        .ok_or(error::ErrorNotFound(Whatever::without_source(
            "Server not found".to_string(),
        )))?;
    let latest_discovery_version = v2::ACCEPT_AGGREGATED_DISCOVERY_V2
        .split(',')
        .next()
        .unwrap_or(v2::ACCEPT_AGGREGATED_DISCOVERY_V2)
        .trim();

    let reader = state
        .to_reader(archive.clone())
        .await
        .map_err(error::ErrorServiceUnavailable)?;

    Ok(reader
        .load_raw(ArchivePath::Custom("apis.json".into()))
        .await
        .map_err(error::ErrorNotFound)?
        .customize()
        .insert_header((CONTENT_TYPE, latest_discovery_version))
        .insert_header((VARY, "Accept"))
        .insert_header(("X-Varied-Accept", v2::ACCEPT_AGGREGATED_DISCOVERY_V2)))
}

#[get("{server}/api/{version}/{kind}")]
async fn api_list(
    accept: Header<Accept>,
    list: Path<List>,
    query: Query<Selector>,
    watch: Query<Watch>,
    state: web::Data<ApiState>,
) -> actix_web::Result<impl Responder> {
    match watch.watch {
        Some(true) => watch_response(accept, list, query, state, watch).await,
        None | Some(false) => list_response(accept, list, query, state).await,
    }
}

#[get("{server}/apis/{group}/{version}/{kind}")]
async fn apis_list(
    accept: Header<Accept>,
    list: Path<List>,
    query: Query<Selector>,
    watch: Query<Watch>,
    state: web::Data<ApiState>,
) -> actix_web::Result<impl Responder> {
    match watch.watch {
        Some(true) => watch_response(accept, list, query, state, watch).await,
        None | Some(false) => list_response(accept, list, query, state).await,
    }
}

#[get("{server}/api/{version}/namespaces/{namespace}/{kind}")]
async fn api_namespaced_list(
    accept: Header<Accept>,
    list: Path<List>,
    query: Query<Selector>,
    watch: Query<Watch>,
    state: web::Data<ApiState>,
) -> actix_web::Result<impl Responder> {
    match watch.watch {
        Some(true) => watch_response(accept, list, query, state, watch).await,
        None | Some(false) => list_response(accept, list, query, state).await,
    }
}

fn publish(val: impl Serialize) -> Result<Bytes, Whatever> {
    Ok(Bytes::copy_from_slice(
        &serde_json::to_vec(&val).whatever_context("failed to serialize to vec")?,
    ))
}

#[get("{server}/apis/{group}/{version}/namespaces/{namespace}/{kind}")]
async fn apis_namespaced_list(
    accept: Header<Accept>,
    list: Path<List>,
    query: Query<Selector>,
    watch: Query<Watch>,
    state: web::Data<ApiState>,
) -> actix_web::Result<impl Responder> {
    match watch.watch {
        Some(true) => watch_response(accept, list, query, state, watch).await,
        None | Some(false) => list_response(accept, list, query, state).await,
    }
}

async fn list_items(
    accept: Header<Accept>,
    list: Path<List>,
    query: Query<Selector>,
    state: web::Data<ApiState>,
) -> Result<ListResponse, Whatever> {
    let archive = state
        .archives
        .get(list.get_server())
        .ok_or_else(|| Whatever::without_source("Server not found".to_string()))?;
    let reader = state.to_reader(archive.clone()).await?;
    let list = archive.named_object_from_list(list.clone())?;
    let selector = query.0;
    Ok(match accept.0.as_slice() {
        [QualityItem { item, .. }, ..] if item.to_string().contains("as=Table") => {
            reader.load_table(list, selector).await?.into()
        }
        _ => reader.list(list, selector).await?.into(),
    })
}

async fn watch_events(
    accept: Header<Accept>,
    list: NamedObject,
    query: Query<Selector>,
    reader: &Reader,
) -> Result<Vec<WatchResponse>, Whatever> {
    let selector = query.0;
    Ok(match accept.0.as_slice() {
        [QualityItem { item, .. }, ..] if item.to_string().contains("as=Table") => reader
            .watch_table_events(list, selector)
            .await?
            .into_iter()
            .map(Into::into)
            .collect(),
        _ => reader
            .watch_events(list, selector)
            .await?
            .into_iter()
            .map(Into::into)
            .collect(),
    })
}

fn bookmark_event(types: TypeMeta) -> WatchEvent<()> {
    WatchEvent::Bookmark(Bookmark {
        types,
        metadata: BookmarkMeta {
            resource_version: "0".to_string(),
            annotations: [("k8s.io/initial-events-end".to_string(), "true".to_string())].into(),
        },
    })
}

// Regular responder with list of objects
async fn list_response(
    accept: Header<Accept>,
    list: Path<List>,
    query: Query<Selector>,
    state: web::Data<ApiState>,
) -> actix_web::Result<HttpResponse> {
    Ok(HttpResponse::Ok().json(
        &list_items(accept, list, query, state)
            .await
            .map_err(error::ErrorNotFound)?,
    ))
}

// Streaming responder with watch events
async fn watch_response(
    accept: Header<Accept>,
    list: Path<List>,
    query: Query<Selector>,
    state: web::Data<ApiState>,
    watch: Query<Watch>,
) -> actix_web::Result<HttpResponse> {
    let archive = state
        .archives
        .get(list.get_server())
        .ok_or_else(|| Whatever::without_source("Server not found".to_string()))
        .map_err(error::ErrorNotFound)?;
    let reader = state
        .to_reader(archive.clone())
        .await
        .map_err(error::ErrorServiceUnavailable)?;
    let list = archive
        .named_object_from_list(list.clone())
        .map_err(error::ErrorNotFound)?;
    let mut refresh = Instant::now();
    let mut bookmark_published = false;
    let s = stream! {
        loop {
            if let Some(true) = watch.allow_watch_bookmarks &&
                let Some(true) = watch.send_initial_events &&
                !bookmark_published {
                let event = bookmark_event(list.to_type_meta());
                yield publish(event);
                bookmark_published = true;
            }

            for event in watch_events(accept.clone(), list.clone(), query.clone(), &reader).await? {
                yield publish(event);
            }

            let next_event_time = reader.pop_next_event_time();
            if next_event_time == Duration::MAX {
                break;
            }
            sleep(next_event_time.checked_sub(refresh.elapsed()).unwrap_or_default()).await;
            refresh = Instant::now();
        }
    };

    Ok(HttpResponse::Ok()
        .content_type("application/json")
        .streaming(s))
}

#[get("{server}/api/{version}/{kind}/{name}")]
async fn cluster_get(
    get: Path<Get>,
    state: web::Data<ApiState>,
) -> actix_web::Result<impl Responder> {
    Ok(web::Json(
        get_item(get, state).await.map_err(error::ErrorNotFound)?,
    ))
}

#[get("{server}/apis/{group}/{version}/{kind}/{name}")]
async fn cluster_apis_get(
    get: Path<Get>,
    state: web::Data<ApiState>,
) -> actix_web::Result<impl Responder> {
    Ok(web::Json(
        get_item(get, state).await.map_err(error::ErrorNotFound)?,
    ))
}

#[get("{server}/api/{version}/namespaces/{namespace}/{kind}/{name}")]
async fn namespaced_get(
    get: Path<Get>,
    state: web::Data<ApiState>,
) -> actix_web::Result<impl Responder> {
    Ok(web::Json(
        get_item(get, state).await.map_err(error::ErrorNotFound)?,
    ))
}

#[get("{server}/apis/{group}/{version}/namespaces/{namespace}/{kind}/{name}")]
async fn namespaced_apis_get(
    get: Path<Get>,
    state: web::Data<ApiState>,
) -> actix_web::Result<impl Responder> {
    Ok(web::Json(
        get_item(get, state).await.map_err(error::ErrorNotFound)?,
    ))
}

#[get("{server}/api/{version}/namespaces/{namespace}/{kind}/{name}/log")]
async fn logs_get(
    req: HttpRequest,
    get: Path<Get>,
    query: Query<Log>,
    state: web::Data<ApiState>,
    payload: Payload,
) -> actix_web::Result<HttpResponse> {
    let archive = state
        .archives
        .get(get.get_server())
        .ok_or_else(|| Whatever::without_source("Server not found".to_string()))
        .map_err(error::ErrorNotFound)?;
    let reader = state
        .to_reader(archive.clone())
        .await
        .map_err(error::ErrorServiceUnavailable)?;
    let get = archive
        .named_object_from_get(get.clone())
        .map_err(error::ErrorNotFound)?;
    let mut body = reader
        .load_raw(get.get_logs_path(&query))
        .await
        .map_err(error::ErrorBadRequest)?;

    body = prefix_log_timestamps(
        &body,
        state.serve_time,
        matches!(query.deref().timestamps, Some(true)),
    );

    if !req.head().upgrade() {
        return Ok(HttpResponse::Ok().content_type("text/plain").body(body));
    }

    let (mut response, mut session, _) = actix_ws::handle(&req, payload)?;
    if requested_websocket_protocol(&req, "base64.binary.k8s.io") {
        response.headers_mut().insert(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static("base64.binary.k8s.io"),
        );
    }

    session
        .text(BASE64_STANDARD.encode(body.as_bytes()))
        .await
        .map_err(error::ErrorBadRequest)?;

    Ok(response)
}

fn requested_websocket_protocol(req: &HttpRequest, protocol: &str) -> bool {
    let Some(protocols) = req.headers().get(SEC_WEBSOCKET_PROTOCOL) else {
        return false;
    };

    let Some(protocols) = protocols.to_str().ok() else {
        return false;
    };

    protocols
        .split(',')
        .any(|requested| requested.trim() == protocol)
}

fn prefix_log_timestamps(logs: &str, serve_time: DateTime<Utc>, timestamped: bool) -> String {
    let Some(line) = logs.split_inclusive('\n').next() else {
        return logs.to_string();
    };

    let Some((timestamp, _)) = line.split_once(' ') else {
        return logs.to_string();
    };

    if DateTime::<Utc>::from_str(timestamp).is_ok() && timestamped {
        return logs.to_string();
    }

    let timestamp = serve_time.to_rfc3339_opts(SecondsFormat::Nanos, true);
    let convert_timestamp: Box<dyn Fn(&str) -> String> = if timestamped {
        Box::new(|line| format!("{timestamp} {line}"))
    } else {
        Box::new(|line| {
            let Some((_, line)) = line.split_once(' ') else {
                return line.to_string();
            };
            line.to_string()
        })
    };
    logs.split_inclusive('\n').map(convert_timestamp).collect()
}

async fn get_item(get: Path<Get>, state: web::Data<ApiState>) -> Result<JsonResource, Whatever> {
    let archive = state
        .archives
        .get(get.get_server())
        .ok_or_else(|| Whatever::without_source("Server not found".to_string()))?;
    let reader = state.to_reader(archive.clone()).await?;
    let get = archive.named_object_from_get(get.clone())?;
    reader.load(get).await
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn served_crs_only_is_opt_in() {
        assert!(!Server::default().served_crs_only);
        assert!(!Server::try_parse_from(["serve"]).unwrap().served_crs_only);
        assert!(
            Server::try_parse_from(["serve", "--served-crs-only"])
                .unwrap()
                .served_crs_only
        );
    }

    async fn serve_error(references: &[&str]) -> String {
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let oci = OCISettings {
            references: references
                .iter()
                .map(|r| (*r).try_into().expect("valid reference"))
                .collect(),
            ..Default::default()
        };

        // Nothing listens on port 1, so valid references fail on the manifest pull.
        Api::new_oci(
            oci,
            Socket::default(),
            Some(tmp_dir.path().join("kubeconfig")),
            false,
        )
        .await
        .err()
        .expect("no registry to pull from")
        .to_string()
    }

    #[tokio::test]
    async fn oci_references_from_one_registry() {
        let error = serve_error(&["127.0.0.1:1/cluster-a:v1", "127.0.0.1:1/cluster-b:v1"]).await;
        assert!(error.contains("failed to pull image manifest"), "{error}");
    }

    #[tokio::test]
    async fn oci_references_from_different_registries() {
        let error = serve_error(&["127.0.0.1:1/cluster-a:v1", "127.0.0.1:2/cluster-b:v1"]).await;
        assert!(error.contains("must use the same registry"), "{error}");
    }

    #[tokio::test]
    async fn oci_references_with_duplicate_repository() {
        let error = serve_error(&["127.0.0.1:1/cluster-a:v1", "127.0.0.1:1/cluster-a:v2"]).await;
        assert!(error.contains("duplicate repository"), "{error}");
    }
}
