use std::{
    fmt::{self, Debug, Display},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use k8s_openapi::{api::core::v1::Pod, jiff::Timestamp};
use kube::Api;
use kube::{
    api::TypeMeta,
    core::{ApiResource, ResourceExt, subresource::LogParams},
};
use snafu::{ResultExt, Whatever};
use tokio::sync::Mutex;
use tracing::instrument;

use crate::gather::{
    config::{Config, Secrets},
    representation::{ArchivePath, Container, LogGroup, Representation},
    writer::Writer,
};

use super::{
    interface::{Collect, CollectError, Extension},
    objects::Objects,
};

#[derive(Clone, PartialEq, Eq)]
pub enum LogSelection {
    Current,
    Previous,
}

impl Display for LogSelection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Current => write!(f, "current.log"),
            Self::Previous => write!(f, "previous.log"),
        }
    }
}

impl From<LogSelection> for LogParams {
    fn from(val: LogSelection) -> Self {
        Self {
            previous: val == LogSelection::Previous,
            ..Default::default()
        }
    }
}

/// Logs collects container logs for pods. It contains a Collectable for
/// querying pods and a `LogGroup` to specify whether to collect current or
/// previous logs.
#[derive(Clone)]
pub struct Logs {
    pub collectable: Objects<Pod>,
    pub group: LogSelection,
    pub skip_logs_collection: bool,
    pub logs_since: Option<Duration>,
}

impl Debug for Logs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.group.fmt(f)
    }
}

impl Logs {
    #[must_use]
    pub fn new(config: Config, group: LogSelection) -> Self {
        Self {
            skip_logs_collection: config.skip_logs_collection,
            logs_since: config.logs_since,
            collectable: Objects::new_typed(config),
            group,
        }
    }
}

fn log_params(group: LogSelection, container: String, since: Option<Duration>) -> LogParams {
    LogParams {
        container: Some(container),
        since_seconds: since.map(|since| since.as_secs().try_into().unwrap_or(i64::MAX)),
        since_time: since.is_none().then(Timestamp::default),
        timestamps: true,
        ..group.into()
    }
}

#[async_trait]
impl Collect<Pod> for Logs {
    fn get_secrets(&self) -> Secrets {
        self.collectable.get_secrets()
    }

    fn get_writer(&self) -> Arc<Mutex<Writer>> {
        self.collectable.get_writer()
    }

    fn filter(&self, obj: &Pod) -> Result<bool, CollectError> {
        if self.skip_logs_collection {
            return Ok(false);
        }
        self.collectable.filter(obj)
    }

    fn extension(&self) -> Extension {
        self.collectable.extension
    }

    /// Collects container logs representations.
    #[instrument(skip_all, fields(name = pod.name_any(), namespace = pod.namespace(), group=self.group.to_string()), err)]
    async fn representations(&self, pod: &Pod) -> Result<Vec<Representation>, Whatever> {
        tracing::debug!("Collecting logs");

        let mut representations = vec![];

        let Some(spec) = pod.spec.as_ref() else {
            return Ok(representations);
        };

        let container_names = spec
            .init_containers
            .iter()
            .flatten()
            .chain(&spec.containers)
            .map(|container| &container.name)
            .chain(
                spec.ephemeral_containers
                    .iter()
                    .flatten()
                    .map(|container| &container.name),
            )
            .cloned();

        for container_name in container_names {
            let logs = match Api::<Pod>::namespaced(
                self.get_api().into(),
                pod.namespace().unwrap_or_default().as_ref(),
            )
            .logs(
                pod.name_any().as_str(),
                &log_params(self.group.clone(), container_name.clone(), self.logs_since),
            )
            .await
            {
                Ok(logs) => Ok(logs),
                // A 400 error indicates that no logs exist for this container.
                Err(kube::Error::Api(status)) if status.code == 400 => {
                    tracing::info!("No logs found for container {container_name}");
                    continue;
                }
                e => e,
            }
            .whatever_context("failed to read pod logs")?;

            representations.push(
                Representation::new()
                    .with_path(ArchivePath::logs_path(
                        pod,
                        TypeMeta::resource::<Pod>(),
                        match self.group {
                            LogSelection::Current => LogGroup::Current(Container(container_name)),
                            LogSelection::Previous => LogGroup::Previous(Container(container_name)),
                        },
                    ))
                    .with_data(logs.as_str()),
            );
        }

        Ok(representations)
    }

    fn get_api(&self) -> Api<Pod> {
        self.collectable.get_api()
    }

    #[allow(refining_impl_trait)]
    fn resource(&self) -> ApiResource {
        self.collectable.resource()
    }
}

#[cfg(test)]
mod test {
    use crate::scanners::interface::Extension;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use actix_web::{App, HttpResponse, HttpServer, web};
    use backon::{ConstantBuilder, Retryable};
    use k8s_openapi::{api::core::v1::Pod, serde_json};
    use kube::core::params::PostParams;
    use kube::{Api, Client};
    use tempfile::TempDir;
    use tokio::time::timeout;

    use crate::cli::{DEFAULT_OCI_BUFFER_SIZE, DebugPod};
    use crate::filters::filter::Include;
    use crate::gather::config::{GatherMode, Secrets};
    use crate::{
        filters::{
            filter::{FilterGroup, FilterList},
            namespace::Namespace,
        },
        gather::{
            config::Config,
            writer::{Archive, Encoding, Writer},
        },
        scanners::{interface::Collect, logs::LogSelection, objects::Objects},
    };

    use super::{Logs, log_params};

    #[test]
    fn log_params_since() {
        let params = log_params(
            LogSelection::Previous,
            "test".into(),
            Some(Duration::from_secs(3600)),
        );
        assert_eq!(params.since_seconds, Some(3600));
        assert_eq!(params.since_time, None);
        assert!(params.previous);

        let params = log_params(LogSelection::Current, "test".into(), None);
        assert_eq!(params.since_seconds, None);
        assert_eq!(
            params.since_time,
            Some(k8s_openapi::jiff::Timestamp::default())
        );
        assert!(!params.previous);
    }

    /// Answers log requests like an API server for a pod in which only some containers have logs.
    async fn pod_logs(query: web::Query<HashMap<String, String>>) -> HttpResponse {
        match query["container"].as_str() {
            container @ ("sidecar" | "waiting") => {
                HttpResponse::BadRequest().json(serde_json::json!({
                    "kind": "Status",
                    "apiVersion": "v1",
                    "status": "Failure",
                    "message": format!("container {container} has no logs"),
                    "reason": "BadRequest",
                    "code": 400,
                }))
            }
            container => HttpResponse::Ok().body(format!("log of {container}")),
        }
    }

    #[actix_web::test]
    async fn collect_logs_of_every_container() {
        let server = HttpServer::new(|| {
            App::new().route(
                "/api/v1/namespaces/default/pods/test/log",
                web::get().to(pod_logs),
            )
        })
        .workers(1)
        .bind(("127.0.0.1", 0))
        .expect("bind");
        let url = format!("http://{}", server.addrs()[0]);
        actix_web::rt::spawn(server.run());
        let client =
            Client::try_from(kube::Config::new(url.parse().expect("url"))).expect("client");

        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": { "name": "test", "namespace": "default" },
            "spec": {
                "initContainers": [{ "name": "init" }],
                "containers": [{ "name": "sidecar" }, { "name": "app" }, { "name": "waiting" }],
                "ephemeralContainers": [{ "name": "debugger" }],
            }
        }))
        .expect("Serialize");

        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let writer = Writer::new(
            &Archive::new(tmp_dir.path().join("crust-gather-test")),
            &Encoding::Path,
            None,
            None,
            DEFAULT_OCI_BUFFER_SIZE,
        )
        .await
        .expect("failed to create builder");
        let logs = Logs::new(
            Config {
                skip_logs_collection: false,
                client,
                filter: Arc::new(FilterGroup(vec![])),
                writer: writer.into(),
                secrets: Secrets::default(),
                mode: GatherMode::Collect,
                additional_logs: Vec::default(),
                duration: "1m".try_into().unwrap(),
                logs_since: None,
                systemd_units: Vec::default(),
                debug_pod: DebugPod::default(),
                disable_additional_logs: false,
                extension: Extension::Yaml,
            },
            LogSelection::Previous,
        );

        let collected: Vec<_> = logs
            .representations(&pod)
            .await
            .expect("Succeed")
            .iter()
            .map(|repr| (repr.path().to_string(), repr.data().to_string()))
            .collect();

        let expected = ["init", "app", "debugger"].map(|container| {
            (
                format!("namespaces/default/v1/pod/test/{container}/previous.log"),
                format!("log of {container}"),
            )
        });
        assert_eq!(collected, expected);
    }

    #[tokio::test]
    async fn collect_logs() {
        let test_env = envtest::Environment::default()
            .create()
            .await
            .expect("cluster");
        let filter = Namespace::<Include>::try_from("default").unwrap();

        let pod_api: Api<Pod> = Api::default_namespaced(test_env.client().expect("client"));

        let pod = timeout(
            Duration::new(10, 0),
            (|| async {
                pod_api
                    .create(
                        &PostParams::default(),
                        &serde_json::from_value(serde_json::json!({
                            "apiVersion": "v1",
                            "kind": "Pod",
                            "metadata": {
                                "name": "test",
                            },
                            "spec": {
                                "containers": [{
                                  "name": "test",
                                  "image": "test",
                                }],
                            }
                        }))
                        .expect("Serialize"),
                    )
                    .await
            })
            .retry(ConstantBuilder::default().with_delay(Duration::from_secs(1))),
        )
        .await
        .expect("Timeout")
        .expect("Pod to be created");

        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let file_path = tmp_dir.path().join("crust-gather-test");
        let repr = Logs {
            skip_logs_collection: false,
            logs_since: None,
            collectable: Objects::new_typed(Config {
                skip_logs_collection: false,
                client: test_env.client().expect("client"),
                filter: Arc::new(FilterGroup(vec![FilterList(vec![vec![filter].into()])])),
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
                secrets: Secrets::default(),
                mode: GatherMode::Collect,
                additional_logs: Vec::default(),
                duration: "1m".try_into().unwrap(),
                logs_since: None,
                systemd_units: Vec::default(),
                debug_pod: DebugPod::default(),
                disable_additional_logs: false,
                extension: Extension::Yaml,
            }),
            group: LogSelection::Current,
        }
        .representations(&pod)
        .await
        .expect("Succeed");

        let repr = repr[0].clone();
        assert_eq!(repr.data(), "");
    }
}
