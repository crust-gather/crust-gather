use std::{
    fmt::{self, Debug},
    ops::Deref,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt, executor::block_on};
use k8s_openapi::{
    api::core::v1::{
        Container, ContainerState, ContainerStateTerminated, ContainerStatus, HostPathVolumeSource,
        Node, Pod, PodSpec, PodStatus, SecurityContext, Toleration, Volume, VolumeMount,
    },
    apimachinery::pkg::apis::meta::v1::{Status, Time},
    jiff::Timestamp,
    serde_json,
};
use kube::Api;
use kube::{
    api::TypeMeta,
    core::{
        ApiResource, ObjectMeta, ResourceExt, WatchEvent,
        params::{DeleteParams, PostParams, WatchParams},
        subresource::AttachParams,
    },
};
use scopeguard::{ScopeGuard, guard};
use serde::{Serialize, Serializer};
use snafu::{ResultExt, Snafu, Whatever};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::Mutex;
use tracing::instrument;

use crate::{
    cli::DebugPod,
    gather::{
        config::{Config, Secrets},
        representation::{self, ArchivePath, CustomLog, LogGroup, Representation},
        writer::Writer,
    },
};

use super::{
    interface::{Collect, CollectError, Extension},
    objects::Objects,
};

/// Failure of debug pod
#[derive(Debug, Snafu)]
#[snafu(visibility(pub))]
pub enum DebugPodError {
    #[snafu(display("Failed to create pod: {source:?}"))]
    Create { source: kube::Error },

    #[snafu(display("Failed to get pod: {source:?}"))]
    Get { source: kube::Error },
}

#[derive(Clone)]
pub struct HostLogs {
    pub disabled: bool,
    pub collectable: Objects<Node>,
    pub logs: Vec<CustomLog>,
    pub debug_pod: DebugPod,
}

#[derive(Serialize)]
pub struct HostLogsRepresentation {
    pub command: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub output: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub errors: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(flatten)]
    #[serde(serialize_with = "serialize_status_without_metadata")]
    pub status: Option<Status>,
}

fn serialize_status_without_metadata<S>(
    status: &Option<Status>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let Some(status) = status else {
        return serializer.serialize_none();
    };

    let mut value = serde_json::to_value(status).map_err(serde::ser::Error::custom)?;
    if let serde_json::Value::Object(ref mut object) = value {
        object.remove("metadata");
        object.remove("kind");
        object.remove("apiVersion");
    }

    value.serialize(serializer)
}

impl Debug for HostLogs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostLogs").finish()
    }
}

impl From<Config> for HostLogs {
    fn from(value: Config) -> Self {
        let mut logs = value.additional_logs.clone();
        for systemd_unit in &value.systemd_units {
            logs.push(systemd_unit_log(systemd_unit, value.logs_since));
        }

        Self {
            logs,
            debug_pod: value.debug_pod.clone(),
            disabled: value.disable_additional_logs,
            collectable: Objects::new_typed(value),
        }
    }
}

fn systemd_unit_log(systemd_unit: &str, since: Option<Duration>) -> CustomLog {
    let since = since
        .map(|since| format!(" --since=-{}s", since.as_secs()))
        .unwrap_or_default();
    CustomLog {
        path: systemd_unit.into(),
        command: format!(
            "chroot /host /bin/sh <<\"EOT\"\njournalctl -u {systemd_unit}{since}\nEOT"
        ),
    }
}

#[async_trait]
impl Collect<Node> for HostLogs {
    fn get_secrets(&self) -> Secrets {
        self.collectable.get_secrets()
    }

    fn get_writer(&self) -> Arc<Mutex<Writer>> {
        self.collectable.get_writer()
    }

    fn filter(&self, obj: &Node) -> Result<bool, CollectError> {
        self.collectable.filter(obj)
    }

    fn extension(&self) -> Extension {
        self.collectable.extension
    }

    /// Collects container logs representations.
    #[instrument(skip_all, fields(node = node.name_any()), err)]
    async fn representations(&self, node: &Node) -> Result<Vec<Representation>, Whatever> {
        if self.disabled {
            tracing::warn!("Host logs collection disabled, skipping...");
            return Ok(vec![]);
        }

        tracing::info!("Collecting host logs");

        let node_name = node.name_any();

        let pod = Self::get_template_pod(&self.debug_pod, node_name);
        // Only runs when the collection is cancelled, as `drop` cannot await the deletion.
        let on_cancel = guard((self.pod_api(), pod.name_any()), |(api, name)| {
            Self::delete_on_cancel(api, name);
        });

        let representations = self.collect_from_pod(&pod).await;

        // Disarm the guard after the deletion, so that cancelling the deletion does not
        // leave the pod behind.
        let _ = Self::delete(&self.pod_api(), &pod.name_any()).await;
        ScopeGuard::into_inner(on_cancel);

        representations
    }

    fn get_api(&self) -> Api<Node> {
        self.collectable.get_api()
    }

    #[allow(refining_impl_trait)]
    fn resource(&self) -> ApiResource {
        self.collectable.resource()
    }
}

impl HostLogs {
    fn pod_representation(
        &self,
        pod: &Pod,
        log_containers: Vec<String>,
    ) -> Result<Representation, Whatever> {
        let mut archive_pod = pod.clone();
        if let Some(spec) = archive_pod.spec.as_mut() {
            let template = spec.containers.first().cloned().unwrap_or_default();
            spec.containers = vec![];
            for container in &log_containers {
                spec.containers.push(Container {
                    name: container.clone(),
                    ..template.clone()
                });
            }
        }

        if let Some(status) = archive_pod.status.as_mut() {
            status.phase = Some("Succeeded".to_string());
            status.conditions = Some(vec![]);
            let mut container_statuses = vec![];
            for container in log_containers {
                container_statuses.push(ContainerStatus {
                    name: container,
                    ready: true,
                    state: Some(ContainerState {
                        terminated: Some(ContainerStateTerminated {
                            exit_code: 0,
                            reason: Some("Completed".to_string()),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                });
            }
            status.container_statuses = Some(container_statuses);
        }

        Ok(Representation::new()
            .with_path(ArchivePath::to_path(
                pod,
                TypeMeta::resource::<Pod>(),
                self.extension(),
            ))
            .with_data(
                &self
                    .extension()
                    .string(&archive_pod)
                    .whatever_context("failed to serialize pod")?,
            ))
    }

    async fn read_stream<R>(reader: Option<R>) -> Result<String, Whatever>
    where
        R: AsyncRead + Unpin,
    {
        let Some(mut reader) = reader else {
            return Ok(String::new());
        };

        let mut output = String::new();
        reader
            .read_to_string(&mut output)
            .await
            .whatever_context("failed to read stream")?;
        Ok(output)
    }

    fn pod_ready(pod: &Pod) -> bool {
        pod.status
            .as_ref()
            .and_then(|status| status.container_statuses.as_ref())
            .is_some_and(|statuses| statuses.iter().any(|status| status.ready))
    }

    fn get_template_pod(debug_pod: &DebugPod, node_name: String) -> Pod {
        Pod {
            metadata: ObjectMeta {
                name: Some(node_name.clone()),
                namespace: Some(
                    debug_pod
                        .namespace
                        .clone()
                        .unwrap_or_else(|| "default".to_string()),
                ),
                creation_timestamp: Some(Time(Timestamp::now())),
                ..Default::default()
            },
            spec: Some(PodSpec {
                node_name: Some(node_name),
                restart_policy: Some("Never".into()),
                dns_policy: Some("ClusterFirst".into()),
                enable_service_links: Some(true),
                host_ipc: Some(true),
                host_network: Some(true),
                host_pid: Some(true),
                automount_service_account_token: Some(false),
                tolerations: Some(vec![
                    Toleration {
                        operator: Some("Exists".into()),
                        ..Default::default()
                    },
                    Toleration {
                        operator: Some("Exists".into()),
                        key: Some("NoSchedule".into()),
                        ..Default::default()
                    },
                ]),
                containers: vec![Container {
                    name: "debug".into(),
                    stdin: Some(true),
                    tty: Some(true),
                    image: debug_pod.image.clone().or(Some("busybox".into())),
                    image_pull_policy: Some("IfNotPresent".into()),
                    volume_mounts: Some(vec![VolumeMount {
                        name: "host-root".into(),
                        mount_path: "/host".into(),
                        ..Default::default()
                    }]),
                    security_context: Some(SecurityContext {
                        privileged: Some(true),
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
                volumes: Some(vec![Volume {
                    name: "host-root".into(),
                    host_path: Some(HostPathVolumeSource {
                        path: "/".into(),
                        type_: Some(String::new()),
                    }),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            status: Some(PodStatus::default()),
        }
    }

    #[instrument(skip_all, fields(pod_name = pod.name_any()), err)]
    async fn get_or_create(&self, pod: Pod) -> Result<(), Whatever> {
        let api = Api::namespaced(
            self.get_api().into(),
            &pod.namespace().unwrap_or_else(|| "default".to_string()),
        );

        let found = api
            .get_opt(pod.name_any().as_str())
            .await
            .map_err(|e| DebugPodError::Get { source: e })
            .whatever_context("failed to get pod")?;

        if found.is_none() {
            tracing::info!("Creating user logs debug pod");
            api.create(&PostParams::default(), &pod)
                .await
                .map_err(|e| DebugPodError::Create { source: e })
                .whatever_context("failed to create pod")?;
        }

        Ok(())
    }

    fn pod_api(&self) -> Api<Pod> {
        Api::namespaced(
            self.get_api().into(),
            self.debug_pod.namespace.as_deref().unwrap_or("default"),
        )
    }

    #[instrument(skip_all, fields(pod_name = name, namespace = api.namespace()), err)]
    async fn delete(api: &Api<Pod>, name: &str) -> Result<(), Whatever> {
        api.delete(name, &DeleteParams::default().grace_period(0))
            .await
            .whatever_context("failed to delete pod")?;
        Ok(())
    }

    /// Deletes the debug pod of a cancelled collection.
    ///
    /// Blocks where another thread can drive the request, so the pod is gone before the
    /// process exits. Blocking the only thread of a runtime would deadlock, so the deletion
    /// runs in the background there.
    fn delete_on_cancel(api: Api<Pod>, name: String) {
        let delete = async move {
            let _ = Self::delete(&api, &name).await;
        };
        match Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::CurrentThread => {
                handle.spawn(delete);
            }
            _ => block_on(delete),
        }
    }

    async fn collect_from_pod(&self, pod: &Pod) -> Result<Vec<Representation>, Whatever> {
        self.get_or_create(pod.clone()).await?;

        let logs = self.logs.iter().map(|l| l.path.clone()).collect();
        let mut representations = vec![self.pod_representation(pod, logs)?];

        for log in self.logs.deref() {
            representations.extend(self.collect_logs(pod, log).await?);
        }

        Ok(representations)
    }

    #[instrument(skip_all, fields(pod_name = pod.name_any()), err)]
    async fn collect_logs(
        &self,
        pod: &Pod,
        custom_log: &CustomLog,
    ) -> Result<Vec<Representation>, Whatever> {
        tracing::info!("Waiting for pod to be running");

        let wp = WatchParams::default()
            .fields(format!("metadata.name={pod_name}", pod_name = pod.name_any()).as_str())
            .timeout(10);

        let api = Api::namespaced(
            self.get_api().into(),
            &pod.namespace().unwrap_or_else(|| "default".to_string()),
        );
        let mut stream = api
            .watch(&wp, "0")
            .await
            .whatever_context("failed to watch pod")?
            .boxed();
        while let Some(event) = stream
            .try_next()
            .await
            .whatever_context("failed to read watch stream")?
        {
            if let WatchEvent::Added(pod) | WatchEvent::Modified(pod) = event
                && Self::pod_ready(&pod)
            {
                break;
            }
        }

        Ok(vec![
            self.get_representation(
                pod,
                &custom_log.command,
                Self::custom_log_archive_path(pod, custom_log),
            )
            .await?,
        ])
    }

    fn custom_log_archive_path(pod: &Pod, custom_log: &CustomLog) -> ArchivePath {
        ArchivePath::logs_path(
            pod,
            TypeMeta::resource::<Pod>(),
            LogGroup::Current(representation::Container(custom_log.path.clone())),
        )
    }

    #[instrument(skip_all, fields(node = path.to_string()))]
    async fn get_representation(
        &self,
        pod: &Pod,
        command: &str,
        path: ArchivePath,
    ) -> Result<Representation, Whatever> {
        let api: Api<Pod> = Api::namespaced(
            self.get_api().into(),
            &pod.namespace().unwrap_or_else(|| "default".to_string()),
        );
        let args = vec!["sh", "-c", command];

        let mut attached = api
            .exec(
                &pod.name_any(),
                args.clone(),
                &AttachParams::default().stdout(true).stderr(true).tty(false),
            )
            .await
            .whatever_context("failed to exec in pod")?;

        let result = HostLogsRepresentation {
            command: command.to_string(),
            output: Self::read_stream(attached.stdout()).await?,
            errors: Self::read_stream(attached.stderr()).await?,
            status: match attached.take_status() {
                Some(status) => status.await,
                _ => None,
            },
        };
        attached
            .join()
            .await
            .whatever_context("failed to join pod exec")?;

        Ok(Representation::new().with_path(path).with_data(
            &self
                .extension()
                .string(&result)
                .whatever_context("failed to serialize result")?,
        ))
    }
}

#[cfg(test)]
mod test {
    use crate::scanners::interface::Extension;

    use std::sync::Arc;
    use tempfile::TempDir;

    use k8s_openapi::api::core::v1::PodStatus;
    use kube::api::DynamicObject;

    use crate::cli::DEFAULT_OCI_BUFFER_SIZE;
    use crate::filters::filter::{FilterGroup, FilterList, Include};
    use crate::filters::namespace::Namespace;
    use crate::gather::config::{GatherMode, Secrets};
    use crate::gather::writer::{Archive, Encoding, Writer};

    use super::*;

    #[tokio::test]
    async fn pod_representation_uses_regular_pod_archive_path() {
        let test_env = envtest::Environment::default()
            .create()
            .await
            .expect("cluster");
        let client = test_env.client().expect("client");
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let file_path = tmp_dir.path().join("test");
        let f = Namespace::<Include>::try_from("default").unwrap();
        let host_logs = HostLogs::from(Config {
            client,
            filter: Arc::new(FilterGroup(vec![FilterList(vec![vec![f].into()])])),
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
            debug_pod: DebugPod {
                namespace: Some("default".into()),
                ..Default::default()
            },
            disable_additional_logs: false,
            skip_logs_collection: false,
            extension: Extension::Json,
        });
        let pod = HostLogs::get_template_pod(
            &DebugPod {
                namespace: Some("default".into()),
                ..Default::default()
            },
            "worker-1".into(),
        );

        let representation = host_logs
            .pod_representation(&pod, vec!["kubelet-log-path".to_string()])
            .unwrap();
        let dynamic_pod: DynamicObject = serde_saphyr::from_str(representation.data()).unwrap();
        let archived_pod: Pod = serde_saphyr::from_str(representation.data()).unwrap();

        assert_eq!(
            representation.path(),
            ArchivePath::Namespaced("namespaces/default/v1/pod/worker-1.json".into())
        );
        assert!(pod.metadata.creation_timestamp.is_some());
        assert_eq!(dynamic_pod.types.unwrap(), TypeMeta::resource::<Pod>());
        assert_eq!(
            archived_pod
                .spec
                .unwrap()
                .containers
                .iter()
                .map(|container| container.name.as_str())
                .collect::<Vec<_>>(),
            vec!["kubelet-log-path"]
        );
        let pod_spec = pod.spec.unwrap();
        assert_eq!(pod_spec.automount_service_account_token, Some(false));
        let debug_container = pod_spec.containers.into_iter().next().unwrap();
        assert_eq!(debug_container.command, None);
        assert_eq!(debug_container.stdin, Some(true));
        assert_eq!(debug_container.tty, Some(true));
        assert_eq!(
            debug_container
                .security_context
                .as_ref()
                .and_then(|context| context.privileged),
            Some(true)
        );
    }

    #[test]
    fn pod_ready_waits_for_ready_container() {
        let mut pod = Pod {
            status: Some(PodStatus {
                container_statuses: Some(vec![ContainerStatus {
                    name: "debug".into(),
                    ready: true,
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(HostLogs::pod_ready(&pod));

        pod.status.as_mut().unwrap().container_statuses = Some(vec![ContainerStatus {
            name: "debug".into(),
            ready: false,
            ..Default::default()
        }]);
        assert!(!HostLogs::pod_ready(&pod));
    }

    #[test]
    fn systemd_unit_log_since() {
        assert_eq!(
            systemd_unit_log("kubelet", None).command,
            "chroot /host /bin/sh <<\"EOT\"\njournalctl -u kubelet\nEOT"
        );
        assert_eq!(
            systemd_unit_log("kubelet", Some(Duration::from_secs(3600))).command,
            "chroot /host /bin/sh <<\"EOT\"\njournalctl -u kubelet --since=-3600s\nEOT"
        );
    }

    #[test]
    fn user_log_archive_path_uses_virtual_pod_container_log() {
        let pod = HostLogs::get_template_pod(
            &DebugPod {
                namespace: Some("default".into()),
                ..Default::default()
            },
            "worker-1".into(),
        );
        let custom_log = CustomLog {
            path: "journal".into(),
            command: "journalctl -xe".into(),
        };

        assert_eq!(
            HostLogs::custom_log_archive_path(&pod, &custom_log),
            ArchivePath::Logs("namespaces/default/v1/pod/worker-1/journal/current.log".into())
        );
    }
}
