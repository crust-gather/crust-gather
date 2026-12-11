use crate::{
    filters::filter::Filter,
    gather::{
        config::{Config, Secrets},
        representation::TypeMetaGetter,
        writer::Writer,
    },
};
use async_trait::async_trait;

use kube::Api;
use kube::core::{ApiResource, GroupVersionKind, Resource};
use tokio::sync::Mutex;
use tracing::instrument;

use std::{fmt::Debug, sync::Arc};

use super::interface::{Collect, CollectError, Extension, ResourceThreadSafe};

#[derive(Clone)]
pub struct Objects<R: Resource> {
    pub api: Api<R>,
    pub filter: Arc<dyn Filter<R>>,
    pub resource: ApiResource,
    pub extension: Extension,
    secrets: Secrets,
    writer: Arc<Mutex<Writer>>,
}

impl<R: ResourceThreadSafe> Debug for Objects<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Object")
            .field("resource", &self.resource.kind)
            .finish_non_exhaustive()
    }
}

impl<R> Objects<R>
where
    R: Resource<DynamicType = ApiResource> + ResourceThreadSafe,
{
    #[must_use]
    pub fn new(config: Config, resource: ApiResource) -> Self {
        Self {
            api: Api::all_with(config.client, &resource),
            filter: config.filter,
            extension: config.extension,
            writer: config.writer,
            secrets: config.secrets,
            resource,
        }
    }
}

impl<R> Objects<R>
where
    R: ResourceThreadSafe,
    R::DynamicType: Default,
{
    #[must_use]
    pub fn new_typed(config: Config) -> Self {
        Self {
            api: Api::all(config.client),
            filter: config.filter,
            writer: config.writer,
            secrets: config.secrets,
            extension: config.extension,
            resource: ApiResource::erase::<R>(&Default::default()),
        }
    }
}

#[async_trait]
/// Collects default representations for Kubernetes API objects of any type.
impl<R: ResourceThreadSafe> Collect<R> for Objects<R> {
    fn get_secrets(&self) -> Secrets {
        self.secrets.clone()
    }

    fn get_writer(&self) -> Arc<Mutex<Writer>> {
        self.writer.clone()
    }

    fn extension(&self) -> Extension {
        self.extension
    }

    #[instrument(skip_all, fields(kind = self.resource().to_type_meta().kind, apiVersion = self.resource().to_type_meta().api_version), err)]
    fn filter(&self, obj: &R) -> Result<bool, CollectError> {
        Ok(self.filter.filter(
            &GroupVersionKind::try_from(self.resource().to_type_meta())
                .map_err(|e| CollectError::GroupVersion { source: e })?,
            obj,
        ))
    }

    #[instrument(skip_all, fields(
        kind = self.resource().to_type_meta().kind,
        apiVersion = self.resource().to_type_meta().api_version,
    ))]
    fn get_api(&self) -> Api<R> {
        tracing::debug!("Collecting resources");
        self.api.clone()
    }

    #[allow(refining_impl_trait)]
    fn resource(&self) -> ApiResource {
        self.resource.clone()
    }
}

#[cfg(test)]
mod test {
    use crate::scanners::interface::Extension;
    use backon::{ConstantBuilder, Retryable};

    use k8s_openapi::{
        api::core::v1::{self, Pod},
        serde_json,
    };
    use kube::Api;
    use kube::core::{ApiResource, DynamicObject, params::PostParams};

    use crate::{
        cli::{DEFAULT_OCI_BUFFER_SIZE, DebugPod},
        filters::{
            filter::{FilterGroup, FilterList, Include},
            namespace::Namespace,
        },
        gather::{
            config::{Config, GatherMode, Secrets},
            representation::ArchivePath,
            writer::{Archive, Encoding, Writer},
        },
        scanners::{interface::Collect, objects::Objects},
    };
    use tokio::time::timeout;

    use std::{sync::Arc, time::Duration};

    #[tokio::test]
    async fn collect_pod() {
        let test_env = envtest::Environment::default()
            .create()
            .await
            .expect("cluster");
        let client = test_env.client().expect("client");

        let filter = Namespace::<Include>::try_from("default").unwrap();

        let pod_api: Api<Pod> = Api::default_namespaced(client.clone());
        timeout(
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
        .unwrap();

        let api: Api<DynamicObject> =
            Api::default_namespaced_with(client.clone(), &ApiResource::erase::<Pod>(&()));
        let pod = api.get("test").await.unwrap();
        let repr = Objects::new(
            Config {
                client,
                filter: Arc::new(FilterGroup(vec![FilterList(vec![vec![filter].into()])])),
                writer: Writer::new(
                    &Archive::new("crust-gather".into()),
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
                skip_logs_collection: false,
                extension: Extension::Json,
            },
            ApiResource::erase::<Pod>(&()),
        )
        .representations(&pod)
        .await
        .expect("Succeed");

        let repr = &repr[0];

        let existing_pod: Pod = serde_saphyr::from_str(repr.data()).unwrap();
        assert_eq!(existing_pod.spec.unwrap().containers[0].name, "test");
    }

    #[tokio::test]
    async fn test_path_cluster_scoped() {
        let test_env = envtest::Environment::default()
            .create()
            .await
            .expect("cluster");
        let client = test_env.client().expect("client");

        let obj = DynamicObject::new("test", &ApiResource::erase::<v1::Namespace>(&()));

        let collectable = Objects::new(
            Config {
                client,
                filter: Arc::new(FilterGroup(vec![FilterList(vec![])])),
                writer: Writer::new(
                    &Archive::new("crust-gather".into()),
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
                skip_logs_collection: false,
                extension: Extension::Json,
            },
            ApiResource::erase::<v1::Namespace>(&()),
        );

        let expected = ArchivePath::Cluster("cluster/v1/namespace/test.json".into());
        let actual = collectable.path(&obj);

        assert_eq!(expected, actual);
    }

    #[tokio::test]
    async fn test_path_namespaced() {
        let test_env = envtest::Environment::default()
            .create()
            .await
            .expect("cluster");
        let client = test_env.client().expect("client");

        let obj = DynamicObject::new("test", &ApiResource::erase::<Pod>(&())).within("default");

        let collectable = Objects::new(
            Config {
                client,
                filter: Arc::new(FilterGroup(vec![FilterList(vec![])])),
                writer: Writer::new(
                    &Archive::new("crust-gather".into()),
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
                skip_logs_collection: false,
                extension: Extension::Json,
            },
            ApiResource::erase::<Pod>(&()),
        );

        let expected = ArchivePath::Namespaced("namespaces/default/v1/pod/test.json".into());
        let actual = collectable.path(&obj);

        assert_eq!(expected, actual);
    }
}
