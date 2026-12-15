use std::{fmt::Debug, sync::Arc};

use async_trait::async_trait;
use kube::Api;
use kube::core::{ApiResource, DynamicObject, ResourceExt};
use snafu::{ResultExt, Whatever};
use tokio::sync::Mutex;
use tracing::instrument;

use crate::gather::{
    config::{Config, Secrets},
    representation::{Representation, TypeMetaGetter},
    writer::Writer,
};
use crate::scanners::type_meta::TypeMetaDefaulter as _;

use super::{
    interface::{Collect, CollectError, Extension},
    objects::Objects,
};

#[derive(Clone, Debug)]
pub struct Dynamic {
    pub collectable: Objects<DynamicObject>,
}

impl Dynamic {
    #[must_use]
    pub fn new(config: Config, resource: ApiResource) -> Self {
        Self {
            collectable: Objects::new(config, resource),
        }
    }
}

#[async_trait]
impl Collect<DynamicObject> for Dynamic {
    fn get_secrets(&self) -> Secrets {
        self.collectable.get_secrets()
    }

    fn get_writer(&self) -> Arc<Mutex<Writer>> {
        self.collectable.get_writer()
    }

    fn filter(&self, obj: &DynamicObject) -> Result<bool, CollectError> {
        self.collectable.filter(obj)
    }

    fn extension(&self) -> Extension {
        self.collectable.extension
    }

    /// Converts the provided `DynamicObject` into a vector of Representation
    /// with YAML object data and output path for the object.
    #[instrument(skip_all, fields(
        kind = self.resource().to_type_meta().kind,
        apiVersion = self.resource().to_type_meta().api_version,
        name = object.name_any(),
        namespace = object.namespace(),
    ), err)]
    async fn representations(
        &self,
        object: &DynamicObject,
    ) -> Result<Vec<Representation>, Whatever> {
        tracing::debug!("Collecting representations");

        let mut object = object.clone();
        object.default_type_meta(self.resource().to_type_meta());

        Ok(vec![
            Representation::new()
                .with_path(self.path(&object))
                .with_data(
                    &self
                        .extension()
                        .string(&object)
                        .whatever_context("failed to serialize object")?,
                ),
        ])
    }

    fn get_api(&self) -> Api<DynamicObject> {
        self.collectable.get_api()
    }

    #[allow(refining_impl_trait)]
    fn resource(&self) -> ApiResource {
        self.collectable.resource()
    }
}

#[cfg(test)]
mod test {
    use std::collections::HashMap;
    use std::time::Duration;

    use backon::{ConstantBuilder, Retryable};
    use k8s_openapi::{api::core::v1::Pod, serde_json};
    use kube::core::{ApiResource, params::PostParams};

    use serde::Deserialize;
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
        scanners::{interface::Collect, objects::Objects},
    };

    use super::*;

    #[derive(Deserialize, Debug)]
    #[allow(dead_code)]
    struct NoDuplicate(
        #[serde(with = "::serde_with::rust::maps_duplicate_key_is_error")]
        pub  HashMap<String, Option<serde_json::Value>>,
    );

    #[tokio::test]
    async fn collect_dynamic_object() {
        let test_env = envtest::Environment::default()
            .create()
            .await
            .expect("cluster");
        let filter = Namespace::<Include>::try_from("default").unwrap();

        let api: Api<DynamicObject> = Api::default_namespaced_with(
            test_env.client().expect("client"),
            &ApiResource::erase::<Pod>(&()),
        );

        timeout(
            Duration::new(10, 0),
            (|| async {
                api.create(
                    &PostParams::default(),
                    &serde_json::from_value(serde_json::json!({
                        "apiVersion": "v1",
                        "kind": "Pod",
                        "metadata": {},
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
        let dynamic = Dynamic {
            collectable: Objects::new(
                Config {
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
                    skip_logs_collection: false,
                    extension: Extension::Yaml,
                },
                ApiResource::erase::<Pod>(&()),
            ),
        };

        let objects = dynamic.list().await.expect("list");
        let repr = dynamic.representations(&objects[0]).await.expect("Succeed");

        assert!(!repr[0].data().is_empty());
        serde_saphyr::from_str::<NoDuplicate>(repr[0].data()).expect("Success");
    }
}
