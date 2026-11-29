use crate::types::datetime::{Rfc3339Ext, to_time_millis};
use anyhow::Result;
use tracing::{debug, error};

use crate::types::ObjectVersions;

use super::stage::Stage;

pub struct ObjectPointInTimeResolver {
    base: Stage,
}

const FILTER_NAME: &str = "ObjectPointInTimeResolver";

impl ObjectPointInTimeResolver {
    pub fn new(base: Stage) -> Self {
        Self { base }
    }

    pub async fn resolve(&self) -> Result<()> {
        // This is special for test emulation.
        #[allow(clippy::collapsible_if)]
        if cfg!(e2e_test_dangerous_simulations) {
            panic_simulation(
                &self.base.config,
                "ObjectPointInTimeResolver::receive_and_filter",
            );

            if is_error_simulation_point(
                &self.base.config,
                "ObjectPointInTimeResolver::receive_and_filter",
            ) {
                error!("error simulation point has been triggered.");
                return Err(anyhow::anyhow!(
                    "error simulation point has been triggered."
                ));
            }
        }

        debug!("object point-in-time resolver has started.");

        let mut object_versions = ObjectVersions::new();
        let mut previous_key = "".to_string();

        loop {
            tokio::select! {
                result = self.base.receiver.as_ref().unwrap().recv() => {
                    match result {
                        Ok(object) => {
                            let key = object.key().to_string();

                            if !previous_key.is_empty() && previous_key != key {
                                if !object_versions.is_empty() {
                                    self.send_resolved_version(&object_versions).await?;
                                }
                                object_versions.clear()
                            }

                            let last_modified = to_time_millis(object.last_modified())?;

                            let version_id = if !object.is_delete_marker() {
                                object.version_id().unwrap().to_string()
                            } else {
                                "".to_string()
                            };

                            if self.base.config.point_in_time.unwrap() < last_modified {
                                debug!(
                                    name = FILTER_NAME,
                                    key = key,
                                    version_id = version_id,
                                    delete_marker = object.is_delete_marker(),
                                    last_modified = last_modified.to_rfc3339(),
                                    point_in_time = self.base.config.point_in_time.unwrap().to_rfc3339(),
                                    "object is filtered out by point-in-time."
                                );
                                continue;
                            }

                            object_versions.clear();
                            if object.is_delete_marker() {
                                debug!(
                                    name = FILTER_NAME,
                                    key = key,
                                    version_id = version_id,
                                    delete_marker = object.is_delete_marker(),
                                    last_modified = last_modified.to_rfc3339(),
                                    point_in_time = self.base.config.point_in_time.unwrap().to_rfc3339(),
                                    "object is a delete marker and will not be included in the versions."
                                );
                            } else {
                                object_versions.push(object);
                            }

                            previous_key = key;
                        },
                        Err(_) => {
                            if !object_versions.is_empty() {
                                self.send_resolved_version(&object_versions).await?;
                            }

                            debug!("object point-in-time resolver has been completed.");
                            return Ok(());
                        }
                    }
                },
                _ = self.base.cancellation_token.cancelled() => {
                    debug!("object point-in-time resolver has been cancelled.");
                    return Ok(());
                }
            }
        }
    }

    // Sends the version resolved at the point in time unpacked, so that the filters see the
    // resolved version itself. The pipeline packs it after filtering.
    async fn send_resolved_version(&self, object_versions: &ObjectVersions) -> Result<()> {
        // At most one version (the latest at the point in time) is kept per key.
        for object in object_versions {
            self.base.send(object.clone()).await?;
        }
        Ok(())
    }
}

fn panic_simulation(config: &crate::Config, panic_simulation_point: &str) {
    const PANIC_DANGEROUS_SIMULATION_ENV: &str = "S3SYNC_PANIC_DANGEROUS_SIMULATION";
    const PANIC_DANGEROUS_SIMULATION_ENV_ALLOW: &str = "ALLOW";

    if std::env::var(PANIC_DANGEROUS_SIMULATION_ENV)
        .is_ok_and(|v| v == PANIC_DANGEROUS_SIMULATION_ENV_ALLOW)
        && config
            .panic_simulation_point
            .as_ref()
            .is_some_and(|point| point == panic_simulation_point)
    {
        panic!(
            "panic simulation has been triggered. This message should not be shown in the production.",
        );
    }
}

fn is_error_simulation_point(config: &crate::Config, error_simulation_point: &str) -> bool {
    const ERROR_DANGEROUS_SIMULATION_ENV: &str = "S3SYNC_ERROR_DANGEROUS_SIMULATION";
    const ERROR_DANGEROUS_SIMULATION_ENV_ALLOW: &str = "ALLOW";

    std::env::var(ERROR_DANGEROUS_SIMULATION_ENV)
        .is_ok_and(|v| v == ERROR_DANGEROUS_SIMULATION_ENV_ALLOW)
        && config
            .error_simulation_point
            .as_ref()
            .is_some_and(|point| point == error_simulation_point)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;
    use crate::config::args::parse_from_args;
    use crate::types::S3syncObject;
    use crate::types::token::create_pipeline_cancellation_token;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use tracing_subscriber::EnvFilter;

    #[tokio::test]
    async fn resolve_cancelled_test() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();

        // Keep the sender half alive so recv() blocks and the select! races the
        // cancellation branch instead of completing on a closed channel.
        let (_sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
        let (next_sender, _next_receiver) = async_channel::bounded::<S3syncObject>(1000);

        let stage = Stage::new(
            config,
            None,
            None,
            Some(receiver),
            Some(next_sender),
            cancellation_token.clone(),
            Arc::new(AtomicBool::new(false)),
        );
        let resolver = ObjectPointInTimeResolver::new(stage);

        cancellation_token.cancel();

        assert!(resolver.resolve().await.is_ok());
    }

    fn init_dummy_tracing_subscriber() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                EnvFilter::try_from_default_env()
                    .or_else(|_| EnvFilter::try_new("dummy=trace"))
                    .unwrap(),
            )
            .try_init();
    }
}
