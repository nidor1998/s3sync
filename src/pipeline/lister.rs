use anyhow::Result;
use tracing::{debug, error};

use super::stage::Stage;

pub struct ObjectLister {
    base: Stage,
}

impl ObjectLister {
    pub fn new(base: Stage) -> Self {
        Self { base }
    }

    pub async fn list_source(&self, max_keys: i32) -> Result<()> {
        // This is special for test emulation.
        #[allow(clippy::collapsible_if)]
        if cfg!(e2e_test_dangerous_simulations) {
            panic_simulation(&self.base.config, "ObjectLister::list_source");

            if is_error_simulation_point(&self.base.config, "ObjectLister::list_source") {
                error!("error simulation point has been triggered.");
                return Err(anyhow::anyhow!(
                    "error simulation point has been triggered."
                ));
            }
        }

        debug!("list source objects has started.");

        if self.base.config.enable_versioning || self.base.config.point_in_time.is_some() {
            self.base
                .source
                .as_ref()
                .unwrap()
                .list_object_versions(
                    self.base.sender.as_ref().unwrap(),
                    max_keys,
                    self.base.config.warn_as_error,
                )
                .await?;
        } else {
            self.base
                .source
                .as_ref()
                .unwrap()
                .list_objects(
                    self.base.sender.as_ref().unwrap(),
                    max_keys,
                    self.base.config.warn_as_error,
                    self.base.config.sync_with_delete,
                )
                .await?;
        }

        debug!("list source objects has been completed.");
        Ok(())
    }

    pub async fn list_target(&self, max_keys: i32) -> Result<()> {
        // This is special for test emulation.
        #[allow(clippy::collapsible_if)]
        if cfg!(e2e_test_dangerous_simulations) {
            panic_simulation(&self.base.config, "ObjectLister::list_target");

            if is_error_simulation_point(&self.base.config, "ObjectLister::list_target") {
                error!("error simulation point has been triggered.");
                return Err(anyhow::anyhow!(
                    "error simulation point has been triggered."
                ));
            }
        }

        debug!("list target objects has started.");
        self.base
            .target
            .as_ref()
            .unwrap()
            .list_objects(
                self.base.sender.as_ref().unwrap(),
                max_keys,
                self.base.config.warn_as_error,
                // Only the source listing decides what --delete deletes. A file skipped in the
                // target listing only means one fewer deletion, so it is not fatal.
                false,
            )
            .await?;
        debug!("list target objects has been completed.");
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
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::Config;
    use crate::config::args::parse_from_args;
    use crate::pipeline::storage_factory::create_storage_pair;
    use crate::storage::StoragePair;
    use crate::types::S3syncObject;
    use crate::types::token::create_pipeline_cancellation_token;

    // Lists a local directory that contains an unreadable subdirectory, as the source or as the
    // target of a sync with --delete. Returns the listing result and whether the pipeline has been
    // cancelled.
    #[cfg(target_family = "unix")]
    async fn list_with_denied_dir(list_source: bool) -> (Result<()>, bool) {
        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let listed_dir = if list_source {
            &source_dir
        } else {
            &target_dir
        };
        let denied_dir = listed_dir.path().join("denied");
        fs::create_dir(&denied_dir).unwrap();
        fs::write(denied_dir.join("a.dat"), b"data").unwrap();

        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--delete",
            "--max-parallel-listings",
            "1",
            source_path.as_str(),
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _stats_receiver) = async_channel::unbounded();
        let has_warning = Arc::new(AtomicBool::new(false));
        let StoragePair { source, target } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            has_warning.clone(),
        )
        .await;
        let (sender, _receiver) = async_channel::bounded::<S3syncObject>(1000);
        let lister = ObjectLister::new(Stage::new(
            config,
            Some(source),
            Some(target),
            None,
            Some(sender),
            cancellation_token.clone(),
            has_warning.clone(),
        ));

        let mut permissions = fs::metadata(&denied_dir).unwrap().permissions();
        permissions.set_mode(0o000);
        fs::set_permissions(&denied_dir, permissions.clone()).unwrap();

        let result = if list_source {
            lister.list_source(1000).await
        } else {
            lister.list_target(1000).await
        };

        permissions.set_mode(0o755);
        fs::set_permissions(&denied_dir, permissions).unwrap();

        assert!(has_warning.load(Ordering::SeqCst));
        (result, cancellation_token.is_cancelled())
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_source_with_delete_fails_on_listing_error() {
        // --delete must never start from an incomplete source listing.
        let (result, cancelled) = list_with_denied_dir(true).await;
        assert!(result.is_err());
        assert!(cancelled);
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_target_with_delete_skips_listing_error() {
        // An incomplete target listing only means fewer deletions.
        let (result, cancelled) = list_with_denied_dir(false).await;
        assert!(result.is_ok());
        assert!(!cancelled);
    }
}
