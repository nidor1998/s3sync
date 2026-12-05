use std::collections::HashSet;

use anyhow::{Result, anyhow};
use aws_sdk_s3::types::Object;
use tracing::{debug, error};

use crate::types::{ObjectKey, ObjectKeyMap, S3syncObject};

use super::stage::{SendResult, Stage};

pub struct DiffLister {
    base: Stage,
}

impl DiffLister {
    pub fn new(base: Stage) -> Self {
        Self { base }
    }

    /// `unlisted_keys` are the keys of the paths that the source listing did not find (see
    /// `StorageTrait::unlisted_keys()`).
    pub async fn list(
        &self,
        source_key_map: &ObjectKeyMap,
        target_key_map: &ObjectKeyMap,
        unlisted_keys: &[String],
    ) -> Result<()> {
        // This is special for test emulation.
        #[allow(clippy::collapsible_if)]
        if cfg!(e2e_test_dangerous_simulations) {
            panic_simulation(&self.base.config, "DiffLister::receive_and_filter");

            if is_error_simulation_point(&self.base.config, "DiffLister::receive_and_filter") {
                error!("error simulation point has been triggered.");
                return Err(anyhow::anyhow!(
                    "error simulation point has been triggered."
                ));
            }
        }

        debug!("diff generator has started.");

        let diff_set = generate_diff(source_key_map, target_key_map);

        self.check_unlisted_keys(&diff_set, unlisted_keys)?;

        for key in diff_set {
            if self.base.cancellation_token.is_cancelled() {
                debug!("list() canceled.");
                break;
            }

            if self.is_excluded(&key)? {
                let exclude_regex = self
                    .base
                    .config
                    .filter_config
                    .exclude_regex
                    .as_ref()
                    .unwrap()
                    .as_str();

                debug!(
                    key = key,
                    exclude_regex = exclude_regex,
                    "delete object filtered."
                );

                continue;
            }

            let object = S3syncObject::NotVersioning(
                Object::builder().set_key(Some(key.to_string())).build(),
            );

            if self.base.send(object).await? == SendResult::Closed {
                return Ok(());
            }
        }
        debug!("diff list has been completed.");

        Ok(())
    }

    /// Whether --filter-exclude-regex keeps the object from being deleted.
    ///
    /// We don't build a filter pipeline Because a filter pipeline is too complex for this operation.
    fn is_excluded(&self, key: &str) -> Result<bool> {
        if self.base.config.delete_excluded {
            return Ok(false);
        }

        let Some(exclude_regex) = self.base.config.filter_config.exclude_regex.as_ref() else {
            return Ok(false);
        };

        Ok(exclude_regex.is_match(key)?)
    }

    /// Fails before any object is deleted if an object to delete is at or under a path that the
    /// source listing did not find: the object may still exist in the source, e.g. on a disk
    /// that is not mounted, or in a directory renamed while listing.
    fn check_unlisted_keys(
        &self,
        diff_set: &HashSet<String>,
        unlisted_keys: &[String],
    ) -> Result<()> {
        if unlisted_keys.is_empty() {
            return Ok(());
        }

        // Source keys are compared with target keys as key map keys.
        let unlisted_keys: Vec<_> = unlisted_keys
            .iter()
            .map(|unlisted_key| self.base.config.key_map_key(unlisted_key))
            .collect();

        for key in diff_set {
            if self.is_excluded(key)? {
                continue;
            }

            let Some(unlisted_key) = unlisted_keys
                .iter()
                .find(|unlisted_key| is_key_under(key, unlisted_key))
            else {
                continue;
            };

            let path = if unlisted_key.is_empty() {
                "the source root".to_string()
            } else {
                format!("{unlisted_key:?}")
            };
            return Err(anyhow!(
                "{key:?} would be deleted, but {path} was not found while listing the source (removed while listing, or a symlink whose target is not found). It may still exist in the source, so nothing has been deleted."
            ));
        }

        Ok(())
    }
}

/// Whether the key is the unlisted key, or a key under it. An empty unlisted key is the listed
/// root, which every key is under.
fn is_key_under(key: &str, unlisted_key: &str) -> bool {
    unlisted_key.is_empty()
        || key
            .strip_prefix(unlisted_key)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

fn generate_diff(source_key_map: &ObjectKeyMap, target_key_map: &ObjectKeyMap) -> HashSet<String> {
    let source_key_map = source_key_map.lock().unwrap();
    let source_key_set: HashSet<&ObjectKey> = HashSet::from_iter(source_key_map.keys());

    let target_key_map = target_key_map.as_ref().lock().unwrap();
    let target_key_set: HashSet<&ObjectKey> = HashSet::from_iter(target_key_map.keys());

    let diff_to_delete = target_key_set.difference(&source_key_set);

    let mut diff_set = HashSet::new();
    for object_entry in diff_to_delete {
        if let ObjectKey::KeyString(key) = object_entry {
            diff_set.insert(key.to_string());
        } else {
            panic!("No KeyString found")
        }
    }

    diff_set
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
    use std::collections::HashMap;
    use std::sync::Mutex;

    use crate::types::{ObjectEntry, sha1_digest_from_key};
    use aws_sdk_s3::primitives::DateTime;
    use tracing_subscriber::EnvFilter;

    use super::*;

    #[test]
    fn generate_diff_test() {
        init_dummy_tracing_subscriber();

        let mut source_key_map = HashMap::new();
        source_key_map.insert(
            ObjectKey::KeyString("key1".to_string()),
            ObjectEntry {
                last_modified: DateTime::from_secs(1),
                content_length: 1,
                e_tag: None,
            },
        );
        source_key_map.insert(
            ObjectKey::KeyString("key3".to_string()),
            ObjectEntry {
                last_modified: DateTime::from_secs(1),
                content_length: 1,
                e_tag: None,
            },
        );
        source_key_map.insert(
            ObjectKey::KeyString("key5".to_string()),
            ObjectEntry {
                last_modified: DateTime::from_secs(1),
                content_length: 1,
                e_tag: None,
            },
        );

        let mut target_key_map = source_key_map.clone();
        target_key_map.insert(
            ObjectKey::KeyString("key2".to_string()),
            ObjectEntry {
                last_modified: DateTime::from_secs(1),
                content_length: 1,
                e_tag: None,
            },
        );
        target_key_map.insert(
            ObjectKey::KeyString("key4".to_string()),
            ObjectEntry {
                last_modified: DateTime::from_secs(1),
                content_length: 1,
                e_tag: None,
            },
        );

        let diff_set = generate_diff(
            &ObjectKeyMap::new(Mutex::new(source_key_map)),
            &ObjectKeyMap::new(Mutex::new(target_key_map)),
        );

        let expected_set = HashSet::from(["key2".to_string(), "key4".to_string()]);
        assert_eq!(diff_set, expected_set);
    }

    #[tokio::test]
    async fn list_cancelled_test() {
        use crate::Config;
        use crate::config::args::parse_from_args;
        use crate::pipeline::stage::Stage;
        use crate::types::token::create_pipeline_cancellation_token;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();

        // generate_diff returns keys present in the target but not the source, so the
        // target must hold a key that is missing from the source for a non-empty diff.
        let mut target_key_map = HashMap::new();
        target_key_map.insert(
            ObjectKey::KeyString("key1".to_string()),
            ObjectEntry {
                last_modified: DateTime::from_secs(1),
                content_length: 1,
                e_tag: None,
            },
        );
        let source_key_map = ObjectKeyMap::new(Mutex::new(HashMap::new()));
        let target_key_map = ObjectKeyMap::new(Mutex::new(target_key_map));

        let stage = Stage::new(
            config,
            None,
            None,
            None,
            None,
            cancellation_token.clone(),
            Arc::new(AtomicBool::new(false)),
        );
        let diff_lister = DiffLister::new(stage);

        // Cancel before running so the in-loop cancellation branch is taken.
        cancellation_token.cancel();

        assert!(
            diff_lister
                .list(&source_key_map, &target_key_map, &[])
                .await
                .is_ok()
        );
    }

    #[test]
    #[should_panic]
    fn generate_diff_panic_test() {
        init_dummy_tracing_subscriber();

        let mut source_key_map = HashMap::new();
        source_key_map.insert(
            ObjectKey::KeyString("key1".to_string()),
            ObjectEntry {
                last_modified: DateTime::from_secs(1),
                content_length: 1,
                e_tag: None,
            },
        );

        let mut target_key_map = source_key_map.clone();
        target_key_map.insert(
            ObjectKey::KeySHA1Digest(sha1_digest_from_key("test")),
            ObjectEntry {
                last_modified: DateTime::from_secs(1),
                content_length: 1,
                e_tag: None,
            },
        );

        generate_diff(
            &ObjectKeyMap::new(Mutex::new(source_key_map)),
            &ObjectKeyMap::new(Mutex::new(target_key_map)),
        );
    }

    fn build_delete_test_config(exclude_regex: &str) -> crate::Config {
        use crate::Config;
        use crate::config::args::parse_from_args;

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--delete",
            "--filter-exclude-regex",
            exclude_regex,
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        Config::try_from(parse_from_args(args).unwrap()).unwrap()
    }

    fn build_key_map(keys: &[&str]) -> ObjectKeyMap {
        let mut key_map = HashMap::new();
        for key in keys {
            key_map.insert(
                ObjectKey::KeyString(key.to_string()),
                ObjectEntry {
                    last_modified: DateTime::from_secs(1),
                    content_length: 1,
                    e_tag: None,
                },
            );
        }
        ObjectKeyMap::new(Mutex::new(key_map))
    }

    /// Runs the DiffLister with an empty source and returns its result and the keys it sent for
    /// deletion.
    async fn list_diff(
        exclude_regex: &str,
        target_keys: &[&str],
        unlisted_keys: &[String],
    ) -> (Result<()>, HashSet<String>) {
        use crate::pipeline::stage::Stage;
        use crate::types::token::create_pipeline_cancellation_token;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
        let stage = Stage::new(
            build_delete_test_config(exclude_regex),
            None,
            None,
            None,
            Some(sender),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        );
        let diff_lister = DiffLister::new(stage);

        let result = diff_lister
            .list(
                &build_key_map(&[]),
                &build_key_map(target_keys),
                unlisted_keys,
            )
            .await;

        let mut sent_keys = HashSet::new();
        while let Ok(object) = receiver.try_recv() {
            sent_keys.insert(object.key().to_string());
        }
        (result, sent_keys)
    }

    #[tokio::test]
    async fn list_fails_before_deleting_an_object_under_an_unlisted_key() {
        init_dummy_tracing_subscriber();

        // cache/keep.dat is not excluded, and the source listing could not list cache, so the
        // object may still exist in the source: nothing is deleted.
        let (result, sent_keys) = list_diff(
            "^cache/tmp",
            &["cache/keep.dat", "cache/tmp.dat", "stale.dat"],
            &["cache".to_string()],
        )
        .await;

        assert!(result.is_err());
        assert!(sent_keys.is_empty());
    }

    #[tokio::test]
    async fn list_deletes_when_every_object_under_an_unlisted_key_is_excluded() {
        init_dummy_tracing_subscriber();

        let (result, sent_keys) = list_diff(
            "^cache/",
            &["cache/keep.dat", "cache/tmp.dat", "cachex.dat", "stale.dat"],
            &["cache".to_string()],
        )
        .await;

        assert!(result.is_ok(), "{result:?}");
        assert_eq!(
            sent_keys,
            HashSet::from(["cachex.dat".to_string(), "stale.dat".to_string()])
        );
    }

    #[tokio::test]
    async fn list_fails_before_deleting_an_object_under_an_unlisted_root() {
        init_dummy_tracing_subscriber();

        // The source root itself could not be listed: every object is under it.
        let (result, sent_keys) = list_diff(
            "^cache/",
            &["cache/keep.dat", "stale.dat"],
            &[String::new()],
        )
        .await;

        assert!(result.is_err());
        assert!(sent_keys.is_empty());

        // Nothing is deleted if every object is excluded.
        let (result, sent_keys) = list_diff("^cache/", &["cache/keep.dat"], &[String::new()]).await;

        assert!(result.is_ok(), "{result:?}");
        assert!(sent_keys.is_empty());
    }

    #[test]
    fn is_key_under_test() {
        assert!(is_key_under("cache", "cache"));
        assert!(is_key_under("cache/keep.dat", "cache"));
        assert!(is_key_under("cache/sub/keep.dat", "cache"));
        assert!(!is_key_under("cachex.dat", "cache"));
        assert!(!is_key_under("cach", "cache"));
        assert!(is_key_under("stale.dat", ""));
        assert!(is_key_under("dir/cache/keep.dat", "dir/cache"));
        assert!(!is_key_under("cache/keep.dat", "dir/cache"));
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
