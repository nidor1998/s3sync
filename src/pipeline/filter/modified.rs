use crate::types::datetime::to_rfc3339_millis;
use anyhow::Result;
use async_trait::async_trait;
use aws_sdk_s3::primitives::DateTime;
use std::borrow::Cow;
use tracing::debug;

use crate::config::FilterConfig;
use crate::pipeline::filter::{ObjectFilter, ObjectFilterBase};
use crate::pipeline::stage::Stage;
use crate::storage::e_tag_verify::normalize_e_tag;
use crate::storage::local::fs_util;
use crate::types::{ObjectKey, ObjectKeyMap, S3syncObject, sha1_digest_from_key};

pub struct TargetModifiedFilter<'a> {
    base: ObjectFilterBase<'a>,
}

const FILTER_NAME: &str = "TargetModifiedFilter";

impl TargetModifiedFilter<'_> {
    pub fn new(base: Stage, target_key_map: Option<ObjectKeyMap>) -> Self {
        Self {
            base: ObjectFilterBase {
                base,
                target_key_map,
                name: FILTER_NAME,
            },
        }
    }
}

#[async_trait]
impl ObjectFilter for TargetModifiedFilter<'_> {
    async fn filter(&self) -> Result<()> {
        let config = &self.base.base.config;
        let filter_fn: ModifiedFilterFn = if config.filter_config.check_size {
            is_modified_from_size
        } else if config.filter_config.check_etag && !config.transfer_config.auto_chunksize {
            is_modified_from_e_tag
        } else if config.filter_config.check_checksum_algorithm.is_some()
            || (config.filter_config.check_etag && config.transfer_config.auto_chunksize)
        {
            // check etag will be done within the head object checker
            always_modified
        } else {
            is_modified_from_timestamp
        };

        let target_is_local = config.is_target_local();
        self.base
            .filter(move |object, filter_config, target_key_map| {
                is_modified_with_key_map_key(
                    filter_fn,
                    target_is_local,
                    object,
                    filter_config,
                    target_key_map,
                )
            })
            .await
    }
}

type ModifiedFilterFn = fn(&S3syncObject, &FilterConfig, &ObjectKeyMap) -> bool;

// A local target lists a file under a normalized key (see `Config::key_map_key()`), so the
// source object is looked up in the target key map with that key.
fn is_modified_with_key_map_key(
    filter_fn: ModifiedFilterFn,
    target_is_local: bool,
    object: &S3syncObject,
    filter_config: &FilterConfig,
    target_key_map: &ObjectKeyMap,
) -> bool {
    if target_is_local && let Cow::Owned(key) = fs_util::key_listed_by_local_storage(object.key()) {
        let mut object = object.clone();
        match &mut object {
            S3syncObject::NotVersioning(object) => object.key = Some(key),
            S3syncObject::Versioning(object) => object.key = Some(key),
            S3syncObject::DeleteMarker(marker) => marker.key = Some(key),
            S3syncObject::PackedVersions(packed) => packed.key = key,
        }
        return filter_fn(&object, filter_config, target_key_map);
    }

    filter_fn(object, filter_config, target_key_map)
}

fn is_modified_from_timestamp(
    object: &S3syncObject,
    _: &FilterConfig,
    target_key_map: &ObjectKeyMap,
) -> bool {
    let target_key_map_map = target_key_map.lock().unwrap();
    let key = object.key();
    let source_last_modified_date = object.last_modified();

    let result = target_key_map_map.get(&ObjectKey::KeySHA1Digest(sha1_digest_from_key(key)));
    if let Some(entry) = result {
        return filter_last_modified(key, source_last_modified_date, &entry.last_modified);
    }

    let result = target_key_map_map.get(&ObjectKey::KeyString(key.to_string()));
    if let Some(entry) = result {
        return filter_last_modified(key, source_last_modified_date, &entry.last_modified);
    }

    true
}

fn filter_last_modified(
    key: &str,
    source_last_modified_date: &DateTime,
    target_last_modified_date: &DateTime,
) -> bool {
    let modified =
        is_source_last_modified_date_newer(source_last_modified_date, target_last_modified_date);
    if !modified {
        let source_last_modified = to_rfc3339_millis(source_last_modified_date);
        let target_last_modified = to_rfc3339_millis(target_last_modified_date);

        debug!(
            name = FILTER_NAME,
            source_last_modified = source_last_modified,
            target_last_modified = target_last_modified,
            key = key,
            "object filtered."
        );
    }

    modified
}

fn is_source_last_modified_date_newer(
    source_last_modified_date: &DateTime,
    target_last_modified_date: &DateTime,
) -> bool {
    // GetObjectOutput doesn't have nanos
    target_last_modified_date.secs() < source_last_modified_date.secs()
}

fn is_modified_from_size(
    object: &S3syncObject,
    _: &FilterConfig,
    target_key_map: &ObjectKeyMap,
) -> bool {
    let target_key_map_map = target_key_map.lock().unwrap();
    let key = object.key();

    let result = target_key_map_map.get(&ObjectKey::KeySHA1Digest(sha1_digest_from_key(key)));
    if let Some(entry) = result {
        let modified = entry.content_length != object.size();
        if !modified {
            debug!(
                name = FILTER_NAME,
                content_length = entry.content_length,
                key = key,
                "object filtered(same size)."
            );
        }
        return modified;
    }

    let result = target_key_map_map.get(&ObjectKey::KeyString(key.to_string()));
    if let Some(entry) = result {
        let modified = entry.content_length != object.size();
        if !modified {
            debug!(
                name = FILTER_NAME,
                content_length = entry.content_length,
                key = key,
                "object filtered(same size)."
            );
        }
        return modified;
    }

    true
}

fn is_modified_from_e_tag(
    object: &S3syncObject,
    _: &FilterConfig,
    target_key_map: &ObjectKeyMap,
) -> bool {
    let locked_target_key_map = target_key_map.lock().unwrap();
    let key = object.key();

    let mut result =
        locked_target_key_map.get(&ObjectKey::KeySHA1Digest(sha1_digest_from_key(key)));
    if result.is_none() {
        result = locked_target_key_map.get(&ObjectKey::KeyString(key.to_string()));
    }

    if let Some(entry) = result {
        let source_e_tag = normalize_e_tag(&Some(object.e_tag().unwrap().to_string()));
        let target_e_tag = normalize_e_tag(&Some(entry.e_tag.clone().unwrap()));

        let source_last_modified = to_rfc3339_millis(object.last_modified());
        let target_last_modified = to_rfc3339_millis(&entry.last_modified);

        if source_e_tag == target_e_tag {
            debug!(
                name = FILTER_NAME,
                source_e_tag = source_e_tag,
                target_e_tag = target_e_tag,
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = object.size(),
                target_size = entry.content_length,
                key = key,
                "object filtered. ETags are the same."
            );
            return false;
        } else {
            debug!(
                name = FILTER_NAME,
                source_e_tag = source_e_tag,
                target_e_tag = target_e_tag,
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = object.size(),
                target_size = entry.content_length,
                key = key,
                "ETags are different."
            );
        }

        return true;
    }

    true
}

fn always_modified(_: &S3syncObject, _: &FilterConfig, _: &ObjectKeyMap) -> bool {
    true
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use super::*;
    use crate::callback::filter_manager::FilterManager;
    use crate::config::FilterConfig;
    use crate::types::{ObjectEntry, PackedObjectVersions, S3syncObject};
    use aws_sdk_s3::primitives::DateTime;
    use aws_sdk_s3::types::{DeleteMarkerEntry, Object, ObjectVersion};
    use tracing_subscriber::EnvFilter;

    #[tokio::test]
    async fn not_modified_sha1() {
        init_dummy_tracing_subscriber();

        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("test")
                .last_modified(DateTime::from_secs(1))
                .build(),
        );

        let config = FilterConfig {
            before_time: None,
            after_time: None,
            remove_modified_filter: false,
            check_size: false,
            check_etag: false,
            check_mtime_and_etag: false,
            check_checksum_algorithm: None,
            check_mtime_and_additional_checksum: None,
            include_regex: None,
            exclude_regex: None,
            include_content_type_regex: None,
            exclude_content_type_regex: None,
            include_metadata_regex: None,
            exclude_metadata_regex: None,
            include_tag_regex: None,
            exclude_tag_regex: None,
            larger_size: None,
            smaller_size: None,
            filter_manager: FilterManager::new(),
        };

        assert!(is_modified_from_timestamp(
            &object,
            &config,
            &ObjectKeyMap::new(Mutex::new(HashMap::new()))
        ));
    }

    #[tokio::test]
    async fn modified_sha1() {
        init_dummy_tracing_subscriber();

        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("test")
                .last_modified(DateTime::from_secs(1))
                .build(),
        );

        let config = FilterConfig {
            before_time: None,
            after_time: None,
            remove_modified_filter: false,
            check_size: false,
            check_etag: false,
            check_mtime_and_etag: false,
            check_checksum_algorithm: None,
            check_mtime_and_additional_checksum: None,
            include_regex: None,
            exclude_regex: None,
            include_content_type_regex: None,
            exclude_content_type_regex: None,
            include_metadata_regex: None,
            exclude_metadata_regex: None,
            include_tag_regex: None,
            exclude_tag_regex: None,
            larger_size: None,
            smaller_size: None,
            filter_manager: FilterManager::new(),
        };

        let mut key_map = HashMap::new();
        key_map.insert(
            ObjectKey::KeySHA1Digest(sha1_digest_from_key("test")),
            ObjectEntry {
                last_modified: DateTime::from_secs(1),
                content_length: 1,
                e_tag: None,
            },
        );

        assert!(!is_modified_from_timestamp(
            &object,
            &config,
            &ObjectKeyMap::new(Mutex::new(key_map))
        ));
    }

    #[tokio::test]
    async fn is_modified_true() {
        init_dummy_tracing_subscriber();

        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("test")
                .last_modified(DateTime::from_secs(1))
                .build(),
        );

        let config = FilterConfig {
            before_time: None,
            after_time: None,
            remove_modified_filter: false,
            check_size: false,
            check_etag: false,
            check_mtime_and_etag: false,
            check_checksum_algorithm: None,
            check_mtime_and_additional_checksum: None,
            include_regex: None,
            exclude_regex: None,
            include_metadata_regex: None,
            exclude_metadata_regex: None,
            include_content_type_regex: None,
            exclude_content_type_regex: None,
            include_tag_regex: None,
            exclude_tag_regex: None,
            larger_size: None,
            smaller_size: None,
            filter_manager: FilterManager::new(),
        };

        assert!(is_modified_from_timestamp(
            &object,
            &config,
            &ObjectKeyMap::new(Mutex::new(HashMap::new()))
        ));
    }

    #[tokio::test]
    async fn is_modified_false() {
        init_dummy_tracing_subscriber();

        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("test")
                .last_modified(DateTime::from_secs(1))
                .build(),
        );

        let config = FilterConfig {
            before_time: None,
            after_time: None,
            remove_modified_filter: false,
            check_size: false,
            check_etag: false,
            check_mtime_and_etag: false,
            check_checksum_algorithm: None,
            check_mtime_and_additional_checksum: None,
            include_regex: None,
            exclude_regex: None,
            include_content_type_regex: None,
            exclude_content_type_regex: None,
            include_metadata_regex: None,
            exclude_metadata_regex: None,
            include_tag_regex: None,
            exclude_tag_regex: None,
            larger_size: None,
            smaller_size: None,
            filter_manager: FilterManager::new(),
        };

        let mut key_map = HashMap::new();
        key_map.insert(
            ObjectKey::KeyString("test".to_string()),
            ObjectEntry {
                last_modified: DateTime::from_secs(1),
                content_length: 1,
                e_tag: None,
            },
        );

        assert!(!is_modified_from_timestamp(
            &object,
            &config,
            &ObjectKeyMap::new(Mutex::new(key_map))
        ));
    }

    #[test]
    fn filter_modified_false() {
        init_dummy_tracing_subscriber();

        assert!(!filter_last_modified(
            "key",
            &DateTime::from_secs(0),
            &DateTime::from_secs(1)
        ));
        assert!(!filter_last_modified(
            "key",
            &DateTime::from_secs(1),
            &DateTime::from_secs(1)
        ));
    }

    #[test]
    fn filter_modified_true() {
        init_dummy_tracing_subscriber();

        assert!(filter_last_modified(
            "key",
            &DateTime::from_secs(1),
            &DateTime::from_secs(0)
        ));
    }

    #[tokio::test]
    async fn size_modified_sha1_empty() {
        init_dummy_tracing_subscriber();

        let object = S3syncObject::NotVersioning(Object::builder().key("test").size(1).build());

        let config = FilterConfig {
            before_time: None,
            after_time: None,
            remove_modified_filter: false,
            check_size: true,
            check_etag: false,
            check_mtime_and_etag: false,
            check_checksum_algorithm: None,
            check_mtime_and_additional_checksum: None,
            include_regex: None,
            exclude_regex: None,
            include_content_type_regex: None,
            exclude_content_type_regex: None,
            include_metadata_regex: None,
            exclude_metadata_regex: None,
            include_tag_regex: None,
            exclude_tag_regex: None,
            larger_size: None,
            smaller_size: None,
            filter_manager: FilterManager::new(),
        };

        assert!(is_modified_from_size(
            &object,
            &config,
            &ObjectKeyMap::new(Mutex::new(HashMap::new()))
        ));
    }

    #[tokio::test]
    async fn size_not_modified_sha1() {
        init_dummy_tracing_subscriber();

        let object = S3syncObject::NotVersioning(Object::builder().key("test").size(1).build());

        let config = FilterConfig {
            before_time: None,
            after_time: None,
            remove_modified_filter: false,
            check_size: true,
            check_etag: false,
            check_mtime_and_etag: false,
            check_checksum_algorithm: None,
            check_mtime_and_additional_checksum: None,
            include_regex: None,
            exclude_regex: None,
            include_content_type_regex: None,
            exclude_content_type_regex: None,
            include_metadata_regex: None,
            exclude_metadata_regex: None,
            include_tag_regex: None,
            exclude_tag_regex: None,
            larger_size: None,
            smaller_size: None,
            filter_manager: FilterManager::new(),
        };

        let mut key_map = HashMap::new();
        key_map.insert(
            ObjectKey::KeySHA1Digest(sha1_digest_from_key("test")),
            ObjectEntry {
                last_modified: DateTime::from_secs(99),
                content_length: 1,
                e_tag: None,
            },
        );

        assert!(!is_modified_from_size(
            &object,
            &config,
            &ObjectKeyMap::new(Mutex::new(key_map))
        ));
    }

    #[tokio::test]
    async fn size_modified_sha1() {
        init_dummy_tracing_subscriber();

        let object = S3syncObject::NotVersioning(Object::builder().key("test").size(1).build());

        let config = FilterConfig {
            before_time: None,
            after_time: None,
            remove_modified_filter: false,
            check_size: true,
            check_etag: false,
            check_mtime_and_etag: false,
            check_checksum_algorithm: None,
            check_mtime_and_additional_checksum: None,
            include_regex: None,
            exclude_regex: None,
            include_content_type_regex: None,
            exclude_content_type_regex: None,
            include_metadata_regex: None,
            exclude_metadata_regex: None,
            include_tag_regex: None,
            exclude_tag_regex: None,
            larger_size: None,
            smaller_size: None,
            filter_manager: FilterManager::new(),
        };

        let mut key_map = HashMap::new();
        key_map.insert(
            ObjectKey::KeySHA1Digest(sha1_digest_from_key("test")),
            ObjectEntry {
                last_modified: DateTime::from_secs(99),
                content_length: 2,
                e_tag: None,
            },
        );

        assert!(is_modified_from_size(
            &object,
            &config,
            &ObjectKeyMap::new(Mutex::new(key_map))
        ));
    }

    #[tokio::test]
    async fn size_not_modified_key() {
        init_dummy_tracing_subscriber();

        let object = S3syncObject::NotVersioning(Object::builder().key("test").size(1).build());

        let config = FilterConfig {
            before_time: None,
            after_time: None,
            remove_modified_filter: false,
            check_size: true,
            check_etag: false,
            check_mtime_and_etag: false,
            check_checksum_algorithm: None,
            check_mtime_and_additional_checksum: None,
            include_regex: None,
            exclude_regex: None,
            include_content_type_regex: None,
            exclude_content_type_regex: None,
            include_metadata_regex: None,
            exclude_metadata_regex: None,
            include_tag_regex: None,
            exclude_tag_regex: None,
            larger_size: None,
            smaller_size: None,
            filter_manager: FilterManager::new(),
        };

        let mut key_map = HashMap::new();
        key_map.insert(
            ObjectKey::KeyString("test".to_string()),
            ObjectEntry {
                last_modified: DateTime::from_secs(99),
                content_length: 1,
                e_tag: None,
            },
        );

        assert!(!is_modified_from_size(
            &object,
            &config,
            &ObjectKeyMap::new(Mutex::new(key_map))
        ));
    }

    #[tokio::test]
    async fn size_modified_key() {
        init_dummy_tracing_subscriber();

        let object = S3syncObject::NotVersioning(Object::builder().key("test").size(1).build());

        let config = FilterConfig {
            before_time: None,
            after_time: None,
            remove_modified_filter: false,
            check_size: true,
            check_etag: false,
            check_mtime_and_etag: false,
            check_checksum_algorithm: None,
            check_mtime_and_additional_checksum: None,
            include_regex: None,
            exclude_regex: None,
            include_content_type_regex: None,
            exclude_content_type_regex: None,
            include_metadata_regex: None,
            exclude_metadata_regex: None,
            include_tag_regex: None,
            exclude_tag_regex: None,
            larger_size: None,
            smaller_size: None,
            filter_manager: FilterManager::new(),
        };

        let mut key_map = HashMap::new();
        key_map.insert(
            ObjectKey::KeyString("test".to_string()),
            ObjectEntry {
                last_modified: DateTime::from_secs(99),
                content_length: 2,
                e_tag: None,
            },
        );

        assert!(is_modified_from_size(
            &object,
            &config,
            &ObjectKeyMap::new(Mutex::new(key_map))
        ));
    }

    fn init_dummy_tracing_subscriber() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                EnvFilter::try_from_default_env()
                    .or_else(|_| EnvFilter::try_new("trace"))
                    .unwrap(),
            )
            .try_init();
    }

    #[tokio::test]
    async fn size_not_modified_e_tag() {
        init_dummy_tracing_subscriber();

        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("test")
                .size(1)
                .e_tag("0dd7cd23c492b5a3a62672b4049bb1ed")
                .last_modified(DateTime::from_secs(99))
                .build(),
        );

        let config = FilterConfig {
            before_time: None,
            after_time: None,
            remove_modified_filter: false,
            check_size: false,
            check_etag: true,
            check_mtime_and_etag: false,
            check_checksum_algorithm: None,
            check_mtime_and_additional_checksum: None,
            include_regex: None,
            exclude_regex: None,
            include_content_type_regex: None,
            exclude_content_type_regex: None,
            include_metadata_regex: None,
            exclude_metadata_regex: None,
            include_tag_regex: None,
            exclude_tag_regex: None,
            larger_size: None,
            smaller_size: None,
            filter_manager: FilterManager::new(),
        };

        let mut key_map = HashMap::new();
        key_map.insert(
            ObjectKey::KeySHA1Digest(sha1_digest_from_key("test")),
            ObjectEntry {
                last_modified: DateTime::from_secs(99),
                content_length: 1,
                e_tag: Some("0dd7cd23c492b5a3a62672b4049bb1ed".to_string()),
            },
        );

        assert!(!is_modified_from_e_tag(
            &object,
            &config,
            &ObjectKeyMap::new(Mutex::new(key_map))
        ));
    }

    #[tokio::test]
    async fn size_not_modified_e_tag_normalize_source() {
        init_dummy_tracing_subscriber();

        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("test")
                .size(1)
                .e_tag("\"0dd7cd23c492b5a3a62672b4049bb1ed\"")
                .last_modified(DateTime::from_secs(99))
                .build(),
        );

        let config = FilterConfig {
            before_time: None,
            after_time: None,
            remove_modified_filter: false,
            check_size: false,
            check_etag: true,
            check_mtime_and_etag: false,
            check_checksum_algorithm: None,
            check_mtime_and_additional_checksum: None,
            include_regex: None,
            exclude_regex: None,
            include_content_type_regex: None,
            exclude_content_type_regex: None,
            include_metadata_regex: None,
            exclude_metadata_regex: None,
            include_tag_regex: None,
            exclude_tag_regex: None,
            larger_size: None,
            smaller_size: None,
            filter_manager: FilterManager::new(),
        };

        let mut key_map = HashMap::new();
        key_map.insert(
            ObjectKey::KeySHA1Digest(sha1_digest_from_key("test")),
            ObjectEntry {
                last_modified: DateTime::from_secs(99),
                content_length: 1,
                e_tag: Some("0dd7cd23c492b5a3a62672b4049bb1ed".to_string()),
            },
        );

        assert!(!is_modified_from_e_tag(
            &object,
            &config,
            &ObjectKeyMap::new(Mutex::new(key_map))
        ));
    }

    #[tokio::test]
    async fn size_not_modified_e_tag_normalize_target() {
        init_dummy_tracing_subscriber();

        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("test")
                .size(1)
                .e_tag("0dd7cd23c492b5a3a62672b4049bb1ed")
                .last_modified(DateTime::from_secs(99))
                .build(),
        );

        let config = FilterConfig {
            before_time: None,
            after_time: None,
            remove_modified_filter: false,
            check_size: false,
            check_etag: true,
            check_mtime_and_etag: false,
            check_checksum_algorithm: None,
            check_mtime_and_additional_checksum: None,
            include_regex: None,
            exclude_regex: None,
            include_content_type_regex: None,
            exclude_content_type_regex: None,
            include_metadata_regex: None,
            exclude_metadata_regex: None,
            include_tag_regex: None,
            exclude_tag_regex: None,
            larger_size: None,
            smaller_size: None,
            filter_manager: FilterManager::new(),
        };

        let mut key_map = HashMap::new();
        key_map.insert(
            ObjectKey::KeySHA1Digest(sha1_digest_from_key("test")),
            ObjectEntry {
                last_modified: DateTime::from_secs(99),
                content_length: 1,
                e_tag: Some("\"0dd7cd23c492b5a3a62672b4049bb1ed\"".to_string()),
            },
        );

        assert!(!is_modified_from_e_tag(
            &object,
            &config,
            &ObjectKeyMap::new(Mutex::new(key_map))
        ));
    }

    #[tokio::test]
    async fn size_modified_e_tag() {
        init_dummy_tracing_subscriber();

        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("test")
                .size(1)
                .e_tag("add7cd23c492b5a3a62672b4049bb1ed")
                .last_modified(DateTime::from_secs(99))
                .build(),
        );

        let config = FilterConfig {
            before_time: None,
            after_time: None,
            remove_modified_filter: false,
            check_size: false,
            check_etag: true,
            check_mtime_and_etag: false,
            check_checksum_algorithm: None,
            check_mtime_and_additional_checksum: None,
            include_regex: None,
            exclude_regex: None,
            include_content_type_regex: None,
            exclude_content_type_regex: None,
            include_metadata_regex: None,
            exclude_metadata_regex: None,
            include_tag_regex: None,
            exclude_tag_regex: None,
            larger_size: None,
            smaller_size: None,
            filter_manager: FilterManager::new(),
        };

        let mut key_map = HashMap::new();
        key_map.insert(
            ObjectKey::KeySHA1Digest(sha1_digest_from_key("test")),
            ObjectEntry {
                last_modified: DateTime::from_secs(99),
                content_length: 1,
                e_tag: Some("0dd7cd23c492b5a3a62672b4049bb1ed".to_string()),
            },
        );

        assert!(is_modified_from_e_tag(
            &object,
            &config,
            &ObjectKeyMap::new(Mutex::new(key_map))
        ));
    }

    fn build_filter_config() -> FilterConfig {
        FilterConfig {
            before_time: None,
            after_time: None,
            remove_modified_filter: false,
            check_size: false,
            check_etag: false,
            check_mtime_and_etag: false,
            check_checksum_algorithm: None,
            check_mtime_and_additional_checksum: None,
            include_regex: None,
            exclude_regex: None,
            include_content_type_regex: None,
            exclude_content_type_regex: None,
            include_metadata_regex: None,
            exclude_metadata_regex: None,
            include_tag_regex: None,
            exclude_tag_regex: None,
            larger_size: None,
            smaller_size: None,
            filter_manager: FilterManager::new(),
        }
    }

    // A local target lists the file of the key "/dir//file" as "dir/file".
    const UNLISTED_KEY: &str = "/dir//file";
    const LISTED_KEY: &str = "dir/file";

    fn has_listed_key(object: &S3syncObject, _: &FilterConfig, _: &ObjectKeyMap) -> bool {
        object.key() == LISTED_KEY
    }

    #[test]
    fn key_of_every_object_kind_is_normalized_for_local_target() {
        init_dummy_tracing_subscriber();

        let objects = [
            S3syncObject::NotVersioning(Object::builder().key(UNLISTED_KEY).build()),
            S3syncObject::Versioning(ObjectVersion::builder().key(UNLISTED_KEY).build()),
            S3syncObject::DeleteMarker(DeleteMarkerEntry::builder().key(UNLISTED_KEY).build()),
            S3syncObject::PackedVersions(PackedObjectVersions {
                key: UNLISTED_KEY.to_string(),
                packed_object_versions: vec![],
            }),
        ];
        let config = build_filter_config();
        let target_key_map = ObjectKeyMap::new(Mutex::new(HashMap::new()));

        for object in &objects {
            assert!(is_modified_with_key_map_key(
                has_listed_key,
                true,
                object,
                &config,
                &target_key_map
            ));
            // The source object keeps its own key.
            assert_eq!(object.key(), UNLISTED_KEY);

            // A target that is not local lists the key as it is.
            assert!(!is_modified_with_key_map_key(
                has_listed_key,
                false,
                object,
                &config,
                &target_key_map
            ));
        }
    }

    #[test]
    fn versioned_object_and_delete_marker_are_found_in_local_target_by_listed_key() {
        init_dummy_tracing_subscriber();

        let mut key_map = HashMap::new();
        key_map.insert(
            ObjectKey::KeyString(LISTED_KEY.to_string()),
            ObjectEntry {
                last_modified: DateTime::from_secs(99),
                content_length: 1,
                e_tag: None,
            },
        );
        let target_key_map = ObjectKeyMap::new(Mutex::new(key_map));
        let config = build_filter_config();

        let objects = [
            S3syncObject::Versioning(
                ObjectVersion::builder()
                    .key(UNLISTED_KEY)
                    .size(1)
                    .last_modified(DateTime::from_secs(99))
                    .build(),
            ),
            S3syncObject::DeleteMarker(
                DeleteMarkerEntry::builder()
                    .key(UNLISTED_KEY)
                    .last_modified(DateTime::from_secs(99))
                    .build(),
            ),
        ];

        for object in &objects {
            // The target file is as new as the source object, so it is not modified.
            assert!(!is_modified_with_key_map_key(
                is_modified_from_timestamp,
                true,
                object,
                &config,
                &target_key_map
            ));
            // Without the normalization, the target file is not found.
            assert!(is_modified_with_key_map_key(
                is_modified_from_timestamp,
                false,
                object,
                &config,
                &target_key_map
            ));
        }
    }
}
