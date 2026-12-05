use anyhow::{Result, anyhow};
use aws_sdk_s3::operation::head_object::HeadObjectError;
use aws_sdk_s3::types::ChecksumMode;
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_runtime_api::http::Response;
use aws_smithy_types::body::SdkBody;
use std::sync::{Arc, Mutex};
use tracing::{info, warn};

use crate::pipeline::diff_detector::always_different_diff_detector::AlwaysDifferentDiffDetector;
use crate::pipeline::diff_detector::checksum_diff_detector::ChecksumDiffDetector;
use crate::pipeline::diff_detector::etag_diff_detector::ETagDiffDetector;
use crate::pipeline::diff_detector::size_diff_detector::SizeDiffDetector;
use crate::pipeline::diff_detector::standard_diff_detector::StandardDiffDetector;

use crate::Config;
use crate::storage::Storage;
use crate::storage::local::fs_util::check_directory_traversal;
use crate::types::SyncStatistics::SyncWarning;
use crate::types::error::S3syncError;
use crate::types::event_callback::{EventData, EventType};
use crate::types::token::PipelineCancellationToken;
use crate::types::{
    S3syncObject, SYNC_REPORT_EXISTENCE_TYPE, SYNC_REPORT_RECORD_NAME, SYNC_STATUS_NOT_FOUND,
    SyncStatsReport,
};

pub struct HeadObjectChecker {
    worker_index: u16,
    config: Config,
    source: Storage,
    target: Storage,
    sync_stats_report: Arc<Mutex<SyncStatsReport>>,
    cancellation_token: PipelineCancellationToken,
}

impl HeadObjectChecker {
    pub fn new(
        config: Config,
        source: Storage,
        target: Storage,
        worker_index: u16,
        sync_stats_report: Arc<Mutex<SyncStatsReport>>,
        cancellation_token: PipelineCancellationToken,
    ) -> Self {
        Self {
            config,
            source,
            target,
            worker_index,
            sync_stats_report,
            cancellation_token,
        }
    }

    pub(crate) async fn is_sync_required(
        &self,
        source_object: &S3syncObject,
    ) -> (Result<bool>, Option<String>) {
        if !self.config.report_sync_status {
            if !self.is_head_object_check_required() {
                return (Ok(true), None);
            }

            if self.config.filter_config.check_checksum_algorithm.is_none()
                && self.check_target_local_storage_allow_overwrite()
            {
                return (Ok(true), None);
            }
        }

        match &source_object {
            S3syncObject::NotVersioning(_) => self.is_old_object(source_object).await,
            S3syncObject::Versioning(_) => {
                if self.config.point_in_time.is_some() {
                    return self.is_old_object(source_object).await;
                }
                panic!("versioning object has been detected.")
            }
            _ => {
                panic!("unexpected object has been detected.")
            }
        }
    }

    async fn is_old_object(&self, source_object: &S3syncObject) -> (Result<bool>, Option<String>) {
        let checksum_mode = if self.config.filter_config.check_checksum_algorithm.is_some()
            || self
                .config
                .filter_config
                .check_mtime_and_additional_checksum
                .is_some()
        {
            Some(ChecksumMode::Enabled)
        } else {
            None
        };

        let key = source_object.key();

        if self.target.is_local_storage() {
            if check_directory_traversal(source_object.key()) {
                self.target
                    .send_stats(SyncWarning {
                        key: key.to_string(),
                    })
                    .await;
                self.target.set_warning();

                let message = "object references a current/parent directory.";
                warn!(worker_index = self.worker_index, key = key, message);

                let mut event_data = EventData::new(EventType::SYNC_WARNING);
                event_data.key = Some(key.to_string());
                event_data.message = Some(message.to_string());
                self.config.event_manager.trigger_event(event_data).await;

                if self.config.report_sync_status {
                    info!(
                       name = SYNC_REPORT_RECORD_NAME,
                       type = SYNC_REPORT_EXISTENCE_TYPE,
                       status = SYNC_STATUS_NOT_FOUND,
                       key = key,
                       source_version_id = source_object.version_id().unwrap_or(""),
                       source_e_tag = source_object.e_tag().unwrap_or(""),
                       source_last_modified = source_object.last_modified().to_string(),
                       source_size = source_object.size(),
                    );

                    self.sync_stats_report.lock().unwrap().increment_not_found();
                }

                if self.config.warn_as_error && !self.config.report_sync_status {
                    return (Err(anyhow!(S3syncError::DirectoryTraversalError)), None);
                }

                return (Ok(false), None);
            }
        }

        let head_target_object_output = self
            .target
            .head_object(
                key,
                None,
                checksum_mode,
                None,
                self.config.target_sse_c.clone(),
                self.config.target_sse_c_key.clone(),
                self.config.target_sse_c_key_md5.clone(),
            )
            .await;

        #[allow(clippy::unnecessary_unwrap)]
        let target_etag = if head_target_object_output.is_ok() {
            head_target_object_output
                .as_ref()
                .unwrap()
                .e_tag()
                .map(|s| s.to_string())
        } else {
            None
        };

        if let Ok(target_object) = head_target_object_output {
            let diff_detector = if self.config.filter_config.check_size {
                SizeDiffDetector::boxed_new(self.config.clone())
            } else if (self.config.filter_config.check_etag
                && (!self.is_e_tag_checked_by_modified_filter()
                    || self.config.transfer_config.auto_chunksize))
                || self.config.filter_config.check_mtime_and_etag
            {
                ETagDiffDetector::boxed_new(
                    self.config.clone(),
                    dyn_clone::clone_box(self.source.as_ref()),
                    dyn_clone::clone_box(self.target.as_ref()),
                    self.sync_stats_report.clone(),
                    self.cancellation_token.clone(),
                )
            } else if self.config.filter_config.check_etag {
                // ETag has been checked by modified filter
                AlwaysDifferentDiffDetector::boxed_new()
            } else if self.config.filter_config.check_checksum_algorithm.is_some()
                || self
                    .config
                    .filter_config
                    .check_mtime_and_additional_checksum
                    .is_some()
            {
                ChecksumDiffDetector::boxed_new(
                    self.config.clone(),
                    dyn_clone::clone_box(self.source.as_ref()),
                    dyn_clone::clone_box(self.target.as_ref()),
                    self.sync_stats_report.clone(),
                    self.cancellation_token.clone(),
                )
            } else {
                StandardDiffDetector::boxed_new(self.config.clone())
            };

            return (
                diff_detector
                    .is_different(source_object, &target_object)
                    .await,
                target_etag,
            );
        }

        if is_head_object_not_found_error(head_target_object_output.as_ref().err().unwrap()) {
            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_EXISTENCE_TYPE,
                    status = SYNC_STATUS_NOT_FOUND,
                    key = key,
                    source_version_id = source_object.version_id().unwrap_or(""),
                    source_e_tag = source_object.e_tag().unwrap_or(""),
                    source_last_modified = source_object.last_modified().to_string(),
                    source_size = source_object.size(),
                );

                self.sync_stats_report.lock().unwrap().increment_not_found();
                self.target.set_warning();
            }

            return (Ok(true), None);
        }

        (Err(head_target_object_output.err().unwrap()), None)
    }

    fn is_head_object_check_required(&self) -> bool {
        if (self.config.transfer_config.auto_chunksize && self.config.filter_config.check_etag)
            || self.config.filter_config.check_mtime_and_etag
        {
            return true;
        }

        if self.config.filter_config.check_checksum_algorithm.is_some()
            || self
                .config
                .filter_config
                .check_mtime_and_additional_checksum
                .is_some()
        {
            return true;
        }

        is_head_object_check_required(
            self.target.is_local_storage(),
            self.config.head_each_target,
            self.config.sync_latest_tagging,
            self.config.sync_latest_object_annotations,
        )
    }

    // The modified filter compares the ETags only with a listing of the target. These options
    // check each object with HeadObject instead, so the ETags are compared here.
    fn is_e_tag_checked_by_modified_filter(&self) -> bool {
        !(self.config.head_each_target
            || self.config.sync_latest_tagging
            || self.config.sync_latest_object_annotations)
    }

    fn check_target_local_storage_allow_overwrite(&self) -> bool {
        check_target_local_storage_allow_overwrite(
            self.target.is_local_storage(),
            self.config.filter_config.remove_modified_filter,
            self.config.head_each_target,
        )
    }
}

fn is_head_object_check_required(
    local_storage: bool,
    head_each_target: bool,
    sync_latest_tagging: bool,
    sync_latest_object_annotation: bool,
) -> bool {
    if local_storage {
        return true;
    }

    head_each_target || sync_latest_tagging || sync_latest_object_annotation
}

fn check_target_local_storage_allow_overwrite(
    local_storage: bool,
    remove_modified_filter: bool,
    head_each_target: bool,
) -> bool {
    local_storage && remove_modified_filter && !head_each_target
}

fn is_head_object_not_found_error(result: &anyhow::Error) -> bool {
    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<HeadObjectError, Response<SdkBody>>>()
    {
        if e.err().is_not_found() {
            return true;
        }
    }

    false
}
#[cfg(test)]
mod tests {
    use crate::config::args::parse_from_args;
    use crate::pipeline::storage_factory::create_storage_pair;
    use crate::storage::StoragePair;
    use crate::types::token::create_pipeline_cancellation_token;
    use aws_sdk_s3::types::Object;
    use aws_smithy_runtime_api::http::{Response, StatusCode};
    use aws_smithy_types::DateTime;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use tracing_subscriber::EnvFilter;

    use super::*;

    #[test]
    fn is_head_object_required_true() {
        init_dummy_tracing_subscriber();

        assert!(is_head_object_check_required(false, true, false, false));
        assert!(is_head_object_check_required(true, false, false, false));
        assert!(is_head_object_check_required(true, true, false, false));

        assert!(is_head_object_check_required(false, true, true, false));
        assert!(is_head_object_check_required(true, false, true, false));
        assert!(is_head_object_check_required(true, true, true, false));
        assert!(is_head_object_check_required(false, false, true, false));

        assert!(is_head_object_check_required(false, false, false, true));
        assert!(is_head_object_check_required(false, false, true, true));
        assert!(is_head_object_check_required(false, true, true, true));
    }

    #[test]
    fn is_head_object_required_false() {
        init_dummy_tracing_subscriber();

        assert!(!is_head_object_check_required(false, false, false, false));
    }

    #[test]
    fn check_target_local_storage_allow_overwrite_true() {
        init_dummy_tracing_subscriber();

        assert!(check_target_local_storage_allow_overwrite(
            true, true, false
        ));
    }

    #[test]
    fn check_target_local_storage_allow_overwrite_false() {
        init_dummy_tracing_subscriber();

        assert!(!check_target_local_storage_allow_overwrite(
            true, false, false
        ));
        assert!(!check_target_local_storage_allow_overwrite(
            false, true, false
        ));
        assert!(!check_target_local_storage_allow_overwrite(
            false, false, false
        ));

        assert!(!check_target_local_storage_allow_overwrite(
            true, true, true
        ));
    }

    #[test]
    fn is_head_object_not_found_error_test() {
        init_dummy_tracing_subscriber();

        assert!(is_head_object_not_found_error(&anyhow!(
            build_head_object_service_not_found_error()
        )));
        assert!(!is_head_object_not_found_error(&anyhow!(
            build_head_object_timeout_error()
        )));
        assert!(!is_head_object_not_found_error(&anyhow!("test error")));
    }

    #[tokio::test]
    async fn head_object_check_size() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--check-size",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();

        let StoragePair { target, source } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        let head_object_checker = HeadObjectChecker::new(
            config.clone(),
            dyn_clone::clone_box(&*(source)),
            dyn_clone::clone_box(&*(target)),
            1,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            create_pipeline_cancellation_token(),
        );

        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(1))
                .build(),
        );
        let (result, _) = head_object_checker.is_old_object(&source_object).await;
        assert!(!result.unwrap(),);

        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(5)
                .last_modified(DateTime::from_secs(1))
                .build(),
        );
        let (result, _) = head_object_checker.is_old_object(&source_object).await;
        assert!(result.unwrap(),);
    }

    // Checks an object with the given ETag against a fake S3 target whose object has the ETag
    // "0123456789abcdef0123456789abcdef", and returns whether a sync is required. The source
    // is the same fake S3, so that no request leaves this machine.
    async fn is_sync_required_with_fake_s3_target(options: &[&str], source_e_tag: &str) -> bool {
        use crate::storage::s3::fake_s3::{FakeResponse, FakeS3};

        let fake_s3 = FakeS3::start_with(|request| {
            if request.method == "HEAD" {
                return FakeResponse::xml(200, "")
                    .with_header("ETag", "\"0123456789abcdef0123456789abcdef\"")
                    .with_header("Last-Modified", "Wed, 01 Jan 2020 00:00:00 GMT");
            }
            FakeResponse::xml(500, "<Error><Code>InternalError</Code></Error>")
        })
        .await;

        let mut args = vec![
            "s3sync",
            "--source-access-key",
            "source_access_key",
            "--source-secret-access-key",
            "source_secret_access_key",
            "--source-region",
            "us-east-1",
            "--source-endpoint-url",
            fake_s3.endpoint_url.as_str(),
            "--source-force-path-style",
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "--target-region",
            "us-east-1",
            "--target-endpoint-url",
            fake_s3.endpoint_url.as_str(),
            "--target-force-path-style",
            "--aws-max-attempts",
            "1",
        ];
        args.extend_from_slice(options);
        args.extend_from_slice(&["s3://source-bucket", "s3://target-bucket"]);
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();

        let StoragePair { target, source } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        let head_object_checker = HeadObjectChecker::new(
            config.clone(),
            dyn_clone::clone_box(&*(source)),
            dyn_clone::clone_box(&*(target)),
            1,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            create_pipeline_cancellation_token(),
        );

        // The source object is newer than the target object, and has the same size: the fake
        // S3 answers HeadObject with an empty body, i.e. with a content length of 0.
        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("key")
                .size(0)
                .e_tag(source_e_tag)
                .last_modified(DateTime::from_secs(1_700_000_000))
                .build(),
        );
        let (result, _) = head_object_checker.is_sync_required(&source_object).await;
        result.unwrap()
    }

    #[tokio::test]
    async fn check_etag_compares_e_tags_when_the_target_is_not_listed() {
        init_dummy_tracing_subscriber();

        const SAME_E_TAG: &str = "\"0123456789abcdef0123456789abcdef\"";
        const OTHER_E_TAG: &str = "\"ffffffffffffffffffffffffffffffff\"";

        // These options check each object with HeadObject instead of listing the target, so
        // the modified filter has not compared the ETags.
        for option in [
            "--head-each-target",
            "--sync-latest-tagging",
            "--sync-latest-object-annotations",
        ] {
            let options = [option, "--check-etag"];
            assert!(
                !is_sync_required_with_fake_s3_target(&options, SAME_E_TAG).await,
                "{option}"
            );
            assert!(
                is_sync_required_with_fake_s3_target(&options, OTHER_E_TAG).await,
                "{option}"
            );
        }
    }

    #[tokio::test]
    #[should_panic]
    async fn head_object_check_checksum_panic() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--check-additional-checksum",
            "SHA256",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();

        let StoragePair { target, source } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        let head_object_checker = HeadObjectChecker::new(
            config.clone(),
            dyn_clone::clone_box(&*(source)),
            dyn_clone::clone_box(&*(target)),
            1,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            create_pipeline_cancellation_token(),
        );

        let source_object =
            S3syncObject::NotVersioning(Object::builder().key("6byte.dat").size(6).build());
        let (result, _) = head_object_checker.is_old_object(&source_object).await;
        result.unwrap();
    }

    #[tokio::test]
    #[should_panic(expected = "versioning object has been detected.")]
    async fn is_sync_required_versioning_object_panic() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--check-size",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();

        let StoragePair { target, source } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        let head_object_checker = HeadObjectChecker::new(
            config.clone(),
            dyn_clone::clone_box(&*(source)),
            dyn_clone::clone_box(&*(target)),
            1,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            create_pipeline_cancellation_token(),
        );

        // A versioning object without point-in-time must panic.
        let source_object = S3syncObject::Versioning(
            aws_sdk_s3::types::ObjectVersion::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(1))
                .version_id("version1")
                .build(),
        );
        let _ = head_object_checker.is_sync_required(&source_object).await;
    }

    #[tokio::test]
    #[should_panic(expected = "unexpected object has been detected.")]
    async fn is_sync_required_delete_marker_panic() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--check-size",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();

        let StoragePair { target, source } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        let head_object_checker = HeadObjectChecker::new(
            config.clone(),
            dyn_clone::clone_box(&*(source)),
            dyn_clone::clone_box(&*(target)),
            1,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            create_pipeline_cancellation_token(),
        );

        let source_object = S3syncObject::DeleteMarker(
            aws_sdk_s3::types::DeleteMarkerEntry::builder()
                .key("6byte.dat")
                .last_modified(DateTime::from_secs(1))
                .version_id("version1")
                .build(),
        );
        let _ = head_object_checker.is_sync_required(&source_object).await;
    }

    #[tokio::test]
    async fn is_sync_required_versioning_object_point_in_time() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--check-size",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let mut config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        // point-in-time cannot be combined with a local source at the CLI level,
        // so it is set directly to reach the is_old_object() branch for a versioning object.
        config.point_in_time = Some(time::OffsetDateTime::now_utc());
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();

        let StoragePair { target, source } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        let head_object_checker = HeadObjectChecker::new(
            config.clone(),
            dyn_clone::clone_box(&*(source)),
            dyn_clone::clone_box(&*(target)),
            1,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            create_pipeline_cancellation_token(),
        );

        let source_object = S3syncObject::Versioning(
            aws_sdk_s3::types::ObjectVersion::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(1))
                .version_id("version1")
                .build(),
        );
        // Must not panic: the point-in-time branch delegates to is_old_object().
        let (result, _) = head_object_checker.is_sync_required(&source_object).await;
        assert!(result.is_ok());
    }

    fn build_head_object_service_not_found_error() -> SdkError<HeadObjectError, Response<SdkBody>> {
        let not_found = aws_sdk_s3::types::error::NotFound::builder().build();
        let head_object_error = HeadObjectError::NotFound(not_found);
        let response = Response::new(StatusCode::try_from(404).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(head_object_error, response)
    }

    fn build_head_object_timeout_error() -> SdkError<HeadObjectError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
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
