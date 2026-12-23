use super::stage::Stage;
use crate::pipeline::head_object_checker::HeadObjectChecker;
use crate::pipeline::versioning_info_collector::VersioningInfoCollector;
use crate::storage::e_tag_verify::{is_multipart_upload_e_tag, normalize_e_tag};
use crate::storage::{
    convert_head_to_get_object_output, e_tag_verify, verify_content_length,
    verify_ranged_get_object_output,
};
use crate::types::SyncStatistics::{SyncComplete, SyncDelete, SyncError, SyncSkip, SyncWarning};
use crate::types::error::{
    S3syncError, is_source_object_modified_during_upload_error, is_source_object_modified_error,
};
use crate::types::event_callback::{EventData, EventType};
use crate::types::{
    ANNOTATION_SYNC_REPORT_LOG_NAME, AnnotationMap, METADATA_SYNC_REPORT_LOG_NAME,
    MINIMUM_CHUNKSIZE, ObjectChecksum, ObjectKey, ObjectKeyMap,
    S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY, S3SYNC_ORIGIN_VERSION_ID_METADATA_KEY, S3syncObject,
    SYNC_REPORT_ANNOTATION_TYPE, SYNC_REPORT_CACHE_CONTROL_METADATA_KEY,
    SYNC_REPORT_CONTENT_DISPOSITION_METADATA_KEY, SYNC_REPORT_CONTENT_ENCODING_METADATA_KEY,
    SYNC_REPORT_CONTENT_LANGUAGE_METADATA_KEY, SYNC_REPORT_CONTENT_TYPE_METADATA_KEY,
    SYNC_REPORT_EXPIRES_METADATA_KEY, SYNC_REPORT_METADATA_TYPE, SYNC_REPORT_TAGGING_TYPE,
    SYNC_REPORT_USER_DEFINED_METADATA_KEY, SYNC_REPORT_WEBSITE_REDIRECT_METADATA_KEY,
    SYNC_STATUS_MATCHES, SYNC_STATUS_MISMATCH, SseCustomerKey, SyncStatsReport,
    TAGGING_SYNC_REPORT_LOG_NAME, error, format_metadata, format_tags,
    generate_annotation_differences, get_additional_checksum,
    get_additional_checksum_with_head_object, is_full_object_checksum, sha1_digest_from_key,
};
use anyhow::{Context, Error, Result, anyhow};
use aws_sdk_s3::operation::complete_multipart_upload::CompleteMultipartUploadError;
use aws_sdk_s3::operation::copy_object::CopyObjectError;
use aws_sdk_s3::operation::create_multipart_upload::CreateMultipartUploadError;
use aws_sdk_s3::operation::delete_object::{DeleteObjectError, DeleteObjectOutput};
use aws_sdk_s3::operation::delete_object_annotation::DeleteObjectAnnotationError;
use aws_sdk_s3::operation::delete_object_tagging::DeleteObjectTaggingError;
use aws_sdk_s3::operation::get_object::{GetObjectError, GetObjectOutput};
use aws_sdk_s3::operation::get_object_annotation::GetObjectAnnotationError;
use aws_sdk_s3::operation::get_object_attributes::GetObjectAttributesError;
use aws_sdk_s3::operation::get_object_tagging::{GetObjectTaggingError, GetObjectTaggingOutput};
use aws_sdk_s3::operation::head_object::HeadObjectError;
use aws_sdk_s3::operation::list_object_annotations::ListObjectAnnotationsError;
use aws_sdk_s3::operation::list_object_versions::ListObjectVersionsError;
use aws_sdk_s3::operation::put_object::{PutObjectError, PutObjectOutput};
use aws_sdk_s3::operation::put_object_annotation::PutObjectAnnotationError;
use aws_sdk_s3::operation::put_object_tagging::PutObjectTaggingError;
use aws_sdk_s3::operation::upload_part::UploadPartError;
use aws_sdk_s3::operation::upload_part_copy::UploadPartCopyError;
use aws_sdk_s3::types::builders::ObjectPartBuilder;
use aws_sdk_s3::types::{ChecksumAlgorithm, ChecksumMode, ObjectPart, Tag, Tagging};
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_runtime_api::http::{Response, StatusCode};
use aws_smithy_types::body::SdkBody;
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use std::collections::HashMap;
use std::ops::Add;
use std::sync::{Arc, Mutex};
use tokio::task;
use tokio::task::JoinHandle;
use tracing::{debug, error, info, trace, warn};

const INCLUDE_CONTENT_TYPE_REGEX_FILTER_NAME: &str = "include_content_type_regex_filter";
const EXCLUDE_CONTENT_TYPE_REGEX_FILTER_NAME: &str = "exclude_content_type_regex_filter";
const INCLUDE_METADATA_REGEX_FILTER_NAME: &str = "include_metadata_regex_filter";
const EXCLUDE_METADATA_REGEX_FILTER_NAME: &str = "exclude_metadata_regex_filter";

const INCLUDE_TAG_REGEX_FILTER_NAME: &str = "include_tag_regex_filter";
const EXCLUDE_TAG_REGEX_FILTER_NAME: &str = "exclude_tag_regex_filter";

pub struct ObjectSyncer {
    worker_index: u16,
    base: Stage,
    sync_stats_report: Arc<Mutex<SyncStatsReport>>,
    target_key_map: Option<ObjectKeyMap>,
}

impl ObjectSyncer {
    pub fn new(
        base: Stage,
        worker_index: u16,
        sync_stats_report: Arc<Mutex<SyncStatsReport>>,
        target_key_map: Option<ObjectKeyMap>,
    ) -> Self {
        Self {
            worker_index,
            base,
            sync_stats_report,
            target_key_map,
        }
    }

    pub async fn sync(&self) -> Result<()> {
        debug!(worker_index = self.worker_index, "sync worker has started.");
        self.receive_and_sync().await
    }

    async fn receive_and_sync(&self) -> Result<()> {
        loop {
            // This is special for test emulation.
            #[allow(clippy::collapsible_if)]
            if cfg!(e2e_test_dangerous_simulations) {
                panic_simulation(&self.base.config, "ObjectSyncer::receive_and_filter");

                if is_error_simulation_point(&self.base.config, "ObjectSyncer::receive_and_filter")
                {
                    error!("error simulation point has been triggered.");
                    return Err(anyhow::anyhow!(
                        "error simulation point has been triggered."
                    ));
                }
            }

            tokio::select! {
                recv_result = self.base.receiver.as_ref().unwrap().recv() => {
                    match recv_result {
                        Ok(object) => {
                            if self.sync_object_with_force_retry(object).await.is_err() {
                                self.base.cancellation_token.cancel();
                                error!(worker_index = self.worker_index, "sync worker has been cancelled with error.");
                                return Err(anyhow!("sync worker has been cancelled with error."));
                            }
                        },
                        Err(_) => {
                            // normal shutdown
                            debug!(worker_index = self.worker_index, "sync worker has been completed.");
                            break;
                        }
                    }
                },
                _ = self.base.cancellation_token.cancelled() => {
                    info!(worker_index = self.worker_index, "sync worker has been cancelled.");
                    return Ok(());
                }
            }
        }

        Ok(())
    }

    async fn sync_object_with_force_retry(&self, object: S3syncObject) -> Result<()> {
        let key = object.key();

        // This is special for test emulation.
        #[allow(clippy::collapsible_if)]
        if cfg!(e2e_test_dangerous_simulations) {
            self.do_cancel_simulation("sync_object_with_force_retry");
        }

        for _ in 0..=self.base.config.force_retry_config.force_retry_count {
            let result =
                if self.base.config.enable_versioning || self.base.config.point_in_time.is_some() {
                    self.sync_object_versions(object.clone()).await
                } else {
                    self.sync_object(object.clone()).await
                };

            if self.base.cancellation_token.is_cancelled() {
                info!(
                    worker_index = self.worker_index,
                    key = key,
                    "cancellation_token has been cancelled."
                );

                return Ok(());
            }

            return if result.is_ok() {
                Ok(())
            } else {
                #[allow(clippy::unnecessary_unwrap)]
                let e = result.unwrap_err();
                let error = e.to_string();

                if is_force_retryable_error(&e) {
                    self.base
                        .send_stats(SyncWarning {
                            key: key.to_string(),
                        })
                        .await;
                    self.base.set_warning();

                    let message = "force retryable error has occurred.";
                    warn!(
                        worker_index = self.worker_index,
                        key = key,
                        error = error,
                        source = e.source(),
                        message
                    );

                    let mut event_data = EventData::new(EventType::SYNC_WARNING);
                    event_data.key = Some(object.key().to_string());
                    event_data.source_version_id = event_source_version_id(&object);
                    event_data.message = Some(message.to_string());
                    self.base
                        .config
                        .event_manager
                        .trigger_event(event_data)
                        .await;

                    tokio::time::sleep(std::time::Duration::from_millis(
                        self.base
                            .config
                            .force_retry_config
                            .force_retry_interval_milliseconds,
                    ))
                    .await;

                    continue;
                }

                // A retry compares the object with the same listing, so it cannot succeed. The
                // modified object is synced on the next run, unless the modification was only
                // detected after the upload was committed: then the object in the target storage
                // is newer than the source, and it needs a re-sync.
                let hint_disable_source_if_match =
                    !self.base.source.as_ref().unwrap().is_local_storage()
                        && !self.base.config.disable_multipart_source_if_match;
                if let Some(message) =
                    source_object_modified_warning_message(&e, hint_disable_source_if_match)
                {
                    self.base
                        .send_stats(SyncWarning {
                            key: key.to_string(),
                        })
                        .await;
                    self.base.set_warning();

                    warn!(
                        worker_index = self.worker_index,
                        key = key,
                        error = error,
                        message
                    );

                    let mut event_data = EventData::new(EventType::SYNC_WARNING);
                    event_data.key = Some(object.key().to_string());
                    event_data.source_version_id = event_source_version_id(&object);
                    event_data.message = Some(message.to_string());
                    self.base
                        .config
                        .event_manager
                        .trigger_event(event_data)
                        .await;

                    if self.base.config.warn_as_error {
                        return Err(e);
                    }

                    return Ok(());
                }

                if is_not_found_error(&e) {
                    self.base
                        .send_stats(SyncWarning {
                            key: key.to_string(),
                        })
                        .await;
                    self.base.set_warning();

                    let message = "object not found. skipping.";
                    warn!(
                        worker_index = self.worker_index,
                        key = key,
                        error = error,
                        source = e.source(),
                        message
                    );

                    let mut event_data = EventData::new(EventType::SYNC_WARNING);
                    event_data.key = Some(object.key().to_string());
                    event_data.source_version_id = event_source_version_id(&object);
                    event_data.message = Some(message.to_string());
                    self.base
                        .config
                        .event_manager
                        .trigger_event(event_data)
                        .await;

                    if self.base.config.warn_as_error {
                        return Err(e);
                    }

                    return Ok(());
                }

                if is_access_denied_error(&e) {
                    self.base
                        .send_stats(SyncWarning {
                            key: key.to_string(),
                        })
                        .await;
                    self.base.set_warning();

                    let message = "access denied. skipping.";
                    warn!(
                        worker_index = self.worker_index,
                        key = key,
                        error = error,
                        source = e.source(),
                        message
                    );

                    let mut event_data = EventData::new(EventType::SYNC_WARNING);
                    event_data.key = Some(object.key().to_string());
                    event_data.source_version_id = event_source_version_id(&object);
                    event_data.message = Some(message.to_string());
                    self.base
                        .config
                        .event_manager
                        .trigger_event(event_data)
                        .await;

                    if self.base.config.warn_as_error {
                        return Err(e);
                    }

                    return Ok(());
                }

                if is_precondition_failed_error(&e) {
                    self.base
                        .send_stats(SyncWarning {
                            key: key.to_string(),
                        })
                        .await;
                    self.base.set_warning();

                    let message = "precondition(if-match/if-none-match/copy-source-if-match) failed. skipping.";
                    warn!(
                        worker_index = self.worker_index,
                        key = key,
                        error = error,
                        source = e.source(),
                        message
                    );

                    let mut event_data = EventData::new(EventType::SYNC_WARNING);
                    event_data.key = Some(object.key().to_string());
                    event_data.source_version_id = event_source_version_id(&object);
                    event_data.message = Some(message.to_string());
                    self.base
                        .config
                        .event_manager
                        .trigger_event(event_data)
                        .await;

                    if self.base.config.warn_as_error {
                        return Err(e);
                    }

                    return Ok(());
                }

                if is_invalid_object_state_error(&e) {
                    if !self.base.config.ignore_glacier_warnings {
                        let message = "Glacier InvalidObjectState. Skipping.";
                        warn!(
                            worker_index = self.worker_index,
                            key = key,
                            error = error,
                            source = e.source(),
                            message
                        );

                        let mut event_data = EventData::new(EventType::SYNC_WARNING);
                        event_data.key = Some(object.key().to_string());
                        event_data.source_version_id = event_source_version_id(&object);
                        event_data.message = Some(message.to_string());
                        self.base
                            .config
                            .event_manager
                            .trigger_event(event_data)
                            .await;

                        self.base
                            .send_stats(SyncWarning {
                                key: key.to_string(),
                            })
                            .await;
                        self.base.set_warning();

                        if self.base.config.warn_as_error {
                            return Err(e);
                        }
                    } else {
                        debug!(
                            worker_index = self.worker_index,
                            key = key,
                            "Ignoring Glacier InvalidObjectState. Skipping."
                        );
                    }

                    return Ok(());
                }

                self.base
                    .send_stats(SyncError {
                        key: key.to_string(),
                    })
                    .await;
                error!(
                    worker_index = self.worker_index,
                    key = key,
                    error = e.to_string(),
                    source = e.source(),
                    "non force retryable error has occurred."
                );

                Err(e)
            };
        }

        self.base
            .send_stats(SyncError {
                key: key.to_string(),
            })
            .await;

        error!(
            worker_index = self.worker_index,
            key = key,
            "force retry count exceeded."
        );
        Err(anyhow!("force retry count exceeded. key={}.", key,))
    }

    async fn sync_object(&self, object: S3syncObject) -> Result<()> {
        let key = object.key().to_string();

        if self.is_incompatible_object_with_local_storage(&object) {
            self.base
                .send_stats(SyncSkip {
                    key: object.key().to_string(),
                })
                .await;

            let message = "skip directory name suffix and non zero size object that is incompatible for local storage";
            warn!(
                worker_index = self.worker_index,
                key = key,
                size = object.size(),
                message
            );

            let mut event_data = EventData::new(EventType::SYNC_FILTERED);
            event_data.key = Some(object.key().to_string());
            event_data.source_version_id =
                object.version_id().map(|version_id| version_id.to_string());
            event_data.message = Some(message.to_string());
            self.base
                .config
                .event_manager
                .trigger_event(event_data)
                .await;

            return Ok(());
        }

        let head_object_checker = HeadObjectChecker::new(
            self.base.config.clone(),
            dyn_clone::clone_box(&*(*self.base.source.as_ref().unwrap())),
            dyn_clone::clone_box(&*(*self.base.target.as_ref().unwrap())),
            self.worker_index,
            self.get_sync_stats_report(),
            self.base.cancellation_token.clone(),
        );

        if self.base.config.report_sync_status {
            self.get_sync_stats_report()
                .lock()
                .unwrap()
                .increment_number_of_objects();
        }

        if self.base.config.report_sync_status
            && !self.base.config.report_metadata_sync_status
            && !self.base.config.report_tagging_sync_status
            && !self.base.config.report_annotations_sync_status
        {
            let (result, _) = head_object_checker.is_sync_required(&object).await;
            result?;
            return Ok(());
        } else {
            let (result, target_etag) = head_object_checker.is_sync_required(&object).await;
            let sync_required =
                result.context("pipeline::syncer::sync_object() -> is_sync_required() failed.")?;
            trace!(
                worker_index = self.worker_index,
                key = key.clone(),
                target_etag = target_etag,
                sync_required = sync_required,
                "head_object_checker.is_sync_required() ended.",
            );

            // Even if the object is not required to sync, we need to check tagging and metadata and annotation if report_sync_status is enabled.
            if sync_required || self.base.config.report_sync_status {
                self.sync_or_delete_object(object.clone(), target_etag)
                    .await?;
                return Ok(());
            }
        }

        let mut annotation_modified = false;
        if self.base.config.sync_latest_object_annotations {
            let source_version_id = object.version_id().map(|version_id| version_id.to_string());
            annotation_modified = self
                .sync_object_annotations(&key, source_version_id, None)
                .await?;
            if annotation_modified {
                self.base
                    .send_stats(SyncComplete {
                        key: key.to_string(),
                    })
                    .await;
            }
        }

        if self.base.config.sync_latest_tagging {
            if self.sync_tagging(&key).await? {
                if !annotation_modified {
                    self.base
                        .send_stats(SyncComplete {
                            key: key.to_string(),
                        })
                        .await;
                }

                return Ok(());
            }
        }

        if !annotation_modified {
            self.base
                .send_stats(SyncSkip {
                    key: key.to_string(),
                })
                .await;
        }

        Ok(())
    }

    fn is_incompatible_object_with_local_storage(&self, object: &S3syncObject) -> bool {
        self.base.target.as_ref().unwrap().is_local_storage()
            && is_object_with_directory_name_suffix_and_none_zero_size(object)
    }

    async fn sync_object_versions(&self, object: S3syncObject) -> Result<()> {
        let versioning_info_collector = VersioningInfoCollector::new(
            self.base.config.clone(),
            dyn_clone::clone_box(&*(*self.base.target.as_ref().unwrap())),
            self.worker_index,
        );

        // This is special for test emulation.
        #[allow(clippy::collapsible_if)]
        if cfg!(e2e_test_dangerous_simulations) {
            self.do_cancel_simulation("sync_object_versions");
        }

        let objects_to_sync = versioning_info_collector
            .collect_object_versions_to_sync(&object)
            .await?;

        for object in objects_to_sync {
            if self.base.config.enable_versioning {
                self.sync_or_delete_object(object.clone(), None).await?;
            } else {
                // If point-in-time is enabled, head_object_checker may be used.
                self.sync_object(object).await?;
            }
        }

        Ok(())
    }

    #[allow(clippy::needless_bool)]
    #[allow(clippy::needless_late_init)]
    async fn sync_or_delete_object(
        &self,
        object: S3syncObject,
        target_etag: Option<String>,
    ) -> Result<Option<PutObjectOutput>> {
        let key = object.key();

        let mut event_data = EventData::new(EventType::UNDEFINED);
        event_data.key = Some(object.key().to_string());
        event_data.source_version_id = object.version_id().map(|version_id| version_id.to_string());

        if object.is_delete_marker() {
            if !self.base.config.enable_versioning {
                panic!(
                    "delete operation is not allowed to be used without versioning. It is a bug in the code."
                );
            }

            self.delete_object(key).await?;

            self.base
                .send_stats(SyncDelete {
                    key: key.to_string(),
                })
                .await;

            event_data.event_type = EventType::SYNC_DELETE;
            self.base
                .config
                .event_manager
                .trigger_event(event_data.clone())
                .await;

            return Ok(None);
        }

        event_data.event_type = EventType::SYNC_START;
        self.base
            .config
            .event_manager
            .trigger_event(event_data.clone())
            .await;

        let size = object.size();

        #[cfg(e2e_test_dangerous_simulations)]
        {
            self.do_precondition_error_simulation(
                "ObjectSyncer::sync_or_delete_object-precondition",
            )?;

            if crate::pipeline::syncer::is_error_simulation_point(
                &self.base.config,
                "ObjectSyncer::receive_and_filter-invalid_object_state_error",
            ) {
                return Err(anyhow!(build_get_object_invalid_object_state_error()));
            }
        }

        // Get the first chunk range if multipart upload is required.
        // If not, the whole object will be downloaded.
        let range = self.get_first_chunk_range(object.clone()).await?;

        debug!(
            worker_index = self.worker_index,
            key = key,
            size = size,
            range = range.as_deref(),
            "first chunk range for the object",
        );
        let get_object_output = if self.base.config.server_side_copy {
            // If server-side copy is enabled, we can use head_object to get the object attributes.
            let head_object_result = self
                .base
                .source
                .as_ref()
                .unwrap()
                .head_object(
                    key,
                    object.version_id().map(|version_id| version_id.to_string()),
                    self.base.config.additional_checksum_mode.clone(),
                    range.clone(),
                    self.base.config.source_sse_c.clone(),
                    self.base.config.source_sse_c_key.clone(),
                    self.base.config.source_sse_c_key_md5.clone(),
                )
                .await?;
            Ok(convert_head_to_get_object_output(head_object_result))
        } else {
            self.get_object(
                key,
                object.version_id().map(|version_id| version_id.to_string()),
                self.base.config.additional_checksum_mode.clone(),
                range.clone(),
                self.base.config.source_sse_c.clone(),
                self.base.config.source_sse_c_key.clone(),
                self.base.config.source_sse_c_key_md5.clone(),
            )
            .await
        };

        // This is special for test emulation.
        #[allow(clippy::collapsible_if)]
        if cfg!(e2e_test_dangerous_simulations) {
            self.do_cancel_simulation("sync_or_delete_object");
        }

        if self.base.cancellation_token.is_cancelled() {
            info!(
                worker_index = self.worker_index,
                key = key,
                "get_object() has been cancelled."
            );

            return Ok(None);
        }

        let put_object_output: Option<PutObjectOutput>;
        let mut is_callback_cancelled = false;
        match get_object_output {
            Ok(get_object_output) => {
                if let Some(range) = range.as_deref() {
                    verify_ranged_get_object_output(key, range, &get_object_output, size as u64)?;
                } else if !self.base.config.dry_run && !self.base.config.server_side_copy {
                    // The whole object is downloaded. The target (e.g. local storage) writes
                    // whatever the source returns, so the body must be the listed object.
                    verify_content_length(key, &get_object_output, size as u64)?;
                }

                // Content-Type filtering
                if !self
                    .decide_sync_target_by_include_content_type_regex(
                        key,
                        get_object_output.content_type(),
                    )
                    .await
                {
                    let mut event_data = EventData::new(EventType::SYNC_FILTERED);
                    event_data.key = Some(key.to_string());
                    event_data.source_version_id =
                        object.version_id().map(|version_id| version_id.to_string());
                    event_data.source_content_type =
                        get_object_output.content_type().map(|ct| ct.to_string());
                    event_data.source_size = Some(object.size() as u64);
                    event_data.source_last_modified = Some(*object.last_modified());
                    event_data.message =
                        Some("Filtered by --filter-include-content-type-regex".to_string());
                    self.base
                        .config
                        .event_manager
                        .trigger_event(event_data)
                        .await;

                    return Ok(None);
                }
                if !self
                    .decide_sync_target_by_exclude_content_type_regex(
                        key,
                        get_object_output.content_type(),
                    )
                    .await
                {
                    let mut event_data = EventData::new(EventType::SYNC_FILTERED);
                    event_data.key = Some(key.to_string());
                    event_data.source_version_id =
                        object.version_id().map(|version_id| version_id.to_string());
                    event_data.source_content_type =
                        get_object_output.content_type().map(|ct| ct.to_string());
                    event_data.source_size = Some(object.size() as u64);
                    event_data.source_last_modified = Some(*object.last_modified());
                    event_data.message =
                        Some("Filtered by --filter-exclude-content-type-regex".to_string());
                    self.base
                        .config
                        .event_manager
                        .trigger_event(event_data)
                        .await;

                    return Ok(None);
                }

                // Metadata filtering
                if !self
                    .decide_sync_target_by_include_metadata_regex(key, get_object_output.metadata())
                    .await
                {
                    let mut event_data = EventData::new(EventType::SYNC_FILTERED);
                    event_data.key = Some(key.to_string());
                    event_data.source_version_id =
                        object.version_id().map(|version_id| version_id.to_string());
                    event_data.source_user_defined_metadata =
                        if get_object_output.metadata().is_none() {
                            None
                        } else {
                            Some(format_metadata(get_object_output.metadata().unwrap()))
                        };
                    event_data.source_size = Some(object.size() as u64);
                    event_data.source_last_modified = Some(*object.last_modified());
                    event_data.message =
                        Some("Filtered by --filter-include-metadata-regex".to_string());
                    self.base
                        .config
                        .event_manager
                        .trigger_event(event_data)
                        .await;

                    return Ok(None);
                }
                if !self
                    .decide_sync_target_by_exclude_metadata_regex(key, get_object_output.metadata())
                    .await
                {
                    let mut event_data = EventData::new(EventType::SYNC_FILTERED);
                    event_data.key = Some(key.to_string());
                    event_data.source_version_id =
                        object.version_id().map(|version_id| version_id.to_string());
                    event_data.source_user_defined_metadata =
                        if get_object_output.metadata().is_none() {
                            None
                        } else {
                            Some(format_metadata(get_object_output.metadata().unwrap()))
                        };
                    event_data.source_size = Some(object.size() as u64);
                    event_data.source_last_modified = Some(*object.last_modified());
                    event_data.message =
                        Some("Filtered by --filter-exclude-metadata-regex".to_string());
                    self.base
                        .config
                        .event_manager
                        .trigger_event(event_data)
                        .await;

                    return Ok(None);
                }

                if self.base.config.report_metadata_sync_status {
                    self.check_metadata_sync_status(key, &get_object_output)
                        .await?;
                    if !self.base.config.report_tagging_sync_status
                        && !self.base.config.report_annotations_sync_status
                    {
                        return Ok(None);
                    }
                }

                let mut get_object_tagging_output = None;
                let get_object_output_tagging;
                let source_tagging;
                if self.base.config.filter_config.include_tag_regex.is_some()
                    || self.base.config.filter_config.exclude_tag_regex.is_some()
                    || self.base.config.report_tagging_sync_status
                {
                    get_object_tagging_output =
                        self.get_object_tagging(key, &get_object_output).await?;
                    if get_object_tagging_output.is_some() {
                        get_object_output_tagging = get_object_tagging_output.clone().unwrap();
                        source_tagging = Some(get_object_output_tagging.tag_set());
                    } else {
                        source_tagging = None
                    }

                    // Tagging filtering
                    if self.base.config.filter_config.include_tag_regex.is_some()
                        || self.base.config.filter_config.exclude_tag_regex.is_some()
                    {
                        if !self
                            .decide_sync_target_by_include_tag_regex(key, source_tagging)
                            .await
                        {
                            let mut event_data = EventData::new(EventType::SYNC_FILTERED);
                            event_data.key = Some(key.to_string());
                            event_data.source_version_id =
                                object.version_id().map(|version_id| version_id.to_string());
                            event_data.source_tagging = source_tagging.map(format_tags);
                            event_data.source_size = Some(object.size() as u64);
                            event_data.source_last_modified = Some(*object.last_modified());
                            event_data.message =
                                Some("Filtered by --filter-include-tag-regex".to_string());
                            self.base
                                .config
                                .event_manager
                                .trigger_event(event_data)
                                .await;

                            return Ok(None);
                        }
                        if !self
                            .decide_sync_target_by_exclude_tag_regex(key, source_tagging)
                            .await
                        {
                            let mut event_data = EventData::new(EventType::SYNC_FILTERED);
                            event_data.key = Some(key.to_string());
                            event_data.source_version_id =
                                object.version_id().map(|version_id| version_id.to_string());
                            event_data.source_tagging = source_tagging.map(format_tags);
                            event_data.source_size = Some(object.size() as u64);
                            event_data.source_last_modified = Some(*object.last_modified());
                            event_data.message =
                                Some("Filtered by --filter-exclude-tag-regex".to_string());
                            self.base
                                .config
                                .event_manager
                                .trigger_event(event_data)
                                .await;

                            return Ok(None);
                        }
                    }
                } else {
                    source_tagging = None;
                }

                if self.base.config.report_tagging_sync_status {
                    self.check_tagging_sync_status(key, object.version_id(), source_tagging)
                        .await?;
                    if !self.base.config.report_annotations_sync_status {
                        return Ok(None);
                    }
                }

                if self.base.config.report_annotations_sync_status {
                    self.check_annotations_sync_status(key).await?;

                    // If report_annotations_sync_status is enabled, we don't need to sync the object.
                    return Ok(None);
                }

                let tagging = if self.base.config.disable_tagging {
                    None
                } else if self.base.config.tagging.is_some() {
                    self.base.config.tagging.clone()
                } else {
                    if get_object_tagging_output.is_none() {
                        get_object_tagging_output =
                            self.get_object_tagging(key, &get_object_output).await?;
                    }
                    if get_object_tagging_output.is_some() {
                        trace!(
                            worker_index = self.worker_index,
                            key = key,
                            "tagging = {:?}.",
                            get_object_tagging_output.as_ref().unwrap().tag_set()
                        );
                        generate_tagging_string(&get_object_tagging_output)
                    } else {
                        None
                    }
                };

                // If multipart upload is required, the first chunk does not contain the final checksum.
                // So, we need to get the final checksum from the head object.
                let final_checksum = self
                    .get_final_checksum(
                        &get_object_output,
                        range,
                        object.clone(),
                        object.checksum_algorithm(),
                    )
                    .await?;

                let object_checksum = self
                    .build_object_checksum(
                        key,
                        &get_object_output,
                        object.checksum_algorithm(),
                        final_checksum.clone(),
                    )
                    .await?;

                let if_match = if self.base.config.if_match {
                    if target_etag.is_none() {
                        self.get_etag_from_target_key_map(key)
                    } else {
                        target_etag.clone()
                    }
                } else {
                    None
                };

                let if_none_match = if self.base.config.if_none_match {
                    Some("*".to_string())
                } else {
                    None
                };

                let copy_source_if_match = if self.base.config.copy_source_if_match {
                    object.e_tag().map(|etag| etag.to_string())
                } else {
                    None
                };

                let source_checksum_to_verify =
                    self.source_checksum_to_verify(final_checksum, object.checksum_algorithm());

                let put_object_output_result = self
                    .put_object(
                        key,
                        size as u64,
                        source_checksum_to_verify,
                        get_object_output,
                        tagging,
                        object_checksum,
                        if_match,
                        if_none_match,
                        copy_source_if_match,
                    )
                    .await;
                if let Err(e) = put_object_output_result {
                    self.handle_put_object_error(key, e).await?;
                    return Ok(None);
                }

                // If preprocess_callback is registered and preprocess was cancelled, e_tag will be None.
                // Local storage never runs the preprocess callback and never returns an e_tag.
                if self.base.config.preprocess_manager.is_callback_registered()
                    && !self.base.target.as_ref().unwrap().is_local_storage()
                    && put_object_output_result.as_ref().unwrap().e_tag.is_none()
                {
                    is_callback_cancelled = true;
                }

                put_object_output = Some(put_object_output_result.unwrap());
            }
            Err(e) => {
                return Err(e);
            }
        }

        let target_etag = put_object_output
            .as_ref()
            .unwrap()
            .e_tag()
            .map(|etag| etag.to_string());

        // If single part upload is used, there is no need to sync object annotation(Done by ServerSide Copy: CopyObject)
        let need_sync_annotations =
            if self.base.config.server_side_copy && !is_multipart_upload_e_tag(&target_etag) {
                false
            } else {
                true
            };

        if !is_callback_cancelled
            && (self.base.config.enable_sync_object_annotations
                || self.base.config.sync_latest_object_annotations)
            && need_sync_annotations
        {
            let source_version_id = object.version_id().map(|version_id| version_id.to_string());
            let target_version_id = put_object_output
                .as_ref()
                .unwrap()
                .version_id()
                .map(|version_id| version_id.to_string());

            self.sync_object_annotations(key, source_version_id, target_version_id)
                .await?;
        }

        if !is_callback_cancelled {
            self.base
                .send_stats(SyncComplete {
                    key: key.to_string(),
                })
                .await;
        } else {
            let mut event_data = EventData::new(EventType::SYNC_CANCEL);
            event_data.key = Some(object.key().to_string());
            event_data.source_version_id =
                object.version_id().map(|version_id| version_id.to_string());
            self.base
                .config
                .event_manager
                .trigger_event(event_data)
                .await;

            self.base
                .send_stats(SyncSkip {
                    key: key.to_string(),
                })
                .await;
        }

        self.base.send(object).await?;
        Ok(put_object_output)
    }

    async fn sync_tagging(&self, key: &str) -> Result<bool> {
        let source_tagging = self
            .base
            .source
            .as_ref()
            .unwrap()
            .get_object_tagging(key, None)
            .await?;
        let target_tagging = self
            .base
            .target
            .as_ref()
            .unwrap()
            .get_object_tagging(key, None)
            .await?;

        let source_tagging_map = tag_set_to_map(source_tagging.tag_set());
        let target_tagging_map = tag_set_to_map(target_tagging.tag_set());

        if source_tagging_map != target_tagging_map {
            trace!(
                worker_index = self.worker_index,
                key = key,
                "new tagging = {:?}.",
                source_tagging.tag_set()
            );

            if source_tagging.tag_set().as_ref().is_empty() {
                self.base
                    .target
                    .as_ref()
                    .unwrap()
                    .delete_object_tagging(key, None)
                    .await?;
            } else {
                self.base
                    .target
                    .as_ref()
                    .unwrap()
                    .put_object_tagging(key, None, build_tagging(source_tagging.tag_set()))
                    .await?;
            }

            return Ok(true);
        }

        Ok(false)
    }

    async fn sync_object_annotations(
        &self,
        key: &str,
        source_version_id: Option<String>,
        target_version_id: Option<String>,
    ) -> Result<bool> {
        let source_annotation_map = self
            .base
            .source
            .as_ref()
            .unwrap()
            .list_object_annotations(key, source_version_id.clone(), self.base.config.max_keys)
            .await?;
        let target_annotation_map_result = self
            .base
            .target
            .as_ref()
            .unwrap()
            .list_object_annotations(key, target_version_id.clone(), self.base.config.max_keys)
            .await;
        let target_annotation_map = match target_annotation_map_result {
            Ok(target_annotation_map) => target_annotation_map,
            Err(e) => {
                if is_not_found_error(&e) && self.base.config.dry_run {
                    // This is a dry-run mode, so we do not return an error if the target object is not found.
                    // All annotations should be copied
                    AnnotationMap::new()
                } else {
                    return Err(e);
                }
            }
        };

        let annotation_differences = generate_annotation_differences(
            key,
            &source_annotation_map,
            &target_annotation_map,
            self.base.config.disable_check_annotation_etag,
        );
        let need_modify = !(annotation_differences.added.is_empty()
            && annotation_differences.modified.is_empty()
            && annotation_differences.deleted.is_empty());
        let mut annotations_to_be_copied = annotation_differences.added.clone();
        annotations_to_be_copied.extend(annotation_differences.modified.clone());

        debug!(
            key = key,
            source_version_id = source_version_id.as_deref().unwrap_or("None"),
            target_version_id = target_version_id.as_deref().unwrap_or("None"),
            "Annotations to be copied: {:?}",
            annotations_to_be_copied
        );

        let mut annotation_copy_tasks = FuturesUnordered::new();
        let semaphore = self
            .base
            .config
            .clone()
            .target_client_config
            .unwrap()
            .parallel_upload_semaphore;
        for added_annotation_name in annotations_to_be_copied {
            let source = dyn_clone::clone_box(&**self.base.source.as_ref().unwrap());
            let target = dyn_clone::clone_box(&**self.base.target.as_ref().unwrap());
            let source_version_id = source_version_id.clone();
            let target_version_id = target_version_id.clone();
            let key = key.to_string();
            let checksum_mode = self.base.config.additional_checksum_mode.clone();
            let permit = semaphore.clone().acquire_owned().await;

            let task: JoinHandle<Result<()>> = task::spawn(async move {
                let _permit = permit; // Keep the semaphore permit in scope
                let annotation_data = source
                    .get_object_annotation(
                        &key,
                        source_version_id.clone(),
                        &added_annotation_name,
                        checksum_mode,
                    )
                    .await?;

                target
                    .copy_object_annotation(
                        &key,
                        target_version_id.clone(),
                        &added_annotation_name,
                        annotation_data,
                    )
                    .await?;

                Ok(())
            });
            annotation_copy_tasks.push(task);
        }

        while let Some(result) = annotation_copy_tasks.next().await {
            result??;
        }

        debug!(
            key = key,
            source_version_id = source_version_id.as_deref().unwrap_or("None"),
            target_version_id = target_version_id.as_deref().unwrap_or("None"),
            "Annotations to be deleted: {:?}",
            annotation_differences.deleted
        );

        let mut annotation_delete_tasks = FuturesUnordered::new();
        for annotation_name_to_be_deleted in annotation_differences.deleted {
            let target = dyn_clone::clone_box(&**self.base.target.as_ref().unwrap());
            let target_version_id = target_version_id.clone();
            let key = key.to_string();
            let permit = semaphore.clone().acquire_owned().await;

            let task: JoinHandle<Result<()>> = task::spawn(async move {
                let _permit = permit; // Keep the semaphore permit in scope
                target
                    .delete_object_annotation(
                        &key,
                        target_version_id.clone(),
                        &annotation_name_to_be_deleted,
                    )
                    .await?;
                Ok(())
            });

            annotation_delete_tasks.push(task);
        }

        while let Some(result) = annotation_delete_tasks.next().await {
            result??;
        }

        Ok(need_modify)
    }

    async fn check_annotations_sync_status(&self, key: &str) -> Result<()> {
        let source_annotation_map = self
            .base
            .source
            .as_ref()
            .unwrap()
            .list_object_annotations(key, None, self.base.config.max_keys)
            .await?;

        let target_annotation_map_result = self
            .base
            .target
            .as_ref()
            .unwrap()
            .list_object_annotations(key, None, self.base.config.max_keys)
            .await;
        if let Err(e) = target_annotation_map_result {
            // This is a report mode, so we do not return an error if the target object is not found.
            if is_not_found_error(&e) {
                return Ok(());
            }
            return Err(e);
        }
        let target_annotation_map = target_annotation_map_result.unwrap();

        let annotation_differences = generate_annotation_differences(
            key,
            &source_annotation_map,
            &target_annotation_map,
            self.base.config.disable_check_annotation_etag,
        );

        for annotation_name in annotation_differences.unmodified {
            info!(
                name = ANNOTATION_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_ANNOTATION_TYPE,
                status = SYNC_STATUS_MATCHES,
                key = key,
                source_version_id = "",
                target_version_id = "",
                source_annotation_name = annotation_name,
                target_annotation_name = annotation_name,
                source_annotation_etag = normalize_e_tag(&source_annotation_map.get(&annotation_name).unwrap().e_tag.clone()),
                target_annotation_etag = normalize_e_tag(&target_annotation_map.get(&annotation_name).unwrap().e_tag.clone()),
                source_annotation_size = source_annotation_map.get(&annotation_name).unwrap().size,
                target_annotation_size = target_annotation_map.get(&annotation_name).unwrap().size
            );
            self.sync_stats_report
                .lock()
                .unwrap()
                .increment_annotation_matches();
        }

        for annotation_name in annotation_differences.added {
            info!(
                name = ANNOTATION_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_ANNOTATION_TYPE,
                status = SYNC_STATUS_MISMATCH,
                key = key,
                source_version_id = "",
                target_version_id = "",
                source_annotation_name = annotation_name,
                target_annotation_name = "",
                source_annotation_etag = normalize_e_tag(&source_annotation_map.get(&annotation_name).unwrap().e_tag.clone()),
                target_annotation_etag = "",
                source_annotation_size = source_annotation_map.get(&annotation_name).unwrap().size,
            );
            self.sync_stats_report
                .lock()
                .unwrap()
                .increment_annotation_mismatch();
            self.base.set_warning();
        }

        for annotation_name in annotation_differences.deleted {
            info!(
                name = ANNOTATION_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_ANNOTATION_TYPE,
                status = SYNC_STATUS_MISMATCH,
                key = key,
                source_version_id = "",
                target_version_id = "",
                source_annotation_name = "",
                target_annotation_name = annotation_name,
                source_annotation_etag = "",
                target_annotation_etag = normalize_e_tag(&target_annotation_map.get(&annotation_name).unwrap().e_tag.clone()),
                target_annotation_size = target_annotation_map.get(&annotation_name).unwrap().size
            );
            self.sync_stats_report
                .lock()
                .unwrap()
                .increment_annotation_mismatch();
            self.base.set_warning();
        }

        for annotation_name in annotation_differences.modified {
            info!(
                name = ANNOTATION_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_ANNOTATION_TYPE,
                status = SYNC_STATUS_MISMATCH,
                key = key,
                source_version_id = "",
                target_version_id = "",
                source_annotation_name = annotation_name,
                target_annotation_name = annotation_name,
                source_annotation_etag = normalize_e_tag(&source_annotation_map.get(&annotation_name).unwrap().e_tag.clone()),
                target_annotation_etag = normalize_e_tag(&target_annotation_map.get(&annotation_name).unwrap().e_tag.clone()),
                source_annotation_size = source_annotation_map.get(&annotation_name).unwrap().size,
                target_annotation_size = target_annotation_map.get(&annotation_name).unwrap().size
            );
            self.sync_stats_report
                .lock()
                .unwrap()
                .increment_annotation_mismatch();
            self.base.set_warning();
        }

        Ok(())
    }

    async fn handle_put_object_error(&self, key: &str, e: Error) -> Result<()> {
        // The modified-source, force-retry and Glacier branches of sync_object_with_force_retry()
        // record the warning and emit the event, so do not record it twice. A Glacier
        // InvalidObjectState reaches here from CopyObject/UploadPartCopy with --server-side-copy,
        // and --ignore-glacier-warnings must leave no warning.
        if source_object_modified_warning_message(&e, false).is_some()
            || is_force_retryable_error(&e)
            || is_invalid_object_state_error(&e)
        {
            return Err(e);
        }

        self.base
            .send_stats(SyncWarning {
                key: key.to_string(),
            })
            .await;
        self.base.set_warning();

        if error::is_cancelled_error(&e) {
            let message = "put_object() has been cancelled.";
            warn!(worker_index = self.worker_index, key = key, message);

            let mut event_data = EventData::new(EventType::SYNC_WARNING);
            event_data.key = Some(key.to_string());
            event_data.message = Some(message.to_string());
            self.base
                .config
                .event_manager
                .trigger_event(event_data)
                .await;

            return Ok(());
        }

        if is_directory_traversal_error(&e) {
            let message = "object references a current/parent directory.";
            warn!(worker_index = self.worker_index, key = key, message);

            let mut event_data = EventData::new(EventType::SYNC_WARNING);
            event_data.key = Some(key.to_string());
            event_data.message = Some(message.to_string());
            self.base
                .config
                .event_manager
                .trigger_event(event_data)
                .await;

            if self.base.config.warn_as_error {
                return Err(e);
            }

            return Ok(());
        }

        let message = "put_object() failed.";
        warn!(
            worker_index = self.worker_index,
            key = key,
            error = e.to_string(),
            source = e.source(),
            message
        );

        let mut event_data = EventData::new(EventType::SYNC_WARNING);
        event_data.key = Some(key.to_string());
        event_data.message = Some(message.to_string());
        self.base
            .config
            .event_manager
            .trigger_event(event_data)
            .await;

        Err(e)
    }

    #[allow(clippy::too_many_arguments)]
    async fn get_object(
        &self,
        key: &str,
        version_id: Option<String>,
        checksum_mode: Option<ChecksumMode>,
        range: Option<String>,
        sse_c: Option<String>,
        sse_c_key: SseCustomerKey,
        sse_c_key_md5: Option<String>,
    ) -> Result<GetObjectOutput> {
        self.base
            .source
            .as_ref()
            .unwrap()
            .get_object(
                key,
                version_id,
                checksum_mode,
                range,
                sse_c,
                sse_c_key,
                sse_c_key_md5,
                None,
            )
            .await
            .context("pipeline::syncer::get_object() failed.")
    }

    #[allow(clippy::too_many_arguments)]
    async fn put_object(
        &self,
        key: &str,
        source_size: u64,
        source_additional_checksum: Option<String>,
        get_object_output: GetObjectOutput,
        tagging: Option<String>,
        object_checksum: Option<ObjectChecksum>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        copy_source_if_match: Option<String>,
    ) -> Result<PutObjectOutput> {
        // This is special for test emulation.
        #[allow(clippy::collapsible_if)]
        if cfg!(e2e_test_dangerous_simulations) {
            self.do_cancel_simulation("put_object");
        }

        self.base
            .target
            .as_ref()
            .unwrap()
            .put_object(
                key,
                dyn_clone::clone_box(&*(*self.base.source.as_ref().unwrap())),
                source_size,
                source_additional_checksum,
                get_object_output,
                tagging,
                object_checksum,
                if_match,
                if_none_match,
                copy_source_if_match,
            )
            .await
            .context("pipeline::syncer::put_object() failed.")
    }

    async fn delete_object(&self, key: &str) -> Result<DeleteObjectOutput> {
        self.base
            .target
            .as_ref()
            .unwrap()
            .delete_object(key, None, None)
            .await
            .context("pipeline::syncer::delete_object() failed.")
    }

    async fn get_object_tagging(
        &self,
        key: &str,
        get_object_output: &GetObjectOutput,
    ) -> Result<Option<GetObjectTaggingOutput>> {
        if get_object_output.tag_count().is_none_or(|count| count == 0) {
            return Ok(None);
        }

        let get_object_tagging_output = self
            .base
            .source
            .as_ref()
            .unwrap()
            .get_object_tagging(
                key,
                get_object_output
                    .version_id()
                    .map(|version_id| version_id.to_string()),
            )
            .await
            .context("pipeline::syncer::get_object_tagging() failed.")?;

        Ok(Some(get_object_tagging_output))
    }

    /// Returns the source checksum that the target storage verifies the transferred object with.
    ///
    /// The checksum of an S3 source object is calculated with the algorithm of that object. An S3
    /// target can compare it only with a checksum of the same algorithm; otherwise there is no
    /// source checksum to verify, and the target storage reports that the verification is skipped.
    fn source_checksum_to_verify(
        &self,
        source_final_checksum: Option<String>,
        source_checksum_algorithm: Option<&[ChecksumAlgorithm]>,
    ) -> Option<String> {
        // build_object_checksum() handles such an object as if it had no additional checksum,
        // so there is no algorithm or object parts to verify its checksum with.
        if self.skip_composite_checksum(&source_final_checksum) {
            return None;
        }

        // A local source calculates the checksum with the target algorithm, and a local target
        // calculates the checksum of the file with the source algorithm.
        if self.base.source.as_ref().unwrap().is_local_storage()
            || self.base.target.as_ref().unwrap().is_local_storage()
        {
            return source_final_checksum;
        }

        let target_checksum_algorithm = self.base.config.additional_checksum_algorithm.as_ref()?;
        let source_checksum_algorithm =
            self.source_checksum_algorithm(source_checksum_algorithm)?;
        if &source_checksum_algorithm == target_checksum_algorithm {
            source_final_checksum
        } else {
            None
        }
    }

    /// Returns whether the checksum of the source object is left unverified because the checksum
    /// mode was only enabled by default and the checksum is not a full object checksum.
    ///
    /// A composite checksum needs the object parts from GetObjectAttributes, which a default
    /// sync must not require (s3:GetObjectAttributes may not be granted).
    fn skip_composite_checksum(&self, source_final_checksum: &Option<String>) -> bool {
        self.base.config.additional_checksum_mode_by_default
            && !is_full_object_checksum(source_final_checksum)
    }

    /// Returns the algorithm that the final checksum of an S3 source object is read with.
    ///
    /// It is the algorithm the listing reports for the object. Some S3-compatible storages list
    /// no algorithm but return the checksum with GetObject and HeadObject; the checksum is then
    /// read with the target algorithm, if there is one.
    fn source_checksum_algorithm(
        &self,
        listed_checksum_algorithm: Option<&[ChecksumAlgorithm]>,
    ) -> Option<ChecksumAlgorithm> {
        match listed_checksum_algorithm {
            // Only one algorithm supported
            Some([algorithm, ..]) => Some(algorithm.clone()),
            _ => self.base.config.additional_checksum_algorithm.clone(),
        }
    }

    async fn get_final_checksum(
        &self,
        get_object_output: &GetObjectOutput,
        range: Option<String>,
        object: S3syncObject,
        checksum_algorithm: Option<&[ChecksumAlgorithm]>,
    ) -> Result<Option<String>> {
        // If the object is from local storage, we can get the additional checksum directly.
        if self.base.source.as_ref().unwrap().is_local_storage() {
            return Ok(get_additional_checksum(
                get_object_output,
                self.base.config.additional_checksum_algorithm.clone(),
            ));
        }

        // If additional_checksum_mode is not set in remote storage, we cannot get the final checksum.
        if self.base.config.additional_checksum_mode.is_none() {
            return Ok(None);
        }

        let additional_checksum_algorithm = self.source_checksum_algorithm(checksum_algorithm);

        // If range option is not specified, the final checksum is already calculated.
        // It is the checksum of the source algorithm, like the one of the head object below:
        // whether it is a full object checksum decides whether the object has object parts.
        if range.is_none() {
            return Ok(get_additional_checksum(
                get_object_output,
                additional_checksum_algorithm,
            ));
        }

        // if range option is specified, we need to get the final checksum from the head object.
        let head_object_result = self
            .base
            .source
            .as_ref()
            .unwrap()
            .head_object(
                object.key(),
                object.version_id().map(|version_id| version_id.to_string()),
                self.base.config.additional_checksum_mode.clone(),
                None,
                self.base.config.source_sse_c.clone(),
                self.base.config.source_sse_c_key.clone(),
                self.base.config.source_sse_c_key_md5.clone(),
            )
            .await
            .context("pipeline::syncer::get_final_checksum() failed.");

        if head_object_result.is_err() {
            let message = "failed to get object parts information. \
                checksum verification may fail. This is most likely due to the lack of HeadObject support for partNumber parameter.";
            warn!(
                worker_index = self.worker_index,
                key = object.key(),
                message
            );

            let mut event_data = EventData::new(EventType::SYNC_WARNING);
            event_data.key = Some(object.key().to_string());
            event_data.source_version_id =
                object.version_id().map(|version_id| version_id.to_string());
            event_data.message = Some(message.to_string());
            self.base
                .config
                .event_manager
                .trigger_event(event_data)
                .await;

            self.base
                .send_stats(SyncWarning {
                    key: object.key().to_string(),
                })
                .await;
            self.base.set_warning();

            return Ok(None);
        }

        let head_object_output = head_object_result.unwrap();

        // The HeadObject request is not pinned to the object of the first chunk. If the source
        // object was overwritten in between, its checksum is not the one of the downloaded body.
        let first_chunk_e_tag = normalize_e_tag(&get_object_output.e_tag().map(str::to_string));
        let head_object_e_tag = normalize_e_tag(&head_object_output.e_tag().map(str::to_string));
        if first_chunk_e_tag.is_some()
            && head_object_e_tag.is_some()
            && first_chunk_e_tag != head_object_e_tag
        {
            debug!(
                worker_index = self.worker_index,
                key = object.key(),
                first_chunk_e_tag = first_chunk_e_tag,
                head_object_e_tag = head_object_e_tag,
                "the ETag of the source object has changed since the first chunk was downloaded."
            );
            return Err(anyhow!(S3syncError::SourceObjectModified));
        }

        Ok(get_additional_checksum_with_head_object(
            &head_object_output,
            additional_checksum_algorithm,
        ))
    }

    async fn get_first_chunk_range(&self, object: S3syncObject) -> Result<Option<String>> {
        // If the object size is less than the minimum chunk size, no need to get the first chunk range.
        if self.base.config.dry_run || object.size() < MINIMUM_CHUNKSIZE as i64 {
            return Ok(None);
        }

        if self.base.source.as_ref().unwrap().is_local_storage() {
            if self
                .base
                .config
                .transfer_config
                .is_multipart_upload_required(object.size() as u64)
            {
                let first_chunk_size = if object.size()
                    < self.base.config.transfer_config.multipart_chunksize as i64
                {
                    object.size() as u64
                } else {
                    self.base.config.transfer_config.multipart_chunksize
                };
                return Ok(Some(format!("bytes=0-{}", first_chunk_size - 1)));
            }
            return Ok(None);
        }

        // If auto_chunksize is enabled, we need to get the first chunk size from the head object.
        // Without auto_chunksize, we do not need to get the first chunk range, even if the object has a additional checksum,
        if self.base.config.transfer_config.auto_chunksize {
            let head_object_result = self
                .base
                .source
                .as_ref()
                .unwrap()
                .head_object_first_part(
                    object.key(),
                    object.version_id().map(|version_id| version_id.to_string()),
                    Some(ChecksumMode::Enabled),
                    self.base.config.source_sse_c.clone(),
                    self.base.config.source_sse_c_key.clone(),
                    self.base.config.source_sse_c_key_md5.clone(),
                )
                .await
                .context("pipeline::syncer::get_first_chunk_range() failed.")?;

            return Ok(Some(format!(
                "bytes=0-{}",
                head_object_result.content_length.unwrap() - 1
            )));
        }

        if !self
            .base
            .config
            .transfer_config
            .is_multipart_upload_required(object.size() as u64)
        {
            return Ok(None);
        }

        let first_chunk_size =
            if object.size() < self.base.config.transfer_config.multipart_chunksize as i64 {
                object.size() as u64
            } else {
                self.base.config.transfer_config.multipart_chunksize
            };
        Ok(Some(format!("bytes=0-{}", first_chunk_size - 1)))
    }

    #[allow(clippy::too_many_arguments)]
    async fn get_object_parts_if_necessary(
        &self,
        key: &str,
        version_id: Option<&str>,
        e_tag: Option<&str>,
        first_chunk_content_length: i64,
        checksum_algorithm: Option<&[ChecksumAlgorithm]>,
        full_object_checksum: bool,
        range: Option<&str>,
    ) -> Result<Option<Vec<ObjectPart>>> {
        if (!e_tag_verify::is_multipart_upload_e_tag(&e_tag.map(|e_tag| e_tag.to_string()))
            && range.is_none())
            || self.base.config.dry_run
        {
            return Ok(None);
        }

        let key = key.to_string();

        // If auto_chunksize is disabled, we still need to get the object parts if the checksum algorithm is specified.
        if let Some(algorithm) = checksum_algorithm {
            // A full object checksum has no object parts.
            if !algorithm.is_empty() && !full_object_checksum {
                let object_parts = self
                    .base
                    .source
                    .as_ref()
                    .unwrap()
                    .get_object_parts_attributes(
                        &key,
                        version_id.map(|version_id| version_id.to_string()),
                        self.base.config.max_keys,
                        self.base.config.source_sse_c.clone(),
                        self.base.config.source_sse_c_key.clone(),
                        self.base.config.source_sse_c_key_md5.clone(),
                    )
                    .await
                    .context("pipeline::syncer::get_object_parts_if_necessary() failed.")?;

                if object_parts.is_empty()
                    && e_tag_verify::is_multipart_upload_e_tag(
                        &e_tag.map(|e_tag| e_tag.to_string()),
                    )
                {
                    error!(
                        worker_index = self.worker_index,
                        key = key,
                        "failed to get object attributes information. \
                            Please remove --auto-chunksize option and retry."
                    );

                    self.base.send_stats(SyncError { key }).await;

                    return Err(anyhow!("failed to get object attributes information."));
                }

                // A single-part object has no object parts. Like below, auto-chunksize still
                // needs the object parts, and the whole object is the only part.
                if object_parts.is_empty() && self.base.config.transfer_config.auto_chunksize {
                    return Ok(Some(vec![
                        ObjectPartBuilder::default()
                            .size(first_chunk_content_length)
                            .build(),
                    ]));
                }

                if self.base.config.transfer_config.auto_chunksize
                    && object_parts[0].size.unwrap() != first_chunk_content_length
                {
                    error!(
                        worker_index = self.worker_index,
                        key = key,
                        "object parts(attribute) size does not match content length. \
                        This is unexpected. Please remove --auto-chunksize option and retry."
                    );

                    self.base.send_stats(SyncError { key }).await;

                    return Err(anyhow!(
                        "object parts(attribute) size does not match content length."
                    ));
                }

                return Ok(Some(object_parts));
            }
        }

        if self.base.config.transfer_config.auto_chunksize
            && !self.base.source.as_ref().unwrap().is_local_storage()
        {
            let object_parts = self
                .base
                .source
                .as_ref()
                .unwrap()
                .get_object_parts(
                    &key,
                    version_id.map(|version_id| version_id.to_string()),
                    self.base.config.source_sse_c.clone(),
                    self.base.config.source_sse_c_key.clone(),
                    self.base.config.source_sse_c_key_md5.clone(),
                )
                .await
                .context("pipeline::syncer::get_object_parts_if_necessary() failed.")?;

            if e_tag_verify::is_multipart_upload_e_tag(&e_tag.map(|e_tag| e_tag.to_string())) {
                // If the object is a multipart upload, and the object parts are empty, it should be a error.
                if object_parts.is_empty() {
                    error!(
                        worker_index = self.worker_index,
                        key = key,
                        "failed to get object parts information. \
                        this is most likely due to the lack of HeadObject support for partNumber parameter. \
                        Please remove --auto-chunksize option and retry."
                    );

                    self.base.send_stats(SyncError { key }).await;

                    return Err(anyhow!("failed to get object parts information."));
                }
            } else {
                // Even if the object is not a multipart upload, we need to return the object parts for auto-chunksize.
                let object_parts = vec![
                    ObjectPartBuilder::default()
                        .size(first_chunk_content_length)
                        .build(),
                ];
                return Ok(Some(object_parts));
            }

            if object_parts[0].size.unwrap() != first_chunk_content_length {
                error!(
                    worker_index = self.worker_index,
                    key = key,
                    "object parts size does not match content length. \
                    This is unexpected. Please remove --auto-chunksize option and retry."
                );

                self.base.send_stats(SyncError { key }).await;

                return Err(anyhow!("object parts size does not match content length."));
            }

            Ok(Some(object_parts))
        } else {
            Ok(None)
        }
    }

    async fn build_object_checksum(
        &self,
        key: &str,
        get_object_output: &GetObjectOutput,
        checksum_algorithm: Option<&[ChecksumAlgorithm]>,
        final_checksum: Option<String>,
    ) -> Result<Option<ObjectChecksum>> {
        let additional_checksum_algorithm = if let Some(algorithm) = checksum_algorithm {
            if algorithm.is_empty()
                || (self.base.config.additional_checksum_mode.is_none()
                    && !self.base.target.as_ref().unwrap().is_local_storage())
            {
                None
            } else {
                // Only one algorithm supported
                Some(algorithm[0].clone())
            }
        } else {
            None
        };

        // If the checksum mode was only enabled by default, only a full object checksum is
        // verified: a composite checksum is handled as if the object had no additional checksum.
        let skip_composite_checksum = self.skip_composite_checksum(&final_checksum);
        let additional_checksum_algorithm = if skip_composite_checksum {
            None
        } else {
            additional_checksum_algorithm
        };

        // If additional_checksum_mode is not set, do not build object checksum regardless of the existence of checksum.
        let checksum_algorithm =
            if self.base.config.additional_checksum_mode.is_none() || skip_composite_checksum {
                None
            } else {
                checksum_algorithm
            };

        let object_parts = self
            .get_object_parts_if_necessary(
                key,
                get_object_output.version_id(),
                get_object_output.e_tag(),
                get_object_output.content_length.unwrap(),
                checksum_algorithm,
                is_full_object_checksum(&final_checksum),
                get_object_output.content_range(),
            )
            .await?;

        Ok(Some(ObjectChecksum {
            key: key.to_string(),
            version_id: get_object_output
                .version_id()
                .map(|version_id| version_id.to_string()),
            checksum_algorithm: additional_checksum_algorithm.clone(),
            checksum_type: get_object_output.checksum_type().cloned(),
            object_parts,
            final_checksum: get_additional_checksum(
                get_object_output,
                additional_checksum_algorithm,
            ),
        }))
    }

    fn do_cancel_simulation(&self, cancellation_point: &str) {
        const CANCEL_DANGEROUS_SIMULATION_ENV: &str = "S3SYNC_CANCEL_DANGEROUS_SIMULATION";
        const CANCEL_DANGEROUS_SIMULATION_ENV_ALLOW: &str = "ALLOW";

        if std::env::var(CANCEL_DANGEROUS_SIMULATION_ENV)
            .is_ok_and(|v| v == CANCEL_DANGEROUS_SIMULATION_ENV_ALLOW)
            && self
                .base
                .config
                .cancellation_point
                .as_ref()
                .is_some_and(|point| point == cancellation_point)
        {
            error!(
                "cancel simulation has been triggered. This message should not be shown in the production.",
            );
            self.base.cancellation_token.cancel();
        }
    }

    #[allow(dead_code)]
    fn do_precondition_error_simulation(&self, error_simulation_point: &str) -> Result<()> {
        const ERROR_DANGEROUS_SIMULATION_ENV: &str = "S3SYNC_ERROR_DANGEROUS_SIMULATION";
        const ERROR_DANGEROUS_SIMULATION_ENV_ALLOW: &str = "ALLOW";

        if std::env::var(ERROR_DANGEROUS_SIMULATION_ENV)
            .is_ok_and(|v| v == ERROR_DANGEROUS_SIMULATION_ENV_ALLOW)
            && self
                .base
                .config
                .error_simulation_point
                .as_ref()
                .is_some_and(|point| point == error_simulation_point)
        {
            error!(
                "precondition error simulation has been triggered. This message should not be shown in the production.",
            );

            let unhandled_error = PutObjectError::generic(
                aws_sdk_s3::error::ErrorMetadata::builder()
                    .code("PreconditionFailed")
                    .build(),
            );

            let response = Response::new(StatusCode::try_from(412).unwrap(), SdkBody::from(r#""#));

            return Err(anyhow!(SdkError::service_error(unhandled_error, response)));
        }

        Ok(())
    }

    async fn decide_sync_target_by_include_metadata_regex(
        &self,
        key: &str,
        metadata: Option<&HashMap<String, String>>,
    ) -> bool {
        if self
            .base
            .config
            .filter_config
            .include_metadata_regex
            .is_none()
        {
            return true;
        }

        if metadata.is_none() || metadata.as_ref().unwrap().is_empty() {
            debug!(
                name = INCLUDE_METADATA_REGEX_FILTER_NAME,
                worker_index = self.worker_index,
                key = key,
                "metadata = None",
            );
            self.base
                .send_stats(SyncSkip {
                    key: key.to_string(),
                })
                .await;

            return false;
        }

        let formatted = format_metadata(metadata.as_ref().unwrap());
        let is_match = self
            .base
            .config
            .filter_config
            .include_metadata_regex
            .as_ref()
            .unwrap()
            .is_match(&formatted)
            .unwrap();

        trace!(
            name = INCLUDE_METADATA_REGEX_FILTER_NAME,
            worker_index = self.worker_index,
            key = key,
            metadata = formatted,
            is_match = is_match,
            "decide_sync_target_by_include_metadata_regex() called."
        );

        if !is_match {
            self.base
                .send_stats(SyncSkip {
                    key: key.to_string(),
                })
                .await;
        }

        is_match
    }

    async fn decide_sync_target_by_exclude_metadata_regex(
        &self,
        key: &str,
        metadata: Option<&HashMap<String, String>>,
    ) -> bool {
        if self
            .base
            .config
            .filter_config
            .exclude_metadata_regex
            .is_none()
        {
            return true;
        }

        if metadata.is_none() || metadata.as_ref().unwrap().is_empty() {
            trace!(
                name = EXCLUDE_METADATA_REGEX_FILTER_NAME,
                worker_index = self.worker_index,
                key = key,
                "metadata = None",
            );

            return true;
        }

        let formatted = format_metadata(metadata.as_ref().unwrap());
        let is_match = self
            .base
            .config
            .filter_config
            .exclude_metadata_regex
            .as_ref()
            .unwrap()
            .is_match(&formatted)
            .unwrap();

        trace!(
            name = EXCLUDE_METADATA_REGEX_FILTER_NAME,
            worker_index = self.worker_index,
            key = key,
            metadata = formatted,
            is_match = is_match,
            "decide_sync_target_by_exclude_metadata_regex() called."
        );

        if is_match {
            self.base
                .send_stats(SyncSkip {
                    key: key.to_string(),
                })
                .await;
        }

        !is_match
    }

    async fn decide_sync_target_by_include_tag_regex(
        &self,
        key: &str,
        tags: Option<&[Tag]>,
    ) -> bool {
        if self.base.config.filter_config.include_tag_regex.is_none() {
            return true;
        }

        if tags.is_none() {
            trace!(
                name = INCLUDE_TAG_REGEX_FILTER_NAME,
                worker_index = self.worker_index,
                key = key,
                "tags = None",
            );
            self.base
                .send_stats(SyncSkip {
                    key: key.to_string(),
                })
                .await;

            return false;
        }

        let formatted = format_tags(tags.unwrap());
        let is_match = self
            .base
            .config
            .filter_config
            .include_tag_regex
            .as_ref()
            .unwrap()
            .is_match(&formatted)
            .unwrap();

        trace!(
            name = INCLUDE_TAG_REGEX_FILTER_NAME,
            worker_index = self.worker_index,
            key = key,
            metadata = formatted,
            is_match = is_match,
            "decide_sync_target_by_include_tag_regex() called."
        );

        if !is_match {
            self.base
                .send_stats(SyncSkip {
                    key: key.to_string(),
                })
                .await;
        }

        is_match
    }

    async fn decide_sync_target_by_exclude_tag_regex(
        &self,
        key: &str,
        tags: Option<&[Tag]>,
    ) -> bool {
        if self.base.config.filter_config.exclude_tag_regex.is_none() {
            return true;
        }

        if tags.is_none() {
            trace!(
                name = EXCLUDE_TAG_REGEX_FILTER_NAME,
                worker_index = self.worker_index,
                key = key,
                "tags = None",
            );

            return true;
        }

        let formatted = format_tags(tags.unwrap());
        let is_match = self
            .base
            .config
            .filter_config
            .exclude_tag_regex
            .as_ref()
            .unwrap()
            .is_match(&formatted)
            .unwrap();

        trace!(
            name = EXCLUDE_TAG_REGEX_FILTER_NAME,
            worker_index = self.worker_index,
            key = key,
            metadata = formatted,
            is_match = is_match,
            "decide_sync_target_by_exclude_tag_regex() called."
        );

        if is_match {
            self.base
                .send_stats(SyncSkip {
                    key: key.to_string(),
                })
                .await;
        }

        !is_match
    }

    async fn decide_sync_target_by_include_content_type_regex(
        &self,
        key: &str,
        content_type: Option<&str>,
    ) -> bool {
        if self
            .base
            .config
            .filter_config
            .include_content_type_regex
            .is_none()
        {
            return true;
        }

        if content_type.is_none() {
            trace!(
                name = INCLUDE_CONTENT_TYPE_REGEX_FILTER_NAME,
                worker_index = self.worker_index,
                key = key,
                "Content-Type = None",
            );
            self.base
                .send_stats(SyncSkip {
                    key: key.to_string(),
                })
                .await;

            return false;
        }

        let is_match = self
            .base
            .config
            .filter_config
            .include_content_type_regex
            .as_ref()
            .unwrap()
            .is_match(content_type.unwrap())
            .unwrap();

        trace!(
            name = INCLUDE_CONTENT_TYPE_REGEX_FILTER_NAME,
            worker_index = self.worker_index,
            key = key,
            content_type = content_type.unwrap(),
            is_match = is_match,
            "decide_sync_target_by_include_content_type_regex() called."
        );

        if !is_match {
            self.base
                .send_stats(SyncSkip {
                    key: key.to_string(),
                })
                .await;
        }

        is_match
    }

    async fn decide_sync_target_by_exclude_content_type_regex(
        &self,
        key: &str,
        content_type: Option<&str>,
    ) -> bool {
        if self
            .base
            .config
            .filter_config
            .exclude_content_type_regex
            .is_none()
        {
            return true;
        }

        if content_type.is_none() {
            trace!(
                name = EXCLUDE_CONTENT_TYPE_REGEX_FILTER_NAME,
                worker_index = self.worker_index,
                key = key,
                "Content-Type = None",
            );

            return true;
        }

        let is_match = self
            .base
            .config
            .filter_config
            .exclude_content_type_regex
            .as_ref()
            .unwrap()
            .is_match(content_type.unwrap())
            .unwrap();

        trace!(
            name = EXCLUDE_CONTENT_TYPE_REGEX_FILTER_NAME,
            worker_index = self.worker_index,
            key = key,
            content_type = content_type.unwrap(),
            is_match = is_match,
            "decide_sync_target_by_exclude_content_type_regex() called."
        );

        if is_match {
            self.base
                .send_stats(SyncSkip {
                    key: key.to_string(),
                })
                .await;
        }

        !is_match
    }

    async fn check_metadata_sync_status(
        &self,
        key: &str,
        source_get_object_output: &GetObjectOutput,
    ) -> Result<()> {
        let target_head_object_output = self
            .base
            .target
            .as_ref()
            .unwrap()
            .head_object(
                key,
                None,
                None,
                None,
                self.base.config.target_sse_c.clone(),
                self.base.config.target_sse_c_key.clone(),
                self.base.config.target_sse_c_key_md5.clone(),
            )
            .await;
        if let Err(e) = target_head_object_output {
            // This is a report mode, so we do not return an error if the target object is not found.
            if is_not_found_error(&e) {
                return Ok(());
            }
            return Err(e);
        }

        let target_head_object_output = target_head_object_output?;
        let mut mismatched_metadata = false;

        let source_content_disposition = source_get_object_output.content_disposition();
        let target_content_disposition = target_head_object_output.content_disposition();
        if source_content_disposition == target_content_disposition {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_CONTENT_DISPOSITION_METADATA_KEY,
                status = SYNC_STATUS_MATCHES,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_content_disposition = source_content_disposition.unwrap_or_default(),
                target_content_disposition = target_content_disposition.unwrap_or_default(),
            );
        } else {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_CONTENT_DISPOSITION_METADATA_KEY,
                status = SYNC_STATUS_MISMATCH,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_content_disposition = source_content_disposition.unwrap_or_default(),
                target_content_disposition = target_content_disposition.unwrap_or_default(),
            );

            mismatched_metadata = true;
        }

        let source_content_encoding = source_get_object_output.content_encoding();
        let target_content_encoding = target_head_object_output.content_encoding();
        if source_content_encoding == target_content_encoding {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_CONTENT_ENCODING_METADATA_KEY,
                status = SYNC_STATUS_MATCHES,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_content_encoding = source_content_encoding.unwrap_or_default(),
                target_content_encoding = target_content_encoding.unwrap_or_default(),
            );
        } else {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_CONTENT_ENCODING_METADATA_KEY,
                status = SYNC_STATUS_MISMATCH,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_content_encoding = source_content_encoding.unwrap_or_default(),
                target_content_encoding = target_content_encoding.unwrap_or_default(),
            );

            mismatched_metadata = true;
        }

        let source_content_language = source_get_object_output.content_language();
        let target_content_language = target_head_object_output.content_language();
        if source_content_language == target_content_language {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_CONTENT_LANGUAGE_METADATA_KEY,
                status = SYNC_STATUS_MATCHES,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_content_language = source_content_language.unwrap_or_default(),
                target_content_language = target_content_language.unwrap_or_default(),
            );
        } else {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_CONTENT_LANGUAGE_METADATA_KEY,
                status = SYNC_STATUS_MISMATCH,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_content_language = source_content_language.unwrap_or_default(),
                target_content_language = target_content_language.unwrap_or_default(),
            );

            mismatched_metadata = true;
        }

        let source_content_type = source_get_object_output.content_type();
        let target_content_type = target_head_object_output.content_type();
        if source_content_type == target_content_type {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_CONTENT_TYPE_METADATA_KEY,
                status = SYNC_STATUS_MATCHES,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_content_type = source_content_type.unwrap_or_default(),
                target_content_type = target_content_type.unwrap_or_default(),
            );
        } else {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_CONTENT_TYPE_METADATA_KEY,
                status = SYNC_STATUS_MISMATCH,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_content_type = source_content_type.unwrap_or_default(),
                target_content_type = target_content_type.unwrap_or_default(),
            );

            mismatched_metadata = true;
        }

        let source_cache_control = source_get_object_output.cache_control();
        let target_cache_control = target_head_object_output.cache_control();
        if source_cache_control == target_cache_control {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_CACHE_CONTROL_METADATA_KEY,
                status = SYNC_STATUS_MATCHES,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_cache_control = source_cache_control.unwrap_or_default(),
                target_cache_control = target_cache_control.unwrap_or_default(),
            );
        } else {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_CACHE_CONTROL_METADATA_KEY,
                status = SYNC_STATUS_MISMATCH,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_cache_control = source_cache_control.unwrap_or_default(),
                target_cache_control = target_cache_control.unwrap_or_default(),
            );

            mismatched_metadata = true;
        }

        let source_expires = source_get_object_output.expires_string();
        let target_expires = target_head_object_output.expires_string();
        if source_expires == target_expires {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_EXPIRES_METADATA_KEY,
                status = SYNC_STATUS_MATCHES,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_expires = source_expires.map(|expires| expires.to_string()).unwrap_or_default(),
                target_expires = target_expires.map(|expires| expires.to_string()).unwrap_or_default(),
            );
        } else {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_EXPIRES_METADATA_KEY,
                status = SYNC_STATUS_MISMATCH,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_expires = source_expires.map(|expires| expires.to_string()).unwrap_or_default(),
                target_expires = target_expires.map(|expires| expires.to_string()).unwrap_or_default(),
            );

            mismatched_metadata = true;
        }

        let source_website_redirect = source_get_object_output.website_redirect_location();
        let target_website_redirect = target_head_object_output.website_redirect_location();
        if source_website_redirect == target_website_redirect {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_WEBSITE_REDIRECT_METADATA_KEY,
                status = SYNC_STATUS_MATCHES,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_website_redirect = source_website_redirect.unwrap_or_default(),
                target_website_redirect = target_website_redirect.unwrap_or_default(),
            );
        } else {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_WEBSITE_REDIRECT_METADATA_KEY,
                status = SYNC_STATUS_MISMATCH,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_website_redirect = source_website_redirect.unwrap_or_default(),
                target_website_redirect = target_website_redirect.unwrap_or_default(),
            );

            mismatched_metadata = true;
        }

        // skipcq: RS-W1031
        let mut source_metadata = source_get_object_output
            .metadata()
            .unwrap_or(&HashMap::new())
            .clone();
        // skipcq: RS-W1031
        let mut target_metadata = target_head_object_output
            .metadata()
            .unwrap_or(&HashMap::new())
            .clone();

        // Remove s3sync origin metadata keys
        source_metadata.remove(S3SYNC_ORIGIN_VERSION_ID_METADATA_KEY);
        source_metadata.remove(S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY);
        target_metadata.remove(S3SYNC_ORIGIN_VERSION_ID_METADATA_KEY);
        target_metadata.remove(S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY);

        if source_metadata == target_metadata {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_USER_DEFINED_METADATA_KEY,
                status = SYNC_STATUS_MATCHES,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_metadata = format_metadata(&source_metadata),
                target_metadata = format_metadata(&target_metadata),
            );
        } else {
            info!(
                name = METADATA_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_METADATA_TYPE,
                metadata_name = SYNC_REPORT_USER_DEFINED_METADATA_KEY,
                status = SYNC_STATUS_MISMATCH,
                key = key,
                source_version_id = source_get_object_output.version_id().unwrap_or_default(),
                target_version_id = target_head_object_output.version_id().unwrap_or_default(),
                source_metadata = format_metadata(&source_metadata),
                target_metadata = format_metadata(&target_metadata),
            );

            mismatched_metadata = true;
        }

        if !mismatched_metadata {
            self.sync_stats_report
                .lock()
                .unwrap()
                .increment_metadata_matches();
        } else {
            self.sync_stats_report
                .lock()
                .unwrap()
                .increment_metadata_mismatch();
            self.base.set_warning();
        }

        Ok(())
    }

    async fn check_tagging_sync_status(
        &self,
        key: &str,
        source_version_id: Option<&str>,
        source_tagging: Option<&[Tag]>,
    ) -> Result<()> {
        let target_get_object_tagging_output_result = self
            .base
            .target
            .as_ref()
            .unwrap()
            .get_object_tagging(key, None)
            .await;
        if let Err(e) = target_get_object_tagging_output_result {
            // This is a report mode, so we do not return an error if the target object is not found.
            if is_not_found_error(&e) {
                return Ok(());
            }
            return Err(e);
        }

        let target_get_object_tagging_output = target_get_object_tagging_output_result?.clone();
        let target_tagging = target_get_object_tagging_output.tag_set();

        let source_tagging_string = format_tags(source_tagging.unwrap_or_default());
        let target_tagging_string = format_tags(target_tagging);

        if source_tagging_string == target_tagging_string {
            info!(
                name = TAGGING_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_TAGGING_TYPE,
                status = SYNC_STATUS_MATCHES,
                key = key,
                source_version_id = source_version_id.unwrap_or_default(),
                target_version_id = "",
                source_tagging = source_tagging_string,
                target_tagging = target_tagging_string,
            );
            self.sync_stats_report
                .lock()
                .unwrap()
                .increment_tagging_matches();
        } else {
            info!(
                name = TAGGING_SYNC_REPORT_LOG_NAME,
                type = SYNC_REPORT_TAGGING_TYPE,
                status = SYNC_STATUS_MISMATCH,
                key = key,
                source_version_id = source_version_id.unwrap_or_default(),
                target_version_id = "",
                source_tagging = source_tagging_string,
                target_tagging = target_tagging_string,
            );
            self.sync_stats_report
                .lock()
                .unwrap()
                .increment_tagging_mismatch();
            self.base.set_warning();
        }

        Ok(())
    }
    pub fn get_sync_stats_report(&self) -> Arc<Mutex<SyncStatsReport>> {
        self.sync_stats_report.clone()
    }

    pub fn get_etag_from_target_key_map(&self, key: &str) -> Option<String> {
        if let Some(target_key_map) = self.target_key_map.as_ref() {
            let target_key_map_map = target_key_map.lock().unwrap();
            let result =
                target_key_map_map.get(&ObjectKey::KeySHA1Digest(sha1_digest_from_key(key)));
            if let Some(entry) = result {
                return entry.e_tag.clone();
            }

            let result = target_key_map_map.get(&ObjectKey::KeyString(key.to_string()));
            if let Some(entry) = result {
                return entry.e_tag.clone();
            }
        }

        None
    }
}

// PackedVersions holds several versions, so there is no single source version id.
fn event_source_version_id(object: &S3syncObject) -> Option<String> {
    match object {
        S3syncObject::PackedVersions(_) => None,
        _ => object.version_id().map(|version_id| version_id.to_string()),
    }
}

/// Returns the warning for a source object that was modified during the sync, or `None` for any
/// other error.
///
/// A modification detected before the upload is committed leaves the target as it was, so the
/// object is skipped and synced on the next run. A modification that is only detected after the
/// upload is committed leaves an object in the target storage that does not match the source and
/// is newer than it, so the next run does not sync it by default.
///
/// A source storage that rejects If-Match (x-amz-copy-source-if-match) answers 412 to every pinned
/// request, which looks like a modification on every run. With `hint_disable_source_if_match`, the
/// warning for a skipped object names the option that stops pinning. It is for an S3 source
/// without --disable-multipart-source-if-match.
fn source_object_modified_warning_message(
    e: &Error,
    hint_disable_source_if_match: bool,
) -> Option<&'static str> {
    if is_source_object_modified_error(e) {
        if hint_disable_source_if_match {
            return Some(
                "the source object was modified after it was listed. skipping. \
                 it will be synced on the next run. \
                 if the source storage always rejects If-Match (x-amz-copy-source-if-match), \
                 use --disable-multipart-source-if-match.",
            );
        }

        return Some(
            "the source object was modified after it was listed. skipping. \
             it will be synced on the next run.",
        );
    }

    if is_source_object_modified_during_upload_error(e) {
        return Some(
            "the source object was modified during the transfer. \
             the object in the target storage does not match the source. \
             it is newer than the source, so it is not synced on the next run by default. \
             it needs a re-sync.",
        );
    }

    None
}

fn is_force_retryable_error(e: &Error) -> bool {
    if let Some(error) = e.downcast_ref::<SdkError<HeadObjectError, Response<SdkBody>>>() {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<GetObjectError, Response<SdkBody>>>() {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<GetObjectTaggingError, Response<SdkBody>>>() {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<GetObjectAttributesError, Response<SdkBody>>>() {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<PutObjectError, Response<SdkBody>>>() {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<PutObjectTaggingError, Response<SdkBody>>>() {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<DeleteObjectError, Response<SdkBody>>>() {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<DeleteObjectTaggingError, Response<SdkBody>>>() {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<ListObjectVersionsError, Response<SdkBody>>>() {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<ListObjectAnnotationsError, Response<SdkBody>>>()
    {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<GetObjectAnnotationError, Response<SdkBody>>>() {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<PutObjectAnnotationError, Response<SdkBody>>>() {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) =
        e.downcast_ref::<SdkError<DeleteObjectAnnotationError, Response<SdkBody>>>()
    {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<CreateMultipartUploadError, Response<SdkBody>>>()
    {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<UploadPartError, Response<SdkBody>>>() {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<UploadPartCopyError, Response<SdkBody>>>() {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) =
        e.downcast_ref::<SdkError<CompleteMultipartUploadError, Response<SdkBody>>>()
    {
        return is_force_sdk_retryable_error(error);
    }

    if let Some(error) = e.downcast_ref::<SdkError<CopyObjectError, Response<SdkBody>>>() {
        return is_force_sdk_retryable_error(error);
    }

    let s3sync_error = e.downcast_ref::<S3syncError>();
    if s3sync_error.is_some() {
        return matches!(
            s3sync_error.unwrap(),
            S3syncError::DownloadForceRetryableError
        );
    }

    false
}

fn is_force_sdk_retryable_error<E, R>(e: &SdkError<E, R>) -> bool {
    !matches!(
        e,
        SdkError::ConstructionFailure(_) | SdkError::ServiceError(_)
    )
}

fn is_not_found_error(result: &Error) -> bool {
    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<GetObjectError, Response<SdkBody>>>()
    {
        // NoSuchVersion: the listed version has been removed, e.g. by a lifecycle rule. Like a
        // removed key, it is skipped. It has no modeled error, so the code is compared.
        if e.err().is_no_such_key() || e.err().meta().code() == Some("NoSuchVersion") {
            return true;
        }
    }
    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<HeadObjectError, Response<SdkBody>>>()
    {
        if e.err().is_not_found() {
            return true;
        }
    }
    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<GetObjectTaggingError, Response<SdkBody>>>()
    {
        if e.raw().status().as_u16() == 404 {
            return true;
        }
    }
    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<ListObjectAnnotationsError, Response<SdkBody>>>()
    {
        if e.raw().status().as_u16() == 404 {
            return true;
        }
    }
    false
}

fn is_precondition_failed_error(result: &Error) -> bool {
    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<PutObjectError, Response<SdkBody>>>()
    {
        if let Some(code) = e.err().meta().code() {
            return code == "PreconditionFailed";
        }
    }

    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<CopyObjectError, Response<SdkBody>>>()
    {
        if let Some(code) = e.err().meta().code() {
            return code == "PreconditionFailed";
        }
    }

    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<UploadPartCopyError, Response<SdkBody>>>()
    {
        if let Some(code) = e.err().meta().code() {
            return code == "PreconditionFailed";
        }
    }

    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<CompleteMultipartUploadError, Response<SdkBody>>>()
    {
        if let Some(code) = e.err().meta().code() {
            return code == "PreconditionFailed";
        }
    }

    false
}

fn is_access_denied_error(result: &Error) -> bool {
    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<GetObjectError, Response<SdkBody>>>()
    {
        if let Some(code) = e.err().meta().code() {
            return code == "AccessDenied";
        }
    }

    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<GetObjectTaggingError, Response<SdkBody>>>()
    {
        if let Some(code) = e.err().meta().code() {
            return code == "AccessDenied";
        }
    }

    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<PutObjectError, Response<SdkBody>>>()
    {
        if let Some(code) = e.err().meta().code() {
            return code == "AccessDenied";
        }
    }

    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<PutObjectTaggingError, Response<SdkBody>>>()
    {
        if let Some(code) = e.err().meta().code() {
            return code == "AccessDenied";
        }
    }

    false
}

fn is_directory_traversal_error(e: &Error) -> bool {
    if let Some(err) = e.downcast_ref::<S3syncError>() {
        return *err == S3syncError::DirectoryTraversalError;
    }

    false
}

fn is_invalid_object_state_error(result: &Error) -> bool {
    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<GetObjectError, Response<SdkBody>>>()
    {
        if let Some(code) = e.err().meta().code() {
            return code == "InvalidObjectState";
        }
    }

    // With --server-side-copy, the archived source object is rejected by CopyObject or
    // UploadPartCopy. S3 answers InvalidObjectState; the SDK models ObjectNotInActiveTierError for
    // CopyObject, so both are accepted.
    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<CopyObjectError, Response<SdkBody>>>()
    {
        if let Some(code) = e.err().meta().code() {
            return is_archived_copy_source_error_code(code);
        }
    }

    if let Some(SdkError::ServiceError(e)) =
        result.downcast_ref::<SdkError<UploadPartCopyError, Response<SdkBody>>>()
    {
        if let Some(code) = e.err().meta().code() {
            return is_archived_copy_source_error_code(code);
        }
    }

    false
}

fn is_archived_copy_source_error_code(code: &str) -> bool {
    code == "InvalidObjectState" || code == "ObjectNotInActiveTierError"
}

fn tag_set_to_map(tag_set: &[Tag]) -> HashMap<String, String> {
    let mut map = HashMap::<_, _>::new();
    for tag in tag_set {
        map.insert(tag.key().to_string(), tag.value().to_string());
    }

    map
}

fn generate_tagging_string(
    get_object_tagging_output: &Option<GetObjectTaggingOutput>,
) -> Option<String> {
    if get_object_tagging_output.is_none() {
        return None;
    }

    let mut tags_key_value_string = "".to_string();
    for tag in get_object_tagging_output.clone().unwrap().tag_set() {
        let tag_string = format!(
            "{}={}",
            urlencoding::encode(tag.key()),
            urlencoding::encode(tag.value()),
        );
        if !tags_key_value_string.is_empty() {
            tags_key_value_string = tags_key_value_string.add("&");
        }
        tags_key_value_string = tags_key_value_string.add(&tag_string);
    }

    Some(tags_key_value_string)
}

fn build_tagging(tag_set: &[Tag]) -> Tagging {
    let mut tagging_builder = Tagging::builder();
    for tag in tag_set {
        tagging_builder = tagging_builder.tag_set(tag.clone());
    }

    tagging_builder.build().unwrap()
}

fn is_object_with_directory_name_suffix_and_none_zero_size(object: &S3syncObject) -> bool {
    object.key().ends_with('/') && object.size() != 0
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

#[allow(dead_code)]
fn build_get_object_invalid_object_state_error() -> SdkError<GetObjectError, Response<SdkBody>> {
    let unhandled_error = GetObjectError::generic(
        aws_sdk_s3::error::ErrorMetadata::builder()
            .code("InvalidObjectState")
            .build(),
    );

    let response = Response::new(StatusCode::try_from(403).unwrap(), SdkBody::from(r#""#));

    SdkError::service_error(unhandled_error, response)
}

#[cfg(test)]
mod tests {
    use crate::Config;
    use crate::config::args::parse_from_args;
    use crate::pipeline::storage_factory::create_storage_pair;
    use crate::storage::StoragePair;
    use crate::types::token::create_pipeline_cancellation_token;
    use aws_sdk_s3::operation::head_object::HeadObjectError;
    use aws_sdk_s3::operation::list_object_versions::ListObjectVersionsError;
    use aws_sdk_s3::primitives::DateTime;
    use aws_sdk_s3::types::Object;
    use aws_sdk_s3::types::error::NotFound;
    use aws_smithy_runtime_api::http::{Response, StatusCode};
    use aws_smithy_types::body::SdkBody;

    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use tracing_subscriber::EnvFilter;

    #[test]
    fn is_force_retry_available_test() {
        init_dummy_tracing_subscriber();

        assert!(!is_force_retryable_error(&anyhow!(
            build_head_object_service_not_found_error()
        )));
        assert!(!is_force_retryable_error(&anyhow!(
            build_head_object_construction_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_head_object_timeout_error()
        )));

        assert!(!is_force_retryable_error(&anyhow!(
            build_get_object_no_such_key_error()
        )));
        assert!(!is_force_retryable_error(&anyhow!(
            build_get_object_construction_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_get_object_timeout_error()
        )));

        assert!(!is_force_retryable_error(&anyhow!(
            build_put_object_construction_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_put_object_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_get_object_tagging_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_put_object_tagging_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_delete_object_tagging_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_get_object_attributes_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_delete_object_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_delete_object_tagging_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_list_object_versions_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_list_object_annotations_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_get_object_annotation_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_put_object_annotation_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_delete_object_annotation_timeout_error()
        )));

        assert!(is_force_retryable_error(&anyhow!(
            build_create_multipart_upload_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_upload_part_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_upload_part_copy_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_complete_multipart_upload_timeout_error()
        )));
        assert!(is_force_retryable_error(&anyhow!(
            build_copy_object_timeout_error()
        )));

        // upload_manager wraps SDK errors in several context layers.
        assert!(is_force_retryable_error(
            &anyhow!(build_upload_part_timeout_error())
                .context("aws_sdk_s3::client::Client upload_part() failed.")
                .context("upload_parts() failed.")
        ));

        assert!(!is_force_retryable_error(&anyhow!(
            build_copy_object_precondition_failed_error()
        )));
        assert!(!is_force_retryable_error(&anyhow!(
            build_upload_part_copy_precondition_failed_error()
        )));
        assert!(!is_force_retryable_error(&anyhow!(
            build_complete_multipart_upload_precondition_failed_error()
        )));
        assert!(!is_force_retryable_error(&anyhow!(
            build_copy_object_access_denied_error()
        )));

        assert!(!is_force_retryable_error(&anyhow!("error")));

        assert!(is_force_retryable_error(&anyhow!(
            S3syncError::DownloadForceRetryableError
        )));
    }

    #[test]
    fn is_directory_traversal_error_test() {
        init_dummy_tracing_subscriber();

        assert!(is_directory_traversal_error(&anyhow!(
            S3syncError::DirectoryTraversalError
        )));
        assert!(!is_directory_traversal_error(&anyhow!("Error")));
        assert!(!is_directory_traversal_error(&anyhow!(
            build_head_object_service_not_found_error()
        )));
    }

    async fn create_object_syncer_for_put_object_error_test(
        warn_as_error: bool,
    ) -> (ObjectSyncer, Arc<AtomicBool>) {
        let mut args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        if warn_as_error {
            args.insert(1, "--warn-as-error");
        }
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

        let syncer = ObjectSyncer::new(
            Stage::new(
                config.clone(),
                Some(dyn_clone::clone_box(&*source)),
                Some(dyn_clone::clone_box(&*target)),
                None,
                None,
                cancellation_token,
                has_warning.clone(),
            ),
            0,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            None,
        );

        (syncer, has_warning)
    }

    #[tokio::test]
    async fn handle_put_object_error_directory_traversal_is_warning() {
        init_dummy_tracing_subscriber();

        let (syncer, has_warning) = create_object_syncer_for_put_object_error_test(false).await;

        let result = syncer
            .handle_put_object_error("../key", anyhow!(S3syncError::DirectoryTraversalError))
            .await;

        assert!(result.is_ok());
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn handle_put_object_error_directory_traversal_with_warn_as_error() {
        init_dummy_tracing_subscriber();

        let (syncer, has_warning) = create_object_syncer_for_put_object_error_test(true).await;

        let e = syncer
            .handle_put_object_error("../key", anyhow!(S3syncError::DirectoryTraversalError))
            .await
            .unwrap_err();

        assert_eq!(
            *e.downcast_ref::<S3syncError>().unwrap(),
            S3syncError::DirectoryTraversalError
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn handle_put_object_error_cancelled_is_not_error() {
        init_dummy_tracing_subscriber();

        // Cancellation is never an error, even with --warn-as-error.
        let (syncer, _) = create_object_syncer_for_put_object_error_test(true).await;

        let result = syncer
            .handle_put_object_error("key", anyhow!(S3syncError::Cancelled))
            .await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn handle_put_object_error_other_error_is_returned() {
        init_dummy_tracing_subscriber();

        let (syncer, _) = create_object_syncer_for_put_object_error_test(false).await;

        let e = syncer
            .handle_put_object_error("key", anyhow!("unexpected error"))
            .await
            .unwrap_err();

        assert_eq!(e.to_string(), "unexpected error");
    }

    #[tokio::test]
    async fn sync_object_skip() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--head-each-target",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, stats_receiver) = async_channel::unbounded();

        let StoragePair { source, target } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);

        sender
            .send(S3syncObject::NotVersioning(
                Object::builder()
                    .key("6byte.dat")
                    .size(6)
                    .last_modified(DateTime::from_secs(0))
                    .build(),
            ))
            .await
            .unwrap();
        sender.close();

        let result = ObjectSyncer::new(
            Stage::new(
                config.clone(),
                Some(dyn_clone::clone_box(&*source)),
                Some(dyn_clone::clone_box(&*target)),
                Some(receiver),
                None,
                cancellation_token.clone(),
                Arc::new(AtomicBool::new(false)),
            ),
            0,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            None,
        )
        .sync()
        .await;

        assert!(result.is_ok());

        let stats = stats_receiver.recv().await.unwrap();
        match stats {
            SyncSkip { .. } => {}
            _ => panic!("skip object not found"),
        }
    }

    #[tokio::test]
    async fn sync_object_not_skip() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--head-each-target",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, stats_receiver) = async_channel::unbounded();

        let StoragePair { source, target } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
        let (next_sender, _next_receiver) = async_channel::bounded::<S3syncObject>(1000);

        sender
            .send(S3syncObject::NotVersioning(
                Object::builder()
                    .key("6byte.dat")
                    .size(6)
                    .last_modified(DateTime::from_secs(i32::MAX as i64))
                    .build(),
            ))
            .await
            .unwrap();
        sender.close();

        let result = ObjectSyncer::new(
            Stage::new(
                config.clone(),
                Some(dyn_clone::clone_box(&*source)),
                Some(dyn_clone::clone_box(&*target)),
                Some(receiver),
                Some(next_sender),
                cancellation_token.clone(),
                Arc::new(AtomicBool::new(false)),
            ),
            0,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            None,
        )
        .sync()
        .await;

        assert!(result.is_ok());

        let stats = stats_receiver.recv().await.unwrap();
        if matches!(stats, SyncSkip { .. }) {
            panic!("synced object not found")
        }
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn sync_object_head_object_error() {
        init_dummy_tracing_subscriber();

        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--head-each-target",
            "./test_data/source/dir1/",
            "./test_data/denied_dir1/",
        ];
        let mut permissions = fs::metadata("./test_data/denied_dir1")
            .unwrap()
            .permissions();
        permissions.set_mode(0o000);
        fs::set_permissions("./test_data/denied_dir1", permissions).unwrap();

        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();

        let StoragePair { source, target } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
        let (next_sender, _next_receiver) = async_channel::bounded::<S3syncObject>(1000);

        sender
            .send(S3syncObject::NotVersioning(
                Object::builder()
                    .key("6byte.dat")
                    .size(6)
                    .last_modified(DateTime::from_secs(i32::MAX as i64))
                    .build(),
            ))
            .await
            .unwrap();
        sender.close();

        let result = ObjectSyncer::new(
            Stage::new(
                config.clone(),
                Some(dyn_clone::clone_box(&*source)),
                Some(dyn_clone::clone_box(&*target)),
                Some(receiver),
                Some(next_sender),
                cancellation_token.clone(),
                Arc::new(AtomicBool::new(false)),
            ),
            0,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            None,
        )
        .sync()
        .await;

        assert!(result.is_err());

        permissions = fs::metadata("./test_data/denied_dir1")
            .unwrap()
            .permissions();
        permissions.set_mode(0o755);
        fs::set_permissions("./test_data/denied_dir1", permissions).unwrap();
    }

    #[tokio::test]
    async fn sync_object_with_put_object_error() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "--aws-max-attempts",
            "1",
            "--target-endpoint-url",
            "https://invalid-s3-endpoint-url.6329313.local:65535",
            "--force-retry-count",
            "1",
            "--force-retry-interval-milliseconds",
            "1",
            "./test_data/source/dir1/",
            "s3://invalid_bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();

        let StoragePair { source, target } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);

        sender
            .send(S3syncObject::NotVersioning(
                Object::builder()
                    .set_key(Some("6byte.dat".to_string()))
                    .size(6)
                    .build(),
            ))
            .await
            .unwrap();
        sender.close();

        let result = ObjectSyncer::new(
            Stage::new(
                config.clone(),
                Some(dyn_clone::clone_box(&*source)),
                Some(dyn_clone::clone_box(&*target)),
                Some(receiver),
                None,
                cancellation_token.clone(),
                Arc::new(AtomicBool::new(false)),
            ),
            0,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            None,
        )
        .sync()
        .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn sync_object_with_get_object_error() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "source_access_key",
            "--source-secret-access-key",
            "source_secret_access_key",
            "--aws-max-attempts",
            "1",
            "--source-endpoint-url",
            "https://invalid-s3-endpoint-url.6329313.local:65535",
            "--force-retry-count",
            "1",
            "--force-retry-interval-milliseconds",
            "1",
            "s3://invalid_bucket",
            "./test_data/empty",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();

        let StoragePair { source, target } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);

        sender
            .send(S3syncObject::NotVersioning(
                Object::builder()
                    .set_key(Some("data4".to_string()))
                    .size(1)
                    .build(),
            ))
            .await
            .unwrap();
        sender.close();

        let result = ObjectSyncer::new(
            Stage::new(
                config.clone(),
                Some(dyn_clone::clone_box(&*source)),
                Some(dyn_clone::clone_box(&*target)),
                Some(receiver),
                None,
                cancellation_token.clone(),
                Arc::new(AtomicBool::new(false)),
            ),
            0,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            None,
        )
        .sync()
        .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn sync_object_cancelled() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "--aws-max-attempts",
            "1",
            "--target-endpoint-url",
            "https://invalid-s3-endpoint-url.6329313.local:65535",
            "--force-retry-count",
            "1",
            "--force-retry-interval-milliseconds",
            "1",
            "./test_data/source/dir1",
            "s3://invalid_bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();

        let StoragePair { source, target } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let (_, receiver) = async_channel::bounded::<S3syncObject>(1000);

        cancellation_token.cancel();

        let result = ObjectSyncer::new(
            Stage::new(
                config.clone(),
                Some(dyn_clone::clone_box(&*source)),
                Some(dyn_clone::clone_box(&*target)),
                Some(receiver),
                None,
                cancellation_token.clone(),
                Arc::new(AtomicBool::new(false)),
            ),
            0,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            None,
        )
        .sync()
        .await;

        assert!(result.is_ok());
    }

    #[test]
    fn is_not_found_error_test() {
        init_dummy_tracing_subscriber();

        assert!(is_not_found_error(&anyhow!(
            build_get_object_no_such_key_error()
        )));

        assert!(is_not_found_error(&anyhow!(
            build_head_object_not_found_error()
        )));

        assert!(is_not_found_error(&anyhow!(
            build_get_object_tagging_not_found_error()
        )));

        // A version removed after the listing, e.g. by a lifecycle rule.
        assert!(is_not_found_error(&anyhow!(
            build_get_object_generic_error("NoSuchVersion", 404)
        )));
        assert!(is_not_found_error(
            &anyhow!(build_get_object_generic_error("NoSuchVersion", 404))
                .context("pipeline::syncer::get_object() failed.")
        ));
        // The bucket is missing: this must not be skipped object by object.
        assert!(!is_not_found_error(&anyhow!(
            build_get_object_generic_error("NoSuchBucket", 404)
        )));

        assert!(!is_not_found_error(&anyhow!(
            build_get_object_timeout_error()
        )));
        assert!(!is_not_found_error(&anyhow!("test error")));

        assert!(!is_not_found_error(&anyhow!(
            build_get_object_access_denied_error()
        )));

        assert!(!is_not_found_error(&anyhow!(
            build_head_object_timeout_error()
        )));

        assert!(!is_not_found_error(&anyhow!(
            build_get_object_tagging_access_denied_error()
        )));
    }

    #[test]
    fn is_access_denied_error_test() {
        init_dummy_tracing_subscriber();

        assert!(is_access_denied_error(&anyhow!(
            build_get_object_access_denied_error()
        )));

        assert!(is_access_denied_error(&anyhow!(
            build_get_object_tagging_access_denied_error()
        )));

        assert!(is_access_denied_error(&anyhow!(
            build_put_object_access_denied_error()
        )));

        assert!(is_access_denied_error(&anyhow!(
            build_put_object_tagging_access_denied_error()
        )));

        assert!(!is_access_denied_error(&anyhow!(
            build_get_object_no_such_key_error()
        )));

        assert!(!is_access_denied_error(&anyhow!(
            build_get_object_timeout_error()
        )));
        assert!(!is_access_denied_error(&anyhow!("test error")));

        assert!(!is_access_denied_error(&anyhow!(
            build_get_object_tagging_not_found_error()
        )));

        assert!(!is_access_denied_error(&anyhow!(
            build_put_object_precondition_failed_error()
        )));

        assert!(!is_access_denied_error(&anyhow!(
            build_put_object_tagging_not_found_error()
        )));
    }

    #[test]
    fn is_precondition_failed_error_test() {
        init_dummy_tracing_subscriber();

        assert!(is_precondition_failed_error(&anyhow!(
            build_put_object_precondition_failed_error()
        )));

        assert!(is_precondition_failed_error(&anyhow!(
            build_copy_object_precondition_failed_error()
        )));

        assert!(is_precondition_failed_error(&anyhow!(
            build_upload_part_copy_precondition_failed_error()
        )));

        assert!(is_precondition_failed_error(&anyhow!(
            build_complete_multipart_upload_precondition_failed_error()
        )));

        assert!(!is_precondition_failed_error(&anyhow!(
            build_delete_object_precondition_failed_error()
        )));

        assert!(!is_precondition_failed_error(&anyhow!(
            build_get_object_timeout_error()
        )));
        assert!(!is_precondition_failed_error(&anyhow!("test error")));

        assert!(!is_precondition_failed_error(&anyhow!(
            build_put_object_access_denied_error()
        )));

        assert!(!is_precondition_failed_error(&anyhow!(
            build_copy_object_access_denied_error()
        )));

        assert!(!is_precondition_failed_error(&anyhow!(
            build_upload_part_copy_access_denied_error()
        )));

        assert!(!is_precondition_failed_error(&anyhow!(
            build_complete_multipart_upload_access_denied()
        )));
    }

    #[test]
    fn is_invalid_object_state_error_test() {
        init_dummy_tracing_subscriber();

        assert!(is_invalid_object_state_error(&anyhow!(
            build_get_object_invalid_object_state_error()
        )));

        assert!(!is_invalid_object_state_error(&anyhow!(
            build_copy_object_precondition_failed_error()
        )));

        // With --server-side-copy, an archived source object is rejected by CopyObject (single
        // part) or UploadPartCopy (multipart), not by GetObject.
        assert!(is_invalid_object_state_error(&anyhow!(
            build_copy_object_archived_source_error("InvalidObjectState")
        )));
        assert!(is_invalid_object_state_error(&anyhow!(
            build_copy_object_archived_source_error("ObjectNotInActiveTierError")
        )));
        assert!(is_invalid_object_state_error(&anyhow!(
            build_upload_part_copy_archived_source_error("InvalidObjectState")
        )));
        assert!(is_invalid_object_state_error(&anyhow!(
            build_upload_part_copy_archived_source_error("ObjectNotInActiveTierError")
        )));
        // A failed part copy reaches the syncer with the context of the multipart upload.
        assert!(is_invalid_object_state_error(
            &anyhow!(build_upload_part_copy_archived_source_error(
                "InvalidObjectState"
            ))
            .context("upload_parts() failed.")
        ));

        assert!(!is_invalid_object_state_error(&anyhow!(
            build_copy_object_access_denied_error()
        )));
        assert!(!is_invalid_object_state_error(&anyhow!(
            build_upload_part_copy_access_denied_error()
        )));
    }

    fn build_copy_object_archived_source_error(
        code: &str,
    ) -> SdkError<CopyObjectError, Response<SdkBody>> {
        let unhandled_error = CopyObjectError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code(code)
                .build(),
        );
        let response = Response::new(StatusCode::try_from(403).unwrap(), SdkBody::from(r#""#));
        SdkError::service_error(unhandled_error, response)
    }

    fn build_upload_part_copy_archived_source_error(
        code: &str,
    ) -> SdkError<UploadPartCopyError, Response<SdkBody>> {
        let unhandled_error = UploadPartCopyError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code(code)
                .build(),
        );
        let response = Response::new(StatusCode::try_from(403).unwrap(), SdkBody::from(r#""#));
        SdkError::service_error(unhandled_error, response)
    }

    #[test]
    fn classifier_service_error_without_matching_code() {
        init_dummy_tracing_subscriber();

        // Service errors whose metadata has no error code must fall through to `false`
        // instead of being classified.
        assert!(!is_precondition_failed_error(&anyhow!(
            build_put_object_service_error_without_code()
        )));
        assert!(!is_precondition_failed_error(&anyhow!(
            build_copy_object_service_error_without_code()
        )));
        assert!(!is_precondition_failed_error(&anyhow!(
            build_upload_part_copy_service_error_without_code()
        )));
        assert!(!is_precondition_failed_error(&anyhow!(
            build_complete_multipart_upload_service_error_without_code()
        )));

        assert!(!is_access_denied_error(&anyhow!(
            build_put_object_service_error_without_code()
        )));
        assert!(!is_invalid_object_state_error(&anyhow!(
            build_get_object_service_error_without_code()
        )));

        // A HeadObject service error that is not NotFound, and a ListObjectAnnotations
        // service error whose status is not 404, must not be classified as not-found.
        assert!(!is_not_found_error(&anyhow!(
            build_head_object_service_error_generic()
        )));
        assert!(!is_not_found_error(&anyhow!(
            build_list_object_annotations_non_404_error()
        )));
    }

    fn build_put_object_service_error_without_code() -> SdkError<PutObjectError, Response<SdkBody>>
    {
        let unhandled_error =
            PutObjectError::generic(aws_sdk_s3::error::ErrorMetadata::builder().build());
        let response = Response::new(StatusCode::try_from(500).unwrap(), SdkBody::from(r#""#));
        SdkError::service_error(unhandled_error, response)
    }

    fn build_copy_object_service_error_without_code() -> SdkError<CopyObjectError, Response<SdkBody>>
    {
        let unhandled_error =
            CopyObjectError::generic(aws_sdk_s3::error::ErrorMetadata::builder().build());
        let response = Response::new(StatusCode::try_from(500).unwrap(), SdkBody::from(r#""#));
        SdkError::service_error(unhandled_error, response)
    }

    fn build_upload_part_copy_service_error_without_code()
    -> SdkError<UploadPartCopyError, Response<SdkBody>> {
        let unhandled_error =
            UploadPartCopyError::generic(aws_sdk_s3::error::ErrorMetadata::builder().build());
        let response = Response::new(StatusCode::try_from(500).unwrap(), SdkBody::from(r#""#));
        SdkError::service_error(unhandled_error, response)
    }

    fn build_complete_multipart_upload_service_error_without_code()
    -> SdkError<CompleteMultipartUploadError, Response<SdkBody>> {
        let unhandled_error = CompleteMultipartUploadError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder().build(),
        );
        let response = Response::new(StatusCode::try_from(500).unwrap(), SdkBody::from(r#""#));
        SdkError::service_error(unhandled_error, response)
    }

    fn build_get_object_service_error_without_code() -> SdkError<GetObjectError, Response<SdkBody>>
    {
        let unhandled_error =
            GetObjectError::generic(aws_sdk_s3::error::ErrorMetadata::builder().build());
        let response = Response::new(StatusCode::try_from(500).unwrap(), SdkBody::from(r#""#));
        SdkError::service_error(unhandled_error, response)
    }

    fn build_head_object_service_error_generic() -> SdkError<HeadObjectError, Response<SdkBody>> {
        let unhandled_error = HeadObjectError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code("InternalError")
                .build(),
        );
        let response = Response::new(StatusCode::try_from(500).unwrap(), SdkBody::from(r#""#));
        SdkError::service_error(unhandled_error, response)
    }

    fn build_list_object_annotations_non_404_error()
    -> SdkError<ListObjectAnnotationsError, Response<SdkBody>> {
        let unhandled_error = ListObjectAnnotationsError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code("InternalError")
                .build(),
        );
        let response = Response::new(StatusCode::try_from(500).unwrap(), SdkBody::from(r#""#));
        SdkError::service_error(unhandled_error, response)
    }

    #[test]
    fn build_tagging_test() {
        init_dummy_tracing_subscriber();

        let tags = [
            Tag::builder()
                .key("key1".to_string())
                .value("value1".to_string())
                .build()
                .unwrap(),
            Tag::builder()
                .key("key2".to_string())
                .value("value2".to_string())
                .build()
                .unwrap(),
        ];

        let tagging = build_tagging(&tags);
        assert_eq!(tagging.tag_set().len(), 2);
    }

    #[test]
    fn tag_set_to_map_test() {
        init_dummy_tracing_subscriber();

        let tags = [
            Tag::builder()
                .key("key1".to_string())
                .value("value1".to_string())
                .build()
                .unwrap(),
            Tag::builder()
                .key("key2".to_string())
                .value("value2".to_string())
                .build()
                .unwrap(),
        ];

        let tag_map = tag_set_to_map(&tags);
        assert_eq!(tag_map.len(), 2);
    }

    #[test]
    fn generate_tagging_string_empty() {
        init_dummy_tracing_subscriber();

        let get_object_tagging_output = None;
        assert!(generate_tagging_string(&get_object_tagging_output).is_none());
    }

    #[test]
    fn generate_tagging_string_ok() {
        init_dummy_tracing_subscriber();

        let get_object_tagging_output = Some(
            GetObjectTaggingOutput::builder()
                .tag_set(
                    Tag::builder()
                        .key("somekey1".to_string())
                        .value("somevalue1".to_string())
                        .build()
                        .unwrap(),
                )
                .tag_set(
                    Tag::builder()
                        .key("test!_key".to_string())
                        .value("あいうえお".to_string())
                        .build()
                        .unwrap(),
                )
                .build()
                .unwrap(),
        );
        let expected_value =
            "somekey1=somevalue1&test%21_key=%E3%81%82%E3%81%84%E3%81%86%E3%81%88%E3%81%8A";
        assert_eq!(
            generate_tagging_string(&get_object_tagging_output).unwrap(),
            expected_value
        );
    }
    #[test]
    fn is_object_with_directory_name_suffix_and_size_zero_size_test() {
        init_dummy_tracing_subscriber();

        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("test/")
                .size(1)
                .last_modified(DateTime::from_secs(0))
                .build(),
        );
        assert!(is_object_with_directory_name_suffix_and_none_zero_size(
            &object
        ));

        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("test/")
                .size(0)
                .last_modified(DateTime::from_secs(0))
                .build(),
        );
        assert!(!is_object_with_directory_name_suffix_and_none_zero_size(
            &object
        ));

        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("test")
                .size(0)
                .last_modified(DateTime::from_secs(0))
                .build(),
        );
        assert!(!is_object_with_directory_name_suffix_and_none_zero_size(
            &object
        ));

        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("test")
                .size(1)
                .last_modified(DateTime::from_secs(0))
                .build(),
        );
        assert!(!is_object_with_directory_name_suffix_and_none_zero_size(
            &object
        ));
    }

    fn build_head_object_service_not_found_error() -> SdkError<HeadObjectError, Response<SdkBody>> {
        let head_object_error =
            HeadObjectError::NotFound(aws_sdk_s3::types::error::NotFound::builder().build());
        let response = Response::new(StatusCode::try_from(404).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(head_object_error, response)
    }

    fn build_get_object_tagging_not_found_error()
    -> SdkError<GetObjectTaggingError, Response<SdkBody>> {
        let unhandled_error = GetObjectTaggingError::unhandled("Not Found");

        let response = Response::new(StatusCode::try_from(404).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(unhandled_error, response)
    }

    fn build_put_object_tagging_not_found_error()
    -> SdkError<PutObjectTaggingError, Response<SdkBody>> {
        let unhandled_error = PutObjectTaggingError::unhandled("Not Found");

        let response = Response::new(StatusCode::try_from(404).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(unhandled_error, response)
    }

    fn build_head_object_construction_error() -> SdkError<HeadObjectError, Response<SdkBody>> {
        SdkError::construction_failure("construction_failure")
    }

    fn build_head_object_timeout_error() -> SdkError<HeadObjectError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_get_object_no_such_key_error() -> SdkError<GetObjectError, Response<SdkBody>> {
        let get_object_error = GetObjectError::NoSuchKey(
            aws_sdk_s3::types::error::builders::NoSuchKeyBuilder::default().build(),
        );
        let response = Response::new(StatusCode::try_from(404).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(get_object_error, response)
    }

    fn build_get_object_generic_error(
        code: &str,
        status: u16,
    ) -> SdkError<GetObjectError, Response<SdkBody>> {
        let get_object_error = GetObjectError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code(code)
                .build(),
        );
        let response = Response::new(StatusCode::try_from(status).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(get_object_error, response)
    }

    fn build_head_object_not_found_error() -> SdkError<HeadObjectError, Response<SdkBody>> {
        let not_found_error = NotFound::builder().build();
        let response = Response::new(StatusCode::try_from(404).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(HeadObjectError::NotFound(not_found_error), response)
    }

    fn build_get_object_access_denied_error() -> SdkError<GetObjectError, Response<SdkBody>> {
        let unhandled_error = GetObjectError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code("AccessDenied")
                .build(),
        );

        let response = Response::new(StatusCode::try_from(403).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(unhandled_error, response)
    }

    fn build_get_object_tagging_access_denied_error()
    -> SdkError<GetObjectTaggingError, Response<SdkBody>> {
        let unhandled_error = GetObjectTaggingError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code("AccessDenied")
                .build(),
        );

        let response = Response::new(StatusCode::try_from(403).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(unhandled_error, response)
    }

    fn build_put_object_access_denied_error() -> SdkError<PutObjectError, Response<SdkBody>> {
        let unhandled_error = PutObjectError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code("AccessDenied")
                .build(),
        );

        let response = Response::new(StatusCode::try_from(403).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(unhandled_error, response)
    }

    fn build_put_object_tagging_access_denied_error()
    -> SdkError<PutObjectTaggingError, Response<SdkBody>> {
        let unhandled_error = PutObjectTaggingError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code("AccessDenied")
                .build(),
        );

        let response = Response::new(StatusCode::try_from(403).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(unhandled_error, response)
    }

    fn build_get_object_construction_error() -> SdkError<GetObjectError, Response<SdkBody>> {
        SdkError::construction_failure("construction_failure")
    }

    fn build_get_object_timeout_error() -> SdkError<GetObjectError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_put_object_construction_error() -> SdkError<PutObjectError, Response<SdkBody>> {
        SdkError::construction_failure("construction_failure")
    }

    fn build_put_object_timeout_error() -> SdkError<PutObjectError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_create_multipart_upload_timeout_error()
    -> SdkError<CreateMultipartUploadError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_upload_part_timeout_error() -> SdkError<UploadPartError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_upload_part_copy_timeout_error() -> SdkError<UploadPartCopyError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_complete_multipart_upload_timeout_error()
    -> SdkError<CompleteMultipartUploadError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_copy_object_timeout_error() -> SdkError<CopyObjectError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_get_object_tagging_timeout_error() -> SdkError<GetObjectTaggingError, Response<SdkBody>>
    {
        SdkError::timeout_error("timeout_error")
    }

    fn build_put_object_tagging_timeout_error() -> SdkError<PutObjectTaggingError, Response<SdkBody>>
    {
        SdkError::timeout_error("timeout_error")
    }

    fn build_delete_object_tagging_timeout_error()
    -> SdkError<DeleteObjectTaggingError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_get_object_attributes_timeout_error()
    -> SdkError<GetObjectAttributesError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_delete_object_timeout_error() -> SdkError<DeleteObjectError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_list_object_versions_timeout_error()
    -> SdkError<ListObjectVersionsError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_list_object_annotations_timeout_error()
    -> SdkError<ListObjectAnnotationsError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_get_object_annotation_timeout_error()
    -> SdkError<GetObjectAnnotationError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_put_object_annotation_timeout_error()
    -> SdkError<PutObjectAnnotationError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_delete_object_annotation_timeout_error()
    -> SdkError<DeleteObjectAnnotationError, Response<SdkBody>> {
        SdkError::timeout_error("timeout_error")
    }

    fn build_put_object_precondition_failed_error() -> SdkError<PutObjectError, Response<SdkBody>> {
        let unhandled_error = PutObjectError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code("PreconditionFailed")
                .build(),
        );

        let response = Response::new(StatusCode::try_from(412).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(unhandled_error, response)
    }

    fn build_copy_object_precondition_failed_error() -> SdkError<CopyObjectError, Response<SdkBody>>
    {
        let unhandled_error = CopyObjectError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code("PreconditionFailed")
                .build(),
        );

        let response = Response::new(StatusCode::try_from(412).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(unhandled_error, response)
    }

    fn build_copy_object_access_denied_error() -> SdkError<CopyObjectError, Response<SdkBody>> {
        let unhandled_error = CopyObjectError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code("AccessDenied")
                .build(),
        );

        let response = Response::new(StatusCode::try_from(403).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(unhandled_error, response)
    }

    fn build_upload_part_copy_precondition_failed_error()
    -> SdkError<UploadPartCopyError, Response<SdkBody>> {
        let unhandled_error = UploadPartCopyError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code("PreconditionFailed")
                .build(),
        );

        let response = Response::new(StatusCode::try_from(412).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(unhandled_error, response)
    }

    fn build_upload_part_copy_access_denied_error()
    -> SdkError<UploadPartCopyError, Response<SdkBody>> {
        let unhandled_error = UploadPartCopyError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code("AccessDenied")
                .build(),
        );

        let response = Response::new(StatusCode::try_from(403).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(unhandled_error, response)
    }

    fn build_complete_multipart_upload_precondition_failed_error()
    -> SdkError<CompleteMultipartUploadError, Response<SdkBody>> {
        let unhandled_error = CompleteMultipartUploadError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code("PreconditionFailed")
                .build(),
        );

        let response = Response::new(StatusCode::try_from(412).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(unhandled_error, response)
    }

    fn build_complete_multipart_upload_access_denied()
    -> SdkError<CompleteMultipartUploadError, Response<SdkBody>> {
        let unhandled_error = CompleteMultipartUploadError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code("AccessDenied")
                .build(),
        );

        let response = Response::new(StatusCode::try_from(403).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(unhandled_error, response)
    }

    fn build_delete_object_precondition_failed_error()
    -> SdkError<DeleteObjectError, Response<SdkBody>> {
        let unhandled_error = DeleteObjectError::generic(
            aws_sdk_s3::error::ErrorMetadata::builder()
                .code("PreconditionFailed")
                .build(),
        );

        let response = Response::new(StatusCode::try_from(412).unwrap(), SdkBody::from(r#""#));

        SdkError::service_error(unhandled_error, response)
    }

    struct NoopPreprocessCallback;

    #[async_trait::async_trait]
    impl crate::types::preprocess_callback::PreprocessCallback for NoopPreprocessCallback {
        async fn preprocess_before_upload(
            &mut self,
            _key: &str,
            _source_object: &GetObjectOutput,
            _metadata: &mut crate::types::preprocess_callback::UploadMetadata,
        ) -> Result<()> {
            Ok(())
        }
    }

    // Local storage never returns an e_tag, so a registered preprocess callback must not make
    // a successful sync to a local target look like a cancelled one.
    #[tokio::test]
    async fn sync_object_to_local_with_preprocess_callback_is_not_skipped() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--head-each-target",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let mut config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        config
            .preprocess_manager
            .register_callback(NoopPreprocessCallback);
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, stats_receiver) = async_channel::unbounded();

        let StoragePair { source, target } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
        let (next_sender, _next_receiver) = async_channel::bounded::<S3syncObject>(1000);

        sender
            .send(S3syncObject::NotVersioning(
                Object::builder()
                    .key("6byte.dat")
                    .size(6)
                    .last_modified(DateTime::from_secs(i32::MAX as i64))
                    .build(),
            ))
            .await
            .unwrap();
        sender.close();

        let result = ObjectSyncer::new(
            Stage::new(
                config.clone(),
                Some(dyn_clone::clone_box(&*source)),
                Some(dyn_clone::clone_box(&*target)),
                Some(receiver),
                Some(next_sender),
                cancellation_token.clone(),
                Arc::new(AtomicBool::new(false)),
            ),
            0,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            None,
        )
        .sync()
        .await;

        assert!(result.is_ok());

        let mut completed = false;
        while let Ok(stats) = stats_receiver.try_recv() {
            match stats {
                SyncComplete { .. } => completed = true,
                SyncSkip { .. } => panic!("sync to local storage was counted as skipped"),
                _ => {}
            }
        }
        assert!(completed, "SyncComplete was not reported");
    }

    async fn build_local_object_syncer(
        config: Config,
        target_key_map: Option<ObjectKeyMap>,
    ) -> ObjectSyncer {
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();
        let StoragePair { source, target } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        ObjectSyncer::new(
            Stage::new(
                config,
                Some(dyn_clone::clone_box(&*source)),
                Some(dyn_clone::clone_box(&*target)),
                None,
                None,
                cancellation_token,
                Arc::new(AtomicBool::new(false)),
            ),
            0,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            target_key_map,
        )
    }

    #[tokio::test]
    async fn get_etag_from_target_key_map_miss() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        // Present but empty key map: neither the sha1 digest nor the string key is found.
        let empty_map = ObjectKeyMap::new(Mutex::new(std::collections::HashMap::new()));
        let syncer = build_local_object_syncer(config.clone(), Some(empty_map)).await;
        assert!(syncer.get_etag_from_target_key_map("missing").is_none());

        // No key map at all.
        let syncer = build_local_object_syncer(config, None).await;
        assert!(syncer.get_etag_from_target_key_map("missing").is_none());
    }

    #[tokio::test]
    async fn get_first_chunk_range_local_smaller_than_chunksize() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--multipart-threshold",
            "5MiB",
            "--multipart-chunksize",
            "8MiB",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let syncer = build_local_object_syncer(config, None).await;

        // 6MiB: multipart is required (>= 5MiB threshold) but the object is smaller than the
        // 8MiB chunk size, so the first chunk range spans the whole object.
        let size = 6 * 1024 * 1024;
        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6mib.dat")
                .size(size)
                .last_modified(aws_sdk_s3::primitives::DateTime::from_secs(1))
                .build(),
        );
        let range = syncer.get_first_chunk_range(object).await.unwrap();
        assert_eq!(range, Some(format!("bytes=0-{}", size - 1)));
    }

    #[tokio::test]
    #[should_panic(expected = "delete operation is not allowed to be used without versioning")]
    async fn sync_or_delete_object_delete_marker_without_versioning_panics() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let syncer = build_local_object_syncer(config, None).await;

        let object = S3syncObject::DeleteMarker(
            aws_sdk_s3::types::DeleteMarkerEntry::builder()
                .key("6byte.dat")
                .last_modified(aws_sdk_s3::primitives::DateTime::from_secs(1))
                .version_id("version1")
                .build(),
        );
        let _ = syncer.sync_or_delete_object(object, None).await;
    }

    #[test]
    fn event_source_version_id_packed_versions_is_none() {
        let version = S3syncObject::Versioning(
            aws_sdk_s3::types::ObjectVersion::builder()
                .key("key1")
                .version_id("version1")
                .build(),
        );
        let packed = crate::types::pack_object_versions("key1", &vec![version]);

        assert_eq!(event_source_version_id(&packed), None);
    }

    #[test]
    fn event_source_version_id_unpacked_objects() {
        let version = S3syncObject::Versioning(
            aws_sdk_s3::types::ObjectVersion::builder()
                .key("key1")
                .version_id("version1")
                .build(),
        );
        assert_eq!(
            event_source_version_id(&version),
            Some("version1".to_string())
        );

        let delete_marker = S3syncObject::DeleteMarker(
            aws_sdk_s3::types::DeleteMarkerEntry::builder()
                .key("key1")
                .version_id("version2")
                .build(),
        );
        assert_eq!(
            event_source_version_id(&delete_marker),
            Some("version2".to_string())
        );

        let not_versioning = S3syncObject::NotVersioning(Object::builder().key("key1").build());
        assert_eq!(event_source_version_id(&not_versioning), None);
    }

    // Credentials are accepted only for the storages that are S3.
    fn build_checksum_test_config(storage_args: &[&'static str]) -> Config {
        let mut args = vec!["s3sync"];
        let storages = &storage_args[storage_args.len() - 2..];
        if storages[0].starts_with("s3://") {
            args.extend_from_slice(&[
                "--source-access-key",
                "source_access_key",
                "--source-secret-access-key",
                "source_secret_access_key",
                "--source-region",
                "us-east-1",
            ]);
        }
        if storages[1].starts_with("s3://") {
            args.extend_from_slice(&[
                "--target-access-key",
                "target_access_key",
                "--target-secret-access-key",
                "target_secret_access_key",
                "--target-region",
                "us-east-1",
            ]);
        }
        args.extend_from_slice(storage_args);
        Config::try_from(parse_from_args(args).unwrap()).unwrap()
    }

    fn crc64nvme_source_object() -> S3syncObject {
        S3syncObject::NotVersioning(
            Object::builder()
                .key("key")
                .size(6 * 1024 * 1024)
                .checksum_algorithm(ChecksumAlgorithm::Crc64Nvme)
                .build(),
        )
    }

    #[tokio::test]
    async fn get_final_checksum_without_range_uses_source_algorithm_for_local_target() {
        init_dummy_tracing_subscriber();

        let target_dir = tempfile::tempdir().unwrap();
        let target_path: &'static str =
            Box::leak(format!("{}/", target_dir.path().to_str().unwrap()).into_boxed_str());
        let config = build_checksum_test_config(&[
            "--enable-additional-checksum",
            "s3://source-bucket",
            target_path,
        ]);
        let syncer = build_local_object_syncer(config, None).await;

        // A multipart upload with a full object checksum, downloaded without a range.
        let get_object_output = GetObjectOutput::builder()
            .e_tag("\"0123456789abcdef0123456789abcdef-2\"")
            .checksum_crc64_nvme("ZfX5vT9m/o8=")
            .build();
        let object = crc64nvme_source_object();

        let final_checksum = syncer
            .get_final_checksum(
                &get_object_output,
                None,
                object.clone(),
                object.checksum_algorithm(),
            )
            .await
            .unwrap();

        assert_eq!(final_checksum, Some("ZfX5vT9m/o8=".to_string()));
        assert!(is_full_object_checksum(&final_checksum));
    }

    #[tokio::test]
    async fn get_final_checksum_without_range_uses_source_algorithm_for_s3_target() {
        init_dummy_tracing_subscriber();

        let config = build_checksum_test_config(&[
            "--enable-additional-checksum",
            "--additional-checksum-algorithm",
            "SHA256",
            "s3://source-bucket",
            "s3://target-bucket",
        ]);
        let syncer = build_local_object_syncer(config, None).await;

        let get_object_output = GetObjectOutput::builder()
            .e_tag("\"0123456789abcdef0123456789abcdef-2\"")
            .checksum_crc64_nvme("ZfX5vT9m/o8=")
            .build();
        let object = crc64nvme_source_object();

        // The source checksum decides whether the object has object parts, whatever the
        // target algorithm is.
        let final_checksum = syncer
            .get_final_checksum(
                &get_object_output,
                None,
                object.clone(),
                object.checksum_algorithm(),
            )
            .await
            .unwrap();
        assert_eq!(final_checksum, Some("ZfX5vT9m/o8=".to_string()));

        // But it cannot be compared with the SHA256 checksum of the target object.
        assert_eq!(
            syncer.source_checksum_to_verify(final_checksum, object.checksum_algorithm()),
            None
        );
    }

    #[tokio::test]
    async fn get_final_checksum_uses_target_algorithm_when_listing_has_no_algorithm() {
        init_dummy_tracing_subscriber();

        let config = build_checksum_test_config(&[
            "--enable-additional-checksum",
            "--additional-checksum-algorithm",
            "SHA256",
            "s3://source-bucket",
            "s3://target-bucket",
        ]);
        let syncer = build_local_object_syncer(config, None).await;

        // Some S3-compatible storages return the checksum with GetObject, but list no
        // checksum algorithm.
        let get_object_output = GetObjectOutput::builder()
            .e_tag("\"0123456789abcdef0123456789abcdef\"")
            .checksum_sha256("47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=")
            .build();
        let object =
            S3syncObject::NotVersioning(Object::builder().key("key").size(1024 * 1024).build());
        assert!(object.checksum_algorithm().is_none());

        let final_checksum = syncer
            .get_final_checksum(
                &get_object_output,
                None,
                object.clone(),
                object.checksum_algorithm(),
            )
            .await
            .unwrap();
        assert_eq!(
            final_checksum,
            Some("47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=".to_string())
        );

        // It is the SHA256 checksum, so the target object is verified with it.
        assert_eq!(
            syncer.source_checksum_to_verify(final_checksum.clone(), object.checksum_algorithm()),
            final_checksum
        );
    }

    #[tokio::test]
    async fn source_checksum_to_verify_requires_the_target_algorithm() {
        init_dummy_tracing_subscriber();

        let checksum = Some("ZfX5vT9m/o8=".to_string());

        let config = build_checksum_test_config(&[
            "--enable-additional-checksum",
            "--additional-checksum-algorithm",
            "CRC64NVME",
            "s3://source-bucket",
            "s3://target-bucket",
        ]);
        let syncer = build_local_object_syncer(config, None).await;
        assert_eq!(
            syncer
                .source_checksum_to_verify(checksum.clone(), Some(&[ChecksumAlgorithm::Crc64Nvme])),
            checksum
        );
        assert_eq!(
            syncer.source_checksum_to_verify(checksum.clone(), Some(&[ChecksumAlgorithm::Sha256])),
            None
        );

        // Without a listed algorithm, the checksum was looked up with the target algorithm.
        assert_eq!(
            syncer.source_checksum_to_verify(checksum.clone(), Some(&[])),
            checksum
        );
        assert_eq!(
            syncer.source_checksum_to_verify(checksum.clone(), None),
            checksum
        );

        // Without a target algorithm, default checksum algorithm is used for verification.
        let config = build_checksum_test_config(&[
            "--enable-additional-checksum",
            "s3://source-bucket",
            "s3://target-bucket",
        ]);
        let syncer = build_local_object_syncer(config, None).await;
        assert_eq!(
            syncer
                .source_checksum_to_verify(checksum.clone(), Some(&[ChecksumAlgorithm::Crc64Nvme])),
            Some("ZfX5vT9m/o8=".to_string())
        );
        assert_eq!(
            syncer.source_checksum_to_verify(checksum.clone(), None),
            Some("ZfX5vT9m/o8=".to_string())
        );

        // A local target verifies the file with the source algorithm.
        let target_dir = tempfile::tempdir().unwrap();
        let target_path: &'static str =
            Box::leak(format!("{}/", target_dir.path().to_str().unwrap()).into_boxed_str());
        let config = build_checksum_test_config(&[
            "--enable-additional-checksum",
            "s3://source-bucket",
            target_path,
        ]);
        let syncer = build_local_object_syncer(config, None).await;
        assert_eq!(
            syncer.source_checksum_to_verify(checksum.clone(), Some(&[ChecksumAlgorithm::Sha256])),
            checksum
        );

        // A local source calculates the checksum with the target algorithm.
        let config = build_checksum_test_config(&[
            "--additional-checksum-algorithm",
            "SHA256",
            "./test_data/source/dir1/",
            "s3://target-bucket",
        ]);
        let syncer = build_local_object_syncer(config, None).await;
        assert_eq!(
            syncer.source_checksum_to_verify(checksum.clone(), None),
            checksum
        );
    }

    // With the checksum mode enabled only by default, build_object_checksum() handles an object
    // with a composite checksum as if it had no additional checksum, so there must be no source
    // checksum to verify either: a local target would look for the algorithm of that checksum.
    #[tokio::test]
    async fn source_checksum_to_verify_skips_composite_checksum_with_mode_enabled_by_default() {
        init_dummy_tracing_subscriber();

        let composite_checksum = Some("47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=-2".to_string());
        let full_object_checksum = Some("ZfX5vT9m/o8=".to_string());

        let target_dir = tempfile::tempdir().unwrap();
        let target_path: &'static str =
            Box::leak(format!("{}/", target_dir.path().to_str().unwrap()).into_boxed_str());

        let config = build_checksum_test_config(&["s3://source-bucket", target_path]);
        assert!(config.additional_checksum_mode_by_default);
        let syncer = build_local_object_syncer(config, None).await;
        assert_eq!(
            syncer.source_checksum_to_verify(
                composite_checksum.clone(),
                Some(&[ChecksumAlgorithm::Sha256])
            ),
            None
        );
        assert_eq!(
            syncer.source_checksum_to_verify(
                full_object_checksum.clone(),
                Some(&[ChecksumAlgorithm::Crc64Nvme])
            ),
            full_object_checksum
        );

        // An S3 target uploads with its own part sizes, so without the object parts of the
        // source its composite checksum never matches the one of the source object.
        let config = build_checksum_test_config(&[
            "--additional-checksum-algorithm",
            "SHA256",
            "s3://source-bucket",
            "s3://target-bucket",
        ]);
        assert!(config.additional_checksum_mode_by_default);
        let syncer = build_local_object_syncer(config, None).await;
        assert_eq!(
            syncer.source_checksum_to_verify(
                composite_checksum.clone(),
                Some(&[ChecksumAlgorithm::Sha256])
            ),
            None
        );

        let config = build_checksum_test_config(&[
            "--enable-additional-checksum",
            "--additional-checksum-algorithm",
            "SHA256",
            "s3://source-bucket",
            "s3://target-bucket",
        ]);
        assert!(!config.additional_checksum_mode_by_default);
        let syncer = build_local_object_syncer(config, None).await;
        assert_eq!(
            syncer.source_checksum_to_verify(
                composite_checksum.clone(),
                Some(&[ChecksumAlgorithm::Sha256])
            ),
            composite_checksum
        );

        // With --enable-additional-checksum, a composite checksum is still verified.
        let config = build_checksum_test_config(&[
            "--enable-additional-checksum",
            "s3://source-bucket",
            target_path,
        ]);
        assert!(!config.additional_checksum_mode_by_default);
        let syncer = build_local_object_syncer(config, None).await;
        assert_eq!(
            syncer.source_checksum_to_verify(
                composite_checksum.clone(),
                Some(&[ChecksumAlgorithm::Sha256])
            ),
            composite_checksum
        );
    }

    #[tokio::test]
    async fn get_object_parts_if_necessary_single_part_without_parts_attributes() {
        use crate::storage::s3::fake_s3::FakeS3;

        init_dummy_tracing_subscriber();

        // GetObjectAttributes returns no object parts, as it does for a single-part object.
        let fake_s3 = FakeS3::start(|_| {
            (
                200,
                "<GetObjectAttributesResponse></GetObjectAttributesResponse>",
            )
        })
        .await;

        let target_dir = tempfile::tempdir().unwrap();
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let args = vec![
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
            "--aws-max-attempts",
            "1",
            "--auto-chunksize",
            "s3://source-bucket",
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let syncer = build_local_object_syncer(config, None).await;

        const SIZE: i64 = 6 * 1024 * 1024;
        let range = format!("bytes 0-{}/{}", SIZE - 1, SIZE);
        // The final checksum is unknown, e.g. because HeadObject failed, so it is not
        // recognized as a full object checksum.
        let object_parts = syncer
            .get_object_parts_if_necessary(
                "key",
                None,
                Some("\"0123456789abcdef0123456789abcdef\""),
                SIZE,
                Some(&[ChecksumAlgorithm::Sha256]),
                false,
                Some(range.as_str()),
            )
            .await
            .unwrap()
            .unwrap();

        assert_eq!(object_parts.len(), 1);
        assert_eq!(object_parts[0].size(), Some(SIZE));
        assert_eq!(fake_s3.requests().len(), 1);
    }

    const MULTIPART_E_TAG: &str = "\"0123456789abcdef0123456789abcdef-2\"";

    // Builds a syncer whose source and target are buckets of the fake S3 endpoint, and returns
    // it with the receiver of the statistics that it sends.
    async fn build_fake_s3_object_syncer(
        fake_s3: &crate::storage::s3::fake_s3::FakeS3,
        extra_args: &[&str],
    ) -> (
        ObjectSyncer,
        async_channel::Receiver<crate::types::SyncStatistics>,
    ) {
        build_fake_s3_object_syncer_with(fake_s3, extra_args, |_| {}).await
    }

    async fn build_fake_s3_object_syncer_with(
        fake_s3: &crate::storage::s3::fake_s3::FakeS3,
        extra_args: &[&str],
        modify_config: impl FnOnce(&mut Config),
    ) -> (
        ObjectSyncer,
        async_channel::Receiver<crate::types::SyncStatistics>,
    ) {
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
        args.extend_from_slice(extra_args);
        args.extend_from_slice(&["s3://source-bucket", "s3://target-bucket"]);
        let mut config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        modify_config(&mut config);

        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, stats_receiver) = async_channel::unbounded();
        let StoragePair { source, target } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let syncer = ObjectSyncer::new(
            Stage::new(
                config,
                Some(source),
                Some(target),
                None,
                None,
                cancellation_token,
                Arc::new(AtomicBool::new(false)),
            ),
            0,
            Arc::new(Mutex::new(SyncStatsReport::default())),
            None,
        );

        (syncer, stats_receiver)
    }

    fn has_sync_error(
        stats_receiver: &async_channel::Receiver<crate::types::SyncStatistics>,
    ) -> bool {
        std::iter::from_fn(|| stats_receiver.try_recv().ok())
            .any(|stats| matches!(stats, SyncError { .. }))
    }

    fn has_sync_warning(
        stats_receiver: &async_channel::Receiver<crate::types::SyncStatistics>,
    ) -> bool {
        std::iter::from_fn(|| stats_receiver.try_recv().ok())
            .any(|stats| matches!(stats, SyncWarning { .. }))
    }

    const OBJECT_PARTS_ATTRIBUTES: &str = "<GetObjectAttributesResponse><ObjectParts>\
         <PartsCount>2</PartsCount><IsTruncated>false</IsTruncated>\
         <Part><PartNumber>1</PartNumber><Size>5242880</Size></Part>\
         <Part><PartNumber>2</PartNumber><Size>1048576</Size></Part>\
         </ObjectParts></GetObjectAttributesResponse>";
    const COMPOSITE_SHA256: &str = "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=-2";

    fn composite_sha256_get_object_output() -> GetObjectOutput {
        GetObjectOutput::builder()
            .e_tag(MULTIPART_E_TAG)
            .content_length(6 * 1024 * 1024)
            .checksum_sha256(COMPOSITE_SHA256)
            .build()
    }

    // With the checksum mode enabled only by default, a composite checksum is not verified, so
    // a default sync does not call GetObjectAttributes.
    #[tokio::test]
    async fn build_object_checksum_skips_composite_checksum_with_mode_enabled_by_default() {
        use crate::storage::s3::fake_s3::FakeS3;

        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start(|_| (403, "<Error><Code>AccessDenied</Code></Error>")).await;
        // The fake endpoint turns the defaults off, so the state of a default sync is set directly.
        let (syncer, _stats_receiver) = build_fake_s3_object_syncer_with(&fake_s3, &[], |config| {
            config.additional_checksum_mode = Some(aws_sdk_s3::types::ChecksumMode::Enabled);
            config.additional_checksum_mode_by_default = true;
        })
        .await;

        let object_checksum = syncer
            .build_object_checksum(
                "key",
                &composite_sha256_get_object_output(),
                Some(&[ChecksumAlgorithm::Sha256]),
                Some(COMPOSITE_SHA256.to_string()),
            )
            .await
            .unwrap()
            .unwrap();

        assert_eq!(object_checksum.checksum_algorithm, None);
        assert_eq!(object_checksum.final_checksum, None);
        assert!(object_checksum.object_parts.is_none());
        assert!(fake_s3.requests().is_empty());
    }

    #[tokio::test]
    async fn build_object_checksum_keeps_full_object_checksum_with_mode_enabled_by_default() {
        use crate::storage::s3::fake_s3::FakeS3;

        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start(|_| (403, "<Error><Code>AccessDenied</Code></Error>")).await;
        let (syncer, _stats_receiver) = build_fake_s3_object_syncer_with(&fake_s3, &[], |config| {
            config.additional_checksum_mode = Some(aws_sdk_s3::types::ChecksumMode::Enabled);
            config.additional_checksum_mode_by_default = true;
        })
        .await;

        let get_object_output = GetObjectOutput::builder()
            .e_tag(MULTIPART_E_TAG)
            .content_length(6 * 1024 * 1024)
            .checksum_crc64_nvme("ZfX5vT9m/o8=")
            .build();

        let object_checksum = syncer
            .build_object_checksum(
                "key",
                &get_object_output,
                Some(&[ChecksumAlgorithm::Crc64Nvme]),
                Some("ZfX5vT9m/o8=".to_string()),
            )
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            object_checksum.checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert_eq!(
            object_checksum.final_checksum,
            Some("ZfX5vT9m/o8=".to_string())
        );
        assert!(fake_s3.requests().is_empty());
    }

    // With --enable-additional-checksum, a composite checksum is still verified with the object
    // parts from GetObjectAttributes.
    #[tokio::test]
    async fn build_object_checksum_keeps_composite_checksum_with_explicit_mode() {
        use crate::storage::s3::fake_s3::FakeS3;

        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start(|_| (200, OBJECT_PARTS_ATTRIBUTES)).await;
        let (syncer, _stats_receiver) =
            build_fake_s3_object_syncer(&fake_s3, &["--enable-additional-checksum"]).await;

        let object_checksum = syncer
            .build_object_checksum(
                "key",
                &composite_sha256_get_object_output(),
                Some(&[ChecksumAlgorithm::Sha256]),
                Some(COMPOSITE_SHA256.to_string()),
            )
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            object_checksum.checksum_algorithm,
            Some(ChecksumAlgorithm::Sha256)
        );
        assert_eq!(
            object_checksum.final_checksum,
            Some(COMPOSITE_SHA256.to_string())
        );
        assert_eq!(object_checksum.object_parts.unwrap().len(), 2);
        assert_eq!(fake_s3.requests().len(), 1);
    }

    // A multipart upload object always has object parts, so no object parts means that the
    // source storage does not support GetObjectAttributes.
    #[tokio::test]
    async fn get_object_parts_if_necessary_fails_without_parts_attributes_of_multipart_object() {
        use crate::storage::s3::fake_s3::FakeS3;

        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start(|_| {
            (
                200,
                "<GetObjectAttributesResponse></GetObjectAttributesResponse>",
            )
        })
        .await;
        let (syncer, stats_receiver) = build_fake_s3_object_syncer(&fake_s3, &[]).await;

        let error = syncer
            .get_object_parts_if_necessary(
                "key",
                None,
                Some(MULTIPART_E_TAG),
                5 * 1024 * 1024,
                Some(&[ChecksumAlgorithm::Sha256]),
                false,
                None,
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "failed to get object attributes information."
        );
        assert!(has_sync_error(&stats_receiver));
    }

    #[tokio::test]
    async fn get_object_parts_if_necessary_fails_when_first_part_attribute_differs_from_first_chunk()
     {
        use crate::storage::s3::fake_s3::FakeS3;

        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start(|_| {
            (
                200,
                "<GetObjectAttributesResponse><ObjectParts>\
                 <PartsCount>2</PartsCount><IsTruncated>false</IsTruncated>\
                 <Part><PartNumber>1</PartNumber><Size>5242880</Size></Part>\
                 <Part><PartNumber>2</PartNumber><Size>1048576</Size></Part>\
                 </ObjectParts></GetObjectAttributesResponse>",
            )
        })
        .await;
        let (syncer, stats_receiver) =
            build_fake_s3_object_syncer(&fake_s3, &["--auto-chunksize"]).await;

        // The first chunk was downloaded with a different size from the first part.
        let error = syncer
            .get_object_parts_if_necessary(
                "key",
                None,
                Some(MULTIPART_E_TAG),
                4 * 1024 * 1024,
                Some(&[ChecksumAlgorithm::Sha256]),
                false,
                None,
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "object parts(attribute) size does not match content length."
        );
        assert!(has_sync_error(&stats_receiver));
    }

    // With --auto-chunksize, the object parts of a multipart upload object are read with
    // HeadObject and partNumber. No parts count means that the source storage does not support
    // partNumber.
    #[tokio::test]
    async fn get_object_parts_if_necessary_fails_without_parts_of_multipart_object() {
        use crate::storage::s3::fake_s3::{FakeResponse, FakeS3};

        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start_with(|_| FakeResponse::xml(200, "")).await;
        let (syncer, stats_receiver) =
            build_fake_s3_object_syncer(&fake_s3, &["--auto-chunksize"]).await;

        let error = syncer
            .get_object_parts_if_necessary(
                "key",
                None,
                Some(MULTIPART_E_TAG),
                5 * 1024 * 1024,
                None,
                false,
                None,
            )
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "failed to get object parts information.");
        assert!(has_sync_error(&stats_receiver));
        assert!(
            fake_s3
                .requests()
                .iter()
                .all(|request| request.method == "HEAD" && request.target.contains("partNumber=1"))
        );
    }

    #[tokio::test]
    async fn get_object_parts_if_necessary_fails_when_first_part_differs_from_first_chunk() {
        use crate::storage::s3::fake_s3::{FakeResponse, FakeS3};

        init_dummy_tracing_subscriber();

        // The first part of the single part object is 3 bytes.
        let fake_s3 = FakeS3::start_with(|_| FakeResponse {
            status: 200,
            headers: vec![("x-amz-mp-parts-count".to_string(), "1".to_string())],
            body: b"abc".to_vec(),
        })
        .await;
        let (syncer, stats_receiver) =
            build_fake_s3_object_syncer(&fake_s3, &["--auto-chunksize"]).await;

        let error = syncer
            .get_object_parts_if_necessary("key", None, Some(MULTIPART_E_TAG), 5, None, false, None)
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "object parts size does not match content length."
        );
        assert!(has_sync_error(&stats_receiver));
    }

    // With a ranged download, the final checksum is read with HeadObject. If it fails, the
    // checksum cannot be verified, and a warning is reported.
    #[tokio::test]
    async fn get_final_checksum_with_range_warns_when_head_object_fails() {
        use crate::storage::s3::fake_s3::FakeS3;

        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start(|_| (500, "<Error><Code>InternalError</Code></Error>")).await;
        let (syncer, stats_receiver) =
            build_fake_s3_object_syncer(&fake_s3, &["--enable-additional-checksum"]).await;

        let get_object_output = GetObjectOutput::builder()
            .e_tag(MULTIPART_E_TAG)
            .checksum_crc64_nvme("ZfX5vT9m/o8=")
            .build();
        let object = crc64nvme_source_object();

        let final_checksum = syncer
            .get_final_checksum(
                &get_object_output,
                Some("bytes=0-5242879".to_string()),
                object.clone(),
                object.checksum_algorithm(),
            )
            .await
            .unwrap();

        assert_eq!(final_checksum, None);
        assert!(
            syncer
                .base
                .has_warning
                .load(std::sync::atomic::Ordering::SeqCst)
        );
        assert!(has_sync_warning(&stats_receiver));
        assert_eq!(fake_s3.requests()[0].method, "HEAD");
    }

    // With a ranged download, the final checksum is read with HeadObject. If the source object
    // was overwritten after the first chunk was downloaded, the checksum is not the one of the
    // downloaded body, so the object is skipped as modified.
    #[tokio::test]
    async fn get_final_checksum_with_range_detects_modified_source() {
        use crate::storage::s3::fake_s3::{FakeResponse, FakeS3};

        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start_with(|_| {
            FakeResponse::xml(200, "")
                .with_header("ETag", "\"ffffffffffffffffffffffffffffffff\"")
                .with_header("x-amz-checksum-crc64nvme", "AAAAAAAAAAA=")
                .with_header("x-amz-checksum-type", "FULL_OBJECT")
        })
        .await;
        let (syncer, _stats_receiver) =
            build_fake_s3_object_syncer(&fake_s3, &["--enable-additional-checksum"]).await;

        let get_object_output = GetObjectOutput::builder()
            .e_tag("\"0123456789abcdef0123456789abcdef\"")
            .build();
        let object = crc64nvme_source_object();

        let error = syncer
            .get_final_checksum(
                &get_object_output,
                Some("bytes=0-5242879".to_string()),
                object.clone(),
                object.checksum_algorithm(),
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.downcast_ref::<S3syncError>(),
            Some(&S3syncError::SourceObjectModified)
        );
    }

    #[tokio::test]
    async fn get_final_checksum_with_range_returns_head_object_checksum() {
        use crate::storage::s3::fake_s3::{FakeResponse, FakeS3};

        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start_with(|_| {
            FakeResponse::xml(200, "")
                .with_header("ETag", "\"0123456789abcdef0123456789abcdef\"")
                .with_header("x-amz-checksum-crc64nvme", "ZfX5vT9m/o8=")
                .with_header("x-amz-checksum-type", "FULL_OBJECT")
        })
        .await;
        let (syncer, _stats_receiver) =
            build_fake_s3_object_syncer(&fake_s3, &["--enable-additional-checksum"]).await;

        let get_object_output = GetObjectOutput::builder()
            .e_tag("\"0123456789abcdef0123456789abcdef\"")
            .build();
        let object = crc64nvme_source_object();

        let final_checksum = syncer
            .get_final_checksum(
                &get_object_output,
                Some("bytes=0-5242879".to_string()),
                object.clone(),
                object.checksum_algorithm(),
            )
            .await
            .unwrap();

        assert_eq!(final_checksum, Some("ZfX5vT9m/o8=".to_string()));
    }

    // Answers ListObjectAnnotations of the source with no annotations, and that of the target
    // with `target_status`.
    fn respond_to_list_object_annotations(
        request: &crate::storage::s3::fake_s3::RecordedRequest,
        target_status: u16,
    ) -> crate::storage::s3::fake_s3::FakeResponse {
        use crate::storage::s3::fake_s3::FakeResponse;

        if request.target.starts_with("/source-bucket/") {
            return FakeResponse::xml(
                200,
                "<ListObjectAnnotationsOutput></ListObjectAnnotationsOutput>",
            );
        }
        let code = if target_status == 404 {
            "NoSuchKey"
        } else {
            "InternalError"
        };
        FakeResponse::xml(
            target_status,
            &format!("<Error><Code>{code}</Code></Error>"),
        )
    }

    const ANNOTATIONS_REPORT_ARGS: [&str; 2] =
        ["--report-sync-status", "--report-annotations-sync-status"];

    // In the report mode, a target object that does not exist is not an error.
    #[tokio::test]
    async fn check_annotations_sync_status_ignores_target_not_found() {
        use crate::storage::s3::fake_s3::FakeS3;

        init_dummy_tracing_subscriber();

        let fake_s3 =
            FakeS3::start_with(|request| respond_to_list_object_annotations(request, 404)).await;
        let (syncer, _) = build_fake_s3_object_syncer(&fake_s3, &ANNOTATIONS_REPORT_ARGS).await;

        syncer.check_annotations_sync_status("key").await.unwrap();

        assert!(
            fake_s3
                .requests()
                .iter()
                .any(|request| request.target.starts_with("/target-bucket/"))
        );
    }

    #[tokio::test]
    async fn check_annotations_sync_status_fails_when_target_listing_fails() {
        use crate::storage::s3::fake_s3::FakeS3;

        init_dummy_tracing_subscriber();

        let fake_s3 =
            FakeS3::start_with(|request| respond_to_list_object_annotations(request, 500)).await;
        let (syncer, _) = build_fake_s3_object_syncer(&fake_s3, &ANNOTATIONS_REPORT_ARGS).await;

        let error = syncer
            .check_annotations_sync_status("key")
            .await
            .unwrap_err();

        assert!(!is_not_found_error(&error));
        assert!(
            format!("{error:#}").contains("list_object_annotations() failed"),
            "{error:#}"
        );
    }

    #[tokio::test]
    async fn sync_or_delete_object_fails_when_first_chunk_total_size_differs() {
        init_dummy_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());

        const LISTED_SIZE: usize = 6 * 1024 * 1024;
        // The source object has been overwritten with a larger object after it was listed.
        std::fs::write(
            source_dir.path().join("large.dat"),
            vec![0u8; LISTED_SIZE + 1],
        )
        .unwrap();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--multipart-threshold",
            "5MiB",
            "--multipart-chunksize",
            "5MiB",
            source_path.as_str(),
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let syncer = build_local_object_syncer(config, None).await;

        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("large.dat")
                .size(LISTED_SIZE as i64)
                .last_modified(DateTime::from_secs(1))
                .build(),
        );
        let e = syncer
            .sync_or_delete_object(object, None)
            .await
            .unwrap_err();

        assert_eq!(
            e.downcast_ref::<S3syncError>(),
            Some(&S3syncError::SourceObjectModified)
        );
        assert!(!target_dir.path().join("large.dat").exists());
    }

    #[tokio::test]
    async fn sync_or_delete_object_fails_when_local_source_shrunk_below_first_chunk() {
        init_dummy_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());

        const LISTED_SIZE: usize = 6 * 1024 * 1024;
        // The source file has been overwritten with a file that is smaller than the first
        // chunk (5 MiB) after it was listed.
        std::fs::write(
            source_dir.path().join("large.dat"),
            vec![0u8; 3 * 1024 * 1024],
        )
        .unwrap();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--multipart-threshold",
            "5MiB",
            "--multipart-chunksize",
            "5MiB",
            source_path.as_str(),
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let syncer = build_local_object_syncer(config, None).await;

        let object = S3syncObject::NotVersioning(
            Object::builder()
                .key("large.dat")
                .size(LISTED_SIZE as i64)
                .last_modified(DateTime::from_secs(1))
                .build(),
        );
        let e = syncer
            .sync_or_delete_object(object, None)
            .await
            .unwrap_err();

        assert_eq!(
            e.downcast_ref::<S3syncError>(),
            Some(&S3syncError::SourceObjectModified),
            "{e:?}"
        );
        assert!(!target_dir.path().join("large.dat").exists());
    }

    #[tokio::test]
    async fn sync_object_with_force_retry_skips_modified_source_object_with_warning() {
        init_dummy_tracing_subscriber();

        const LISTED_SIZE: usize = 6 * 1024 * 1024;

        for warn_as_error in [false, true] {
            let source_dir = tempfile::tempdir().unwrap();
            let target_dir = tempfile::tempdir().unwrap();
            let source_path = format!("{}/", source_dir.path().to_str().unwrap());
            let target_path = format!("{}/", target_dir.path().to_str().unwrap());

            // The source object has been overwritten with a larger object after it was listed.
            std::fs::write(
                source_dir.path().join("large.dat"),
                vec![0u8; LISTED_SIZE + 1],
            )
            .unwrap();

            let mut args = vec![
                "s3sync",
                "--allow-both-local-storage",
                "--multipart-threshold",
                "5MiB",
                "--multipart-chunksize",
                "5MiB",
                "--force-retry-count",
                "3",
                "--force-retry-interval-milliseconds",
                "1",
            ];
            if warn_as_error {
                args.push("--warn-as-error");
            }
            args.extend([source_path.as_str(), target_path.as_str()]);
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let syncer = build_local_object_syncer(config, None).await;

            let object = S3syncObject::NotVersioning(
                Object::builder()
                    .key("large.dat")
                    .size(LISTED_SIZE as i64)
                    .last_modified(DateTime::from_secs(1))
                    .build(),
            );
            let result = syncer.sync_object_with_force_retry(object).await;

            if warn_as_error {
                assert!(is_source_object_modified_error(&result.unwrap_err()));
            } else {
                result.unwrap();
            }
            assert!(
                syncer
                    .base
                    .has_warning
                    .load(std::sync::atomic::Ordering::SeqCst)
            );
            assert!(!syncer.base.cancellation_token.is_cancelled());
            assert!(!target_dir.path().join("large.dat").exists());
        }
    }

    #[tokio::test]
    async fn handle_put_object_error_source_object_modified_records_no_warning() {
        init_dummy_tracing_subscriber();

        let (syncer, has_warning) = create_object_syncer_for_put_object_error_test(false).await;

        // The modified-source branch of sync_object_with_force_retry() records the warning,
        // so it must not be recorded here as well.
        let result = syncer
            .handle_put_object_error("key", anyhow!(S3syncError::SourceObjectModified))
            .await;

        assert!(is_source_object_modified_error(&result.unwrap_err()));
        assert!(!has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn handle_put_object_error_source_object_modified_during_upload_records_no_warning() {
        init_dummy_tracing_subscriber();

        let (syncer, has_warning) = create_object_syncer_for_put_object_error_test(false).await;

        let result = syncer
            .handle_put_object_error(
                "key",
                anyhow!(S3syncError::SourceObjectModifiedDuringUpload),
            )
            .await;

        assert!(is_source_object_modified_during_upload_error(
            &result.unwrap_err()
        ));
        assert!(!has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn source_object_modified_warning_message_test() {
        let skipped = source_object_modified_warning_message(
            &anyhow!(S3syncError::SourceObjectModified),
            false,
        )
        .unwrap();
        assert!(skipped.contains("it will be synced on the next run"));
        assert!(!skipped.contains("--disable-multipart-source-if-match"));

        // A storage that rejects the pinned requests is skipped on every run, so the warning
        // must name the option that stops pinning.
        let skipped_with_hint = source_object_modified_warning_message(
            &anyhow!(S3syncError::SourceObjectModified),
            true,
        )
        .unwrap();
        assert!(skipped_with_hint.contains("it will be synced on the next run"));
        assert!(skipped_with_hint.contains("--disable-multipart-source-if-match"));

        // The upload is already committed, so the message must not promise the next run.
        let needs_resync = source_object_modified_warning_message(
            &anyhow!(S3syncError::SourceObjectModifiedDuringUpload),
            true,
        )
        .unwrap();
        assert!(!needs_resync.contains("skipping"));
        assert!(!needs_resync.contains("it will be synced on the next run"));
        assert!(needs_resync.contains("re-sync"));

        assert!(!needs_resync.contains("--disable-multipart-source-if-match"));

        assert!(source_object_modified_warning_message(&anyhow!("other error"), true).is_none());
        assert!(
            source_object_modified_warning_message(
                &anyhow!(S3syncError::DownloadForceRetryableError),
                true
            )
            .is_none()
        );
    }

    #[tokio::test]
    async fn handle_put_object_error_force_retryable_records_no_warning() {
        init_dummy_tracing_subscriber();

        let (syncer, has_warning) = create_object_syncer_for_put_object_error_test(false).await;

        // The force-retry branch of sync_object_with_force_retry() records the warning, so it
        // must not be recorded here as well.
        let result = syncer
            .handle_put_object_error("key", anyhow!(S3syncError::DownloadForceRetryableError))
            .await;

        assert!(is_force_retryable_error(&result.unwrap_err()));
        assert!(!has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn handle_put_object_error_invalid_object_state_records_no_warning() {
        init_dummy_tracing_subscriber();

        let (syncer, has_warning) = create_object_syncer_for_put_object_error_test(false).await;

        // With --server-side-copy, an archived source object fails in CopyObject. The Glacier
        // branch of sync_object_with_force_retry() records the warning (or nothing with
        // --ignore-glacier-warnings), so it must not be recorded here as well.
        let result = syncer
            .handle_put_object_error(
                "key",
                anyhow!(build_copy_object_archived_source_error(
                    "InvalidObjectState"
                )),
            )
            .await;

        assert!(is_invalid_object_state_error(&result.unwrap_err()));
        assert!(!has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn sync_object_with_force_retry_skips_whole_download_of_modified_source_object() {
        init_dummy_tracing_subscriber();

        for warn_as_error in [false, true] {
            let source_dir = tempfile::tempdir().unwrap();
            let target_dir = tempfile::tempdir().unwrap();
            let source_path = format!("{}/", source_dir.path().to_str().unwrap());
            let target_path = format!("{}/", target_dir.path().to_str().unwrap());

            // The source object grew from 4 to 5 bytes after it was listed. It is below the
            // multipart threshold, so it is downloaded without a range.
            std::fs::write(source_dir.path().join("small.dat"), b"12345").unwrap();

            let mut args = vec![
                "s3sync",
                "--allow-both-local-storage",
                "--force-retry-count",
                "3",
                "--force-retry-interval-milliseconds",
                "1",
            ];
            if warn_as_error {
                args.push("--warn-as-error");
            }
            args.extend([source_path.as_str(), target_path.as_str()]);
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let syncer = build_local_object_syncer(config, None).await;

            let object = S3syncObject::NotVersioning(
                Object::builder()
                    .key("small.dat")
                    .size(4)
                    .last_modified(DateTime::from_secs(1))
                    .build(),
            );
            let result = syncer.sync_object_with_force_retry(object).await;

            if warn_as_error {
                assert!(is_source_object_modified_error(&result.unwrap_err()));
            } else {
                result.unwrap();
            }
            assert!(
                syncer
                    .base
                    .has_warning
                    .load(std::sync::atomic::Ordering::SeqCst)
            );
            assert!(!target_dir.path().join("small.dat").exists());
        }
    }

    #[tokio::test]
    async fn sync_object_whole_download_with_listed_size_is_synced() {
        init_dummy_tracing_subscriber();

        for content in [&b"12345"[..], &b""[..]] {
            let source_dir = tempfile::tempdir().unwrap();
            let target_dir = tempfile::tempdir().unwrap();
            let source_path = format!("{}/", source_dir.path().to_str().unwrap());
            let target_path = format!("{}/", target_dir.path().to_str().unwrap());
            std::fs::write(source_dir.path().join("small.dat"), content).unwrap();

            let args = vec![
                "s3sync",
                "--allow-both-local-storage",
                source_path.as_str(),
                target_path.as_str(),
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let (stats_sender, _stats_receiver) = async_channel::unbounded();
            let StoragePair { source, target } = create_storage_pair(
                config.clone(),
                cancellation_token.clone(),
                stats_sender,
                Arc::new(AtomicBool::new(false)),
            )
            .await;
            let (next_sender, _next_receiver) = async_channel::bounded::<S3syncObject>(1000);
            let syncer = ObjectSyncer::new(
                Stage::new(
                    config,
                    Some(dyn_clone::clone_box(&*source)),
                    Some(dyn_clone::clone_box(&*target)),
                    None,
                    Some(next_sender),
                    cancellation_token,
                    Arc::new(AtomicBool::new(false)),
                ),
                0,
                Arc::new(Mutex::new(SyncStatsReport::default())),
                None,
            );

            let object = S3syncObject::NotVersioning(
                Object::builder()
                    .key("small.dat")
                    .size(content.len() as i64)
                    .last_modified(DateTime::from_secs(1))
                    .build(),
            );
            syncer.sync_object_with_force_retry(object).await.unwrap();
            assert!(
                !syncer
                    .base
                    .has_warning
                    .load(std::sync::atomic::Ordering::SeqCst)
            );

            assert_eq!(
                std::fs::read(target_dir.path().join("small.dat")).unwrap(),
                content
            );
        }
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
