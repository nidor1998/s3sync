use crate::types::datetime::to_rfc3339_millis;
use async_trait::async_trait;
use aws_sdk_s3::operation::head_object::HeadObjectOutput;
use aws_sdk_s3::types::ChecksumMode;
use aws_sdk_s3::types::builders::ObjectPartBuilder;
use std::sync::{Arc, Mutex};
use tracing::{debug, info, warn};

use crate::pipeline::diff_detector::{DiffDetectionStrategy, DiffDetector};
use crate::storage::Storage;
use crate::storage::additional_checksum_verify::{
    generate_checksum_from_path_for_check, generate_checksum_from_path_with_chunksize,
};
use crate::storage::local::fs_util;
use crate::types::SyncStatistics::SyncWarning;
use crate::types::event_callback::{EventData, EventType};
use crate::types::token::PipelineCancellationToken;
use crate::types::{
    S3syncObject, SYNC_REPORT_CHECKSUM_TYPE, SYNC_REPORT_RECORD_NAME, SYNC_STATUS_MATCHES,
    SYNC_STATUS_MISMATCH, SYNC_STATUS_UNKNOWN, SyncStatsReport, is_full_object_checksum,
};
use crate::{Config, types};

const FILTER_NAME: &str = "ChecksumDiffDetector";
pub struct ChecksumDiffDetector {
    config: Config,
    source: Storage,
    target: Storage,
    sync_stats_report: Arc<Mutex<SyncStatsReport>>,
    cancellation_token: PipelineCancellationToken,
}

#[async_trait]
impl DiffDetectionStrategy for ChecksumDiffDetector {
    async fn is_different(
        &self,
        source_object: &S3syncObject,
        target_object: &HeadObjectOutput,
    ) -> anyhow::Result<bool> {
        let key = source_object.key();
        if !self.source.is_local_storage() && !self.target.is_local_storage() {
            self.are_different_checksums(
                key,
                source_object.version_id().map(|v| v.to_string()),
                target_object,
            )
            .await
        } else if self.source.is_local_storage() && !self.target.is_local_storage() {
            self.is_source_local_checksum_different_from_target_s3(key, target_object)
                .await
        } else if !self.source.is_local_storage() && self.target.is_local_storage() {
            self.is_target_local_checksum_different_from_source_s3(
                key,
                source_object.version_id().map(|v| v.to_string()),
                target_object,
            )
            .await
        } else {
            panic!("source and target are both local storage.")
        }
    }
}

impl ChecksumDiffDetector {
    pub fn boxed_new(
        config: Config,
        source: Storage,
        target: Storage,
        sync_stats_report: Arc<Mutex<SyncStatsReport>>,
        cancellation_token: PipelineCancellationToken,
    ) -> DiffDetector {
        Box::new(ChecksumDiffDetector {
            config,
            source,
            target,
            sync_stats_report,
            cancellation_token,
        })
    }

    // With --check-mtime-and-additional-checksum, the modification time is checked first and
    // the additional checksum only when the source is newer. If the checksum cannot be compared,
    // fall back to the modification time so that a newer source is not skipped forever.
    fn is_source_newer_in_mtime_mode(
        &self,
        head_source_object_output: &HeadObjectOutput,
        head_target_object_output: &HeadObjectOutput,
    ) -> bool {
        if self
            .config
            .filter_config
            .check_mtime_and_additional_checksum
            .is_none()
        {
            return false;
        }

        match (
            head_source_object_output.last_modified(),
            head_target_object_output.last_modified(),
        ) {
            // GetObjectOutput doesn't have nanos
            (Some(source), Some(target)) => target.secs() < source.secs(),
            _ => false,
        }
    }

    async fn are_different_checksums(
        &self,
        key: &str,
        source_version_id: Option<String>,
        head_target_object_output: &HeadObjectOutput,
    ) -> anyhow::Result<bool> {
        let head_source_object_output = self
            .source
            .head_object(
                key,
                source_version_id.clone(),
                Some(ChecksumMode::Enabled),
                None,
                self.config.source_sse_c.clone(),
                self.config.source_sse_c_key.clone(),
                self.config.source_sse_c_key_md5.clone(),
            )
            .await?;

        let key = key.to_string();

        let source_last_modified = head_source_object_output
            .last_modified()
            .map(to_rfc3339_millis)
            .unwrap_or_default();
        let target_last_modified = head_target_object_output
            .last_modified()
            .map(to_rfc3339_millis)
            .unwrap_or_default();

        let checksum_algorithm = if self.config.filter_config.check_checksum_algorithm.is_some() {
            self.config.filter_config.check_checksum_algorithm.clone()
        } else if self
            .config
            .filter_config
            .check_mtime_and_additional_checksum
            .is_some()
        {
            self.config
                .filter_config
                .check_mtime_and_additional_checksum
                .clone()
        } else {
            panic!("No checksum algorithm configured for filtering.");
        };

        let source_checksum = types::get_additional_checksum_with_head_object(
            &head_source_object_output,
            checksum_algorithm.clone(),
        );
        let target_checksum = types::get_additional_checksum_with_head_object(
            head_target_object_output,
            checksum_algorithm.clone(),
        );
        let checksum_algorithm = checksum_algorithm.unwrap().to_string();

        let sync_by_mtime = self
            .is_source_newer_in_mtime_mode(&head_source_object_output, head_target_object_output);
        if source_checksum.is_none() || target_checksum.is_none() {
            let mut event_data = EventData::new(EventType::SYNC_WARNING);
            event_data.key = Some(key.to_string());
            // skipcq: RS-W1070
            event_data.checksum_algorithm =
                self.config.filter_config.check_checksum_algorithm.clone();
            // skipcq: RS-W1070
            event_data.source_checksum = source_checksum.clone();
            // skipcq: RS-W1070
            event_data.target_checksum = target_checksum.clone();
            // skipcq: RS-W1070
            event_data.source_version_id = source_version_id.clone();
            // skipcq: RS-W1070
            event_data.target_version_id = head_target_object_output
                .version_id()
                .map(|v| v.to_string());
            event_data.source_last_modified = head_source_object_output.last_modified;
            event_data.target_last_modified = head_target_object_output.last_modified;
            event_data.source_size = head_source_object_output.content_length().map(|v| v as u64);
            event_data.target_size = head_target_object_output.content_length().map(|v| v as u64);
            let message = if sync_by_mtime {
                "Checksum not found. The source is newer, so the object will be synced."
            } else {
                "Object filtered. Checksum not found."
            };
            event_data.message = Some(message.to_string());
            self.config.event_manager.trigger_event(event_data).await;

            warn!(
                name = FILTER_NAME,
                checksum_algorithm = checksum_algorithm,
                source_checksum = source_checksum.clone().unwrap_or_default(),
                target_checksum = target_checksum.clone().unwrap_or_default(),
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = head_source_object_output.content_length().unwrap(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                source_version_id = source_version_id.clone().unwrap_or_default(),
                target_version_id = head_target_object_output.version_id().unwrap_or_default(),
                "{}",
                message
            );

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_CHECKSUM_TYPE,
                    status = SYNC_STATUS_UNKNOWN,
                    key = key,
                    checksum_algorithm = checksum_algorithm,
                    source_checksum = source_checksum.clone().unwrap_or_default(),
                    target_checksum = target_checksum.clone().unwrap_or_default(),
                    source_version_id = source_version_id.unwrap_or_default(),
                    target_version_id = head_target_object_output.version_id().unwrap_or_default(),
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = head_source_object_output.content_length().unwrap(),
                    target_size = head_target_object_output.content_length().unwrap(),
                    "Unknown. Checksum not found."
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_checksum_unknown();
            }

            self.target.send_stats(SyncWarning { key }).await;
            self.target.set_warning();

            return Ok(sync_by_mtime);
        }

        // Different sizes always mean different content, even if the checksums match.
        let size_differs = head_source_object_output.content_length().unwrap()
            != head_target_object_output.content_length().unwrap();
        if source_checksum == target_checksum && size_differs {
            warn!(
                name = FILTER_NAME,
                checksum_algorithm = checksum_algorithm,
                source_checksum = source_checksum.clone().unwrap_or_default(),
                target_checksum = target_checksum.clone(),
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = head_source_object_output.content_length().unwrap(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                source_version_id = source_version_id.clone().unwrap_or_default(),
                target_version_id = head_target_object_output.version_id().unwrap_or_default(),
                "Checksums are same but sizes are different."
            );

            self.target
                .send_stats(SyncWarning { key: key.clone() })
                .await;
            self.target.set_warning();
        }

        if source_checksum == target_checksum && !size_differs {
            let mut event_data = EventData::new(EventType::SYNC_FILTERED);
            event_data.key = Some(key.to_string());
            // skipcq: RS-W1070
            event_data.checksum_algorithm =
                self.config.filter_config.check_checksum_algorithm.clone();
            // skipcq: RS-W1070
            event_data.source_checksum = source_checksum.clone();
            // skipcq: RS-W1070
            event_data.target_checksum = target_checksum.clone();
            // skipcq: RS-W1070
            event_data.source_version_id = source_version_id.clone();
            // skipcq: RS-W1070
            event_data.target_version_id = head_target_object_output
                .version_id()
                .map(|v| v.to_string());
            event_data.source_last_modified = head_source_object_output.last_modified;
            event_data.target_last_modified = head_target_object_output.last_modified;
            event_data.source_size = head_source_object_output.content_length().map(|v| v as u64);
            event_data.target_size = head_target_object_output.content_length().map(|v| v as u64);
            event_data.message = Some("Object filtered. Checksums are same.".to_string());
            self.config.event_manager.trigger_event(event_data).await;

            debug!(
                name = FILTER_NAME,
                checksum_algorithm = checksum_algorithm,
                source_checksum = source_checksum.clone().unwrap_or_default(),
                target_checksum = target_checksum.clone().unwrap_or_default(),
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = head_source_object_output.content_length().unwrap(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                source_version_id = source_version_id.clone().unwrap_or_default(),
                target_version_id = head_target_object_output.version_id().unwrap_or_default(),
                "Object filtered. Checksums are same."
            );

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_CHECKSUM_TYPE,
                    status = SYNC_STATUS_MATCHES,
                    key = key,
                    checksum_algorithm = checksum_algorithm,
                    source_checksum = source_checksum.clone().unwrap_or_default(),
                    target_checksum = target_checksum.clone().unwrap_or_default(),
                    source_version_id = source_version_id.clone().unwrap_or_default(),
                    target_version_id = head_target_object_output.version_id().unwrap_or_default(),
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = head_source_object_output.content_length().unwrap(),
                    target_size = head_target_object_output.content_length().unwrap(),
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_checksum_matches();
            }

            return Ok(false);
        } else {
            debug!(
                name = FILTER_NAME,
                checksum_algorithm = checksum_algorithm,
                source_checksum = source_checksum.clone().unwrap_or_default(),
                target_checksum = target_checksum.clone().unwrap_or_default(),
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = head_source_object_output.content_length().unwrap(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                source_version_id = source_version_id.clone().unwrap_or_default(),
                target_version_id = head_target_object_output.version_id().unwrap_or_default(),
                "Checksums are different or not found."
            );

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_CHECKSUM_TYPE,
                    status = SYNC_STATUS_MISMATCH,
                    key = key,
                    checksum_algorithm = checksum_algorithm,
                    source_checksum = source_checksum.clone().unwrap_or_default(),
                    target_checksum = target_checksum.clone().unwrap_or_default(),
                    source_version_id = source_version_id.clone().unwrap_or_default(),
                    target_version_id = head_target_object_output.version_id().unwrap_or_default(),
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = head_source_object_output.content_length().unwrap(),
                    target_size = head_target_object_output.content_length().unwrap(),
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_checksum_mismatch();
                self.target.set_warning();
            }
        }

        Ok(true)
    }

    async fn is_source_local_checksum_different_from_target_s3(
        &self,
        key: &str,
        head_target_object_output: &HeadObjectOutput,
    ) -> anyhow::Result<bool> {
        let mut local_path = self.source.get_local_path();
        local_path.push(key);

        let head_source_object_output = self
            .source
            .head_object(
                key,
                None,
                Some(ChecksumMode::Enabled),
                None,
                self.config.source_sse_c.clone(),
                self.config.source_sse_c_key.clone(),
                self.config.source_sse_c_key_md5.clone(),
            )
            .await?;

        let checksum_algorithm = if self.config.filter_config.check_checksum_algorithm.is_some() {
            self.config.filter_config.check_checksum_algorithm.clone()
        } else if self
            .config
            .filter_config
            .check_mtime_and_additional_checksum
            .is_some()
        {
            self.config
                .filter_config
                .check_mtime_and_additional_checksum
                .clone()
        } else {
            panic!("No checksum algorithm configured for filtering.");
        };

        let target_checksum = types::get_additional_checksum_with_head_object(
            head_target_object_output,
            checksum_algorithm.clone(),
        );

        let source_last_modified = head_source_object_output
            .last_modified()
            .map(to_rfc3339_millis)
            .unwrap_or_default();
        let target_last_modified = head_target_object_output
            .last_modified()
            .map(to_rfc3339_millis)
            .unwrap_or_default();

        let sync_by_mtime = self
            .is_source_newer_in_mtime_mode(&head_source_object_output, head_target_object_output);
        if target_checksum.is_none() {
            self.target
                .send_stats(SyncWarning {
                    key: key.to_string(),
                })
                .await;
            self.target.set_warning();

            let mut event_data = EventData::new(EventType::SYNC_WARNING);
            event_data.key = Some(key.to_string());
            // skipcq: RS-W1070
            event_data.checksum_algorithm =
                self.config.filter_config.check_checksum_algorithm.clone();
            event_data.source_checksum = None;
            // skipcq: RS-W1070
            event_data.target_checksum = target_checksum.clone();
            event_data.source_version_id = None;
            // skipcq: RS-W1070
            event_data.target_version_id = head_target_object_output
                .version_id()
                .map(|v| v.to_string());
            event_data.source_last_modified = head_source_object_output.last_modified;
            event_data.target_last_modified = head_target_object_output.last_modified;
            event_data.source_size = head_source_object_output.content_length().map(|v| v as u64);
            event_data.target_size = head_target_object_output.content_length().map(|v| v as u64);
            let message = if sync_by_mtime {
                "Target checksum not found. The source is newer, so the object will be synced."
            } else {
                "Object filtered. Target checksum not found."
            };
            event_data.message = Some(message.to_string());
            self.config.event_manager.trigger_event(event_data).await;

            warn!(
                name = FILTER_NAME,
                checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                source_checksum = "",
                target_checksum = target_checksum.clone().unwrap_or_default(),
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = head_source_object_output.content_length().unwrap(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                "{}",
                message
            );

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_CHECKSUM_TYPE,
                    status = SYNC_STATUS_UNKNOWN,
                    key = key,
                    checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                    source_checksum = "",
                    target_checksum = target_checksum.clone().unwrap_or_default(),
                    source_version_id = "",
                    target_version_id = head_target_object_output.version_id().unwrap_or_default(),
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = head_source_object_output.content_length().unwrap(),
                    target_size = head_target_object_output.content_length().unwrap(),
                    "Unknown. Target checksum not found."
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_checksum_unknown();
            }

            return Ok(sync_by_mtime);
        }

        let full_object_checksum = is_full_object_checksum(&target_checksum);
        let target_object_parts = if !full_object_checksum {
            self.target
                .get_object_parts_attributes(
                    key,
                    None,
                    self.config.max_keys,
                    self.config.target_sse_c.clone(),
                    self.config.target_sse_c_key.clone(),
                    self.config.target_sse_c_key_md5.clone(),
                )
                .await?
        } else {
            vec![]
        };

        let multipart_checksum = !target_object_parts.is_empty();
        let source_checksum = if multipart_checksum {
            generate_checksum_from_path_for_check(
                &local_path,
                checksum_algorithm.clone().unwrap(),
                multipart_checksum,
                target_object_parts
                    .iter()
                    .map(|part| part.size().unwrap())
                    .collect(),
                full_object_checksum,
                self.cancellation_token.clone(),
            )
            .await?
        } else {
            // Use the config chunk size for calculating checksum.
            generate_checksum_from_path_with_chunksize(
                &local_path,
                checksum_algorithm.clone().unwrap(),
                self.config.transfer_config.multipart_chunksize as usize,
                self.config.transfer_config.multipart_threshold as usize,
                full_object_checksum,
                self.cancellation_token.clone(),
            )
            .await?
        };

        // Different sizes always mean different content, even if the checksums match.
        let size_differs = head_source_object_output.content_length().unwrap()
            != head_target_object_output.content_length().unwrap();
        let checksums_match = source_checksum == target_checksum.as_ref().unwrap().as_str();
        if checksums_match && size_differs {
            self.target
                .send_stats(SyncWarning {
                    key: key.to_string(),
                })
                .await;
            self.target.set_warning();

            warn!(
                name = FILTER_NAME,
                checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                source_checksum = source_checksum,
                target_checksum = target_checksum.clone().unwrap_or_default(),
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = head_source_object_output.content_length().unwrap(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                "Checksums are same but sizes are different."
            );
        }

        if checksums_match && !size_differs {
            let mut event_data = EventData::new(EventType::SYNC_FILTERED);
            event_data.key = Some(key.to_string());
            // skipcq: RS-W1070
            event_data.checksum_algorithm =
                self.config.filter_config.check_checksum_algorithm.clone();
            // skipcq: RS-W1070
            event_data.source_checksum = Some(source_checksum.clone());
            // skipcq: RS-W1070
            event_data.target_checksum = target_checksum.clone();
            event_data.source_version_id = None;
            // skipcq: RS-W1070
            event_data.target_version_id = head_target_object_output
                .version_id()
                .map(|v| v.to_string());
            event_data.source_last_modified = head_source_object_output.last_modified;
            event_data.target_last_modified = head_target_object_output.last_modified;
            event_data.source_size = head_source_object_output.content_length().map(|v| v as u64);
            event_data.target_size = head_target_object_output.content_length().map(|v| v as u64);
            event_data.message = Some("Object filtered. Checksums are same.".to_string());
            self.config.event_manager.trigger_event(event_data).await;

            debug!(
                name = FILTER_NAME,
                checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                source_checksum = source_checksum.clone(),
                target_checksum = target_checksum.clone().unwrap_or_default(),
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = head_source_object_output.content_length().unwrap(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                "Object filtered. Checksums are same."
            );

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_CHECKSUM_TYPE,
                    status = SYNC_STATUS_MATCHES,
                    key = key,
                    checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                    source_checksum = source_checksum.clone(),
                    target_checksum = target_checksum.clone().unwrap_or_default(),
                    source_version_id = "",
                    target_version_id = head_target_object_output.version_id().unwrap_or_default(),
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = head_source_object_output.content_length().unwrap(),
                    target_size = head_target_object_output.content_length().unwrap(),
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_checksum_matches();
            }

            return Ok(false);
        } else {
            debug!(
                name = FILTER_NAME,
                checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                source_checksum = source_checksum,
                target_checksum = target_checksum.clone().unwrap_or_default(),
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = head_source_object_output.content_length().unwrap(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                "Checksums are different."
            );

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_CHECKSUM_TYPE,
                    status = SYNC_STATUS_MISMATCH,
                    key = key,
                    checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                    source_checksum = source_checksum.clone(),
                    target_checksum = target_checksum.clone().unwrap_or_default(),
                    source_version_id = "",
                    target_version_id = head_target_object_output.version_id().unwrap_or_default(),
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = head_source_object_output.content_length().unwrap(),
                    target_size = head_target_object_output.content_length().unwrap(),
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_checksum_mismatch();
                self.target.set_warning();
            }
        }

        Ok(true)
    }

    async fn is_target_local_checksum_different_from_source_s3(
        &self,
        key: &str,
        source_version_id: Option<String>,
        head_target_object_output: &HeadObjectOutput,
    ) -> anyhow::Result<bool> {
        let local_path = fs_util::key_to_file_path(self.target.get_local_path(), key);

        let key = key.to_string();

        let head_source_object_output = self
            .source
            .head_object(
                &key,
                source_version_id.clone(),
                Some(ChecksumMode::Enabled),
                None,
                self.config.source_sse_c.clone(),
                self.config.source_sse_c_key.clone(),
                self.config.source_sse_c_key_md5.clone(),
            )
            .await?;

        let checksum_algorithm = if self.config.filter_config.check_checksum_algorithm.is_some() {
            self.config.filter_config.check_checksum_algorithm.clone()
        } else if self
            .config
            .filter_config
            .check_mtime_and_additional_checksum
            .is_some()
        {
            self.config
                .filter_config
                .check_mtime_and_additional_checksum
                .clone()
        } else {
            panic!("No checksum algorithm configured for filtering.");
        };

        let source_checksum = types::get_additional_checksum_with_head_object(
            &head_source_object_output,
            checksum_algorithm.clone(),
        );

        let source_last_modified = head_source_object_output
            .last_modified()
            .map(to_rfc3339_millis)
            .unwrap_or_default();
        let target_last_modified = head_target_object_output
            .last_modified()
            .map(to_rfc3339_millis)
            .unwrap_or_default();

        let sync_by_mtime = self
            .is_source_newer_in_mtime_mode(&head_source_object_output, head_target_object_output);
        if source_checksum.is_none() {
            let mut event_data = EventData::new(EventType::SYNC_WARNING);
            event_data.key = Some(key.to_string());
            // skipcq: RS-W1070
            event_data.checksum_algorithm =
                self.config.filter_config.check_checksum_algorithm.clone();
            // skipcq: RS-W1070
            event_data.source_checksum = source_checksum.clone();
            event_data.target_checksum = None;
            // skipcq: RS-W1070
            event_data.source_version_id = source_version_id.clone();
            // skipcq: RS-W1070
            event_data.target_version_id = head_target_object_output
                .version_id()
                .map(|v| v.to_string());
            event_data.source_last_modified = head_source_object_output.last_modified;
            event_data.target_last_modified = head_target_object_output.last_modified;
            event_data.source_size = head_source_object_output.content_length().map(|v| v as u64);
            event_data.target_size = head_target_object_output.content_length().map(|v| v as u64);
            let message = if sync_by_mtime {
                "Source checksum not found. The source is newer, so the object will be synced."
            } else {
                "Object filtered. Source checksum not found."
            };
            event_data.message = Some(message.to_string());
            self.config.event_manager.trigger_event(event_data).await;

            warn!(
                name = FILTER_NAME,
                checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                source_checksum = source_checksum.clone().unwrap_or_default(),
                target_checksum = "",
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = head_source_object_output.content_length().unwrap(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                source_version_id = source_version_id.clone().unwrap_or_default(),
                "{}",
                message
            );

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_CHECKSUM_TYPE,
                    status = SYNC_STATUS_UNKNOWN,
                    key = key,
                    checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                    source_checksum = source_checksum.clone().unwrap_or_default(),
                    target_checksum = "",
                    source_version_id = source_version_id.unwrap_or_default(),
                    target_version_id = head_target_object_output.version_id().unwrap_or_default(),
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = head_source_object_output.content_length().unwrap(),
                    target_size = head_target_object_output.content_length().unwrap(),
                    "Unknown. Source checksum not found."
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_checksum_unknown();
            }

            self.target.send_stats(SyncWarning { key }).await;
            self.target.set_warning();

            return Ok(sync_by_mtime);
        }

        let full_object_checksum = is_full_object_checksum(&source_checksum);
        let mut source_object_parts = if !full_object_checksum {
            self.source
                .get_object_parts_attributes(
                    &key,
                    source_version_id.clone(),
                    self.config.max_keys,
                    self.config.source_sse_c.clone(),
                    self.config.source_sse_c_key.clone(),
                    self.config.source_sse_c_key_md5.clone(),
                )
                .await?
        } else {
            vec![]
        };

        let multipart_checksum = !source_object_parts.is_empty();
        let target_checksum = if multipart_checksum {
            generate_checksum_from_path_for_check(
                &local_path,
                checksum_algorithm.clone().unwrap(),
                multipart_checksum,
                source_object_parts
                    .iter()
                    .map(|part| part.size().unwrap())
                    .collect(),
                full_object_checksum,
                self.cancellation_token.clone(),
            )
            .await?
        } else {
            // Use the config chunk size for calculating checksum.
            generate_checksum_from_path_with_chunksize(
                &local_path,
                checksum_algorithm.clone().unwrap(),
                self.config.transfer_config.multipart_chunksize as usize,
                self.config.transfer_config.multipart_threshold as usize,
                full_object_checksum,
                self.cancellation_token.clone(),
            )
            .await?
        };

        let multipart = !source_object_parts.is_empty();
        if !multipart {
            source_object_parts.push(
                ObjectPartBuilder::default()
                    .size(head_source_object_output.content_length().unwrap())
                    .build(),
            );
        }

        // Different sizes always mean different content, even if the checksums match.
        let size_differs = head_source_object_output.content_length().unwrap()
            != head_target_object_output.content_length().unwrap();
        let checksums_match = source_checksum.as_ref().unwrap().as_str() == target_checksum;
        if checksums_match && size_differs {
            warn!(
                name = FILTER_NAME,
                checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                source_checksum = source_checksum.clone().unwrap_or_default(),
                target_checksum = target_checksum.clone(),
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = head_source_object_output.content_length().unwrap(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                source_version_id = source_version_id.clone().unwrap_or_default(),
                "Checksums are same but sizes are different."
            );

            self.target
                .send_stats(SyncWarning { key: key.clone() })
                .await;
            self.target.set_warning();
        }

        if checksums_match && !size_differs {
            let mut event_data = EventData::new(EventType::SYNC_FILTERED);
            event_data.key = Some(key.to_string());
            // skipcq: RS-W1070
            event_data.checksum_algorithm =
                self.config.filter_config.check_checksum_algorithm.clone();
            // skipcq: RS-W1070
            event_data.source_checksum = source_checksum.clone();
            event_data.target_checksum = Some(target_checksum.clone());
            // skipcq: RS-W1070
            event_data.source_version_id = source_version_id.clone();
            // skipcq: RS-W1070
            event_data.target_version_id = head_target_object_output
                .version_id()
                .map(|v| v.to_string());
            event_data.source_last_modified = head_source_object_output.last_modified;
            event_data.target_last_modified = head_target_object_output.last_modified;
            event_data.source_size = head_source_object_output.content_length().map(|v| v as u64);
            event_data.target_size = head_target_object_output.content_length().map(|v| v as u64);
            event_data.message = Some("Object filtered. Checksums are same.".to_string());
            self.config.event_manager.trigger_event(event_data).await;

            debug!(
                name = FILTER_NAME,
                checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                source_checksum = source_checksum.clone().unwrap_or_default(),
                target_checksum = target_checksum,
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = head_source_object_output.content_length().unwrap(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                source_version_id = source_version_id.clone().unwrap_or_default(),
                "Object filtered. Checksums are same."
            );

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_CHECKSUM_TYPE,
                    status = SYNC_STATUS_MATCHES,
                    key = key,
                    checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                    source_checksum = source_checksum.clone().unwrap_or_default(),
                    target_checksum = target_checksum,
                    source_version_id = source_version_id.clone().unwrap_or_default(),
                    target_version_id = head_target_object_output.version_id().unwrap_or_default(),
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = head_source_object_output.content_length().unwrap(),
                    target_size = head_target_object_output.content_length().unwrap(),
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_checksum_matches();
            }

            return Ok(false);
        } else {
            debug!(
                name = FILTER_NAME,
                checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                source_checksum = source_checksum.clone().unwrap_or_default(),
                target_checksum = target_checksum,
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = head_source_object_output.content_length().unwrap(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                source_version_id = source_version_id.clone().unwrap_or_default(),
                "Checksums are different or not found."
            );

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_CHECKSUM_TYPE,
                    status = SYNC_STATUS_MISMATCH,
                    key = key,
                    checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                    source_checksum = source_checksum.clone().unwrap_or_default(),
                    target_checksum = target_checksum,
                    source_version_id = source_version_id.unwrap_or_default(),
                    target_version_id = head_target_object_output.version_id().unwrap_or_default(),
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = head_source_object_output.content_length().unwrap(),
                    target_size = head_target_object_output.content_length().unwrap(),
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_checksum_mismatch();
                self.target.set_warning();
            }
        }

        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::args::parse_from_args;
    use crate::pipeline::storage_factory::create_storage_pair;
    use crate::storage::StoragePair;
    use crate::types::token::create_pipeline_cancellation_token;
    use aws_sdk_s3::operation::head_object;
    use aws_sdk_s3::primitives::DateTime;
    use aws_sdk_s3::types::ChecksumAlgorithm;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use tracing_subscriber::EnvFilter;

    const TEST_OBJECT_CHECKSUM: &str = "CVmbZh4IWzA=";

    #[tokio::test]
    async fn is_source_local_checksum_different_from_target_s3_same() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--check-additional-checksum",
            "CRC64NVME",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let mut config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        config.additional_checksum_algorithm = Some(ChecksumAlgorithm::Crc64Nvme);
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();

        let StoragePair { target, source } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        let diff_detector = ChecksumDiffDetector {
            config: config.clone(),
            source: dyn_clone::clone_box(&*(source)),
            target: dyn_clone::clone_box(&*(target)),
            sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
            cancellation_token: create_pipeline_cancellation_token(),
        };

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(1))
            .e_tag("e_tag")
            .checksum_crc64_nvme(TEST_OBJECT_CHECKSUM)
            .build();

        assert!(
            !diff_detector
                .is_source_local_checksum_different_from_target_s3("6byte.dat", &head_object_output)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn is_source_local_checksum_different_from_target_s3_different() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--check-additional-checksum",
            "CRC64NVME",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let mut config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        config.additional_checksum_algorithm = Some(ChecksumAlgorithm::Crc64Nvme);
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();

        let StoragePair { target, source } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        let diff_detector = ChecksumDiffDetector {
            config: config.clone(),
            source: dyn_clone::clone_box(&*(source)),
            target: dyn_clone::clone_box(&*(target)),
            sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
            cancellation_token: create_pipeline_cancellation_token(),
        };

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(5))
            .last_modified(DateTime::from_secs(1))
            .e_tag("e_tag")
            .checksum_crc64_nvme(TEST_OBJECT_CHECKSUM)
            .build();

        // Different sizes always mean different content, even if the checksums match.
        assert!(
            diff_detector
                .is_source_local_checksum_different_from_target_s3("6byte.dat", &head_object_output)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    #[should_panic(expected = "No checksum algorithm configured for filtering.")]
    async fn are_different_checksums_panic_without_algorithm() {
        init_dummy_tracing_subscriber();

        // The source storage must be local storage so that head_object() succeeds without AWS.
        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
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

        let diff_detector = ChecksumDiffDetector {
            config: config.clone(),
            source: dyn_clone::clone_box(&*(source)),
            target: dyn_clone::clone_box(&*(target)),
            sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
            cancellation_token: create_pipeline_cancellation_token(),
        };

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(1))
            .e_tag("e_tag")
            .build();
        let _ = diff_detector
            .are_different_checksums("6byte.dat", None, &head_object_output)
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "No checksum algorithm configured for filtering.")]
    async fn is_source_local_checksum_panic_without_algorithm() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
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

        let diff_detector = ChecksumDiffDetector {
            config: config.clone(),
            source: dyn_clone::clone_box(&*(source)),
            target: dyn_clone::clone_box(&*(target)),
            sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
            cancellation_token: create_pipeline_cancellation_token(),
        };

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(1))
            .e_tag("e_tag")
            .build();
        let _ = diff_detector
            .is_source_local_checksum_different_from_target_s3("6byte.dat", &head_object_output)
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "No checksum algorithm configured for filtering.")]
    async fn is_target_local_checksum_panic_without_algorithm() {
        init_dummy_tracing_subscriber();

        // The source storage must be local storage so that head_object() succeeds without AWS.
        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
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

        let diff_detector = ChecksumDiffDetector {
            config: config.clone(),
            source: dyn_clone::clone_box(&*(source)),
            target: dyn_clone::clone_box(&*(target)),
            sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
            cancellation_token: create_pipeline_cancellation_token(),
        };

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(1))
            .e_tag("e_tag")
            .build();
        let _ = diff_detector
            .is_target_local_checksum_different_from_source_s3(
                "6byte.dat",
                None,
                &head_object_output,
            )
            .await;
    }

    #[tokio::test]
    async fn is_source_local_checksum_size_mismatch_with_tracing() {
        init_dummy_tracing_subscriber();
        let scoped_subscriber = tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::try_new("s3sync=trace").unwrap())
            .with_writer(std::io::sink)
            .finish();
        let _guard = tracing::subscriber::set_default(scoped_subscriber);

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--check-additional-checksum",
            "CRC64NVME",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let mut config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        config.additional_checksum_algorithm = Some(ChecksumAlgorithm::Crc64Nvme);
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();
        let has_warning = Arc::new(AtomicBool::new(false));

        let StoragePair { target, source } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            has_warning.clone(),
        )
        .await;

        let diff_detector = ChecksumDiffDetector {
            config: config.clone(),
            source: dyn_clone::clone_box(&*(source)),
            target: dyn_clone::clone_box(&*(target)),
            sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
            cancellation_token: create_pipeline_cancellation_token(),
        };

        // The checksums are the same, but the sizes are different.
        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(5))
            .last_modified(DateTime::from_secs(1))
            .e_tag("e_tag")
            .checksum_crc64_nvme(TEST_OBJECT_CHECKSUM)
            .build();

        assert!(
            diff_detector
                .is_source_local_checksum_different_from_target_s3("6byte.dat", &head_object_output)
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    // The source storage is local storage so that head_object() succeeds without AWS.
    // A local object has no additional checksum, so the source checksum is always missing.
    async fn create_both_local_diff_detector(
        check_option: &str,
    ) -> (ChecksumDiffDetector, Arc<AtomicBool>) {
        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            check_option,
            "CRC64NVME",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();
        let has_warning = Arc::new(AtomicBool::new(false));

        let StoragePair { target, source } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            has_warning.clone(),
        )
        .await;

        (
            ChecksumDiffDetector {
                config: config.clone(),
                source: dyn_clone::clone_box(&*(source)),
                target: dyn_clone::clone_box(&*(target)),
                sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
                cancellation_token: create_pipeline_cancellation_token(),
            },
            has_warning,
        )
    }

    // Target object without additional checksum.
    fn build_head_object_output_without_checksum(last_modified_secs: i64) -> HeadObjectOutput {
        head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(last_modified_secs))
            .e_tag("e_tag")
            .build()
    }

    // Far in the future, so the target is always newer than the local source file.
    const FUTURE_SECS: i64 = 32_503_680_000; // 3000-01-01

    #[tokio::test]
    async fn are_different_checksums_mtime_mode_checksum_missing_source_newer() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning) =
            create_both_local_diff_detector("--check-mtime-and-additional-checksum").await;
        let head_object_output = build_head_object_output_without_checksum(1);

        assert!(
            diff_detector
                .are_different_checksums("6byte.dat", None, &head_object_output)
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn are_different_checksums_mtime_mode_checksum_missing_target_newer() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning) =
            create_both_local_diff_detector("--check-mtime-and-additional-checksum").await;
        let head_object_output = build_head_object_output_without_checksum(FUTURE_SECS);

        assert!(
            !diff_detector
                .are_different_checksums("6byte.dat", None, &head_object_output)
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn are_different_checksums_checksum_missing_without_mtime_mode() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning) =
            create_both_local_diff_detector("--check-additional-checksum").await;
        let head_object_output = build_head_object_output_without_checksum(1);

        assert!(
            !diff_detector
                .are_different_checksums("6byte.dat", None, &head_object_output)
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn is_source_local_checksum_mtime_mode_target_checksum_missing_source_newer() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning) =
            create_both_local_diff_detector("--check-mtime-and-additional-checksum").await;
        let head_object_output = build_head_object_output_without_checksum(1);

        assert!(
            diff_detector
                .is_source_local_checksum_different_from_target_s3("6byte.dat", &head_object_output)
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn is_source_local_checksum_mtime_mode_target_checksum_missing_target_newer() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning) =
            create_both_local_diff_detector("--check-mtime-and-additional-checksum").await;
        let head_object_output = build_head_object_output_without_checksum(FUTURE_SECS);

        assert!(
            !diff_detector
                .is_source_local_checksum_different_from_target_s3("6byte.dat", &head_object_output)
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn is_source_local_checksum_target_checksum_missing_without_mtime_mode() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning) =
            create_both_local_diff_detector("--check-additional-checksum").await;
        let head_object_output = build_head_object_output_without_checksum(1);

        assert!(
            !diff_detector
                .is_source_local_checksum_different_from_target_s3("6byte.dat", &head_object_output)
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn is_target_local_checksum_mtime_mode_source_checksum_missing_source_newer() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning) =
            create_both_local_diff_detector("--check-mtime-and-additional-checksum").await;
        let head_object_output = build_head_object_output_without_checksum(1);

        assert!(
            diff_detector
                .is_target_local_checksum_different_from_source_s3(
                    "6byte.dat",
                    None,
                    &head_object_output,
                )
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn is_target_local_checksum_mtime_mode_source_checksum_missing_target_newer() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning) =
            create_both_local_diff_detector("--check-mtime-and-additional-checksum").await;
        let head_object_output = build_head_object_output_without_checksum(FUTURE_SECS);

        assert!(
            !diff_detector
                .is_target_local_checksum_different_from_source_s3(
                    "6byte.dat",
                    None,
                    &head_object_output,
                )
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn is_target_local_checksum_source_checksum_missing_without_mtime_mode() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning) =
            create_both_local_diff_detector("--check-additional-checksum").await;
        let head_object_output = build_head_object_output_without_checksum(1);

        assert!(
            !diff_detector
                .is_target_local_checksum_different_from_source_s3(
                    "6byte.dat",
                    None,
                    &head_object_output,
                )
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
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
