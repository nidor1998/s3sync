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
const SIZE_MISMATCH_MESSAGE: &str = "Checksums are same but sizes are different.";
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
        let resolved_checksum_algorithm = checksum_algorithm.clone();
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
            let mut event_data = EventData::new(EventType::SYNC_WARNING);
            event_data.key = Some(key.to_string());
            // skipcq: RS-W1070
            event_data.checksum_algorithm = resolved_checksum_algorithm;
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
            event_data.message = Some(SIZE_MISMATCH_MESSAGE.to_string());
            self.config.event_manager.trigger_event(event_data).await;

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
                "{}",
                SIZE_MISMATCH_MESSAGE
            );

            self.target
                .send_stats(SyncWarning { key: key.clone() })
                .await;
            self.target.set_warning();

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
                    "{}",
                    SIZE_MISMATCH_MESSAGE
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_checksum_mismatch();
            }

            return Ok(true);
        }

        if source_checksum == target_checksum {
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

            let mut event_data = EventData::new(EventType::SYNC_WARNING);
            event_data.key = Some(key.to_string());
            // skipcq: RS-W1070
            event_data.checksum_algorithm = checksum_algorithm.clone();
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
            event_data.message = Some(SIZE_MISMATCH_MESSAGE.to_string());
            self.config.event_manager.trigger_event(event_data).await;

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
                "{}",
                SIZE_MISMATCH_MESSAGE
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
                    "{}",
                    SIZE_MISMATCH_MESSAGE
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_checksum_mismatch();
            }

            return Ok(true);
        }

        if checksums_match {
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
            let mut event_data = EventData::new(EventType::SYNC_WARNING);
            event_data.key = Some(key.to_string());
            // skipcq: RS-W1070
            event_data.checksum_algorithm = checksum_algorithm.clone();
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
            event_data.message = Some(SIZE_MISMATCH_MESSAGE.to_string());
            self.config.event_manager.trigger_event(event_data).await;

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
                "{}",
                SIZE_MISMATCH_MESSAGE
            );

            self.target
                .send_stats(SyncWarning { key: key.clone() })
                .await;
            self.target.set_warning();

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_CHECKSUM_TYPE,
                    status = SYNC_STATUS_MISMATCH,
                    key = key,
                    checksum_algorithm = checksum_algorithm.as_ref().unwrap().to_string(),
                    source_checksum = source_checksum.clone().unwrap_or_default(),
                    target_checksum = target_checksum.clone(),
                    source_version_id = source_version_id.clone().unwrap_or_default(),
                    target_version_id = head_target_object_output.version_id().unwrap_or_default(),
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = head_source_object_output.content_length().unwrap(),
                    target_size = head_target_object_output.content_length().unwrap(),
                    "{}",
                    SIZE_MISMATCH_MESSAGE
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_checksum_mismatch();
            }

            return Ok(true);
        }

        if checksums_match {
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
            .version_id("target-version-id")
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

    // Without the last modified time of the target, the source cannot be shown to be newer, so
    // the object without a checksum is filtered.
    #[tokio::test]
    async fn are_different_checksums_mtime_mode_checksum_missing_without_target_last_modified() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning) =
            create_both_local_diff_detector("--check-mtime-and-additional-checksum").await;
        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .e_tag("e_tag")
            .build();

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

    // Wraps a storage and adds a CRC64NVME checksum to head_object(), so that a local source
    // behaves like an S3 source with an additional checksum.
    #[derive(Clone)]
    struct ChecksumHeadStorage {
        inner: Arc<Storage>,
        checksum: String,
    }

    #[async_trait]
    impl crate::storage::StorageTrait for ChecksumHeadStorage {
        fn is_local_storage(&self) -> bool {
            false
        }
        fn is_express_onezone_storage(&self) -> bool {
            self.inner.is_express_onezone_storage()
        }
        async fn list_objects(
            &self,
            sender: &async_channel::Sender<S3syncObject>,
            max_keys: i32,
            warn_as_error: bool,
            sync_with_delete: bool,
        ) -> anyhow::Result<()> {
            self.inner
                .list_objects(sender, max_keys, warn_as_error, sync_with_delete)
                .await
        }
        async fn list_object_versions(
            &self,
            sender: &async_channel::Sender<S3syncObject>,
            max_keys: i32,
            warn_as_error: bool,
        ) -> anyhow::Result<()> {
            self.inner
                .list_object_versions(sender, max_keys, warn_as_error)
                .await
        }
        async fn list_object_annotations(
            &self,
            key: &str,
            version_id: Option<String>,
            max_annotation_results: i32,
        ) -> anyhow::Result<types::AnnotationMap> {
            self.inner
                .list_object_annotations(key, version_id, max_annotation_results)
                .await
        }
        async fn get_object(
            &self,
            key: &str,
            version_id: Option<String>,
            checksum_mode: Option<ChecksumMode>,
            range: Option<String>,
            sse_c: Option<String>,
            sse_c_key: types::SseCustomerKey,
            sse_c_key_md5: Option<String>,
            if_match: Option<String>,
        ) -> anyhow::Result<aws_sdk_s3::operation::get_object::GetObjectOutput> {
            self.inner
                .get_object(
                    key,
                    version_id,
                    checksum_mode,
                    range,
                    sse_c,
                    sse_c_key,
                    sse_c_key_md5,
                    if_match,
                )
                .await
        }
        async fn get_object_versions(
            &self,
            key: &str,
            max_keys: i32,
        ) -> anyhow::Result<Vec<aws_sdk_s3::types::ObjectVersion>> {
            self.inner.get_object_versions(key, max_keys).await
        }
        async fn get_object_tagging(
            &self,
            key: &str,
            version_id: Option<String>,
        ) -> anyhow::Result<aws_sdk_s3::operation::get_object_tagging::GetObjectTaggingOutput>
        {
            self.inner.get_object_tagging(key, version_id).await
        }
        async fn head_object(
            &self,
            key: &str,
            version_id: Option<String>,
            checksum_mode: Option<ChecksumMode>,
            range: Option<String>,
            sse_c: Option<String>,
            sse_c_key: types::SseCustomerKey,
            sse_c_key_md5: Option<String>,
        ) -> anyhow::Result<HeadObjectOutput> {
            let output = self
                .inner
                .head_object(
                    key,
                    version_id,
                    checksum_mode,
                    range,
                    sse_c,
                    sse_c_key,
                    sse_c_key_md5,
                )
                .await?;
            Ok(HeadObjectOutput::builder()
                .set_content_length(output.content_length())
                .set_last_modified(output.last_modified().cloned())
                .set_e_tag(output.e_tag().map(|v| v.to_string()))
                .checksum_crc64_nvme(&self.checksum)
                .build())
        }
        async fn head_object_first_part(
            &self,
            key: &str,
            version_id: Option<String>,
            checksum_mode: Option<ChecksumMode>,
            sse_c: Option<String>,
            sse_c_key: types::SseCustomerKey,
            sse_c_key_md5: Option<String>,
        ) -> anyhow::Result<HeadObjectOutput> {
            self.inner
                .head_object_first_part(
                    key,
                    version_id,
                    checksum_mode,
                    sse_c,
                    sse_c_key,
                    sse_c_key_md5,
                )
                .await
        }
        async fn get_object_parts(
            &self,
            key: &str,
            version_id: Option<String>,
            sse_c: Option<String>,
            sse_c_key: types::SseCustomerKey,
            sse_c_key_md5: Option<String>,
        ) -> anyhow::Result<Vec<aws_sdk_s3::types::ObjectPart>> {
            self.inner
                .get_object_parts(key, version_id, sse_c, sse_c_key, sse_c_key_md5)
                .await
        }
        async fn get_object_parts_attributes(
            &self,
            key: &str,
            version_id: Option<String>,
            max_parts: i32,
            sse_c: Option<String>,
            sse_c_key: types::SseCustomerKey,
            sse_c_key_md5: Option<String>,
        ) -> anyhow::Result<Vec<aws_sdk_s3::types::ObjectPart>> {
            self.inner
                .get_object_parts_attributes(
                    key,
                    version_id,
                    max_parts,
                    sse_c,
                    sse_c_key,
                    sse_c_key_md5,
                )
                .await
        }
        async fn get_object_annotation(
            &self,
            key: &str,
            version_id: Option<String>,
            annotation_name: &str,
            checksum_mode: Option<ChecksumMode>,
        ) -> anyhow::Result<aws_sdk_s3::operation::get_object_annotation::GetObjectAnnotationOutput>
        {
            self.inner
                .get_object_annotation(key, version_id, annotation_name, checksum_mode)
                .await
        }
        async fn put_object(
            &self,
            key: &str,
            source: Storage,
            source_size: u64,
            source_additional_checksum: Option<String>,
            get_object_output_first_chunk: aws_sdk_s3::operation::get_object::GetObjectOutput,
            tagging: Option<String>,
            object_checksum: Option<types::ObjectChecksum>,
            if_match: Option<String>,
            if_none_match: Option<String>,
            copy_source_if_match: Option<String>,
        ) -> anyhow::Result<aws_sdk_s3::operation::put_object::PutObjectOutput> {
            self.inner
                .put_object(
                    key,
                    source,
                    source_size,
                    source_additional_checksum,
                    get_object_output_first_chunk,
                    tagging,
                    object_checksum,
                    if_match,
                    if_none_match,
                    copy_source_if_match,
                )
                .await
        }
        async fn put_object_tagging(
            &self,
            key: &str,
            version_id: Option<String>,
            tagging: aws_sdk_s3::types::Tagging,
        ) -> anyhow::Result<aws_sdk_s3::operation::put_object_tagging::PutObjectTaggingOutput>
        {
            self.inner
                .put_object_tagging(key, version_id, tagging)
                .await
        }
        async fn delete_object(
            &self,
            key: &str,
            version_id: Option<String>,
            if_match: Option<String>,
        ) -> anyhow::Result<aws_sdk_s3::operation::delete_object::DeleteObjectOutput> {
            self.inner.delete_object(key, version_id, if_match).await
        }
        async fn delete_object_tagging(
            &self,
            key: &str,
            version_id: Option<String>,
        ) -> anyhow::Result<aws_sdk_s3::operation::delete_object_tagging::DeleteObjectTaggingOutput>
        {
            self.inner.delete_object_tagging(key, version_id).await
        }
        async fn delete_object_annotation(
            &self,
            key: &str,
            target_version_id: Option<String>,
            annotation_name: &str,
        ) -> anyhow::Result<
            aws_sdk_s3::operation::delete_object_annotation::DeleteObjectAnnotationOutput,
        > {
            self.inner
                .delete_object_annotation(key, target_version_id, annotation_name)
                .await
        }
        async fn copy_object_annotation(
            &self,
            key: &str,
            target_version_id: Option<String>,
            annotation_name: &str,
            source_annotation: aws_sdk_s3::operation::get_object_annotation::GetObjectAnnotationOutput,
        ) -> anyhow::Result<aws_sdk_s3::operation::put_object_annotation::PutObjectAnnotationOutput>
        {
            self.inner
                .copy_object_annotation(key, target_version_id, annotation_name, source_annotation)
                .await
        }
        async fn is_versioning_enabled(&self) -> anyhow::Result<bool> {
            self.inner.is_versioning_enabled().await
        }
        fn get_client(&self) -> Option<Arc<aws_sdk_s3::Client>> {
            self.inner.get_client()
        }
        fn get_stats_sender(&self) -> async_channel::Sender<types::SyncStatistics> {
            self.inner.get_stats_sender()
        }
        async fn send_stats(&self, stats: types::SyncStatistics) {
            self.inner.send_stats(stats).await
        }
        fn get_local_path(&self) -> std::path::PathBuf {
            self.inner.get_local_path()
        }
        fn get_rate_limit_bandwidth(&self) -> Option<Arc<leaky_bucket::RateLimiter>> {
            self.inner.get_rate_limit_bandwidth()
        }
        fn generate_copy_source_key(&self, key: &str, version_id: Option<String>) -> String {
            self.inner.generate_copy_source_key(key, version_id)
        }
        fn set_warning(&self) {
            self.inner.set_warning()
        }
    }

    type RecordedEvents = Arc<Mutex<Vec<(EventType, Option<String>, Option<ChecksumAlgorithm>)>>>;

    // Records the type, message and checksum algorithm of every event.
    #[derive(Clone, Default)]
    struct RecordingEventCallback {
        events: RecordedEvents,
    }

    #[async_trait]
    impl crate::types::event_callback::EventCallback for RecordingEventCallback {
        async fn on_event(&mut self, event_data: EventData) {
            self.events.lock().unwrap().push((
                event_data.event_type,
                event_data.message,
                event_data.checksum_algorithm,
            ));
        }
    }

    struct SizeMismatchTestContext {
        diff_detector: ChecksumDiffDetector,
        has_warning: Arc<AtomicBool>,
        events: RecordedEvents,
    }

    impl SizeMismatchTestContext {
        fn has_size_mismatch_warning_event(&self) -> bool {
            self.events
                .lock()
                .unwrap()
                .iter()
                .any(|(event_type, message, checksum_algorithm)| {
                    *event_type == EventType::SYNC_WARNING
                        && message.as_deref() == Some(SIZE_MISMATCH_MESSAGE)
                        && *checksum_algorithm == Some(ChecksumAlgorithm::Crc64Nvme)
                })
        }

        fn has_event(&self, expected: EventType) -> bool {
            self.events
                .lock()
                .unwrap()
                .iter()
                .any(|(event_type, _, _)| *event_type == expected)
        }
    }

    // The source is wrapped so that head_object() returns TEST_OBJECT_CHECKSUM, like an S3 source.
    // The target is local storage, and the target head_object output is given by each test.
    async fn create_size_mismatch_test_context() -> SizeMismatchTestContext {
        create_size_mismatch_test_context_with_check_option("--check-additional-checksum").await
    }

    async fn create_size_mismatch_test_context_with_check_option(
        check_option: &str,
    ) -> SizeMismatchTestContext {
        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--check-additional-checksum",
            "CRC64NVME",
            "--report-sync-status",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let mut config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        // --report-sync-status is rejected with --check-mtime-and-additional-checksum, so the
        // mtime mode of the detector is set up directly.
        if check_option == "--check-mtime-and-additional-checksum" {
            config.filter_config.check_mtime_and_additional_checksum =
                config.filter_config.check_checksum_algorithm.take();
        } else {
            assert_eq!(check_option, "--check-additional-checksum");
        }
        config.additional_checksum_algorithm = Some(ChecksumAlgorithm::Crc64Nvme);
        let callback = RecordingEventCallback::default();
        let events = callback.events.clone();
        config
            .event_manager
            .register_callback(EventType::ALL_EVENTS, callback, false);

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

        let source: Storage = Box::new(ChecksumHeadStorage {
            inner: Arc::new(source),
            checksum: TEST_OBJECT_CHECKSUM.to_string(),
        });

        SizeMismatchTestContext {
            diff_detector: ChecksumDiffDetector {
                config,
                source,
                target,
                sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
                cancellation_token: create_pipeline_cancellation_token(),
            },
            has_warning,
            events,
        }
    }

    fn build_target_head_object_output(content_length: i64) -> HeadObjectOutput {
        head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(content_length))
            .last_modified(DateTime::from_secs(1))
            .e_tag("e_tag")
            .version_id("target-version-id")
            .checksum_crc64_nvme(TEST_OBJECT_CHECKSUM)
            .build()
    }

    fn assert_size_mismatch_reported(context: &SizeMismatchTestContext) {
        assert!(
            context
                .has_warning
                .load(std::sync::atomic::Ordering::SeqCst)
        );
        assert!(context.has_size_mismatch_warning_event());
        assert!(!context.has_event(EventType::SYNC_FILTERED));

        // With --report-sync-status, a size mismatch is reported as a mismatch, like the ETag detector does.
        let report = context.diff_detector.sync_stats_report.lock().unwrap();
        assert_eq!(report.checksum_mismatch, 1);
        assert_eq!(report.checksum_matches, 0);
    }

    fn assert_checksums_match_reported(context: &SizeMismatchTestContext) {
        assert!(
            !context
                .has_warning
                .load(std::sync::atomic::Ordering::SeqCst)
        );
        assert!(!context.has_size_mismatch_warning_event());
        assert!(context.has_event(EventType::SYNC_FILTERED));

        let report = context.diff_detector.sync_stats_report.lock().unwrap();
        assert_eq!(report.checksum_mismatch, 0);
        assert_eq!(report.checksum_matches, 1);
    }

    #[tokio::test]
    async fn are_different_checksums_same_checksum_same_size() {
        init_dummy_tracing_subscriber();

        let context = create_size_mismatch_test_context().await;

        assert!(
            !context
                .diff_detector
                .are_different_checksums("6byte.dat", None, &build_target_head_object_output(6))
                .await
                .unwrap()
        );
        assert_checksums_match_reported(&context);
    }

    #[tokio::test]
    async fn are_different_checksums_same_checksum_different_size() {
        init_dummy_tracing_subscriber();

        let context = create_size_mismatch_test_context().await;

        // Different sizes always mean different content, even if the checksums match.
        assert!(
            context
                .diff_detector
                .are_different_checksums("6byte.dat", None, &build_target_head_object_output(5))
                .await
                .unwrap()
        );
        assert_size_mismatch_reported(&context);
    }

    #[tokio::test]
    async fn are_different_checksums_same_checksum_different_size_mtime_mode() {
        init_dummy_tracing_subscriber();

        // The SYNC_WARNING event must carry the algorithm from --check-mtime-and-additional-checksum.
        let context = create_size_mismatch_test_context_with_check_option(
            "--check-mtime-and-additional-checksum",
        )
        .await;

        assert!(
            context
                .diff_detector
                .are_different_checksums("6byte.dat", None, &build_target_head_object_output(5))
                .await
                .unwrap()
        );
        assert_size_mismatch_reported(&context);
    }

    #[tokio::test]
    async fn is_target_local_checksum_same_checksum_same_size() {
        init_dummy_tracing_subscriber();

        let context = create_size_mismatch_test_context().await;

        assert!(
            !context
                .diff_detector
                .is_target_local_checksum_different_from_source_s3(
                    "6byte.dat",
                    None,
                    &build_target_head_object_output(6),
                )
                .await
                .unwrap()
        );
        assert_checksums_match_reported(&context);
    }

    #[tokio::test]
    async fn is_target_local_checksum_same_checksum_different_size() {
        init_dummy_tracing_subscriber();

        let context = create_size_mismatch_test_context().await;

        // Different sizes always mean different content, even if the checksums match.
        assert!(
            context
                .diff_detector
                .is_target_local_checksum_different_from_source_s3(
                    "6byte.dat",
                    None,
                    &build_target_head_object_output(5),
                )
                .await
                .unwrap()
        );
        assert_size_mismatch_reported(&context);
    }

    #[tokio::test]
    async fn is_source_local_checksum_same_checksum_different_size_report() {
        init_dummy_tracing_subscriber();

        // The local -> S3 path computes the source checksum from the local file itself.
        let context = create_size_mismatch_test_context().await;

        assert!(
            context
                .diff_detector
                .is_source_local_checksum_different_from_target_s3(
                    "6byte.dat",
                    &build_target_head_object_output(5),
                )
                .await
                .unwrap()
        );
        assert_size_mismatch_reported(&context);
    }

    fn set_trace_subscriber() -> tracing::subscriber::DefaultGuard {
        init_dummy_tracing_subscriber();
        let scoped_subscriber = tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::try_new("s3sync=trace").unwrap())
            .with_writer(std::io::sink)
            .finish();
        tracing::subscriber::set_default(scoped_subscriber)
    }

    // The size mismatch tests below enable the log, with and without --report-sync-status, so
    // that the fields of the warning and the sync report record are evaluated.
    #[tokio::test]
    async fn are_different_checksums_same_checksum_different_size_with_tracing() {
        let _guard = set_trace_subscriber();

        let mut context = create_size_mismatch_test_context().await;
        let head_target_object_output = build_target_head_object_output(5);

        assert!(
            context
                .diff_detector
                .are_different_checksums(
                    "6byte.dat",
                    Some("source-version-id".to_string()),
                    &head_target_object_output,
                )
                .await
                .unwrap()
        );
        assert_size_mismatch_reported(&context);

        // Without --report-sync-status, the object is still different, but nothing is reported.
        context.diff_detector.config.report_sync_status = false;
        assert!(
            context
                .diff_detector
                .are_different_checksums("6byte.dat", None, &head_target_object_output)
                .await
                .unwrap()
        );
        assert_size_mismatch_reported(&context);
    }

    #[tokio::test]
    async fn is_target_local_checksum_same_checksum_different_size_with_tracing() {
        let _guard = set_trace_subscriber();

        let mut context = create_size_mismatch_test_context().await;
        let head_target_object_output = build_target_head_object_output(5);

        assert!(
            context
                .diff_detector
                .is_target_local_checksum_different_from_source_s3(
                    "6byte.dat",
                    Some("source-version-id".to_string()),
                    &head_target_object_output,
                )
                .await
                .unwrap()
        );
        assert_size_mismatch_reported(&context);

        // Without --report-sync-status, the object is still different, but nothing is reported.
        context.diff_detector.config.report_sync_status = false;
        assert!(
            context
                .diff_detector
                .is_target_local_checksum_different_from_source_s3(
                    "6byte.dat",
                    None,
                    &head_target_object_output,
                )
                .await
                .unwrap()
        );
        assert_size_mismatch_reported(&context);
    }

    #[tokio::test]
    async fn is_source_local_checksum_same_checksum_different_size_report_with_tracing() {
        let _guard = set_trace_subscriber();

        let context = create_size_mismatch_test_context().await;

        assert!(
            context
                .diff_detector
                .is_source_local_checksum_different_from_target_s3(
                    "6byte.dat",
                    &build_target_head_object_output(5),
                )
                .await
                .unwrap()
        );
        assert_size_mismatch_reported(&context);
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
