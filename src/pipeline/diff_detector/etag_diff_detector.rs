use crate::types::datetime::to_rfc3339_millis;
use async_trait::async_trait;
use aws_sdk_s3::operation::head_object::HeadObjectOutput;
use aws_sdk_s3::types::ServerSideEncryption;
use std::sync::{Arc, Mutex};
use tracing::{debug, error, info, warn};

use crate::Config;
use crate::pipeline::diff_detector::{DiffDetectionStrategy, DiffDetector};
use crate::storage::Storage;
use crate::storage::e_tag_verify::{
    generate_e_tag_hash_from_path, generate_e_tag_hash_from_path_for_check, normalize_e_tag,
};
use crate::storage::local::fs_util;
use crate::types::SyncStatistics::SyncWarning;
use crate::types::event_callback::{EventData, EventType};
use crate::types::token::PipelineCancellationToken;
use crate::types::{
    S3syncObject, SYNC_REPORT_ETAG_TYPE, SYNC_REPORT_RECORD_NAME, SYNC_STATUS_MATCHES,
    SYNC_STATUS_MISMATCH, SYNC_STATUS_UNKNOWN, SyncStatsReport,
};

const FILTER_NAME: &str = "ETagDiffDetector";
const SIZE_MISMATCH_MESSAGE: &str =
    "ETags are same but sizes are different. The object will be synced.";

pub struct ETagDiffDetector {
    config: Config,
    source: Storage,
    target: Storage,
    sync_stats_report: Arc<Mutex<SyncStatsReport>>,
    cancellation_token: PipelineCancellationToken,
}

#[async_trait]
impl DiffDetectionStrategy for ETagDiffDetector {
    async fn is_different(
        &self,
        source_object: &S3syncObject,
        target_object: &HeadObjectOutput,
    ) -> anyhow::Result<bool> {
        let key = source_object.key();
        if !self.source.is_local_storage() && !self.target.is_local_storage() {
            self.are_different_e_tags(key, source_object, target_object)
                .await
        } else if self.source.is_local_storage() && !self.target.is_local_storage() {
            Ok(self
                .is_source_local_e_tag_different_from_target_s3(key, target_object)
                .await?)
        } else if !self.source.is_local_storage() && self.target.is_local_storage() {
            Ok(self
                .is_target_local_e_tag_different_from_source_s3(key, source_object)
                .await?)
        } else {
            error!("Both source and target are local storage. This is not supported.");
            Ok(false)
        }
    }
}

impl ETagDiffDetector {
    pub fn boxed_new(
        config: Config,
        source: Storage,
        target: Storage,
        sync_stats_report: Arc<Mutex<SyncStatsReport>>,
        cancellation_token: PipelineCancellationToken,
    ) -> DiffDetector {
        Box::new(ETagDiffDetector {
            config,
            source,
            target,
            sync_stats_report,
            cancellation_token,
        })
    }

    // With --check-mtime-and-etag, the modification time is checked first and the ETag only
    // when the source is newer. If the ETag cannot be compared (e.g. SSE-KMS), fall back to the
    // modification time so that a newer source is not skipped forever.
    fn is_source_newer_in_mtime_mode(
        &self,
        source_last_modified: &aws_sdk_s3::primitives::DateTime,
        target_last_modified: Option<&aws_sdk_s3::primitives::DateTime>,
    ) -> bool {
        if !self.config.filter_config.check_mtime_and_etag {
            return false;
        }

        match target_last_modified {
            // GetObjectOutput doesn't have nanos
            Some(target_last_modified) => target_last_modified.secs() < source_last_modified.secs(),
            None => false,
        }
    }

    async fn are_different_e_tags(
        &self,
        key: &str,
        source_object: &S3syncObject,
        head_target_object_output: &HeadObjectOutput,
    ) -> anyhow::Result<bool> {
        let source_e_tag = normalize_e_tag(&Some(source_object.e_tag().unwrap().to_string()));
        let target_e_tag = normalize_e_tag(&Some(
            head_target_object_output.e_tag.clone().unwrap().to_string(),
        ));

        let source_last_modified = to_rfc3339_millis(source_object.last_modified());
        let target_last_modified = head_target_object_output
            .last_modified()
            .map(to_rfc3339_millis)
            .unwrap_or_default();

        if let Some(sse) = head_target_object_output.server_side_encryption() {
            if sse != &ServerSideEncryption::Aes256 {
                let sync_by_mtime = self.is_source_newer_in_mtime_mode(
                    source_object.last_modified(),
                    head_target_object_output.last_modified(),
                );
                let message = if sync_by_mtime {
                    "ETag cannot be compared. Only ServerSideEncryption::Aes256 is supported. The source is newer, so the object will be synced."
                } else {
                    "Object filtered. Only ServerSideEncryption::Aes256 is supported."
                };
                self.target
                    .send_stats(SyncWarning {
                        key: key.to_string(),
                    })
                    .await;
                self.target.set_warning();

                let mut event_data = EventData::new(EventType::SYNC_WARNING);
                event_data.key = Some(key.to_string());
                // skipcq: RS-W1070
                event_data.source_version_id = source_object.version_id().map(|v| v.to_string());
                // skipcq: RS-W1070
                event_data.target_version_id = head_target_object_output
                    .version_id()
                    .map(|v| v.to_string());
                // skipcq: RS-W1070
                event_data.source_etag = source_e_tag.clone();
                // skipcq: RS-W1070
                event_data.target_etag = target_e_tag.clone();
                event_data.source_last_modified = Some(*source_object.last_modified());
                event_data.target_last_modified = head_target_object_output.last_modified;
                event_data.source_size = Some(source_object.size() as u64);
                event_data.target_size =
                    head_target_object_output.content_length().map(|v| v as u64);
                event_data.message = Some(message.to_string());
                self.config.event_manager.trigger_event(event_data).await;

                warn!(
                    name = FILTER_NAME,
                    source_e_tag = source_e_tag,
                    target_e_tag = target_e_tag,
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = source_object.size(),
                    target_size = head_target_object_output.content_length().unwrap(),
                    key = key,
                    "{}",
                    message
                );

                if self.config.report_sync_status {
                    info!(
                        name = SYNC_REPORT_RECORD_NAME,
                        type = SYNC_REPORT_ETAG_TYPE,
                        status = SYNC_STATUS_UNKNOWN,
                        key = key,
                        source_version_id = source_object.version_id().unwrap_or_default(),
                        target_version_id = head_target_object_output
                            .version_id
                            .as_ref()
                            .unwrap_or(&"".to_string()),
                        source_e_tag = source_e_tag,
                        target_e_tag = target_e_tag,
                        source_last_modified = source_last_modified,
                        target_last_modified = target_last_modified,
                        source_size = source_object.size(),
                        target_size = head_target_object_output.content_length().unwrap(),
                        "Unknown. Only ServerSideEncryption::Aes256 is supported."
                    );

                    self.sync_stats_report
                        .lock()
                        .unwrap()
                        .increment_etag_unknown();
                }

                return Ok(sync_by_mtime);
            }
        }

        if source_e_tag == target_e_tag {
            if source_object.size() != head_target_object_output.content_length().unwrap() {
                // Different sizes always mean different content, even if the ETags match.
                let mut event_data = EventData::new(EventType::SYNC_WARNING);
                event_data.key = Some(key.to_string());
                // skipcq: RS-W1070
                event_data.source_version_id = source_object.version_id().map(|v| v.to_string());
                // skipcq: RS-W1070
                event_data.target_version_id = head_target_object_output
                    .version_id()
                    .map(|v| v.to_string());
                // skipcq: RS-W1070
                event_data.source_etag = source_e_tag.clone();
                // skipcq: RS-W1070
                event_data.target_etag = target_e_tag.clone();
                event_data.source_last_modified = Some(*source_object.last_modified());
                event_data.target_last_modified = head_target_object_output.last_modified;
                event_data.source_size = Some(source_object.size() as u64);
                event_data.target_size =
                    head_target_object_output.content_length().map(|v| v as u64);
                event_data.message = Some(SIZE_MISMATCH_MESSAGE.to_string());
                self.config.event_manager.trigger_event(event_data).await;

                warn!(
                    name = FILTER_NAME,
                    source_e_tag = source_e_tag,
                    target_e_tag = target_e_tag,
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = source_object.size(),
                    target_size = head_target_object_output.content_length().unwrap(),
                    key = key,
                    "{}",
                    SIZE_MISMATCH_MESSAGE
                );

                self.target
                    .send_stats(SyncWarning {
                        key: key.to_string(),
                    })
                    .await;
                self.target.set_warning();

                if self.config.report_sync_status {
                    info!(
                        name = SYNC_REPORT_RECORD_NAME,
                        type = SYNC_REPORT_ETAG_TYPE,
                        status = SYNC_STATUS_MISMATCH,
                        key = key,
                        source_version_id = source_object.version_id().unwrap_or_default(),
                        target_version_id = head_target_object_output
                            .version_id
                            .as_ref()
                            .unwrap_or(&"".to_string()),
                        source_e_tag = source_e_tag,
                        target_e_tag = target_e_tag,
                        source_last_modified = source_last_modified,
                        target_last_modified = target_last_modified,
                        source_size = source_object.size(),
                        target_size = head_target_object_output.content_length().unwrap(),
                        "{}",
                        SIZE_MISMATCH_MESSAGE
                    );

                    self.sync_stats_report
                        .lock()
                        .unwrap()
                        .increment_etag_mismatch();
                }

                return Ok(true);
            }

            debug!(
                name = FILTER_NAME,
                source_e_tag = source_e_tag,
                target_e_tag = target_e_tag,
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = source_object.size(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                "Object filtered. ETags are same."
            );

            let mut event_data = EventData::new(EventType::SYNC_FILTERED);
            event_data.key = Some(key.to_string());
            // skipcq: RS-W1070
            event_data.source_version_id = source_object.version_id().map(|v| v.to_string());
            // skipcq: RS-W1070
            event_data.target_version_id = head_target_object_output
                .version_id()
                .map(|v| v.to_string());
            // skipcq: RS-W1070
            event_data.source_etag = source_e_tag.clone();
            // skipcq: RS-W1070
            event_data.target_etag = target_e_tag.clone();
            event_data.source_last_modified = Some(*source_object.last_modified());
            event_data.target_last_modified = head_target_object_output.last_modified;
            event_data.source_size = Some(source_object.size() as u64);
            event_data.target_size = head_target_object_output.content_length().map(|v| v as u64);
            event_data.message = Some("Object filtered. ETags are same.".to_string());
            self.config.event_manager.trigger_event(event_data).await;

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_ETAG_TYPE,
                    status = SYNC_STATUS_MATCHES,
                    key = key,
                    source_version_id = source_object.version_id().unwrap_or_default(),
                    target_version_id = head_target_object_output
                        .version_id
                        .as_ref()
                        .unwrap_or(&"".to_string()),
                    source_e_tag = source_e_tag,
                    target_e_tag = target_e_tag,
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = source_object.size(),
                    target_size = head_target_object_output.content_length().unwrap(),
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_etag_matches();
            }

            return Ok(false);
        } else {
            let head_source_object_output = self
                .source
                .head_object(
                    key,
                    None,
                    None,
                    None,
                    self.config.source_sse_c.clone(),
                    self.config.source_sse_c_key.clone(),
                    self.config.source_sse_c_key_md5.clone(),
                )
                .await?;

            if let Some(sse) = head_source_object_output.server_side_encryption() {
                if sse != &ServerSideEncryption::Aes256 {
                    let sync_by_mtime = self.is_source_newer_in_mtime_mode(
                        source_object.last_modified(),
                        head_target_object_output.last_modified(),
                    );
                    let message = if sync_by_mtime {
                        "ETag cannot be compared. Only ServerSideEncryption::Aes256 is supported. The source is newer, so the object will be synced."
                    } else {
                        "Object filtered. Only ServerSideEncryption::Aes256 is supported."
                    };
                    self.target
                        .send_stats(SyncWarning {
                            key: key.to_string(),
                        })
                        .await;
                    self.target.set_warning();

                    let mut event_data = EventData::new(EventType::SYNC_WARNING);
                    event_data.key = Some(key.to_string());
                    // skipcq: RS-W1070
                    event_data.source_version_id =
                        source_object.version_id().map(|v| v.to_string());
                    // skipcq: RS-W1070
                    event_data.target_version_id = head_target_object_output
                        .version_id()
                        .map(|v| v.to_string());
                    // skipcq: RS-W1070
                    event_data.source_etag = source_e_tag.clone();
                    // skipcq: RS-W1070
                    event_data.target_etag = target_e_tag.clone();
                    event_data.source_last_modified = Some(*source_object.last_modified());
                    event_data.target_last_modified = head_target_object_output.last_modified;
                    event_data.source_size = Some(source_object.size() as u64);
                    event_data.target_size =
                        head_target_object_output.content_length().map(|v| v as u64);
                    event_data.message = Some(message.to_string());
                    self.config.event_manager.trigger_event(event_data).await;

                    warn!(
                        name = FILTER_NAME,
                        source_e_tag = source_e_tag,
                        target_e_tag = target_e_tag,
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
                        type = SYNC_REPORT_ETAG_TYPE,
                            status = SYNC_STATUS_UNKNOWN,
                            key = key,
                            source_version_id = source_object.version_id().unwrap_or_default(),
                            target_version_id = head_target_object_output
                                .version_id
                                .as_ref()
                                .unwrap_or(&"".to_string()),
                            source_e_tag = source_e_tag,
                            target_e_tag = target_e_tag,
                            source_last_modified = source_last_modified,
                            target_last_modified = target_last_modified,
                            source_size = head_source_object_output.content_length().unwrap(),
                            target_size = head_target_object_output.content_length().unwrap(),
                            "Unknown. Only ServerSideEncryption::Aes256 is supported."
                        );

                        self.sync_stats_report
                            .lock()
                            .unwrap()
                            .increment_etag_unknown();
                    }

                    return Ok(sync_by_mtime);
                }
            }

            debug!(
                name = FILTER_NAME,
                source_e_tag = source_e_tag,
                target_e_tag = target_e_tag,
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = source_object.size(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                "ETags are different."
            );

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_ETAG_TYPE,
                    status = SYNC_STATUS_MISMATCH,
                    key = key,
                    source_version_id = source_object.version_id().unwrap_or_default(),
                    target_version_id = head_target_object_output
                        .version_id
                        .as_ref()
                        .unwrap_or(&"".to_string()),
                    source_e_tag = source_e_tag,
                    target_e_tag = target_e_tag,
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = source_object.size(),
                    target_size = head_target_object_output.content_length().unwrap(),
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_etag_mismatch();
                self.target.set_warning();
            }
        }

        Ok(true)
    }

    async fn is_source_local_e_tag_different_from_target_s3(
        &self,
        key: &str,
        head_target_object_output: &HeadObjectOutput,
    ) -> anyhow::Result<bool> {
        let source_e_tag = if self.source.is_local_storage() {
            let mut local_path = self.source.get_local_path();
            local_path.push(key);

            if self.config.transfer_config.auto_chunksize {
                match self
                    .target
                    .get_object_parts(
                        key,
                        None,
                        self.config.target_sse_c.clone(),
                        self.config.target_sse_c_key.clone(),
                        self.config.target_sse_c_key_md5.clone(),
                    )
                    .await
                {
                    Ok(object_parts) => {
                        generate_e_tag_hash_from_path_for_check(
                            &local_path,
                            &head_target_object_output.e_tag().map(|e| e.to_string()),
                            object_parts
                                .iter()
                                .map(|part| part.size().unwrap())
                                .collect(),
                            self.config.transfer_config.multipart_chunksize as usize,
                            self.config.transfer_config.multipart_threshold as usize,
                            self.cancellation_token.clone(),
                        )
                        .await?
                    }
                    Err(error) => {
                        return Err(error);
                    }
                }
            } else {
                generate_e_tag_hash_from_path(
                    &local_path,
                    self.config.transfer_config.multipart_chunksize as usize,
                    self.config.transfer_config.multipart_threshold as usize,
                    self.cancellation_token.clone(),
                )
                .await?
            }
        } else {
            panic!("source is not local storage.")
        };

        let source_e_tag = normalize_e_tag(&Some(source_e_tag));
        let target_e_tag = normalize_e_tag(&Some(
            head_target_object_output.e_tag().unwrap().to_string(),
        ));

        let head_source_object_output = self
            .source
            .head_object(
                key,
                None,
                None,
                None,
                self.config.source_sse_c.clone(),
                self.config.source_sse_c_key.clone(),
                self.config.source_sse_c_key_md5.clone(),
            )
            .await?;

        let source_last_modified = head_source_object_output
            .last_modified()
            .map(to_rfc3339_millis)
            .unwrap_or_default();
        let target_last_modified = head_target_object_output
            .last_modified()
            .map(to_rfc3339_millis)
            .unwrap_or_default();

        if let Some(sse) = head_target_object_output.server_side_encryption() {
            if sse != &ServerSideEncryption::Aes256 {
                // The source cannot be shown to be newer without its last modified time.
                let sync_by_mtime =
                    head_source_object_output
                        .last_modified()
                        .is_some_and(|source_last_modified| {
                            self.is_source_newer_in_mtime_mode(
                                source_last_modified,
                                head_target_object_output.last_modified(),
                            )
                        });
                let message = if sync_by_mtime {
                    "ETag cannot be compared. Only ServerSideEncryption::Aes256 is supported. The source is newer, so the object will be synced."
                } else {
                    "Object filtered. Only ServerSideEncryption::Aes256 is supported."
                };
                self.target
                    .send_stats(SyncWarning {
                        key: key.to_string(),
                    })
                    .await;
                self.target.set_warning();

                let mut event_data = EventData::new(EventType::SYNC_WARNING);
                event_data.key = Some(key.to_string());
                event_data.source_version_id = None;
                // skipcq: RS-W1070
                event_data.target_version_id = head_target_object_output
                    .version_id()
                    .map(|v| v.to_string());
                // skipcq: RS-W1070
                event_data.source_etag = source_e_tag.clone();
                // skipcq: RS-W1070
                event_data.target_etag = target_e_tag.clone();
                event_data.source_last_modified =
                    head_source_object_output.last_modified().copied();
                event_data.target_last_modified = head_target_object_output.last_modified;
                event_data.source_size =
                    head_source_object_output.content_length().map(|v| v as u64);
                event_data.target_size =
                    head_target_object_output.content_length().map(|v| v as u64);
                event_data.message = Some(message.to_string());
                self.config.event_manager.trigger_event(event_data).await;

                warn!(
                    name = FILTER_NAME,
                    source_e_tag = source_e_tag,
                    target_e_tag = target_e_tag,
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
                        type = SYNC_REPORT_ETAG_TYPE,
                        status = SYNC_STATUS_UNKNOWN,
                        key = key,
                        source_version_id = "",
                        target_version_id = head_target_object_output
                            .version_id
                            .as_ref()
                            .unwrap_or(&"".to_string()),
                        source_e_tag = source_e_tag,
                        target_e_tag = target_e_tag,
                        source_last_modified = source_last_modified,
                        target_last_modified = target_last_modified,
                        source_size = head_source_object_output.content_length().unwrap(),
                        target_size = head_target_object_output.content_length().unwrap(),
                        "Unknown. Only ServerSideEncryption::Aes256 is supported."
                    );

                    self.sync_stats_report
                        .lock()
                        .unwrap()
                        .increment_etag_unknown();
                }

                return Ok(sync_by_mtime);
            }
        }

        if source_e_tag == target_e_tag {
            if head_source_object_output.content_length().unwrap()
                != head_target_object_output.content_length().unwrap()
            {
                // Different sizes always mean different content, even if the ETags match.
                let mut event_data = EventData::new(EventType::SYNC_WARNING);
                event_data.key = Some(key.to_string());
                event_data.source_version_id = None;
                // skipcq: RS-W1070
                event_data.target_version_id = head_target_object_output
                    .version_id()
                    .map(|v| v.to_string());
                // skipcq: RS-W1070
                event_data.source_etag = source_e_tag.clone();
                // skipcq: RS-W1070
                event_data.target_etag = target_e_tag.clone();
                event_data.source_last_modified =
                    head_source_object_output.last_modified().copied();
                event_data.target_last_modified = head_target_object_output.last_modified;
                event_data.source_size =
                    head_source_object_output.content_length().map(|v| v as u64);
                event_data.target_size =
                    head_target_object_output.content_length().map(|v| v as u64);
                event_data.message = Some(SIZE_MISMATCH_MESSAGE.to_string());
                self.config.event_manager.trigger_event(event_data).await;

                warn!(
                    name = FILTER_NAME,
                    source_e_tag = source_e_tag,
                    target_e_tag = target_e_tag,
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = head_source_object_output.content_length().unwrap(),
                    target_size = head_target_object_output.content_length().unwrap(),
                    key = key,
                    "{}",
                    SIZE_MISMATCH_MESSAGE
                );

                self.target
                    .send_stats(SyncWarning {
                        key: key.to_string(),
                    })
                    .await;
                self.target.set_warning();

                if self.config.report_sync_status {
                    info!(
                        name = SYNC_REPORT_RECORD_NAME,
                        type = SYNC_REPORT_ETAG_TYPE,
                        status = SYNC_STATUS_MISMATCH,
                        key = key,
                        source_version_id = "",
                        target_version_id = head_target_object_output
                            .version_id
                            .as_ref()
                            .unwrap_or(&"".to_string()),
                        source_e_tag = source_e_tag,
                        target_e_tag = target_e_tag,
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
                        .increment_etag_mismatch();
                }

                return Ok(true);
            }

            debug!(
                name = FILTER_NAME,
                source_e_tag = source_e_tag,
                target_e_tag = target_e_tag,
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = head_source_object_output.content_length().unwrap(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                "Object filtered. ETags are same."
            );

            let mut event_data = EventData::new(EventType::SYNC_FILTERED);
            event_data.key = Some(key.to_string());
            event_data.source_version_id = None;
            // skipcq: RS-W1070
            event_data.target_version_id = head_target_object_output
                .version_id()
                .map(|v| v.to_string());
            // skipcq: RS-W1070
            event_data.source_etag = source_e_tag.clone();
            // skipcq: RS-W1070
            event_data.target_etag = target_e_tag.clone();
            event_data.source_last_modified = head_source_object_output.last_modified().copied();
            event_data.target_last_modified = head_target_object_output.last_modified;
            event_data.source_size = head_source_object_output.content_length().map(|v| v as u64);
            event_data.target_size = head_target_object_output.content_length().map(|v| v as u64);
            event_data.message = Some("Object filtered. ETags are same.".to_string());
            self.config.event_manager.trigger_event(event_data).await;

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_ETAG_TYPE,
                    status = SYNC_STATUS_MATCHES,
                    key = key,
                    source_version_id = "",
                    target_version_id = head_target_object_output
                        .version_id
                        .as_ref()
                        .unwrap_or(&"".to_string()),
                    source_e_tag = source_e_tag,
                    target_e_tag = target_e_tag,
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = head_source_object_output.content_length().unwrap(),
                    target_size = head_target_object_output.content_length().unwrap(),
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_etag_matches();
            }
            return Ok(false);
        } else {
            debug!(
                name = FILTER_NAME,
                source_e_tag = source_e_tag,
                target_e_tag = target_e_tag,
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = head_source_object_output.content_length().unwrap(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                "ETags are different."
            );

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_ETAG_TYPE,
                    status = SYNC_STATUS_MISMATCH,
                    key = key,
                    source_version_id = "",
                    target_version_id = head_target_object_output
                        .version_id
                        .as_ref()
                        .unwrap_or(&"".to_string()),
                    source_e_tag = source_e_tag,
                    target_e_tag = target_e_tag,
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = head_source_object_output.content_length().unwrap(),
                    target_size = head_target_object_output.content_length().unwrap(),
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_etag_mismatch();
                self.target.set_warning();
            }
        }

        Ok(true)
    }

    async fn is_target_local_e_tag_different_from_source_s3(
        &self,
        key: &str,
        source_object: &S3syncObject,
    ) -> anyhow::Result<bool> {
        let source_e_tag = source_object.e_tag();
        let target_e_tag = if self.target.is_local_storage() {
            let local_path = fs_util::key_to_file_path(self.target.get_local_path(), key);

            if self.config.transfer_config.auto_chunksize {
                match self
                    .source
                    .get_object_parts(
                        key,
                        None,
                        self.config.source_sse_c.clone(),
                        self.config.source_sse_c_key.clone(),
                        self.config.source_sse_c_key_md5.clone(),
                    )
                    .await
                {
                    Ok(object_parts) => {
                        generate_e_tag_hash_from_path_for_check(
                            &local_path,
                            &source_e_tag.map(|e| e.to_string()),
                            object_parts
                                .iter()
                                .map(|part| part.size().unwrap())
                                .collect(),
                            self.config.transfer_config.multipart_chunksize as usize,
                            self.config.transfer_config.multipart_threshold as usize,
                            self.cancellation_token.clone(),
                        )
                        .await?
                    }
                    Err(error) => {
                        return Err(error);
                    }
                }
            } else {
                generate_e_tag_hash_from_path(
                    &local_path,
                    self.config.transfer_config.multipart_chunksize as usize,
                    self.config.transfer_config.multipart_threshold as usize,
                    self.cancellation_token.clone(),
                )
                .await?
            }
        } else {
            panic!("target is not local storage.")
        };

        let source_e_tag = normalize_e_tag(&Some(source_e_tag.unwrap().to_string()));
        let target_e_tag = normalize_e_tag(&Some(target_e_tag));

        let head_target_object_output = self
            .target
            .head_object(
                key,
                None,
                None,
                None,
                self.config.target_sse_c.clone(),
                self.config.target_sse_c_key.clone(),
                self.config.target_sse_c_key_md5.clone(),
            )
            .await?;

        let source_last_modified = to_rfc3339_millis(source_object.last_modified());
        let target_last_modified = head_target_object_output
            .last_modified()
            .map(to_rfc3339_millis)
            .unwrap_or_default();

        if source_e_tag == target_e_tag {
            if source_object.size() != head_target_object_output.content_length().unwrap() {
                // Different sizes always mean different content, even if the ETags match.
                let mut event_data = EventData::new(EventType::SYNC_WARNING);
                event_data.key = Some(key.to_string());
                // skipcq: RS-W1070
                event_data.source_version_id = source_object.version_id().map(|v| v.to_string());
                event_data.target_version_id = None;
                // skipcq: RS-W1070
                event_data.source_etag = source_e_tag.clone();
                // skipcq: RS-W1070
                event_data.target_etag = target_e_tag.clone();
                event_data.source_last_modified = Some(*source_object.last_modified());
                event_data.target_last_modified = head_target_object_output.last_modified;
                event_data.source_size = Some(source_object.size() as u64);
                event_data.target_size =
                    head_target_object_output.content_length().map(|v| v as u64);
                event_data.message = Some(SIZE_MISMATCH_MESSAGE.to_string());
                self.config.event_manager.trigger_event(event_data).await;

                warn!(
                    name = FILTER_NAME,
                    source_e_tag = source_e_tag,
                    target_e_tag = target_e_tag,
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = source_object.size(),
                    target_size = head_target_object_output.content_length().unwrap(),
                    key = key,
                    "{}",
                    SIZE_MISMATCH_MESSAGE
                );

                self.target
                    .send_stats(SyncWarning {
                        key: key.to_string(),
                    })
                    .await;
                self.target.set_warning();

                if self.config.report_sync_status {
                    info!(
                        name = SYNC_REPORT_RECORD_NAME,
                        type = SYNC_REPORT_ETAG_TYPE,
                        status = SYNC_STATUS_MISMATCH,
                        key = key,
                        source_version_id = source_object.version_id().unwrap_or_default(),
                        target_version_id = "",
                        source_e_tag = source_e_tag,
                        target_e_tag = target_e_tag,
                        source_last_modified = source_last_modified,
                        target_last_modified = target_last_modified,
                        source_size = source_object.size(),
                        target_size = head_target_object_output.content_length().unwrap(),
                        "{}",
                        SIZE_MISMATCH_MESSAGE
                    );

                    self.sync_stats_report
                        .lock()
                        .unwrap()
                        .increment_etag_mismatch();
                }

                return Ok(true);
            }

            debug!(
                name = FILTER_NAME,
                source_e_tag = source_e_tag,
                target_e_tag = target_e_tag,
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = source_object.size(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                "Object filtered. ETags are same."
            );

            let mut event_data = EventData::new(EventType::SYNC_FILTERED);
            event_data.key = Some(key.to_string());
            // skipcq: RS-W1070
            event_data.source_version_id = source_object.version_id().map(|v| v.to_string());
            event_data.target_version_id = None;
            // skipcq: RS-W1070
            event_data.source_etag = source_e_tag.clone();
            // skipcq: RS-W1070
            event_data.target_etag = target_e_tag.clone();
            event_data.source_last_modified = Some(*source_object.last_modified());
            event_data.target_last_modified = head_target_object_output.last_modified;
            event_data.source_size = Some(source_object.size() as u64);
            event_data.target_size = head_target_object_output.content_length().map(|v| v as u64);
            event_data.message = Some("Object filtered. ETags are same.".to_string());
            self.config.event_manager.trigger_event(event_data).await;

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_ETAG_TYPE,
                    status = SYNC_STATUS_MATCHES,
                    key = key,
                    source_version_id = source_object.version_id().unwrap_or_default(),
                    target_version_id = "",
                    source_e_tag = source_e_tag,
                    target_e_tag = target_e_tag,
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = source_object.size(),
                    target_size = head_target_object_output.content_length().unwrap(),
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_etag_matches();
            }

            return Ok(false);
        } else {
            let head_source_object_output = self
                .source
                .head_object(
                    key,
                    None,
                    None,
                    None,
                    self.config.source_sse_c.clone(),
                    self.config.source_sse_c_key.clone(),
                    self.config.source_sse_c_key_md5.clone(),
                )
                .await?;

            if let Some(sse) = head_source_object_output.server_side_encryption() {
                if sse != &ServerSideEncryption::Aes256 {
                    let sync_by_mtime = self.is_source_newer_in_mtime_mode(
                        source_object.last_modified(),
                        head_target_object_output.last_modified(),
                    );
                    let message = if sync_by_mtime {
                        "ETag cannot be compared. Only ServerSideEncryption::Aes256 is supported. The source is newer, so the object will be synced."
                    } else {
                        "Object filtered. Only ServerSideEncryption::Aes256 is supported."
                    };
                    self.target
                        .send_stats(SyncWarning {
                            key: key.to_string(),
                        })
                        .await;
                    self.target.set_warning();

                    let mut event_data = EventData::new(EventType::SYNC_WARNING);
                    event_data.key = Some(key.to_string());
                    // skipcq: RS-W1070
                    event_data.source_version_id =
                        source_object.version_id().map(|v| v.to_string());
                    event_data.target_version_id = None;
                    // skipcq: RS-W1070
                    event_data.source_etag = source_e_tag.clone();
                    // skipcq: RS-W1070
                    event_data.target_etag = target_e_tag.clone();
                    event_data.source_last_modified = Some(*source_object.last_modified());
                    event_data.target_last_modified = head_target_object_output.last_modified;
                    event_data.source_size = Some(source_object.size() as u64);
                    event_data.target_size =
                        head_target_object_output.content_length().map(|v| v as u64);
                    event_data.message = Some(message.to_string());
                    self.config.event_manager.trigger_event(event_data).await;

                    warn!(
                        name = FILTER_NAME,
                        source_e_tag = source_e_tag,
                        target_e_tag = target_e_tag,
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
                            type = SYNC_REPORT_ETAG_TYPE,
                            status = SYNC_STATUS_UNKNOWN,
                            key = key,
                            source_version_id = source_object.version_id().unwrap_or_default(),
                            target_version_id = "",
                            source_e_tag = source_e_tag,
                            target_e_tag = target_e_tag,
                            source_last_modified = source_last_modified,
                            target_last_modified = target_last_modified,
                            source_size = head_source_object_output.content_length().unwrap(),
                            target_size = head_target_object_output.content_length().unwrap(),
                            "Unknown. Only ServerSideEncryption::Aes256 is supported."
                        );

                        self.sync_stats_report
                            .lock()
                            .unwrap()
                            .increment_etag_unknown();
                    }

                    return Ok(sync_by_mtime);
                }
            }

            debug!(
                name = FILTER_NAME,
                source_e_tag = source_e_tag,
                target_e_tag = target_e_tag,
                source_last_modified = source_last_modified,
                target_last_modified = target_last_modified,
                source_size = source_object.size(),
                target_size = head_target_object_output.content_length().unwrap(),
                key = key,
                "ETags are different."
            );

            if self.config.report_sync_status {
                info!(
                    name = SYNC_REPORT_RECORD_NAME,
                    type = SYNC_REPORT_ETAG_TYPE,
                    status = SYNC_STATUS_MISMATCH,
                    key = key,
                    source_version_id = source_object.version_id().unwrap_or_default(),
                    target_version_id = head_target_object_output
                        .version_id
                        .as_ref()
                        .unwrap_or(&"".to_string()),
                    source_e_tag = source_e_tag,
                    target_e_tag = target_e_tag,
                    source_last_modified = source_last_modified,
                    target_last_modified = target_last_modified,
                    source_size = source_object.size(),
                    target_size = head_target_object_output.content_length().unwrap(),
                );

                self.sync_stats_report
                    .lock()
                    .unwrap()
                    .increment_etag_mismatch();
                self.target.set_warning();
            }
        }

        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use crate::config::args::parse_from_args;
    use crate::pipeline::storage_factory::create_storage_pair;
    use crate::storage::StoragePair;
    use crate::types::token::create_pipeline_cancellation_token;
    use aws_sdk_s3::operation::head_object;
    use aws_sdk_s3::primitives::DateTime;
    use aws_sdk_s3::types::Object;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tracing_subscriber::EnvFilter;

    use super::*;
    use crate::types::SyncStatistics;

    const TEST_OBJECT_ETAG: &str = "e10adc3949ba59abbe56e057f20f883e";

    #[tokio::test]
    async fn check_both_s3_e_tags_same() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "s3://dummy-source-bucket/dir1/",
            "s3://dummy-target-bucket/dir1/",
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

        let diff_detector = ETagDiffDetector::boxed_new(
            config.clone(),
            dyn_clone::clone_box(&*(source)),
            dyn_clone::clone_box(&*(target)),
            Arc::new(Mutex::new(SyncStatsReport::default())),
            create_pipeline_cancellation_token(),
        );

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(1))
            .e_tag("e_tag")
            .build();
        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(1))
                .e_tag("e_tag")
                .build(),
        );
        assert!(
            !diff_detector
                .is_different(&source_object, &head_object_output)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn check_both_s3_e_tags_same_but_size_different_is_different() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "s3://dummy-source-bucket/dir1/",
            "s3://dummy-target-bucket/dir1/",
        ];
        let (mut diff_detector, has_warning, stats_receiver) = create_diff_detector(args).await;
        let events = record_events_and_report(&mut diff_detector);

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(1))
            .e_tag("e_tag")
            .build();
        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(5)
                .last_modified(DateTime::from_secs(1))
                .e_tag("e_tag")
                .build(),
        );
        // Different sizes always mean different content, even if the ETags match.
        assert!(
            diff_detector
                .is_different(&source_object, &head_object_output)
                .await
                .unwrap()
        );
        assert!(has_warning.load(Ordering::SeqCst));
        assert!(has_sync_warning(&stats_receiver));
        assert_size_mismatch_reported(&diff_detector, &events);
    }

    #[tokio::test]
    async fn check_both_s3_not_aes256() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "s3://dummy-source-bucket/dir1/",
            "s3://dummy-target-bucket/dir1/",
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

        let diff_detector = ETagDiffDetector::boxed_new(
            config.clone(),
            dyn_clone::clone_box(&*(source)),
            dyn_clone::clone_box(&*(target)),
            Arc::new(Mutex::new(SyncStatsReport::default())),
            create_pipeline_cancellation_token(),
        );

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(1))
            .e_tag("e_tag")
            .server_side_encryption(ServerSideEncryption::AwsKms)
            .build();
        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(1))
                .e_tag("different_e_tag")
                .build(),
        );
        assert!(
            !diff_detector
                .is_different(&source_object, &head_object_output,)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn check_target_s3_e_tags_same() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "./test_data/source/dir1/",
            "s3://dummy-target-bucket/dir1/",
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

        let diff_detector = ETagDiffDetector::boxed_new(
            config.clone(),
            dyn_clone::clone_box(&*(source)),
            dyn_clone::clone_box(&*(target)),
            Arc::new(Mutex::new(SyncStatsReport::default())),
            create_pipeline_cancellation_token(),
        );

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(1))
            .e_tag(TEST_OBJECT_ETAG)
            .build();
        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(1))
                .e_tag("e_tag")
                .build(),
        );
        assert!(
            !diff_detector
                .is_different(&source_object, &head_object_output,)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn check_target_s3_e_tags_same_different_size_is_different() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "./test_data/source/dir1/",
            "s3://dummy-target-bucket/dir1/",
        ];
        let (mut diff_detector, has_warning, stats_receiver) = create_diff_detector(args).await;
        let events = record_events_and_report(&mut diff_detector);

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(5))
            .last_modified(DateTime::from_secs(1))
            .e_tag(TEST_OBJECT_ETAG)
            .build();
        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(1))
                .e_tag("e_tag")
                .build(),
        );
        // Different sizes always mean different content, even if the ETags match.
        assert!(
            diff_detector
                .is_different(&source_object, &head_object_output)
                .await
                .unwrap()
        );
        assert!(has_warning.load(Ordering::SeqCst));
        assert!(has_sync_warning(&stats_receiver));
        assert_size_mismatch_reported(&diff_detector, &events);
    }

    #[tokio::test]
    async fn check_target_s3_not_aes256() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "./test_data/source/dir1/",
            "s3://dummy-target-bucket/dir1/",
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

        let diff_detector = ETagDiffDetector::boxed_new(
            config.clone(),
            dyn_clone::clone_box(&*(source)),
            dyn_clone::clone_box(&*(target)),
            Arc::new(Mutex::new(SyncStatsReport::default())),
            create_pipeline_cancellation_token(),
        );

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(1))
            .e_tag(TEST_OBJECT_ETAG)
            .server_side_encryption(ServerSideEncryption::AwsKms)
            .build();
        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(5)
                .last_modified(DateTime::from_secs(1))
                .e_tag("different_e_tag")
                .build(),
        );
        assert!(
            !diff_detector
                .is_different(&source_object, &head_object_output,)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn check_source_s3_e_tags_same() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "s3://dummy-source-bucket/dir1/",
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

        let diff_detector = ETagDiffDetector::boxed_new(
            config.clone(),
            dyn_clone::clone_box(&*(source)),
            dyn_clone::clone_box(&*(target)),
            Arc::new(Mutex::new(SyncStatsReport::default())),
            create_pipeline_cancellation_token(),
        );

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(1))
            .e_tag(TEST_OBJECT_ETAG)
            .build();
        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(1))
                .e_tag(TEST_OBJECT_ETAG)
                .build(),
        );
        assert!(
            !diff_detector
                .is_different(&source_object, &head_object_output,)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn check_source_s3_e_tags_same_different_size_is_different() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "s3://dummy-source-bucket/dir1/",
            "./test_data/target/dir1/",
        ];
        let (mut diff_detector, has_warning, stats_receiver) = create_diff_detector(args).await;
        let events = record_events_and_report(&mut diff_detector);

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(5))
            .last_modified(DateTime::from_secs(1))
            .e_tag(TEST_OBJECT_ETAG)
            .build();
        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(7)
                .last_modified(DateTime::from_secs(1))
                .e_tag(TEST_OBJECT_ETAG)
                .build(),
        );
        // Different sizes always mean different content, even if the ETags match.
        assert!(
            diff_detector
                .is_different(&source_object, &head_object_output)
                .await
                .unwrap()
        );
        assert!(has_warning.load(Ordering::SeqCst));
        assert!(has_sync_warning(&stats_receiver));
        assert_size_mismatch_reported(&diff_detector, &events);
    }

    #[tokio::test]
    async fn check_both_s3_last_modified_out_of_range_does_not_fail() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "s3://dummy-source-bucket/dir1/",
            "s3://dummy-target-bucket/dir1/",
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

        let diff_detector = ETagDiffDetector::boxed_new(
            config.clone(),
            dyn_clone::clone_box(&*(source)),
            dyn_clone::clone_box(&*(target)),
            Arc::new(Mutex::new(SyncStatsReport::default())),
            create_pipeline_cancellation_token(),
        );

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(1))
            .e_tag("e_tag")
            .build();
        // The last modified date (~year 1,270,000) is beyond time::OffsetDateTime's range (years -9999..=9999).
        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(40_000_000_000_000))
                .e_tag("e_tag")
                .build(),
        );
        assert!(
            diff_detector
                .is_different(&source_object, &head_object_output)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn check_both_s3_e_tags_mismatch_without_report() {
        init_dummy_tracing_subscriber();
        let scoped_subscriber = tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::try_new("s3sync=trace").unwrap())
            .with_writer(std::io::sink)
            .finish();
        let _guard = tracing::subscriber::set_default(scoped_subscriber);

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

        let diff_detector = ETagDiffDetector {
            config: config.clone(),
            source: dyn_clone::clone_box(&*(source)),
            target: dyn_clone::clone_box(&*(target)),
            sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
            cancellation_token: create_pipeline_cancellation_token(),
        };

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(1))
            .e_tag("target-e-tag")
            .build();
        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(1))
                .e_tag("source-e-tag")
                .build(),
        );
        assert!(
            diff_detector
                .are_different_e_tags("6byte.dat", &source_object, &head_object_output)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    #[should_panic(expected = "source is not local storage.")]
    async fn is_source_local_e_tag_panic_if_source_is_not_local() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "s3://dummy-source-bucket/dir1/",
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

        let diff_detector = ETagDiffDetector {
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
            .is_source_local_e_tag_different_from_target_s3("6byte.dat", &head_object_output)
            .await;
    }

    #[tokio::test]
    async fn is_source_local_e_tag_get_object_parts_error() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--aws-max-attempts",
            "1",
            "--target-access-key",
            "dummy_access_key",
            "--target-secret-access-key",
            "dummy_secret_access_key",
            "--target-region",
            "us-east-1",
            "--target-endpoint-url",
            "http://127.0.0.1:1",
            "./test_data/source/dir1/",
            "s3://dummy-target-bucket/dir1/",
        ];
        // auto-chunksize cannot be combined with a local source at the CLI level,
        // so it is enabled directly to reach the target.get_object_parts() branch.
        let mut config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        config.transfer_config.auto_chunksize = true;
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();

        let StoragePair { target, source } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        let diff_detector = ETagDiffDetector {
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
        let result = diff_detector
            .is_source_local_e_tag_different_from_target_s3("6byte.dat", &head_object_output)
            .await;
        assert!(result.is_err())
    }

    #[tokio::test]
    #[should_panic(expected = "target is not local storage.")]
    async fn is_target_local_e_tag_panic_if_target_is_not_local() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "./test_data/source/dir1/",
            "s3://dummy-target-bucket/dir1/",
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

        let diff_detector = ETagDiffDetector {
            config: config.clone(),
            source: dyn_clone::clone_box(&*(source)),
            target: dyn_clone::clone_box(&*(target)),
            sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
            cancellation_token: create_pipeline_cancellation_token(),
        };

        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(1))
                .e_tag("e_tag")
                .build(),
        );
        let _ = diff_detector
            .is_target_local_e_tag_different_from_source_s3("6byte.dat", &source_object)
            .await;
    }

    #[tokio::test]
    async fn is_target_local_e_tag_get_object_parts_error() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--auto-chunksize",
            "--aws-max-attempts",
            "1",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "--source-region",
            "us-east-1",
            "--source-endpoint-url",
            "http://127.0.0.1:1",
            "s3://dummy-source-bucket/dir1/",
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

        let diff_detector = ETagDiffDetector {
            config: config.clone(),
            source: dyn_clone::clone_box(&*(source)),
            target: dyn_clone::clone_box(&*(target)),
            sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
            cancellation_token: create_pipeline_cancellation_token(),
        };

        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(1))
                .e_tag("e_tag")
                .build(),
        );
        let result = diff_detector
            .is_target_local_e_tag_different_from_source_s3("6byte.dat", &source_object)
            .await;
        assert!(result.is_err())
    }

    #[tokio::test]
    async fn is_target_local_e_tag_last_modified_out_of_range_does_not_fail() {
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

        let diff_detector = ETagDiffDetector {
            config: config.clone(),
            source: dyn_clone::clone_box(&*(source)),
            target: dyn_clone::clone_box(&*(target)),
            sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
            cancellation_token: create_pipeline_cancellation_token(),
        };

        // The last modified date (~year 1,270,000) is beyond time::OffsetDateTime's range (years -9999..=9999).
        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(40_000_000_000_000))
                .e_tag("e_tag")
                .build(),
        );
        assert!(
            diff_detector
                .is_target_local_e_tag_different_from_source_s3("6byte.dat", &source_object)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn is_target_local_e_tag_mismatch_without_report() {
        init_dummy_tracing_subscriber();
        let scoped_subscriber = tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::try_new("s3sync=trace").unwrap())
            .with_writer(std::io::sink)
            .finish();
        let _guard = tracing::subscriber::set_default(scoped_subscriber);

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

        let diff_detector = ETagDiffDetector {
            config: config.clone(),
            source: dyn_clone::clone_box(&*(source)),
            target: dyn_clone::clone_box(&*(target)),
            sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
            cancellation_token: create_pipeline_cancellation_token(),
        };

        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(1))
                .e_tag("source-e-tag")
                .build(),
        );
        assert!(
            diff_detector
                .is_target_local_e_tag_different_from_source_s3("6byte.dat", &source_object)
                .await
                .unwrap()
        );
    }

    async fn create_diff_detector(
        args: Vec<&str>,
    ) -> (
        ETagDiffDetector,
        Arc<AtomicBool>,
        async_channel::Receiver<SyncStatistics>,
    ) {
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, stats_receiver) = async_channel::unbounded();
        let has_warning = Arc::new(AtomicBool::new(false));

        let StoragePair { target, source } = create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            has_warning.clone(),
        )
        .await;

        (
            ETagDiffDetector {
                config: config.clone(),
                source: dyn_clone::clone_box(&*(source)),
                target: dyn_clone::clone_box(&*(target)),
                sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
                cancellation_token: create_pipeline_cancellation_token(),
            },
            has_warning,
            stats_receiver,
        )
    }

    fn build_kms_head_object_output(last_modified_secs: i64) -> HeadObjectOutput {
        head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(last_modified_secs))
            .e_tag("e_tag")
            .server_side_encryption(ServerSideEncryption::AwsKms)
            .build()
    }

    fn build_source_object(last_modified_secs: i64) -> S3syncObject {
        S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(6)
                .last_modified(DateTime::from_secs(last_modified_secs))
                .e_tag("different_e_tag")
                .build(),
        )
    }

    fn has_sync_warning(stats_receiver: &async_channel::Receiver<SyncStatistics>) -> bool {
        let mut found = false;
        while let Ok(stats) = stats_receiver.try_recv() {
            if matches!(stats, SyncWarning { .. }) {
                found = true;
            }
        }
        found
    }

    type RecordedEvents = Arc<Mutex<Vec<(EventType, Option<String>)>>>;

    // Records the type and message of every event.
    #[derive(Clone, Default)]
    struct RecordingEventCallback {
        events: RecordedEvents,
    }

    #[async_trait]
    impl crate::types::event_callback::EventCallback for RecordingEventCallback {
        async fn on_event(&mut self, event_data: EventData) {
            self.events
                .lock()
                .unwrap()
                .push((event_data.event_type, event_data.message));
        }
    }

    // Turns on --report-sync-status and records the events that the diff detector triggers.
    fn record_events_and_report(diff_detector: &mut ETagDiffDetector) -> RecordedEvents {
        diff_detector.config.report_sync_status = true;
        let callback = RecordingEventCallback::default();
        let events = callback.events.clone();
        diff_detector.config.event_manager.register_callback(
            EventType::ALL_EVENTS,
            callback,
            false,
        );
        events
    }

    fn assert_size_mismatch_reported(diff_detector: &ETagDiffDetector, events: &RecordedEvents) {
        let events = events.lock().unwrap();
        assert!(events.iter().any(|(event_type, message)| {
            *event_type == EventType::SYNC_WARNING
                && message.as_deref() == Some(SIZE_MISMATCH_MESSAGE)
        }));
        assert!(
            !events
                .iter()
                .any(|(event_type, _)| *event_type == EventType::SYNC_FILTERED)
        );

        let report = diff_detector.sync_stats_report.lock().unwrap();
        assert_eq!(report.etag_mismatch, 1);
        assert_eq!(report.etag_matches, 0);
        assert_eq!(report.etag_unknown, 0);
    }

    // Detects a size mismatch with the log enabled, with and without --report-sync-status, so
    // that the fields of the warning and the sync report record are evaluated.
    async fn assert_size_mismatch_is_different_with_tracing(
        args: Vec<&str>,
        source_size: i64,
        source_e_tag: &str,
        target_size: i64,
        target_e_tag: &str,
    ) {
        init_dummy_tracing_subscriber();
        let scoped_subscriber = tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::try_new("s3sync=trace").unwrap())
            .with_writer(std::io::sink)
            .finish();
        let _guard = tracing::subscriber::set_default(scoped_subscriber);

        let (mut diff_detector, has_warning, stats_receiver) = create_diff_detector(args).await;
        let events = record_events_and_report(&mut diff_detector);

        let head_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(target_size))
            .last_modified(DateTime::from_secs(1))
            .e_tag(target_e_tag)
            .version_id("target-version-id")
            .build();
        let source_object = S3syncObject::NotVersioning(
            Object::builder()
                .key("6byte.dat")
                .size(source_size)
                .last_modified(DateTime::from_secs(1))
                .e_tag(source_e_tag)
                .build(),
        );

        assert!(
            diff_detector
                .is_different(&source_object, &head_object_output)
                .await
                .unwrap()
        );
        assert!(has_warning.load(Ordering::SeqCst));
        assert!(has_sync_warning(&stats_receiver));
        assert_size_mismatch_reported(&diff_detector, &events);

        // Without --report-sync-status, the object is still different, but nothing is reported.
        diff_detector.config.report_sync_status = false;
        assert!(
            diff_detector
                .is_different(&source_object, &head_object_output)
                .await
                .unwrap()
        );
        assert!(has_sync_warning(&stats_receiver));
        assert_size_mismatch_reported(&diff_detector, &events);
    }

    #[tokio::test]
    async fn check_both_s3_e_tags_same_but_size_different_with_tracing() {
        let args = vec![
            "s3sync",
            "s3://dummy-source-bucket/dir1/",
            "s3://dummy-target-bucket/dir1/",
        ];
        assert_size_mismatch_is_different_with_tracing(args, 5, "e_tag", 6, "e_tag").await;
    }

    #[tokio::test]
    async fn check_target_s3_e_tags_same_different_size_with_tracing() {
        let args = vec![
            "s3sync",
            "./test_data/source/dir1/",
            "s3://dummy-target-bucket/dir1/",
        ];
        assert_size_mismatch_is_different_with_tracing(args, 6, "e_tag", 5, TEST_OBJECT_ETAG).await;
    }

    #[tokio::test]
    async fn check_source_s3_e_tags_same_different_size_with_tracing() {
        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "s3://dummy-source-bucket/dir1/",
            "./test_data/target/dir1/",
        ];
        assert_size_mismatch_is_different_with_tracing(
            args,
            7,
            TEST_OBJECT_ETAG,
            5,
            TEST_OBJECT_ETAG,
        )
        .await;
    }

    // Far in the future, so the target is always newer than the local source file.
    const FUTURE_SECS: i64 = 32_503_680_000; // 3000-01-01

    #[tokio::test]
    async fn check_both_s3_not_aes256_mtime_mode_source_newer() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning, stats_receiver) = create_diff_detector(vec![
            "s3sync",
            "--check-mtime-and-etag",
            "s3://dummy-source-bucket/dir1/",
            "s3://dummy-target-bucket/dir1/",
        ])
        .await;

        assert!(
            diff_detector
                .is_different(&build_source_object(2), &build_kms_head_object_output(1))
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
        assert!(has_sync_warning(&stats_receiver));
    }

    #[tokio::test]
    async fn check_both_s3_not_aes256_mtime_mode_target_newer() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning, stats_receiver) = create_diff_detector(vec![
            "s3sync",
            "--check-mtime-and-etag",
            "s3://dummy-source-bucket/dir1/",
            "s3://dummy-target-bucket/dir1/",
        ])
        .await;

        assert!(
            !diff_detector
                .is_different(&build_source_object(1), &build_kms_head_object_output(1))
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
        assert!(has_sync_warning(&stats_receiver));
    }

    #[tokio::test]
    async fn check_both_s3_not_aes256_without_mtime_mode_source_newer() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning, stats_receiver) = create_diff_detector(vec![
            "s3sync",
            "s3://dummy-source-bucket/dir1/",
            "s3://dummy-target-bucket/dir1/",
        ])
        .await;

        assert!(
            !diff_detector
                .is_different(&build_source_object(2), &build_kms_head_object_output(1))
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
        assert!(has_sync_warning(&stats_receiver));
    }

    #[tokio::test]
    async fn check_target_s3_not_aes256_mtime_mode_source_newer() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning, stats_receiver) = create_diff_detector(vec![
            "s3sync",
            "--check-mtime-and-etag",
            "./test_data/source/dir1/",
            "s3://dummy-target-bucket/dir1/",
        ])
        .await;

        assert!(
            diff_detector
                .is_different(&build_source_object(1), &build_kms_head_object_output(1))
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
        assert!(has_sync_warning(&stats_receiver));
    }

    #[tokio::test]
    async fn check_target_s3_not_aes256_mtime_mode_target_newer() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning, stats_receiver) = create_diff_detector(vec![
            "s3sync",
            "--check-mtime-and-etag",
            "./test_data/source/dir1/",
            "s3://dummy-target-bucket/dir1/",
        ])
        .await;

        assert!(
            !diff_detector
                .is_different(
                    &build_source_object(1),
                    &build_kms_head_object_output(FUTURE_SECS)
                )
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
        assert!(has_sync_warning(&stats_receiver));
    }

    #[tokio::test]
    async fn check_target_s3_not_aes256_without_mtime_mode_source_newer() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning, stats_receiver) = create_diff_detector(vec![
            "s3sync",
            "./test_data/source/dir1/",
            "s3://dummy-target-bucket/dir1/",
        ])
        .await;

        assert!(
            !diff_detector
                .is_different(&build_source_object(1), &build_kms_head_object_output(1))
                .await
                .unwrap()
        );
        assert!(has_warning.load(std::sync::atomic::Ordering::SeqCst));
        assert!(has_sync_warning(&stats_receiver));
    }

    const SOURCE_NEWER_KMS_MESSAGE: &str = "ETag cannot be compared. Only ServerSideEncryption::Aes256 is supported. The source is newer, so the object will be synced.";

    // A fake S3 source whose objects are encrypted with SSE-KMS.
    async fn start_kms_source_fake_s3() -> crate::storage::s3::fake_s3::FakeS3 {
        use crate::storage::s3::fake_s3::{FakeResponse, FakeS3};

        FakeS3::start_with(|request| {
            if request.method == "HEAD" {
                return FakeResponse::xml(200, "")
                    .with_header("ETag", "\"source_kms_e_tag\"")
                    .with_header("Last-Modified", "Wed, 01 Jan 2020 00:00:00 GMT")
                    .with_header("x-amz-server-side-encryption", "aws:kms");
            }
            FakeResponse::xml(500, "<Error><Code>InternalError</Code></Error>")
        })
        .await
    }

    fn fake_s3_source_args<'a>(
        fake_s3: &'a crate::storage::s3::fake_s3::FakeS3,
        target: &'a str,
    ) -> Vec<&'a str> {
        vec![
            "s3sync",
            "--check-mtime-and-etag",
            "--aws-max-attempts",
            "1",
            "--source-access-key",
            "source_access_key",
            "--source-secret-access-key",
            "source_secret_access_key",
            "--source-region",
            "us-east-1",
            "--source-endpoint-url",
            fake_s3.endpoint_url.as_str(),
            "--source-force-path-style",
            "s3://dummy-source-bucket/dir1/",
            target,
        ]
    }

    fn assert_source_newer_kms_reported(diff_detector: &ETagDiffDetector, events: &RecordedEvents) {
        let events = events.lock().unwrap();
        assert!(events.iter().any(|(event_type, message)| {
            *event_type == EventType::SYNC_WARNING
                && message.as_deref() == Some(SOURCE_NEWER_KMS_MESSAGE)
        }));

        let report = diff_detector.sync_stats_report.lock().unwrap();
        assert_eq!(report.etag_unknown, 1);
        assert_eq!(report.etag_mismatch, 0);
        assert_eq!(report.etag_matches, 0);
    }

    // The target is not encrypted with SSE-KMS but the source is, so the different ETags cannot
    // be compared. The source is newer, so the object is synced.
    #[tokio::test]
    async fn check_both_s3_source_not_aes256_mtime_mode_source_newer() {
        init_dummy_tracing_subscriber();

        let fake_s3 = start_kms_source_fake_s3().await;
        let (mut diff_detector, has_warning, stats_receiver) = create_diff_detector(
            fake_s3_source_args(&fake_s3, "s3://dummy-target-bucket/dir1/"),
        )
        .await;
        let events = record_events_and_report(&mut diff_detector);

        let head_target_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .last_modified(DateTime::from_secs(1))
            .e_tag("e_tag")
            .build();
        assert!(
            diff_detector
                .is_different(&build_source_object(2), &head_target_object_output)
                .await
                .unwrap()
        );

        assert!(has_warning.load(Ordering::SeqCst));
        assert!(has_sync_warning(&stats_receiver));
        assert_source_newer_kms_reported(&diff_detector, &events);
        assert!(
            fake_s3
                .requests()
                .iter()
                .any(|request| request.method == "HEAD")
        );
    }

    // The local target file has a different ETag from the source object, which is encrypted with
    // SSE-KMS. The source is newer than the local file, so the object is synced.
    #[tokio::test]
    async fn check_target_local_source_not_aes256_mtime_mode_source_newer() {
        init_dummy_tracing_subscriber();

        let fake_s3 = start_kms_source_fake_s3().await;
        let (mut diff_detector, has_warning, stats_receiver) =
            create_diff_detector(fake_s3_source_args(&fake_s3, "./test_data/target/dir1/")).await;
        let events = record_events_and_report(&mut diff_detector);

        assert!(
            diff_detector
                .is_target_local_e_tag_different_from_source_s3(
                    "6byte.dat",
                    &build_source_object(FUTURE_SECS)
                )
                .await
                .unwrap()
        );

        assert!(has_warning.load(Ordering::SeqCst));
        assert!(has_sync_warning(&stats_receiver));
        assert_source_newer_kms_reported(&diff_detector, &events);
    }

    // Without the last modified time of the target, the source cannot be shown to be newer, so
    // the object encrypted with SSE-KMS is filtered.
    #[tokio::test]
    async fn check_both_s3_not_aes256_mtime_mode_without_target_last_modified() {
        init_dummy_tracing_subscriber();

        let (diff_detector, has_warning, stats_receiver) = create_diff_detector(vec![
            "s3sync",
            "--check-mtime-and-etag",
            "s3://dummy-source-bucket/dir1/",
            "s3://dummy-target-bucket/dir1/",
        ])
        .await;

        let head_target_object_output = head_object::builders::HeadObjectOutputBuilder::default()
            .set_content_length(Some(6))
            .e_tag("e_tag")
            .server_side_encryption(ServerSideEncryption::AwsKms)
            .build();
        assert!(
            !diff_detector
                .is_different(&build_source_object(2), &head_target_object_output)
                .await
                .unwrap()
        );
        assert!(has_warning.load(Ordering::SeqCst));
        assert!(has_sync_warning(&stats_receiver));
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
