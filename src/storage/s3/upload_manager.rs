use crate::types::datetime::{Rfc3339Ext, to_time_millis};
use anyhow::{Context, Result, anyhow};
use async_channel::Sender;
use aws_sdk_s3::Client;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::operation::abort_multipart_upload::AbortMultipartUploadOutput;
use aws_sdk_s3::operation::complete_multipart_upload::CompleteMultipartUploadOutput;
use aws_sdk_s3::operation::copy_object::CopyObjectError;
use aws_sdk_s3::operation::get_object::GetObjectOutput;
use aws_sdk_s3::operation::put_object::PutObjectOutput;
use aws_sdk_s3::operation::put_object::builders::PutObjectOutputBuilder;
use aws_sdk_s3::operation::upload_part_copy::UploadPartCopyError;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
use aws_sdk_s3::types::{
    ChecksumAlgorithm, ChecksumType, CompletedMultipartUpload, CompletedPart, MetadataDirective,
    ObjectPart, RequestPayer, ServerSideEncryption, StorageClass, TaggingDirective,
};
use aws_smithy_runtime_api::http::Response as HttpResponse;
use aws_smithy_types_convert::date_time::DateTimeExt;
use base64::{Engine as _, engine::general_purpose};
use futures::FutureExt;
use futures::stream::{FuturesUnordered, StreamExt};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::AsyncReadExt;
use tokio::task;
use tokio::task::JoinHandle;
use tracing::{debug, error, trace, warn};

use crate::config::Config;
use crate::storage;
use crate::storage::checksum::AdditionalChecksum;
use crate::storage::e_tag_verify::{generate_e_tag_hash, is_multipart_upload_e_tag};
use crate::storage::s3::get_additional_checksum_algorithm;
use crate::storage::{
    Storage, convert_copy_to_put_object_output, convert_copy_to_upload_part_output,
    convert_to_buf_byte_stream_with_callback, verify_ranged_get_object_output,
};
use crate::types::SyncStatistics::{ChecksumVerified, ETagVerified, SyncWarning};
use crate::types::error::S3syncError;
use crate::types::event_callback::{EventData, EventType};
use crate::types::preprocess_callback::{UploadMetadata, is_callback_cancelled};
use crate::types::token::PipelineCancellationToken;
use crate::types::{
    S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY, S3SYNC_ORIGIN_VERSION_ID_METADATA_KEY,
    SseCustomerKey, SyncStatistics,
};

const MISMATCH_WARNING_WITH_HELP: &str = "mismatch. object in the target storage may be corrupted. \
 or the current multipart_threshold or multipart_chunksize may be different when uploading to the source. \
 To suppress this warning, please add --disable-multipart-verify command line option. \
 To resolve this issue, please add --auto-chunksize command line option(but extra API overheads).";

pub struct MutipartEtags {
    pub digest: Vec<u8>,
    pub part_number: i32,
}
/// The part tasks of one multipart upload attempt.
///
/// A failed part makes the whole attempt fail, and the object may then be retried right away.
/// The other part tasks must not outlive the attempt: they would keep uploading to an aborted
/// upload ID, hold upload permits and count their bytes a second time. So the remaining tasks
/// are aborted when the attempt fails, and also when this is dropped by an early return.
pub(crate) struct UploadPartTasks {
    join_handles: FuturesUnordered<JoinHandle<Result<()>>>,
}

impl UploadPartTasks {
    pub(crate) fn new() -> Self {
        Self {
            join_handles: FuturesUnordered::new(),
        }
    }

    pub(crate) fn push(&mut self, join_handle: JoinHandle<Result<()>>) {
        self.join_handles.push(join_handle);
    }

    pub(crate) async fn join_all(
        &mut self,
        cancellation_token: &PipelineCancellationToken,
    ) -> Result<()> {
        while let Some(join_result) = self.join_handles.next().await {
            self.check_part_result(join_result, cancellation_token)
                .await?;
        }

        Ok(())
    }

    /// Fails the attempt if a part that has already finished failed, without waiting for the
    /// running parts.
    ///
    /// The parts are started one by one, as upload permits become available. Without this check
    /// before each part is started, a failed part would be noticed only by `join_all()`, after
    /// every remaining part of the object had been transferred for nothing.
    pub(crate) async fn fail_if_part_failed(
        &mut self,
        cancellation_token: &PipelineCancellationToken,
    ) -> Result<()> {
        while let Some(Some(join_result)) = self.join_handles.next().now_or_never() {
            self.check_part_result(join_result, cancellation_token)
                .await?;
        }

        Ok(())
    }

    async fn check_part_result(
        &mut self,
        join_result: std::result::Result<Result<()>, task::JoinError>,
        cancellation_token: &PipelineCancellationToken,
    ) -> Result<()> {
        let result = match join_result {
            Err(join_error) => Err(anyhow!(join_error)),
            Ok(Err(task_error)) => Err(task_error),
            Ok(Ok(())) if cancellation_token.is_cancelled() => Err(anyhow!(S3syncError::Cancelled)),
            Ok(Ok(())) => Ok(()),
        };

        if result.is_err() {
            self.abort_and_wait().await;
        }

        result
    }

    // Waits until the aborted tasks have actually stopped, so that the caller can abort the
    // multipart upload and retry without a part of this attempt still being in flight.
    async fn abort_and_wait(&mut self) {
        self.abort();
        while self.join_handles.next().await.is_some() {}
    }

    fn abort(&self) {
        for join_handle in self.join_handles.iter() {
            join_handle.abort();
        }
    }
}

impl Drop for UploadPartTasks {
    fn drop(&mut self) {
        self.abort();
    }
}

pub struct UploadManager {
    client: Arc<Client>,
    config: Config,
    request_payer: Option<RequestPayer>,
    cancellation_token: PipelineCancellationToken,
    stats_sender: Sender<SyncStatistics>,
    tagging: Option<String>,
    object_parts: Option<Vec<ObjectPart>>,
    concatnated_md5_hash: Vec<u8>,
    express_onezone_storage: bool,
    source: Storage,
    source_key: String,
    source_total_size: u64,
    source_additional_checksum: Option<String>,
    source_additional_checksum_algorithm: Option<ChecksumAlgorithm>,
    if_match: Option<String>,
    if_none_match: Option<String>,
    copy_source_if_match: Option<String>,
    has_warning: Arc<AtomicBool>,
}

impl UploadManager {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        client: Arc<Client>,
        config: Config,
        request_payer: Option<RequestPayer>,
        cancellation_token: PipelineCancellationToken,
        stats_sender: Sender<SyncStatistics>,
        tagging: Option<String>,
        object_parts: Option<Vec<ObjectPart>>,
        express_onezone_storage: bool,
        source: Storage,
        source_key: String,
        source_total_size: u64,
        source_additional_checksum: Option<String>,
        source_additional_checksum_algorithm: Option<ChecksumAlgorithm>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        copy_source_if_match: Option<String>,
        has_warning: Arc<AtomicBool>,
    ) -> Self {
        UploadManager {
            client,
            config,
            request_payer,
            cancellation_token,
            stats_sender,
            tagging,
            object_parts,
            concatnated_md5_hash: vec![],
            express_onezone_storage,
            source,
            source_key,
            source_total_size,
            source_additional_checksum,
            source_additional_checksum_algorithm,
            if_match,
            if_none_match,
            copy_source_if_match,
            has_warning,
        }
    }

    pub async fn upload(
        &mut self,
        bucket: &str,
        key: &str,
        mut get_object_output_first_chunk: GetObjectOutput,
    ) -> Result<PutObjectOutput> {
        get_object_output_first_chunk =
            Self::modify_metadata(&self.config, get_object_output_first_chunk)?;

        if self.is_auto_chunksize_enabled() {
            if is_multipart_upload_e_tag(
                &get_object_output_first_chunk
                    .e_tag()
                    .map(|e_tag| e_tag.to_string()),
            ) {
                return self
                    .upload_with_auto_chunksize(bucket, key, get_object_output_first_chunk)
                    .await;
            }

            let first_chunk_size = self
                .object_parts
                .as_ref()
                .unwrap()
                .first()
                .unwrap()
                .size()
                .unwrap();
            if self.source_total_size != first_chunk_size as u64 {
                return Err(anyhow!(format!(
                    "source_total_size does not match the first object part size: \
                     source_total_size = {}, first object part size = {}",
                    self.source_total_size, first_chunk_size
                )));
            }

            // If auto-chunksize is enabled but the ETag is not a multipart upload ETag, it should be a single part upload.
            let put_object_output = self
                .singlepart_upload(bucket, key, get_object_output_first_chunk)
                .await?;
            trace!(key = key, "{put_object_output:?}");
            return Ok(put_object_output);
        }

        let put_object_output = if self
            .config
            .transfer_config
            .is_multipart_upload_required(self.source_total_size)
        {
            self.multipart_upload(bucket, key, get_object_output_first_chunk)
                .await?
        } else {
            self.singlepart_upload(bucket, key, get_object_output_first_chunk)
                .await?
        };

        trace!(key = key, "{put_object_output:?}");
        Ok(put_object_output)
    }

    fn modify_metadata(
        config: &Config,
        mut get_object_output: GetObjectOutput,
    ) -> Result<GetObjectOutput> {
        if config.no_sync_system_metadata {
            get_object_output = Self::clear_system_meta_data(get_object_output);
        }

        if config.no_sync_user_defined_metadata {
            get_object_output.metadata = None
        }

        if config.metadata.is_some() {
            get_object_output.metadata = Some(config.metadata.as_ref().unwrap().clone());
        }

        if config.put_last_modified_metadata {
            get_object_output = Self::modify_last_modified_metadata(get_object_output)?;
        }

        if config.enable_versioning {
            get_object_output = Self::update_versioning_metadata(get_object_output)?;
        }

        Ok(get_object_output)
    }

    fn modify_last_modified_metadata(
        mut get_object_output: GetObjectOutput,
    ) -> Result<GetObjectOutput> {
        let mut metadata = get_object_output.metadata().cloned().unwrap_or_default();
        let last_modified =
            to_time_millis(get_object_output.last_modified().unwrap())?.to_rfc3339_secs();

        metadata.insert(
            S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY.to_string(),
            last_modified,
        );
        get_object_output.metadata = Some(metadata);

        Ok(get_object_output)
    }

    fn clear_system_meta_data(mut get_object_output: GetObjectOutput) -> GetObjectOutput {
        get_object_output.content_disposition = None;
        get_object_output.content_encoding = None;
        get_object_output.content_language = None;
        get_object_output.content_type = None;
        get_object_output.cache_control = None;
        get_object_output.expires_string = None;
        get_object_output.website_redirect_location = None;

        get_object_output
    }

    fn update_versioning_metadata(
        mut get_object_output: GetObjectOutput,
    ) -> Result<GetObjectOutput> {
        if get_object_output.version_id().is_none() {
            return Ok(get_object_output);
        }

        let source_version_id = get_object_output.version_id().unwrap();

        let mut metadata = get_object_output.metadata().cloned().unwrap_or_default();

        let last_modified =
            to_time_millis(get_object_output.last_modified().unwrap())?.to_rfc3339_secs();

        metadata.insert(
            S3SYNC_ORIGIN_VERSION_ID_METADATA_KEY.to_string(),
            source_version_id.to_string(),
        );
        metadata.insert(
            S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY.to_string(),
            last_modified,
        );

        get_object_output.metadata = Some(metadata);

        Ok(get_object_output)
    }

    pub async fn upload_with_auto_chunksize(
        &mut self,
        bucket: &str,
        key: &str,
        get_object_output_first_chunk: GetObjectOutput,
    ) -> Result<PutObjectOutput> {
        if self.object_parts.as_ref().unwrap().is_empty() {
            panic!("Illegal object_parts state");
        }

        let put_object_output = self
            .multipart_upload(bucket, key, get_object_output_first_chunk)
            .await?;

        trace!(key = key, "{put_object_output:?}");

        Ok(put_object_output)
    }

    async fn multipart_upload(
        &mut self,
        bucket: &str,
        key: &str,
        get_object_output_first_chunk: GetObjectOutput,
    ) -> Result<PutObjectOutput> {
        let storage_class = if self.config.storage_class.is_none() {
            get_object_output_first_chunk.storage_class().cloned()
        } else {
            self.config.storage_class.clone()
        };

        let checksum_type = if self.config.full_object_checksum {
            Some(ChecksumType::FullObject)
        } else {
            None
        };

        let mut upload_metadata = UploadMetadata {
            acl: self.config.canned_acl.clone(),
            cache_control: if self.config.cache_control.is_none() {
                get_object_output_first_chunk
                    .cache_control()
                    .map(|value| value.to_string())
            } else {
                self.config.cache_control.clone()
            },
            content_disposition: if self.config.content_disposition.is_none() {
                get_object_output_first_chunk
                    .content_disposition()
                    .map(|value| value.to_string())
            } else {
                self.config.content_disposition.clone()
            },
            content_encoding: if self.config.content_encoding.is_none() {
                get_object_output_first_chunk
                    .content_encoding()
                    .map(|value| value.to_string())
            } else {
                self.config.content_encoding.clone()
            },
            content_language: if self.config.content_language.is_none() {
                get_object_output_first_chunk
                    .content_language()
                    .map(|value| value.to_string())
            } else {
                self.config.content_language.clone()
            },
            content_type: if self.config.content_type.is_none() {
                get_object_output_first_chunk
                    .content_type()
                    .map(|value| value.to_string())
            } else {
                self.config.content_type.clone()
            },
            expires: if self.config.expires.is_none() {
                let raw_expires_string = get_object_output_first_chunk.expires_string();
                let expires_string =
                    get_object_output_first_chunk
                        .expires_string()
                        .and_then(|expires_string| {
                            DateTime::from_str(expires_string, DateTimeFormat::HttpDate).ok()
                        });

                if raw_expires_string.is_some() && expires_string.is_none() {
                    self.send_stats(SyncWarning {
                        key: key.to_string(),
                    })
                    .await;
                    self.has_warning.store(true, Ordering::SeqCst);

                    let message = format!(
                        "Invalid expires value {}, falling back to None",
                        get_object_output_first_chunk
                            .expires_string()
                            .unwrap_or_default()
                    );
                    warn!(key = &key, message);

                    let mut event_data = EventData::new(EventType::SYNC_WARNING);
                    event_data.key = Some(key.to_string());
                    event_data.message = Some(message.to_string());
                    self.config.event_manager.trigger_event(event_data).await;
                }
                expires_string
            } else {
                Some(DateTime::from_time(self.config.expires.unwrap()))
            },
            // --metadata is already applied by modify_metadata(), which also adds the s3sync origin metadata.
            metadata: get_object_output_first_chunk.metadata().cloned(),
            request_payer: self.request_payer.clone(),
            storage_class: storage_class.clone(),
            website_redirect_location: if self.config.website_redirect.is_none() {
                get_object_output_first_chunk
                    .website_redirect_location()
                    .map(|value| value.to_string())
            } else {
                self.config.website_redirect.clone()
            },
            tagging: self.tagging.clone(),
        };

        let callback_result = self
            .config
            .preprocess_manager
            .execute_preprocessing(key, &get_object_output_first_chunk, &mut upload_metadata)
            .await;
        if let Err(e) = callback_result {
            if is_callback_cancelled(&e) {
                debug!(
                    key = key,
                    "PreprocessCallback execute_preprocessing() cancelled. Skipping upload."
                );
                return Ok(PutObjectOutputBuilder::default().build());
            } else {
                return Err(e.context("PreprocessCallback before_upload() failed."));
            }
        }

        // This is checked after the preprocess callback, so that an object the callback cancels
        // is still skipped. With --auto-chunksize, the parts of the source object are used, and
        // S3 has already limited their number.
        if !self.is_auto_chunksize_enabled() {
            check_multipart_parts_count(
                key,
                self.source_total_size,
                self.config.transfer_config.multipart_chunksize,
            )?;
        }

        let create_multipart_upload_output = self
            .client
            .create_multipart_upload()
            .set_request_payer(upload_metadata.request_payer)
            .set_storage_class(upload_metadata.storage_class)
            .bucket(bucket)
            .key(key)
            .set_metadata(upload_metadata.metadata)
            .set_tagging(upload_metadata.tagging)
            .set_website_redirect_location(upload_metadata.website_redirect_location)
            .set_content_type(upload_metadata.content_type)
            .set_content_encoding(upload_metadata.content_encoding)
            .set_cache_control(upload_metadata.cache_control)
            .set_content_disposition(upload_metadata.content_disposition)
            .set_content_language(upload_metadata.content_language)
            .set_expires(upload_metadata.expires)
            .set_server_side_encryption(self.config.sse.clone())
            .set_ssekms_key_id(self.config.sse_kms_key_id.clone().id.clone())
            .set_sse_customer_algorithm(self.config.target_sse_c.clone())
            .set_sse_customer_key(self.config.target_sse_c_key.clone().key.clone())
            .set_sse_customer_key_md5(self.config.target_sse_c_key_md5.clone())
            .set_acl(upload_metadata.acl)
            .set_checksum_algorithm(self.config.additional_checksum_algorithm.as_ref().cloned())
            .set_checksum_type(checksum_type)
            .send()
            .await
            .context("aws_sdk_s3::client::Client create_multipart_upload() failed.")?;
        let upload_id = create_multipart_upload_output.upload_id().unwrap();

        let upload_result = self
            .upload_parts_and_complete(bucket, key, upload_id, get_object_output_first_chunk)
            .await
            .context("upload_parts() failed.");
        if upload_result.is_err() {
            // The upload error is returned even if the abort fails, because it decides whether
            // the object is force-retried.
            if let Err(e) = self.abort_multipart_upload(bucket, key, upload_id).await {
                warn!(
                    key = key,
                    upload_id = upload_id,
                    "failed to abort the multipart upload: {e:?}"
                );
            }
            return upload_result;
        }

        upload_result
    }

    #[rustfmt::skip] // For coverage tool incorrectness
    async fn abort_multipart_upload(&self, bucket: &str, key: &str, upload_id: &str) -> Result<AbortMultipartUploadOutput> {
        self.client.abort_multipart_upload().set_request_payer(self.request_payer.clone()).bucket(bucket).key(key).upload_id(upload_id).send().await.context("aws_sdk_s3::client::Client abort_multipart_upload() failed.")
    }

    async fn upload_parts_and_complete(
        &mut self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        get_object_output_first_chunk: GetObjectOutput,
    ) -> Result<PutObjectOutput> {
        let source_sse = get_object_output_first_chunk
            .server_side_encryption()
            .cloned();
        let source_remote_storage = get_object_output_first_chunk.e_tag().is_some();
        let source_content_length = self.source_total_size;
        let source_e_tag = get_object_output_first_chunk
            .e_tag()
            .map(|e_tag| e_tag.to_string());
        let source_local_storage = source_e_tag.is_none();
        let mut source_checksum = self.source_additional_checksum.clone();
        let source_checksum_algorithm = self.source_additional_checksum_algorithm.clone();
        let source_storage_class = get_object_output_first_chunk.storage_class().cloned();
        let source_version_id = get_object_output_first_chunk
            .version_id()
            .map(|v| v.to_string());
        let source_last_modified = get_object_output_first_chunk.last_modified().copied();

        let upload_parts = if self.is_auto_chunksize_enabled() {
            self.upload_parts_with_auto_chunksize(
                bucket,
                key,
                upload_id,
                get_object_output_first_chunk,
            )
            .await
            .context("upload_parts_with_auto_chunksize() failed.")?
        } else {
            self.upload_parts(bucket, key, upload_id, get_object_output_first_chunk)
                .await
                .context("upload_parts() failed.")?
        };

        let checksum_type = if self.config.full_object_checksum {
            Some(ChecksumType::FullObject)
        } else {
            None
        };

        let completed_multipart_upload = CompletedMultipartUpload::builder()
            .set_parts(Some(upload_parts))
            .build();

        let complete_multipart_upload_output = self
            .client
            .complete_multipart_upload()
            .set_request_payer(self.request_payer.clone())
            .bucket(bucket)
            .key(key)
            .upload_id(upload_id)
            .multipart_upload(completed_multipart_upload)
            .set_sse_customer_algorithm(self.config.target_sse_c.clone())
            .set_sse_customer_key(self.config.target_sse_c_key.clone().key.clone())
            .set_sse_customer_key_md5(self.config.target_sse_c_key_md5.clone())
            .set_checksum_type(checksum_type)
            .set_if_match(self.if_match.clone())
            .set_if_none_match(self.if_none_match.clone())
            .send()
            .await
            .context("aws_sdk_s3::client::Client complete_multipart_upload() failed.")?;

        trace!(
            key = key,
            upload_id = upload_id,
            if_match = self.if_match.clone(),
            "{complete_multipart_upload_output:?}"
        );

        let mut event_data = EventData::new(EventType::SYNC_COMPLETE);
        event_data.key = Some(key.to_string());
        // skipcq: RS-W1070
        event_data.source_version_id = source_version_id.clone();
        event_data.target_version_id = complete_multipart_upload_output
            .version_id
            .clone()
            .map(|v| v.to_string());
        // skipcq: RS-W1070
        event_data.source_etag = source_e_tag.clone();
        event_data.source_last_modified = source_last_modified;
        event_data.source_size = Some(self.source_total_size);
        event_data.target_size = Some(self.source_total_size); // Assuming the size is the same as source
        self.config.event_manager.trigger_event(event_data).await;

        let source_e_tag = if source_local_storage {
            Some(self.generate_e_tag_hash(self.calculate_parts_count(source_content_length as i64)))
        } else {
            source_e_tag
        };

        let mut target_e_tag = None;
        if !self.config.disable_etag_verify
            && !self.express_onezone_storage
            && !self.config.disable_content_md5_header
            && source_storage_class != Some(StorageClass::ExpressOnezone)
        {
            let target_sse = complete_multipart_upload_output
                .server_side_encryption()
                .cloned();
            target_e_tag = complete_multipart_upload_output
                .e_tag()
                .map(|e| e.to_string());

            self.verify_e_tag(
                key,
                &source_sse,
                source_remote_storage,
                &source_e_tag,
                &target_sse,
                &target_e_tag,
                source_version_id.clone(),
                complete_multipart_upload_output
                    .version_id
                    .clone()
                    .map(|v| v.to_string()),
                source_last_modified,
                self.source_total_size,
                self.source_total_size, // Assuming the size is the same as source
            )
            .await;
        }

        if !self.config.disable_additional_checksum_verify {
            let target_checksum = get_additional_checksum_from_multipart_upload_result(
                &complete_multipart_upload_output,
                self.config.additional_checksum_algorithm.clone(),
            );

            if self.config.enable_default_checksum
                && !source_local_storage
                && source_checksum_algorithm != Some(ChecksumAlgorithm::Crc64Nvme)
            {
                source_checksum = None;
            }

            self.validate_checksum(
                key,
                source_checksum,
                target_checksum,
                &source_e_tag,
                &target_e_tag,
                source_remote_storage,
                source_version_id,
                complete_multipart_upload_output
                    .version_id
                    .clone()
                    .map(|v| v.to_string()),
                source_last_modified,
                self.source_total_size,
                self.source_total_size, // Assuming the size is the same as source
            )
            .await?;
        }

        Ok(PutObjectOutput::builder()
            .e_tag(complete_multipart_upload_output.e_tag().unwrap())
            .set_version_id(
                complete_multipart_upload_output
                    .version_id()
                    .map(|v| v.to_string()),
            )
            .build())
    }

    #[allow(clippy::too_many_arguments)]
    async fn verify_e_tag(
        &mut self,
        key: &str,
        source_sse: &Option<ServerSideEncryption>,
        source_remote_storage: bool,
        source_e_tag: &Option<String>,
        target_sse: &Option<ServerSideEncryption>,
        target_e_tag: &Option<String>,
        source_version_id: Option<String>,
        target_version_id: Option<String>,
        source_last_modified: Option<DateTime>,
        source_content_length: u64,
        target_content_length: u64,
    ) {
        let verify_result = storage::e_tag_verify::verify_e_tag(
            !self.config.disable_multipart_verify,
            &self.config.source_sse_c,
            &self.config.target_sse_c,
            source_sse,
            source_e_tag,
            target_sse,
            target_e_tag,
        );

        let mut event_data = EventData::new(EventType::UNDEFINED);
        event_data.key = Some(key.to_string());
        event_data.source_version_id = source_version_id;
        event_data.target_version_id = target_version_id;
        // skipcq: RS-W1070
        event_data.source_etag = source_e_tag.clone();
        // skipcq: RS-W1070
        event_data.target_etag = target_e_tag.clone();
        event_data.source_last_modified = source_last_modified;
        event_data.source_size = Some(source_content_length);
        event_data.target_size = Some(target_content_length);

        if let Some(e_tag_match) = verify_result {
            if !e_tag_match {
                if source_remote_storage
                    && is_multipart_upload_e_tag(source_e_tag)
                    && self.config.disable_multipart_verify
                {
                    debug!(
                        key = &key,
                        source_e_tag = source_e_tag,
                        target_e_tag = target_e_tag,
                        "skip e_tag verification"
                    );
                } else {
                    let message = if source_remote_storage
                        && is_multipart_upload_e_tag(source_e_tag)
                        && !self.is_auto_chunksize_enabled()
                    {
                        format!("{} {}", "e_tag", MISMATCH_WARNING_WITH_HELP)
                    } else {
                        "e_tag mismatch. file in the target storage may be corrupted.".to_string()
                    };

                    self.send_stats(SyncWarning {
                        key: key.to_string(),
                    })
                    .await;
                    self.has_warning.store(true, Ordering::SeqCst);

                    event_data.event_type = EventType::SYNC_ETAG_MISMATCH;
                    self.config.event_manager.trigger_event(event_data).await;

                    let source_e_tag = source_e_tag.clone().unwrap();
                    let target_e_tag = target_e_tag.clone().unwrap();

                    warn!(
                        key = &key,
                        source_e_tag = source_e_tag,
                        target_e_tag = target_e_tag,
                        message
                    );
                }
            } else {
                self.send_stats(ETagVerified {
                    key: key.to_string(),
                })
                .await;

                event_data.event_type = EventType::SYNC_ETAG_VERIFIED;
                self.config.event_manager.trigger_event(event_data).await;

                debug!(
                    key = &key,
                    source_e_tag = source_e_tag,
                    target_e_tag = target_e_tag,
                    "e_tag verified."
                );
            }
        }
    }

    // skipcq: RS-R1000
    async fn upload_parts(
        &mut self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        get_object_output_first_chunk: GetObjectOutput,
    ) -> Result<Vec<CompletedPart>> {
        let shared_source_version_id = get_object_output_first_chunk
            .version_id()
            .map(|v| v.to_string());
        // Parts 2..N are read only from the source object that the first chunk was read from.
        // Otherwise, an object overwritten during the transfer would be spliced from two objects.
        // A version ID alone does not pin it, because the "null" version of a versioning-suspended
        // bucket is overwritten in place. So the ETag is required even with a version ID.
        // With --server-side-copy, the part copies are pinned the same way, unless
        // --copy-source-if-match already pins them to the listed ETag.
        let shared_source_e_tag = if self.config.disable_multipart_source_if_match {
            None
        } else {
            get_object_output_first_chunk
                .e_tag()
                .map(|e_tag| e_tag.to_string())
        };
        let shared_multipart_etags = Arc::new(Mutex::new(Vec::new()));
        let shared_upload_parts = Arc::new(Mutex::new(Vec::new()));
        let shared_total_upload_size = Arc::new(Mutex::new(Vec::new()));

        let first_chunk_size = get_object_output_first_chunk.content_length().unwrap();
        let config_chunksize = self.config.transfer_config.multipart_chunksize as usize;
        let source_total_size = self.source_total_size as usize;
        let source_version_id = get_object_output_first_chunk
            .version_id()
            .map(|v| v.to_string());
        let full_object_checksum = self.config.full_object_checksum;

        let mut body = get_object_output_first_chunk.body.into_async_read();

        let mut upload_part_tasks = UploadPartTasks::new();
        for (part_number, offset) in
            (1_i32..).zip((0..self.source_total_size as usize).step_by(config_chunksize))
        {
            if self.cancellation_token.is_cancelled() {
                return Err(anyhow!(S3syncError::Cancelled));
            }

            let source = dyn_clone::clone_box(&*(self.source));
            let source_key = self.source_key.clone();
            let copy_source = if self.config.server_side_copy {
                self.source
                    .generate_copy_source_key(source_key.as_ref(), source_version_id.clone())
            } else {
                "".to_string()
            };
            // A 412 to the ETag of --copy-source-if-match fails the sync as before. A 412 to the
            // ETag of the first chunk means that the source was modified during the transfer.
            let pinned_to_first_chunk =
                self.copy_source_if_match.is_none() && shared_source_e_tag.is_some();
            let copy_source_if_match = self
                .copy_source_if_match
                .clone()
                .or_else(|| shared_source_e_tag.clone());
            let source_version_id = shared_source_version_id.clone();
            let source_e_tag = shared_source_e_tag.clone();
            let source_sse_c = self.config.source_sse_c.clone();
            let source_sse_c_key = self.config.source_sse_c_key.clone();
            let source_sse_c_key_string = self.config.source_sse_c_key.clone().key.clone();
            let source_sse_c_key_md5 = self.config.source_sse_c_key_md5.clone();

            let target = dyn_clone::clone_box(&*(self.client));
            let target_bucket = bucket.to_string();
            let target_key = key.to_string();
            let target_upload_id = upload_id.to_string();
            let target_sse_c = self.config.target_sse_c.clone();
            let target_sse_c_key = self.config.target_sse_c_key.clone().key.clone();
            let target_sse_c_key_md5 = self.config.target_sse_c_key_md5.clone();

            let chunksize = if offset + config_chunksize > source_total_size {
                source_total_size - offset
            } else {
                config_chunksize
            };

            let upload_parts = Arc::clone(&shared_upload_parts);
            let multipart_etags = Arc::clone(&shared_multipart_etags);
            let total_upload_size = Arc::clone(&shared_total_upload_size);

            let additional_checksum_mode = self.config.additional_checksum_mode.clone();
            let additional_checksum_algorithm = self.config.additional_checksum_algorithm.clone();
            let disable_payload_signing = self.config.disable_payload_signing;
            let multipart_chunksize = self.config.transfer_config.multipart_chunksize;
            let express_onezone_storage = self.express_onezone_storage;
            let disable_content_md5_header = self.config.disable_content_md5_header;
            let request_payer = self.request_payer.clone();
            let server_side_copy = self.config.server_side_copy;

            let stats_sender = self.stats_sender.clone();
            let event_manager = self.config.event_manager.clone();

            let mut buffer = if !server_side_copy {
                let mut buffer = Vec::<u8>::with_capacity(multipart_chunksize as usize);
                buffer.resize_with(chunksize, Default::default);
                buffer
            } else {
                Vec::new() // For server-side copy, we do not need to read the body.
            };

            // For the first part, we read the data from the supplied body.
            if part_number == 1 && !server_side_copy {
                let result = body.read_exact(buffer.as_mut_slice()).await;
                if let Err(e) = result {
                    warn!(
                        key = &source_key,
                        part_number = part_number,
                        "Failed to read data from the body: {e:?}"
                    );
                    return Err(anyhow!(S3syncError::DownloadForceRetryableError));
                }
            }

            let permit = self
                .config
                .clone()
                .target_client_config
                .unwrap()
                .parallel_upload_semaphore
                .acquire_owned()
                .await?;
            // The permit may have been released by a part of this object that failed.
            upload_part_tasks
                .fail_if_part_failed(&self.cancellation_token)
                .await?;
            let task: JoinHandle<Result<()>> = task::spawn(async move {
                let _permit = permit; // Keep the semaphore permit in scope
                let range = format!("bytes={}-{}", offset, offset + chunksize - 1);

                debug!(
                    key = &target_key,
                    part_number = part_number,
                    "upload_part() start. range = {range:?}",
                );

                let upload_size;
                // If the part number is greater than 1, we need to get the object from the source storage.
                if part_number > 1 {
                    if !server_side_copy {
                        let get_object_output = source
                            .get_object(
                                &source_key,
                                source_version_id.clone(),
                                additional_checksum_mode,
                                Some(range.clone()),
                                source_sse_c.clone(),
                                source_sse_c_key,
                                source_sse_c_key_md5.clone(),
                                source_e_tag,
                            )
                            .await
                            .context("source.get_object() failed.")?;
                        upload_size = get_object_output.content_length().unwrap();

                        verify_ranged_get_object_output(
                            &source_key,
                            &range,
                            &get_object_output,
                            source_total_size as u64,
                        )?;

                        let mut body = convert_to_buf_byte_stream_with_callback(
                            get_object_output.body.into_async_read(),
                            source.get_stats_sender().clone(),
                            source.get_rate_limit_bandwidth(),
                            None,
                            None,
                        )
                        .into_async_read();

                        let result = body.read_exact(buffer.as_mut_slice()).await;
                        if let Err(e) = result {
                            warn!(
                                key = &source_key,
                                part_number = part_number,
                                "Failed to read data from the body: {e:?}"
                            );
                            return Err(anyhow!(S3syncError::DownloadForceRetryableError));
                        }
                    } else {
                        upload_size = chunksize as i64;
                    }
                } else {
                    upload_size = first_chunk_size;
                }

                let md5_digest;
                let md5_digest_base64 = if need_md5_digest(
                    server_side_copy,
                    express_onezone_storage,
                    disable_content_md5_header,
                    &additional_checksum_algorithm,
                ) {
                    let md5_digest_raw = md5::compute(&buffer);
                    md5_digest = Some(md5_digest_raw);
                    Some(general_purpose::STANDARD.encode(md5_digest_raw.as_slice()))
                } else {
                    md5_digest = None;
                    None
                };
                let md5_digest_for_additional_checksum =
                    if additional_checksum_algorithm == Some(ChecksumAlgorithm::Md5) {
                        md5_digest_base64.clone()
                    } else {
                        None
                    };
                let content_md5 = if disable_content_md5_header || express_onezone_storage {
                    None
                } else {
                    md5_digest_base64.clone()
                };

                let checksum_crc32_base64 =
                    if additional_checksum_algorithm == Some(ChecksumAlgorithm::Crc32) {
                        let mut hasher =
                            AdditionalChecksum::new(ChecksumAlgorithm::Crc32, full_object_checksum);
                        hasher.update(buffer.as_slice());
                        Some(hasher.finalize())
                    } else {
                        None
                    };

                let checksum_crc32c_base64 = if additional_checksum_algorithm
                    == Some(ChecksumAlgorithm::Crc32C)
                {
                    let mut hasher =
                        AdditionalChecksum::new(ChecksumAlgorithm::Crc32C, full_object_checksum);
                    hasher.update(buffer.as_slice());
                    Some(hasher.finalize())
                } else {
                    None
                };

                let checksum_crc64nvme_base64 = if additional_checksum_algorithm
                    == Some(ChecksumAlgorithm::Crc64Nvme)
                {
                    let mut hasher =
                        AdditionalChecksum::new(ChecksumAlgorithm::Crc64Nvme, full_object_checksum);
                    hasher.update(buffer.as_slice());
                    Some(hasher.finalize())
                } else {
                    None
                };

                let checksum_sha1_base64 =
                    if additional_checksum_algorithm == Some(ChecksumAlgorithm::Sha1) {
                        let mut hasher =
                            AdditionalChecksum::new(ChecksumAlgorithm::Sha1, full_object_checksum);
                        hasher.update(buffer.as_slice());
                        Some(hasher.finalize())
                    } else {
                        None
                    };

                let checksum_sha256_base64 = if additional_checksum_algorithm
                    == Some(ChecksumAlgorithm::Sha256)
                {
                    let mut hasher =
                        AdditionalChecksum::new(ChecksumAlgorithm::Sha256, full_object_checksum);
                    hasher.update(buffer.as_slice());
                    Some(hasher.finalize())
                } else {
                    None
                };

                let checksum_xxhash128_base64 = if additional_checksum_algorithm
                    == Some(ChecksumAlgorithm::Xxhash128)
                {
                    let mut hasher =
                        AdditionalChecksum::new(ChecksumAlgorithm::Xxhash128, full_object_checksum);
                    hasher.update(buffer.as_slice());
                    Some(hasher.finalize())
                } else {
                    None
                };

                let checksum_xxhash3_base64 = if additional_checksum_algorithm
                    == Some(ChecksumAlgorithm::Xxhash3)
                {
                    let mut hasher =
                        AdditionalChecksum::new(ChecksumAlgorithm::Xxhash3, full_object_checksum);
                    hasher.update(buffer.as_slice());
                    Some(hasher.finalize())
                } else {
                    None
                };

                let checksum_xxhash64_base64 = if additional_checksum_algorithm
                    == Some(ChecksumAlgorithm::Xxhash64)
                {
                    let mut hasher =
                        AdditionalChecksum::new(ChecksumAlgorithm::Xxhash64, full_object_checksum);
                    hasher.update(buffer.as_slice());
                    Some(hasher.finalize())
                } else {
                    None
                };

                let checksum_sha512_base64 = if additional_checksum_algorithm
                    == Some(ChecksumAlgorithm::Sha512)
                {
                    let mut hasher =
                        AdditionalChecksum::new(ChecksumAlgorithm::Sha512, full_object_checksum);
                    hasher.update(buffer.as_slice());
                    Some(hasher.finalize())
                } else {
                    None
                };

                let upload_part_output;
                if !server_side_copy {
                    let builder = target
                        .upload_part()
                        .set_request_payer(request_payer)
                        .bucket(&target_bucket)
                        .key(&target_key)
                        .upload_id(target_upload_id.clone())
                        .part_number(part_number)
                        .set_content_md5(content_md5)
                        .set_checksum_md5(md5_digest_for_additional_checksum)
                        .set_checksum_crc32(checksum_crc32_base64)
                        .set_checksum_crc32_c(checksum_crc32c_base64)
                        .set_checksum_crc64_nvme(checksum_crc64nvme_base64)
                        .set_checksum_sha1(checksum_sha1_base64)
                        .set_checksum_sha256(checksum_sha256_base64)
                        .set_checksum_sha512(checksum_sha512_base64)
                        .set_checksum_xxhash128(checksum_xxhash128_base64)
                        .set_checksum_xxhash3(checksum_xxhash3_base64)
                        .set_checksum_xxhash64(checksum_xxhash64_base64)
                        .content_length(chunksize as i64)
                        .set_checksum_algorithm(additional_checksum_algorithm)
                        .set_sse_customer_algorithm(target_sse_c)
                        .set_sse_customer_key(target_sse_c_key)
                        .set_sse_customer_key_md5(target_sse_c_key_md5)
                        .body(ByteStream::from(buffer));

                    upload_part_output = if disable_payload_signing {
                        builder
                            .customize()
                            .disable_payload_signing()
                            .send()
                            .await
                            .context("aws_sdk_s3::client::Client upload_part() failed.")?
                    } else {
                        builder
                            .send()
                            .await
                            .context("aws_sdk_s3::client::Client upload_part() failed.")?
                    };

                    debug!(
                        key = &target_key,
                        part_number = part_number,
                        "upload_part() complete",
                    );

                    trace!(key = &target_key, "{upload_part_output:?}");

                    #[allow(clippy::unnecessary_unwrap)]
                    if md5_digest.is_some() {
                        let mut locked_multipart_etags = multipart_etags.lock().unwrap();
                        locked_multipart_etags.push(MutipartEtags {
                            digest: md5_digest.as_ref().unwrap().as_slice().to_vec(),
                            part_number,
                        });
                    }
                } else {
                    let upload_part_copy_output = target
                        .upload_part_copy()
                        .copy_source(copy_source)
                        .set_request_payer(request_payer)
                        .set_copy_source_range(Some(range))
                        .bucket(&target_bucket)
                        .key(&target_key)
                        .upload_id(target_upload_id.clone())
                        .part_number(part_number)
                        .set_copy_source_sse_customer_algorithm(source_sse_c)
                        .set_copy_source_sse_customer_key(source_sse_c_key_string)
                        .set_copy_source_sse_customer_key_md5(source_sse_c_key_md5)
                        .set_sse_customer_algorithm(target_sse_c)
                        .set_sse_customer_key(target_sse_c_key)
                        .set_sse_customer_key_md5(target_sse_c_key_md5)
                        .set_copy_source_if_match(copy_source_if_match.clone())
                        .send()
                        .await
                        .map_err(|e| {
                            map_upload_part_copy_error(&source_key, pinned_to_first_chunk, e)
                        })?;

                    debug!(
                        key = &target_key,
                        part_number = part_number,
                        copy_source_if_match = copy_source_if_match,
                        "upload_part_copy() complete",
                    );

                    trace!(key = &target_key, "{upload_part_copy_output:?}");

                    let _ =
                        stats_sender.send_blocking(SyncStatistics::SyncBytes(upload_size as u64));

                    upload_part_output =
                        convert_copy_to_upload_part_output(upload_part_copy_output);
                }

                let mut event_data = EventData::new(EventType::SYNC_WRITE);
                event_data.key = Some(target_key.clone());
                // skipcq: RS-W1070
                event_data.source_version_id = source_version_id.clone();
                event_data.source_size = Some(source_total_size as u64);
                event_data.upload_id = Some(target_upload_id.clone());
                event_data.part_number = Some(part_number as u64);
                event_data.byte_written = Some(upload_size as u64);
                event_manager.trigger_event(event_data).await;

                let mut upload_size_vec = total_upload_size.lock().unwrap();
                upload_size_vec.push(upload_size);

                let mut locked_upload_parts = upload_parts.lock().unwrap();
                locked_upload_parts.push(
                    CompletedPart::builder()
                        .e_tag(upload_part_output.e_tag().unwrap())
                        .set_checksum_sha256(
                            upload_part_output
                                .checksum_sha256()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_sha1(
                            upload_part_output
                                .checksum_sha1()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_crc32(
                            upload_part_output
                                .checksum_crc32()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_crc32_c(
                            upload_part_output
                                .checksum_crc32_c()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_crc64_nvme(
                            upload_part_output
                                .checksum_crc64_nvme()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_md5(
                            upload_part_output
                                .checksum_md5()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_sha512(
                            upload_part_output
                                .checksum_sha512()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_xxhash128(
                            upload_part_output
                                .checksum_xxhash128()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_xxhash3(
                            upload_part_output
                                .checksum_xxhash3()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_xxhash64(
                            upload_part_output
                                .checksum_xxhash64()
                                .map(|digest| digest.to_string()),
                        )
                        .part_number(part_number)
                        .build(),
                );

                trace!(
                    key = &target_key,
                    upload_id = &target_upload_id,
                    "{locked_upload_parts:?}"
                );

                Ok(())
            });

            upload_part_tasks.push(task);
        }

        upload_part_tasks.join_all(&self.cancellation_token).await?;

        let total_upload_size: i64 = shared_total_upload_size.lock().unwrap().iter().sum();
        if total_upload_size == self.source_total_size as i64 {
            debug!(
                key,
                total_upload_size, "multipart upload completed successfully."
            );
        } else {
            return Err(anyhow!(format!(
                "multipart upload size mismatch: key={key}, expected = {0}, actual {total_upload_size}",
                self.source_total_size
            )));
        }

        // Etags are concatenated in the order of part number. Otherwise, ETag verification will fail.
        let mut locked_multipart_etags = shared_multipart_etags.lock().unwrap();
        locked_multipart_etags.sort_by_key(|e| e.part_number);
        for etag in locked_multipart_etags.iter() {
            self.concatnated_md5_hash.append(&mut etag.digest.clone());
        }

        // CompletedParts must be sorted by part number. Otherwise, CompleteMultipartUpload will fail.
        let mut parts = shared_upload_parts.lock().unwrap().clone();
        parts.sort_by_key(|part| part.part_number.unwrap());
        Ok(parts)
    }

    // skipcq: RS-R1000
    async fn upload_parts_with_auto_chunksize(
        &mut self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        get_object_output_first_chunk: GetObjectOutput,
    ) -> Result<Vec<CompletedPart>> {
        let shared_source_version_id = get_object_output_first_chunk
            .version_id()
            .map(|v| v.to_string());
        // Parts 2..N are read only from the source object that the first chunk was read from.
        // Otherwise, an object overwritten during the transfer would be spliced from two objects.
        // A version ID alone does not pin it, because the "null" version of a versioning-suspended
        // bucket is overwritten in place. So the ETag is required even with a version ID.
        // With --server-side-copy, the part copies are pinned the same way, unless
        // --copy-source-if-match already pins them to the listed ETag.
        let shared_source_e_tag = if self.config.disable_multipart_source_if_match {
            None
        } else {
            get_object_output_first_chunk
                .e_tag()
                .map(|e_tag| e_tag.to_string())
        };
        let shared_multipart_etags = Arc::new(Mutex::new(Vec::new()));
        let shared_upload_parts = Arc::new(Mutex::new(Vec::new()));
        let shared_total_upload_size = Arc::new(Mutex::new(Vec::new()));

        let source_version_id = get_object_output_first_chunk
            .version_id()
            .map(|v| v.to_string());

        let first_chunk_size = get_object_output_first_chunk.content_length().unwrap();
        let mut body = get_object_output_first_chunk.body.into_async_read();

        let mut upload_part_tasks = UploadPartTasks::new();
        let mut part_number = 1;
        let mut offset = 0;

        let full_object_checksum = self.config.full_object_checksum;

        while part_number <= self.object_parts.as_ref().unwrap().len() as i32 {
            if self.cancellation_token.is_cancelled() {
                return Err(anyhow!(S3syncError::Cancelled));
            }

            let source = dyn_clone::clone_box(&*(self.source));
            let source_key = self.source_key.clone();
            let source_total_size = self.source_total_size as usize;
            let copy_source = if self.config.server_side_copy {
                self.source
                    .generate_copy_source_key(source_key.as_ref(), source_version_id.clone())
            } else {
                "".to_string()
            };
            // A 412 to the ETag of --copy-source-if-match fails the sync as before. A 412 to the
            // ETag of the first chunk means that the source was modified during the transfer.
            let pinned_to_first_chunk =
                self.copy_source_if_match.is_none() && shared_source_e_tag.is_some();
            let copy_source_if_match = self
                .copy_source_if_match
                .clone()
                .or_else(|| shared_source_e_tag.clone());
            let source_version_id = shared_source_version_id.clone();
            let source_e_tag = shared_source_e_tag.clone();
            let source_sse_c = self.config.source_sse_c.clone();
            let source_sse_c_key = self.config.source_sse_c_key.clone();
            let source_sse_c_key_string = self.config.source_sse_c_key.clone().key.clone();
            let source_sse_c_key_md5 = self.config.source_sse_c_key_md5.clone();

            let target = dyn_clone::clone_box(&*(self.client));
            let target_bucket = bucket.to_string();
            let target_key = key.to_string();
            let target_upload_id = upload_id.to_string();
            let target_sse_c = self.config.target_sse_c.clone();
            let target_sse_c_key = self.config.target_sse_c_key.clone().key.clone();
            let target_sse_c_key_md5 = self.config.target_sse_c_key_md5.clone();

            let object_part_chunksize = self
                .object_parts
                .as_ref()
                .unwrap()
                .get(part_number as usize - 1)
                .unwrap()
                .size()
                .unwrap();

            let upload_parts = Arc::clone(&shared_upload_parts);
            let multipart_etags = Arc::clone(&shared_multipart_etags);
            let total_upload_size = Arc::clone(&shared_total_upload_size);

            let additional_checksum_mode = self.config.additional_checksum_mode.clone();
            let additional_checksum_algorithm = self.config.additional_checksum_algorithm.clone();
            let disable_payload_signing = self.config.disable_payload_signing;
            let express_onezone_storage = self.express_onezone_storage;
            let disable_content_md5_header = self.config.disable_content_md5_header;
            let request_payer = self.request_payer.clone();
            let server_side_copy = self.config.server_side_copy;

            let stats_sender = self.stats_sender.clone();
            let event_manager = self.config.event_manager.clone();

            let mut buffer = if !server_side_copy {
                let mut buffer = Vec::<u8>::with_capacity(object_part_chunksize as usize);
                buffer.resize_with(object_part_chunksize as usize, Default::default);
                buffer
            } else {
                Vec::new() // For server-side copy, we do not need to read the body.
            };

            // For the first part, we read the data from the supplied body.
            if part_number == 1 && !server_side_copy {
                let result = body.read_exact(buffer.as_mut_slice()).await;
                if let Err(e) = result {
                    warn!(
                        key = &source_key,
                        part_number = part_number,
                        "Failed to read data from the body: {e:?}"
                    );
                    return Err(anyhow!(S3syncError::DownloadForceRetryableError));
                }
            }

            let permit = self
                .config
                .clone()
                .target_client_config
                .unwrap()
                .parallel_upload_semaphore
                .acquire_owned()
                .await?;
            // The permit may have been released by a part of this object that failed.
            upload_part_tasks
                .fail_if_part_failed(&self.cancellation_token)
                .await?;
            let task: JoinHandle<Result<()>> = task::spawn(async move {
                let _permit = permit; // Keep the semaphore permit in scope
                let range = format!("bytes={}-{}", offset, offset + object_part_chunksize - 1);

                debug!(
                    key = &target_key,
                    part_number = part_number,
                    "upload_part() start. range = {range:?}",
                );

                let upload_size;
                // If the part number is greater than 1, we need to get the object from the source storage.
                if part_number > 1 {
                    if !server_side_copy {
                        let get_object_output = source
                            .get_object(
                                &source_key,
                                source_version_id.clone(),
                                additional_checksum_mode,
                                Some(range.clone()),
                                source_sse_c.clone(),
                                source_sse_c_key.clone(),
                                source_sse_c_key_md5.clone(),
                                source_e_tag,
                            )
                            .await
                            .context("source.get_object() failed.")?;
                        upload_size = get_object_output.content_length().unwrap();

                        verify_ranged_get_object_output(
                            &source_key,
                            &range,
                            &get_object_output,
                            source_total_size as u64,
                        )?;

                        let mut body = convert_to_buf_byte_stream_with_callback(
                            get_object_output.body.into_async_read(),
                            source.get_stats_sender().clone(),
                            source.get_rate_limit_bandwidth(),
                            None,
                            None,
                        )
                        .into_async_read();

                        let result = body.read_exact(buffer.as_mut_slice()).await;
                        if let Err(e) = result {
                            warn!(
                                key = &source_key,
                                part_number = part_number,
                                "Failed to read data from the body: {e:?}"
                            );
                            return Err(anyhow!(S3syncError::DownloadForceRetryableError));
                        }
                    } else {
                        upload_size = object_part_chunksize;
                    }
                } else {
                    upload_size = first_chunk_size;
                }

                let md5_digest;
                let md5_digest_base64 = if need_md5_digest(
                    server_side_copy,
                    express_onezone_storage,
                    disable_content_md5_header,
                    &additional_checksum_algorithm,
                ) {
                    let md5_digest_raw = md5::compute(&buffer);
                    md5_digest = Some(md5_digest_raw);
                    Some(general_purpose::STANDARD.encode(md5_digest_raw.as_slice()))
                } else {
                    md5_digest = None;
                    None
                };
                let md5_digest_for_additional_checksum =
                    if additional_checksum_algorithm == Some(ChecksumAlgorithm::Md5) {
                        md5_digest_base64.clone()
                    } else {
                        None
                    };

                let content_md5 = if disable_content_md5_header || express_onezone_storage {
                    None
                } else {
                    md5_digest_base64.clone()
                };

                let checksum_crc32_base64 =
                    if additional_checksum_algorithm == Some(ChecksumAlgorithm::Crc32) {
                        let mut hasher =
                            AdditionalChecksum::new(ChecksumAlgorithm::Crc32, full_object_checksum);
                        hasher.update(buffer.as_slice());
                        Some(hasher.finalize())
                    } else {
                        None
                    };

                let checksum_crc32c_base64 = if additional_checksum_algorithm
                    == Some(ChecksumAlgorithm::Crc32C)
                {
                    let mut hasher =
                        AdditionalChecksum::new(ChecksumAlgorithm::Crc32C, full_object_checksum);
                    hasher.update(buffer.as_slice());
                    Some(hasher.finalize())
                } else {
                    None
                };

                let checksum_crc64nvme_base64 = if additional_checksum_algorithm
                    == Some(ChecksumAlgorithm::Crc64Nvme)
                {
                    let mut hasher =
                        AdditionalChecksum::new(ChecksumAlgorithm::Crc64Nvme, full_object_checksum);
                    hasher.update(buffer.as_slice());
                    Some(hasher.finalize())
                } else {
                    None
                };

                let checksum_sha1_base64 =
                    if additional_checksum_algorithm == Some(ChecksumAlgorithm::Sha1) {
                        let mut hasher =
                            AdditionalChecksum::new(ChecksumAlgorithm::Sha1, full_object_checksum);
                        hasher.update(buffer.as_slice());
                        Some(hasher.finalize())
                    } else {
                        None
                    };

                let checksum_sha256_base64 = if additional_checksum_algorithm
                    == Some(ChecksumAlgorithm::Sha256)
                {
                    let mut hasher =
                        AdditionalChecksum::new(ChecksumAlgorithm::Sha256, full_object_checksum);
                    hasher.update(buffer.as_slice());
                    Some(hasher.finalize())
                } else {
                    None
                };

                let checksum_xxhash128_base64 = if additional_checksum_algorithm
                    == Some(ChecksumAlgorithm::Xxhash128)
                {
                    let mut hasher =
                        AdditionalChecksum::new(ChecksumAlgorithm::Xxhash128, full_object_checksum);
                    hasher.update(buffer.as_slice());
                    Some(hasher.finalize())
                } else {
                    None
                };

                let checksum_xxhash3_base64 = if additional_checksum_algorithm
                    == Some(ChecksumAlgorithm::Xxhash3)
                {
                    let mut hasher =
                        AdditionalChecksum::new(ChecksumAlgorithm::Xxhash3, full_object_checksum);
                    hasher.update(buffer.as_slice());
                    Some(hasher.finalize())
                } else {
                    None
                };

                let checksum_xxhash64_base64 = if additional_checksum_algorithm
                    == Some(ChecksumAlgorithm::Xxhash64)
                {
                    let mut hasher =
                        AdditionalChecksum::new(ChecksumAlgorithm::Xxhash64, full_object_checksum);
                    hasher.update(buffer.as_slice());
                    Some(hasher.finalize())
                } else {
                    None
                };

                let checksum_sha512_base64 = if additional_checksum_algorithm
                    == Some(ChecksumAlgorithm::Sha512)
                {
                    let mut hasher =
                        AdditionalChecksum::new(ChecksumAlgorithm::Sha512, full_object_checksum);
                    hasher.update(buffer.as_slice());
                    Some(hasher.finalize())
                } else {
                    None
                };

                let upload_part_output;
                if !server_side_copy {
                    let builder = target
                        .upload_part()
                        .set_request_payer(request_payer)
                        .bucket(&target_bucket)
                        .key(&target_key)
                        .upload_id(target_upload_id.clone())
                        .part_number(part_number)
                        .set_content_md5(content_md5)
                        .set_checksum_md5(md5_digest_for_additional_checksum)
                        .set_checksum_crc32(checksum_crc32_base64)
                        .set_checksum_crc32_c(checksum_crc32c_base64)
                        .set_checksum_crc64_nvme(checksum_crc64nvme_base64)
                        .set_checksum_sha1(checksum_sha1_base64)
                        .set_checksum_sha256(checksum_sha256_base64)
                        .set_checksum_sha512(checksum_sha512_base64)
                        .set_checksum_xxhash128(checksum_xxhash128_base64)
                        .set_checksum_xxhash3(checksum_xxhash3_base64)
                        .set_checksum_xxhash64(checksum_xxhash64_base64)
                        .content_length(object_part_chunksize)
                        .set_checksum_algorithm(additional_checksum_algorithm)
                        .set_sse_customer_algorithm(target_sse_c)
                        .set_sse_customer_key(target_sse_c_key)
                        .set_sse_customer_key_md5(target_sse_c_key_md5)
                        .body(ByteStream::from(buffer));

                    upload_part_output = if disable_payload_signing {
                        builder
                            .customize()
                            .disable_payload_signing()
                            .send()
                            .await
                            .context("aws_sdk_s3::client::Client upload_part() failed.")?
                    } else {
                        builder
                            .send()
                            .await
                            .context("aws_sdk_s3::client::Client upload_part() failed.")?
                    };

                    debug!(
                        key = &target_key,
                        part_number = part_number,
                        "upload_part() complete",
                    );

                    trace!(key = &target_key, "{upload_part_output:?}");

                    if md5_digest.is_some() {
                        let mut locked_multipart_etags = multipart_etags.lock().unwrap();
                        #[allow(clippy::unnecessary_unwrap)]
                        locked_multipart_etags.push(MutipartEtags {
                            digest: md5_digest.as_ref().unwrap().as_slice().to_vec(),
                            part_number,
                        });
                    }
                } else {
                    let upload_part_copy_output = target
                        .upload_part_copy()
                        .copy_source(copy_source)
                        .set_request_payer(request_payer)
                        .set_copy_source_range(Some(range))
                        .bucket(&target_bucket)
                        .key(&target_key)
                        .upload_id(target_upload_id.clone())
                        .part_number(part_number)
                        .set_copy_source_sse_customer_algorithm(source_sse_c)
                        .set_copy_source_sse_customer_key(source_sse_c_key_string)
                        .set_copy_source_sse_customer_key_md5(source_sse_c_key_md5)
                        .set_sse_customer_algorithm(target_sse_c)
                        .set_sse_customer_key(target_sse_c_key)
                        .set_sse_customer_key_md5(target_sse_c_key_md5)
                        .set_copy_source_if_match(copy_source_if_match.clone())
                        .send()
                        .await
                        .map_err(|e| {
                            map_upload_part_copy_error(&source_key, pinned_to_first_chunk, e)
                        })?;

                    debug!(
                        key = &target_key,
                        part_number = part_number,
                        copy_source_if_match = copy_source_if_match,
                        "upload_part_copy() complete",
                    );

                    trace!(key = &target_key, "{upload_part_copy_output:?}");

                    let _ =
                        stats_sender.send_blocking(SyncStatistics::SyncBytes(upload_size as u64));

                    upload_part_output =
                        convert_copy_to_upload_part_output(upload_part_copy_output);
                }

                let mut event_data = EventData::new(EventType::SYNC_WRITE);
                event_data.key = Some(target_key.clone());
                // skipcq: RS-W1070
                event_data.source_version_id = source_version_id.clone();
                event_data.source_size = Some(source_total_size as u64);
                event_data.upload_id = Some(target_upload_id.clone());
                event_data.part_number = Some(part_number as u64);
                event_data.byte_written = Some(upload_size as u64);
                event_manager.trigger_event(event_data).await;

                let mut locked_upload_parts = upload_parts.lock().unwrap();
                locked_upload_parts.push(
                    CompletedPart::builder()
                        .e_tag(upload_part_output.e_tag().unwrap())
                        .set_checksum_sha256(
                            upload_part_output
                                .checksum_sha256()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_sha1(
                            upload_part_output
                                .checksum_sha1()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_crc32(
                            upload_part_output
                                .checksum_crc32()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_crc32_c(
                            upload_part_output
                                .checksum_crc32_c()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_crc64_nvme(
                            upload_part_output
                                .checksum_crc64_nvme()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_md5(
                            upload_part_output
                                .checksum_md5()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_sha512(
                            upload_part_output
                                .checksum_sha512()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_xxhash128(
                            upload_part_output
                                .checksum_xxhash128()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_xxhash3(
                            upload_part_output
                                .checksum_xxhash3()
                                .map(|digest| digest.to_string()),
                        )
                        .set_checksum_xxhash64(
                            upload_part_output
                                .checksum_xxhash64()
                                .map(|digest| digest.to_string()),
                        )
                        .part_number(part_number)
                        .build(),
                );

                let mut upload_size_vec = total_upload_size.lock().unwrap();
                upload_size_vec.push(upload_size);

                trace!(
                    key = &target_key,
                    upload_id = &target_upload_id,
                    "{locked_upload_parts:?}"
                );

                Ok(())
            });

            upload_part_tasks.push(task);

            offset += object_part_chunksize;
            part_number += 1;
        }

        upload_part_tasks.join_all(&self.cancellation_token).await?;

        let total_upload_size: i64 = shared_total_upload_size.lock().unwrap().iter().sum();
        if total_upload_size == self.source_total_size as i64 {
            debug!(
                key,
                total_upload_size, "multipart upload(auto-chunksize) completed successfully."
            );
        } else {
            return Err(anyhow!(format!(
                "multipart upload(auto-chunksize) size mismatch: key={key}, expected = {0}, actual {total_upload_size}",
                self.source_total_size
            )));
        }

        // Etags are concatenated in the order of part number. Otherwise, ETag verification will fail.
        let mut locked_multipart_etags = shared_multipart_etags.lock().unwrap();
        locked_multipart_etags.sort_by_key(|e| e.part_number);
        for etag in locked_multipart_etags.iter() {
            self.concatnated_md5_hash.append(&mut etag.digest.clone());
        }

        // CompletedParts must be sorted by part number. Otherwise, CompleteMultipartUpload will fail.
        let mut parts = shared_upload_parts.lock().unwrap().clone();
        parts.sort_by_key(|part| part.part_number.unwrap());
        Ok(parts)
    }

    // skipcq: RS-R1000
    async fn singlepart_upload(
        &mut self,
        bucket: &str,
        key: &str,
        mut get_object_output: GetObjectOutput,
    ) -> Result<PutObjectOutput> {
        let source_sse = get_object_output.server_side_encryption().cloned();
        let source_remote_storage = get_object_output.e_tag().is_some();
        let source_e_tag = get_object_output.e_tag().map(|e_tag| e_tag.to_string());
        let source_local_storage = source_e_tag.is_none();
        let mut source_checksum = self.source_additional_checksum.clone();
        let source_storage_class = get_object_output.storage_class().cloned();
        let source_version_id = get_object_output.version_id().map(|v| v.to_string());
        let source_last_modified = get_object_output.last_modified().copied();

        let full_object_checksum = self.config.full_object_checksum;
        // A ranged GetObject of the first chunk carries no checksum of the whole object, so the
        // algorithm the source checksum was read with comes first, like in multipart_upload().
        let source_checksum_algorithm = self
            .source_additional_checksum_algorithm
            .clone()
            .or_else(|| get_additional_checksum_algorithm(&get_object_output));

        let buffer = if !self.config.server_side_copy {
            // The source object may have been overwritten after it was listed. Then the body is
            // not the listed object, so it must not be uploaded, even partially. A retry compares
            // it with the same listed size, so it is not retried.
            if get_object_output.content_length() != Some(self.source_total_size as i64) {
                warn!(
                    key = &key,
                    content_length = get_object_output.content_length(),
                    source_total_size = self.source_total_size,
                    "the source object size does not match the listed size. \
                     the source object was modified after it was listed."
                );
                return Err(anyhow!(S3syncError::SourceObjectModified));
            }

            let mut body = get_object_output.body.into_async_read();
            get_object_output.body = ByteStream::from_static(b"");

            let mut buffer = Vec::<u8>::with_capacity(self.source_total_size as usize);
            buffer.resize_with(self.source_total_size as usize, Default::default);

            let result = body.read_exact(buffer.as_mut_slice()).await;
            if let Err(e) = result {
                warn!(key = &key, "Failed to read data from the body: {e:?}");
                return Err(anyhow!(S3syncError::DownloadForceRetryableError));
            }

            buffer
        } else {
            Vec::new() // For server-side copy, we do not need to read the body.
        };

        let md5_digest_base64 = if need_md5_digest(
            self.config.server_side_copy,
            self.express_onezone_storage,
            self.config.disable_content_md5_header,
            &self.config.additional_checksum_algorithm,
        ) {
            let md5_digest = md5::compute(&buffer);
            self.concatnated_md5_hash
                .append(&mut md5_digest.as_slice().to_vec());
            Some(general_purpose::STANDARD.encode(md5_digest.as_slice()))
        } else {
            None
        };
        let md5_digest_for_additional_checksum =
            if self.config.additional_checksum_algorithm == Some(ChecksumAlgorithm::Md5) {
                md5_digest_base64.clone()
            } else {
                None
            };
        let content_md5 = if self.config.disable_content_md5_header || self.express_onezone_storage
        {
            None
        } else {
            md5_digest_base64.clone()
        };

        let checksum_crc32_base64 =
            if self.config.additional_checksum_algorithm == Some(ChecksumAlgorithm::Crc32) {
                let mut hasher =
                    AdditionalChecksum::new(ChecksumAlgorithm::Crc32, full_object_checksum);
                hasher.update(buffer.as_slice());
                Some(hasher.finalize())
            } else {
                None
            };

        let checksum_crc32c_base64 =
            if self.config.additional_checksum_algorithm == Some(ChecksumAlgorithm::Crc32C) {
                let mut hasher =
                    AdditionalChecksum::new(ChecksumAlgorithm::Crc32C, full_object_checksum);
                hasher.update(buffer.as_slice());
                Some(hasher.finalize())
            } else {
                None
            };

        let checksum_crc64nvme_base64 =
            if self.config.additional_checksum_algorithm == Some(ChecksumAlgorithm::Crc64Nvme) {
                let mut hasher =
                    AdditionalChecksum::new(ChecksumAlgorithm::Crc64Nvme, full_object_checksum);
                hasher.update(buffer.as_slice());
                Some(hasher.finalize())
            } else {
                None
            };

        let checksum_sha1_base64 = if self.config.additional_checksum_algorithm
            == Some(ChecksumAlgorithm::Sha1)
        {
            let mut hasher = AdditionalChecksum::new(ChecksumAlgorithm::Sha1, full_object_checksum);
            hasher.update(buffer.as_slice());
            Some(hasher.finalize())
        } else {
            None
        };

        let checksum_sha256_base64 =
            if self.config.additional_checksum_algorithm == Some(ChecksumAlgorithm::Sha256) {
                let mut hasher =
                    AdditionalChecksum::new(ChecksumAlgorithm::Sha256, full_object_checksum);
                hasher.update(buffer.as_slice());
                Some(hasher.finalize())
            } else {
                None
            };

        let checksum_xxhash128_base64 =
            if self.config.additional_checksum_algorithm == Some(ChecksumAlgorithm::Xxhash128) {
                let mut hasher =
                    AdditionalChecksum::new(ChecksumAlgorithm::Xxhash128, full_object_checksum);
                hasher.update(buffer.as_slice());
                Some(hasher.finalize())
            } else {
                None
            };

        let checksum_xxhash3_base64 =
            if self.config.additional_checksum_algorithm == Some(ChecksumAlgorithm::Xxhash3) {
                let mut hasher =
                    AdditionalChecksum::new(ChecksumAlgorithm::Xxhash3, full_object_checksum);
                hasher.update(buffer.as_slice());
                Some(hasher.finalize())
            } else {
                None
            };

        let checksum_xxhash64_base64 =
            if self.config.additional_checksum_algorithm == Some(ChecksumAlgorithm::Xxhash64) {
                let mut hasher =
                    AdditionalChecksum::new(ChecksumAlgorithm::Xxhash64, full_object_checksum);
                hasher.update(buffer.as_slice());
                Some(hasher.finalize())
            } else {
                None
            };

        let checksum_sha512_base64 =
            if self.config.additional_checksum_algorithm == Some(ChecksumAlgorithm::Sha512) {
                let mut hasher =
                    AdditionalChecksum::new(ChecksumAlgorithm::Sha512, full_object_checksum);
                hasher.update(buffer.as_slice());
                Some(hasher.finalize())
            } else {
                None
            };

        let buffer_stream = ByteStream::from(buffer);

        let storage_class = if self.config.storage_class.is_none() {
            get_object_output.storage_class().cloned()
        } else {
            self.config.storage_class.clone()
        };

        let mut upload_metadata = UploadMetadata {
            acl: self.config.canned_acl.clone(),
            cache_control: if self.config.cache_control.is_none() {
                get_object_output
                    .cache_control()
                    .map(|value| value.to_string())
            } else {
                self.config.cache_control.clone()
            },
            content_disposition: if self.config.content_disposition.is_none() {
                get_object_output
                    .content_disposition()
                    .map(|value| value.to_string())
            } else {
                self.config.content_disposition.clone()
            },
            content_encoding: if self.config.content_encoding.is_none() {
                get_object_output
                    .content_encoding()
                    .map(|value| value.to_string())
            } else {
                self.config.content_encoding.clone()
            },
            content_language: if self.config.content_language.is_none() {
                get_object_output
                    .content_language()
                    .map(|value| value.to_string())
            } else {
                self.config.content_language.clone()
            },
            content_type: if self.config.content_type.is_none() {
                get_object_output
                    .content_type()
                    .map(|value| value.to_string())
            } else {
                self.config.content_type.clone()
            },
            expires: if self.config.expires.is_none() {
                let raw_expires_string = get_object_output.expires_string();
                let expires_string =
                    get_object_output
                        .expires_string()
                        .and_then(|expires_string| {
                            DateTime::from_str(expires_string, DateTimeFormat::HttpDate).ok()
                        });

                if raw_expires_string.is_some() && expires_string.is_none() {
                    self.send_stats(SyncWarning {
                        key: key.to_string(),
                    })
                    .await;
                    self.has_warning.store(true, Ordering::SeqCst);

                    let message = format!(
                        "Invalid expires value {}, falling back to None",
                        get_object_output.expires_string().unwrap_or_default()
                    );
                    warn!(key = &key, message);

                    let mut event_data = EventData::new(EventType::SYNC_WARNING);
                    event_data.key = Some(key.to_string());
                    event_data.message = Some(message.to_string());
                    self.config.event_manager.trigger_event(event_data).await;
                }
                expires_string
            } else {
                Some(DateTime::from_time(self.config.expires.unwrap()))
            },
            // --metadata is already applied by modify_metadata(), which also adds the s3sync origin metadata.
            metadata: get_object_output.metadata().cloned(),
            request_payer: self.request_payer.clone(),
            storage_class: storage_class.clone(),
            website_redirect_location: if self.config.website_redirect.is_none() {
                get_object_output
                    .website_redirect_location()
                    .map(|value| value.to_string())
            } else {
                self.config.website_redirect.clone()
            },
            tagging: self.tagging.clone(),
        };

        let callback_result = self
            .config
            .preprocess_manager
            .execute_preprocessing(key, &get_object_output, &mut upload_metadata)
            .await;
        if let Err(e) = callback_result {
            if is_callback_cancelled(&e) {
                debug!(
                    key = key,
                    "PreprocessCallback execute_preprocessing() cancelled. Skipping upload."
                );
                return Ok(PutObjectOutputBuilder::default().build());
            } else {
                return Err(e.context("PreprocessCallback before_upload() failed."));
            }
        }

        let put_object_output = if self.config.server_side_copy {
            let copy_source = self
                .source
                .generate_copy_source_key(self.source_key.as_ref(), source_version_id.clone());
            // The source object may have been overwritten after HeadObject. Then the copy is not
            // the object whose checksum is verified below, so the copy is pinned to the ETag of
            // HeadObject, like the part copies of a multipart upload, unless
            // --copy-source-if-match already pins it to the listed ETag.
            let pinned_source_e_tag = if self.config.disable_multipart_source_if_match {
                None
            } else {
                source_e_tag.clone()
            };
            // A 412 to the ETag of --copy-source-if-match fails as before. With --if-match or
            // --if-none-match, a 412 may also come from the target object, so it is not handled
            // as a modification of the source object.
            let pinned_to_head_object = self.copy_source_if_match.is_none()
                && pinned_source_e_tag.is_some()
                && self.if_match.is_none()
                && self.if_none_match.is_none();
            let copy_source_if_match = self.copy_source_if_match.clone().or(pinned_source_e_tag);
            let copy_object_output = self
                .client
                .copy_object()
                .copy_source(copy_source)
                .set_request_payer(upload_metadata.request_payer)
                .set_storage_class(upload_metadata.storage_class)
                .bucket(bucket)
                .key(key)
                .metadata_directive(MetadataDirective::Replace)
                .tagging_directive(TaggingDirective::Replace)
                .set_metadata(upload_metadata.metadata)
                .set_tagging(upload_metadata.tagging)
                .set_website_redirect_location(upload_metadata.website_redirect_location)
                .set_content_type(upload_metadata.content_type)
                .set_content_encoding(upload_metadata.content_encoding)
                .set_cache_control(upload_metadata.cache_control)
                .set_content_disposition(upload_metadata.content_disposition)
                .set_content_language(upload_metadata.content_language)
                .set_expires(upload_metadata.expires)
                .set_server_side_encryption(self.config.sse.clone())
                .set_ssekms_key_id(self.config.sse_kms_key_id.clone().id.clone())
                .set_sse_customer_algorithm(self.config.target_sse_c.clone())
                .set_sse_customer_key(self.config.target_sse_c_key.clone().key.clone())
                .set_sse_customer_key_md5(self.config.target_sse_c_key_md5.clone())
                .set_copy_source_sse_customer_algorithm(self.config.source_sse_c.clone())
                .set_copy_source_sse_customer_key(self.config.source_sse_c_key.clone().key.clone())
                .set_copy_source_sse_customer_key_md5(self.config.source_sse_c_key_md5.clone())
                .set_acl(upload_metadata.acl)
                .set_checksum_algorithm(self.config.additional_checksum_algorithm.as_ref().cloned())
                .set_copy_source_if_match(copy_source_if_match)
                .set_if_match(self.if_match.clone())
                .set_if_none_match(self.if_none_match.clone())
                .send()
                .await
                .map_err(|e| map_copy_object_error(&self.source_key, pinned_to_head_object, e))?;
            let _ = self
                .stats_sender
                .send_blocking(SyncStatistics::SyncBytes(self.source_total_size));
            convert_copy_to_put_object_output(copy_object_output, self.source_total_size as i64)
        } else {
            let builder = self
                .client
                .put_object()
                .set_request_payer(upload_metadata.request_payer)
                .set_storage_class(upload_metadata.storage_class)
                .bucket(bucket)
                .key(key)
                .content_length(self.source_total_size as i64)
                .body(buffer_stream)
                .set_metadata(upload_metadata.metadata)
                .set_tagging(upload_metadata.tagging)
                .set_website_redirect_location(upload_metadata.website_redirect_location)
                .set_content_md5(content_md5)
                .set_checksum_md5(md5_digest_for_additional_checksum)
                .set_checksum_crc32(checksum_crc32_base64)
                .set_checksum_crc32_c(checksum_crc32c_base64)
                .set_checksum_crc64_nvme(checksum_crc64nvme_base64)
                .set_checksum_sha1(checksum_sha1_base64)
                .set_checksum_sha256(checksum_sha256_base64)
                .set_checksum_sha512(checksum_sha512_base64)
                .set_checksum_xxhash128(checksum_xxhash128_base64)
                .set_checksum_xxhash3(checksum_xxhash3_base64)
                .set_checksum_xxhash64(checksum_xxhash64_base64)
                .set_content_type(upload_metadata.content_type)
                .set_content_encoding(upload_metadata.content_encoding)
                .set_cache_control(upload_metadata.cache_control)
                .set_content_disposition(upload_metadata.content_disposition)
                .set_content_language(upload_metadata.content_language)
                .set_expires(upload_metadata.expires)
                .set_server_side_encryption(self.config.sse.clone())
                .set_ssekms_key_id(self.config.sse_kms_key_id.clone().id.clone())
                .set_sse_customer_algorithm(self.config.target_sse_c.clone())
                .set_sse_customer_key(self.config.target_sse_c_key.clone().key.clone())
                .set_sse_customer_key_md5(self.config.target_sse_c_key_md5.clone())
                .set_acl(upload_metadata.acl)
                .set_checksum_algorithm(self.config.additional_checksum_algorithm.as_ref().cloned())
                .set_if_match(self.if_match.clone())
                .set_if_none_match(self.if_none_match.clone());

            if self.config.disable_payload_signing {
                builder
                    .customize()
                    .disable_payload_signing()
                    .send()
                    .await
                    .context("aws_sdk_s3::client::Client put_object() failed.")?
            } else {
                builder
                    .send()
                    .await
                    .context("aws_sdk_s3::client::Client put_object() failed.")?
            }
        };

        debug!(
            key = &key,
            if_match = &self.if_match.clone(),
            if_none_match = &self.if_none_match.clone(),
            copy_source_if_match = self.copy_source_if_match.clone(),
            "put_object() complete",
        );

        let mut event_data = EventData::new(EventType::SYNC_WRITE);
        event_data.key = Some(key.to_string());
        // skipcq: RS-W1070
        event_data.source_version_id = source_version_id.clone();
        event_data.source_size = Some(self.source_total_size);
        event_data.byte_written = Some(self.source_total_size); // Assuming the size is the same as source
        self.config.event_manager.trigger_event(event_data).await;

        let mut event_data = EventData::new(EventType::SYNC_COMPLETE);
        event_data.key = Some(key.to_string());
        // skipcq: RS-W1070
        event_data.source_version_id = source_version_id.clone();
        event_data.target_version_id = put_object_output.version_id().map(|v| v.to_string());
        // skipcq: RS-W1070
        event_data.source_etag = source_e_tag.clone();
        event_data.source_last_modified = get_object_output.last_modified().copied();
        event_data.source_size = Some(self.source_total_size);
        event_data.target_size = Some(self.source_total_size); // Assuming the size is the same as source
        self.config.event_manager.trigger_event(event_data).await;

        let source_e_tag = if source_local_storage {
            Some(self.generate_e_tag_hash(0))
        } else {
            source_e_tag
        };

        let mut target_e_tag = None;
        if !self.config.disable_etag_verify
            && !self.express_onezone_storage
            && !self.config.disable_content_md5_header
            && source_storage_class != Some(StorageClass::ExpressOnezone)
        {
            let target_sse = put_object_output.server_side_encryption().cloned();
            target_e_tag = put_object_output.e_tag().map(|e| e.to_string());

            self.verify_e_tag(
                key,
                &source_sse,
                source_remote_storage,
                &source_e_tag,
                &target_sse,
                &target_e_tag,
                source_version_id.clone(),
                put_object_output.version_id().map(|v| v.to_string()),
                source_last_modified,
                self.source_total_size,
                self.source_total_size, // Assuming the size is the same as source
            )
            .await;
        }

        if !self.config.disable_additional_checksum_verify {
            let target_checksum = get_additional_checksum_from_put_object_result(
                &put_object_output,
                self.config.additional_checksum_algorithm.as_ref().cloned(),
            );

            if self.config.enable_default_checksum
                && !source_local_storage
                && source_checksum_algorithm != Some(ChecksumAlgorithm::Crc64Nvme)
            {
                source_checksum = None;
            }

            self.validate_checksum(
                key,
                source_checksum,
                target_checksum,
                &source_e_tag,
                &target_e_tag,
                source_remote_storage,
                source_version_id,
                put_object_output.version_id().map(|v| v.to_string()),
                source_last_modified,
                self.source_total_size,
                self.source_total_size, // Assuming the size is the same as source
            )
            .await?;
        }

        Ok(put_object_output)
    }

    /// Returns whether the local source file is no longer the file that was read for the upload:
    /// its last modified time or its size has changed, or it cannot be found anymore.
    ///
    /// A modification that keeps both the last modified time and the size is not detected.
    async fn is_local_source_modified(
        &self,
        source_last_modified: Option<DateTime>,
        source_content_length: u64,
    ) -> bool {
        let head_object_result = self
            .source
            .head_object(
                &self.source_key,
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await;

        match head_object_result {
            Ok(head_object_output) => {
                head_object_output.last_modified().copied() != source_last_modified
                    || head_object_output.content_length() != Some(source_content_length as i64)
            }
            Err(e) => {
                debug!(
                    key = &self.source_key,
                    error = e.to_string(),
                    "failed to get the state of the local source file. it is handled as modified."
                );
                true
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn validate_checksum(
        &mut self,
        key: &str,
        source_checksum: Option<String>,
        target_checksum: Option<String>,
        source_e_tag: &Option<String>,
        target_e_tag: &Option<String>,
        source_remote_storage: bool,
        source_version_id: Option<String>,
        target_version_id: Option<String>,
        source_last_modified: Option<DateTime>,
        source_content_length: u64,
        target_content_length: u64,
    ) -> Result<()> {
        // Without a target algorithm, the target storage calculates no additional checksum, so
        // there is no verification to skip.
        if self.config.additional_checksum_mode.is_some()
            && self.config.additional_checksum_algorithm.is_some()
            && source_checksum.is_none()
        {
            // If default checksum is enabled, skip additional checksum verification
            // when the source checksum is not available CRC64NVME checksum (pre-2025 or CRC32 objects).
            // The same applies when the checksum mode was only enabled by default (an explicit
            // target algorithm or an Express One Zone target): the user did not ask for
            // verification, so a source object without a matching checksum is not worth a warning.
            if self.config.enable_default_checksum
                || self.config.additional_checksum_mode_by_default
            {
                return Ok(());
            }

            self.send_stats(SyncWarning {
                key: key.to_string(),
            })
            .await;
            self.has_warning.store(true, Ordering::SeqCst);

            let message = "additional checksum algorithm is different from the target storage. skip additional checksum verification.";
            warn!(key = &key, message);

            let mut event_data = EventData::new(EventType::SYNC_WARNING);
            event_data.key = Some(key.to_string());
            // skipcq: RS-W1070
            event_data.source_version_id = source_version_id.clone();
            // skipcq: RS-W1070
            event_data.target_version_id = target_version_id.clone();
            event_data.source_last_modified = source_last_modified;
            // skipcq: RS-W1070
            event_data.source_etag = source_e_tag.clone();
            event_data.source_size = Some(source_content_length);
            // skipcq: RS-W1070
            event_data.target_etag = target_e_tag.clone();
            event_data.target_size = Some(target_content_length);
            event_data.message = Some(message.to_string());
            self.config.event_manager.trigger_event(event_data).await;
        }

        #[allow(clippy::unnecessary_unwrap)]
        if target_checksum.is_some() && source_checksum.is_some() {
            let target_checksum = target_checksum.unwrap();
            let source_checksum = source_checksum.unwrap();

            // A full object checksum never matches a composite one. That happens when the source
            // object was uploaded with a single PutObject and the target with a multipart upload.
            // If the checksum mode was only enabled by default, the user did not ask for
            // verification, so that is not worth a warning.
            if self.config.additional_checksum_mode_by_default
                && crate::types::is_full_object_checksum(&Some(source_checksum.clone()))
                    != crate::types::is_full_object_checksum(&Some(target_checksum.clone()))
            {
                debug!(
                    key = &key,
                    target_checksum = target_checksum,
                    source_checksum = source_checksum,
                    "checksum types are different. skip additional checksum verification."
                );
                return Ok(());
            }

            let additional_checksum_algorithm = self
                .config
                .additional_checksum_algorithm
                .as_ref()
                .unwrap()
                .as_str();

            let mut event_data = EventData::new(EventType::UNDEFINED);
            event_data.key = Some(key.to_string());
            event_data.source_version_id = source_version_id;
            event_data.target_version_id = target_version_id;
            event_data.source_last_modified = source_last_modified;
            // skipcq: RS-W1070
            event_data.source_etag = source_e_tag.clone();
            event_data.source_size = Some(source_content_length);
            // skipcq: RS-W1070
            event_data.target_etag = target_e_tag.clone();
            event_data.target_size = Some(target_content_length);
            event_data.source_checksum = Some(source_checksum.clone());
            event_data.target_checksum = Some(target_checksum.clone());
            event_data.checksum_algorithm =
                Some(self.config.additional_checksum_algorithm.clone().unwrap());

            if target_checksum != source_checksum {
                if source_remote_storage
                    && is_multipart_upload_e_tag(source_e_tag)
                    && self.config.disable_multipart_verify
                {
                    debug!(
                        key = &key,
                        additional_checksum_algorithm = additional_checksum_algorithm,
                        target_checksum = target_checksum,
                        source_checksum = source_checksum,
                        "skip additional checksum verification."
                    );
                } else {
                    if self.config.additional_checksum_algorithm
                        == Some(ChecksumAlgorithm::Crc64Nvme)
                    {
                        event_data.event_type = EventType::SYNC_CHECKSUM_MISMATCH;
                        self.config.event_manager.trigger_event(event_data).await;

                        // The checksum of a local file is calculated before its body is read
                        // for the upload, so the file may have been modified in between. If
                        // it was, the mismatch does not fail the whole sync. But the upload is
                        // already committed: the object in the target storage does not match
                        // the source, and it is newer than the source, so the next run does not
                        // sync it by default. It is reported as a mismatch that needs a re-sync.
                        if !source_remote_storage
                            && self
                                .is_local_source_modified(
                                    source_last_modified,
                                    source_content_length,
                                )
                                .await
                        {
                            warn!(
                                key = &key,
                                additional_checksum_algorithm = additional_checksum_algorithm,
                                target_checksum = target_checksum,
                                source_checksum = source_checksum,
                                "full object checksum(CRC64NVME) mismatch. \
                                 the source file was modified during the transfer. \
                                 the object in the target storage does not match the source."
                            );
                            return Err(anyhow!(S3syncError::SourceObjectModifiedDuringUpload));
                        }

                        return Err(anyhow!(format!(
                            "full object checksum(CRC64NVME) mismatch: key={key}, algorithm={additional_checksum_algorithm}, target checksum={target_checksum}, source checksum={source_checksum}. file in the target storage may be corrupted."
                        )));
                    }

                    self.send_stats(SyncWarning {
                        key: key.to_string(),
                    })
                    .await;
                    self.has_warning.store(true, Ordering::SeqCst);

                    let message = if source_remote_storage
                        && is_multipart_upload_e_tag(source_e_tag)
                        && !self.is_auto_chunksize_enabled()
                    {
                        format!("{} {}", "additional checksum", MISMATCH_WARNING_WITH_HELP)
                    } else {
                        "additional checksum mismatch. file in the target storage may be corrupted."
                            .to_string()
                    };

                    event_data.event_type = EventType::SYNC_CHECKSUM_MISMATCH;
                    self.config.event_manager.trigger_event(event_data).await;

                    warn!(
                        key = &key,
                        additional_checksum_algorithm = additional_checksum_algorithm,
                        target_checksum = target_checksum,
                        source_checksum = source_checksum,
                        message
                    );
                }
            } else {
                self.send_stats(ChecksumVerified {
                    key: key.to_string(),
                })
                .await;

                event_data.event_type = EventType::SYNC_CHECKSUM_VERIFIED;
                self.config.event_manager.trigger_event(event_data).await;

                debug!(
                    key = &key,
                    additional_checksum_algorithm = additional_checksum_algorithm,
                    target_checksum = target_checksum,
                    source_checksum = source_checksum,
                    "additional checksum verified.",
                );
            }
        }
        Ok(())
    }

    fn generate_e_tag_hash(&self, parts_count: i64) -> String {
        generate_e_tag_hash(&self.concatnated_md5_hash, parts_count)
    }

    fn calculate_parts_count(&self, content_length: i64) -> i64 {
        calculate_parts_count(
            self.config.transfer_config.multipart_threshold as i64,
            self.config.transfer_config.multipart_chunksize as i64,
            content_length,
        )
    }

    async fn send_stats(&self, stats: SyncStatistics) {
        let _ = self.stats_sender.send(stats).await;
    }

    fn is_auto_chunksize_enabled(&self) -> bool {
        self.config.transfer_config.auto_chunksize && self.object_parts.is_some()
    }
}

// A 412 to a part copy pinned to the ETag of the first chunk means that the source object was
// modified during the transfer. The object is skipped and synced on the next run, like any other
// modification detected during the transfer. The syncer warns about the skipped object, so this is
// only logged at debug level.
fn map_upload_part_copy_error(
    source_key: &str,
    pinned_to_first_chunk: bool,
    e: SdkError<UploadPartCopyError, HttpResponse>,
) -> anyhow::Error {
    if pinned_to_first_chunk && e.raw_response().map(|r| r.status().as_u16()) == Some(412) {
        debug!(
            source_key = source_key,
            error = e.to_string(),
            "the source object has been modified during the transfer (copy-source-if-match failed). \
             if the source storage always rejects x-amz-copy-source-if-match, \
             use --disable-multipart-source-if-match."
        );
        return anyhow!(S3syncError::SourceObjectModified);
    }

    anyhow!(e)
}

// A 412 to a CopyObject pinned to the ETag of HeadObject means that the source object was modified
// after it was listed. Nothing was copied, so the object is skipped and synced on the next run.
fn map_copy_object_error(
    source_key: &str,
    pinned_to_head_object: bool,
    e: SdkError<CopyObjectError, HttpResponse>,
) -> anyhow::Error {
    if pinned_to_head_object && e.raw_response().map(|r| r.status().as_u16()) == Some(412) {
        debug!(
            source_key = source_key,
            error = e.to_string(),
            "the source object has been modified during the transfer (copy-source-if-match failed). \
             if the source storage always rejects x-amz-copy-source-if-match, \
             use --disable-multipart-source-if-match."
        );
        return anyhow!(S3syncError::SourceObjectModified);
    }

    anyhow!(e)
}

// The MD5 digest is used for the Content-MD5 header, the ETag verification and the MD5 additional checksum.
// Server-side copy does not read the body, so there is nothing to digest.
fn need_md5_digest(
    server_side_copy: bool,
    express_onezone_storage: bool,
    disable_content_md5_header: bool,
    additional_checksum_algorithm: &Option<ChecksumAlgorithm>,
) -> bool {
    if server_side_copy {
        return false;
    }

    (!express_onezone_storage && !disable_content_md5_header)
        || *additional_checksum_algorithm == Some(ChecksumAlgorithm::Md5)
}

// The maximum number of parts of a multipart upload in S3.
const MAX_MULTIPART_PARTS_COUNT: u64 = 10_000;

// An upload with more parts than S3 allows fails at the part over the limit, and every retry fails
// in the same way. So it must fail before the multipart upload is created.
// The chunk size is not raised automatically, because it changes the ETag of the target object.
fn check_multipart_parts_count(key: &str, source_total_size: u64, chunksize: u64) -> Result<()> {
    let parts_count = source_total_size.div_ceil(chunksize);
    if parts_count <= MAX_MULTIPART_PARTS_COUNT {
        return Ok(());
    }

    let minimum_chunksize = source_total_size.div_ceil(MAX_MULTIPART_PARTS_COUNT);
    let message = format!(
        "the object requires {parts_count} parts, but S3 allows at most {MAX_MULTIPART_PARTS_COUNT} parts \
         in a multipart upload: key={key}, object size={source_total_size} bytes, \
         multipart chunksize={chunksize} bytes. \
         Please specify a larger --multipart-chunksize (at least {minimum_chunksize} bytes)."
    );
    error!(key = key, message);
    Err(anyhow!(message))
}

fn calculate_parts_count(
    multipart_threshold: i64,
    multipart_chunksize: i64,
    content_length: i64,
) -> i64 {
    if content_length < multipart_threshold {
        return 0;
    }

    if content_length % multipart_chunksize == 0 {
        return content_length / multipart_chunksize;
    }

    (content_length / multipart_chunksize) + 1
}

pub fn get_additional_checksum_from_put_object_result(
    put_object_output: &PutObjectOutput,
    checksum_algorithm: Option<ChecksumAlgorithm>,
) -> Option<String> {
    checksum_algorithm.as_ref()?;

    match checksum_algorithm.unwrap() {
        ChecksumAlgorithm::Sha256 => put_object_output
            .checksum_sha256()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Sha1 => put_object_output
            .checksum_sha1()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Crc32 => put_object_output
            .checksum_crc32()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Crc32C => put_object_output
            .checksum_crc32_c()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Crc64Nvme => put_object_output
            .checksum_crc64_nvme()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Md5 => put_object_output
            .checksum_md5()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Sha512 => put_object_output
            .checksum_sha512()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Xxhash128 => put_object_output
            .checksum_xxhash128()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Xxhash3 => put_object_output
            .checksum_xxhash3()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Xxhash64 => put_object_output
            .checksum_xxhash64()
            .map(|checksum| checksum.to_string()),
        _ => {
            panic!("unknown algorithm")
        }
    }
}

pub fn get_additional_checksum_from_multipart_upload_result(
    complete_multipart_upload_result: &CompleteMultipartUploadOutput,
    checksum_algorithm: Option<ChecksumAlgorithm>,
) -> Option<String> {
    checksum_algorithm.as_ref()?;

    match checksum_algorithm.unwrap() {
        ChecksumAlgorithm::Sha256 => complete_multipart_upload_result
            .checksum_sha256()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Sha1 => complete_multipart_upload_result
            .checksum_sha1()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Crc32 => complete_multipart_upload_result
            .checksum_crc32()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Crc32C => complete_multipart_upload_result
            .checksum_crc32_c()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Crc64Nvme => complete_multipart_upload_result
            .checksum_crc64_nvme()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Md5 => complete_multipart_upload_result
            .checksum_md5()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Sha512 => complete_multipart_upload_result
            .checksum_sha512()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Xxhash128 => complete_multipart_upload_result
            .checksum_xxhash128()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Xxhash3 => complete_multipart_upload_result
            .checksum_xxhash3()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Xxhash64 => complete_multipart_upload_result
            .checksum_xxhash64()
            .map(|checksum| checksum.to_string()),
        _ => {
            panic!("unknown algorithm")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::StorageFactory;
    use crate::storage::parse_range_header_string;
    use crate::storage::s3::fake_s3::{FakeResponse, FakeS3, RecordedRequest};
    use aws_sdk_s3::primitives::DateTime;
    use tracing_subscriber::EnvFilter;

    // Reports when the task that owns it has stopped, whether it finished or was aborted.
    struct StoppedFlag(Arc<AtomicBool>);

    impl Drop for StoppedFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn spawn_never_ending_part_task(tasks: &mut UploadPartTasks) -> Arc<AtomicBool> {
        let stopped = Arc::new(AtomicBool::new(false));
        let stopped_flag = StoppedFlag(stopped.clone());
        tasks.push(task::spawn(async move {
            let _stopped_flag = stopped_flag;
            std::future::pending::<()>().await;
            Ok(())
        }));
        stopped
    }

    #[tokio::test]
    async fn upload_part_tasks_join_all_succeeds() {
        let mut tasks = UploadPartTasks::new();
        tasks.push(task::spawn(async { Ok(()) }));
        tasks.push(task::spawn(async { Ok(()) }));

        let cancellation_token = crate::types::token::create_pipeline_cancellation_token();
        assert!(tasks.join_all(&cancellation_token).await.is_ok());
    }

    #[tokio::test]
    async fn upload_part_tasks_failed_part_stops_other_parts() {
        let mut tasks = UploadPartTasks::new();
        let stopped = spawn_never_ending_part_task(&mut tasks);
        tasks.push(task::spawn(async { Err(anyhow!("upload_part() failed.")) }));

        let cancellation_token = crate::types::token::create_pipeline_cancellation_token();
        let result = tasks.join_all(&cancellation_token).await;

        assert_eq!(result.unwrap_err().to_string(), "upload_part() failed.");
        // No waiting here: join_all() returns only after the other part has stopped.
        assert!(stopped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn upload_part_tasks_fail_if_part_failed_stops_other_parts() {
        let mut tasks = UploadPartTasks::new();
        let cancellation_token = crate::types::token::create_pipeline_cancellation_token();

        // Nothing has been started, or nothing has finished yet.
        assert!(tasks.fail_if_part_failed(&cancellation_token).await.is_ok());
        let stopped = spawn_never_ending_part_task(&mut tasks);
        assert!(tasks.fail_if_part_failed(&cancellation_token).await.is_ok());
        assert!(!stopped.load(Ordering::SeqCst));

        // A succeeded part does not fail the attempt.
        let succeeded = task::spawn(async { Ok(()) });
        while !succeeded.is_finished() {
            tokio::task::yield_now().await;
        }
        tasks.push(succeeded);
        assert!(tasks.fail_if_part_failed(&cancellation_token).await.is_ok());
        assert!(!stopped.load(Ordering::SeqCst));

        let failed = task::spawn(async { Err(anyhow!("upload_part() failed.")) });
        while !failed.is_finished() {
            tokio::task::yield_now().await;
        }
        tasks.push(failed);
        let result = tasks.fail_if_part_failed(&cancellation_token).await;

        assert_eq!(result.unwrap_err().to_string(), "upload_part() failed.");
        assert!(stopped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn upload_part_tasks_cancellation_stops_other_parts() {
        let mut tasks = UploadPartTasks::new();
        let stopped = spawn_never_ending_part_task(&mut tasks);
        tasks.push(task::spawn(async { Ok(()) }));

        let cancellation_token = crate::types::token::create_pipeline_cancellation_token();
        cancellation_token.cancel();
        let result = tasks.join_all(&cancellation_token).await;

        let error = result.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<S3syncError>(),
            Some(S3syncError::Cancelled)
        ));
        assert!(stopped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn upload_part_tasks_drop_aborts_parts() {
        let mut tasks = UploadPartTasks::new();
        let stopped = spawn_never_ending_part_task(&mut tasks);

        drop(tasks);

        let part_stopped = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !stopped.load(Ordering::SeqCst) {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(part_stopped.is_ok());
    }

    // Every checksum field has a distinct value, so reading a wrong field is detected.
    const ALL_ADDITIONAL_CHECKSUMS: [(ChecksumAlgorithm, &str); 10] = [
        (ChecksumAlgorithm::Crc32, "crc32"),
        (ChecksumAlgorithm::Crc32C, "crc32c"),
        (ChecksumAlgorithm::Crc64Nvme, "crc64nvme"),
        (ChecksumAlgorithm::Sha1, "sha1"),
        (ChecksumAlgorithm::Sha256, "sha256"),
        (ChecksumAlgorithm::Sha512, "sha512"),
        (ChecksumAlgorithm::Md5, "md5"),
        (ChecksumAlgorithm::Xxhash128, "xxhash128"),
        (ChecksumAlgorithm::Xxhash3, "xxhash3"),
        (ChecksumAlgorithm::Xxhash64, "xxhash64"),
    ];

    #[test]
    fn get_additional_checksum_from_put_object_result_all_algorithms_test() {
        init_dummy_tracing_subscriber();

        let put_object_output = PutObjectOutput::builder()
            .checksum_crc32("crc32")
            .checksum_crc32_c("crc32c")
            .checksum_crc64_nvme("crc64nvme")
            .checksum_sha1("sha1")
            .checksum_sha256("sha256")
            .checksum_sha512("sha512")
            .checksum_md5("md5")
            .checksum_xxhash128("xxhash128")
            .checksum_xxhash3("xxhash3")
            .checksum_xxhash64("xxhash64")
            .build();

        for (algorithm, expected) in ALL_ADDITIONAL_CHECKSUMS {
            assert_eq!(
                get_additional_checksum_from_put_object_result(
                    &put_object_output,
                    Some(algorithm.clone())
                ),
                Some(expected.to_string()),
                "{algorithm}"
            );
        }

        assert!(get_additional_checksum_from_put_object_result(&put_object_output, None).is_none());

        let empty = PutObjectOutput::builder().build();
        for (algorithm, _) in ALL_ADDITIONAL_CHECKSUMS {
            assert!(
                get_additional_checksum_from_put_object_result(&empty, Some(algorithm.clone()))
                    .is_none(),
                "{algorithm}"
            );
        }
    }

    #[test]
    #[should_panic(expected = "unknown algorithm")]
    fn get_additional_checksum_from_put_object_result_unknown_algorithm_panic_test() {
        init_dummy_tracing_subscriber();

        let _ = get_additional_checksum_from_put_object_result(
            &PutObjectOutput::builder().build(),
            Some(ChecksumAlgorithm::from("UNKNOWN")),
        );
    }

    #[test]
    fn get_additional_checksum_from_multipart_upload_result_all_algorithms_test() {
        init_dummy_tracing_subscriber();

        let complete_multipart_upload_output = CompleteMultipartUploadOutput::builder()
            .checksum_crc32("crc32")
            .checksum_crc32_c("crc32c")
            .checksum_crc64_nvme("crc64nvme")
            .checksum_sha1("sha1")
            .checksum_sha256("sha256")
            .checksum_sha512("sha512")
            .checksum_md5("md5")
            .checksum_xxhash128("xxhash128")
            .checksum_xxhash3("xxhash3")
            .checksum_xxhash64("xxhash64")
            .build();

        for (algorithm, expected) in ALL_ADDITIONAL_CHECKSUMS {
            assert_eq!(
                get_additional_checksum_from_multipart_upload_result(
                    &complete_multipart_upload_output,
                    Some(algorithm.clone())
                ),
                Some(expected.to_string()),
                "{algorithm}"
            );
        }

        assert!(
            get_additional_checksum_from_multipart_upload_result(
                &complete_multipart_upload_output,
                None
            )
            .is_none()
        );

        let empty = CompleteMultipartUploadOutput::builder().build();
        for (algorithm, _) in ALL_ADDITIONAL_CHECKSUMS {
            assert!(
                get_additional_checksum_from_multipart_upload_result(
                    &empty,
                    Some(algorithm.clone())
                )
                .is_none(),
                "{algorithm}"
            );
        }
    }

    #[test]
    #[should_panic(expected = "unknown algorithm")]
    fn get_additional_checksum_from_multipart_upload_result_unknown_algorithm_panic_test() {
        init_dummy_tracing_subscriber();

        let _ = get_additional_checksum_from_multipart_upload_result(
            &CompleteMultipartUploadOutput::builder().build(),
            Some(ChecksumAlgorithm::from("UNKNOWN")),
        );
    }

    #[test]
    fn need_md5_digest_test() {
        init_dummy_tracing_subscriber();

        let md5 = Some(ChecksumAlgorithm::Md5);
        let sha256 = Some(ChecksumAlgorithm::Sha256);

        // Content-MD5 header.
        assert!(need_md5_digest(false, false, false, &None));
        assert!(need_md5_digest(false, false, false, &sha256));
        assert!(!need_md5_digest(false, true, false, &None));
        assert!(!need_md5_digest(false, false, true, &sha256));

        // MD5 additional checksum is needed even if Content-MD5 is not sent.
        assert!(need_md5_digest(false, true, false, &md5));
        assert!(need_md5_digest(false, false, true, &md5));
        assert!(need_md5_digest(false, true, true, &md5));

        // Server-side copy never reads the body, so there is nothing to digest.
        assert!(!need_md5_digest(true, false, false, &None));
        assert!(!need_md5_digest(true, false, false, &md5));
        assert!(!need_md5_digest(true, true, true, &md5));
    }

    #[test]
    fn update_versioning_metadata_with_new() {
        init_dummy_tracing_subscriber();

        let mut get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs(0))
            .version_id("version1")
            .build();

        get_object_output = UploadManager::update_versioning_metadata(get_object_output).unwrap();
        assert_eq!(
            get_object_output
                .metadata()
                .as_ref()
                .unwrap()
                .get(S3SYNC_ORIGIN_VERSION_ID_METADATA_KEY)
                .unwrap(),
            "version1"
        );
        assert_eq!(
            get_object_output
                .metadata()
                .as_ref()
                .unwrap()
                .get(S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY)
                .unwrap(),
            "1970-01-01T00:00:00+00:00"
        );
    }

    #[test]
    fn update_versioning_metadata_with_update() {
        init_dummy_tracing_subscriber();

        let mut get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs(0))
            .version_id("version1")
            .metadata("mykey", "myvalue")
            .build();

        get_object_output = UploadManager::update_versioning_metadata(get_object_output).unwrap();
        assert_eq!(
            get_object_output
                .metadata()
                .as_ref()
                .unwrap()
                .get("mykey")
                .unwrap(),
            "myvalue"
        );
        assert_eq!(
            get_object_output
                .metadata()
                .as_ref()
                .unwrap()
                .get(S3SYNC_ORIGIN_VERSION_ID_METADATA_KEY)
                .unwrap(),
            "version1"
        );
        assert_eq!(
            get_object_output
                .metadata()
                .as_ref()
                .unwrap()
                .get(S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY)
                .unwrap(),
            "1970-01-01T00:00:00+00:00"
        );
    }

    #[test]
    fn update_versioning_metadata_without_version_id() {
        init_dummy_tracing_subscriber();

        let mut get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs(0))
            .metadata("mykey", "myvalue")
            .build();

        get_object_output = UploadManager::update_versioning_metadata(get_object_output).unwrap();
        assert_eq!(get_object_output.metadata().as_ref().unwrap().len(), 1);
        assert_eq!(
            get_object_output.metadata().unwrap().get("mykey").unwrap(),
            "myvalue"
        );
    }

    #[test]
    fn modify_last_modified_metadata_with_new() {
        init_dummy_tracing_subscriber();

        let mut get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs(0))
            .build();
        get_object_output =
            UploadManager::modify_last_modified_metadata(get_object_output).unwrap();

        assert_eq!(
            get_object_output
                .metadata()
                .unwrap()
                .get(S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY)
                .unwrap(),
            "1970-01-01T00:00:00+00:00"
        );
    }

    #[test]
    fn modify_last_modified_metadata_with_update() {
        init_dummy_tracing_subscriber();

        let mut get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs(0))
            .metadata("key1", "value1")
            .build();
        get_object_output =
            UploadManager::modify_last_modified_metadata(get_object_output).unwrap();

        assert_eq!(
            get_object_output
                .metadata()
                .unwrap()
                .get(S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY)
                .unwrap(),
            "1970-01-01T00:00:00+00:00"
        );
        assert_eq!(
            get_object_output.metadata().unwrap().get("key1").unwrap(),
            "value1"
        );
    }

    fn build_config(extra_args: &[&str]) -> Config {
        let mut args = vec!["s3sync"];
        args.extend_from_slice(extra_args);
        args.extend_from_slice(&["s3://source-bucket", "s3://target-bucket"]);
        Config::try_from(crate::config::args::parse_from_args(args).unwrap()).unwrap()
    }

    #[test]
    fn modify_metadata_with_metadata_option_and_versioning() {
        init_dummy_tracing_subscriber();

        let config = build_config(&["--metadata", "key1=value1", "--enable-versioning"]);
        let get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs(0))
            .version_id("version1")
            .metadata("source_key", "source_value")
            .build();

        let get_object_output = UploadManager::modify_metadata(&config, get_object_output).unwrap();
        let metadata = get_object_output.metadata().unwrap();

        assert_eq!(metadata.len(), 3);
        assert_eq!(metadata.get("key1").unwrap(), "value1");
        assert_eq!(
            metadata.get(S3SYNC_ORIGIN_VERSION_ID_METADATA_KEY).unwrap(),
            "version1"
        );
        assert_eq!(
            metadata
                .get(S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY)
                .unwrap(),
            "1970-01-01T00:00:00+00:00"
        );
    }

    #[test]
    fn modify_metadata_with_metadata_option_and_put_last_modified_metadata() {
        init_dummy_tracing_subscriber();

        let config = build_config(&["--metadata", "key1=value1", "--put-last-modified-metadata"]);
        let get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs(0))
            .metadata("source_key", "source_value")
            .build();

        let get_object_output = UploadManager::modify_metadata(&config, get_object_output).unwrap();
        let metadata = get_object_output.metadata().unwrap();

        assert_eq!(metadata.len(), 2);
        assert_eq!(metadata.get("key1").unwrap(), "value1");
        assert_eq!(
            metadata
                .get(S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY)
                .unwrap(),
            "1970-01-01T00:00:00+00:00"
        );
    }

    #[test]
    fn modify_metadata_with_metadata_option_only() {
        init_dummy_tracing_subscriber();

        let config = build_config(&["--metadata", "key1=value1"]);
        let get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs(0))
            .version_id("version1")
            .metadata("source_key", "source_value")
            .build();

        let get_object_output = UploadManager::modify_metadata(&config, get_object_output).unwrap();
        let metadata = get_object_output.metadata().unwrap();

        assert_eq!(metadata.len(), 1);
        assert_eq!(metadata.get("key1").unwrap(), "value1");
    }

    #[test]
    fn calculate_parts_count_test() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            calculate_parts_count(8 * 1024 * 1024, 8 * 1024 * 1024, 8 * 1024 * 1024),
            1
        );

        assert_eq!(
            calculate_parts_count(8 * 1024 * 1024, 8 * 1024 * 1024, (8 * 1024 * 1024) - 1),
            0
        );

        assert_eq!(
            calculate_parts_count(8 * 1024 * 1024, 8 * 1024 * 1024, 16 * 1024 * 1024),
            2
        );

        assert_eq!(
            calculate_parts_count(8 * 1024 * 1024, 8 * 1024 * 1024, (16 * 1024 * 1024) + 1),
            3
        );
    }

    #[test]
    fn last_modified_metadata_out_of_range_returns_error() {
        init_dummy_tracing_subscriber();

        let get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs(40_000_000_000_000))
            .build();
        assert!(UploadManager::modify_last_modified_metadata(get_object_output).is_err());

        let get_object_output = GetObjectOutput::builder()
            .version_id("version1")
            .last_modified(DateTime::from_secs(40_000_000_000_000))
            .build();
        assert!(UploadManager::update_versioning_metadata(get_object_output).is_err());
    }

    const FAKE_S3_SOURCE_E_TAG: &str = "\"0123456789abcdef0123456789abcdef\"";
    const FAKE_S3_TARGET_E_TAG: &str = "\"fedcba9876543210fedcba9876543210\"";
    const FAKE_S3_ERROR_RESPONSE: &str =
        "<Error><Code>InternalError</Code><Message>fake error</Message></Error>";

    fn build_fake_s3_config(fake_s3: &FakeS3, extra_args: &[&str]) -> Config {
        let mut args = vec![
            "s3sync",
            "--source-access-key",
            "source_access_key",
            "--source-secret-access-key",
            "source_secret_access_key",
            "--source-region",
            "us-east-1",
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
        Config::try_from(crate::config::args::parse_from_args(args).unwrap()).unwrap()
    }

    // Builds an UploadManager whose target is the fake S3 endpoint and whose source is an S3 bucket.
    async fn build_fake_s3_upload_manager(
        config: Config,
        source_total_size: u64,
        if_match: Option<String>,
    ) -> UploadManager {
        build_fake_s3_upload_manager_with_object_parts(config, source_total_size, if_match, None)
            .await
    }

    async fn build_fake_s3_upload_manager_with_object_parts(
        config: Config,
        source_total_size: u64,
        if_match: Option<String>,
        object_parts: Option<Vec<ObjectPart>>,
    ) -> UploadManager {
        let cancellation_token = crate::types::token::create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();
        let has_warning = Arc::new(AtomicBool::new(false));

        let source = crate::storage::s3::S3StorageFactory::create(
            config.clone(),
            config.source.clone(),
            cancellation_token.clone(),
            stats_sender.clone(),
            config.source_client_config.clone(),
            None,
            None,
            None,
            has_warning.clone(),
            None,
        )
        .await;
        let client = config
            .target_client_config
            .as_ref()
            .unwrap()
            .create_client()
            .await;

        UploadManager::new(
            Arc::new(client),
            config,
            None,
            cancellation_token,
            stats_sender,
            None,
            object_parts,
            false,
            source,
            "source-key".to_string(),
            source_total_size,
            None,
            None,
            if_match,
            None,
            None,
            has_warning,
        )
    }

    // Validates an object whose source checksum cannot be compared with the target checksum and
    // returns whether a warning was reported.
    async fn validate_checksum_without_source_checksum_warns(extra_args: &[&str]) -> bool {
        validate_checksum_without_source_checksum_warns_with(extra_args, |_| {}).await
    }

    async fn validate_checksum_without_source_checksum_warns_with(
        extra_args: &[&str],
        modify_config: impl FnOnce(&mut Config),
    ) -> bool {
        let fake_s3 = FakeS3::start(|_| (500, "")).await;
        let mut config = build_fake_s3_config(&fake_s3, extra_args);
        modify_config(&mut config);
        let mut upload_manager = build_fake_s3_upload_manager(config, 1024, None).await;

        upload_manager
            .validate_checksum(
                "key",
                None,
                None,
                &Some("\"0123456789abcdef0123456789abcdef-2\"".to_string()),
                &Some("\"0123456789abcdef0123456789abcdef-2\"".to_string()),
                true,
                None,
                None,
                None,
                1024,
                1024,
            )
            .await
            .unwrap();

        assert!(fake_s3.requests().is_empty());
        upload_manager.has_warning.load(Ordering::SeqCst)
    }

    #[tokio::test]
    async fn validate_checksum_without_target_algorithm_does_not_warn() {
        init_dummy_tracing_subscriber();

        // The target calculates no additional checksum, so there is nothing to verify.
        assert!(
            !validate_checksum_without_source_checksum_warns(&["--enable-additional-checksum"])
                .await
        );
    }

    #[tokio::test]
    async fn validate_checksum_with_different_target_algorithm_warns() {
        init_dummy_tracing_subscriber();

        assert!(
            validate_checksum_without_source_checksum_warns(&[
                "--enable-additional-checksum",
                "--additional-checksum-algorithm",
                "SHA256",
            ])
            .await
        );
    }

    #[tokio::test]
    async fn validate_checksum_with_mode_enabled_by_default_does_not_warn() {
        init_dummy_tracing_subscriber();

        // The fake endpoint turns the defaults off, so the state of an S3 to S3 sync with an
        // explicit algorithm and the checksum mode enabled by default is set directly.
        assert!(
            !validate_checksum_without_source_checksum_warns_with(
                &["--additional-checksum-algorithm", "SHA256"],
                |config| {
                    config.additional_checksum_mode =
                        Some(aws_sdk_s3::types::ChecksumMode::Enabled);
                    config.additional_checksum_mode_by_default = true;
                    assert!(!config.enable_default_checksum);
                },
            )
            .await
        );
    }

    // Validates an object with the given source and target checksums and returns whether a
    // warning was reported.
    async fn validate_checksum_warns_with(
        extra_args: &[&str],
        modify_config: impl FnOnce(&mut Config),
        source_checksum: &str,
        target_checksum: &str,
    ) -> bool {
        let fake_s3 = FakeS3::start(|_| (500, "")).await;
        let mut config = build_fake_s3_config(&fake_s3, extra_args);
        modify_config(&mut config);
        let mut upload_manager = build_fake_s3_upload_manager(config, 1024, None).await;

        upload_manager
            .validate_checksum(
                "key",
                Some(source_checksum.to_string()),
                Some(target_checksum.to_string()),
                &Some("\"0123456789abcdef0123456789abcdef\"".to_string()),
                &Some("\"0123456789abcdef0123456789abcdef-3\"".to_string()),
                true,
                None,
                None,
                None,
                1024,
                1024,
            )
            .await
            .unwrap();

        assert!(fake_s3.requests().is_empty());
        upload_manager.has_warning.load(Ordering::SeqCst)
    }

    const LOCAL_SOURCE_BODY: &[u8] = b"data";

    // Validates a CRC64NVME checksum mismatch of an object from an S3 source and returns the error.
    async fn validate_crc64nvme_checksum_mismatch_with_remote_source() -> anyhow::Error {
        let fake_s3 = FakeS3::start(|_| (500, "")).await;
        let config =
            build_fake_s3_config(&fake_s3, &["--additional-checksum-algorithm", "CRC64NVME"]);
        let mut upload_manager = build_fake_s3_upload_manager(config, 1024, None).await;

        let error = upload_manager
            .validate_checksum(
                "key",
                Some("ZfX5vT9m/o8=".to_string()),
                Some("AAAAAAAAAAA=".to_string()),
                &Some("\"0123456789abcdef0123456789abcdef\"".to_string()),
                &Some("\"0123456789abcdef0123456789abcdef\"".to_string()),
                true,
                None,
                None,
                None,
                1024,
                1024,
            )
            .await
            .unwrap_err();

        assert!(fake_s3.requests().is_empty());
        error
    }

    // Validates a CRC64NVME checksum mismatch of a local file and returns the error.
    //
    // The file was read for the upload with the size and the last modified time that
    // `source_state` returns for the file as it is now, and `modify_source` runs before the
    // validation, like a modification during the transfer.
    async fn validate_crc64nvme_checksum_mismatch_with_local_source(
        source_state: impl FnOnce(&std::path::Path) -> (DateTime, u64),
        modify_source: impl FnOnce(&std::path::Path),
    ) -> anyhow::Error {
        let fake_s3 = FakeS3::start(|_| (500, "")).await;
        let config =
            build_fake_s3_config(&fake_s3, &["--additional-checksum-algorithm", "CRC64NVME"]);

        let source_dir = tempfile::tempdir().unwrap();
        let source_path = source_dir.path().join("source-key");
        std::fs::write(&source_path, LOCAL_SOURCE_BODY).unwrap();
        let (source_last_modified, source_size) = source_state(&source_path);

        let mut upload_manager =
            build_fake_s3_upload_manager(config.clone(), source_size, None).await;
        let (stats_sender, _) = async_channel::unbounded();
        upload_manager.source = crate::storage::local::LocalStorageFactory::create(
            config,
            // A key is appended to the path of the storage as it is.
            crate::types::StoragePath::Local(source_dir.path().join("")),
            crate::types::token::create_pipeline_cancellation_token(),
            stats_sender,
            None,
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        modify_source(&source_path);

        let error = upload_manager
            .validate_checksum(
                "key",
                Some("ZfX5vT9m/o8=".to_string()),
                Some("AAAAAAAAAAA=".to_string()),
                &None,
                &Some("\"0123456789abcdef0123456789abcdef\"".to_string()),
                false,
                None,
                None,
                Some(source_last_modified),
                source_size,
                source_size,
            )
            .await
            .unwrap_err();

        assert!(fake_s3.requests().is_empty());
        error
    }

    fn current_local_source_state(path: &std::path::Path) -> (DateTime, u64) {
        let metadata = std::fs::metadata(path).unwrap();
        (DateTime::from(metadata.modified().unwrap()), metadata.len())
    }

    fn assert_crc64nvme_checksum_mismatch(error: &anyhow::Error) {
        assert!(!crate::types::error::is_source_object_modified_error(error));
        assert!(
            error
                .to_string()
                .contains("full object checksum(CRC64NVME) mismatch"),
            "{error:?}"
        );
    }

    // The checksum of a local file is calculated before its body is read for the upload. If the
    // file has another last modified time after a mismatch, it was modified in between. The upload
    // is already committed, so it is not reported as skipped, but as a mismatch that needs a
    // re-sync, and it does not fail the whole sync.
    #[tokio::test]
    async fn validate_checksum_crc64nvme_mismatch_with_modified_local_source_needs_resync() {
        init_dummy_tracing_subscriber();

        let error = validate_crc64nvme_checksum_mismatch_with_local_source(
            current_local_source_state,
            |path| {
                let file = std::fs::File::options().write(true).open(path).unwrap();
                file.set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1))
                    .unwrap();
            },
        )
        .await;

        assert_source_object_modified_during_upload(&error);
    }

    #[tokio::test]
    async fn validate_checksum_crc64nvme_mismatch_with_resized_local_source_needs_resync() {
        init_dummy_tracing_subscriber();

        // The last modified time is restored, so only the size shows the modification.
        let error = validate_crc64nvme_checksum_mismatch_with_local_source(
            current_local_source_state,
            |path| {
                let modified = std::fs::metadata(path).unwrap().modified().unwrap();
                std::fs::write(path, b"data5").unwrap();
                let file = std::fs::File::options().write(true).open(path).unwrap();
                file.set_modified(modified).unwrap();
            },
        )
        .await;

        assert_source_object_modified_during_upload(&error);
    }

    #[tokio::test]
    async fn validate_checksum_crc64nvme_mismatch_with_removed_local_source_needs_resync() {
        init_dummy_tracing_subscriber();

        let error = validate_crc64nvme_checksum_mismatch_with_local_source(
            current_local_source_state,
            |path| std::fs::remove_file(path).unwrap(),
        )
        .await;

        assert_source_object_modified_during_upload(&error);
    }

    // Nothing shows that the file was modified, so the mismatch fails the sync.
    #[tokio::test]
    async fn validate_checksum_crc64nvme_mismatch_with_unmodified_local_source_is_error() {
        init_dummy_tracing_subscriber();

        let error = validate_crc64nvme_checksum_mismatch_with_local_source(
            current_local_source_state,
            |_| {},
        )
        .await;

        assert_crc64nvme_checksum_mismatch(&error);
    }

    #[tokio::test]
    async fn validate_checksum_crc64nvme_mismatch_with_remote_source_is_error() {
        init_dummy_tracing_subscriber();

        let error = validate_crc64nvme_checksum_mismatch_with_remote_source().await;

        assert_crc64nvme_checksum_mismatch(&error);
    }

    fn enable_checksum_mode_by_default(config: &mut Config) {
        config.additional_checksum_mode = Some(aws_sdk_s3::types::ChecksumMode::Enabled);
        config.additional_checksum_mode_by_default = true;
    }

    // A source object uploaded with a single PutObject has a full object checksum, and the
    // target uploaded with a multipart upload has a composite one. They never match, so with
    // the checksum mode enabled only by default, that is not reported as a mismatch.
    #[tokio::test]
    async fn validate_checksum_with_mode_enabled_by_default_skips_different_checksum_types() {
        init_dummy_tracing_subscriber();

        assert!(
            !validate_checksum_warns_with(
                &["--additional-checksum-algorithm", "CRC32"],
                enable_checksum_mode_by_default,
                "AAAAAA==",
                "BBBBBB==-3",
            )
            .await
        );
    }

    #[tokio::test]
    async fn validate_checksum_with_mode_enabled_by_default_warns_on_same_checksum_type() {
        init_dummy_tracing_subscriber();

        assert!(
            validate_checksum_warns_with(
                &["--additional-checksum-algorithm", "CRC32"],
                enable_checksum_mode_by_default,
                "AAAAAA==",
                "BBBBBB==",
            )
            .await
        );
    }

    // With --enable-additional-checksum, the user asked for verification, so checksums that
    // cannot be compared are still reported.
    #[tokio::test]
    async fn validate_checksum_with_explicit_mode_warns_on_different_checksum_types() {
        init_dummy_tracing_subscriber();

        assert!(
            validate_checksum_warns_with(
                &[
                    "--enable-additional-checksum",
                    "--additional-checksum-algorithm",
                    "CRC32",
                ],
                |_| {},
                "AAAAAA==",
                "BBBBBB==-3",
            )
            .await
        );
    }

    fn build_source_get_object_output(body: Vec<u8>) -> GetObjectOutput {
        GetObjectOutput::builder()
            .e_tag(FAKE_S3_SOURCE_E_TAG)
            .content_length(body.len() as i64)
            .last_modified(DateTime::from_secs(1_700_000_000))
            .body(ByteStream::from(body))
            .build()
    }

    fn respond_to_copy_object(_request: &RecordedRequest) -> (u16, &'static str) {
        (
            200,
            "<CopyObjectResult><ETag>&quot;0123456789abcdef0123456789abcdef&quot;</ETag>\
             <LastModified>2026-01-01T00:00:00.000Z</LastModified></CopyObjectResult>",
        )
    }

    #[tokio::test]
    async fn singlepart_server_side_copy_sends_if_match() {
        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start(respond_to_copy_object).await;
        let config = build_fake_s3_config(&fake_s3, &["--server-side-copy", "--if-match"]);
        let mut upload_manager =
            build_fake_s3_upload_manager(config, 4, Some(FAKE_S3_TARGET_E_TAG.to_string())).await;

        upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(b"data".to_vec()),
            )
            .await
            .unwrap();

        let requests = fake_s3.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "PUT");
        assert!(requests[0].target.starts_with("/target-bucket/target-key"));
        assert_eq!(
            requests[0].header("x-amz-copy-source"),
            Some("source-bucket/source-key")
        );
        // Without this header, the target object is overwritten unconditionally.
        assert_eq!(requests[0].header("if-match"), Some(FAKE_S3_TARGET_E_TAG));
    }

    #[tokio::test]
    async fn singlepart_server_side_copy_without_if_match_sends_no_if_match() {
        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start(respond_to_copy_object).await;
        let config = build_fake_s3_config(&fake_s3, &["--server-side-copy"]);
        let mut upload_manager = build_fake_s3_upload_manager(config, 4, None).await;

        upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(b"data".to_vec()),
            )
            .await
            .unwrap();

        let requests = fake_s3.requests();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].header("x-amz-copy-source").is_some());
        assert_eq!(requests[0].header("if-match"), None);
    }

    fn respond_to_copy_object_with_precondition_failed(
        _request: &RecordedRequest,
    ) -> (u16, &'static str) {
        (
            412,
            "<Error><Code>PreconditionFailed</Code>\
             <Message>At least one of the pre-conditions you specified did not hold</Message></Error>",
        )
    }

    // Runs a single CopyObject and returns its result with the recorded requests.
    async fn run_singlepart_server_side_copy(
        respond: fn(&RecordedRequest) -> (u16, &'static str),
        extra_args: &[&str],
        if_match: Option<String>,
        copy_source_if_match: Option<String>,
    ) -> (Result<PutObjectOutput>, Vec<RecordedRequest>) {
        let fake_s3 = FakeS3::start(respond).await;
        let mut args = vec!["--server-side-copy"];
        args.extend(extra_args);
        let config = build_fake_s3_config(&fake_s3, &args);
        let mut upload_manager = build_fake_s3_upload_manager(config, 4, if_match).await;
        upload_manager.copy_source_if_match = copy_source_if_match;

        let result = upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(b"data".to_vec()),
            )
            .await;

        (result, fake_s3.requests())
    }

    // The source object may be overwritten between HeadObject and CopyObject, so the copy is
    // pinned to the ETag of HeadObject.
    #[tokio::test]
    async fn singlepart_server_side_copy_pins_copy_to_head_object_e_tag() {
        init_dummy_tracing_subscriber();

        let (result, requests) =
            run_singlepart_server_side_copy(respond_to_copy_object, &[], None, None).await;

        result.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].header("x-amz-copy-source-if-match"),
            Some(FAKE_S3_SOURCE_E_TAG)
        );
    }

    #[tokio::test]
    async fn singlepart_server_side_copy_prefers_copy_source_if_match() {
        init_dummy_tracing_subscriber();

        let (result, requests) = run_singlepart_server_side_copy(
            respond_to_copy_object,
            &[],
            None,
            Some(FAKE_S3_TARGET_E_TAG.to_string()),
        )
        .await;

        result.unwrap();
        assert_eq!(
            requests[0].header("x-amz-copy-source-if-match"),
            Some(FAKE_S3_TARGET_E_TAG)
        );
    }

    #[tokio::test]
    async fn singlepart_server_side_copy_with_disabled_source_if_match_is_not_pinned() {
        init_dummy_tracing_subscriber();

        let (result, requests) = run_singlepart_server_side_copy(
            respond_to_copy_object,
            &["--disable-multipart-source-if-match"],
            None,
            None,
        )
        .await;

        result.unwrap();
        assert_eq!(requests[0].header("x-amz-copy-source-if-match"), None);
    }

    #[tokio::test]
    async fn singlepart_server_side_copy_precondition_failed_is_source_object_modified() {
        // The log is enabled so that the hint of the debug log is evaluated.
        let _guard = set_trace_subscriber();

        let (result, requests) = run_singlepart_server_side_copy(
            respond_to_copy_object_with_precondition_failed,
            &[],
            None,
            None,
        )
        .await;

        assert_eq!(requests.len(), 1);
        assert_source_object_modified(&result.unwrap_err());
    }

    // A 412 to the listed ETag of --copy-source-if-match fails as before.
    #[tokio::test]
    async fn singlepart_server_side_copy_copy_source_if_match_failed_is_not_source_object_modified()
    {
        init_dummy_tracing_subscriber();

        let (result, _) = run_singlepart_server_side_copy(
            respond_to_copy_object_with_precondition_failed,
            &[],
            None,
            Some(FAKE_S3_TARGET_E_TAG.to_string()),
        )
        .await;

        let error = result.unwrap_err();
        assert!(error.downcast_ref::<S3syncError>().is_none(), "{error:?}");
    }

    // With --if-match, a 412 may come from the target object, so it is not handled as a
    // modification of the source object.
    #[tokio::test]
    async fn singlepart_server_side_copy_precondition_failed_with_if_match_is_not_source_object_modified()
     {
        init_dummy_tracing_subscriber();

        let (result, requests) = run_singlepart_server_side_copy(
            respond_to_copy_object_with_precondition_failed,
            &["--if-match"],
            Some(FAKE_S3_TARGET_E_TAG.to_string()),
            None,
        )
        .await;

        assert_eq!(
            requests[0].header("x-amz-copy-source-if-match"),
            Some(FAKE_S3_SOURCE_E_TAG)
        );
        let error = result.unwrap_err();
        assert!(error.downcast_ref::<S3syncError>().is_none(), "{error:?}");
    }

    // CreateMultipartUpload succeeds, and UploadPart and AbortMultipartUpload fail.
    fn respond_with_failing_part_and_abort(request: &RecordedRequest) -> (u16, &'static str) {
        if request.method == "POST" && request.target.ends_with("?uploads") {
            return (
                200,
                "<InitiateMultipartUploadResult><Bucket>target-bucket</Bucket><Key>target-key</Key>\
                 <UploadId>fake-upload-id</UploadId></InitiateMultipartUploadResult>",
            );
        }

        (500, FAKE_S3_ERROR_RESPONSE)
    }

    #[tokio::test]
    async fn multipart_upload_keeps_upload_error_when_abort_fails() {
        init_dummy_tracing_subscriber();

        const SOURCE_SIZE: usize = 5 * 1024 * 1024;

        let fake_s3 = FakeS3::start(respond_with_failing_part_and_abort).await;
        let config = build_fake_s3_config(
            &fake_s3,
            &[
                "--multipart-threshold",
                "5MiB",
                "--multipart-chunksize",
                "5MiB",
            ],
        );
        let mut upload_manager =
            build_fake_s3_upload_manager(config, SOURCE_SIZE as u64, None).await;

        let error = upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(vec![0u8; SOURCE_SIZE]),
            )
            .await
            .unwrap_err();

        // The upload error decides whether the object is force-retried, so the failed abort
        // must not replace it.
        let error_chain = format!("{error:?}");
        assert!(error_chain.contains("upload_parts() failed."));
        assert!(!error_chain.contains("abort_multipart_upload() failed."));

        let requests = fake_s3.requests();
        assert!(
            requests.iter().any(|request| request.method == "PUT"
                && request.target.contains("uploadId=fake-upload-id"))
        );
        // The abort was attempted, and it was the last request.
        let last_request = requests.last().unwrap();
        assert_eq!(last_request.method, "DELETE");
        assert!(last_request.target.contains("uploadId=fake-upload-id"));
    }

    #[tokio::test]
    async fn multipart_upload_stops_starting_parts_after_a_part_failed() {
        init_dummy_tracing_subscriber();

        const PART_SIZE: usize = 5 * 1024 * 1024;
        const PARTS_COUNT: usize = 8;

        // Every UploadPartCopy fails.
        let fake_s3 = FakeS3::start(respond_with_failing_part_and_abort).await;
        let config = build_fake_s3_config(
            &fake_s3,
            &[
                "--server-side-copy",
                "--multipart-threshold",
                "5MiB",
                "--multipart-chunksize",
                "5MiB",
                "--max-parallel-uploads",
                "1",
            ],
        );
        let mut upload_manager =
            build_fake_s3_upload_manager(config, (PART_SIZE * PARTS_COUNT) as u64, None).await;

        let error = upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(vec![0u8; PART_SIZE]),
            )
            .await
            .unwrap_err();
        assert!(format!("{error:?}").contains("upload_parts() failed."));

        // The first part failed, so the remaining parts of the object are not transferred.
        let part_requests = fake_s3
            .requests()
            .iter()
            .filter(|request| request.method == "PUT" && request.target.contains("partNumber="))
            .count();
        assert_eq!(part_requests, 1);
    }

    const MIB5: usize = 5 * 1024 * 1024;

    // Answers PutObject, and multipart upload requests, with success.
    fn respond_to_upload(request: &RecordedRequest) -> FakeResponse {
        if request.method == "POST" && request.target.ends_with("?uploads") {
            return FakeResponse::xml(
                200,
                "<InitiateMultipartUploadResult><Bucket>target-bucket</Bucket><Key>target-key</Key>\
                 <UploadId>fake-upload-id</UploadId></InitiateMultipartUploadResult>",
            );
        }
        if request.method == "POST" {
            return FakeResponse::xml(
                200,
                "<CompleteMultipartUploadResult><Bucket>target-bucket</Bucket><Key>target-key</Key>\
                 <ETag>&quot;fedcba9876543210fedcba9876543210-2&quot;</ETag></CompleteMultipartUploadResult>",
            );
        }
        if request.method == "DELETE" {
            return FakeResponse::xml(204, "");
        }

        FakeResponse::xml(200, "").with_header("ETag", FAKE_S3_TARGET_E_TAG)
    }

    // Answers a ranged GetObject of the source with the requested range, reporting
    // `source_object_size` as the complete length of the source object.
    fn respond_to_ranged_get_object(
        request: &RecordedRequest,
        source_object_size: u64,
        source_e_tag: &str,
    ) -> FakeResponse {
        let (start, end) = parse_range_header_string(request.header("range").unwrap()).unwrap();
        FakeResponse {
            status: 206,
            headers: vec![
                (
                    "Content-Range".to_string(),
                    format!("bytes {start}-{end}/{source_object_size}"),
                ),
                ("ETag".to_string(), source_e_tag.to_string()),
                (
                    "Last-Modified".to_string(),
                    "Wed, 01 Jan 2025 00:00:00 GMT".to_string(),
                ),
            ],
            body: vec![0u8; (end - start + 1) as usize],
        }
    }

    fn build_fake_s3_source_and_target_config(fake_s3: &FakeS3, extra_args: &[&str]) -> Config {
        let mut args = vec![
            "--source-endpoint-url",
            fake_s3.endpoint_url.as_str(),
            "--source-force-path-style",
        ];
        args.extend_from_slice(extra_args);
        build_fake_s3_config(fake_s3, &args)
    }

    fn assert_source_object_modified(error: &anyhow::Error) {
        assert_eq!(
            error.downcast_ref::<S3syncError>(),
            Some(&S3syncError::SourceObjectModified),
            "{error:?}"
        );
    }

    fn assert_source_object_modified_during_upload(error: &anyhow::Error) {
        assert_eq!(
            error.downcast_ref::<S3syncError>(),
            Some(&S3syncError::SourceObjectModifiedDuringUpload),
            "{error:?}"
        );
        assert!(!crate::types::error::is_source_object_modified_error(error));
    }

    fn has_complete_multipart_upload(fake_s3: &FakeS3) -> bool {
        fake_s3
            .requests()
            .iter()
            .any(|request| request.method == "POST" && request.target.contains("uploadId"))
    }

    #[tokio::test]
    async fn singlepart_upload_fails_when_source_is_larger_than_listed() {
        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start_with(respond_to_upload).await;
        let config = build_fake_s3_config(&fake_s3, &[]);
        // The source object was listed with 4 bytes, but has been overwritten with 5 bytes.
        let mut upload_manager = build_fake_s3_upload_manager(config, 4, None).await;

        let error = upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(b"data5".to_vec()),
            )
            .await
            .unwrap_err();

        assert_source_object_modified(&error);
        // Nothing has been uploaded.
        assert!(fake_s3.requests().is_empty());
    }

    // A ranged GetObject of the first chunk carries no checksum of the whole object, so the
    // algorithm of the source checksum must not be read from its headers: the source checksum,
    // which was read with HeadObject, would be dropped, and the verification silently skipped.
    #[tokio::test]
    async fn singlepart_upload_verifies_default_checksum_when_first_chunk_has_no_checksum() {
        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start_with(|_| {
            FakeResponse::xml(200, "")
                .with_header("ETag", FAKE_S3_TARGET_E_TAG)
                .with_header("x-amz-checksum-crc64nvme", "AAAAAAAAAAA=")
        })
        .await;
        // The fake endpoint turns the defaults off, so the state of a default sync is set directly.
        let mut config = build_fake_s3_config(
            &fake_s3,
            &[
                "--additional-checksum-algorithm",
                "CRC64NVME",
                "--disable-etag-verify",
            ],
        );
        enable_checksum_mode_by_default(&mut config);
        config.enable_default_checksum = true;

        let mut upload_manager = build_fake_s3_upload_manager(config, 4, None).await;
        upload_manager.source_additional_checksum = Some("ZfX5vT9m/o8=".to_string());
        upload_manager.source_additional_checksum_algorithm = Some(ChecksumAlgorithm::Crc64Nvme);

        let error = upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(b"data".to_vec()),
            )
            .await
            .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("full object checksum(CRC64NVME) mismatch"),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn multipart_upload_fails_when_part_content_range_total_differs() {
        init_dummy_tracing_subscriber();

        const LISTED_SIZE: usize = 2 * MIB5;
        let fake_s3 = FakeS3::start_with(|request| {
            if request.method == "GET" {
                // The source object has been overwritten with a larger object.
                return respond_to_ranged_get_object(
                    request,
                    LISTED_SIZE as u64 + 1,
                    FAKE_S3_SOURCE_E_TAG,
                );
            }
            respond_to_upload(request)
        })
        .await;
        let config = build_fake_s3_source_and_target_config(
            &fake_s3,
            &[
                "--multipart-threshold",
                "5MiB",
                "--multipart-chunksize",
                "5MiB",
            ],
        );
        let mut upload_manager =
            build_fake_s3_upload_manager(config, LISTED_SIZE as u64, None).await;

        let error = upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(vec![0u8; MIB5]),
            )
            .await
            .unwrap_err();

        assert_source_object_modified(&error);
        assert!(!has_complete_multipart_upload(&fake_s3));
    }

    #[tokio::test]
    async fn auto_chunksize_upload_fails_when_part_content_range_total_differs() {
        init_dummy_tracing_subscriber();

        const LISTED_SIZE: usize = 2 * MIB5;
        const SOURCE_MULTIPART_E_TAG: &str = "\"0123456789abcdef0123456789abcdef-2\"";
        let fake_s3 = FakeS3::start_with(|request| {
            if request.method == "GET" {
                return respond_to_ranged_get_object(
                    request,
                    LISTED_SIZE as u64 + 1,
                    SOURCE_MULTIPART_E_TAG,
                );
            }
            respond_to_upload(request)
        })
        .await;
        let config = build_fake_s3_source_and_target_config(&fake_s3, &["--auto-chunksize"]);
        let object_parts = vec![
            ObjectPart::builder().size(MIB5 as i64).build(),
            ObjectPart::builder().size(MIB5 as i64).build(),
        ];
        let mut upload_manager = build_fake_s3_upload_manager_with_object_parts(
            config,
            LISTED_SIZE as u64,
            None,
            Some(object_parts),
        )
        .await;

        let mut first_chunk = build_source_get_object_output(vec![0u8; MIB5]);
        first_chunk.e_tag = Some(SOURCE_MULTIPART_E_TAG.to_string());
        let error = upload_manager
            .upload("target-bucket", "target-key", first_chunk)
            .await
            .unwrap_err();

        assert_source_object_modified(&error);
        assert!(!has_complete_multipart_upload(&fake_s3));
    }

    // Answers a ranged GetObject of a source object that has shrunk to `source_object_size`
    // after it was listed, as S3 does: the range is truncated to the new size, or is not
    // satisfiable when it starts past the new end.
    fn respond_to_ranged_get_object_of_shrunk_source(
        request: &RecordedRequest,
        source_object_size: u64,
        source_e_tag: &str,
    ) -> FakeResponse {
        let (start, end) = parse_range_header_string(request.header("range").unwrap()).unwrap();
        if start >= source_object_size {
            return FakeResponse::xml(
                416,
                "<Error><Code>InvalidRange</Code>\
                 <Message>The requested range is not satisfiable</Message></Error>",
            )
            .with_header("Content-Range", &format!("bytes */{source_object_size}"));
        }

        let end = end.min(source_object_size - 1);
        FakeResponse {
            status: 206,
            headers: vec![
                (
                    "Content-Range".to_string(),
                    format!("bytes {start}-{end}/{source_object_size}"),
                ),
                ("ETag".to_string(), source_e_tag.to_string()),
                (
                    "Last-Modified".to_string(),
                    "Wed, 01 Jan 2025 00:00:00 GMT".to_string(),
                ),
            ],
            body: vec![0u8; (end - start + 1) as usize],
        }
    }

    async fn multipart_upload_of_shrunk_source(shrunk_size: u64) -> (anyhow::Error, FakeS3) {
        const LISTED_SIZE: usize = 3 * MIB5;
        let fake_s3 = FakeS3::start_with(move |request| {
            if request.method == "GET" {
                return respond_to_ranged_get_object_of_shrunk_source(
                    request,
                    shrunk_size,
                    FAKE_S3_SOURCE_E_TAG,
                );
            }
            respond_to_upload(request)
        })
        .await;
        let config = build_fake_s3_source_and_target_config(
            &fake_s3,
            &[
                "--multipart-threshold",
                "5MiB",
                "--multipart-chunksize",
                "5MiB",
            ],
        );
        let mut upload_manager =
            build_fake_s3_upload_manager(config, LISTED_SIZE as u64, None).await;

        let error = upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(vec![0u8; MIB5]),
            )
            .await
            .unwrap_err();
        (error, fake_s3)
    }

    #[tokio::test]
    async fn multipart_upload_fails_when_part_is_truncated_by_shrunk_source() {
        init_dummy_tracing_subscriber();

        // Listed with 15 MiB, overwritten with 7 MiB: part 2 is truncated, part 3 is past the end.
        let (error, fake_s3) =
            multipart_upload_of_shrunk_source(MIB5 as u64 + 2 * 1024 * 1024).await;

        assert_source_object_modified(&error);
        assert!(!has_complete_multipart_upload(&fake_s3));
    }

    #[tokio::test]
    async fn multipart_upload_fails_when_part_range_is_past_end_of_shrunk_source() {
        init_dummy_tracing_subscriber();

        // Listed with 15 MiB, overwritten with 5 MiB: every later part is past the new end.
        let (error, fake_s3) = multipart_upload_of_shrunk_source(MIB5 as u64).await;

        assert_source_object_modified(&error);
        assert!(!has_complete_multipart_upload(&fake_s3));
        assert!(
            fake_s3
                .requests()
                .iter()
                .any(|request| request.method == "GET"),
            "the part GetObject was not sent"
        );
    }

    #[tokio::test]
    async fn auto_chunksize_upload_fails_when_part_is_truncated_by_shrunk_source() {
        init_dummy_tracing_subscriber();

        const LISTED_SIZE: usize = 2 * MIB5;
        const SOURCE_MULTIPART_E_TAG: &str = "\"0123456789abcdef0123456789abcdef-2\"";
        let fake_s3 = FakeS3::start_with(|request| {
            if request.method == "GET" {
                return respond_to_ranged_get_object_of_shrunk_source(
                    request,
                    LISTED_SIZE as u64 - 1,
                    SOURCE_MULTIPART_E_TAG,
                );
            }
            respond_to_upload(request)
        })
        .await;
        let config = build_fake_s3_source_and_target_config(&fake_s3, &["--auto-chunksize"]);
        let object_parts = vec![
            ObjectPart::builder().size(MIB5 as i64).build(),
            ObjectPart::builder().size(MIB5 as i64).build(),
        ];
        let mut upload_manager = build_fake_s3_upload_manager_with_object_parts(
            config,
            LISTED_SIZE as u64,
            None,
            Some(object_parts),
        )
        .await;

        let mut first_chunk = build_source_get_object_output(vec![0u8; MIB5]);
        first_chunk.e_tag = Some(SOURCE_MULTIPART_E_TAG.to_string());
        let error = upload_manager
            .upload("target-bucket", "target-key", first_chunk)
            .await
            .unwrap_err();

        assert_source_object_modified(&error);
        assert!(!has_complete_multipart_upload(&fake_s3));
    }

    fn source_get_object_requests(fake_s3: &FakeS3) -> Vec<RecordedRequest> {
        fake_s3
            .requests()
            .into_iter()
            .filter(|request| request.method == "GET")
            .collect()
    }

    #[tokio::test]
    async fn multipart_upload_pins_part_reads_to_first_chunk_e_tag() {
        init_dummy_tracing_subscriber();

        const SOURCE_SIZE: usize = 3 * MIB5;
        let fake_s3 = FakeS3::start_with(|request| {
            if request.method == "GET" {
                return respond_to_ranged_get_object(
                    request,
                    SOURCE_SIZE as u64,
                    FAKE_S3_SOURCE_E_TAG,
                );
            }
            respond_to_upload(request)
        })
        .await;
        let config = build_fake_s3_source_and_target_config(
            &fake_s3,
            &[
                "--multipart-threshold",
                "5MiB",
                "--multipart-chunksize",
                "5MiB",
            ],
        );
        let mut upload_manager =
            build_fake_s3_upload_manager(config, SOURCE_SIZE as u64, None).await;

        upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(vec![0u8; MIB5]),
            )
            .await
            .unwrap();

        // Parts 2 and 3 are read from the source object of the first chunk only.
        let get_requests = source_get_object_requests(&fake_s3);
        assert_eq!(get_requests.len(), 2);
        for request in get_requests {
            assert_eq!(request.header("if-match"), Some(FAKE_S3_SOURCE_E_TAG));
        }
    }

    #[tokio::test]
    async fn auto_chunksize_upload_pins_part_reads_to_first_chunk_e_tag() {
        init_dummy_tracing_subscriber();

        const SOURCE_SIZE: usize = 2 * MIB5;
        const SOURCE_MULTIPART_E_TAG: &str = "\"0123456789abcdef0123456789abcdef-2\"";
        let fake_s3 = FakeS3::start_with(|request| {
            if request.method == "GET" {
                return respond_to_ranged_get_object(
                    request,
                    SOURCE_SIZE as u64,
                    SOURCE_MULTIPART_E_TAG,
                );
            }
            respond_to_upload(request)
        })
        .await;
        let config = build_fake_s3_source_and_target_config(&fake_s3, &["--auto-chunksize"]);
        let object_parts = vec![
            ObjectPart::builder().size(MIB5 as i64).build(),
            ObjectPart::builder().size(MIB5 as i64).build(),
        ];
        let mut upload_manager = build_fake_s3_upload_manager_with_object_parts(
            config,
            SOURCE_SIZE as u64,
            None,
            Some(object_parts),
        )
        .await;

        let mut first_chunk = build_source_get_object_output(vec![0u8; MIB5]);
        first_chunk.e_tag = Some(SOURCE_MULTIPART_E_TAG.to_string());
        upload_manager
            .upload("target-bucket", "target-key", first_chunk)
            .await
            .unwrap();

        let get_requests = source_get_object_requests(&fake_s3);
        assert_eq!(get_requests.len(), 1);
        assert_eq!(
            get_requests[0].header("if-match"),
            Some(SOURCE_MULTIPART_E_TAG)
        );
    }

    #[tokio::test]
    async fn multipart_upload_part_precondition_failed_is_source_object_modified() {
        init_dummy_tracing_subscriber();

        const SOURCE_SIZE: usize = 2 * MIB5;
        let fake_s3 = FakeS3::start_with(|request| {
            if request.method == "GET" {
                // The source object has been overwritten after the first chunk was read.
                return FakeResponse::xml(
                    412,
                    "<Error><Code>PreconditionFailed</Code>\
                     <Message>At least one of the pre-conditions you specified did not hold</Message></Error>",
                );
            }
            respond_to_upload(request)
        })
        .await;
        let config = build_fake_s3_source_and_target_config(
            &fake_s3,
            &[
                "--multipart-threshold",
                "5MiB",
                "--multipart-chunksize",
                "5MiB",
            ],
        );
        let mut upload_manager =
            build_fake_s3_upload_manager(config, SOURCE_SIZE as u64, None).await;

        let error = upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(vec![0u8; MIB5]),
            )
            .await
            .unwrap_err();

        assert_source_object_modified(&error);
        assert!(!has_complete_multipart_upload(&fake_s3));
    }

    #[tokio::test]
    async fn disable_multipart_source_if_match_sends_no_if_match_on_part_reads() {
        init_dummy_tracing_subscriber();

        const SOURCE_SIZE: usize = 3 * MIB5;
        let fake_s3 = FakeS3::start_with(|request| {
            if request.method == "GET" {
                return respond_to_ranged_get_object(
                    request,
                    SOURCE_SIZE as u64,
                    FAKE_S3_SOURCE_E_TAG,
                );
            }
            respond_to_upload(request)
        })
        .await;
        let config = build_fake_s3_source_and_target_config(
            &fake_s3,
            &[
                "--multipart-threshold",
                "5MiB",
                "--multipart-chunksize",
                "5MiB",
                "--disable-multipart-source-if-match",
            ],
        );
        let mut upload_manager =
            build_fake_s3_upload_manager(config, SOURCE_SIZE as u64, None).await;

        upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(vec![0u8; MIB5]),
            )
            .await
            .unwrap();

        let get_requests = source_get_object_requests(&fake_s3);
        assert_eq!(get_requests.len(), 2);
        for request in get_requests {
            assert_eq!(request.header("if-match"), None);
        }
    }

    const FAKE_S3_LISTED_E_TAG: &str = "\"00000000000000000000000000000000-2\"";
    const FAKE_S3_SOURCE_MULTIPART_E_TAG: &str = "\"0123456789abcdef0123456789abcdef-2\"";

    fn is_upload_part_copy(request: &RecordedRequest) -> bool {
        request.method == "PUT" && request.header("x-amz-copy-source").is_some()
    }

    fn respond_to_upload_part_copy(request: &RecordedRequest) -> FakeResponse {
        if is_upload_part_copy(request) {
            return FakeResponse::xml(
                200,
                "<CopyPartResult><ETag>&quot;0123456789abcdef0123456789abcdef&quot;</ETag>\
                 <LastModified>2026-01-01T00:00:00.000Z</LastModified></CopyPartResult>",
            );
        }
        respond_to_upload(request)
    }

    fn respond_to_upload_part_copy_with_precondition_failed(
        request: &RecordedRequest,
    ) -> FakeResponse {
        if is_upload_part_copy(request) {
            // The source object has been overwritten after the first chunk was read.
            return FakeResponse::xml(
                412,
                "<Error><Code>PreconditionFailed</Code>\
                 <Message>At least one of the pre-conditions you specified did not hold</Message></Error>",
            );
        }
        respond_to_upload(request)
    }

    // Runs a 2-part server-side copy through both the fixed-chunksize and the auto-chunksize
    // path, and returns the result and the UploadPartCopy requests of each path.
    async fn run_multipart_server_side_copy(
        respond: fn(&RecordedRequest) -> FakeResponse,
        extra_args: &[&str],
        copy_source_if_match: Option<String>,
    ) -> Vec<(Result<PutObjectOutput>, Vec<RecordedRequest>)> {
        const SOURCE_SIZE: usize = 2 * MIB5;
        let mut results = Vec::new();
        for auto_chunksize in [false, true] {
            let fake_s3 = FakeS3::start_with(respond).await;
            let mut args = vec!["--server-side-copy"];
            let object_parts = if auto_chunksize {
                args.push("--auto-chunksize");
                Some(vec![
                    ObjectPart::builder().size(MIB5 as i64).build(),
                    ObjectPart::builder().size(MIB5 as i64).build(),
                ])
            } else {
                args.extend([
                    "--multipart-threshold",
                    "5MiB",
                    "--multipart-chunksize",
                    "5MiB",
                ]);
                None
            };
            args.extend_from_slice(extra_args);
            let config = build_fake_s3_source_and_target_config(&fake_s3, &args);
            let mut upload_manager = build_fake_s3_upload_manager_with_object_parts(
                config,
                SOURCE_SIZE as u64,
                None,
                object_parts,
            )
            .await;
            upload_manager.copy_source_if_match = copy_source_if_match.clone();

            // The auto-chunksize path requires a multipart ETag.
            let mut first_chunk = build_source_get_object_output(vec![0u8; MIB5]);
            first_chunk.e_tag = Some(FAKE_S3_SOURCE_MULTIPART_E_TAG.to_string());
            let result = upload_manager
                .upload("target-bucket", "target-key", first_chunk)
                .await;

            let part_copies = fake_s3
                .requests()
                .into_iter()
                .filter(is_upload_part_copy)
                .collect();
            results.push((result, part_copies));
        }
        results
    }

    #[tokio::test]
    async fn multipart_server_side_copy_pins_part_copies_to_first_chunk_e_tag() {
        init_dummy_tracing_subscriber();

        for (result, part_copies) in
            run_multipart_server_side_copy(respond_to_upload_part_copy, &[], None).await
        {
            result.unwrap();
            assert_eq!(part_copies.len(), 2);
            for request in part_copies {
                assert_eq!(
                    request.header("x-amz-copy-source-if-match"),
                    Some(FAKE_S3_SOURCE_MULTIPART_E_TAG)
                );
            }
        }
    }

    #[tokio::test]
    async fn multipart_server_side_copy_prefers_copy_source_if_match() {
        init_dummy_tracing_subscriber();

        for (result, part_copies) in run_multipart_server_side_copy(
            respond_to_upload_part_copy,
            &[],
            Some(FAKE_S3_LISTED_E_TAG.to_string()),
        )
        .await
        {
            result.unwrap();
            assert_eq!(part_copies.len(), 2);
            for request in part_copies {
                assert_eq!(
                    request.header("x-amz-copy-source-if-match"),
                    Some(FAKE_S3_LISTED_E_TAG)
                );
            }
        }
    }

    #[tokio::test]
    async fn disable_multipart_source_if_match_sends_no_copy_source_if_match() {
        init_dummy_tracing_subscriber();

        for (result, part_copies) in run_multipart_server_side_copy(
            respond_to_upload_part_copy,
            &["--disable-multipart-source-if-match"],
            None,
        )
        .await
        {
            result.unwrap();
            assert_eq!(part_copies.len(), 2);
            for request in part_copies {
                assert_eq!(request.header("x-amz-copy-source-if-match"), None);
            }
        }
    }

    #[tokio::test]
    async fn multipart_server_side_copy_part_precondition_failed_is_source_object_modified() {
        // The log is enabled so that the hint of the debug log is evaluated.
        let _guard = set_trace_subscriber();

        for (result, part_copies) in run_multipart_server_side_copy(
            respond_to_upload_part_copy_with_precondition_failed,
            &[],
            None,
        )
        .await
        {
            assert!(!part_copies.is_empty());
            assert_source_object_modified(&result.unwrap_err());
        }
    }

    #[tokio::test]
    async fn multipart_server_side_copy_copy_source_if_match_failed_is_not_source_object_modified()
    {
        init_dummy_tracing_subscriber();

        // A 412 to the listed ETag of --copy-source-if-match fails the sync as before.
        for (result, part_copies) in run_multipart_server_side_copy(
            respond_to_upload_part_copy_with_precondition_failed,
            &[],
            Some(FAKE_S3_LISTED_E_TAG.to_string()),
        )
        .await
        {
            assert!(!part_copies.is_empty());
            let error = result.unwrap_err();
            assert!(error.downcast_ref::<S3syncError>().is_none(), "{error:?}");
        }
    }

    // Source part reads fail, so that an upload stops right after its first part.
    fn respond_to_upload_with_failing_source_get(request: &RecordedRequest) -> FakeResponse {
        if request.method == "GET" {
            return FakeResponse::xml(500, FAKE_S3_ERROR_RESPONSE);
        }
        respond_to_upload(request)
    }

    fn build_fake_s3_5mib_chunk_config(fake_s3: &FakeS3) -> Config {
        build_fake_s3_source_and_target_config(
            fake_s3,
            &[
                "--multipart-threshold",
                "5MiB",
                "--multipart-chunksize",
                "5MiB",
            ],
        )
    }

    #[tokio::test]
    async fn multipart_upload_fails_fast_when_more_than_10000_parts_are_required() {
        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start_with(respond_to_upload_with_failing_source_get).await;
        let config = build_fake_s3_5mib_chunk_config(&fake_s3);
        let source_total_size = 10_000 * MIB5 as u64 + 1;
        let mut upload_manager =
            build_fake_s3_upload_manager(config, source_total_size, None).await;

        let error = upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(vec![0u8; MIB5]),
            )
            .await
            .unwrap_err();

        let message = error.to_string();
        assert!(message.contains("10000"), "{message}");
        assert!(
            message.contains(&source_total_size.to_string()),
            "{message}"
        );
        assert!(message.contains(&MIB5.to_string()), "{message}");
        assert!(message.contains("--multipart-chunksize"), "{message}");
        // It is not retried, because a retry fails in the same way.
        assert_eq!(error.downcast_ref::<S3syncError>(), None);
        // CreateMultipartUpload has not been sent.
        assert!(fake_s3.requests().is_empty());
    }

    struct CancelPreprocessCallback;

    #[async_trait::async_trait]
    impl crate::types::preprocess_callback::PreprocessCallback for CancelPreprocessCallback {
        async fn preprocess_before_upload(
            &mut self,
            _key: &str,
            _source_object: &GetObjectOutput,
            _metadata: &mut UploadMetadata,
        ) -> Result<()> {
            Err(anyhow!(
                crate::types::preprocess_callback::PreprocessError::Cancelled
            ))
        }
    }

    // An object that the preprocess callback cancels is skipped, even if it requires more parts
    // than S3 allows.
    #[tokio::test]
    async fn multipart_upload_cancelled_by_preprocess_callback_skips_part_count_check() {
        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start_with(respond_to_upload_with_failing_source_get).await;
        let mut config = build_fake_s3_5mib_chunk_config(&fake_s3);
        config
            .preprocess_manager
            .register_callback(CancelPreprocessCallback);
        let source_total_size = 10_000 * MIB5 as u64 + 1;
        let mut upload_manager =
            build_fake_s3_upload_manager(config, source_total_size, None).await;

        let put_object_output = upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(vec![0u8; MIB5]),
            )
            .await
            .unwrap();

        assert!(put_object_output.e_tag().is_none());
        assert!(fake_s3.requests().is_empty());
    }

    #[test]
    fn check_multipart_parts_count_test() {
        const CHUNKSIZE: u64 = MIB5 as u64;

        assert!(check_multipart_parts_count("key", 1, CHUNKSIZE).is_ok());
        assert!(check_multipart_parts_count("key", 10_000 * CHUNKSIZE - 1, CHUNKSIZE).is_ok());
        // Exactly 10000 parts are allowed.
        assert!(check_multipart_parts_count("key", 10_000 * CHUNKSIZE, CHUNKSIZE).is_ok());

        let message = check_multipart_parts_count("key", 10_000 * CHUNKSIZE + 1, CHUNKSIZE)
            .unwrap_err()
            .to_string();
        assert!(message.contains("10001 parts"), "{message}");
        // The smallest chunk size that fits in 10000 parts is suggested.
        assert!(message.contains("5242881"), "{message}");
    }

    type RecordedEvents = Arc<Mutex<Vec<(EventType, Option<String>)>>>;

    // Records the type and message of every event.
    #[derive(Clone, Default)]
    struct RecordingEventCallback {
        events: RecordedEvents,
    }

    #[async_trait::async_trait]
    impl crate::types::event_callback::EventCallback for RecordingEventCallback {
        async fn on_event(&mut self, event_data: EventData) {
            self.events
                .lock()
                .unwrap()
                .push((event_data.event_type, event_data.message));
        }
    }

    fn record_events(config: &mut Config) -> RecordedEvents {
        let callback = RecordingEventCallback::default();
        let events = callback.events.clone();
        config
            .event_manager
            .register_callback(EventType::ALL_EVENTS, callback, false);
        events
    }

    const INVALID_EXPIRES: &str = "not-a-date";

    // The invalid Expires of the source object is reported, and the object is uploaded without
    // Expires.
    fn assert_invalid_expires_reported(
        upload_manager: &UploadManager,
        events: &RecordedEvents,
        upload_request: &RecordedRequest,
    ) {
        assert!(upload_manager.has_warning.load(Ordering::SeqCst));
        let expected_message =
            format!("Invalid expires value {INVALID_EXPIRES}, falling back to None");
        assert!(events.lock().unwrap().iter().any(|(event_type, message)| {
            *event_type == EventType::SYNC_WARNING && message.as_deref() == Some(&expected_message)
        }));
        assert_eq!(upload_request.header("expires"), None);
    }

    #[tokio::test]
    async fn singlepart_upload_with_invalid_expires_warns_and_uploads_without_expires() {
        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start_with(respond_to_upload).await;
        let mut config = build_fake_s3_config(&fake_s3, &[]);
        let events = record_events(&mut config);
        let mut upload_manager = build_fake_s3_upload_manager(config, 4, None).await;

        let mut source_object = build_source_get_object_output(b"data".to_vec());
        source_object.expires_string = Some(INVALID_EXPIRES.to_string());
        upload_manager
            .upload("target-bucket", "target-key", source_object)
            .await
            .unwrap();

        let requests = fake_s3.requests();
        let put_object_request = requests
            .iter()
            .find(|request| request.method == "PUT")
            .unwrap();
        assert_invalid_expires_reported(&upload_manager, &events, put_object_request);
    }

    #[tokio::test]
    async fn multipart_upload_with_invalid_expires_warns_and_uploads_without_expires() {
        init_dummy_tracing_subscriber();

        const SOURCE_SIZE: usize = 2 * MIB5;
        let fake_s3 = FakeS3::start_with(|request| {
            if request.method == "GET" {
                return respond_to_ranged_get_object(
                    request,
                    SOURCE_SIZE as u64,
                    FAKE_S3_SOURCE_E_TAG,
                );
            }
            respond_to_upload(request)
        })
        .await;
        let mut config = build_fake_s3_source_and_target_config(
            &fake_s3,
            &[
                "--multipart-threshold",
                "5MiB",
                "--multipart-chunksize",
                "5MiB",
            ],
        );
        let events = record_events(&mut config);
        let mut upload_manager =
            build_fake_s3_upload_manager(config, SOURCE_SIZE as u64, None).await;

        let mut first_chunk = build_source_get_object_output(vec![0u8; MIB5]);
        first_chunk.expires_string = Some(INVALID_EXPIRES.to_string());
        upload_manager
            .upload("target-bucket", "target-key", first_chunk)
            .await
            .unwrap();

        let requests = fake_s3.requests();
        let create_multipart_upload_request = requests
            .iter()
            .find(|request| request.method == "POST" && request.target.ends_with("?uploads"))
            .unwrap();
        assert_invalid_expires_reported(&upload_manager, &events, create_multipart_upload_request);
    }

    struct FailPreprocessCallback;

    #[async_trait::async_trait]
    impl crate::types::preprocess_callback::PreprocessCallback for FailPreprocessCallback {
        async fn preprocess_before_upload(
            &mut self,
            _key: &str,
            _source_object: &GetObjectOutput,
            _metadata: &mut UploadMetadata,
        ) -> Result<()> {
            Err(anyhow!("preprocess callback failed"))
        }
    }

    #[tokio::test]
    async fn multipart_upload_fails_when_preprocess_callback_fails() {
        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start_with(respond_to_upload).await;
        let mut config = build_fake_s3_5mib_chunk_config(&fake_s3);
        config
            .preprocess_manager
            .register_callback(FailPreprocessCallback);
        let mut upload_manager = build_fake_s3_upload_manager(config, 2 * MIB5 as u64, None).await;

        let error = upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(vec![0u8; MIB5]),
            )
            .await
            .unwrap_err();

        let message = format!("{error:#}");
        assert!(
            message.contains("PreprocessCallback before_upload() failed."),
            "{message}"
        );
        assert!(message.contains("preprocess callback failed"), "{message}");
        assert!(!is_callback_cancelled(&error));
        // CreateMultipartUpload has not been sent.
        assert!(fake_s3.requests().is_empty());
    }

    // With --auto-chunksize, an object whose ETag is not a multipart upload ETag is a single
    // part, so the size of that part must be the size of the whole object.
    #[tokio::test]
    async fn auto_chunksize_upload_fails_when_single_part_size_differs_from_source_size() {
        init_dummy_tracing_subscriber();

        let fake_s3 = FakeS3::start_with(respond_to_upload).await;
        let config = build_fake_s3_source_and_target_config(&fake_s3, &["--auto-chunksize"]);
        let object_parts = vec![ObjectPart::builder().size(3).build()];
        let mut upload_manager =
            build_fake_s3_upload_manager_with_object_parts(config, 4, None, Some(object_parts))
                .await;

        let error = upload_manager
            .upload(
                "target-bucket",
                "target-key",
                build_source_get_object_output(b"data".to_vec()),
            )
            .await
            .unwrap_err();

        let message = error.to_string();
        assert!(
            message.contains("source_total_size does not match the first object part size"),
            "{message}"
        );
        assert!(message.contains("source_total_size = 4"), "{message}");
        assert!(message.contains("first object part size = 3"), "{message}");
        assert!(fake_s3.requests().is_empty());
    }

    // Enables the log on the current thread, so that the fields of the log records are evaluated.
    fn set_trace_subscriber() -> tracing::subscriber::DefaultGuard {
        init_dummy_tracing_subscriber();
        let scoped_subscriber = tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::try_new("s3sync=trace").unwrap())
            .with_writer(std::io::sink)
            .finish();
        tracing::subscriber::set_default(scoped_subscriber)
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
