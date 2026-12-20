use crate::types::datetime::to_rfc3339_millis;
use anyhow::{Context, Result, anyhow};
use async_channel::Sender;
use async_trait::async_trait;
use aws_sdk_s3::Client;
use aws_sdk_s3::operation::delete_object::DeleteObjectOutput;
use aws_sdk_s3::operation::delete_object_annotation::DeleteObjectAnnotationOutput;
use aws_sdk_s3::operation::delete_object_tagging::DeleteObjectTaggingOutput;
use aws_sdk_s3::operation::get_object::builders::GetObjectOutputBuilder;
use aws_sdk_s3::operation::get_object::{GetObjectError, GetObjectOutput};
use aws_sdk_s3::operation::get_object_annotation::GetObjectAnnotationOutput;
use aws_sdk_s3::operation::get_object_tagging::GetObjectTaggingOutput;
use aws_sdk_s3::operation::head_object::builders::HeadObjectOutputBuilder;
use aws_sdk_s3::operation::head_object::{HeadObjectError, HeadObjectOutput};
use aws_sdk_s3::operation::put_object::PutObjectOutput;
use aws_sdk_s3::operation::put_object_annotation::PutObjectAnnotationOutput;
use aws_sdk_s3::operation::put_object_tagging::PutObjectTaggingOutput;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::primitives::DateTime;
use aws_sdk_s3::types::{
    ChecksumAlgorithm, ChecksumMode, Object, ObjectPart, ObjectVersion, RequestPayer,
    ServerSideEncryption, StorageClass, Tagging,
};
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_runtime_api::http::{Response, StatusCode};
use aws_smithy_types::body::SdkBody;
use aws_smithy_types::byte_stream::Length;
use leaky_bucket::RateLimiter;
use std::error::Error;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::BufReader;
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Semaphore;
use tokio::task;
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, error, info, trace, warn};
use walkdir::{DirEntry, WalkDir};

use crate::config::ClientConfig;
use crate::storage::additional_checksum_verify::{
    generate_checksum_from_path, generate_checksum_from_path_with_chunksize,
    is_multipart_upload_checksum,
};
use crate::storage::e_tag_verify::{
    generate_e_tag_hash_from_path, generate_e_tag_hash_from_path_with_auto_chunksize,
    is_multipart_upload_e_tag, verify_e_tag,
};
use crate::storage::s3::upload_manager::UploadPartTasks;
use crate::storage::{
    Storage, StorageFactory, StorageTrait, convert_to_buf_byte_stream_with_callback,
    verify_content_range_total_size,
};
use crate::types::SyncStatistics::{ChecksumVerified, ETagVerified, SyncBytes, SyncWarning};
use crate::types::error::{S3syncError, is_cancelled_error};
use crate::types::event_callback::{EventData, EventType};
use crate::types::token::PipelineCancellationToken;
use crate::types::{
    AnnotationMap, ObjectChecksum, S3syncObject, SseCustomerKey, StoragePath, SyncStatistics,
    is_full_object_checksum,
};
use crate::{Config, storage};

pub mod fs_util;

const MISMATCH_WARNING_WITH_HELP: &str = "mismatch. object in the local storage may be corrupted. \
 or the current multipart_threshold or multipart_chunksize may be different when uploading to the source. \
 To suppress this warning, please add --disable-multipart-verify command line option. \
 To resolve this issue, please add --auto-chunksize command line option(but extra API overheads).";

pub struct LocalStorageFactory {}

#[async_trait]
impl StorageFactory for LocalStorageFactory {
    async fn create(
        config: Config,
        path: StoragePath,
        cancellation_token: PipelineCancellationToken,
        stats_sender: Sender<SyncStatistics>,
        _client_config: Option<ClientConfig>,
        _request_payer: Option<RequestPayer>,
        rate_limit_objects_per_sec: Option<Arc<RateLimiter>>,
        rate_limit_bandwidth: Option<Arc<RateLimiter>>,
        has_warning: Arc<AtomicBool>,
        object_to_list: Option<String>,
    ) -> Storage {
        LocalStorage::create(
            config,
            path,
            cancellation_token,
            stats_sender,
            rate_limit_objects_per_sec,
            rate_limit_bandwidth,
            has_warning,
            object_to_list,
        )
        .await
    }
}

#[derive(Clone)]
struct LocalStorage {
    config: Config,
    path: PathBuf,
    cancellation_token: PipelineCancellationToken,
    stats_sender: Sender<SyncStatistics>,
    rate_limit_objects_per_sec: Option<Arc<RateLimiter>>,
    rate_limit_bandwidth: Option<Arc<RateLimiter>>,
    has_warning: Arc<AtomicBool>,
    listing_worker_semaphore: Arc<Semaphore>,
    object_to_list: Option<String>,
    // See StorageTrait::unlisted_keys(). Shared by the clones of the storage.
    unlisted_keys: Arc<Mutex<Vec<String>>>,
}

impl LocalStorage {
    #[allow(clippy::too_many_arguments)]
    async fn create(
        config: Config,
        path: StoragePath,
        cancellation_token: PipelineCancellationToken,
        stats_sender: Sender<SyncStatistics>,
        rate_limit_objects_per_sec: Option<Arc<RateLimiter>>,
        rate_limit_bandwidth: Option<Arc<RateLimiter>>,
        has_warning: Arc<AtomicBool>,
        object_to_list: Option<String>,
    ) -> Storage {
        let local_path = if let StoragePath::Local(local_path) = path {
            local_path
        } else {
            panic!("local path not found")
        };

        let max_parallel_listings: usize = config.max_parallel_listings as usize;
        let storage = LocalStorage {
            config,
            path: local_path,
            cancellation_token,
            stats_sender,
            rate_limit_objects_per_sec,
            rate_limit_bandwidth,
            has_warning,
            listing_worker_semaphore: Arc::new(Semaphore::new(max_parallel_listings)),
            object_to_list,
            unlisted_keys: Arc::new(Mutex::new(Vec::new())),
        };

        Box::new(storage)
    }

    /// Leaves a path that the source listing with --delete (`sync_with_delete`) did not find to
    /// the delete stage, and returns whether it did. The path is a file or directory removed
    /// while listing, or a symlink whose target is not found.
    ///
    /// With --filter-exclude-regex, the objects under the path may all be kept from being
    /// deleted, but that cannot be decided from the path, e.g. "^cache/(?!keep)" matches
    /// "cache/" but not "cache/keep.dat". So the path's key is recorded instead of failing the
    /// listing, and the delete stage fails before deleting anything if it would delete an object
    /// at or under it (see `StorageTrait::unlisted_keys()`). Without --filter-exclude-regex, or
    /// with --delete-excluded, every object under the path would be deleted, so the listing
    /// fails at once.
    fn leave_not_found_path_to_delete_stage(&self, path: &Path, sync_with_delete: bool) -> bool {
        if !sync_with_delete
            || self.config.filter_config.exclude_regex.is_none()
            || self.config.delete_excluded
        {
            return false;
        }

        let Some(key) = self.key_of_listed_path(path) else {
            return false;
        };

        let lossy_path = path.to_string_lossy();
        debug!(
            path = lossy_path.as_ref(),
            key = key,
            "path not found while listing. objects under it are checked before deleting."
        );

        self.unlisted_keys.lock().unwrap().push(key);
        true
    }

    /// The key of a listed path, or an empty key for the listed root, which every key is under.
    /// None if the path is not valid UTF-8.
    fn key_of_listed_path(&self, path: &Path) -> Option<String> {
        if path == self.path.as_path() {
            return Some(String::new());
        }

        let mut key = remove_local_path_prefix(path.to_str()?, self.path.to_str()?);
        if cfg!(windows) {
            key = convert_windows_directory_char_to_slash(&key);
        }
        Some(key)
    }

    /// `sync_with_delete` is true only when this listing decides what --delete deletes (the
    /// source listing). It is passed by the caller of list_objects().
    async fn check_dir_entry(
        &self,
        entry: &DirEntry,
        warn_as_error: bool,
        sync_with_delete: bool,
    ) -> Result<bool> {
        if entry.file_type().is_dir() || entry.file_type().is_symlink() {
            return Ok(false);
        }

        let regular_file_check_result = fs_util::is_regular_file(&entry.path().to_path_buf()).await;
        if let Err(e) = regular_file_check_result {
            let lossy_path = entry.path().to_string_lossy();
            let path = lossy_path.as_ref();

            // The file has been removed after it was listed. That is not a listing failure,
            // except in the source listing with --delete: the file may have been moved to a
            // directory that has already been listed, so the listing is incomplete. With
            // --filter-exclude-regex, it is left to the delete stage instead.
            if is_not_found_error(&e) && !sync_with_delete {
                debug!(path = path, "skip vanished file.");

                return Ok(false);
            }
            if is_not_found_error(&e)
                && self.leave_not_found_path_to_delete_stage(entry.path(), sync_with_delete)
            {
                return Ok(false);
            }

            let error = e.to_string();

            let message = "failed to access file.";
            let mut event_data = EventData::new(EventType::SYNC_WARNING);
            event_data.key = Some(path.to_string());
            event_data.message = Some(format!("{message}: {error}"));
            self.config.event_manager.trigger_event(event_data).await;

            self.send_stats(SyncWarning {
                key: path.to_string(),
            })
            .await;
            self.set_warning();

            let source = e.source();

            warn!(path = path, error = error, source = source, message);

            if warn_as_error || sync_with_delete {
                // Cancel here, not only in the caller: with --delete, the deletion stage must
                // never start from an incomplete source listing.
                self.cancellation_token.cancel();
                return Err(anyhow!("failed to is_regular_file(): {:?}.", e));
            }

            return Ok(false);
        }
        if !regular_file_check_result? {
            let lossy_path = entry.path().to_string_lossy();
            let path = lossy_path.as_ref();

            // Directories and symlinks returned above, so this is a special file such as a FIFO,
            // a socket or a device. It is not synced, so with --delete the object at its key is
            // deleted from the target. Log it at warning level so that this is not silent.
            warn!(path = path, "skip special file (not a regular file).");

            return Ok(false);
        }

        self.check_utf8_path(entry.path(), warn_as_error, sync_with_delete)
            .await
    }

    /// Returns whether the path is valid UTF-8. A file with a non-UTF-8 name cannot be synced,
    /// because an S3 key must be UTF-8, so it is reported as a listing warning.
    ///
    /// It is fatal with warn-as-error, and with --delete only when listing the source
    /// (`sync_with_delete`): an incomplete source listing must never drive deletions, whereas
    /// skipping a target file only means one fewer deletion.
    async fn check_utf8_path(
        &self,
        path: &Path,
        warn_as_error: bool,
        sync_with_delete: bool,
    ) -> Result<bool> {
        if path.to_str().is_some() {
            return Ok(true);
        }

        let path = path.to_string_lossy().to_string();

        let message = "file name is not valid UTF-8. skipping.";
        let mut event_data = EventData::new(EventType::SYNC_WARNING);
        event_data.key = Some(path.clone());
        event_data.message = Some(message.to_string());
        self.config.event_manager.trigger_event(event_data).await;

        self.send_stats(SyncWarning { key: path.clone() }).await;
        self.set_warning();

        warn!(path = path, message);

        if warn_as_error || sync_with_delete {
            // Cancel here, not only in the caller: with --delete, the deletion stage must
            // never start from an incomplete source listing.
            self.cancellation_token.cancel();
            return Err(anyhow!("file name is not valid UTF-8: {}.", path));
        }

        Ok(false)
    }

    /// Builds the object to send for a listed file, generating its ETag first if needed.
    ///
    /// Returns `None` if the file is skipped: it has been removed after it was listed, or reading
    /// it failed and the failure is not fatal. A read failure is reported as a listing warning
    /// with the same policy as `check_dir_entry()`. A removed file is not a listing failure,
    /// except in the source listing with --delete (`sync_with_delete`), where it is a fatal
    /// read failure: it may have been moved to a directory that has already been listed, so its
    /// object must not be deleted from the target. With --filter-exclude-regex, it is left to the
    /// delete stage instead (see `leave_not_found_path_to_delete_stage()`).
    async fn build_listed_object(
        &self,
        entry: &DirEntry,
        key: &str,
        warn_as_error: bool,
        sync_with_delete: bool,
    ) -> Result<Option<Object>> {
        let e = match self.try_build_listed_object(entry, key).await {
            Ok(object) => return Ok(Some(object)),
            Err(e) => e,
        };

        if is_cancelled_error(&e) {
            return Err(e);
        }

        let lossy_path = entry.path().to_string_lossy();
        let path = lossy_path.as_ref();

        if is_not_found_error(&e) && !sync_with_delete {
            debug!(path = path, "skip vanished file.");

            return Ok(None);
        }
        if is_not_found_error(&e)
            && self.leave_not_found_path_to_delete_stage(entry.path(), sync_with_delete)
        {
            return Ok(None);
        }

        let error = format!("{e:#}");

        let message = "failed to read local file.";
        let mut event_data = EventData::new(EventType::SYNC_WARNING);
        event_data.key = Some(path.to_string());
        event_data.message = Some(format!("{message}: {error}"));
        self.config.event_manager.trigger_event(event_data).await;

        self.send_stats(SyncWarning {
            key: path.to_string(),
        })
        .await;
        self.set_warning();

        warn!(path = path, error = error, message);

        if warn_as_error || sync_with_delete {
            // Cancel here, not only in the caller: with --delete, the deletion stage must
            // never start from an incomplete source listing.
            self.cancellation_token.cancel();
            return Err(e.context(format!("failed to read local file: {path}.")));
        }

        Ok(None)
    }

    async fn try_build_listed_object(&self, entry: &DirEntry, key: &str) -> Result<Object> {
        let e_tag = if self.config.filter_config.check_etag
            && !self.config.transfer_config.auto_chunksize
            && !self.config.filter_config.remove_modified_filter
            && self.config.filter_config.check_checksum_algorithm.is_none()
        {
            Some(
                generate_e_tag_hash_from_path(
                    &PathBuf::from(entry.path()),
                    self.config.transfer_config.multipart_chunksize as usize,
                    self.config.transfer_config.multipart_threshold as usize,
                    self.cancellation_token.clone(),
                )
                .await?,
            )
        } else {
            None
        };

        build_object_from_dir_entry(
            entry,
            key,
            e_tag,
            self.config.additional_checksum_algorithm.clone(),
        )
    }

    async fn exec_rate_limit_objects_per_sec(&self) {
        if self.rate_limit_objects_per_sec.is_some() {
            self.rate_limit_objects_per_sec
                .as_ref()
                .unwrap()
                .acquire(1)
                .await;
        }
    }

    // I can't find a way to simplify this function.
    #[allow(clippy::too_many_arguments)]
    async fn verify_local_file(
        &self,
        key: &str,
        object_checksum: Option<ObjectChecksum>,
        source_sse: &Option<ServerSideEncryption>,
        source_e_tag: &Option<String>,
        source_content_length: u64,
        source_final_checksum: Option<String>,
        source_checksum_algorithm: Option<ChecksumAlgorithm>,
        real_path: &PathBuf,
        target_object_parts: Option<Vec<ObjectPart>>,
        target_content_length: u64,
        source_express_onezone_storage: bool,
        source_version_id: Option<String>,
        source_last_modified: Option<DateTime>,
    ) -> Result<()> {
        let mut event_data = EventData::new(EventType::UNDEFINED);
        event_data.key = Some(key.to_string());
        event_data.source_version_id = source_version_id;
        // skipcq: RS-W1070
        event_data.source_etag = source_e_tag.clone();
        event_data.source_size = Some(source_content_length);
        event_data.target_size = Some(target_content_length);
        event_data.source_last_modified = source_last_modified;

        let key = key.to_string();
        if !self.config.disable_etag_verify && !source_express_onezone_storage {
            debug!(
                key = key,
                size = source_content_length,
                "download completed. start to etag verify. depends on the size, this may take a while.",
            );

            let target_sse = None;
            let target_e_tag = if let Some(parts) = target_object_parts.as_ref() {
                // If the source object is a multipart upload, we need to calculate the ETag from the parts.
                if is_multipart_upload_e_tag(source_e_tag) {
                    Some(
                        generate_e_tag_hash_from_path_with_auto_chunksize(
                            real_path,
                            parts.iter().map(|part| part.size().unwrap()).collect(),
                            self.cancellation_token.clone(),
                        )
                        .await?,
                    )
                } else {
                    // If the source object is not a multipart upload, we need to calculate the ETag from the whole file.
                    Some(
                        generate_e_tag_hash_from_path(
                            real_path,
                            source_content_length as usize + 1,
                            source_content_length as usize + 1,
                            self.cancellation_token.clone(),
                        )
                        .await?,
                    )
                }
            } else {
                Some(
                    generate_e_tag_hash_from_path(
                        real_path,
                        self.config.transfer_config.multipart_chunksize as usize,
                        self.config.transfer_config.multipart_threshold as usize,
                        self.cancellation_token.clone(),
                    )
                    .await?,
                )
            };

            let verify_result = verify_e_tag(
                !self.config.disable_multipart_verify,
                &self.config.source_sse_c,
                &self.config.target_sse_c,
                source_sse,
                source_e_tag,
                &target_sse,
                &target_e_tag,
            );

            if let Some(e_tag_match) = verify_result {
                if !e_tag_match {
                    if (source_content_length == target_content_length)
                        && (is_multipart_upload_e_tag(source_e_tag)
                            && self.config.disable_multipart_verify)
                    {
                        debug!(
                            key = &key,
                            source_e_tag = source_e_tag,
                            target_e_tag = target_e_tag,
                            "skip e_tag verification."
                        );
                    } else {
                        let message = if source_content_length
                            == fs_util::get_file_size(real_path).await?
                            && is_multipart_upload_e_tag(source_e_tag)
                            && object_checksum
                                .clone()
                                .unwrap_or_default()
                                .object_parts
                                .is_none()
                        {
                            format!("{} {}", "e_tag", MISMATCH_WARNING_WITH_HELP)
                        } else {
                            "e_tag mismatch. file in the local storage may be corrupted."
                                .to_string()
                        };

                        event_data.event_type = EventType::SYNC_ETAG_MISMATCH;
                        // skipcq: RS-W1070
                        event_data.target_etag = target_e_tag.clone();
                        self.config
                            .event_manager
                            .trigger_event(event_data.clone())
                            .await;

                        let source_e_tag = source_e_tag.clone().unwrap();
                        let target_e_tag = target_e_tag.clone().unwrap();
                        warn!(
                            key = key,
                            source_e_tag = source_e_tag,
                            target_e_tag = target_e_tag,
                            message
                        );

                        self.send_stats(SyncWarning { key: key.clone() }).await;
                        self.set_warning();
                    }
                } else {
                    event_data.event_type = EventType::SYNC_ETAG_VERIFIED;
                    // skipcq: RS-W1070
                    event_data.target_etag = target_e_tag.clone();
                    self.config
                        .event_manager
                        .trigger_event(event_data.clone())
                        .await;

                    let source_e_tag = source_e_tag.clone().unwrap();
                    let target_e_tag = target_e_tag.clone().unwrap();

                    debug!(
                        key = &key,
                        source_e_tag = source_e_tag,
                        target_e_tag = target_e_tag,
                        "e_tag verified."
                    );

                    self.send_stats(ETagVerified { key: key.clone() }).await;
                }
            }
        } else if source_content_length != target_content_length {
            let message = "content length mismatch. file in the local storage may be corrupted.";
            warn!(
                key = &key,
                source_content_length = source_content_length,
                target_content_length = target_content_length,
                message
            );

            event_data.event_type = EventType::SYNC_WARNING;
            event_data.message = Some(message.to_string());
            self.config
                .event_manager
                .trigger_event(event_data.clone())
                .await;

            self.send_stats(SyncWarning { key: key.clone() }).await;
            self.set_warning();
        }

        // Since aws-sdk-s3 1.69.0, the checksum mode is always enabled,
        // and cannot be disabled(maybe).
        // So, s3sync check the checksum mode is enabled by the user.
        // --disable-additional-checksum-verify also disables the verification of a downloaded
        // file, which the default additional checksum would otherwise run.
        if self.config.additional_checksum_mode.is_none()
            || self.config.disable_additional_checksum_verify
        {
            return Ok(());
        }

        event_data.event_type = EventType::UNDEFINED;
        event_data.message = None;
        // skipcq: RS-W1070
        event_data.checksum_algorithm = source_checksum_algorithm.clone();
        // skipcq: RS-W1070
        event_data.source_checksum = source_final_checksum.clone();

        if let Some(source_final_checksum) = source_final_checksum {
            debug!(
                key = &key,
                size = source_content_length,
                "start to additional checksum verify. depends on the size, this may take a while.",
            );

            let parts = if let Some(parts) = target_object_parts.as_ref() {
                parts
                    .iter()
                    .map(|part| part.size().unwrap())
                    .collect::<Vec<i64>>()
            } else {
                vec![source_content_length as i64]
            };

            // If the source object is not a multipart upload, we need to calculate the checksum whole the file.
            let multipart_threshold =
                if !is_multipart_upload_checksum(&Some(source_final_checksum.clone())) {
                    source_content_length as usize + 1
                } else {
                    // If the source object is a multipart upload, and first chunk size is equal to the first part size,
                    // We adjust the multipart threshold to the first part size.
                    if source_content_length == (*parts.first().unwrap() as u64) {
                        source_content_length as usize
                    } else {
                        self.config.transfer_config.multipart_threshold as usize
                    }
                };

            let target_final_checksum = generate_checksum_from_path(
                real_path,
                source_checksum_algorithm.as_ref().unwrap().clone(),
                parts,
                multipart_threshold,
                is_full_object_checksum(&Some(source_final_checksum.clone())),
                self.cancellation_token.clone(),
            )
            .await?;

            let additional_checksum_algorithm =
                source_checksum_algorithm.as_ref().unwrap().as_str();

            if source_final_checksum != target_final_checksum {
                event_data.event_type = EventType::SYNC_CHECKSUM_MISMATCH;
                event_data.target_checksum = Some(target_final_checksum.clone());
                self.config.event_manager.trigger_event(event_data).await;

                if source_checksum_algorithm == Some(ChecksumAlgorithm::Crc64Nvme) {
                    return Err(anyhow!(format!(
                        "full object checksum(CRC64NVME) mismatch: key={key}, algorithm={additional_checksum_algorithm}, target checksum={target_final_checksum}, source checksum={source_final_checksum}. file in the target storage may be corrupted."
                    )));
                }

                warn!(
                    key = key,
                    additional_checksum_algorithm = additional_checksum_algorithm,
                    source_final_checksum = source_final_checksum,
                    target_final_checksum = target_final_checksum,
                    "additional checksum mismatch. file in the local storage may be corrupted."
                );

                self.send_stats(SyncWarning { key }).await;
                self.set_warning();
            } else {
                event_data.event_type = EventType::SYNC_CHECKSUM_VERIFIED;
                event_data.target_checksum = Some(target_final_checksum.clone());
                self.config.event_manager.trigger_event(event_data).await;

                debug!(
                    key = &key,
                    additional_checksum_algorithm = additional_checksum_algorithm,
                    source_final_checksum = source_final_checksum,
                    target_final_checksum = target_final_checksum,
                    "additional checksum verified."
                );

                self.send_stats(ChecksumVerified { key: key.clone() }).await;
            }
        }
        Ok(())
    }

    async fn put_object_single_part(
        &self,
        key: &str,
        source: Storage,
        get_object_output: GetObjectOutput,
        _tagging: Option<String>,
        object_checksum: Option<ObjectChecksum>,
    ) -> Result<PutObjectOutput> {
        let source_sse = get_object_output.server_side_encryption().cloned();
        let source_e_tag = get_object_output.e_tag().map(|e_tag| e_tag.to_string());
        let source_content_length = get_object_output.content_length().unwrap() as u64;
        let source_final_checksum = if let Some(object_checksum) = object_checksum.as_ref() {
            object_checksum.final_checksum.clone()
        } else {
            None
        };
        let source_checksum_algorithm = if let Some(object_checksum) = object_checksum.as_ref() {
            object_checksum.checksum_algorithm.clone()
        } else {
            None
        };
        let source_storage_class = get_object_output.storage_class().cloned();
        let source_version_id = get_object_output.version_id().map(|v| v.to_string());

        let source_last_modified = to_rfc3339_millis(&get_object_output.last_modified.unwrap());
        let source_last_modified_raw = get_object_output.last_modified().copied();

        if fs_util::check_directory_traversal(key) {
            return Err(anyhow!(S3syncError::DirectoryTraversalError));
        }

        if self.config.dry_run {
            self.send_stats(SyncBytes(get_object_output.content_length().unwrap() as u64))
                .await;

            let real_path = fs_util::key_to_file_path(self.path.to_path_buf(), key)
                .to_string_lossy()
                .to_string();

            let mut event_data = EventData::new(EventType::SYNC_COMPLETE);
            event_data.key = Some(key.to_string());
            // skipcq: RS-W1070
            event_data.source_version_id = get_object_output
                .version_id()
                .as_ref()
                .map(|v| v.to_string());
            event_data.source_last_modified = get_object_output.last_modified;
            // skipcq: RS-W1070
            event_data.source_etag = source_e_tag.clone();
            event_data.source_size = get_object_output.content_length().map(|v| v as u64);
            event_data.target_size = get_object_output.content_length().map(|v| v as u64); // Assuming the size is the same as source
            self.config.event_manager.trigger_event(event_data).await;

            info!(
                key = key,
                real_path = real_path,
                source_last_modified = source_last_modified,
                size = get_object_output.content_length().unwrap(),
                "[dry-run] sync completed.",
            );

            return Ok(PutObjectOutput::builder().build());
        }

        if fs_util::is_key_a_directory(key) {
            fs_util::create_directory_hierarchy_from_key(self.path.clone(), key).await?;

            return Ok(PutObjectOutput::builder().build());
        }

        let mut temp_file = fs_util::create_temp_file_from_key(&self.path, key).await?;
        let mut file = tokio::fs::File::from_std(temp_file.as_file_mut().try_clone()?);

        let seconds = get_object_output.last_modified().as_ref().unwrap().secs();
        let nanos = get_object_output
            .last_modified()
            .as_ref()
            .unwrap()
            .subsec_nanos();

        self.exec_rate_limit_objects_per_sec().await;

        let byte_stream = convert_to_buf_byte_stream_with_callback(
            get_object_output.body.into_async_read(),
            self.get_stats_sender(),
            source.get_rate_limit_bandwidth(),
            None,
            None,
        );

        let mut buf_reader = BufReader::new(byte_stream.into_async_read());

        let mut chunked_remaining: u64 = 0;
        loop {
            let result = buf_reader.fill_buf().await;
            if let Err(e) = result {
                warn!(key = &key, "Failed to read data from the body: {e:?}");
                return Err(anyhow!(S3syncError::DownloadForceRetryableError));
            }
            let buffer = result?;
            if buffer.is_empty() {
                break;
            }

            let buffer_len = buffer.len();
            file.write_all(buffer).await?;
            buf_reader.consume(buffer_len);

            // make it easy to cancel
            chunked_remaining += buffer_len as u64;
            if chunked_remaining > self.config.transfer_config.multipart_chunksize {
                chunked_remaining = 0;

                if self.cancellation_token.is_cancelled() {
                    warn!(key = key, "sync cancelled.",);
                    return Err(anyhow!(S3syncError::Cancelled));
                }
            }
        }

        file.flush().await?;
        drop(file);

        let target_object_parts = if let Some(object_checksum) = &object_checksum {
            object_checksum.object_parts.clone()
        } else {
            None
        };

        let target_content_length = fs_util::get_file_size(&temp_file.path().to_path_buf()).await?;
        self.verify_local_file(
            key,
            object_checksum,
            &source_sse,
            &source_e_tag,
            source_content_length,
            source_final_checksum,
            source_checksum_algorithm,
            &temp_file.path().to_path_buf(),
            target_object_parts,
            target_content_length,
            source_storage_class == Some(StorageClass::ExpressOnezone),
            source_version_id.clone(),
            source_last_modified_raw,
        )
        .await?;

        let real_path = fs_util::key_to_file_path(self.path.to_path_buf(), key);
        fs_util::persist_temp_file(temp_file, &real_path)?;

        fs_util::set_last_modified(self.path.to_path_buf(), key, seconds, nanos)?;

        let mut event_data = EventData::new(EventType::SYNC_WRITE);
        event_data.key = Some(key.to_string());
        // skipcq: RS-W1070
        event_data.source_version_id = source_version_id.clone();
        event_data.source_size = Some(source_content_length);
        event_data.byte_written = Some(target_content_length);
        self.config.event_manager.trigger_event(event_data).await;

        let mut event_data = EventData::new(EventType::SYNC_COMPLETE);
        event_data.key = Some(key.to_string());
        // skipcq: RS-W1070
        event_data.source_version_id = source_version_id.clone();
        event_data.source_last_modified = source_last_modified_raw;
        // skipcq: RS-W1070
        event_data.source_etag = source_e_tag.clone();
        event_data.source_size = Some(source_content_length);
        event_data.target_size = Some(target_content_length);
        self.config.event_manager.trigger_event(event_data).await;

        let lossy_path = real_path.to_string_lossy().to_string();
        info!(
            key = key,
            real_path = lossy_path,
            size = source_content_length,
            "sync completed.",
        );

        Ok(PutObjectOutput::builder().build())
    }

    #[allow(clippy::too_many_arguments)]
    // skipcq: RS-R1000
    async fn put_object_multipart(
        &self,
        key: &str,
        source: Storage,
        source_size: u64,
        source_additional_checksum: Option<String>,
        get_object_output_first_chunk: GetObjectOutput,
        _tagging: Option<String>,
        object_checksum: Option<ObjectChecksum>,
    ) -> Result<PutObjectOutput> {
        let source_version_id = get_object_output_first_chunk
            .version_id()
            .map(|v| v.to_string());
        let source_sse = get_object_output_first_chunk
            .server_side_encryption()
            .cloned();
        let source_e_tag = get_object_output_first_chunk
            .e_tag()
            .map(|e_tag| e_tag.to_string());
        let source_checksum_algorithm = if let Some(object_checksum) = object_checksum.as_ref() {
            object_checksum.checksum_algorithm.clone()
        } else {
            None
        };
        let source_storage_class = get_object_output_first_chunk.storage_class().cloned();
        let source_last_modified_seconds = get_object_output_first_chunk
            .last_modified()
            .as_ref()
            .unwrap()
            .secs();
        let source_last_modified_nanos = get_object_output_first_chunk
            .last_modified()
            .as_ref()
            .unwrap()
            .subsec_nanos();
        let source_last_modified_raw = get_object_output_first_chunk.last_modified().copied();

        if fs_util::check_directory_traversal(key) {
            return Err(anyhow!(S3syncError::DirectoryTraversalError));
        }

        if self.config.dry_run {
            panic!("dry-run is not supported for multipart upload.");
        }

        if fs_util::is_key_a_directory(key) {
            fs_util::create_directory_hierarchy_from_key(self.path.clone(), key).await?;

            return Ok(PutObjectOutput::builder().build());
        }

        let shared_total_upload_size = Arc::new(Mutex::new(Vec::new()));

        let mut temp_file = fs_util::create_temp_file_from_key(&self.path, key).await?;
        let mut file = tokio::fs::File::from_std(temp_file.as_file_mut().try_clone()?);

        let config_chunksize = self.config.transfer_config.multipart_chunksize as usize;

        let byte_stream = convert_to_buf_byte_stream_with_callback(
            get_object_output_first_chunk.body.into_async_read(),
            self.get_stats_sender(),
            source.get_rate_limit_bandwidth(),
            None,
            None,
        );

        self.exec_rate_limit_objects_per_sec().await;

        let first_chunk_content_length =
            get_object_output_first_chunk.content_length.unwrap() as usize;
        let mut chunked_remaining: u64 = 0;
        let mut first_chunk_data = Vec::<u8>::with_capacity(first_chunk_content_length);
        let mut buf_reader = BufReader::new(byte_stream.into_async_read());
        let mut read_data_size = 0;
        loop {
            let result = buf_reader.fill_buf().await;
            if let Err(e) = result {
                warn!(key = &key, "Failed to read data from the body: {e:?}");
                return Err(anyhow!(S3syncError::DownloadForceRetryableError));
            }
            let tmp_buffer = result?;

            if tmp_buffer.is_empty() {
                if read_data_size != first_chunk_content_length {
                    return Err(anyhow!(
                        "Invalid first chunk data size. Expected: {first_chunk_content_length}, Actual: {read_data_size}"
                    ));
                }
                break;
            }
            let buffer_len = tmp_buffer.len();
            first_chunk_data.append(tmp_buffer.to_vec().as_mut());
            buf_reader.consume(buffer_len);

            read_data_size += buffer_len;

            // make it easy to cancel
            chunked_remaining += buffer_len as u64;
            if chunked_remaining > config_chunksize as u64 {
                chunked_remaining = 0;

                if self.cancellation_token.is_cancelled() {
                    warn!(key = key, "sync cancelled.",);
                    return Err(anyhow!(S3syncError::Cancelled));
                }
            }
        }

        let mut offset = 0;
        let mut part_number = 1;
        let mut upload_part_tasks = UploadPartTasks::new();
        loop {
            let chunksize = if part_number == 1 {
                first_chunk_content_length
            } else if offset + config_chunksize as u64 > source_size {
                (source_size - offset) as usize
            } else {
                config_chunksize
            };

            let mut cloned_file = tokio::fs::File::from_std(temp_file.reopen()?);

            let cloned_source = dyn_clone::clone_box(&*(source));
            let source_key = key.to_string();
            let source_version_id = source_version_id.clone();
            // Parts 2..N are read only from the source object that the first chunk was read from.
            let source_if_match = if self.config.disable_multipart_source_if_match {
                None
            } else {
                source_e_tag.clone()
            };
            let source_sse_c = self.config.source_sse_c.clone();
            let source_sse_c_key = self.config.source_sse_c_key.clone();
            let source_sse_c_key_md5 = self.config.source_sse_c_key_md5.clone();

            let additional_checksum_mode = self.config.additional_checksum_mode.clone();

            let total_upload_size = Arc::clone(&shared_total_upload_size);

            let event_manager = self.config.event_manager.clone();

            let cancellation_token = self.cancellation_token.clone();
            let mut chunk_whole_data = Vec::<u8>::with_capacity(chunksize);
            chunk_whole_data.resize_with(chunksize, Default::default);

            if part_number == 1 {
                chunk_whole_data.copy_from_slice(&first_chunk_data);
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

                debug!(
                    key = &source_key,
                    part_number = part_number,
                    offset = offset,
                    chunksize = chunksize,
                    "LocalStorage: write to local file",
                );

                // If the part number is greater than 1, we need to get the object from the source storage.
                if part_number > 1 {
                    let range = Some(format!(
                        "bytes={}-{}",
                        offset,
                        offset + chunksize as u64 - 1
                    ));
                    debug!(
                        key = &source_key,
                        part_number = part_number,
                        "LocalStorage: source get_object() start. range = {range:?}",
                    );

                    let get_object_output = cloned_source
                        .get_object(
                            &source_key,
                            source_version_id.clone(),
                            additional_checksum_mode,
                            range,
                            source_sse_c,
                            source_sse_c_key,
                            source_sse_c_key_md5,
                            source_if_match,
                        )
                        .await
                        .context("get_object() failed.")?;
                    verify_content_range_total_size(&source_key, &get_object_output, source_size)?;
                    let chunk_content_length = get_object_output.content_length.unwrap() as usize;
                    let body = convert_to_buf_byte_stream_with_callback(
                        get_object_output.body.into_async_read(),
                        cloned_source.get_stats_sender().clone(),
                        cloned_source.get_rate_limit_bandwidth(),
                        None,
                        None,
                    )
                    .into_async_read();

                    let mut chunked_remaining: u64 = 0;
                    let mut chunk_data = Vec::<u8>::with_capacity(chunk_content_length);
                    let mut buf_reader = BufReader::new(body);
                    let mut read_data_size = 0;
                    loop {
                        let result = buf_reader.fill_buf().await;
                        if let Err(e) = result {
                            warn!(
                                key = &source_key,
                                "Failed to read data from the body: {e:?}"
                            );
                            return Err(anyhow!(S3syncError::DownloadForceRetryableError));
                        }
                        let tmp_buffer = result.unwrap();

                        if tmp_buffer.is_empty() {
                            if read_data_size != chunk_content_length {
                                return Err(anyhow!(
                                    "Invalid chunk data size. Expected: {chunk_content_length}, Actual: {read_data_size}"
                                ));
                            }
                            break;
                        }

                        let buffer_len = tmp_buffer.len();
                        chunk_data.append(tmp_buffer.to_vec().as_mut());
                        buf_reader.consume(buffer_len);

                        read_data_size += buffer_len;

                        chunked_remaining += buffer_len as u64;
                        if chunked_remaining > config_chunksize as u64 {
                            chunked_remaining = 0;

                            if cancellation_token.is_cancelled() {
                                warn!(key = &source_key, "sync cancelled.",);
                                return Err(anyhow!(S3syncError::Cancelled));
                            }
                        }
                    }

                    chunk_whole_data.copy_from_slice(&chunk_data);
                } else {
                    debug!(
                        key = &source_key,
                        part_number = part_number,
                        first_chunk_content_length = first_chunk_content_length,
                        "LocalStorage: source get_object() skipped for first part.",
                    );
                }

                let chunk_whole_data_size = chunk_whole_data.len();
                cloned_file.seek(io::SeekFrom::Start(offset)).await?;
                cloned_file.write_all(&chunk_whole_data).await?;
                cloned_file.flush().await?;

                let mut event_data = EventData::new(EventType::SYNC_WRITE);
                event_data.key = Some(source_key.to_string());
                // skipcq: RS-W1070
                event_data.source_version_id = source_version_id.clone();
                event_data.source_size = Some(source_size);
                event_data.part_number = Some(part_number);
                event_data.byte_written = Some(chunk_whole_data_size as u64);
                event_manager.trigger_event(event_data).await;

                let mut upload_size_vec = total_upload_size.lock().unwrap();
                upload_size_vec.push(chunk_whole_data_size as u64);

                debug!(
                    key = &source_key,
                    part_number = part_number,
                    "LocalStorage: write_all() completed",
                );

                Ok(())
            });

            upload_part_tasks.push(task);

            part_number += 1;
            offset += chunksize as u64;

            if offset >= source_size {
                break;
            }
        }

        // A failed part stops the other parts of the object.
        upload_part_tasks.join_all(&self.cancellation_token).await?;

        file.flush().await?;
        drop(file);

        let target_object_parts = if let Some(object_checksum) = &object_checksum {
            object_checksum.object_parts.clone()
        } else {
            None
        };

        let target_content_length = fs_util::get_file_size(&temp_file.path().to_path_buf()).await?;
        self.verify_local_file(
            key,
            object_checksum,
            &source_sse,
            &source_e_tag,
            source_size,
            source_additional_checksum,
            source_checksum_algorithm,
            &temp_file.path().to_path_buf(),
            target_object_parts,
            target_content_length,
            source_storage_class == Some(StorageClass::ExpressOnezone),
            source_version_id.clone(),
            source_last_modified_raw,
        )
        .await?;

        let real_path = fs_util::key_to_file_path(self.path.to_path_buf(), key);
        fs_util::persist_temp_file(temp_file, &real_path)?;

        fs_util::set_last_modified(
            self.path.to_path_buf(),
            key,
            source_last_modified_seconds,
            source_last_modified_nanos,
        )?;

        let total_upload_size: u64 = shared_total_upload_size.lock().unwrap().iter().sum();
        if total_upload_size == source_size {
            debug!(
                key,
                total_upload_size, "multipart upload(local) completed successfully."
            );
        } else {
            return Err(anyhow!(format!(
                "multipart upload(local) size mismatch: key={key}, expected = {0}, actual {total_upload_size}",
                source_size
            )));
        }

        let mut event_data = EventData::new(EventType::SYNC_COMPLETE);
        event_data.key = Some(key.to_string());
        // skipcq: RS-W1070
        event_data.source_version_id = source_version_id.clone();
        event_data.source_last_modified = source_last_modified_raw;
        // skipcq: RS-W1070
        event_data.source_etag = source_e_tag.clone();
        event_data.source_size = Some(source_size);
        event_data.target_size = Some(target_content_length);
        self.config.event_manager.trigger_event(event_data).await;

        let lossy_path = real_path.to_string_lossy().to_string();
        info!(
            key = key,
            real_path = lossy_path,
            size = source_size,
            "sync completed.",
        );

        Ok(PutObjectOutput::builder().build())
    }

    // skipcq: RS-R1000
    #[allow(clippy::too_many_arguments)]
    fn list_objects_with_parallel<'a>(
        &'a self,
        prefix: &'a Path,
        sender: &'a Sender<S3syncObject>,
        _max_keys: i32,
        current_depth: usize,
        permit: tokio::sync::OwnedSemaphorePermit,
        warn_as_error: bool,
        sync_with_delete: bool,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let is_root_prefix = prefix.as_os_str().is_empty();
            let path = if is_root_prefix {
                self.path.clone()
            } else {
                prefix.to_path_buf()
            };

            // This is special for test emulation.
            #[allow(clippy::collapsible_if)]
            if cfg!(e2e_test_dangerous_simulations) {
                if self.do_cancel_simulation("LocalStorage::list_objects_target") {
                    if self.cancellation_token.is_cancelled() {
                        return Err(anyhow!(S3syncError::Cancelled));
                    }
                }
            }

            trace!(
                "is_root_prefix: {}, Listing local path: {:?}",
                is_root_prefix, path
            );

            // Until max_parallel_listing_max_depth, we set max_depth to 1 to avoid walking into subdirectories.
            let max_depth = if current_depth <= self.config.max_parallel_listing_max_depth as usize
            {
                1
            } else {
                usize::MAX // effectively unlimited
            };

            // Child directories are listed only after this directory's own entries are done, so
            // that this worker holds its permit for as long as it does any work of its own.
            let mut child_dirs = Vec::new();
            for entry in WalkDir::new(&path)
                .follow_links(self.config.follow_symlinks)
                .max_depth(max_depth)
            {
                if let Err(e) = entry {
                    if is_skipped_not_found_walkdir_error(&e, sync_with_delete) {
                        continue;
                    }
                    if is_not_found_walkdir_error(&e)
                        && e.path().is_some_and(|path| {
                            self.leave_not_found_path_to_delete_stage(path, sync_with_delete)
                        })
                    {
                        continue;
                    }
                    let dangling_symlink = is_dangling_symlink_walkdir_error(&e);

                    let path = e
                        .path()
                        .unwrap_or_else(|| Path::new(""))
                        .to_string_lossy()
                        .to_string();
                    self.send_stats(SyncWarning {
                        key: path.to_string(),
                    })
                    .await;
                    self.set_warning();

                    let error = e.to_string();
                    let message = if dangling_symlink {
                        "symlink target not found."
                    } else {
                        "failed to list local files."
                    };
                    warn!(path = path, error = error, message);

                    let mut event_data = EventData::new(EventType::SYNC_WARNING);
                    event_data.key = Some(path.to_string());
                    event_data.message = Some(format!("{message}: {error}"));
                    self.config.event_manager.trigger_event(event_data).await;

                    if is_fatal_walkdir_error(&e, warn_as_error, sync_with_delete) {
                        self.cancellation_token.cancel();
                        return Err(anyhow!("failed to local list(): {:?}.", e));
                    }
                    continue;
                }

                if current_depth <= self.config.max_parallel_listing_max_depth as usize
                    && entry.as_ref().unwrap().file_type().is_dir()
                    && entry.as_ref().unwrap().path() != path
                {
                    child_dirs.push(entry.unwrap());
                    continue;
                }

                if !self
                    .check_dir_entry(entry.as_ref().unwrap(), warn_as_error, sync_with_delete)
                    .await?
                {
                    continue;
                }

                if self.cancellation_token.is_cancelled() {
                    debug!("list() canceled.");
                    break;
                }

                let mut path = remove_local_path_prefix(
                    entry.as_ref().unwrap().path().to_str().unwrap(),
                    self.path.to_str().unwrap(),
                );

                if cfg!(windows) {
                    path = convert_windows_directory_char_to_slash(&path);
                }

                // This is special for test emulation.
                #[allow(clippy::collapsible_if)]
                if cfg!(e2e_test_dangerous_simulations) {
                    let _ = self.do_cancel_simulation("LocalStorage::list_objects");
                }

                let Some(object) = self
                    .build_listed_object(
                        entry.as_ref().unwrap(),
                        &path,
                        warn_as_error,
                        sync_with_delete,
                    )
                    .await?
                else {
                    continue;
                };
                let object = S3syncObject::NotVersioning(object);

                // This is special for test emulation.
                #[allow(clippy::collapsible_if)]
                if cfg!(e2e_test_dangerous_simulations) {
                    if self.config.allow_e2e_test_dangerous_simulation {
                        simulate_not_found_test_case().await;
                    }
                }

                debug!(
                    key = path.to_string(),
                    "list_objects(): sending local object."
                );
                if let Err(e) = sender
                    .send(object)
                    .await
                    .context("async_channel::Sender::send() failed.")
                {
                    return if !sender.is_closed() { Err(e) } else { Ok(()) };
                }
            }

            // Release the permit before waiting for the children; holding it would deadlock once
            // every permit is held by a waiting parent. From here on this task only waits, so the
            // number of directories being walked never exceeds --max-parallel-listings.
            drop(permit);

            let mut join_set = JoinSet::new();
            for child_dir in child_dirs {
                // Reap finished child directories without waiting, so that a failure is reported
                // promptly while the other child directories are listed concurrently.
                while let Some(join_result) = join_set.try_join_next() {
                    self.check_child_listing_result(join_result)?;
                }

                if self.cancellation_token.is_cancelled() {
                    debug!("list() canceled.");
                    break;
                }

                let child_permit = self
                    .listing_worker_semaphore
                    .clone()
                    .acquire_owned()
                    .await
                    .unwrap();

                let storage = self.clone();
                let sender = sender.clone();
                join_set.spawn(async move {
                    trace!(
                        "is_root_prefix: {}, child dir: {:?}",
                        is_root_prefix,
                        &child_dir.path().to_string_lossy()
                    );
                    storage
                        .list_objects_with_parallel(
                            child_dir.path(),
                            &sender,
                            _max_keys,
                            current_depth + 1,
                            child_permit,
                            warn_as_error,
                            sync_with_delete,
                        )
                        .await
                });
            }

            while let Some(join_result) = join_set.join_next().await {
                self.check_child_listing_result(join_result)?;
            }

            Ok(())
        })
    }

    fn check_child_listing_result(
        &self,
        join_result: std::result::Result<Result<()>, tokio::task::JoinError>,
    ) -> Result<()> {
        match join_result {
            Err(join_error) => {
                error!("Failed to join in local child directory: {}", join_error);
                self.cancellation_token.cancel();
                Err(anyhow!(join_error))
            }
            Ok(Err(task_error)) => {
                error!(
                    "Failed to list local objects in child directory: {}",
                    task_error
                );
                self.cancellation_token.cancel();
                Err(anyhow!(task_error))
            }
            Ok(Ok(())) => Ok(()),
        }
    }

    fn do_cancel_simulation(&self, cancellation_point: &str) -> bool {
        const CANCEL_DANGEROUS_SIMULATION_ENV: &str = "S3SYNC_CANCEL_DANGEROUS_SIMULATION";
        const CANCEL_DANGEROUS_SIMULATION_ENV_ALLOW: &str = "ALLOW";

        if std::env::var(CANCEL_DANGEROUS_SIMULATION_ENV)
            .is_ok_and(|v| v == CANCEL_DANGEROUS_SIMULATION_ENV_ALLOW)
            && self
                .config
                .cancellation_point
                .as_ref()
                .is_some_and(|point| point == cancellation_point)
        {
            error!(
                "cancel simulation has been triggered. This message should not be shown in the production.",
            );
            self.cancellation_token.cancel();
            return true;
        }

        false
    }
}

#[async_trait]
impl StorageTrait for LocalStorage {
    fn is_local_storage(&self) -> bool {
        true
    }

    fn is_express_onezone_storage(&self) -> bool {
        false
    }

    async fn list_objects(
        &self,
        sender: &Sender<S3syncObject>,
        _max_keys: i32,
        warn_as_error: bool,
        sync_with_delete: bool,
    ) -> Result<()> {
        if self.object_to_list.is_none() && self.config.max_parallel_listings > 1 {
            debug!(
                "Using parallel local listing with {} workers.",
                self.config.max_parallel_listings
            );

            let permit = self
                .listing_worker_semaphore
                .clone()
                .acquire_owned()
                .await
                .unwrap();

            return self
                .list_objects_with_parallel(
                    Path::new(""),
                    sender,
                    _max_keys,
                    1,
                    permit,
                    warn_as_error,
                    sync_with_delete,
                )
                .await;
        }

        debug!("Disabled parallel local listing.");

        let walk_path = if let Some(object) = &self.object_to_list {
            let mut tmp_path = self.path.clone();
            tmp_path.push(object.as_str());
            tmp_path
        } else {
            self.path.clone()
        };

        for entry in WalkDir::new(&walk_path).follow_links(self.config.follow_symlinks) {
            if let Err(e) = entry {
                if is_skipped_not_found_walkdir_error(&e, sync_with_delete) {
                    continue;
                }
                if is_not_found_walkdir_error(&e)
                    && e.path().is_some_and(|path| {
                        self.leave_not_found_path_to_delete_stage(path, sync_with_delete)
                    })
                {
                    continue;
                }
                let dangling_symlink = is_dangling_symlink_walkdir_error(&e);

                let path = e
                    .path()
                    .unwrap_or_else(|| Path::new(""))
                    .to_string_lossy()
                    .to_string();
                self.send_stats(SyncWarning {
                    key: path.to_string(),
                })
                .await;
                self.set_warning();

                let error = e.to_string();
                let message = if dangling_symlink {
                    "symlink target not found."
                } else {
                    "failed to list local files."
                };
                warn!(path = path, error = error, message);

                let mut event_data = EventData::new(EventType::SYNC_WARNING);
                event_data.key = Some(path.to_string());
                event_data.message = Some(format!("{message}: {error}"));
                self.config.event_manager.trigger_event(event_data).await;

                if is_fatal_walkdir_error(&e, warn_as_error, sync_with_delete) {
                    self.cancellation_token.cancel();
                    return Err(anyhow!("failed to list(): {:?}.", e));
                }
                continue;
            }

            if !self
                .check_dir_entry(entry.as_ref().unwrap(), warn_as_error, sync_with_delete)
                .await?
            {
                continue;
            }

            if self.cancellation_token.is_cancelled() {
                debug!("list() canceled.");
                break;
            }

            let mut path = remove_local_path_prefix(
                entry.as_ref().unwrap().path().to_str().unwrap(),
                self.path.to_str().unwrap(),
            );

            if cfg!(windows) {
                path = convert_windows_directory_char_to_slash(&path);
            }

            let Some(object) = self
                .build_listed_object(
                    entry.as_ref().unwrap(),
                    &path,
                    warn_as_error,
                    sync_with_delete,
                )
                .await?
            else {
                continue;
            };
            let object = S3syncObject::NotVersioning(object);

            // This is special for test emulation.
            #[allow(clippy::collapsible_if)]
            if cfg!(e2e_test_dangerous_simulations) {
                if self.config.allow_e2e_test_dangerous_simulation {
                    simulate_not_found_test_case().await;
                }
            }

            debug!(
                key = path.to_string(),
                "list_objects(): sending local object."
            );
            if let Err(e) = sender
                .send(object)
                .await
                .context("async_channel::Sender::send() failed.")
            {
                return if !sender.is_closed() { Err(e) } else { Ok(()) };
            }
        }

        Ok(())
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    async fn list_object_versions(
        &self,
        _sender: &Sender<S3syncObject>,
        _max_keys: i32,
        _warn_as_error: bool,
    ) -> Result<()> {
        // local storage does not support versioning.
        unimplemented!();
    }

    async fn list_object_annotations(
        &self,
        _key: &str,
        _version_id: Option<String>,
        _max_annotation_results: i32,
    ) -> Result<AnnotationMap> {
        unimplemented!();
    }

    // skipcq: RS-R1000
    async fn get_object(
        &self,
        key: &str,
        _version_id: Option<String>,
        _checksum_mode: Option<ChecksumMode>,
        range: Option<String>,
        _sse_c: Option<String>,
        _sse_c_key: SseCustomerKey,
        _sse_c_key_md5: Option<String>,
        _if_match: Option<String>,
    ) -> Result<GetObjectOutput> {
        let mut path = self.path.clone();
        path.push(key);

        if !path.clone().try_exists()? {
            let (get_object_error, response) = build_no_such_key_response();

            return Err(anyhow!(SdkError::service_error(get_object_error, response)));
        }

        let content_type = if self.config.no_guess_mime_type {
            None
        } else {
            Some(
                mime_guess::from_path(&path)
                    .first_or_octet_stream()
                    .to_string(),
            )
        };

        let mut need_checksum = true;
        let body;
        let content_length;
        let content_range;
        if range.is_some() {
            let file_range = storage::parse_range_header(&range.unwrap())?;
            let byte_stream = ByteStream::read_from()
                .path(path.clone())
                .offset(file_range.offset)
                .length(Length::Exact(file_range.size))
                .buffer_size(self.config.transfer_config.multipart_chunksize as usize)
                .build()
                .await;
            body = match byte_stream {
                Ok(byte_stream) => Some(byte_stream),
                Err(e) => {
                    // The ranges are computed from the listed size, so a range past the end of
                    // the file means that the file has shrunk after it was listed.
                    let file_size = fs_util::get_file_size(&path).await?;
                    if file_range.offset + file_range.size > file_size {
                        warn!(
                            key = key,
                            file_size = file_size,
                            range_offset = file_range.offset,
                            range_size = file_range.size,
                            "the requested range is past the end of the file. \
                             the source object was modified after it was listed."
                        );
                        return Err(anyhow!(S3syncError::SourceObjectModified));
                    }
                    return Err(e.into());
                }
            };
            // For performance, if the range is specified, we need to calculate the checksum only if the offset is 0.
            need_checksum = file_range.offset == 0;
            content_length = file_range.size as i64;
            content_range = Some(format!(
                "bytes {}-{}/{}",
                file_range.offset,
                file_range.offset + file_range.size - 1,
                fs_util::get_file_size(&path).await?
            ));
        } else {
            body = Some(ByteStream::from_path(path.clone()).await?);
            content_length = fs_util::get_file_size(&path).await? as i64;
            content_range = None;
        }

        if self.config.dry_run || self.config.disable_additional_checksum_verify {
            need_checksum = false;
        }

        // The last modified time is read before the checksum is calculated, so that a file
        // modified while or after it is calculated has another last modified time afterwards.
        let last_modified = fs_util::get_last_modified(&path).await?;

        let checksum = if self.config.additional_checksum_algorithm.is_some() && need_checksum {
            Some(
                generate_checksum_from_path_with_chunksize(
                    &path,
                    self.config
                        .additional_checksum_algorithm
                        .as_ref()
                        .unwrap()
                        .clone(),
                    self.config.transfer_config.multipart_chunksize as usize,
                    self.config.transfer_config.multipart_threshold as usize,
                    self.config.full_object_checksum,
                    self.cancellation_token.clone(),
                )
                .await
                .map_err(|e| source_modified_if_unexpected_eof(key, e))?,
            )
        } else {
            None
        };

        let checksum_sha256 = if self.config.additional_checksum_algorithm.is_some()
            && need_checksum
            && matches!(
                self.config.additional_checksum_algorithm.as_ref().unwrap(),
                ChecksumAlgorithm::Sha256
            ) {
            checksum.clone()
        } else {
            None
        };

        let checksum_sha1 = if self.config.additional_checksum_algorithm.is_some()
            && need_checksum
            && matches!(
                self.config.additional_checksum_algorithm.as_ref().unwrap(),
                ChecksumAlgorithm::Sha1
            ) {
            checksum.clone()
        } else {
            None
        };

        let checksum_crc32 = if self.config.additional_checksum_algorithm.is_some()
            && need_checksum
            && matches!(
                self.config.additional_checksum_algorithm.as_ref().unwrap(),
                ChecksumAlgorithm::Crc32
            ) {
            checksum.clone()
        } else {
            None
        };

        let checksum_crc32_c = if self.config.additional_checksum_algorithm.is_some()
            && need_checksum
            && matches!(
                self.config.additional_checksum_algorithm.as_ref().unwrap(),
                ChecksumAlgorithm::Crc32C
            ) {
            checksum.clone()
        } else {
            None
        };

        let checksum_crc64_nvme = if self.config.additional_checksum_algorithm.is_some()
            && need_checksum
            && matches!(
                self.config.additional_checksum_algorithm.as_ref().unwrap(),
                ChecksumAlgorithm::Crc64Nvme
            ) {
            checksum.clone()
        } else {
            None
        };

        let checksum_md5 = if self.config.additional_checksum_algorithm.is_some()
            && need_checksum
            && matches!(
                self.config.additional_checksum_algorithm.as_ref().unwrap(),
                ChecksumAlgorithm::Md5
            ) {
            checksum.clone()
        } else {
            None
        };

        let checksum_sha512 = if self.config.additional_checksum_algorithm.is_some()
            && need_checksum
            && matches!(
                self.config.additional_checksum_algorithm.as_ref().unwrap(),
                ChecksumAlgorithm::Sha512
            ) {
            checksum.clone()
        } else {
            None
        };

        let checksum_xxhash128 = if self.config.additional_checksum_algorithm.is_some()
            && need_checksum
            && matches!(
                self.config.additional_checksum_algorithm.as_ref().unwrap(),
                ChecksumAlgorithm::Xxhash128
            ) {
            checksum.clone()
        } else {
            None
        };

        let checksum_xxhash3 = if self.config.additional_checksum_algorithm.is_some()
            && need_checksum
            && matches!(
                self.config.additional_checksum_algorithm.as_ref().unwrap(),
                ChecksumAlgorithm::Xxhash3
            ) {
            checksum.clone()
        } else {
            None
        };

        let checksum_xxhash64 = if self.config.additional_checksum_algorithm.is_some()
            && need_checksum
            && matches!(
                self.config.additional_checksum_algorithm.as_ref().unwrap(),
                ChecksumAlgorithm::Xxhash64
            ) {
            checksum.clone()
        } else {
            None
        };

        Ok(GetObjectOutputBuilder::default()
            .set_content_length(Some(content_length))
            .set_content_type(content_type)
            .set_content_range(content_range)
            .last_modified(last_modified)
            .set_body(body)
            .set_checksum_sha256(checksum_sha256)
            .set_checksum_sha1(checksum_sha1)
            .set_checksum_crc32(checksum_crc32)
            .set_checksum_crc32_c(checksum_crc32_c)
            .set_checksum_crc64_nvme(checksum_crc64_nvme)
            .set_checksum_md5(checksum_md5)
            .set_checksum_sha512(checksum_sha512)
            .set_checksum_xxhash128(checksum_xxhash128)
            .set_checksum_xxhash3(checksum_xxhash3)
            .set_checksum_xxhash64(checksum_xxhash64)
            .build())
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    async fn get_object_versions(&self, _key: &str, _max_keys: i32) -> Result<Vec<ObjectVersion>> {
        // local storage does not support versioning.
        unimplemented!();
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    async fn get_object_tagging(
        &self,
        _key: &str,
        _version_id: Option<String>,
    ) -> Result<GetObjectTaggingOutput> {
        // local storage does not support tagging.
        unimplemented!();
    }

    async fn head_object(
        &self,
        key: &str,
        _version_id: Option<String>,
        _checksum_mode: Option<ChecksumMode>,
        _range: Option<String>,
        _sse_c: Option<String>,
        _sse_c_key: SseCustomerKey,
        _sse_c_key_md5: Option<String>,
    ) -> Result<HeadObjectOutput> {
        let path = fs_util::key_to_file_path(self.path.to_path_buf(), key);

        let result = path.try_exists();
        if let Err(e) = result {
            self.send_stats(SyncWarning {
                key: key.to_string(),
            })
            .await;
            self.set_warning();

            let error = e.to_string();

            let message = "failed to access local file.";
            let mut event_data = EventData::new(EventType::SYNC_WARNING);
            event_data.key = Some(key.to_string());
            event_data.message = Some(format!("{message}: {error}"));
            self.config.event_manager.trigger_event(event_data).await;

            let source = e.source();
            warn!(error = error, source = source, message);

            return Err(anyhow!("failed to path.try_exists()."));
        }

        if !result? {
            let (head_object_error, response) = build_not_found_response();

            return Err(anyhow!(SdkError::service_error(
                head_object_error,
                response
            )));
        }

        if path.is_dir() {
            // A file cannot be written over a directory, so a key that does not represent a
            // directory must not be reported as an existing object.
            if !fs_util::is_key_a_directory(key) {
                return Err(anyhow!(
                    "the local path for the key is a directory. key={}, path={}.",
                    key,
                    path.to_string_lossy()
                ));
            }

            return Ok(HeadObjectOutputBuilder::default()
                .set_content_length(Some(0))
                .last_modified(DateTime::from(
                    tokio::fs::metadata(&path).await?.modified()?,
                ))
                .build());
        }

        Ok(HeadObjectOutputBuilder::default()
            .set_content_length(Some(fs_util::get_file_size(&path).await? as i64))
            .last_modified(fs_util::get_last_modified(&path).await?)
            .build())
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    async fn head_object_first_part(
        &self,
        _key: &str,
        _version_id: Option<String>,
        _checksum_mode: Option<ChecksumMode>,
        _sse_c: Option<String>,
        _sse_c_key: SseCustomerKey,
        _sse_c_key_md5: Option<String>,
    ) -> Result<HeadObjectOutput> {
        unimplemented!();
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    async fn get_object_parts(
        &self,
        _key: &str,
        _version_id: Option<String>,
        _sse_c: Option<String>,
        _sse_c_key: SseCustomerKey,
        _sse_c_key_md5: Option<String>,
    ) -> Result<Vec<ObjectPart>> {
        // local storage does not support multipart upload.
        unimplemented!();
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    async fn get_object_parts_attributes(
        &self,
        _key: &str,
        _version_id: Option<String>,
        _max_parts: i32,
        _sse_c: Option<String>,
        _sse_c_key: SseCustomerKey,
        _sse_c_key_md5: Option<String>,
    ) -> Result<Vec<ObjectPart>> {
        // local storage does not support multipart upload.
        unimplemented!();
    }

    async fn get_object_annotation(
        &self,
        _key: &str,
        _version_id: Option<String>,
        _annotation_name: &str,
        _checksum_mode: Option<ChecksumMode>,
    ) -> Result<GetObjectAnnotationOutput> {
        unimplemented!();
    }

    async fn put_object(
        &self,
        key: &str,
        source: Storage,
        source_size: u64,
        source_additional_checksum: Option<String>,
        get_object_output_first_chunk: GetObjectOutput,
        _tagging: Option<String>,
        object_checksum: Option<ObjectChecksum>,
        _if_match: Option<String>,
        _if_none_match: Option<String>,
        _copy_source_if_match: Option<String>,
    ) -> Result<PutObjectOutput> {
        if get_object_output_first_chunk.content_range.is_none() {
            // with --dry-run, it always goes to a single part upload.
            self.put_object_single_part(
                key,
                source,
                get_object_output_first_chunk,
                _tagging,
                object_checksum,
            )
            .await
        } else {
            self.put_object_multipart(
                key,
                source,
                source_size,
                source_additional_checksum,
                get_object_output_first_chunk,
                _tagging,
                object_checksum,
            )
            .await
        }
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    async fn put_object_tagging(
        &self,
        _key: &str,
        _version_id: Option<String>,
        _tagging: Tagging,
    ) -> Result<PutObjectTaggingOutput> {
        // local storage does not support tagging.
        unimplemented!();
    }

    async fn delete_object(
        &self,
        key: &str,
        _version_id: Option<String>,
        _if_match: Option<String>,
    ) -> Result<DeleteObjectOutput> {
        let file_to_delete = fs_util::key_to_file_path(self.path.to_path_buf(), key);
        let lossy_path = file_to_delete.to_string_lossy().to_string();

        if self.config.dry_run {
            info!(
                key = key,
                real_path = lossy_path,
                "[dry-run] delete completed.",
            );

            return Ok(DeleteObjectOutput::builder().build());
        }

        tokio::fs::remove_file(&file_to_delete).await?;

        info!(key = key, real_path = lossy_path, "delete completed.",);

        Ok(DeleteObjectOutput::builder().build())
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    async fn delete_object_tagging(
        &self,
        _key: &str,
        _version_id: Option<String>,
    ) -> Result<DeleteObjectTaggingOutput> {
        // local storage does not support tagging.
        unimplemented!();
    }

    async fn delete_object_annotation(
        &self,
        _key: &str,
        _version_id: Option<String>,
        _annotation_name: &str,
    ) -> Result<DeleteObjectAnnotationOutput> {
        unimplemented!();
    }

    async fn copy_object_annotation(
        &self,
        _key: &str,
        _version_id: Option<String>,
        _annotation_name: &str,
        _source_annotation: GetObjectAnnotationOutput,
    ) -> Result<PutObjectAnnotationOutput> {
        unimplemented!();
    }
    #[cfg_attr(coverage_nightly, coverage(off))]
    async fn is_versioning_enabled(&self) -> Result<bool> {
        unimplemented!();
    }

    fn get_client(&self) -> Option<Arc<Client>> {
        None
    }

    fn get_stats_sender(&self) -> Sender<SyncStatistics> {
        self.stats_sender.clone()
    }

    async fn send_stats(&self, stats: SyncStatistics) {
        let _ = self.stats_sender.send(stats).await;
    }
    fn get_local_path(&self) -> PathBuf {
        self.path.clone()
    }

    fn get_rate_limit_bandwidth(&self) -> Option<Arc<RateLimiter>> {
        self.rate_limit_bandwidth.clone()
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    fn generate_copy_source_key(&self, _: &str, _: Option<String>) -> String {
        unimplemented!()
    }

    fn set_warning(&self) {
        self.has_warning.store(true, Ordering::SeqCst);
    }

    fn unlisted_keys(&self) -> Vec<String> {
        self.unlisted_keys.lock().unwrap().clone()
    }
}

async fn simulate_not_found_test_case() {
    #[cfg(e2e_test_dangerous_simulations)]
    {
        const NOT_FOUND_TEST_FILE: &str = "./playground/not_found_test/s3sync_not_found_test_66143ea2-53cb-4ee9-98d6-7067bf5f325d";
        const NOT_FOUND_DANGEROUS_SIMULATION_ENV: &str = "S3SYNC_NOT_FOUND_DANGEROUS_SIMULATION";
        const NOT_FOUND_DANGEROUS_SIMULATION_ENV_ALLOW: &str = "ALLOW";

        if std::env::var(NOT_FOUND_DANGEROUS_SIMULATION_ENV)
            .is_ok_and(|v| v == NOT_FOUND_DANGEROUS_SIMULATION_ENV_ALLOW)
        {
            tracing::error!(
                "remove not found test file. This message should not be shown in the production."
            );
            let _ = tokio::fs::remove_file(PathBuf::from(NOT_FOUND_TEST_FILE)).await;
        }
    }
}

/// Whether a WalkDir error only means that there is nothing to list at the path, so that the
/// path is skipped without a warning.
///
/// A NotFound error is reported for a dangling symlink, and for a file or directory removed
/// (or renamed) while the listing is running. Both are skipped, except in the source listing
/// with --delete (`sync_with_delete`), where the objects under the path are deleted from the
/// target. A removed entry's files may still exist elsewhere, e.g. in a renamed directory, and
/// a dangling symlink may point to a disk that is not mounted, so the error is reported and
/// fails the listing instead (`is_fatal_walkdir_error()`), unless the path is left to the
/// delete stage (`LocalStorage::leave_not_found_path_to_delete_stage()`).
fn is_skipped_not_found_walkdir_error(error: &walkdir::Error, sync_with_delete: bool) -> bool {
    !sync_with_delete && is_not_found_walkdir_error(error)
}

fn is_not_found_walkdir_error(error: &walkdir::Error) -> bool {
    error
        .io_error()
        .is_some_and(|io_error| io_error.kind() == io::ErrorKind::NotFound)
}

/// Whether a WalkDir error is a NotFound error on a symlink whose target still does not exist,
/// so that the warning can name the cause.
///
/// A symlink repointed to an existing target after WalkDir failed on it (e.g. a release-style
/// `current` symlink switched to a new directory), or whose target has been created since, is
/// not dangling, and gets the generic warning. So does a file or directory recreated after
/// WalkDir failed on it.
fn is_dangling_symlink_walkdir_error(error: &walkdir::Error) -> bool {
    if !is_not_found_walkdir_error(error) {
        return false;
    }

    error.path().is_some_and(|path| {
        path.symlink_metadata()
            .is_ok_and(|metadata| metadata.file_type().is_symlink())
            && std::fs::metadata(path)
                .is_err_and(|io_error| io_error.kind() == io::ErrorKind::NotFound)
    })
}

/// Decides whether a WalkDir error must fail the listing.
///
/// With `--delete`, only a real I/O failure is fatal, because it can hide source files and so
/// cause target objects to be deleted by mistake. This includes a NotFound error: a directory
/// removed while the listing is running may have been renamed, and a dangling symlink may point
/// to a disk that is not mounted. A symlink loop has no I/O error and hides nothing: the files
/// behind it are listed through their real path.
fn is_fatal_walkdir_error(
    error: &walkdir::Error,
    warn_as_error: bool,
    sync_with_delete: bool,
) -> bool {
    warn_as_error || (sync_with_delete && error.io_error().is_some())
}

/// Whether the error is a NotFound I/O error, which means that a listed file has been removed.
/// The checksum of a source file is calculated up to the size that the file had when it was
/// opened, so an unexpected end of file means that the file has shrunk while it was read.
fn source_modified_if_unexpected_eof(key: &str, error: anyhow::Error) -> anyhow::Error {
    let is_unexpected_eof = error
        .downcast_ref::<io::Error>()
        .is_some_and(|e| e.kind() == io::ErrorKind::UnexpectedEof);
    if !is_unexpected_eof {
        return error;
    }

    warn!(
        key = key,
        "the file has shrunk while its checksum was calculated. \
         the source object was modified after it was listed."
    );
    anyhow!(S3syncError::SourceObjectModified)
}

fn is_not_found_error(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<io::Error>()
            .is_some_and(|io_error| io_error.kind() == io::ErrorKind::NotFound)
    })
}

fn remove_local_path_prefix(path: &str, prefix: &str) -> String {
    if path == prefix {
        let path = PathBuf::from(path);
        return path.file_name().unwrap().to_str().unwrap().to_string();
    }

    let mut without_prefix_path = path.replacen(prefix, "", 1);

    if without_prefix_path.starts_with(std::path::MAIN_SEPARATOR) {
        without_prefix_path = without_prefix_path.replacen(std::path::MAIN_SEPARATOR, "", 1);
    }
    without_prefix_path
}

/// Builds the object for a listed file. If the file has been removed after it was listed, the
/// error is a NotFound I/O error (see `is_not_found_error()`), and the caller decides whether it
/// is a listing failure.
fn build_object_from_dir_entry(
    entry: &DirEntry,
    key: &str,
    e_tag: Option<String>,
    checksum_algorithm: Option<ChecksumAlgorithm>,
) -> Result<Object> {
    let (size, modified) = entry
        .metadata()
        .map_err(io::Error::from)
        .and_then(|metadata| Ok((metadata.len(), metadata.modified()?)))
        .with_context(|| {
            format!(
                "failed to get metadata of a local file: {}",
                entry.path().to_string_lossy()
            )
        })?;

    Ok(Object::builder()
        .set_key(Some(key.to_string()))
        .set_size(Some(i64::try_from(size).with_context(|| {
            format!(
                "local file size is out of range: {}",
                entry.path().to_string_lossy()
            )
        })?))
        .set_last_modified(Some(DateTime::from(modified)))
        .set_e_tag(e_tag)
        .set_checksum_algorithm(checksum_algorithm.map(|algorithm| vec![algorithm]))
        .build())
}

fn build_not_found_response() -> (HeadObjectError, Response<SdkBody>) {
    let head_object_error =
        HeadObjectError::NotFound(aws_sdk_s3::types::error::NotFound::builder().build());
    let response = Response::new(StatusCode::try_from(404).unwrap(), SdkBody::from(r#""#));
    (head_object_error, response)
}

fn build_no_such_key_response() -> (GetObjectError, Response<SdkBody>) {
    let get_object_error =
        GetObjectError::NoSuchKey(aws_sdk_s3::types::error::NoSuchKey::builder().build());
    let response = Response::new(StatusCode::try_from(404).unwrap(), SdkBody::from(r#""#));
    (get_object_error, response)
}

fn convert_windows_directory_char_to_slash(path: &str) -> String {
    path.replace('\\', "/")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::args::parse_from_args;
    use crate::storage::checksum::AdditionalChecksum;
    use crate::storage::local::remove_local_path_prefix;
    use crate::types::token::create_pipeline_cancellation_token;
    use tokio::io::AsyncReadExt;
    use tracing_subscriber::EnvFilter;

    #[test]
    fn source_modified_if_unexpected_eof_maps_unexpected_eof() {
        let error = source_modified_if_unexpected_eof(
            "key",
            io::Error::from(io::ErrorKind::UnexpectedEof).into(),
        );

        assert_eq!(
            error.downcast_ref::<S3syncError>(),
            Some(&S3syncError::SourceObjectModified)
        );
    }

    #[test]
    fn source_modified_if_unexpected_eof_keeps_other_errors() {
        let error = source_modified_if_unexpected_eof(
            "key",
            io::Error::from(io::ErrorKind::PermissionDenied).into(),
        );
        assert_eq!(
            error.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::PermissionDenied
        );

        let error = source_modified_if_unexpected_eof("key", anyhow!(S3syncError::Cancelled));
        assert!(is_cancelled_error(&error));
    }

    // The error of a file that is shorter than expected by the checksum calculation is the one
    // that source_modified_if_unexpected_eof() maps.
    #[tokio::test]
    async fn source_modified_if_unexpected_eof_maps_short_read_error() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("data");
        std::fs::write(&path, b"0123456789").unwrap();
        let mut file = tokio::fs::File::open(&path).await.unwrap();
        let mut buffer = vec![0u8; 16];

        let error = crate::storage::e_tag_verify::read_part_strictly(
            &mut file,
            11,
            &mut buffer,
            &create_pipeline_cancellation_token(),
            |_| {},
        )
        .await
        .unwrap_err();

        let error = source_modified_if_unexpected_eof("key", error);
        assert_eq!(
            error.downcast_ref::<S3syncError>(),
            Some(&S3syncError::SourceObjectModified)
        );
    }

    const TEST_DATA_SIZE: u64 = 5;
    const TEST_SOURCE_OBJECTS_COUNT: usize = 6;

    #[test]
    #[cfg(target_family = "unix")]
    fn remove_path_prefix_test_unix() {
        init_dummy_tracing_subscriber();

        assert_eq!(remove_local_path_prefix("./dir1/data1", "./dir1"), "data1");
        assert_eq!(remove_local_path_prefix("./dir1/data1", "./dir1/"), "data1");
        assert_eq!(remove_local_path_prefix("dir1/data1", "dir1"), "data1");
        assert_eq!(remove_local_path_prefix("dir1/data1", "dir1/"), "data1");
        assert_eq!(remove_local_path_prefix("/dir1/data1", "/dir1"), "data1");
        assert_eq!(remove_local_path_prefix("/dir1/data1", "/dir1/"), "data1");
        assert_eq!(
            remove_local_path_prefix("/dir1/data1", "/dir1/data1"),
            "data1"
        );
        assert_eq!(
            remove_local_path_prefix("/dir1/data1/dir1/", "dir1/"),
            "data1/dir1/"
        );
        assert_eq!(
            remove_local_path_prefix("/dir1/data1/dir1/data1", "dir1/"),
            "data1/dir1/data1"
        );
    }

    #[test]
    #[cfg(target_family = "windows")]
    fn remove_path_prefix_test_windows() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            remove_local_path_prefix(".\\dir1\\data1", ".\\dir1"),
            "data1"
        );
        assert_eq!(
            remove_local_path_prefix(".\\dir1\\data1", ".\\dir1\\"),
            "data1"
        );
        assert_eq!(remove_local_path_prefix("dir1\\data1", "dir1"), "data1");
        assert_eq!(remove_local_path_prefix("dir1\\data1", "dir1\\"), "data1");
        assert_eq!(remove_local_path_prefix("\\dir1\\data1", "\\dir1"), "data1");
        assert_eq!(
            remove_local_path_prefix("\\dir1\\data1", "\\dir1\\"),
            "data1"
        );
        assert_eq!(
            remove_local_path_prefix("\\dir1\\data1", "\\dir1\\data1"),
            "data1"
        );

        assert_eq!(
            remove_local_path_prefix(
                "C:\\Users\\Administrator\\Documents\\s3sync",
                "C:\\Users\\Administrator\\Documents"
            ),
            "s3sync"
        );

        assert_eq!(
            remove_local_path_prefix("\\dir1\\data1\\dir1\\", "dir1\\"),
            "data1\\dir1\\"
        );
        assert_eq!(
            remove_local_path_prefix("\\dir1\\data1\\dir1\\data1", "\\dir1\\"),
            "data1\\dir1\\data1"
        );
    }

    #[test]
    fn build_object_from_dir_entry_test() {
        init_dummy_tracing_subscriber();

        let mut entry_iter = WalkDir::new("./test_data/5byte.dat").into_iter();
        let entry = entry_iter.next().unwrap().unwrap();
        let object =
            build_object_from_dir_entry(&entry, "test_data/5byte.dat", None, None).unwrap();

        assert_eq!(object.key().unwrap(), "test_data/5byte.dat");
        assert_eq!(object.size().unwrap(), TEST_DATA_SIZE as i64);
        assert!(object.last_modified().is_some());
        assert!(object.checksum_algorithm().is_empty());
    }

    // On Windows, walkdir caches the metadata read while listing, so a vanished file is not
    // noticed here.
    #[test]
    #[cfg(target_family = "unix")]
    fn build_object_from_dir_entry_vanished_file() {
        init_dummy_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("file.dat");
        std::fs::write(&file_path, b"data").unwrap();

        let entry = WalkDir::new(&file_path)
            .into_iter()
            .next()
            .unwrap()
            .unwrap();

        // The file is removed after it was listed.
        std::fs::remove_file(&file_path).unwrap();

        let object = build_object_from_dir_entry(&entry, "file.dat", None, None);
        assert!(is_not_found_error(&object.unwrap_err()));
    }

    fn build_check_etag_test_config(target_path: &str) -> Config {
        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "--check-etag",
            "s3://dummy-bucket",
            target_path,
        ];
        Config::try_from(parse_from_args(args).unwrap()).unwrap()
    }

    // On Windows, a file cannot be removed while it is listed in the same way, and walkdir
    // caches the metadata.
    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn build_listed_object_check_etag_vanished_file() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        // A vanished file is skipped without a warning, even with warn-as-error, unless the
        // listing decides what --delete deletes.
        for (warn_as_error, sync_with_delete, expect_fatal) in [
            (false, false, false),
            (true, false, false),
            (false, true, true),
            (true, true, true),
        ] {
            let temp_dir = tempfile::tempdir().unwrap();
            let file_path = temp_dir.path().join("file.dat");
            std::fs::write(&file_path, b"data").unwrap();

            let entry = WalkDir::new(&file_path)
                .into_iter()
                .next()
                .unwrap()
                .unwrap();

            let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
            let config = build_check_etag_test_config(&target_path);
            let has_warning = Arc::new(AtomicBool::new(false));
            let cancellation_token = create_pipeline_cancellation_token();
            let storage = build_local_storage_struct(
                &config,
                cancellation_token.clone(),
                has_warning.clone(),
            );

            // The file is removed after it was listed, before its ETag is generated.
            std::fs::remove_file(&file_path).unwrap();

            let result = storage
                .build_listed_object(&entry, "file.dat", warn_as_error, sync_with_delete)
                .await;

            if expect_fatal {
                assert!(is_not_found_error(&result.unwrap_err()));
            } else {
                assert!(result.unwrap().is_none());
            }
            assert_eq!(has_warning.load(Ordering::SeqCst), expect_fatal);
            assert_eq!(cancellation_token.is_cancelled(), expect_fatal);
        }
    }

    // Without --check-etag, a vanished file is noticed when its metadata is read.
    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn build_listed_object_vanished_file_is_fatal_with_delete() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("file.dat");
        std::fs::write(&file_path, b"data").unwrap();

        let entry = WalkDir::new(&file_path)
            .into_iter()
            .next()
            .unwrap()
            .unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            &target_path,
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let has_warning = Arc::new(AtomicBool::new(false));
        let cancellation_token = create_pipeline_cancellation_token();
        let storage =
            build_local_storage_struct(&config, cancellation_token.clone(), has_warning.clone());

        std::fs::remove_file(&file_path).unwrap();

        let result = storage
            .build_listed_object(&entry, "file.dat", false, true)
            .await;

        assert!(is_not_found_error(&result.unwrap_err()));
        assert!(has_warning.load(Ordering::SeqCst));
        assert!(cancellation_token.is_cancelled());
    }

    #[tokio::test]
    async fn build_listed_object_check_etag() {
        init_dummy_tracing_subscriber();

        let entry = WalkDir::new("./test_data/5byte.dat")
            .into_iter()
            .next()
            .unwrap()
            .unwrap();

        let config = build_check_etag_test_config("./test_data/");
        let has_warning = Arc::new(AtomicBool::new(false));
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            has_warning.clone(),
        );

        let object = storage
            .build_listed_object(&entry, "5byte.dat", false, false)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(object.key().unwrap(), "5byte.dat");
        assert!(object.e_tag().is_some());
        assert!(!has_warning.load(Ordering::SeqCst));
    }

    // Reading a directory as a file fails with an I/O error other than NotFound.
    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn build_listed_object_read_error_warning() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let dir_path = temp_dir.path().join("dir");
        std::fs::create_dir(&dir_path).unwrap();

        let entry = WalkDir::new(&dir_path).into_iter().next().unwrap().unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_check_etag_test_config(&target_path);
        let has_warning = Arc::new(AtomicBool::new(false));
        let cancellation_token = create_pipeline_cancellation_token();
        let storage =
            build_local_storage_struct(&config, cancellation_token.clone(), has_warning.clone());

        let result = storage
            .build_listed_object(&entry, "dir", false, false)
            .await;

        assert!(result.unwrap().is_none());
        assert!(has_warning.load(Ordering::SeqCst));
        assert!(!cancellation_token.is_cancelled());
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn build_listed_object_read_error_is_fatal_with_warn_as_error_or_delete() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let dir_path = temp_dir.path().join("dir");
        std::fs::create_dir(&dir_path).unwrap();

        let entry = WalkDir::new(&dir_path).into_iter().next().unwrap().unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_check_etag_test_config(&target_path);

        for (warn_as_error, sync_with_delete) in [(true, false), (false, true)] {
            let has_warning = Arc::new(AtomicBool::new(false));
            let cancellation_token = create_pipeline_cancellation_token();
            let storage = build_local_storage_struct(
                &config,
                cancellation_token.clone(),
                has_warning.clone(),
            );

            let result = storage
                .build_listed_object(&entry, "dir", warn_as_error, sync_with_delete)
                .await;

            assert!(result.is_err());
            assert!(has_warning.load(Ordering::SeqCst));
            assert!(cancellation_token.is_cancelled());
        }
    }

    #[test]
    fn is_not_found_error_test() {
        assert!(is_not_found_error(&anyhow!(io::Error::from(
            io::ErrorKind::NotFound
        ))));
        assert!(is_not_found_error(
            &anyhow!(io::Error::from(io::ErrorKind::NotFound)).context("context")
        ));
        assert!(!is_not_found_error(&anyhow!(io::Error::from(
            io::ErrorKind::PermissionDenied
        ))));
        assert!(!is_not_found_error(&anyhow!("not an I/O error")));
    }

    #[test]
    fn build_object_from_dir_entry_checksum() {
        init_dummy_tracing_subscriber();

        let mut entry_iter = WalkDir::new("./test_data/5byte.dat").into_iter();
        let entry = entry_iter.next().unwrap().unwrap();
        let object = build_object_from_dir_entry(
            &entry,
            "test_data/5byte.dat",
            None,
            Some(ChecksumAlgorithm::Sha256),
        )
        .unwrap();
        assert_eq!(object.key().unwrap(), "test_data/5byte.dat");
        assert_eq!(object.size().unwrap(), TEST_DATA_SIZE as i64);
        assert!(object.last_modified().is_some());
        assert_eq!(object.checksum_algorithm().as_ref().len(), 1);
        assert_eq!(object.checksum_algorithm()[0], ChecksumAlgorithm::Sha256);
    }

    #[tokio::test]
    async fn create_storage() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "source_access_key",
            "--source-secret-access-key",
            "source_secret_access_key",
            "s3://source-bucket",
            "/target-dir",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;
    }

    #[tokio::test]
    async fn is_local_storage() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "source_access_key",
            "--source-secret-access-key",
            "source_secret_access_key",
            "s3://source-bucket",
            "/target-dir",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        assert!(storage.is_local_storage());
    }

    #[tokio::test]
    #[should_panic]
    async fn create_storage_panic_not_local_storage() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "source_access_key",
            "--source-secret-access-key",
            "source_secret_access_key",
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "s3://source-bucket",
            "s3://target-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;
    }

    #[tokio::test]
    async fn stats_channel_test() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "source_access_key",
            "--source-secret-access-key",
            "source_secret_access_key",
            "s3://source-bucket",
            "test_data/source/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, stats_receiver) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let stats_sender = storage.get_stats_sender();

        stats_sender.send(SyncBytes(0)).await.unwrap();
        assert_eq!(stats_receiver.recv().await.unwrap(), SyncBytes(0));
    }

    #[tokio::test]
    async fn list_storage() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/source/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
        storage
            .list_objects(&sender, 1000, false, false)
            .await
            .unwrap();

        assert_eq!(receiver.len(), TEST_SOURCE_OBJECTS_COUNT);

        if let S3syncObject::NotVersioning(object) = receiver.recv().await.unwrap() {
            assert!(object.key().is_some());
            assert!(object.last_modified().is_some());
        } else {
            panic!("NotVersioning object not found")
        }
    }

    #[tokio::test]
    async fn list_storage_not_found() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/notfound/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let (sender, _) = async_channel::bounded::<S3syncObject>(1000);
        storage
            .list_objects(&sender, 1000, false, false)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_special_files() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "/dev/fd",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let (sender, _) = async_channel::bounded::<S3syncObject>(1000);
        storage
            .list_objects(&sender, 1000, false, false)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_socket_is_skipped_with_warn_as_error() {
        init_dummy_tracing_subscriber();

        // A Unix domain socket is not a regular file. It is skipped by its file type without
        // being opened, so even with warn-as-error the listing succeeds without a warning.
        let temp_dir = tempfile::tempdir().unwrap();
        let _listener =
            std::os::unix::net::UnixListener::bind(temp_dir.path().join("special.sock")).unwrap();
        let target_path = temp_dir.path().to_str().unwrap();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            target_path,
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();
        let has_warning = Arc::new(AtomicBool::new(false));

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            has_warning.clone(),
            None,
        )
        .await;

        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
        assert!(
            storage
                .list_objects(&sender, 1000, true, false)
                .await
                .is_ok()
        );
        assert_eq!(receiver.len(), 0);
        assert!(!has_warning.load(Ordering::SeqCst));
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn list_storage_special_files_linux() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "/proc/self/fd",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let (sender, _) = async_channel::bounded::<S3syncObject>(1000);
        storage
            .list_objects(&sender, 1000, false, false)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[cfg(target_family = "windows")]
    async fn list_storage_for_windows() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/for_windows/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
        storage
            .list_objects(&sender, 1000, false, false)
            .await
            .unwrap();

        if let S3syncObject::NotVersioning(object) = receiver.recv().await.unwrap() {
            assert_eq!(object.key().unwrap(), "dir1/data1");
            assert!(object.last_modified().is_some());
        } else {
            panic!("NotVersioning object not found")
        }
    }

    #[tokio::test]
    async fn list_storage_canceled() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/source",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            cancellation_token.clone(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);

        cancellation_token.cancel();
        storage
            .list_objects(&sender, 1000, false, false)
            .await
            .unwrap();

        assert_eq!(receiver.len(), 0);
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_permission_warn_as_error() {
        init_dummy_tracing_subscriber();

        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let mut permissions = fs::metadata("./test_data/denied_dir6")
            .unwrap()
            .permissions();
        permissions.set_mode(0o000);
        fs::set_permissions("./test_data/denied_dir6", permissions).unwrap();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/denied_dir6",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let (sender, _) = async_channel::bounded::<S3syncObject>(1000);

        assert!(
            storage
                .list_objects(&sender, 1000, true, false)
                .await
                .is_err()
        );

        permissions = fs::metadata("./test_data/denied_dir6")
            .unwrap()
            .permissions();
        permissions.set_mode(0o755);
        fs::set_permissions("./test_data/denied_dir6", permissions).unwrap();
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_permission_dir_warning() {
        init_dummy_tracing_subscriber();

        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        let mut permissions = fs::metadata("./test_data/denied_dir4")
            .unwrap()
            .permissions();
        permissions.set_mode(0o000);
        fs::set_permissions("./test_data/denied_dir4", permissions).unwrap();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/denied_dir4",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let (sender, _) = async_channel::bounded::<S3syncObject>(1000);

        permissions = fs::metadata("./test_data/denied_dir4")
            .unwrap()
            .permissions();
        permissions.set_mode(0o755);
        fs::set_permissions("./test_data/denied_dir4", permissions).unwrap();

        assert!(
            storage
                .list_objects(&sender, 1000, false, false)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_permission_file_warning() {
        init_dummy_tracing_subscriber();

        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        let mut permissions = fs::metadata("./test_data/denied/denied")
            .unwrap()
            .permissions();
        permissions.set_mode(0o000);
        fs::set_permissions("./test_data/denied/denied", permissions.clone()).unwrap();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/denied",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let (sender, _) = async_channel::bounded::<S3syncObject>(1000);

        permissions.set_mode(0o644);
        fs::set_permissions("./test_data/denied/denied", permissions).unwrap();

        assert!(
            storage
                .list_objects(&sender, 1000, false, false)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn get_object() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();
        if cfg!(target_family = "windows") {
            assert_eq!(get_object_result.content_length, Some(7));
        } else {
            assert_eq!(get_object_result.content_length, Some(6));
        }

        assert!(get_object_result.content_range.is_none());
    }

    #[tokio::test]
    async fn get_object_range_past_end_of_shrunk_file_is_source_object_modified() {
        init_dummy_tracing_subscriber();

        let target_dir = tempfile::tempdir().unwrap();
        // The file was listed larger, but has shrunk to 10 bytes.
        std::fs::write(target_dir.path().join("shrunk.dat"), vec![0u8; 10]).unwrap();
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        // The range ends past the end of the file, and the range starts past the end of the file.
        for range in ["bytes=0-19", "bytes=20-29"] {
            let e = storage
                .get_object(
                    "shrunk.dat",
                    None,
                    None,
                    Some(range.to_string()),
                    None,
                    SseCustomerKey { key: None },
                    None,
                    None,
                )
                .await
                .unwrap_err();
            assert_eq!(
                e.downcast_ref::<S3syncError>(),
                Some(&S3syncError::SourceObjectModified),
                "range = {range}, {e:?}"
            );
        }

        // A range inside the file is still served.
        storage
            .get_object(
                "shrunk.dat",
                None,
                None,
                Some("bytes=0-9".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn get_object_range() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                Some("bytes=0-3".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        let mut data = "".to_string();
        get_object_result
            .body
            .into_async_read()
            .read_to_string(&mut data)
            .await
            .unwrap();
        assert_eq!(data, "data");
        assert_eq!(get_object_result.content_length, Some(4));

        if cfg!(target_family = "windows") {
            assert_eq!(
                get_object_result.content_range,
                Some("bytes 0-3/7".to_string())
            );
        } else {
            assert_eq!(
                get_object_result.content_range,
                Some("bytes 0-3/6".to_string())
            );
        }

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                Some("bytes=1-2".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        let mut data = "".to_string();
        get_object_result
            .body
            .into_async_read()
            .read_to_string(&mut data)
            .await
            .unwrap();
        assert_eq!(data, "at");
        assert_eq!(get_object_result.content_length, Some(2));
        if cfg!(target_family = "windows") {
            assert_eq!(
                get_object_result.content_range,
                Some("bytes 1-2/7".to_string())
            );
        } else {
            assert_eq!(
                get_object_result.content_range,
                Some("bytes 1-2/6".to_string())
            );
        }

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                Some("bytes=0-4".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        let mut data = "".to_string();
        get_object_result
            .body
            .into_async_read()
            .read_to_string(&mut data)
            .await
            .unwrap();
        assert_eq!(data, "data1");
        assert_eq!(get_object_result.content_length, Some(5));
        if cfg!(target_family = "windows") {
            assert_eq!(
                get_object_result.content_range,
                Some("bytes 0-4/7".to_string())
            );
        } else {
            assert_eq!(
                get_object_result.content_range,
                Some("bytes 0-4/6".to_string())
            );
        }

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                Some("bytes=0-5".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        let mut data = "".to_string();
        get_object_result
            .body
            .into_async_read()
            .read_to_string(&mut data)
            .await
            .unwrap();

        assert_eq!(get_object_result.content_length, Some(6));

        if cfg!(target_family = "windows") {
            assert_eq!(data, "data1\r");
            assert_eq!(
                get_object_result.content_range,
                Some("bytes 0-5/7".to_string())
            );
        } else {
            assert_eq!(data, "data1\n");
            assert_eq!(
                get_object_result.content_range,
                Some("bytes 0-5/6".to_string())
            );
        }
    }

    #[tokio::test]
    async fn get_object_range_with_checksum_sha256() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-access-key",
            "dummy_access_key",
            "--target-secret-access-key",
            "dummy_secret_access_key",
            "--additional-checksum-algorithm",
            "SHA256",
            "./test_data/",
            "s3://dummy-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.source.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.source_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                Some("bytes=0-4".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        assert!(get_object_result.checksum_sha256.is_some());
        assert!(get_object_result.checksum_sha1.is_none());
        assert!(get_object_result.checksum_crc32.is_none());
        assert!(get_object_result.checksum_crc32_c.is_none());
        assert!(get_object_result.checksum_crc64_nvme.is_none());
        assert!(get_object_result.checksum_md5.is_none());
        assert!(get_object_result.checksum_sha512.is_none());
        assert!(get_object_result.checksum_xxhash128.is_none());
        assert!(get_object_result.checksum_xxhash3.is_none());
        assert!(get_object_result.checksum_xxhash64.is_none());

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                Some("bytes=1-4".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        assert!(get_object_result.checksum_sha256.is_none());
        assert!(get_object_result.checksum_sha1.is_none());
        assert!(get_object_result.checksum_crc32.is_none());
        assert!(get_object_result.checksum_crc32_c.is_none());
        assert!(get_object_result.checksum_crc64_nvme.is_none());
        assert!(get_object_result.checksum_md5.is_none());
        assert!(get_object_result.checksum_sha512.is_none());
        assert!(get_object_result.checksum_xxhash128.is_none());
        assert!(get_object_result.checksum_xxhash3.is_none());
        assert!(get_object_result.checksum_xxhash64.is_none());
    }

    #[tokio::test]
    async fn get_object_range_with_checksum_sha1() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-access-key",
            "dummy_access_key",
            "--target-secret-access-key",
            "dummy_secret_access_key",
            "--additional-checksum-algorithm",
            "SHA1",
            "./test_data/",
            "s3://dummy-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.source.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.source_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                Some("bytes=0-4".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        assert!(get_object_result.checksum_sha256.is_none());
        assert!(get_object_result.checksum_sha1.is_some());
        assert!(get_object_result.checksum_crc32.is_none());
        assert!(get_object_result.checksum_crc32_c.is_none());
        assert!(get_object_result.checksum_crc64_nvme.is_none());
        assert!(get_object_result.checksum_md5.is_none());
        assert!(get_object_result.checksum_sha512.is_none());
        assert!(get_object_result.checksum_xxhash128.is_none());
        assert!(get_object_result.checksum_xxhash3.is_none());
        assert!(get_object_result.checksum_xxhash64.is_none());

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                Some("bytes=1-4".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        assert!(get_object_result.checksum_sha256.is_none());
        assert!(get_object_result.checksum_sha1.is_none());
        assert!(get_object_result.checksum_crc32.is_none());
        assert!(get_object_result.checksum_crc32_c.is_none());
        assert!(get_object_result.checksum_crc64_nvme.is_none());
        assert!(get_object_result.checksum_md5.is_none());
        assert!(get_object_result.checksum_sha512.is_none());
        assert!(get_object_result.checksum_xxhash128.is_none());
        assert!(get_object_result.checksum_xxhash3.is_none());
        assert!(get_object_result.checksum_xxhash64.is_none());
    }

    #[tokio::test]
    async fn get_object_range_with_checksum_crc32() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-access-key",
            "dummy_access_key",
            "--target-secret-access-key",
            "dummy_secret_access_key",
            "--additional-checksum-algorithm",
            "CRC32",
            "./test_data/",
            "s3://dummy-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.source.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.source_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                Some("bytes=0-4".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        assert!(get_object_result.checksum_sha256.is_none());
        assert!(get_object_result.checksum_sha1.is_none());
        assert!(get_object_result.checksum_crc32.is_some());
        assert!(get_object_result.checksum_crc32_c.is_none());
        assert!(get_object_result.checksum_crc64_nvme.is_none());
        assert!(get_object_result.checksum_md5.is_none());
        assert!(get_object_result.checksum_sha512.is_none());
        assert!(get_object_result.checksum_xxhash128.is_none());
        assert!(get_object_result.checksum_xxhash3.is_none());
        assert!(get_object_result.checksum_xxhash64.is_none());

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                Some("bytes=1-4".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        assert!(get_object_result.checksum_sha256.is_none());
        assert!(get_object_result.checksum_sha1.is_none());
        assert!(get_object_result.checksum_crc32.is_none());
        assert!(get_object_result.checksum_crc32_c.is_none());
        assert!(get_object_result.checksum_crc64_nvme.is_none());
        assert!(get_object_result.checksum_md5.is_none());
        assert!(get_object_result.checksum_sha512.is_none());
        assert!(get_object_result.checksum_xxhash128.is_none());
        assert!(get_object_result.checksum_xxhash3.is_none());
        assert!(get_object_result.checksum_xxhash64.is_none());
    }

    // Only the checksum field of the configured algorithm is set, and it holds the checksum of the file.
    #[tokio::test]
    async fn get_object_with_checksum_all_algorithms() {
        init_dummy_tracing_subscriber();

        let data = tokio::fs::read("./test_data/source/data1").await.unwrap();

        for algorithm in [
            ChecksumAlgorithm::Crc32,
            ChecksumAlgorithm::Crc32C,
            ChecksumAlgorithm::Crc64Nvme,
            ChecksumAlgorithm::Sha1,
            ChecksumAlgorithm::Sha256,
            ChecksumAlgorithm::Sha512,
            ChecksumAlgorithm::Md5,
            ChecksumAlgorithm::Xxhash128,
            ChecksumAlgorithm::Xxhash3,
            ChecksumAlgorithm::Xxhash64,
        ] {
            let args = vec![
                "s3sync",
                "--target-access-key",
                "dummy_access_key",
                "--target-secret-access-key",
                "dummy_secret_access_key",
                "--additional-checksum-algorithm",
                algorithm.as_str(),
                "./test_data/",
                "s3://dummy-bucket",
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let (stats_sender, _) = async_channel::unbounded();

            let storage = LocalStorageFactory::create(
                config.clone(),
                config.source.clone(),
                create_pipeline_cancellation_token(),
                stats_sender,
                config.source_client_config.clone(),
                None,
                None,
                None,
                Arc::new(AtomicBool::new(false)),
                None,
            )
            .await;

            let get_object_result = storage
                .get_object(
                    "source/data1",
                    None,
                    None,
                    Some("bytes=0-4".to_string()),
                    None,
                    SseCustomerKey { key: None },
                    None,
                    None,
                )
                .await
                .unwrap();

            let mut hasher = AdditionalChecksum::new(algorithm.clone(), false);
            hasher.update(data.as_slice());
            let expected = hasher.finalize();

            let all_checksums = [
                (ChecksumAlgorithm::Crc32, &get_object_result.checksum_crc32),
                (
                    ChecksumAlgorithm::Crc32C,
                    &get_object_result.checksum_crc32_c,
                ),
                (
                    ChecksumAlgorithm::Crc64Nvme,
                    &get_object_result.checksum_crc64_nvme,
                ),
                (ChecksumAlgorithm::Sha1, &get_object_result.checksum_sha1),
                (
                    ChecksumAlgorithm::Sha256,
                    &get_object_result.checksum_sha256,
                ),
                (
                    ChecksumAlgorithm::Sha512,
                    &get_object_result.checksum_sha512,
                ),
                (ChecksumAlgorithm::Md5, &get_object_result.checksum_md5),
                (
                    ChecksumAlgorithm::Xxhash128,
                    &get_object_result.checksum_xxhash128,
                ),
                (
                    ChecksumAlgorithm::Xxhash3,
                    &get_object_result.checksum_xxhash3,
                ),
                (
                    ChecksumAlgorithm::Xxhash64,
                    &get_object_result.checksum_xxhash64,
                ),
            ];

            for (field_algorithm, value) in all_checksums {
                if field_algorithm == algorithm {
                    assert_eq!(value.as_deref(), Some(expected.as_str()), "{algorithm}");
                } else {
                    assert!(
                        value.is_none(),
                        "{algorithm}: {field_algorithm} must be None"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn get_object_range_with_checksum_crc32c() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-access-key",
            "dummy_access_key",
            "--target-secret-access-key",
            "dummy_secret_access_key",
            "--additional-checksum-algorithm",
            "CRC32C",
            "./test_data/",
            "s3://dummy-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.source.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.source_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                Some("bytes=0-4".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        assert!(get_object_result.checksum_sha256.is_none());
        assert!(get_object_result.checksum_sha1.is_none());
        assert!(get_object_result.checksum_crc32.is_none());
        assert!(get_object_result.checksum_crc32_c.is_some());
        assert!(get_object_result.checksum_crc64_nvme.is_none());

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                Some("bytes=1-4".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        assert!(get_object_result.checksum_sha256.is_none());
        assert!(get_object_result.checksum_sha1.is_none());
        assert!(get_object_result.checksum_crc32.is_none());
        assert!(get_object_result.checksum_crc32_c.is_none());
        assert!(get_object_result.checksum_crc64_nvme.is_none());
    }

    #[tokio::test]
    async fn get_object_range_with_checksum_crc64nvme() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-access-key",
            "dummy_access_key",
            "--target-secret-access-key",
            "dummy_secret_access_key",
            "--additional-checksum-algorithm",
            "CRC64NVME",
            "./test_data/",
            "s3://dummy-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.source.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.source_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                Some("bytes=0-4".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        assert!(get_object_result.checksum_sha256.is_none());
        assert!(get_object_result.checksum_sha1.is_none());
        assert!(get_object_result.checksum_crc32.is_none());
        assert!(get_object_result.checksum_crc32_c.is_none());
        assert!(get_object_result.checksum_crc64_nvme.is_some());

        let get_object_result = storage
            .get_object(
                "source/data1",
                None,
                None,
                Some("bytes=1-4".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        assert!(get_object_result.checksum_sha256.is_none());
        assert!(get_object_result.checksum_sha1.is_none());
        assert!(get_object_result.checksum_crc32.is_none());
        assert!(get_object_result.checksum_crc32_c.is_none());
        assert!(get_object_result.checksum_crc64_nvme.is_none());
    }
    #[tokio::test]
    async fn head_object() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let head_object_output = storage
            .head_object(
                "source/dir1/6byte.dat",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await
            .unwrap();
        assert_eq!(head_object_output.content_length().unwrap(), 6);
        assert!(head_object_output.last_modified().is_some());
    }

    #[tokio::test]
    async fn head_object_directory_for_non_directory_key_is_error() {
        init_dummy_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(temp_dir.path().join("photos")).unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_parallel_listing_test_config(&target_path, "1");
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        );

        // A file cannot be written over the directory, so the key must not be reported as an
        // existing object (with no last modified time).
        let result = storage
            .head_object(
                "photos",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn head_object_directory_marker_key() {
        init_dummy_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(temp_dir.path().join("photos")).unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_parallel_listing_test_config(&target_path, "1");
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        );

        let head_object_output = storage
            .head_object(
                "photos/",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await
            .unwrap();
        assert_eq!(head_object_output.content_length().unwrap(), 0);
        assert!(head_object_output.last_modified().is_some());
    }

    #[tokio::test]
    async fn head_object_not_found() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let head_object_output = storage
            .head_object(
                "source/dir1/no_data",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await;
        assert!(head_object_output.is_err());

        if let Some(SdkError::ServiceError(e)) = head_object_output
            .err()
            .unwrap()
            .downcast_ref::<SdkError<HeadObjectError, Response<SdkBody>>>()
        {
            assert!(e.err().is_not_found());
            return;
        }

        // skipcq: RS-W1021
        assert!(false, "no 404 error occurred")
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn head_object_error() {
        init_dummy_tracing_subscriber();

        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let mut permissions = fs::metadata("./test_data/denied_dir5")
            .unwrap()
            .permissions();
        permissions.set_mode(0o000);
        fs::set_permissions("./test_data/denied_dir5", permissions).unwrap();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let head_object_output = storage
            .head_object(
                "denied_dir5/data",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await;

        permissions = fs::metadata("./test_data/denied_dir5")
            .unwrap()
            .permissions();
        permissions.set_mode(0o755);
        fs::set_permissions("./test_data/denied_dir5", permissions).unwrap();

        assert!(head_object_output.is_err());

        if matches!(
            head_object_output
                .err()
                .unwrap()
                .downcast_ref::<SdkError<HeadObjectError, Response<SdkBody>>>(),
            Some(SdkError::ServiceError(_))
        ) {
            // skipcq: RS-W1021
            assert!(false, "ServiceError occurred");
        }
    }

    #[tokio::test]
    async fn put_object() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "./test_data/",
            "./test_data/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender.clone(),
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let get_object_output = storage
            .get_object(
                "source/data1",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
                None,
            )
            .await
            .unwrap();

        let source_storage = LocalStorageFactory::create(
            config.clone(),
            config.source.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.source_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        storage
            .put_object(
                "target/data1",
                source_storage,
                6,
                None,
                get_object_output,
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn put_object_directory() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "./test_data/",
            "./test_data/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender.clone(),
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let source_storage = LocalStorageFactory::create(
            config.clone(),
            config.source.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.source_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        storage
            .put_object(
                "target/",
                source_storage,
                6,
                None,
                GetObjectOutputBuilder::default()
                    .set_content_length(Some(0))
                    .last_modified(DateTime::from_secs(1))
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn put_object_with_directory_traversal() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "./test_data/",
            "./test_data/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender.clone(),
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let source_storage = LocalStorageFactory::create(
            config.clone(),
            config.source.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.source_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let e = storage
            .put_object(
                "target/../../etc/passwd",
                source_storage,
                6,
                None,
                GetObjectOutputBuilder::default()
                    .set_content_length(Some(1))
                    .last_modified(DateTime::from_secs(1))
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .err()
            .unwrap();

        assert_eq!(
            *e.downcast_ref::<S3syncError>().unwrap(),
            S3syncError::DirectoryTraversalError
        );
    }

    #[test]
    fn convert_windows_directory_char_to_slash_test() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            convert_windows_directory_char_to_slash("test1\\test2"),
            "test1/test2"
        );
        assert_eq!(
            convert_windows_directory_char_to_slash("test1\\test2\\test3"),
            "test1/test2/test3"
        );
        assert_eq!(
            convert_windows_directory_char_to_slash("\\test1\\test2\\test3"),
            "/test1/test2/test3"
        );
        assert_eq!(
            convert_windows_directory_char_to_slash("test1test2test3"),
            "test1test2test3"
        );
    }

    #[tokio::test]
    async fn is_express_onezone_storage_false() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        assert!(!storage.is_express_onezone_storage());
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn get_local_path() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.target.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        assert_eq!(storage.get_local_path().to_str().unwrap(), "./test_data/");
    }

    async fn create_boxed_storage(
        config: &Config,
        path: StoragePath,
        cancellation_token: PipelineCancellationToken,
        has_warning: Arc<AtomicBool>,
    ) -> Storage {
        let (stats_sender, _) = async_channel::unbounded();

        LocalStorageFactory::create(
            config.clone(),
            path,
            cancellation_token,
            stats_sender,
            config.target_client_config.clone(),
            None,
            None,
            None,
            has_warning,
            None,
        )
        .await
    }

    fn build_local_storage_struct(
        config: &Config,
        cancellation_token: PipelineCancellationToken,
        has_warning: Arc<AtomicBool>,
    ) -> LocalStorage {
        let local_path = if let StoragePath::Local(local_path) = config.target.clone() {
            local_path
        } else {
            panic!("local path not found")
        };
        let (stats_sender, _) = async_channel::unbounded();

        LocalStorage {
            config: config.clone(),
            path: local_path,
            cancellation_token,
            stats_sender,
            rate_limit_objects_per_sec: None,
            rate_limit_bandwidth: None,
            has_warning,
            listing_worker_semaphore: Arc::new(Semaphore::new(
                config.max_parallel_listings as usize,
            )),
            object_to_list: None,
            unlisted_keys: Arc::new(Mutex::new(Vec::new())),
        }
    }

    // Enables s3sync tracing events in the current thread so that lazily evaluated
    // tracing macro fields are executed. The output is discarded.
    fn set_scoped_s3sync_tracing_subscriber() -> tracing::subscriber::DefaultGuard {
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::try_new("s3sync=trace").unwrap())
            .with_writer(std::io::sink)
            .finish();
        tracing::subscriber::set_default(subscriber)
    }

    fn build_local_to_local_config(
        additional_args: &[&str],
        source_path: &str,
        target_path: &str,
    ) -> Config {
        let mut args = vec!["s3sync", "--allow-both-local-storage"];
        args.extend_from_slice(additional_args);
        args.push(source_path);
        args.push(target_path);

        Config::try_from(parse_from_args(args).unwrap()).unwrap()
    }

    async fn create_unimplemented_test_storage() -> Storage {
        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            "./test_data/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn list_object_versions_unimplemented() {
        init_dummy_tracing_subscriber();

        let storage = create_unimplemented_test_storage().await;
        let (sender, _) = async_channel::bounded::<S3syncObject>(1000);
        let _ = storage.list_object_versions(&sender, 1000, false).await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn list_object_annotations_unimplemented() {
        init_dummy_tracing_subscriber();

        let storage = create_unimplemented_test_storage().await;
        let _ = storage.list_object_annotations("key", None, 1000).await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn get_object_versions_unimplemented() {
        init_dummy_tracing_subscriber();

        let storage = create_unimplemented_test_storage().await;
        let _ = storage.get_object_versions("key", 1000).await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn get_object_tagging_unimplemented() {
        init_dummy_tracing_subscriber();

        let storage = create_unimplemented_test_storage().await;
        let _ = storage.get_object_tagging("key", None).await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn head_object_first_part_unimplemented() {
        init_dummy_tracing_subscriber();

        let storage = create_unimplemented_test_storage().await;
        let _ = storage
            .head_object_first_part("key", None, None, None, SseCustomerKey { key: None }, None)
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn get_object_parts_unimplemented() {
        init_dummy_tracing_subscriber();

        let storage = create_unimplemented_test_storage().await;
        let _ = storage
            .get_object_parts("key", None, None, SseCustomerKey { key: None }, None)
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn get_object_parts_attributes_unimplemented() {
        init_dummy_tracing_subscriber();

        let storage = create_unimplemented_test_storage().await;
        let _ = storage
            .get_object_parts_attributes(
                "key",
                None,
                1000,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn get_object_annotation_unimplemented() {
        init_dummy_tracing_subscriber();

        let storage = create_unimplemented_test_storage().await;
        let _ = storage
            .get_object_annotation("key", None, "annotation", None)
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn put_object_tagging_unimplemented() {
        init_dummy_tracing_subscriber();

        let storage = create_unimplemented_test_storage().await;
        let tagging = Tagging::builder()
            .set_tag_set(Some(vec![]))
            .build()
            .unwrap();
        let _ = storage.put_object_tagging("key", None, tagging).await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn delete_object_tagging_unimplemented() {
        init_dummy_tracing_subscriber();

        let storage = create_unimplemented_test_storage().await;
        let _ = storage.delete_object_tagging("key", None).await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn delete_object_annotation_unimplemented() {
        init_dummy_tracing_subscriber();

        let storage = create_unimplemented_test_storage().await;
        let _ = storage
            .delete_object_annotation("key", None, "annotation")
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn copy_object_annotation_unimplemented() {
        init_dummy_tracing_subscriber();

        let storage = create_unimplemented_test_storage().await;
        let source_annotation = GetObjectAnnotationOutput::builder().build();
        let _ = storage
            .copy_object_annotation("key", None, "annotation", source_annotation)
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn is_versioning_enabled_unimplemented() {
        init_dummy_tracing_subscriber();

        let storage = create_unimplemented_test_storage().await;
        let _ = storage.is_versioning_enabled().await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn generate_copy_source_key_unimplemented() {
        init_dummy_tracing_subscriber();

        let storage = create_unimplemented_test_storage().await;
        let _ = storage.generate_copy_source_key("key", None);
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn check_dir_entry_is_regular_file_error() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let temp_dir = tempfile::tempdir().unwrap();
        let sub_dir = temp_dir.path().join("sub");
        fs::create_dir(&sub_dir).unwrap();
        let file_path = sub_dir.join("file.dat");
        fs::write(&file_path, b"data").unwrap();

        let entry = WalkDir::new(&file_path)
            .into_iter()
            .next()
            .unwrap()
            .unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let has_warning = Arc::new(AtomicBool::new(false));
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            has_warning.clone(),
        );

        let mut permissions = fs::metadata(&sub_dir).unwrap().permissions();
        permissions.set_mode(0o000);
        fs::set_permissions(&sub_dir, permissions.clone()).unwrap();

        let warning_result = storage.check_dir_entry(&entry, false, false).await;
        let error_result = storage.check_dir_entry(&entry, true, false).await;

        permissions.set_mode(0o755);
        fs::set_permissions(&sub_dir, permissions).unwrap();

        assert!(!warning_result.unwrap());
        assert!(error_result.is_err());
        assert!(has_warning.load(Ordering::SeqCst));
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn check_dir_entry_is_regular_file_error_sync_delete() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let temp_dir = tempfile::tempdir().unwrap();
        let sub_dir = temp_dir.path().join("sub");
        fs::create_dir(&sub_dir).unwrap();
        let file_path = sub_dir.join("file.dat");
        fs::write(&file_path, b"data").unwrap();

        let entry = WalkDir::new(&file_path)
            .into_iter()
            .next()
            .unwrap()
            .unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "--delete",
            "s3://dummy-bucket",
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let has_warning = Arc::new(AtomicBool::new(false));
        let cancellation_token = create_pipeline_cancellation_token();
        let storage =
            build_local_storage_struct(&config, cancellation_token.clone(), has_warning.clone());

        let mut permissions = fs::metadata(&sub_dir).unwrap().permissions();
        permissions.set_mode(0o000);
        fs::set_permissions(&sub_dir, permissions.clone()).unwrap();

        // Listing the target: skipping the file only means one fewer deletion.
        let target_listing_result = storage.check_dir_entry(&entry, false, false).await;
        let target_listing_cancelled = cancellation_token.is_cancelled();
        // Listing the source.
        let error_result = storage.check_dir_entry(&entry, false, true).await;

        permissions.set_mode(0o755);
        fs::set_permissions(&sub_dir, permissions).unwrap();

        assert!(!target_listing_result.unwrap());
        assert!(!target_listing_cancelled);
        assert!(error_result.is_err());
        assert!(has_warning.load(Ordering::SeqCst));
        // The deletion stage must not start from an incomplete source listing.
        assert!(cancellation_token.is_cancelled());
    }

    #[tokio::test]
    async fn check_dir_entry_vanished_file() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        use std::fs;

        let temp_dir = tempfile::tempdir().unwrap();
        let sub_dir = temp_dir.path().join("sub");
        fs::create_dir(&sub_dir).unwrap();
        let file_path = sub_dir.join("file.dat");
        fs::write(&file_path, b"data").unwrap();

        let entry = WalkDir::new(&file_path)
            .into_iter()
            .next()
            .unwrap()
            .unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "--delete",
            "s3://dummy-bucket",
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let has_warning = Arc::new(AtomicBool::new(false));
        let cancellation_token = create_pipeline_cancellation_token();
        let storage =
            build_local_storage_struct(&config, cancellation_token.clone(), has_warning.clone());

        // The file is removed after it was listed.
        fs::remove_file(&file_path).unwrap();

        let result = storage.check_dir_entry(&entry, false, false).await;
        let warn_as_error_result = storage.check_dir_entry(&entry, true, false).await;

        assert!(!result.unwrap());
        assert!(!warn_as_error_result.unwrap());
        assert!(!has_warning.load(Ordering::SeqCst));
        assert!(!cancellation_token.is_cancelled());

        // In the source listing with --delete, the file may have been moved to a directory that
        // has already been listed, so its object must not be deleted from the target.
        let sync_with_delete_result = storage.check_dir_entry(&entry, false, true).await;

        assert!(sync_with_delete_result.is_err());
        assert!(has_warning.load(Ordering::SeqCst));
        assert!(cancellation_token.is_cancelled());
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_parallel_permission_denied_dir_warning() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let temp_dir = tempfile::tempdir().unwrap();
        let accessible_dir = temp_dir.path().join("accessible");
        fs::create_dir(&accessible_dir).unwrap();
        fs::write(accessible_dir.join("a.dat"), b"data").unwrap();
        let denied_dir = temp_dir.path().join("denied");
        fs::create_dir(&denied_dir).unwrap();
        fs::write(denied_dir.join("b.dat"), b"data").unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let has_warning = Arc::new(AtomicBool::new(false));
        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            has_warning.clone(),
        )
        .await;

        let mut permissions = fs::metadata(&denied_dir).unwrap().permissions();
        permissions.set_mode(0o000);
        fs::set_permissions(&denied_dir, permissions.clone()).unwrap();

        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
        let result = storage.list_objects(&sender, 1000, false, false).await;

        permissions.set_mode(0o755);
        fs::set_permissions(&denied_dir, permissions).unwrap();

        assert!(result.is_ok());
        assert!(has_warning.load(Ordering::SeqCst));
        assert_eq!(receiver.len(), 1);
    }

    fn build_parallel_listing_test_config(
        target_path: &str,
        max_parallel_listings: &str,
    ) -> Config {
        build_listing_test_config_with_args(target_path, max_parallel_listings, &[])
    }

    fn build_listing_test_config_with_args(
        target_path: &str,
        max_parallel_listings: &str,
        extra_args: &[&str],
    ) -> Config {
        let mut args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "--max-parallel-listings",
            max_parallel_listings,
        ];
        args.extend_from_slice(extra_args);
        args.extend_from_slice(&["s3://dummy-bucket", target_path]);
        Config::try_from(parse_from_args(args).unwrap()).unwrap()
    }

    #[tokio::test]
    async fn list_storage_parallel_lists_subdirectories_concurrently() {
        init_dummy_tracing_subscriber();

        use std::fs;

        const SUB_DIR_COUNT: usize = 4;
        const MAX_PARALLEL_LISTINGS: usize = 16;

        let temp_dir = tempfile::tempdir().unwrap();
        for dir_index in 0..SUB_DIR_COUNT {
            let sub_dir = temp_dir.path().join(format!("dir{dir_index}"));
            fs::create_dir(&sub_dir).unwrap();
            fs::write(sub_dir.join("a.dat"), b"data").unwrap();
            fs::write(sub_dir.join("b.dat"), b"data").unwrap();
        }

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_parallel_listing_test_config(&target_path, "16");
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        );
        let semaphore = storage.listing_worker_semaphore.clone();

        // Nobody receives yet, so every subdirectory task blocks on send() while holding its permit.
        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1);
        let listing_task =
            tokio::spawn(async move { storage.list_objects(&sender, 1000, false, false).await });

        let all_subdirectories_listing =
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while semaphore.available_permits() != MAX_PARALLEL_LISTINGS - SUB_DIR_COUNT {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await;
        assert!(
            all_subdirectories_listing.is_ok(),
            "subdirectories are not listed concurrently. available permits: {}",
            semaphore.available_permits()
        );

        let mut object_count = 0;
        while receiver.recv().await.is_ok() {
            object_count += 1;
        }

        assert!(listing_task.await.unwrap().is_ok());
        assert_eq!(object_count, SUB_DIR_COUNT * 2);
        assert_eq!(semaphore.available_permits(), MAX_PARALLEL_LISTINGS);
    }

    #[tokio::test]
    async fn list_storage_parallel_holds_permit_while_listing_own_files() {
        init_dummy_tracing_subscriber();

        use std::fs;

        const MAX_PARALLEL_LISTINGS: usize = 16;

        let temp_dir = tempfile::tempdir().unwrap();
        for dir_index in 0..8 {
            fs::create_dir(temp_dir.path().join(format!("dir{dir_index}"))).unwrap();
        }
        for file_index in 0..3 {
            fs::write(temp_dir.path().join(format!("{file_index}.dat")), b"data").unwrap();
        }

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_parallel_listing_test_config(&target_path, "16");
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        );
        let semaphore = storage.listing_worker_semaphore.clone();

        // Nobody receives yet, so the root directory blocks on send() with files left to list.
        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1);
        let listing_task =
            tokio::spawn(async move { storage.list_objects(&sender, 1000, false, false).await });

        let root_blocked = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !receiver.is_full() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(root_blocked.is_ok());
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        // The root directory still has files to list, so it must still hold its permit.
        assert_eq!(semaphore.available_permits(), MAX_PARALLEL_LISTINGS - 1);

        let mut object_count = 0;
        while receiver.recv().await.is_ok() {
            object_count += 1;
        }

        assert!(listing_task.await.unwrap().is_ok());
        assert_eq!(object_count, 3);
        assert_eq!(semaphore.available_permits(), MAX_PARALLEL_LISTINGS);
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_symlink_loop_is_not_fatal_for_sync_with_delete() {
        init_dummy_tracing_subscriber();

        use std::fs;

        let temp_dir = tempfile::tempdir().unwrap();
        let sub_dir = temp_dir.path().join("a");
        fs::create_dir(&sub_dir).unwrap();
        fs::write(sub_dir.join("file.dat"), b"data").unwrap();
        std::os::unix::fs::symlink("..", sub_dir.join("self")).unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());

        for max_parallel_listings in ["1", "16"] {
            let config = build_parallel_listing_test_config(&target_path, max_parallel_listings);
            assert!(config.follow_symlinks);

            // With --delete, the loop is a warning and every file is still listed.
            let cancellation_token = create_pipeline_cancellation_token();
            let has_warning = Arc::new(AtomicBool::new(false));
            let storage = build_local_storage_struct(
                &config,
                cancellation_token.clone(),
                has_warning.clone(),
            );
            let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
            let result = storage.list_objects(&sender, 1000, false, true).await;
            assert!(result.is_ok(), "{result:?}");
            assert!(!cancellation_token.is_cancelled());
            assert!(has_warning.load(Ordering::SeqCst));
            assert_eq!(receiver.len(), 1);

            // --warn-as-error still makes it fatal.
            let cancellation_token = create_pipeline_cancellation_token();
            let storage = build_local_storage_struct(
                &config,
                cancellation_token.clone(),
                Arc::new(AtomicBool::new(false)),
            );
            let (sender, _receiver) = async_channel::bounded::<S3syncObject>(1000);
            let result = storage.list_objects(&sender, 1000, true, false).await;
            assert!(result.is_err());
            assert!(cancellation_token.is_cancelled());
        }
    }

    #[tokio::test]
    async fn list_storage_parallel_lists_same_objects_as_sequential() {
        init_dummy_tracing_subscriber();

        use std::collections::BTreeSet;
        use std::fs;

        // Deeper than the default --max-parallel-listing-max-depth.
        let temp_dir = tempfile::tempdir().unwrap();
        fs::write(temp_dir.path().join("root.dat"), b"data").unwrap();
        for dir_index in 0..5 {
            let mut dir = temp_dir.path().join(format!("dir{dir_index}"));
            for depth in 0..4 {
                fs::create_dir(&dir).unwrap();
                fs::write(dir.join("a.dat"), b"data").unwrap();
                fs::write(dir.join("b.dat"), b"data").unwrap();
                dir = dir.join(format!("depth{depth}"));
            }
        }

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let mut listed_keys = Vec::new();
        for max_parallel_listings in ["1", "16"] {
            let config = build_parallel_listing_test_config(&target_path, max_parallel_listings);
            let storage = build_local_storage_struct(
                &config,
                create_pipeline_cancellation_token(),
                Arc::new(AtomicBool::new(false)),
            );

            let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
            storage
                .list_objects(&sender, 1000, false, false)
                .await
                .unwrap();
            drop(sender);

            let mut keys = BTreeSet::new();
            let mut object_count = 0;
            while let Ok(object) = receiver.recv().await {
                keys.insert(object.key().to_string());
                object_count += 1;
            }
            // No object is listed twice.
            assert_eq!(object_count, keys.len());
            listed_keys.push(keys);
        }

        assert_eq!(listed_keys[0].len(), 1 + 5 * 4 * 2);
        assert_eq!(listed_keys[0], listed_keys[1]);
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_parallel_permission_denied_dir_warn_as_error() {
        init_dummy_tracing_subscriber();

        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let temp_dir = tempfile::tempdir().unwrap();
        let accessible_dir = temp_dir.path().join("accessible");
        fs::create_dir(&accessible_dir).unwrap();
        fs::write(accessible_dir.join("a.dat"), b"data").unwrap();
        let denied_dir = temp_dir.path().join("denied");
        fs::create_dir(&denied_dir).unwrap();
        fs::write(denied_dir.join("b.dat"), b"data").unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_parallel_listing_test_config(&target_path, "16");
        let cancellation_token = create_pipeline_cancellation_token();
        let storage = build_local_storage_struct(
            &config,
            cancellation_token.clone(),
            Arc::new(AtomicBool::new(false)),
        );

        let mut permissions = fs::metadata(&denied_dir).unwrap().permissions();
        permissions.set_mode(0o000);
        fs::set_permissions(&denied_dir, permissions.clone()).unwrap();

        let (sender, _receiver) = async_channel::bounded::<S3syncObject>(1000);
        let result = storage.list_objects(&sender, 1000, true, false).await;

        permissions.set_mode(0o755);
        fs::set_permissions(&denied_dir, permissions).unwrap();

        assert!(result.is_err());
        assert!(cancellation_token.is_cancelled());
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_parallel_permission_denied_dir_sync_with_delete() {
        init_dummy_tracing_subscriber();

        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let temp_dir = tempfile::tempdir().unwrap();
        let accessible_dir = temp_dir.path().join("accessible");
        fs::create_dir(&accessible_dir).unwrap();
        fs::write(accessible_dir.join("a.dat"), b"data").unwrap();
        let denied_dir = temp_dir.path().join("denied");
        fs::create_dir(&denied_dir).unwrap();
        fs::write(denied_dir.join("b.dat"), b"data").unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_parallel_listing_test_config(&target_path, "16");
        let cancellation_token = create_pipeline_cancellation_token();
        let storage = build_local_storage_struct(
            &config,
            cancellation_token.clone(),
            Arc::new(AtomicBool::new(false)),
        );

        let mut permissions = fs::metadata(&denied_dir).unwrap().permissions();
        permissions.set_mode(0o000);
        fs::set_permissions(&denied_dir, permissions.clone()).unwrap();

        let (sender, _receiver) = async_channel::bounded::<S3syncObject>(1000);
        let result = storage.list_objects(&sender, 1000, false, true).await;

        permissions.set_mode(0o755);
        fs::set_permissions(&denied_dir, permissions).unwrap();

        assert!(result.is_err());
        assert!(cancellation_token.is_cancelled());
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_permission_denied_dir_sync_with_delete() {
        init_dummy_tracing_subscriber();

        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let temp_dir = tempfile::tempdir().unwrap();
        let accessible_dir = temp_dir.path().join("accessible");
        fs::create_dir(&accessible_dir).unwrap();
        fs::write(accessible_dir.join("a.dat"), b"data").unwrap();
        let denied_dir = temp_dir.path().join("denied");
        fs::create_dir(&denied_dir).unwrap();
        fs::write(denied_dir.join("b.dat"), b"data").unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_parallel_listing_test_config(&target_path, "1");
        let cancellation_token = create_pipeline_cancellation_token();
        let storage = build_local_storage_struct(
            &config,
            cancellation_token.clone(),
            Arc::new(AtomicBool::new(false)),
        );

        let mut permissions = fs::metadata(&denied_dir).unwrap().permissions();
        permissions.set_mode(0o000);
        fs::set_permissions(&denied_dir, permissions.clone()).unwrap();

        let (sender, _receiver) = async_channel::bounded::<S3syncObject>(1000);
        let result = storage.list_objects(&sender, 1000, false, true).await;

        permissions.set_mode(0o755);
        fs::set_permissions(&denied_dir, permissions).unwrap();

        assert!(result.is_err());
        assert!(cancellation_token.is_cancelled());
    }

    #[tokio::test]
    async fn list_storage_vanished_directory_is_fatal_for_sync_with_delete() {
        init_dummy_tracing_subscriber();

        // The directory is removed (or renamed) after the storage has been created.
        let temp_dir = tempfile::tempdir().unwrap();
        let vanished_dir = temp_dir.path().join("vanished");
        let target_path = format!("{}/", vanished_dir.to_str().unwrap());

        for max_parallel_listings in ["1", "16"] {
            let config = build_parallel_listing_test_config(&target_path, max_parallel_listings);

            // With --delete, an incomplete source listing must not drive deletions.
            let cancellation_token = create_pipeline_cancellation_token();
            let has_warning = Arc::new(AtomicBool::new(false));
            let storage = build_local_storage_struct(
                &config,
                cancellation_token.clone(),
                has_warning.clone(),
            );
            let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
            let result = storage.list_objects(&sender, 1000, false, true).await;
            assert!(result.is_err());
            assert!(cancellation_token.is_cancelled());
            assert!(has_warning.load(Ordering::SeqCst));
            assert_eq!(receiver.len(), 0);

            // Without --delete, the vanished directory is skipped silently.
            let cancellation_token = create_pipeline_cancellation_token();
            let has_warning = Arc::new(AtomicBool::new(false));
            let storage = build_local_storage_struct(
                &config,
                cancellation_token.clone(),
                has_warning.clone(),
            );
            let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
            let result = storage.list_objects(&sender, 1000, true, false).await;
            assert!(result.is_ok(), "{result:?}");
            assert!(!cancellation_token.is_cancelled());
            assert!(!has_warning.load(Ordering::SeqCst));
            assert_eq!(receiver.len(), 0);
        }
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_dangling_symlink_is_fatal_for_sync_with_delete() {
        init_dummy_tracing_subscriber();

        use std::fs;

        let temp_dir = tempfile::tempdir().unwrap();
        fs::write(temp_dir.path().join("file.dat"), b"data").unwrap();
        std::os::unix::fs::symlink("missing", temp_dir.path().join("dangling")).unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());

        for max_parallel_listings in ["1", "16"] {
            let config = build_parallel_listing_test_config(&target_path, max_parallel_listings);
            assert!(config.follow_symlinks);

            // With --delete, the objects under the symlink's key would be deleted from the
            // target, although its target may be a disk that is not mounted, so the listing fails.
            let cancellation_token = create_pipeline_cancellation_token();
            let has_warning = Arc::new(AtomicBool::new(false));
            let storage = build_local_storage_struct(
                &config,
                cancellation_token.clone(),
                has_warning.clone(),
            );
            let (sender, _receiver) = async_channel::bounded::<S3syncObject>(1000);
            let result = storage.list_objects(&sender, 1000, false, true).await;
            assert!(result.is_err());
            assert!(cancellation_token.is_cancelled());
            assert!(has_warning.load(Ordering::SeqCst));

            // Without --delete, the dangling symlink is skipped silently.
            let cancellation_token = create_pipeline_cancellation_token();
            let has_warning = Arc::new(AtomicBool::new(false));
            let storage = build_local_storage_struct(
                &config,
                cancellation_token.clone(),
                has_warning.clone(),
            );
            let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
            let result = storage.list_objects(&sender, 1000, false, false).await;
            assert!(result.is_ok(), "{result:?}");
            assert!(!cancellation_token.is_cancelled());
            assert!(!has_warning.load(Ordering::SeqCst));
            assert_eq!(receiver.len(), 1);
        }
    }

    #[test]
    fn is_skipped_not_found_walkdir_error_recreated_directory() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("recreated");

        let error = WalkDir::new(&path).into_iter().next().unwrap().unwrap_err();
        assert!(is_skipped_not_found_walkdir_error(&error, false));
        assert!(!is_skipped_not_found_walkdir_error(&error, true));
        assert!(!is_dangling_symlink_walkdir_error(&error));

        // The directory is recreated after WalkDir has failed on it, so its entries were not
        // listed: with --delete, the error is not skipped.
        std::fs::create_dir(&path).unwrap();
        assert!(is_skipped_not_found_walkdir_error(&error, false));
        assert!(!is_skipped_not_found_walkdir_error(&error, true));
        assert!(!is_dangling_symlink_walkdir_error(&error));
        assert!(is_fatal_walkdir_error(&error, false, true));
    }

    #[test]
    #[cfg(target_family = "unix")]
    fn is_dangling_symlink_walkdir_error_repointed_symlink() {
        let temp_dir = tempfile::tempdir().unwrap();
        let link = temp_dir.path().join("current");
        std::os::unix::fs::symlink("release1", &link).unwrap();

        let error = WalkDir::new(&link)
            .follow_links(true)
            .into_iter()
            .next()
            .unwrap()
            .unwrap_err();
        assert!(is_dangling_symlink_walkdir_error(&error));
        // With --delete, a dangling symlink is fatal: its target may be a disk that is not
        // mounted, and the objects under its key would be deleted from the target.
        assert!(is_fatal_walkdir_error(&error, false, true));
        assert!(!is_fatal_walkdir_error(&error, false, false));

        // The symlink is repointed to an existing directory after WalkDir has failed on it, so it
        // is no longer reported as dangling. The files under it were not listed: with --delete,
        // the error is still fatal.
        std::fs::create_dir(temp_dir.path().join("release2")).unwrap();
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink("release2", &link).unwrap();
        assert!(!is_dangling_symlink_walkdir_error(&error));
        assert!(is_fatal_walkdir_error(&error, false, true));
    }

    #[tokio::test]
    async fn list_storage_vanished_directory_with_exclude_regex_is_checked_at_delete() {
        init_dummy_tracing_subscriber();

        // The directory is removed (or renamed) after the storage has been created.
        let temp_dir = tempfile::tempdir().unwrap();
        let vanished_dir = temp_dir.path().join("vanished");
        let target_path = format!("{}/", vanished_dir.to_str().unwrap());

        for max_parallel_listings in ["1", "16"] {
            // With --filter-exclude-regex, the listing records the path for the delete stage,
            // which fails only if it would delete an object under it.
            let config = build_listing_test_config_with_args(
                &target_path,
                max_parallel_listings,
                &["--filter-exclude-regex", "^cache/"],
            );
            let cancellation_token = create_pipeline_cancellation_token();
            let has_warning = Arc::new(AtomicBool::new(false));
            let storage = build_local_storage_struct(
                &config,
                cancellation_token.clone(),
                has_warning.clone(),
            );
            let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
            let result = storage.list_objects(&sender, 1000, false, true).await;
            assert!(result.is_ok(), "{result:?}");
            assert!(!cancellation_token.is_cancelled());
            assert!(!has_warning.load(Ordering::SeqCst));
            assert_eq!(receiver.len(), 0);
            // The root has vanished, so every key is under it.
            assert_eq!(storage.unlisted_keys(), vec![String::new()]);

            // With --delete-excluded, the exclude regex never prevents a deletion, so the
            // listing fails as without it.
            let config = build_listing_test_config_with_args(
                &target_path,
                max_parallel_listings,
                &[
                    "--filter-exclude-regex",
                    "^cache/",
                    "--delete",
                    "--delete-excluded",
                ],
            );
            let cancellation_token = create_pipeline_cancellation_token();
            let has_warning = Arc::new(AtomicBool::new(false));
            let storage = build_local_storage_struct(
                &config,
                cancellation_token.clone(),
                has_warning.clone(),
            );
            let (sender, _receiver) = async_channel::bounded::<S3syncObject>(1000);
            let result = storage.list_objects(&sender, 1000, false, true).await;
            assert!(result.is_err());
            assert!(cancellation_token.is_cancelled());
            assert!(has_warning.load(Ordering::SeqCst));
            assert!(storage.unlisted_keys().is_empty());
        }
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_dangling_symlink_with_exclude_regex_is_checked_at_delete() {
        init_dummy_tracing_subscriber();

        use std::fs;

        let temp_dir = tempfile::tempdir().unwrap();
        fs::write(temp_dir.path().join("file.dat"), b"data").unwrap();
        fs::create_dir(temp_dir.path().join("dir")).unwrap();
        std::os::unix::fs::symlink("missing", temp_dir.path().join("dir").join("cache")).unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());

        for max_parallel_listings in ["1", "16"] {
            let config = build_listing_test_config_with_args(
                &target_path,
                max_parallel_listings,
                &["--filter-exclude-regex", "^dir/cache/"],
            );
            assert!(config.follow_symlinks);

            let cancellation_token = create_pipeline_cancellation_token();
            let has_warning = Arc::new(AtomicBool::new(false));
            let storage = build_local_storage_struct(
                &config,
                cancellation_token.clone(),
                has_warning.clone(),
            );
            let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
            let result = storage.list_objects(&sender, 1000, false, true).await;
            assert!(result.is_ok(), "{result:?}");
            assert!(!cancellation_token.is_cancelled());
            assert!(!has_warning.load(Ordering::SeqCst));
            assert_eq!(receiver.len(), 1);
            assert_eq!(storage.unlisted_keys(), vec!["dir/cache".to_string()]);
        }
    }

    #[tokio::test]
    async fn check_dir_entry_vanished_file_with_exclude_regex_is_checked_at_delete() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        use std::fs;

        let temp_dir = tempfile::tempdir().unwrap();
        let sub_dir = temp_dir.path().join("sub");
        fs::create_dir(&sub_dir).unwrap();
        let file_path = sub_dir.join("file.dat");
        fs::write(&file_path, b"data").unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());

        // Walk from the listed root, as the listing does: the key is the entry path without the
        // root as given ("...\.tmpX/" on Windows), which a path joined to temp_dir does not start
        // with.
        let entry = WalkDir::new(&target_path)
            .into_iter()
            .map(Result::unwrap)
            .find(|entry| entry.file_type().is_file())
            .unwrap();

        let config = build_listing_test_config_with_args(
            &target_path,
            "1",
            &["--filter-exclude-regex", "^sub/"],
        );
        let has_warning = Arc::new(AtomicBool::new(false));
        let cancellation_token = create_pipeline_cancellation_token();
        let storage =
            build_local_storage_struct(&config, cancellation_token.clone(), has_warning.clone());

        // The file is removed after it was listed.
        fs::remove_file(&file_path).unwrap();

        let result = storage.check_dir_entry(&entry, false, true).await;

        assert!(!result.unwrap());
        assert!(!has_warning.load(Ordering::SeqCst));
        assert!(!cancellation_token.is_cancelled());
        assert_eq!(storage.unlisted_keys(), vec!["sub/file.dat".to_string()]);
    }

    // Without --check-etag, a vanished file is noticed when its metadata is read.
    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn build_listed_object_vanished_file_with_exclude_regex_is_checked_at_delete() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("file.dat");
        std::fs::write(&file_path, b"data").unwrap();

        let entry = WalkDir::new(&file_path)
            .into_iter()
            .next()
            .unwrap()
            .unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_listing_test_config_with_args(
            &target_path,
            "1",
            &["--filter-exclude-regex", r"\.dat$"],
        );
        let has_warning = Arc::new(AtomicBool::new(false));
        let cancellation_token = create_pipeline_cancellation_token();
        let storage =
            build_local_storage_struct(&config, cancellation_token.clone(), has_warning.clone());

        std::fs::remove_file(&file_path).unwrap();

        let result = storage
            .build_listed_object(&entry, "file.dat", false, true)
            .await;

        assert!(result.unwrap().is_none());
        assert!(!has_warning.load(Ordering::SeqCst));
        assert!(!cancellation_token.is_cancelled());
        assert_eq!(storage.unlisted_keys(), vec!["file.dat".to_string()]);
    }

    #[tokio::test]
    async fn put_object_single_part_cancelled() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let config = build_local_to_local_config(
            &["--multipart-chunksize", "5MiB"],
            source_path.as_str(),
            target_path.as_str(),
        );

        let cancellation_token = create_pipeline_cancellation_token();
        cancellation_token.cancel();
        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            cancellation_token,
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let source_storage = create_boxed_storage(
            &config,
            config.source.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        const DATA_SIZE: usize = 6 * 1024 * 1024;
        let get_object_output = GetObjectOutputBuilder::default()
            .last_modified(DateTime::from_secs(1))
            .content_length(DATA_SIZE as i64)
            .body(ByteStream::from(vec![0u8; DATA_SIZE]))
            .build();

        let e = storage
            .put_object(
                "data1",
                source_storage,
                DATA_SIZE as u64,
                None,
                get_object_output,
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .err()
            .unwrap();

        assert_eq!(
            *e.downcast_ref::<S3syncError>().unwrap(),
            S3syncError::Cancelled
        );
    }

    #[tokio::test]
    async fn put_object_multipart_directory_traversal() {
        init_dummy_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let config = build_local_to_local_config(&[], source_path.as_str(), target_path.as_str());

        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let source_storage = create_boxed_storage(
            &config,
            config.source.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        let e = storage
            .put_object(
                "target/../../etc/passwd",
                source_storage,
                6,
                None,
                GetObjectOutputBuilder::default()
                    .last_modified(DateTime::from_secs(1))
                    .content_length(6)
                    .set_content_range(Some("bytes 0-5/6".to_string()))
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .err()
            .unwrap();

        assert_eq!(
            *e.downcast_ref::<S3syncError>().unwrap(),
            S3syncError::DirectoryTraversalError
        );
    }

    #[tokio::test]
    #[should_panic(expected = "dry-run is not supported")]
    async fn put_object_multipart_dry_run_panic() {
        init_dummy_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let config =
            build_local_to_local_config(&["--dry-run"], source_path.as_str(), target_path.as_str());

        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let source_storage = create_boxed_storage(
            &config,
            config.source.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        let _ = storage
            .put_object(
                "data1",
                source_storage,
                6,
                None,
                GetObjectOutputBuilder::default()
                    .last_modified(DateTime::from_secs(1))
                    .content_length(6)
                    .set_content_range(Some("bytes 0-5/6".to_string()))
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await;
    }

    #[tokio::test]
    async fn put_object_multipart_directory_key() {
        init_dummy_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let config = build_local_to_local_config(&[], source_path.as_str(), target_path.as_str());

        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let source_storage = create_boxed_storage(
            &config,
            config.source.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        storage
            .put_object(
                "dir1/",
                source_storage,
                0,
                None,
                GetObjectOutputBuilder::default()
                    .last_modified(DateTime::from_secs(1))
                    .content_length(0)
                    .set_content_range(Some("bytes 0-0/0".to_string()))
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .unwrap();

        assert!(target_dir.path().join("dir1").is_dir());
    }

    #[tokio::test]
    async fn put_object_slash_only_key() {
        init_dummy_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let config = build_local_to_local_config(&[], source_path.as_str(), target_path.as_str());

        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        // A key consisting only of slashes refers to the target root directory itself.
        for key in ["/", "//"] {
            for content_range in [None, Some("bytes 0-0/0".to_string())] {
                let source_storage = create_boxed_storage(
                    &config,
                    config.source.clone(),
                    create_pipeline_cancellation_token(),
                    Arc::new(AtomicBool::new(false)),
                )
                .await;

                storage
                    .put_object(
                        key,
                        source_storage,
                        0,
                        None,
                        GetObjectOutputBuilder::default()
                            .last_modified(DateTime::from_secs(1))
                            .content_length(0)
                            .set_content_range(content_range)
                            .build(),
                        None,
                        None,
                        None,
                        None,
                        None,
                    )
                    .await
                    .unwrap();
            }
        }

        assert!(target_dir.path().is_dir());
    }

    #[tokio::test]
    async fn put_object_multipart_invalid_first_chunk_size() {
        init_dummy_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let config = build_local_to_local_config(&[], source_path.as_str(), target_path.as_str());

        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let source_storage = create_boxed_storage(
            &config,
            config.source.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        const CLAIMED_SIZE: usize = 5 * 1024 * 1024;
        let e = storage
            .put_object(
                "data1",
                source_storage,
                CLAIMED_SIZE as u64,
                None,
                GetObjectOutputBuilder::default()
                    .last_modified(DateTime::from_secs(1))
                    .content_length(CLAIMED_SIZE as i64)
                    .set_content_range(Some(format!(
                        "bytes 0-{}/{}",
                        CLAIMED_SIZE - 1,
                        CLAIMED_SIZE
                    )))
                    .body(ByteStream::from(vec![0u8; 1024]))
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .err()
            .unwrap();

        assert!(e.to_string().contains("Invalid first chunk data size"));
    }

    // A body that returns some data and then fails, like a dropped connection while downloading.
    fn build_failing_body() -> ByteStream {
        let frames: Vec<
            std::result::Result<hyper::body::Frame<hyper::body::Bytes>, std::io::Error>,
        > = vec![
            Ok(hyper::body::Frame::data(hyper::body::Bytes::from_static(
                b"abc",
            ))),
            Err(std::io::Error::other("injected read error")),
        ];
        ByteStream::new(SdkBody::from_body_1_x(http_body_util::StreamBody::new(
            futures_util::stream::iter(frames),
        )))
    }

    #[tokio::test]
    async fn put_object_single_part_body_read_error_is_force_retryable() {
        init_dummy_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let config = build_local_to_local_config(&[], source_path.as_str(), target_path.as_str());

        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let source_storage = create_boxed_storage(
            &config,
            config.source.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        const SOURCE_SIZE: usize = 1024;
        let e = storage
            .put_object(
                "data1",
                source_storage,
                SOURCE_SIZE as u64,
                None,
                GetObjectOutputBuilder::default()
                    .last_modified(DateTime::from_secs(1))
                    .content_length(SOURCE_SIZE as i64)
                    .body(build_failing_body())
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .err()
            .unwrap();

        assert_eq!(
            *e.downcast_ref::<S3syncError>().unwrap(),
            S3syncError::DownloadForceRetryableError
        );
        assert!(!target_dir.path().join("data1").exists());
    }

    #[tokio::test]
    async fn put_object_multipart_first_chunk_body_read_error_is_force_retryable() {
        init_dummy_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let config = build_local_to_local_config(
            &["--multipart-chunksize", "5MiB"],
            source_path.as_str(),
            target_path.as_str(),
        );

        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let source_storage = create_boxed_storage(
            &config,
            config.source.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        const CHUNK_SIZE: usize = 5 * 1024 * 1024;
        const SOURCE_SIZE: usize = 10 * 1024 * 1024;
        let e = storage
            .put_object(
                "large.dat",
                source_storage,
                SOURCE_SIZE as u64,
                None,
                GetObjectOutputBuilder::default()
                    .last_modified(DateTime::from_secs(1))
                    .content_length(CHUNK_SIZE as i64)
                    .set_content_range(Some(format!("bytes 0-{}/{}", CHUNK_SIZE - 1, SOURCE_SIZE)))
                    .body(build_failing_body())
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .err()
            .unwrap();

        assert_eq!(
            *e.downcast_ref::<S3syncError>().unwrap(),
            S3syncError::DownloadForceRetryableError
        );
        assert!(!target_dir.path().join("large.dat").exists());
    }

    // A failed ranged get_object() for the second or later part must be returned as an error, not a panic.
    #[tokio::test]
    async fn put_object_multipart_ranged_get_object_error_is_propagated() {
        init_dummy_tracing_subscriber();

        // The source directory is empty, so the ranged get_object() for part 2 fails.
        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let config = build_local_to_local_config(
            &["--multipart-chunksize", "5MiB"],
            source_path.as_str(),
            target_path.as_str(),
        );

        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let source_storage = create_boxed_storage(
            &config,
            config.source.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        const CHUNK_SIZE: usize = 5 * 1024 * 1024;
        const SOURCE_SIZE: usize = 10 * 1024 * 1024;
        let e = storage
            .put_object(
                "large.dat",
                source_storage,
                SOURCE_SIZE as u64,
                None,
                GetObjectOutputBuilder::default()
                    .last_modified(DateTime::from_secs(1))
                    .content_length(CHUNK_SIZE as i64)
                    .set_content_range(Some(format!("bytes 0-{}/{}", CHUNK_SIZE - 1, SOURCE_SIZE)))
                    .body(ByteStream::from(vec![0u8; CHUNK_SIZE]))
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .err()
            .unwrap();

        assert!(
            e.downcast_ref::<tokio::task::JoinError>().is_none(),
            "the part task panicked: {e:?}"
        );
        assert!(
            e.downcast_ref::<SdkError<
                aws_sdk_s3::operation::get_object::GetObjectError,
                aws_smithy_runtime_api::http::Response<SdkBody>,
            >>()
            .is_some()
        );
        assert!(e.to_string().contains("get_object() failed."));
        assert!(!target_dir.path().join("large.dat").exists());
    }

    #[tokio::test]
    async fn put_object_multipart_first_chunk_cancelled() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let config = build_local_to_local_config(
            &["--multipart-chunksize", "5MiB"],
            source_path.as_str(),
            target_path.as_str(),
        );

        let cancellation_token = create_pipeline_cancellation_token();
        cancellation_token.cancel();
        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            cancellation_token,
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let source_storage = create_boxed_storage(
            &config,
            config.source.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        const DATA_SIZE: usize = 6 * 1024 * 1024;
        let e = storage
            .put_object(
                "data1",
                source_storage,
                DATA_SIZE as u64,
                None,
                GetObjectOutputBuilder::default()
                    .last_modified(DateTime::from_secs(1))
                    .content_length(DATA_SIZE as i64)
                    .set_content_range(Some(format!("bytes 0-{}/{}", DATA_SIZE - 1, DATA_SIZE)))
                    .body(ByteStream::from(vec![0u8; DATA_SIZE]))
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .err()
            .unwrap();

        assert_eq!(
            *e.downcast_ref::<S3syncError>().unwrap(),
            S3syncError::Cancelled
        );
    }

    // /sys files report a size of 4096 bytes but contain only a few bytes.
    // So the part read from the source storage hits EOF before the claimed chunk size.
    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn put_object_multipart_part_read_size_mismatch() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let target_dir = tempfile::tempdir().unwrap();
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let config =
            build_local_to_local_config(&[], "/sys/devices/system/cpu/", target_path.as_str());

        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let source_storage = create_boxed_storage(
            &config,
            config.source.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        const FIRST_CHUNK_SIZE: usize = 4;
        // The claimed size is the reported size, so that the Content-Range of the part matches it.
        let claimed_source_size = std::fs::metadata("/sys/devices/system/cpu/online")
            .unwrap()
            .len();
        let e = storage
            .put_object(
                "online",
                source_storage,
                claimed_source_size,
                None,
                GetObjectOutputBuilder::default()
                    .last_modified(DateTime::from_secs(1))
                    .content_length(FIRST_CHUNK_SIZE as i64)
                    .set_content_range(Some(format!(
                        "bytes 0-{}/{}",
                        FIRST_CHUNK_SIZE - 1,
                        claimed_source_size
                    )))
                    .body(ByteStream::from(vec![0u8; FIRST_CHUNK_SIZE]))
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .err()
            .unwrap();

        assert!(e.to_string().contains("Invalid chunk data size"));
    }

    #[tokio::test]
    async fn put_object_multipart_cancelled_after_parts() {
        init_dummy_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let config = build_local_to_local_config(
            &["--multipart-chunksize", "5MiB"],
            source_path.as_str(),
            target_path.as_str(),
        );

        const CHUNK_SIZE: usize = 5 * 1024 * 1024;
        const SOURCE_SIZE: usize = 10 * 1024 * 1024;
        let mut source_data = vec![b'a'; CHUNK_SIZE];
        source_data.resize(SOURCE_SIZE, b'b');
        std::fs::write(source_dir.path().join("large.dat"), &source_data).unwrap();

        let cancellation_token = create_pipeline_cancellation_token();
        cancellation_token.cancel();
        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            cancellation_token,
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let source_storage = create_boxed_storage(
            &config,
            config.source.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        let e = storage
            .put_object(
                "large.dat",
                source_storage,
                SOURCE_SIZE as u64,
                None,
                GetObjectOutputBuilder::default()
                    .last_modified(DateTime::from_secs(1))
                    .content_length(CHUNK_SIZE as i64)
                    .set_content_range(Some(format!("bytes 0-{}/{}", CHUNK_SIZE - 1, SOURCE_SIZE)))
                    .body(ByteStream::from(vec![b'a'; CHUNK_SIZE]))
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .err()
            .unwrap();

        assert_eq!(
            *e.downcast_ref::<S3syncError>().unwrap(),
            S3syncError::Cancelled
        );
    }

    #[tokio::test]
    async fn put_object_multipart_success() {
        init_dummy_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let config = build_local_to_local_config(
            &[
                "--multipart-chunksize",
                "5MiB",
                "--multipart-threshold",
                "5MiB",
            ],
            source_path.as_str(),
            target_path.as_str(),
        );

        const CHUNK_SIZE: usize = 5 * 1024 * 1024;
        const SOURCE_SIZE: usize = 10 * 1024 * 1024;
        let mut source_data = vec![b'a'; CHUNK_SIZE];
        source_data.resize(SOURCE_SIZE, b'b');
        std::fs::write(source_dir.path().join("large.dat"), &source_data).unwrap();

        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let source_storage = create_boxed_storage(
            &config,
            config.source.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        storage
            .put_object(
                "large.dat",
                source_storage,
                SOURCE_SIZE as u64,
                None,
                GetObjectOutputBuilder::default()
                    .last_modified(DateTime::from_secs(1))
                    .content_length(CHUNK_SIZE as i64)
                    .set_content_range(Some(format!("bytes 0-{}/{}", CHUNK_SIZE - 1, SOURCE_SIZE)))
                    .body(ByteStream::from(vec![b'a'; CHUNK_SIZE]))
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .unwrap();

        let target_data = std::fs::read(target_dir.path().join("large.dat")).unwrap();
        assert_eq!(target_data, source_data);
    }

    // Returns the mode that a newly created file gets under the current umask.
    #[cfg(target_family = "unix")]
    fn new_file_mode_under_umask(dir: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;

        let reference_path = dir.join("umask_reference");
        std::fs::File::create(&reference_path).unwrap();
        let mode = std::fs::metadata(&reference_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o7777;
        std::fs::remove_file(&reference_path).unwrap();
        mode
    }

    #[cfg(target_family = "unix")]
    async fn put_test_object(source_dir: &Path, target_dir: &Path, key: &str, multipart: bool) {
        let source_path = format!("{}/", source_dir.to_str().unwrap());
        let target_path = format!("{}/", target_dir.to_str().unwrap());
        let config = build_local_to_local_config(
            &[
                "--multipart-chunksize",
                "5MiB",
                "--multipart-threshold",
                "5MiB",
            ],
            source_path.as_str(),
            target_path.as_str(),
        );

        const CHUNK_SIZE: usize = 5 * 1024 * 1024;
        let source_size = if multipart { CHUNK_SIZE * 2 } else { 4 };
        let source_data = vec![b'a'; source_size];
        std::fs::write(source_dir.join(key), &source_data).unwrap();

        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let source_storage = create_boxed_storage(
            &config,
            config.source.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        let get_object_output = if multipart {
            GetObjectOutputBuilder::default()
                .last_modified(DateTime::from_secs(1))
                .content_length(CHUNK_SIZE as i64)
                .set_content_range(Some(format!("bytes 0-{}/{}", CHUNK_SIZE - 1, source_size)))
                .body(ByteStream::from(vec![b'a'; CHUNK_SIZE]))
                .build()
        } else {
            GetObjectOutputBuilder::default()
                .last_modified(DateTime::from_secs(1))
                .content_length(source_size as i64)
                .body(ByteStream::from(source_data.clone()))
                .build()
        };

        storage
            .put_object(
                key,
                source_storage,
                source_size as u64,
                None,
                get_object_output,
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .unwrap();

        assert_eq!(std::fs::read(target_dir.join(key)).unwrap(), source_data);
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn put_object_new_file_mode_follows_umask() {
        init_dummy_tracing_subscriber();

        use std::os::unix::fs::PermissionsExt;

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let expected_mode = new_file_mode_under_umask(target_dir.path());

        for (key, multipart) in [("single.dat", false), ("multipart.dat", true)] {
            put_test_object(source_dir.path(), target_dir.path(), key, multipart).await;

            let mode = std::fs::metadata(target_dir.path().join(key))
                .unwrap()
                .permissions()
                .mode()
                & 0o7777;
            assert_eq!(mode, expected_mode, "key={key}");
        }
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn put_object_overwrite_preserves_file_mode() {
        init_dummy_tracing_subscriber();

        use std::os::unix::fs::PermissionsExt;

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();

        for (key, multipart) in [("single.dat", false), ("multipart.dat", true)] {
            // The setuid bit is not carried over to the new content.
            for (existing_mode, expected_mode) in [
                (0o640, 0o640),
                (0o604, 0o604),
                (0o444, 0o444),
                (0o4755, 0o755),
            ] {
                let target_file = target_dir.path().join(key);
                std::fs::write(&target_file, b"old").unwrap();
                std::fs::set_permissions(
                    &target_file,
                    std::fs::Permissions::from_mode(existing_mode),
                )
                .unwrap();

                put_test_object(source_dir.path(), target_dir.path(), key, multipart).await;

                let mode = std::fs::metadata(&target_file)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o7777;
                assert_eq!(
                    mode, expected_mode,
                    "key={key}, existing_mode={existing_mode:o}"
                );

                std::fs::set_permissions(&target_file, std::fs::Permissions::from_mode(0o644))
                    .unwrap();
                std::fs::remove_file(&target_file).unwrap();
            }
        }
    }

    #[tokio::test]
    async fn put_object_multipart_pins_part_reads_to_first_chunk_e_tag() {
        use crate::storage::s3::fake_s3::{FakeResponse, FakeS3};

        init_dummy_tracing_subscriber();

        const CHUNK_SIZE: usize = 5 * 1024 * 1024;
        const SOURCE_SIZE: usize = 3 * CHUNK_SIZE;
        const SOURCE_E_TAG: &str = "\"0123456789abcdef0123456789abcdef-3\"";

        let fake_s3 = FakeS3::start_with(|request| {
            let (start, end) =
                storage::parse_range_header_string(request.header("range").unwrap()).unwrap();
            FakeResponse {
                status: 206,
                headers: vec![
                    (
                        "Content-Range".to_string(),
                        format!("bytes {start}-{end}/{SOURCE_SIZE}"),
                    ),
                    ("ETag".to_string(), SOURCE_E_TAG.to_string()),
                ],
                body: vec![b'a'; (end - start + 1) as usize],
            }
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
            "--multipart-threshold",
            "5MiB",
            "--multipart-chunksize",
            "5MiB",
            "s3://source-bucket",
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let (stats_sender, _) = async_channel::unbounded();
        let source_storage = crate::storage::s3::S3StorageFactory::create(
            config.clone(),
            config.source.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.source_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        storage
            .put_object(
                "large.dat",
                source_storage,
                SOURCE_SIZE as u64,
                None,
                GetObjectOutputBuilder::default()
                    .e_tag(SOURCE_E_TAG)
                    .last_modified(DateTime::from_secs(1))
                    .content_length(CHUNK_SIZE as i64)
                    .set_content_range(Some(format!("bytes 0-{}/{}", CHUNK_SIZE - 1, SOURCE_SIZE)))
                    .body(ByteStream::from(vec![b'a'; CHUNK_SIZE]))
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .unwrap();

        // Parts 2 and 3 are read from the source object of the first chunk only.
        let requests = fake_s3.requests();
        assert_eq!(requests.len(), 2);
        for request in requests {
            assert_eq!(request.method, "GET");
            assert_eq!(request.header("if-match"), Some(SOURCE_E_TAG));
        }
    }

    // The connection to the source is closed in the middle of the body of the second part. The
    // part is downloaded again by a force retry.
    #[tokio::test]
    async fn put_object_multipart_truncated_part_body_is_force_retryable() {
        use crate::storage::s3::fake_s3::{FakeResponse, FakeS3};

        init_dummy_tracing_subscriber();

        const CHUNK_SIZE: usize = 5 * 1024 * 1024;
        const SOURCE_SIZE: usize = 2 * CHUNK_SIZE;
        const SOURCE_E_TAG: &str = "\"0123456789abcdef0123456789abcdef-2\"";

        let fake_s3 = FakeS3::start_with(|request| {
            let (start, end) =
                storage::parse_range_header_string(request.header("range").unwrap()).unwrap();
            let part_size = (end - start + 1) as usize;
            FakeResponse {
                status: 206,
                headers: vec![
                    (
                        "Content-Range".to_string(),
                        format!("bytes {start}-{end}/{SOURCE_SIZE}"),
                    ),
                    ("ETag".to_string(), SOURCE_E_TAG.to_string()),
                    ("Content-Length".to_string(), part_size.to_string()),
                ],
                body: vec![b'a'; part_size / 2],
            }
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
            "--multipart-threshold",
            "5MiB",
            "--multipart-chunksize",
            "5MiB",
            "s3://source-bucket",
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let (stats_sender, _) = async_channel::unbounded();
        let source_storage = crate::storage::s3::S3StorageFactory::create(
            config.clone(),
            config.source.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.source_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        let e = storage
            .put_object(
                "large.dat",
                source_storage,
                SOURCE_SIZE as u64,
                None,
                GetObjectOutputBuilder::default()
                    .e_tag(SOURCE_E_TAG)
                    .last_modified(DateTime::from_secs(1))
                    .content_length(CHUNK_SIZE as i64)
                    .set_content_range(Some(format!("bytes 0-{}/{}", CHUNK_SIZE - 1, SOURCE_SIZE)))
                    .body(ByteStream::from(vec![b'a'; CHUNK_SIZE]))
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .err()
            .unwrap();

        assert_eq!(
            *e.downcast_ref::<S3syncError>().unwrap(),
            S3syncError::DownloadForceRetryableError
        );
        assert!(!target_dir.path().join("large.dat").exists());
        assert_eq!(fake_s3.requests().len(), 1);
    }

    #[tokio::test]
    async fn put_object_multipart_part_content_range_total_mismatch_is_source_object_modified() {
        init_dummy_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let config = build_local_to_local_config(
            &[
                "--multipart-chunksize",
                "5MiB",
                "--multipart-threshold",
                "5MiB",
            ],
            source_path.as_str(),
            target_path.as_str(),
        );

        const CHUNK_SIZE: usize = 5 * 1024 * 1024;
        const LISTED_SIZE: usize = 10 * 1024 * 1024;
        // The source object has been overwritten with a larger object after the first chunk.
        std::fs::write(
            source_dir.path().join("large.dat"),
            vec![b'a'; LISTED_SIZE + 1],
        )
        .unwrap();

        let storage = create_boxed_storage(
            &config,
            config.target.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        let source_storage = create_boxed_storage(
            &config,
            config.source.clone(),
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        )
        .await;

        let e = storage
            .put_object(
                "large.dat",
                source_storage,
                LISTED_SIZE as u64,
                None,
                GetObjectOutputBuilder::default()
                    .last_modified(DateTime::from_secs(1))
                    .content_length(CHUNK_SIZE as i64)
                    .set_content_range(Some(format!("bytes 0-{}/{}", CHUNK_SIZE - 1, LISTED_SIZE)))
                    .body(ByteStream::from(vec![b'a'; CHUNK_SIZE]))
                    .build(),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .err()
            .unwrap();

        assert_eq!(
            *e.downcast_ref::<S3syncError>().unwrap(),
            S3syncError::SourceObjectModified
        );
        assert!(!target_dir.path().join("large.dat").exists());
    }

    #[tokio::test]
    async fn verify_local_file_content_length_mismatch_warning() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let target_dir = tempfile::tempdir().unwrap();
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let real_path = target_dir.path().join("data1");
        std::fs::write(&real_path, b"data12").unwrap();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let has_warning = Arc::new(AtomicBool::new(false));
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            has_warning.clone(),
        );

        // source_express_onezone_storage = true skips the e_tag verification.
        storage
            .verify_local_file(
                "data1", None, &None, &None, 999, None, None, &real_path, None, 6, true, None, None,
            )
            .await
            .unwrap();

        assert!(has_warning.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn verify_local_file_additional_checksum_mismatch_warning() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let target_dir = tempfile::tempdir().unwrap();
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let real_path = target_dir.path().join("data1");
        std::fs::write(&real_path, b"data12").unwrap();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "--enable-additional-checksum",
            "s3://dummy-bucket",
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let has_warning = Arc::new(AtomicBool::new(false));
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            has_warning.clone(),
        );

        // source_express_onezone_storage = true skips the e_tag verification.
        storage
            .verify_local_file(
                "data1",
                None,
                &None,
                &None,
                6,
                Some("invalidchecksum".to_string()),
                Some(ChecksumAlgorithm::Sha256),
                &real_path,
                None,
                6,
                true,
                None,
                None,
            )
            .await
            .unwrap();

        assert!(has_warning.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn verify_local_file_skips_additional_checksum_with_disable_additional_checksum_verify() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let target_dir = tempfile::tempdir().unwrap();
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let real_path = target_dir.path().join("data1");
        std::fs::write(&real_path, b"data12").unwrap();

        // The default additional checksum enables the checksum mode of the S3 source.
        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "--disable-additional-checksum-verify",
            "s3://dummy-bucket",
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        assert!(config.additional_checksum_mode.is_some());
        let has_warning = Arc::new(AtomicBool::new(false));
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            has_warning.clone(),
        );

        // source_express_onezone_storage = true skips the e_tag verification.
        // Without --disable-additional-checksum-verify, this CRC64NVME mismatch is an error.
        storage
            .verify_local_file(
                "data1",
                None,
                &None,
                &None,
                6,
                Some("invalidchecksum".to_string()),
                Some(ChecksumAlgorithm::Crc64Nvme),
                &real_path,
                None,
                6,
                true,
                None,
                None,
            )
            .await
            .unwrap();

        assert!(!has_warning.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn verify_local_file_default_checksum_crc64nvme_mismatch_error() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let target_dir = tempfile::tempdir().unwrap();
        let target_path = format!("{}/", target_dir.path().to_str().unwrap());
        let real_path = target_dir.path().join("data1");
        std::fs::write(&real_path, b"data12").unwrap();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "s3://dummy-bucket",
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        );

        let result = storage
            .verify_local_file(
                "data1",
                None,
                &None,
                &None,
                6,
                Some("invalidchecksum".to_string()),
                Some(ChecksumAlgorithm::Crc64Nvme),
                &real_path,
                None,
                6,
                true,
                None,
                None,
            )
            .await;

        assert!(result.is_err());
    }

    #[cfg(target_family = "unix")]
    const FIFO_TEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

    #[cfg(target_family = "unix")]
    fn make_fifo(path: &Path) {
        let status = std::process::Command::new("mkfifo")
            .arg(path)
            .status()
            .unwrap();
        assert!(status.success(), "mkfifo failed");
    }

    // If a FIFO was opened for reading, the open blocks until a writer appears. Open it for
    // writing so that a blocked reader (and the runtime shutdown that waits for it) is released
    // and the test fails instead of hanging.
    //
    // This runs synchronously, before the caller asserts: if it ran on a detached thread, the
    // failing assertion could drop the temporary directory (and remove the FIFO) before the
    // writer opened it, and the reader would stay blocked. The writer is opened with O_NONBLOCK,
    // so that it never blocks itself: it fails with ENXIO if no reader is waiting, and otherwise
    // succeeds at once. It is held open briefly so that the blocked reader wakes up while a
    // writer exists.
    #[cfg(target_family = "unix")]
    fn release_fifo_readers(path: &Path) {
        use std::os::unix::fs::OpenOptionsExt;

        if let Ok(_writer) = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)
        {
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn check_dir_entry_skips_fifo_without_blocking() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let fifo_path = temp_dir.path().join("pipe");
        make_fifo(&fifo_path);

        let entry = WalkDir::new(&fifo_path)
            .into_iter()
            .next()
            .unwrap()
            .unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_parallel_listing_test_config(&target_path, "1");
        let has_warning = Arc::new(AtomicBool::new(false));
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            has_warning.clone(),
        );

        let result = tokio::time::timeout(
            FIFO_TEST_TIMEOUT,
            storage.check_dir_entry(&entry, true, false),
        )
        .await;
        if result.is_err() {
            release_fifo_readers(&fifo_path);
        }

        assert!(result.is_ok(), "check_dir_entry() blocked on a FIFO");
        assert!(!result.unwrap().unwrap());
        assert!(!has_warning.load(Ordering::SeqCst));
    }

    // A file that was listed as a regular file and then replaced with a FIFO must be reported as
    // an error instead of hanging when the path is opened for reading.
    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn get_object_fifo_returns_error_without_blocking() {
        init_dummy_tracing_subscriber();

        let source_dir = tempfile::tempdir().unwrap();
        let fifo_path = source_dir.path().join("pipe");
        make_fifo(&fifo_path);
        let source_path = format!("{}/", source_dir.path().to_str().unwrap());

        // The additional checksum is generated from the path before the last modified time is
        // read, so a blocking open of the FIFO would hang there.
        let args = vec![
            "s3sync",
            "--target-access-key",
            "dummy_access_key",
            "--target-secret-access-key",
            "dummy_secret_access_key",
            "--additional-checksum-algorithm",
            "SHA256",
            source_path.as_str(),
            "s3://dummy-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = LocalStorageFactory::create(
            config.clone(),
            config.source.clone(),
            create_pipeline_cancellation_token(),
            stats_sender,
            config.source_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;

        for range in [None, Some("bytes=0-9".to_string())] {
            let result = tokio::time::timeout(FIFO_TEST_TIMEOUT, async {
                storage
                    .get_object(
                        "pipe",
                        None,
                        None,
                        range.clone(),
                        None,
                        SseCustomerKey { key: None },
                        None,
                        None,
                    )
                    .await
            })
            .await;
            if result.is_err() {
                release_fifo_readers(&fifo_path);
            }

            assert!(result.is_ok(), "get_object() blocked on a FIFO: {range:?}");
            let e = result.unwrap().unwrap_err();
            assert!(
                e.to_string().contains("not a regular file"),
                "unexpected error for {range:?}: {e:?}"
            );
        }
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn check_dir_entry_skips_symlink_to_fifo_without_blocking() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let fifo_path = temp_dir.path().join("pipe");
        make_fifo(&fifo_path);
        let link_path = temp_dir.path().join("link_to_pipe");
        std::os::unix::fs::symlink(&fifo_path, &link_path).unwrap();

        let entry = WalkDir::new(&link_path)
            .follow_links(true)
            .into_iter()
            .next()
            .unwrap()
            .unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_parallel_listing_test_config(&target_path, "1");
        let has_warning = Arc::new(AtomicBool::new(false));
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            has_warning.clone(),
        );

        let result = tokio::time::timeout(
            FIFO_TEST_TIMEOUT,
            storage.check_dir_entry(&entry, true, false),
        )
        .await;
        if result.is_err() {
            release_fifo_readers(&fifo_path);
        }

        assert!(result.is_ok(), "check_dir_entry() blocked on a FIFO");
        assert!(!result.unwrap().unwrap());
        assert!(!has_warning.load(Ordering::SeqCst));
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_skips_fifo_without_blocking() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        std::fs::write(temp_dir.path().join("a.dat"), b"data").unwrap();
        let fifo_path = temp_dir.path().join("pipe");
        make_fifo(&fifo_path);
        let sub_dir = temp_dir.path().join("sub");
        std::fs::create_dir(&sub_dir).unwrap();
        std::fs::write(sub_dir.join("b.dat"), b"data").unwrap();
        let sub_fifo_path = sub_dir.join("pipe");
        make_fifo(&sub_fifo_path);

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        for max_parallel_listings in ["1", "16"] {
            let config = build_parallel_listing_test_config(&target_path, max_parallel_listings);
            let has_warning = Arc::new(AtomicBool::new(false));
            let storage = build_local_storage_struct(
                &config,
                create_pipeline_cancellation_token(),
                has_warning.clone(),
            );

            let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
            let result = tokio::time::timeout(
                FIFO_TEST_TIMEOUT,
                storage.list_objects(&sender, 1000, true, true),
            )
            .await;
            if result.is_err() {
                release_fifo_readers(&fifo_path);
                release_fifo_readers(&sub_fifo_path);
            }

            assert!(result.is_ok(), "list_objects() blocked on a FIFO");
            assert!(result.unwrap().is_ok());
            assert_eq!(receiver.len(), 2);
            assert!(!has_warning.load(Ordering::SeqCst));
        }
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn head_object_fifo_does_not_block() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let fifo_path = temp_dir.path().join("pipe");
        make_fifo(&fifo_path);

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_parallel_listing_test_config(&target_path, "1");
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            Arc::new(AtomicBool::new(false)),
        );

        let result = tokio::time::timeout(
            FIFO_TEST_TIMEOUT,
            storage.head_object(
                "pipe",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            ),
        )
        .await;
        if result.is_err() {
            release_fifo_readers(&fifo_path);
        }

        assert!(result.is_ok(), "head_object() blocked on a FIFO");
        assert!(result.unwrap().is_err());
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn check_dir_entry_unreadable_file_warning() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        use std::os::unix::fs::PermissionsExt;

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("unreadable.dat");
        std::fs::write(&file_path, b"data").unwrap();
        std::fs::set_permissions(&file_path, std::fs::Permissions::from_mode(0o000)).unwrap();

        let entry = WalkDir::new(&file_path)
            .into_iter()
            .next()
            .unwrap()
            .unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_parallel_listing_test_config(&target_path, "1");
        let has_warning = Arc::new(AtomicBool::new(false));
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            has_warning.clone(),
        );

        // A regular file that cannot be opened is still reported as an access error.
        let warning_result = storage.check_dir_entry(&entry, false, false).await;
        let error_result = storage.check_dir_entry(&entry, true, false).await;

        std::fs::set_permissions(&file_path, std::fs::Permissions::from_mode(0o644)).unwrap();

        assert!(!warning_result.unwrap());
        assert!(error_result.is_err());
        assert!(has_warning.load(Ordering::SeqCst));
    }

    #[cfg(target_family = "unix")]
    fn non_utf8_name(prefix: &[u8], suffix: &[u8]) -> std::ffi::OsString {
        use std::os::unix::ffi::OsStringExt;

        let mut name = prefix.to_vec();
        name.extend_from_slice(b"\xff\xfe");
        name.extend_from_slice(suffix);
        std::ffi::OsString::from_vec(name)
    }

    // Some file systems (e.g. APFS on macOS) reject non-UTF-8 file names. Returns false if so.
    #[cfg(target_family = "unix")]
    fn try_create_non_utf8_entry(path: &Path, is_dir: bool) -> bool {
        let result = if is_dir {
            std::fs::create_dir(path)
        } else {
            std::fs::write(path, b"data")
        };
        if let Err(e) = result {
            println!("non-UTF-8 file names are not supported on this file system: {e}");
            return false;
        }
        true
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn check_utf8_path_non_utf8_warning() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_parallel_listing_test_config(&target_path, "1");
        let has_warning = Arc::new(AtomicBool::new(false));
        let cancellation_token = create_pipeline_cancellation_token();
        let storage =
            build_local_storage_struct(&config, cancellation_token.clone(), has_warning.clone());

        let utf8_path = temp_dir.path().join("a.dat");
        assert!(
            storage
                .check_utf8_path(&utf8_path, true, true)
                .await
                .unwrap()
        );
        assert!(!has_warning.load(Ordering::SeqCst));

        let non_utf8_path = temp_dir.path().join(non_utf8_name(b"", b".dat"));
        assert!(
            !storage
                .check_utf8_path(&non_utf8_path, false, false)
                .await
                .unwrap()
        );
        assert!(has_warning.load(Ordering::SeqCst));
        assert!(!cancellation_token.is_cancelled());

        assert!(
            storage
                .check_utf8_path(&non_utf8_path, true, false)
                .await
                .is_err()
        );
        assert!(cancellation_token.is_cancelled());
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn check_utf8_path_non_utf8_sync_with_delete_is_fatal_only_for_source_listing() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "--delete",
            "s3://dummy-bucket",
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let has_warning = Arc::new(AtomicBool::new(false));
        let cancellation_token = create_pipeline_cancellation_token();
        let storage =
            build_local_storage_struct(&config, cancellation_token.clone(), has_warning.clone());

        let non_utf8_path = temp_dir.path().join(non_utf8_name(b"", b".dat"));

        // Listing the target: skipping the file only means one fewer deletion.
        assert!(
            !storage
                .check_utf8_path(&non_utf8_path, false, false)
                .await
                .unwrap()
        );
        assert!(has_warning.load(Ordering::SeqCst));
        assert!(!cancellation_token.is_cancelled());

        // Listing the source: --delete must not run from an incomplete source listing.
        assert!(
            storage
                .check_utf8_path(&non_utf8_path, false, true)
                .await
                .is_err()
        );
        assert!(cancellation_token.is_cancelled());
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_non_utf8_file_name_is_skipped_with_warning() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        if !try_create_non_utf8_entry(&temp_dir.path().join(non_utf8_name(b"", b".dat")), false) {
            return;
        }
        std::fs::write(temp_dir.path().join("a.dat"), b"data").unwrap();
        let sub_dir = temp_dir.path().join("sub");
        std::fs::create_dir(&sub_dir).unwrap();
        std::fs::write(sub_dir.join(non_utf8_name(b"", b".dat")), b"data").unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        for max_parallel_listings in ["1", "16"] {
            let config = build_parallel_listing_test_config(&target_path, max_parallel_listings);
            let has_warning = Arc::new(AtomicBool::new(false));
            let storage = build_local_storage_struct(
                &config,
                create_pipeline_cancellation_token(),
                has_warning.clone(),
            );

            let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
            let result = storage.list_objects(&sender, 1000, false, false).await;

            assert!(result.is_ok());
            assert_eq!(receiver.len(), 1);
            assert_eq!(receiver.recv().await.unwrap().key(), "a.dat");
            assert!(has_warning.load(Ordering::SeqCst));

            let (sender, _receiver) = async_channel::bounded::<S3syncObject>(1000);
            let storage = build_local_storage_struct(
                &config,
                create_pipeline_cancellation_token(),
                Arc::new(AtomicBool::new(false)),
            );
            assert!(
                storage
                    .list_objects(&sender, 1000, true, false)
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_storage_parallel_non_utf8_dir_name_is_not_dropped_silently() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_s3sync_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let non_utf8_dir = temp_dir.path().join(non_utf8_name(b"dir", b""));
        if !try_create_non_utf8_entry(&non_utf8_dir, true) {
            return;
        }
        std::fs::write(non_utf8_dir.join("a.dat"), b"data").unwrap();

        let target_path = format!("{}/", temp_dir.path().to_str().unwrap());
        let config = build_parallel_listing_test_config(&target_path, "16");
        let has_warning = Arc::new(AtomicBool::new(false));
        let storage = build_local_storage_struct(
            &config,
            create_pipeline_cancellation_token(),
            has_warning.clone(),
        );

        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
        let result = storage.list_objects(&sender, 1000, false, false).await;

        // The file in the directory cannot be synced, but it must be reported, not dropped.
        assert!(result.is_ok());
        assert_eq!(receiver.len(), 0);
        assert!(has_warning.load(Ordering::SeqCst));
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
