use crate::types::datetime::to_rfc3339_millis;
use anyhow::{Context, Result, anyhow};
use async_channel::Sender;
use async_trait::async_trait;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::http::HttpResponse;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::operation::delete_object::DeleteObjectOutput;
use aws_sdk_s3::operation::delete_object_annotation::DeleteObjectAnnotationOutput;
use aws_sdk_s3::operation::delete_object_tagging::DeleteObjectTaggingOutput;
use aws_sdk_s3::operation::get_object::GetObjectOutput;
use aws_sdk_s3::operation::get_object_annotation::GetObjectAnnotationOutput;
use aws_sdk_s3::operation::get_object_tagging::GetObjectTaggingOutput;
use aws_sdk_s3::operation::head_object::HeadObjectOutput;
use aws_sdk_s3::operation::put_object::PutObjectOutput;
use aws_sdk_s3::operation::put_object_annotation::PutObjectAnnotationOutput;
use aws_sdk_s3::operation::put_object_tagging::PutObjectTaggingOutput;
use aws_sdk_s3::types::builders::ObjectPartBuilder;
use aws_sdk_s3::types::{
    BucketVersioningStatus, ChecksumAlgorithm, ChecksumMode, DeleteMarkerEntry, ObjectAttributes,
    ObjectPart, ObjectVersion, RequestPayer, Tagging,
};
use aws_smithy_types::byte_stream::ByteStream;
use base64::Engine;
use base64::engine::general_purpose;
use leaky_bucket::RateLimiter;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use tokio::io::AsyncReadExt;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::{debug, error, info, warn};

use crate::Config;
use crate::config::ClientConfig;
use crate::storage::checksum::AdditionalChecksum;
use crate::storage::s3::upload_manager::UploadManager;
use crate::storage::{
    Storage, StorageFactory, StorageTrait, convert_head_to_get_object_output,
    convert_to_buf_byte_stream_with_callback,
};
use crate::types::SyncStatistics::{SyncBytes, SyncSkip};
use crate::types::error::S3syncError;
use crate::types::event_callback::{EventData, EventType};
use crate::types::token::PipelineCancellationToken;
use crate::types::{
    AnnotationMap, ObjectChecksum, ObjectVersions, S3syncObject, SseCustomerKey, StoragePath,
    SyncStatistics, clone_object_version_with_key, get_additional_checksum,
    is_full_object_checksum,
};

const EXPRESS_ONEZONE_STORAGE_SUFFIX: &str = "--x-s3";
const EXPRESS_ONEZONE_ACCESS_POINT_SUFFIX: &str = "--xa-s3";

mod client_builder;
#[cfg(test)]
pub(crate) mod fake_s3;
pub(crate) mod upload_manager;

pub struct S3StorageFactory {}

#[async_trait]
impl StorageFactory for S3StorageFactory {
    async fn create(
        config: Config,
        path: StoragePath,
        cancellation_token: PipelineCancellationToken,
        stats_sender: Sender<SyncStatistics>,
        client_config: Option<ClientConfig>,
        request_payer: Option<RequestPayer>,
        rate_limit_objects_per_sec: Option<Arc<RateLimiter>>,
        rate_limit_bandwidth: Option<Arc<RateLimiter>>,
        has_warning: Arc<AtomicBool>,
        _object_to_list: Option<String>,
    ) -> Storage {
        let client_config = client_config.as_ref().unwrap();
        let client = match &path {
            StoragePath::S3 { bucket, .. } => client_config.create_client_for_bucket(bucket).await,
            StoragePath::Local(_) => client_config.create_client().await,
        };

        S3Storage::boxed_new(
            config,
            path,
            cancellation_token,
            stats_sender,
            Some(Arc::new(client)),
            request_payer,
            rate_limit_objects_per_sec,
            rate_limit_bandwidth,
            has_warning,
        )
        .await
    }
}

#[derive(Clone)]
struct S3Storage {
    config: Config,
    bucket: String,
    prefix: String,
    cancellation_token: PipelineCancellationToken,
    client: Option<Arc<Client>>,
    request_payer: Option<RequestPayer>,
    stats_sender: Sender<SyncStatistics>,
    rate_limit_objects_per_sec: Option<Arc<RateLimiter>>,
    rate_limit_bandwidth: Option<Arc<RateLimiter>>,
    has_warning: Arc<AtomicBool>,
    listing_worker_semaphore: Arc<Semaphore>,
}

impl S3Storage {
    #[allow(clippy::too_many_arguments)]
    async fn boxed_new(
        config: Config,
        path: StoragePath,
        cancellation_token: PipelineCancellationToken,
        stats_sender: Sender<SyncStatistics>,
        client: Option<Arc<Client>>,
        request_payer: Option<RequestPayer>,
        rate_limit_objects_per_sec: Option<Arc<RateLimiter>>,
        rate_limit_bandwidth: Option<Arc<RateLimiter>>,
        has_warning: Arc<AtomicBool>,
    ) -> Storage {
        let (bucket, prefix) = if let StoragePath::S3 { bucket, prefix } = path {
            (bucket, prefix)
        } else {
            panic!("s3 path not found")
        };

        let max_parallel_listings: usize = config.max_parallel_listings as usize;
        let storage = S3Storage {
            config,
            bucket,
            prefix,
            cancellation_token,
            client,
            request_payer,
            stats_sender,
            rate_limit_objects_per_sec,
            rate_limit_bandwidth,
            has_warning,
            listing_worker_semaphore: Arc::new(Semaphore::new(max_parallel_listings)),
        };

        Box::new(storage)
    }

    async fn aggregate_delete_markers(
        &self,
        delete_marker_entries: &[DeleteMarkerEntry],
        s3sync_object_map: &mut HashMap<String, Vec<S3syncObject>>,
    ) {
        for delete_marker in delete_marker_entries {
            // If point-in-time is set, Intermediate delete markers will be needed.
            if self.config.point_in_time.is_none() && !delete_marker.is_latest().unwrap() {
                continue;
            }

            let key_without_prefix = remove_s3_prefix(delete_marker.key().unwrap(), &self.prefix);
            if key_without_prefix.is_empty() {
                let mut event_data = EventData::new(EventType::SYNC_FILTERED);
                event_data.key = Some(delete_marker.key().unwrap().to_string());
                // skipcq: RS-W1070
                event_data.source_version_id = delete_marker.version_id.clone();
                event_data.message = Some("Key that is same as prefix is skipped.".to_string());
                self.config.event_manager.trigger_event(event_data).await;

                self.send_stats(SyncSkip {
                    key: delete_marker.key().unwrap().to_string(),
                })
                .await;

                let key = delete_marker.key().unwrap();
                debug!(key = key, "Key that is same as prefix is skipped.");

                continue;
            }

            let delete_marker_object =
                S3syncObject::clone_delete_marker_with_key(delete_marker, &key_without_prefix);

            if s3sync_object_map.get_mut(&key_without_prefix).is_none() {
                s3sync_object_map.insert(key_without_prefix.to_string(), ObjectVersions::new());
            }
            s3sync_object_map
                .get_mut(&key_without_prefix)
                .unwrap()
                .push(delete_marker_object);
        }
    }

    async fn aggregate_object_versions_and_send(
        &self,
        sender: &Sender<S3syncObject>,
        object_versions: &[ObjectVersion],
        s3sync_object_map: &mut HashMap<String, ObjectVersions>,
    ) -> Result<()> {
        let mut previous_key = "".to_string();
        for object in object_versions {
            let key_without_prefix = remove_s3_prefix(object.key().unwrap(), &self.prefix);
            if key_without_prefix.is_empty() {
                let mut event_data = EventData::new(EventType::SYNC_FILTERED);
                event_data.key = object.key().map(|k| k.to_string());
                // skipcq: RS-W1070
                event_data.source_version_id = object.version_id.clone();
                event_data.message = Some("Key that is same as prefix is skipped.".to_string());
                self.config.event_manager.trigger_event(event_data).await;

                self.send_stats(SyncSkip {
                    key: object.key().unwrap().to_string(),
                })
                .await;

                let key = object.key().unwrap();
                debug!(key = key, "Key that is same as prefix is skipped.");

                continue;
            }

            if !previous_key.is_empty() && previous_key != key_without_prefix {
                Self::send_object_versions_with_sort(
                    sender,
                    &mut s3sync_object_map.remove(&previous_key).unwrap(),
                )
                .await?;
            }

            let versioning_object =
                S3syncObject::clone_versioning_object_with_key(object, &key_without_prefix);

            if s3sync_object_map.get(&key_without_prefix).is_none() {
                s3sync_object_map.insert(key_without_prefix.to_string(), ObjectVersions::new());
            }
            s3sync_object_map
                .get_mut(&key_without_prefix)
                .unwrap()
                .push(versioning_object);

            previous_key = key_without_prefix;
        }

        Ok(())
    }

    async fn send_object_versions_with_sort(
        sender: &Sender<S3syncObject>,
        object_versions: &mut ObjectVersions,
    ) -> Result<()> {
        let mut indexed_object_versions = object_versions
            .drain(..)
            .enumerate()
            .collect::<Vec<(usize, S3syncObject)>>();

        indexed_object_versions.sort_by(|(a_index, a), (b_index, b)| {
            if a.is_latest() {
                return Ordering::Greater;
            }
            if b.is_latest() {
                return Ordering::Less;
            }

            a.last_modified()
                .as_nanos()
                .cmp(&b.last_modified().as_nanos())
                // ListObjectVersions returns versions for the same key in newest-first order.
                // LastModified may only have second-level precision, so equal timestamps must
                // be replayed by reversing the original listing order.
                .then_with(|| b_index.cmp(a_index))
        });

        object_versions.extend(
            indexed_object_versions
                .into_iter()
                .map(|(_, object)| object),
        );

        for object in object_versions {
            debug!(
                key = object.key(),
                "list_object_versions(): sending remote object."
            );
            if let Err(e) = sender
                .send(object.clone())
                .await
                .context("async_channel::Sender::send() failed.")
            {
                return if !sender.is_closed() { Err(e) } else { Ok(()) };
            }
        }

        Ok(())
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

    // A listing request races the cancellation token. There is no operation or read timeout by
    // default, so a stalled response would otherwise keep the pipeline waiting for the listing
    // task after cancellation. None means that the pipeline was cancelled during the request.
    async fn send_unless_cancelled<T>(&self, request: impl Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            _ = self.cancellation_token.cancelled() => None,
            result = request => Some(result),
        }
    }

    fn list_objects_with_parallel<'a>(
        &'a self,
        prefix: &'a str,
        sender: &'a Sender<S3syncObject>,
        max_keys: i32,
        current_depth: usize,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let is_root_prefix = prefix.is_empty();
            let prefix = if is_root_prefix {
                self.prefix.clone()
            } else {
                prefix.to_string()
            };

            // Until max_parallel_listing_max_depth, we need to set a delimiter to "/" for parallel listing of sub-prefixes.
            let delimiter = if current_depth <= self.config.max_parallel_listing_max_depth as usize
            {
                Some("/".to_string())
            } else {
                None
            };

            let mut current_permit = Some(permit);

            debug!(
                root_prefix = self.prefix,
                prefix = prefix.as_str(),
                "Start listing objects."
            );

            let mut continuation_token = None;
            loop {
                // Listing objects is rate-limited.
                self.exec_rate_limit_objects_per_sec().await;

                let list_object_v2 = self
                    .client
                    .as_ref()
                    .unwrap()
                    .list_objects_v2()
                    .set_request_payer(self.request_payer.clone())
                    .bucket(&self.bucket)
                    .prefix(&prefix)
                    .set_delimiter(delimiter.clone())
                    .set_continuation_token(continuation_token)
                    .max_keys(max_keys);

                if self.cancellation_token.is_cancelled() {
                    debug!("list_objects() canceled.");
                    break;
                }

                // Cancel here, not only in the caller: with --delete, the deletion stage must
                // never start from an incomplete source listing.
                let Some(list_objects_result) =
                    self.send_unless_cancelled(list_object_v2.send()).await
                else {
                    debug!("list_objects() canceled.");
                    return Ok(());
                };
                let list_objects_output = match list_objects_result {
                    Ok(output) => output,
                    Err(e) => {
                        self.cancellation_token.cancel();
                        return Err(e.into());
                    }
                };

                for object in list_objects_output.contents() {
                    let key_without_prefix = remove_s3_prefix(object.key().unwrap(), &self.prefix);
                    if key_without_prefix.is_empty() {
                        let mut event_data = EventData::new(EventType::SYNC_FILTERED);
                        event_data.key = object.key().map(|k| k.to_string());
                        // skipcq: RS-W1070
                        event_data.message =
                            Some("Key that is same as prefix is skipped.".to_string());
                        self.config.event_manager.trigger_event(event_data).await;

                        self.send_stats(SyncSkip {
                            key: object.key().unwrap().to_string(),
                        })
                        .await;

                        let key = object.key().unwrap();
                        debug!(key = key, "Key that is same as prefix is skipped.");

                        continue;
                    }

                    let non_versioning_object = S3syncObject::clone_non_versioning_object_with_key(
                        object,
                        &key_without_prefix,
                    );

                    debug!(key = object.key(), "list_objects(): sending remote object.");
                    if let Err(e) = sender
                        .send(non_versioning_object.clone())
                        .await
                        .context("async_channel::Sender::send() failed.")
                    {
                        error!("Failed to send object: {}", e);
                        if sender.is_closed() {
                            return Ok(());
                        }
                        self.cancellation_token.cancel();
                        return Err(e);
                    }
                }

                if let Some(common_prefixes) = list_objects_output.common_prefixes.clone() {
                    let mut join_set = JoinSet::new();
                    for common_prefix in common_prefixes {
                        if self.cancellation_token.is_cancelled() {
                            debug!("list_objects() canceled.");
                            break;
                        }

                        if let Some(sub_prefix) = common_prefix.prefix() {
                            let storage = self.clone();
                            let sub_prefix = sub_prefix.to_string();
                            let sender = sender.clone();

                            debug!(
                                root_prefix = self.prefix,
                                prefix = prefix.as_str(),
                                sub_prefix = sub_prefix.as_str(),
                                "Start listing objects in sub-prefix."
                            );

                            if let Some(permit) = current_permit {
                                drop(permit);
                                current_permit = None;
                            }

                            let new_permit = self
                                .listing_worker_semaphore
                                .clone()
                                .acquire_owned()
                                .await
                                .unwrap();

                            join_set.spawn(async move {
                                storage
                                    .list_objects_with_parallel(
                                        &sub_prefix,
                                        &sender,
                                        max_keys,
                                        current_depth + 1,
                                        new_permit,
                                    )
                                    .await
                                    .context("Failed to list objects in sub-prefix.")
                            });
                        }
                    }

                    while let Some(join_result) = join_set.join_next().await {
                        if let Err(join_error) = join_result {
                            error!("Failed to join in sub-prefix: {}", join_error);
                            self.cancellation_token.cancel();
                            return Err(anyhow!(join_error));
                        }

                        if let Err(task_error) = join_result.unwrap() {
                            error!("Failed to list objects in sub-prefix: {}", task_error);
                            self.cancellation_token.cancel();
                            return Err(anyhow!(task_error));
                        }
                    }
                }

                if !has_next_page(
                    list_objects_output.is_truncated(),
                    has_marker(list_objects_output.next_continuation_token()),
                ) {
                    break;
                }

                continuation_token = list_objects_output
                    .next_continuation_token()
                    .map(|token| token.to_string());
            }

            if let Some(permit) = current_permit {
                drop(permit);
            }

            Ok(())
        })
    }
}

#[async_trait]
impl StorageTrait for S3Storage {
    fn is_local_storage(&self) -> bool {
        false
    }

    fn is_express_onezone_storage(&self) -> bool {
        is_express_onezone_storage(&self.bucket)
    }

    async fn list_objects(
        &self,
        sender: &Sender<S3syncObject>,
        max_keys: i32,
        _warn_as_error: bool,
        _sync_with_delete: bool,
    ) -> Result<()> {
        if self.config.max_parallel_listings > 1 {
            if !self.is_express_onezone_storage() {
                debug!(
                    "Using parallel listing with {} workers.",
                    self.config.max_parallel_listings
                );
                let permit = self
                    .listing_worker_semaphore
                    .clone()
                    .acquire_owned()
                    .await
                    .unwrap();

                return self
                    .list_objects_with_parallel("", sender, max_keys, 1, permit)
                    .await
                    .context("Failed to parallel object listing.");
            } else if self.config.allow_parallel_listings_in_express_one_zone {
                debug!(
                    "Using parallel listing with {} workers(express one zone).",
                    self.config.max_parallel_listings
                );

                let permit = self
                    .listing_worker_semaphore
                    .clone()
                    .acquire_owned()
                    .await
                    .unwrap();

                return self
                    .list_objects_with_parallel("", sender, max_keys, 1, permit)
                    .await
                    .context("Failed to parallel object listing.");
            }
        }

        debug!("Disabled parallel listing.");

        let mut continuation_token = None;
        loop {
            let list_object_v2 = self
                .client
                .as_ref()
                .unwrap()
                .list_objects_v2()
                .set_request_payer(self.request_payer.clone())
                .bucket(&self.bucket)
                .prefix(&self.prefix)
                .set_continuation_token(continuation_token)
                .max_keys(max_keys);

            if self.cancellation_token.is_cancelled() {
                debug!("list_objects() canceled.");
                break;
            }

            // Cancel here, not only in the caller: with --delete, the deletion stage must
            // never start from an incomplete source listing.
            let Some(list_objects_result) = self.send_unless_cancelled(list_object_v2.send()).await
            else {
                debug!("list_objects() canceled.");
                return Ok(());
            };
            let list_objects_output = match list_objects_result
                .context("aws_sdk_s3::client::list_objects_v2() failed.")
            {
                Ok(output) => output,
                Err(e) => {
                    self.cancellation_token.cancel();
                    return Err(e);
                }
            };

            for object in list_objects_output.contents() {
                let key_without_prefix = remove_s3_prefix(object.key().unwrap(), &self.prefix);
                if key_without_prefix.is_empty() {
                    let mut event_data = EventData::new(EventType::SYNC_FILTERED);
                    event_data.key = object.key().map(|k| k.to_string());
                    // skipcq: RS-W1070
                    event_data.message = Some("Key that is same as prefix is skipped.".to_string());
                    self.config.event_manager.trigger_event(event_data).await;

                    self.send_stats(SyncSkip {
                        key: object.key().unwrap().to_string(),
                    })
                    .await;

                    let key = object.key().unwrap();
                    debug!(key = key, "Key that is same as prefix is skipped.");

                    continue;
                }

                let non_versioning_object =
                    S3syncObject::clone_non_versioning_object_with_key(object, &key_without_prefix);

                debug!(key = object.key(), "list_objects(): sending remote object.");
                if let Err(e) = sender
                    .send(non_versioning_object.clone())
                    .await
                    .context("async_channel::Sender::send() failed.")
                {
                    if sender.is_closed() {
                        return Ok(());
                    }
                    self.cancellation_token.cancel();
                    return Err(e);
                }
            }

            if !has_next_page(
                list_objects_output.is_truncated(),
                has_marker(list_objects_output.next_continuation_token()),
            ) {
                break;
            }

            continuation_token = list_objects_output
                .next_continuation_token()
                .map(|token| token.to_string());
        }

        Ok(())
    }

    async fn list_object_versions(
        &self,
        sender: &Sender<S3syncObject>,
        max_keys: i32,
        _warn_as_error: bool,
    ) -> Result<()> {
        let mut key_marker = None;
        let mut version_id_marker = None;

        let mut s3sync_versioning_map = HashMap::new();

        loop {
            let list_object_versions = self
                .client
                .as_ref()
                .unwrap()
                .list_object_versions()
                .set_request_payer(self.request_payer.clone())
                .bucket(&self.bucket)
                .prefix(&self.prefix)
                .set_key_marker(key_marker)
                .set_version_id_marker(version_id_marker)
                .max_keys(max_keys);

            if self.cancellation_token.is_cancelled() {
                debug!("list_object_versions() canceled.");
                break;
            }

            // Cancel here, not only in the caller: with --delete, the deletion stage must
            // never start from an incomplete source listing.
            let Some(list_object_versions_result) = self
                .send_unless_cancelled(list_object_versions.send())
                .await
            else {
                debug!("list_object_versions() canceled.");
                return Ok(());
            };
            let list_object_versions_output = match list_object_versions_result
                .context("aws_sdk_s3::client::list_object_versions() failed.")
            {
                Ok(output) => output,
                Err(e) => {
                    self.cancellation_token.cancel();
                    return Err(e);
                }
            };

            self.aggregate_delete_markers(
                list_object_versions_output.delete_markers(),
                &mut s3sync_versioning_map,
            )
            .await;

            if let Err(e) = self
                .aggregate_object_versions_and_send(
                    sender,
                    list_object_versions_output.versions(),
                    &mut s3sync_versioning_map,
                )
                .await
            {
                // The receiver has closed (e.g. the pipeline is shutting down): not a listing
                // failure, same as list_objects().
                if sender.is_closed() {
                    return Ok(());
                }
                self.cancellation_token.cancel();
                return Err(e);
            }

            if !has_next_page(
                list_object_versions_output.is_truncated(),
                has_marker(list_object_versions_output.next_key_marker()),
            ) {
                break;
            }

            key_marker = list_object_versions_output
                .next_key_marker()
                .map(|marker| marker.to_string());
            version_id_marker = list_object_versions_output
                .next_version_id_marker()
                .map(|marker| marker.to_string());
        }

        // send remaining versioning objects
        for versioning_objects in s3sync_versioning_map.values_mut() {
            if let Err(e) = Self::send_object_versions_with_sort(sender, versioning_objects).await {
                if sender.is_closed() {
                    return Ok(());
                }
                self.cancellation_token.cancel();
                return Err(e);
            }
        }

        Ok(())
    }

    async fn list_object_annotations(
        &self,
        key: &str,
        version_id: Option<String>,
        max_annotation_results: i32,
    ) -> Result<AnnotationMap> {
        let mut continuation_token = None;
        let mut annotations_entries = vec![];

        self.exec_rate_limit_objects_per_sec().await;

        // For the annotation's integrity, this method cannot be canceled.
        loop {
            let list_object_annotations_result = self
                .client
                .as_ref()
                .unwrap()
                .list_object_annotations()
                .bucket(&self.bucket)
                .key(generate_full_key(&self.prefix, key))
                .set_version_id(version_id.clone())
                .set_continuation_token(continuation_token)
                .set_request_payer(self.request_payer.clone())
                .max_annotation_results(max_annotation_results)
                .send()
                .await
                .context("aws_sdk_s3::client::list_object_annotations() failed.")?;

            if !list_object_annotations_result.annotations().is_empty() {
                annotations_entries.extend_from_slice(list_object_annotations_result.annotations());
            }

            if list_object_annotations_result
                .next_continuation_token
                .is_none()
            {
                break;
            }

            continuation_token = list_object_annotations_result
                .next_continuation_token()
                .map(|s| s.to_string());
        }

        let mut annotations_map = AnnotationMap::new();
        for annotation_entry in annotations_entries.iter() {
            annotations_map.insert(
                annotation_entry.annotation_name.clone(),
                annotation_entry.clone(),
            );
        }

        Ok(annotations_map)
    }

    async fn get_object(
        &self,
        key: &str,
        version_id: Option<String>,
        checksum_mode: Option<ChecksumMode>,
        range: Option<String>,
        sse_c: Option<String>,
        sse_c_key: SseCustomerKey,
        sse_c_key_md5: Option<String>,
        if_match: Option<String>,
    ) -> Result<GetObjectOutput> {
        if self.config.dry_run {
            let head_object_result = self
                .client
                .as_ref()
                .unwrap()
                .head_object()
                .set_request_payer(self.request_payer.clone())
                .bucket(&self.bucket)
                .key(generate_full_key(&self.prefix, key))
                .set_version_id(version_id)
                .set_checksum_mode(checksum_mode)
                .set_range(range)
                .set_sse_customer_algorithm(sse_c)
                .set_sse_customer_key(sse_c_key.key.clone())
                .set_sse_customer_key_md5(sse_c_key_md5)
                .set_if_match(if_match.clone())
                .send()
                .await;

            if let Err(e) = &head_object_result {
                if is_if_match_failed(&if_match, e.raw_response().map(|r| r.status().as_u16())) {
                    debug_if_match_failed(key, &if_match, e);
                    return Err(anyhow!(S3syncError::SourceObjectModified));
                }
            }

            return Ok(convert_head_to_get_object_output(
                head_object_result.context("aws_sdk_s3::client::head_object() failed.")?,
            ));
        }

        let is_ranged = range.is_some();
        let result = self
            .client
            .as_ref()
            .unwrap()
            .get_object()
            .set_request_payer(self.request_payer.clone())
            .bucket(&self.bucket)
            .key(generate_full_key(&self.prefix, key))
            .set_version_id(version_id)
            .set_checksum_mode(checksum_mode)
            .set_range(range)
            .set_sse_customer_algorithm(sse_c)
            .set_sse_customer_key(sse_c_key.key.clone())
            .set_sse_customer_key_md5(sse_c_key_md5)
            .set_if_match(if_match.clone())
            .send()
            .await;

        if let Err(e) = &result {
            if is_if_match_failed(&if_match, e.raw_response().map(|r| r.status().as_u16())) {
                debug_if_match_failed(key, &if_match, e);
                return Err(anyhow!(S3syncError::SourceObjectModified));
            }
        }

        match result {
            Ok(output) => Ok(output),
            // The ranges are computed from the listed size, so a range that is not satisfiable
            // means that the source object has shrunk after it was listed.
            Err(e) if is_ranged && is_range_not_satisfiable(&e) => {
                warn!(
                    key = key,
                    error = e.to_string(),
                    "the requested range is not satisfiable. \
                     the source object was modified after it was listed."
                );
                Err(anyhow!(S3syncError::SourceObjectModified))
            }
            Err(e) => Err(anyhow!(e).context("aws_sdk_s3::client::get_object() failed.")),
        }
    }

    async fn get_object_versions(&self, key: &str, max_keys: i32) -> Result<Vec<ObjectVersion>> {
        let mut key_marker = None;
        let mut version_id_marker = None;

        let mut object_versions = Vec::new();

        let key = generate_full_key(&self.prefix, key);
        let key_without_prefix = remove_s3_prefix(&key, &self.prefix);

        loop {
            let list_object_versions = self
                .client
                .as_ref()
                .unwrap()
                .list_object_versions()
                .set_request_payer(self.request_payer.clone())
                .bucket(&self.bucket)
                .prefix(&key)
                .set_key_marker(key_marker)
                .set_version_id_marker(version_id_marker)
                .max_keys(max_keys);

            if self.cancellation_token.is_cancelled() {
                debug!("list_object_versions() canceled.");
                break;
            }

            let list_object_versions_output = list_object_versions
                .send()
                .await
                .context("aws_sdk_s3::client::list_object_versions() failed.")?;

            object_versions.append(
                &mut list_object_versions_output
                    .versions()
                    .iter()
                    .filter(|&object| object.key().unwrap() == key)
                    .map(|object| clone_object_version_with_key(object, &key_without_prefix))
                    .collect(),
            );

            if !has_next_page(
                list_object_versions_output.is_truncated(),
                has_marker(list_object_versions_output.next_key_marker()),
            ) {
                break;
            }

            key_marker = list_object_versions_output
                .next_key_marker()
                .map(|marker| marker.to_string());
            version_id_marker = list_object_versions_output
                .next_version_id_marker()
                .map(|marker| marker.to_string());
        }

        Ok(object_versions)
    }

    async fn get_object_tagging(
        &self,
        key: &str,
        version_id: Option<String>,
    ) -> Result<GetObjectTaggingOutput> {
        let result = self
            .client
            .as_ref()
            .unwrap()
            .get_object_tagging()
            .set_request_payer(self.request_payer.clone())
            .bucket(&self.bucket)
            .key(generate_full_key(&self.prefix, key))
            .set_version_id(version_id)
            .send()
            .await
            .context("aws_sdk_s3::client::get_object_tagging() failed.")?;

        Ok(result)
    }

    async fn head_object(
        &self,
        key: &str,
        version_id: Option<String>,
        checksum_mode: Option<ChecksumMode>,
        range: Option<String>,
        sse_c: Option<String>,
        sse_c_key: SseCustomerKey,
        sse_c_key_md5: Option<String>,
    ) -> Result<HeadObjectOutput> {
        let result = self
            .client
            .as_ref()
            .unwrap()
            .head_object()
            .set_request_payer(self.request_payer.clone())
            .bucket(&self.bucket)
            .key(generate_full_key(&self.prefix, key))
            .set_range(range)
            .set_version_id(version_id)
            .set_checksum_mode(checksum_mode)
            .set_sse_customer_algorithm(sse_c)
            .set_sse_customer_key(sse_c_key.key.clone())
            .set_sse_customer_key_md5(sse_c_key_md5)
            .send()
            .await
            .context("aws_sdk_s3::client::head_object() failed.")?;

        Ok(result)
    }

    async fn head_object_first_part(
        &self,
        key: &str,
        version_id: Option<String>,
        checksum_mode: Option<ChecksumMode>,
        sse_c: Option<String>,
        sse_c_key: SseCustomerKey,
        sse_c_key_md5: Option<String>,
    ) -> Result<HeadObjectOutput> {
        let result = self
            .client
            .as_ref()
            .unwrap()
            .head_object()
            .set_request_payer(self.request_payer.clone())
            .bucket(&self.bucket)
            .key(generate_full_key(&self.prefix, key))
            .set_version_id(version_id)
            .part_number(1)
            .set_checksum_mode(checksum_mode)
            .set_sse_customer_algorithm(sse_c)
            .set_sse_customer_key(sse_c_key.key.clone())
            .set_sse_customer_key_md5(sse_c_key_md5)
            .send()
            .await
            .context("aws_sdk_s3::client::head_object() failed.")?;

        Ok(result)
    }

    async fn get_object_parts(
        &self,
        key: &str,
        version_id: Option<String>,
        sse_c: Option<String>,
        sse_c_key: SseCustomerKey,
        sse_c_key_md5: Option<String>,
    ) -> Result<Vec<ObjectPart>> {
        let object = self
            .client
            .as_ref()
            .unwrap()
            .head_object()
            .set_request_payer(self.request_payer.clone())
            .bucket(&self.bucket)
            .key(generate_full_key(&self.prefix, key))
            .set_version_id(version_id.clone())
            .part_number(1)
            .set_sse_customer_algorithm(sse_c.clone())
            .set_sse_customer_key(sse_c_key.key.clone())
            .set_sse_customer_key_md5(sse_c_key_md5.clone())
            .send()
            .await
            .context("aws_sdk_s3::client::head_object() failed.")?;

        let mut object_parts = vec![];

        let parts_count = object.parts_count().unwrap_or_default();
        if parts_count == 0 {
            return Ok(vec![]);
        }

        object_parts.push(
            ObjectPartBuilder::default()
                .size(object.content_length().unwrap())
                .build(),
        );

        for part_number in 2..=parts_count {
            let object = self
                .client
                .as_ref()
                .unwrap()
                .head_object()
                .set_request_payer(self.request_payer.clone())
                .bucket(&self.bucket)
                .key(generate_full_key(&self.prefix, key))
                .set_version_id(version_id.clone())
                .part_number(part_number)
                .set_sse_customer_algorithm(sse_c.clone())
                .set_sse_customer_key(sse_c_key.key.clone())
                .set_sse_customer_key_md5(sse_c_key_md5.clone())
                .send()
                .await
                .context("aws_sdk_s3::client::head_object() failed.")?;

            object_parts.push(
                ObjectPartBuilder::default()
                    .size(object.content_length().unwrap())
                    .build(),
            );
        }

        Ok(object_parts)
    }

    async fn get_object_parts_attributes(
        &self,
        key: &str,
        version_id: Option<String>,
        max_parts: i32,
        sse_c: Option<String>,
        sse_c_key: SseCustomerKey,
        sse_c_key_md5: Option<String>,
    ) -> Result<Vec<ObjectPart>> {
        let mut object_parts = vec![];
        let mut part_number_marker = None;
        let mut total_parts_count = None;
        loop {
            let object = self
                .client
                .as_ref()
                .unwrap()
                .get_object_attributes()
                .set_request_payer(self.request_payer.clone())
                .bucket(&self.bucket)
                .key(generate_full_key(&self.prefix, key))
                .set_version_id(version_id.clone())
                .object_attributes(ObjectAttributes::ObjectParts)
                .set_part_number_marker(part_number_marker)
                .set_sse_customer_algorithm(sse_c.clone())
                .set_sse_customer_key(sse_c_key.key.clone())
                .set_sse_customer_key_md5(sse_c_key_md5.clone())
                .max_parts(max_parts)
                .send()
                .await
                .context("aws_sdk_s3::client::get_object_attributes() failed.")?;

            let parts_output = match object.object_parts() {
                Some(parts_output) if !parts_output.parts().is_empty() => parts_output,
                // A full object checksum has empty object parts.
                _ if object_parts.is_empty() => return Ok(vec![]),
                // An empty later page ends the listing only if the parts already collected are
                // all of them. Otherwise (e.g. the object changed between pages) the list is
                // incomplete, and returning it would yield a wrong checksum or chunk layout.
                // TotalPartsCount is sent as the `PartsCount` element.
                _ => {
                    let total_parts_count = object
                        .object_parts()
                        .and_then(|parts_output| parts_output.total_parts_count())
                        .or(total_parts_count);
                    if total_parts_count
                        .is_some_and(|total| usize::try_from(total) == Ok(object_parts.len()))
                    {
                        break;
                    }
                    return Err(anyhow!(
                        "get_object_attributes() returned an empty later page of object parts \
                         after {} parts (TotalPartsCount: {:?}). key: {}",
                        object_parts.len(),
                        total_parts_count,
                        key
                    ));
                }
            };

            if parts_output.total_parts_count().is_some() {
                total_parts_count = parts_output.total_parts_count();
            }

            for part in parts_output.parts() {
                object_parts.push(part.clone());
            }

            if !has_next_page(
                parts_output.is_truncated(),
                has_marker(parts_output.next_part_number_marker()),
            ) {
                break;
            }

            part_number_marker = parts_output
                .next_part_number_marker()
                .map(|marker| marker.to_string());
        }

        // A non-empty last page can also end the listing before all parts are collected (e.g.
        // the object changed between pages), so check the reported total here as well.
        if let Some(total) = total_parts_count
            && usize::try_from(total) != Ok(object_parts.len())
        {
            return Err(anyhow!(
                "get_object_attributes() returned {} object parts, but TotalPartsCount is {}. \
                 key: {}",
                object_parts.len(),
                total,
                key
            ));
        }

        Ok(object_parts)
    }

    async fn get_object_annotation(
        &self,
        key: &str,
        version_id: Option<String>,
        annotation_name: &str,
        checksum_mode: Option<ChecksumMode>,
    ) -> Result<GetObjectAnnotationOutput> {
        self.exec_rate_limit_objects_per_sec().await;

        let result = self
            .client
            .as_ref()
            .unwrap()
            .get_object_annotation()
            .bucket(&self.bucket)
            .key(generate_full_key(&self.prefix, key))
            .set_version_id(version_id)
            .annotation_name(annotation_name)
            .set_checksum_mode(checksum_mode)
            .set_request_payer(self.request_payer.clone())
            .send()
            .await?;

        Ok(result)
    }

    async fn put_object(
        &self,
        key: &str,
        source: Storage,
        source_size: u64,
        source_additional_checksum: Option<String>,
        mut get_object_output_first_chunk: GetObjectOutput,
        tagging: Option<String>,
        object_checksum: Option<ObjectChecksum>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        copy_source_if_match: Option<String>,
    ) -> Result<PutObjectOutput> {
        let mut version_id = "".to_string();
        if let Some(source_version_id) = get_object_output_first_chunk.version_id().as_ref() {
            version_id = source_version_id.to_string();
        }
        let target_key = generate_full_key(&self.prefix, key);
        let source_key = key;
        let source_last_modified =
            to_rfc3339_millis(get_object_output_first_chunk.last_modified().unwrap());

        if self.config.dry_run {
            self.send_stats(SyncBytes(source_size)).await;

            let mut event_data = EventData::new(EventType::SYNC_COMPLETE);
            event_data.key = Some(key.to_string());
            // skipcq: RS-W1070
            event_data.source_version_id = get_object_output_first_chunk
                .version_id()
                .as_ref()
                .map(|v| v.to_string());
            event_data.source_last_modified =
                get_object_output_first_chunk.last_modified().copied();
            // skipcq: RS-W1070
            event_data.source_etag = get_object_output_first_chunk.e_tag().map(|e| e.to_string());
            event_data.source_size = Some(source_size);
            event_data.target_size = Some(source_size); // Assuming the size is the same as source
            self.config.event_manager.trigger_event(event_data).await;

            info!(
                key = key,
                source_version_id = version_id,
                source_last_modified = source_last_modified,
                target_key = target_key,
                size = source_size.to_string(),
                if_match = if_match.clone(),
                if_none_match = if_none_match.clone(),
                copy_source_if_match = copy_source_if_match.clone(),
                "[dry-run] sync completed.",
            );

            return Ok(PutObjectOutput::builder().e_tag("dry-run").build());
        }

        // In the case of full object checksum, we don't need to calculate checksum for each part and
        // don't need to pass it to the upload manager.
        let additional_checksum_value = get_additional_checksum(
            &get_object_output_first_chunk,
            object_checksum.as_ref().unwrap().checksum_algorithm.clone(),
        );
        let full_object_checksum = is_full_object_checksum(&additional_checksum_value);
        #[allow(clippy::unnecessary_unwrap)]
        let checksum = if object_checksum.is_some()
            && object_checksum
                .as_ref()
                .unwrap()
                .checksum_algorithm
                .is_some()
            && !self.config.full_object_checksum
            && !full_object_checksum
        {
            Some(Arc::new(AdditionalChecksum::new(
                object_checksum
                    .as_ref()
                    .unwrap()
                    .checksum_algorithm
                    .as_ref()
                    .unwrap()
                    .clone(),
                self.config.full_object_checksum,
            )))
        } else {
            None
        };

        get_object_output_first_chunk.body = convert_to_buf_byte_stream_with_callback(
            get_object_output_first_chunk.body.into_async_read(),
            self.get_stats_sender(),
            self.rate_limit_bandwidth.clone(),
            checksum,
            object_checksum.clone(),
        );

        let source_object_checksum_algorithm = object_checksum
            .as_ref()
            .and_then(|oc| oc.checksum_algorithm.clone());

        let mut upload_manager = UploadManager::new(
            self.client.clone().unwrap(),
            self.config.clone(),
            self.request_payer.clone(),
            self.cancellation_token.clone(),
            self.get_stats_sender(),
            tagging,
            object_checksum.unwrap_or_default().object_parts,
            self.is_express_onezone_storage(),
            source,
            source_key.to_string(),
            source_size,
            source_additional_checksum,
            source_object_checksum_algorithm,
            if_match,
            if_none_match,
            copy_source_if_match,
            self.has_warning.clone(),
        );

        self.exec_rate_limit_objects_per_sec().await;

        let put_object_output = upload_manager
            .upload(&self.bucket, &target_key, get_object_output_first_chunk)
            .await?;

        // If preprocess_callback is registered and preprocess was cancelled, e_tag will be None.
        if put_object_output.e_tag.is_some() {
            info!(
                key = key,
                source_version_id = version_id,
                source_last_modified = source_last_modified,
                target_key = target_key,
                size = source_size,
                "sync completed.",
            );
        }

        Ok(put_object_output)
    }

    async fn put_object_tagging(
        &self,
        key: &str,
        version_id: Option<String>,
        tagging: Tagging,
    ) -> Result<PutObjectTaggingOutput> {
        let target_key = generate_full_key(&self.prefix, key);
        let version_id_str = version_id.clone().unwrap_or_default();

        if self.config.dry_run {
            info!(
                key = key,
                target_version_id = version_id_str,
                target_key = target_key,
                "[dry-run] sync(tagging only) completed.",
            );

            return Ok(PutObjectTaggingOutput::builder().build());
        }

        self.exec_rate_limit_objects_per_sec().await;

        let result = self
            .client
            .as_ref()
            .unwrap()
            .put_object_tagging()
            .set_request_payer(self.request_payer.clone())
            .bucket(&self.bucket)
            .key(&target_key)
            .set_version_id(version_id.clone())
            .tagging(tagging)
            .send()
            .await
            .context("aws_sdk_s3::client::put_object_tagging() failed.")?;

        info!(
            key = key,
            target_version_id = version_id_str,
            target_key = target_key,
            "sync(tagging only) completed.",
        );

        Ok(result)
    }

    async fn delete_object(
        &self,
        key: &str,
        version_id: Option<String>,
        if_match: Option<String>,
    ) -> Result<DeleteObjectOutput> {
        let target_key = generate_full_key(&self.prefix, key);
        let version_id_str = version_id.clone().unwrap_or_default();

        if self.config.dry_run {
            info!(
                key = key,
                target_version_id = version_id_str,
                target_key = target_key,
                if_match = if_match.clone(),
                "[dry-run] delete completed.",
            );

            return Ok(DeleteObjectOutput::builder().build());
        }

        self.exec_rate_limit_objects_per_sec().await;

        let result = self
            .client
            .as_ref()
            .unwrap()
            .delete_object()
            .set_request_payer(self.request_payer.clone())
            .bucket(&self.bucket)
            .key(&target_key)
            .set_version_id(version_id.clone())
            .set_if_match(if_match.clone())
            .send()
            .await
            .context("aws_sdk_s3::client::delete_object() failed.")?;

        info!(
            key = key,
            target_version_id = version_id_str,
            target_key = target_key,
            if_match = if_match.clone(),
            "delete completed.",
        );

        Ok(result)
    }

    async fn delete_object_tagging(
        &self,
        key: &str,
        version_id: Option<String>,
    ) -> Result<DeleteObjectTaggingOutput> {
        let target_key = generate_full_key(&self.prefix, key);
        let version_id_str = version_id.clone().unwrap_or_default();

        if self.config.dry_run {
            info!(
                key = key,
                target_version_id = version_id_str,
                target_key = target_key,
                "[dry-run] sync(delete tagging only) completed.",
            );

            return Ok(DeleteObjectTaggingOutput::builder().build());
        }

        self.exec_rate_limit_objects_per_sec().await;

        let result = self
            .client
            .as_ref()
            .unwrap()
            .delete_object_tagging()
            .bucket(&self.bucket)
            .key(&target_key)
            .set_version_id(version_id.clone())
            .send()
            .await
            .context("aws_sdk_s3::client::delete_object_tagging() failed.")?;

        info!(
            key = key,
            target_version_id = version_id_str,
            target_key = target_key,
            "sync(delete tagging only) completed.",
        );

        Ok(result)
    }

    async fn delete_object_annotation(
        &self,
        key: &str,
        target_version_id: Option<String>,
        annotation_name: &str,
    ) -> Result<DeleteObjectAnnotationOutput> {
        let target_key = generate_full_key(&self.prefix, key);
        let version_id_str = target_version_id.clone().unwrap_or_default();

        if self.config.dry_run {
            let mut event_data = EventData::new(EventType::SYNC_ANNOTATION_DELETED);
            event_data.dry_run = true;
            event_data.key = Some(key.to_string());
            event_data.target_version_id = target_version_id.clone();
            event_data.annotation_name = Some(annotation_name.to_string());
            self.config.event_manager.trigger_event(event_data).await;

            info!(
                key = key,
                target_version_id = version_id_str,
                target_key = target_key,
                annotation_name = annotation_name,
                "[dry-run] delete object annotation completed.",
            );

            return Ok(DeleteObjectAnnotationOutput::builder().build());
        }

        self.exec_rate_limit_objects_per_sec().await;

        let result = self
            .client
            .as_ref()
            .unwrap()
            .delete_object_annotation()
            .bucket(&self.bucket)
            .key(&target_key)
            .set_version_id(target_version_id.clone())
            .annotation_name(annotation_name)
            .set_request_payer(self.request_payer.clone())
            .send()
            .await
            .context("aws_sdk_s3::client::delete_object_annotation() failed.")?;

        let mut event_data = EventData::new(EventType::SYNC_ANNOTATION_DELETED);
        event_data.dry_run = false;
        event_data.key = Some(key.to_string());
        event_data.target_version_id = target_version_id.clone();
        event_data.annotation_name = Some(annotation_name.to_string());
        self.config.event_manager.trigger_event(event_data).await;

        info!(
            key = key,
            target_version_id = version_id_str,
            target_key = target_key,
            annotation_name = annotation_name,
            "delete object annotation completed.",
        );

        Ok(result)
    }

    async fn copy_object_annotation(
        &self,
        key: &str,
        target_version_id: Option<String>,
        annotation_name: &str,
        source_annotation: GetObjectAnnotationOutput,
    ) -> Result<PutObjectAnnotationOutput> {
        let source_version_id_str = source_annotation
            .object_version_id
            .clone()
            .unwrap_or_default();
        let target_version_id_str = target_version_id.clone().unwrap_or_default();
        let source_annotation_size = source_annotation.content_length.unwrap() as usize;
        let source_serve_side_encryption = source_annotation
            .server_side_encryption
            .as_ref()
            .map(|s| s.to_string());

        if self.config.dry_run {
            self.send_stats(SyncBytes(source_annotation_size as u64))
                .await;

            let mut event_data = EventData::new(EventType::SYNC_ANNOTATION_ETAG_VERIFIED);
            event_data.dry_run = true;
            event_data.key = Some(key.to_string());
            event_data.source_version_id = source_annotation.object_version_id.clone();
            event_data.target_version_id = target_version_id.clone();
            event_data.annotation_name = Some(annotation_name.to_string());
            event_data.target_size = Some(source_annotation_size as u64);
            event_data.source_etag = source_annotation.e_tag.as_ref().map(|e| e.to_string());
            event_data.target_etag = source_annotation.e_tag.as_ref().map(|e| e.to_string());
            self.config.event_manager.trigger_event(event_data).await;

            info!(
                key = key,
                source_version_id = source_version_id_str,
                target_version_id = target_version_id_str,
                annotation_name = annotation_name,
                "[dry-run] sync object annotation completed.",
            );

            return Ok(PutObjectAnnotationOutput::builder().build());
        }

        let checksum_algorithm = get_annotation_checksum_algorithm(&source_annotation);

        // As of June 2026, there are reportedly no annotations larger than 1 MiB.
        if source_annotation_size > 8 * 1024 * 1024 {
            // This is the safeguard against the case where the size is too large.
            return Err(anyhow!("invalid source annotation size"));
        }

        let mut buffer = Vec::<u8>::with_capacity(source_annotation_size);
        buffer.resize_with(source_annotation_size, Default::default);

        let mut body = convert_to_buf_byte_stream_with_callback(
            source_annotation.annotation_payload.into_async_read(),
            self.get_stats_sender(),
            self.rate_limit_bandwidth.clone(),
            None,
            None,
        )
        .into_async_read();

        let read_result = body.read_exact(buffer.as_mut_slice()).await;
        if let Err(e) = read_result {
            warn!(key = &key, "Failed to read annotation from the body: {e:?}");
            return Err(anyhow!(S3syncError::DownloadForceRetryableError));
        }

        let md5_digest = md5::compute(&buffer);
        let md5_digest_base64 = Some(general_purpose::STANDARD.encode(md5_digest.as_slice()));

        let buffer_stream = ByteStream::from(buffer);

        let result = self
            .client
            .as_ref()
            .unwrap()
            .put_object_annotation()
            .bucket(&self.bucket)
            .key(generate_full_key(&self.prefix, key))
            .set_version_id(target_version_id.clone())
            .annotation_name(annotation_name)
            .annotation_payload(buffer_stream)
            .set_content_md5(md5_digest_base64)
            .set_checksum_algorithm(checksum_algorithm)
            .set_checksum_crc32(source_annotation.checksum_crc32)
            .set_checksum_crc32_c(source_annotation.checksum_crc32_c)
            .set_checksum_crc64_nvme(source_annotation.checksum_crc64_nvme)
            .set_checksum_sha1(source_annotation.checksum_sha1)
            .set_checksum_sha256(source_annotation.checksum_sha256)
            .set_checksum_sha512(source_annotation.checksum_sha512)
            .set_checksum_md5(source_annotation.checksum_md5)
            .set_checksum_xxhash64(source_annotation.checksum_xxhash64)
            .set_checksum_xxhash3(source_annotation.checksum_xxhash3)
            .set_checksum_xxhash128(source_annotation.checksum_xxhash128)
            .set_request_payer(self.request_payer.clone())
            .send()
            .await
            .context("aws_sdk_s3::client::put_object_annotation() failed.")?;

        let mut event_data = EventData::new(EventType::SYNC_WRITE);
        event_data.dry_run = false;
        event_data.key = Some(key.to_string());
        event_data.source_version_id = source_annotation.object_version_id.clone();
        event_data.target_version_id = target_version_id.clone();
        event_data.annotation_name = Some(annotation_name.to_string());
        event_data.source_size = Some(source_annotation_size as u64);
        event_data.target_size = Some(source_annotation_size as u64);
        event_data.byte_written = Some(source_annotation_size as u64);
        self.config.event_manager.trigger_event(event_data).await;

        let target_server_side_encryption = result.server_side_encryption().map(|s| s.to_string());
        let mut skip_etag_verify = source_serve_side_encryption.is_some()
            && source_serve_side_encryption.unwrap() != "AES256";
        if !skip_etag_verify {
            skip_etag_verify = target_server_side_encryption.is_some()
                && target_server_side_encryption.unwrap() != "AES256";
        }

        if skip_etag_verify || result.e_tag == source_annotation.e_tag {
            if !skip_etag_verify {
                let mut event_data = EventData::new(EventType::SYNC_ANNOTATION_ETAG_VERIFIED);
                event_data.dry_run = false;
                event_data.key = Some(key.to_string());
                event_data.source_version_id = source_annotation.object_version_id.clone();
                event_data.target_version_id = target_version_id.clone();
                event_data.annotation_name = Some(annotation_name.to_string());
                event_data.target_size = Some(source_annotation_size as u64);
                event_data.source_etag = source_annotation.e_tag.as_ref().map(|e| e.to_string());
                event_data.target_etag = result.e_tag.as_ref().map(|e| e.to_string());
                self.config.event_manager.trigger_event(event_data).await;
            }

            info!(
                key = key,
                source_version_id = source_version_id_str,
                target_version_id = target_version_id_str,
                annotation_name = annotation_name,
                annotation_size = source_annotation_size,
                annotation_etag = result.e_tag().unwrap_or_default(),
                "sync object annotation completed."
            );
        } else {
            let mut event_data = EventData::new(EventType::SYNC_ANNOTATION_ETAG_MISMATCH);
            event_data.dry_run = false;
            event_data.key = Some(key.to_string());
            event_data.source_version_id = source_annotation.object_version_id.clone();
            event_data.target_version_id = target_version_id.clone();
            event_data.annotation_name = Some(annotation_name.to_string());
            event_data.target_size = Some(source_annotation_size as u64);
            event_data.source_etag = source_annotation.e_tag.as_ref().map(|e| e.to_string());
            event_data.target_etag = result.e_tag.as_ref().map(|e| e.to_string());
            self.config.event_manager.trigger_event(event_data).await;

            error!(
                key = key,
                source_version_id = source_version_id_str,
                target_version_id = target_version_id_str,
                annotation_name = annotation_name,
                annotation_size = source_annotation_size,
                source_etag = source_annotation.e_tag.unwrap_or_default(),
                target_etag = result.e_tag().unwrap_or_default(),
                "sync object annotation failed. etag mismatch."
            );
            return Err(anyhow!("sync object annotation failed. etag mismatch."));
        }

        Ok(result)
    }

    async fn is_versioning_enabled(&self) -> Result<bool> {
        let result = self
            .client
            .as_ref()
            .unwrap()
            .get_bucket_versioning()
            .bucket(&self.bucket)
            .send()
            .await
            .context("aws_sdk_s3::client::get_bucket_versioning() failed.")?;

        if result.status().is_none() {
            return Ok(false);
        }

        Ok(*result.status().unwrap() == BucketVersioningStatus::Enabled)
    }

    fn get_client(&self) -> Option<Arc<Client>> {
        self.client.clone()
    }

    fn get_stats_sender(&self) -> Sender<SyncStatistics> {
        self.stats_sender.clone()
    }

    async fn send_stats(&self, stats: SyncStatistics) {
        let _ = self.stats_sender.send(stats).await;
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    fn get_local_path(&self) -> PathBuf {
        // S3 storage does not have a local path.
        unimplemented!();
    }

    fn get_rate_limit_bandwidth(&self) -> Option<Arc<RateLimiter>> {
        self.rate_limit_bandwidth.clone()
    }

    fn generate_copy_source_key(&self, key: &str, version_id: Option<String>) -> String {
        let full_key = generate_full_key(&self.prefix, key);
        let full_key = urlencoding::encode(&full_key);

        if version_id.is_some() {
            return format!(
                "{}/{}?versionId={}",
                self.bucket,
                full_key,
                version_id.unwrap()
            );
        }
        format!("{}/{}", self.bucket, full_key)
    }

    fn set_warning(&self) {
        self.has_warning
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

fn get_annotation_checksum_algorithm(
    source_annotation: &GetObjectAnnotationOutput,
) -> Option<ChecksumAlgorithm> {
    // Multiple checksum algorithms are not supported.
    if source_annotation.checksum_sha512.is_some() {
        Some(ChecksumAlgorithm::Sha512)
    } else if source_annotation.checksum_sha256.is_some() {
        Some(ChecksumAlgorithm::Sha256)
    } else if source_annotation.checksum_sha1.is_some() {
        Some(ChecksumAlgorithm::Sha1)
    } else if source_annotation.checksum_md5.is_some() {
        Some(ChecksumAlgorithm::Md5)
    } else if source_annotation.checksum_crc64_nvme.is_some() {
        Some(ChecksumAlgorithm::Crc64Nvme)
    } else if source_annotation.checksum_crc32.is_some() {
        Some(ChecksumAlgorithm::Crc32)
    } else if source_annotation.checksum_crc32_c.is_some() {
        Some(ChecksumAlgorithm::Crc32C)
    } else if source_annotation.checksum_xxhash64.is_some() {
        Some(ChecksumAlgorithm::Xxhash64)
    } else if source_annotation.checksum_xxhash3.is_some() {
        Some(ChecksumAlgorithm::Xxhash3)
    } else if source_annotation.checksum_xxhash128.is_some() {
        Some(ChecksumAlgorithm::Xxhash128)
    } else {
        None
    }
}

fn get_additional_checksum_algorithm(
    get_object_output: &GetObjectOutput,
) -> Option<ChecksumAlgorithm> {
    // Multiple checksum algorithms are not supported.
    if get_object_output.checksum_crc64_nvme.is_some() {
        Some(ChecksumAlgorithm::Crc64Nvme)
    } else if get_object_output.checksum_sha512.is_some() {
        Some(ChecksumAlgorithm::Sha512)
    } else if get_object_output.checksum_sha256.is_some() {
        Some(ChecksumAlgorithm::Sha256)
    } else if get_object_output.checksum_sha1.is_some() {
        Some(ChecksumAlgorithm::Sha1)
    } else if get_object_output.checksum_md5.is_some() {
        Some(ChecksumAlgorithm::Md5)
    } else if get_object_output.checksum_crc32.is_some() {
        Some(ChecksumAlgorithm::Crc32)
    } else if get_object_output.checksum_crc32_c.is_some() {
        Some(ChecksumAlgorithm::Crc32C)
    } else if get_object_output.checksum_xxhash64.is_some() {
        Some(ChecksumAlgorithm::Xxhash64)
    } else if get_object_output.checksum_xxhash3.is_some() {
        Some(ChecksumAlgorithm::Xxhash3)
    } else if get_object_output.checksum_xxhash128.is_some() {
        Some(ChecksumAlgorithm::Xxhash128)
    } else {
        None
    }
}

pub fn remove_s3_prefix(key: &str, prefix: &str) -> String {
    key.to_string().replacen(prefix, "", 1)
}

pub fn generate_full_key(prefix: &str, key: &str) -> String {
    format!("{prefix}{key}")
}

fn is_range_not_satisfiable<E>(e: &SdkError<E, HttpResponse>) -> bool {
    e.raw_response()
        .is_some_and(|response| response.status().as_u16() == 416)
}

fn is_express_onezone_storage(bucket: &str) -> bool {
    bucket.ends_with(EXPRESS_ONEZONE_STORAGE_SUFFIX)
        || bucket.ends_with(EXPRESS_ONEZONE_ACCESS_POINT_SUFFIX)
}

// The object has been modified since the ETag was taken (412 to a request with If-Match). The
// data read so far belongs to another object, so it must not be uploaded. Like any other
// modification detected during the transfer, the object is skipped and synced on the next run.
fn is_if_match_failed(if_match: &Option<String>, status: Option<u16>) -> bool {
    if_match.is_some() && status == Some(412)
}

// The syncer warns about the skipped object, so this is only logged at debug level.
fn debug_if_match_failed(key: &str, if_match: &Option<String>, e: &impl std::fmt::Display) {
    debug!(
        key = key,
        if_match = if_match,
        error = e.to_string(),
        "the source object has been modified during the transfer (if-match failed). \
         if the source storage always rejects If-Match on ranged requests, \
         use --disable-multipart-source-if-match."
    );
}

// Returns whether a continuation token or next marker is present.
// An empty element (e.g. `<NextKeyMarker/>`) is parsed as Some(""), which does not count:
// sending it back would restart the listing from the beginning.
fn has_marker(marker: Option<&str>) -> bool {
    marker.is_some_and(|marker| !marker.is_empty())
}

// Returns whether a paginated S3 response has another page.
// Some S3-compatible endpoints omit IsTruncated; in that case, continue only
// if the response carries a continuation token or next marker.
fn has_next_page(is_truncated: Option<bool>, has_next_marker: bool) -> bool {
    is_truncated.unwrap_or(has_next_marker)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::args::parse_from_args;
    use crate::types::token::create_pipeline_cancellation_token;
    use tracing_subscriber::EnvFilter;

    #[test]
    fn remove_s3_prefix_test() {
        init_dummy_tracing_subscriber();

        assert_eq!(remove_s3_prefix("dir1/data1", "dir1/data1"), "");

        assert_eq!(remove_s3_prefix("dir1/data1", "dir1"), "/data1");
        assert_eq!(remove_s3_prefix("dir1/data1", "dir1/"), "data1");
        assert_eq!(remove_s3_prefix("/dir1/data1", "/dir1"), "/data1");
        assert_eq!(remove_s3_prefix("/dir1/data1", "/dir1/"), "data1");
    }

    #[test]
    fn is_express_onezone_storage_test() {
        init_dummy_tracing_subscriber();

        assert!(is_express_onezone_storage("bucket--x-s3"));
        assert!(is_express_onezone_storage("bucket--xa-s3"));

        assert!(!is_express_onezone_storage("bucket-x-s3"));
        assert!(!is_express_onezone_storage("bucket--x-s3s"));
        assert!(!is_express_onezone_storage("bucket"));
    }

    #[test]
    fn get_additional_checksum_algorithm_none_test() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            get_additional_checksum_algorithm(&GetObjectOutput::builder().build()),
            None
        );

        // Other attributes of the object do not make an additional checksum.
        let get_object_output = GetObjectOutput::builder()
            .e_tag("\"0123456789abcdef0123456789abcdef\"")
            .content_length(1024)
            .checksum_type(aws_sdk_s3::types::ChecksumType::FullObject)
            .build();
        assert_eq!(get_additional_checksum_algorithm(&get_object_output), None);
    }

    #[test]
    fn get_additional_checksum_algorithm_single_algorithm_test() {
        init_dummy_tracing_subscriber();

        let get_object_output = GetObjectOutput::builder()
            .checksum_crc64_nvme("checksum")
            .build();
        assert_eq!(
            get_additional_checksum_algorithm(&get_object_output),
            Some(ChecksumAlgorithm::Crc64Nvme)
        );

        let get_object_output = GetObjectOutput::builder()
            .checksum_sha512("checksum")
            .build();
        assert_eq!(
            get_additional_checksum_algorithm(&get_object_output),
            Some(ChecksumAlgorithm::Sha512)
        );

        let get_object_output = GetObjectOutput::builder()
            .checksum_sha256("checksum")
            .build();
        assert_eq!(
            get_additional_checksum_algorithm(&get_object_output),
            Some(ChecksumAlgorithm::Sha256)
        );

        let get_object_output = GetObjectOutput::builder().checksum_sha1("checksum").build();
        assert_eq!(
            get_additional_checksum_algorithm(&get_object_output),
            Some(ChecksumAlgorithm::Sha1)
        );

        let get_object_output = GetObjectOutput::builder().checksum_md5("checksum").build();
        assert_eq!(
            get_additional_checksum_algorithm(&get_object_output),
            Some(ChecksumAlgorithm::Md5)
        );

        let get_object_output = GetObjectOutput::builder()
            .checksum_crc32("checksum")
            .build();
        assert_eq!(
            get_additional_checksum_algorithm(&get_object_output),
            Some(ChecksumAlgorithm::Crc32)
        );

        let get_object_output = GetObjectOutput::builder()
            .checksum_crc32_c("checksum")
            .build();
        assert_eq!(
            get_additional_checksum_algorithm(&get_object_output),
            Some(ChecksumAlgorithm::Crc32C)
        );

        let get_object_output = GetObjectOutput::builder()
            .checksum_xxhash64("checksum")
            .build();
        assert_eq!(
            get_additional_checksum_algorithm(&get_object_output),
            Some(ChecksumAlgorithm::Xxhash64)
        );

        let get_object_output = GetObjectOutput::builder()
            .checksum_xxhash3("checksum")
            .build();
        assert_eq!(
            get_additional_checksum_algorithm(&get_object_output),
            Some(ChecksumAlgorithm::Xxhash3)
        );

        let get_object_output = GetObjectOutput::builder()
            .checksum_xxhash128("checksum")
            .build();
        assert_eq!(
            get_additional_checksum_algorithm(&get_object_output),
            Some(ChecksumAlgorithm::Xxhash128)
        );
    }

    // A composite checksum is reported with its algorithm, like a full object checksum.
    #[test]
    fn get_additional_checksum_algorithm_composite_checksum_test() {
        init_dummy_tracing_subscriber();

        let get_object_output = GetObjectOutput::builder()
            .checksum_sha256("47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=-2")
            .build();
        assert_eq!(
            get_additional_checksum_algorithm(&get_object_output),
            Some(ChecksumAlgorithm::Sha256)
        );
    }

    // Multiple checksum algorithms are not supported: only one algorithm is returned, in the
    // order CRC64NVME, SHA512, SHA256, SHA1, MD5, CRC32, CRC32C, XXHASH64, XXHASH3, XXHASH128.
    #[test]
    fn get_additional_checksum_algorithm_precedence_test() {
        init_dummy_tracing_subscriber();

        let expected_order = [
            ChecksumAlgorithm::Crc64Nvme,
            ChecksumAlgorithm::Sha512,
            ChecksumAlgorithm::Sha256,
            ChecksumAlgorithm::Sha1,
            ChecksumAlgorithm::Md5,
            ChecksumAlgorithm::Crc32,
            ChecksumAlgorithm::Crc32C,
            ChecksumAlgorithm::Xxhash64,
            ChecksumAlgorithm::Xxhash3,
            ChecksumAlgorithm::Xxhash128,
        ];

        // The object has the checksums of the algorithms from `first` on, so `first` wins.
        for (first, expected) in expected_order.iter().enumerate() {
            let mut builder = GetObjectOutput::builder();
            for algorithm in &expected_order[first..] {
                let checksum = Some("checksum".to_string());
                builder = match algorithm {
                    ChecksumAlgorithm::Crc64Nvme => builder.set_checksum_crc64_nvme(checksum),
                    ChecksumAlgorithm::Sha512 => builder.set_checksum_sha512(checksum),
                    ChecksumAlgorithm::Sha256 => builder.set_checksum_sha256(checksum),
                    ChecksumAlgorithm::Sha1 => builder.set_checksum_sha1(checksum),
                    ChecksumAlgorithm::Md5 => builder.set_checksum_md5(checksum),
                    ChecksumAlgorithm::Crc32 => builder.set_checksum_crc32(checksum),
                    ChecksumAlgorithm::Crc32C => builder.set_checksum_crc32_c(checksum),
                    ChecksumAlgorithm::Xxhash64 => builder.set_checksum_xxhash64(checksum),
                    ChecksumAlgorithm::Xxhash3 => builder.set_checksum_xxhash3(checksum),
                    ChecksumAlgorithm::Xxhash128 => builder.set_checksum_xxhash128(checksum),
                    _ => unreachable!(),
                };
            }

            assert_eq!(
                get_additional_checksum_algorithm(&builder.build()),
                Some(expected.clone())
            );
        }
    }

    #[test]
    fn get_annotation_checksum_algorithm_test() {
        init_dummy_tracing_subscriber();

        let source_annotation = GetObjectAnnotationOutput::builder()
            .set_checksum_sha512(Some("sha512".to_string()))
            .build();
        assert_eq!(
            get_annotation_checksum_algorithm(&source_annotation),
            Some(ChecksumAlgorithm::Sha512)
        );

        let source_annotation = GetObjectAnnotationOutput::builder()
            .set_checksum_sha256(Some("sha256".to_string()))
            .build();
        assert_eq!(
            get_annotation_checksum_algorithm(&source_annotation),
            Some(ChecksumAlgorithm::Sha256)
        );

        let source_annotation = GetObjectAnnotationOutput::builder()
            .set_checksum_sha1(Some("sha1".to_string()))
            .build();
        assert_eq!(
            get_annotation_checksum_algorithm(&source_annotation),
            Some(ChecksumAlgorithm::Sha1)
        );

        let source_annotation = GetObjectAnnotationOutput::builder()
            .set_checksum_md5(Some("md5".to_string()))
            .build();
        assert_eq!(
            get_annotation_checksum_algorithm(&source_annotation),
            Some(ChecksumAlgorithm::Md5)
        );

        let source_annotation = GetObjectAnnotationOutput::builder()
            .set_checksum_crc64_nvme(Some("crc64_nvme".to_string()))
            .build();
        assert_eq!(
            get_annotation_checksum_algorithm(&source_annotation),
            Some(ChecksumAlgorithm::Crc64Nvme)
        );

        let source_annotation = GetObjectAnnotationOutput::builder()
            .set_checksum_crc32(Some("crc32".to_string()))
            .build();
        assert_eq!(
            get_annotation_checksum_algorithm(&source_annotation),
            Some(ChecksumAlgorithm::Crc32)
        );

        let source_annotation = GetObjectAnnotationOutput::builder()
            .set_checksum_crc32_c(Some("crc32c".to_string()))
            .build();
        assert_eq!(
            get_annotation_checksum_algorithm(&source_annotation),
            Some(ChecksumAlgorithm::Crc32C)
        );

        let source_annotation = GetObjectAnnotationOutput::builder()
            .set_checksum_xxhash64(Some("xxhash64".to_string()))
            .build();
        assert_eq!(
            get_annotation_checksum_algorithm(&source_annotation),
            Some(ChecksumAlgorithm::Xxhash64)
        );

        let source_annotation = GetObjectAnnotationOutput::builder()
            .set_checksum_xxhash3(Some("xxhash3".to_string()))
            .build();
        assert_eq!(
            get_annotation_checksum_algorithm(&source_annotation),
            Some(ChecksumAlgorithm::Xxhash3)
        );

        let source_annotation = GetObjectAnnotationOutput::builder()
            .set_checksum_xxhash128(Some("xxhash128".to_string()))
            .build();
        assert_eq!(
            get_annotation_checksum_algorithm(&source_annotation),
            Some(ChecksumAlgorithm::Xxhash128)
        );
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
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "s3://source-bucket",
            "s3://target-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = S3StorageFactory::create(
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

        assert!(storage.get_client().is_some());
    }

    #[tokio::test]
    async fn get_object_error() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--dry-run",
            "--target-access-key",
            "dummy_access_key",
            "--target-secret-access-key",
            "dummy_secret_access_key",
            "--aws-max-attempts",
            "1",
            "--target-endpoint-url",
            "https://invalid-s3-endpoint-url.6329313.local:65535",
            "--force-retry-count",
            "1",
            "--force-retry-interval-milliseconds",
            "1",
            "./test_data/",
            "s3://dummy-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = S3StorageFactory::create(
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

        assert!(
            storage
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
                .is_err()
        );
    }

    #[tokio::test]
    async fn get_object_if_match_failed_is_source_object_modified() {
        use crate::storage::s3::fake_s3::{FakeResponse, FakeS3};

        // The log is enabled so that the hint of the debug log is evaluated.
        let _guard = set_trace_subscriber();

        let fake_s3 = FakeS3::start_with(|_| {
            FakeResponse::xml(
                412,
                "<Error><Code>PreconditionFailed</Code>\
                 <Message>At least one of the pre-conditions you specified did not hold</Message></Error>",
            )
        })
        .await;

        // With --dry-run, get_object() sends HeadObject instead of GetObject.
        for dry_run in [false, true] {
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
                "--aws-max-attempts",
                "1",
            ];
            if dry_run {
                args.push("--dry-run");
            }
            args.extend(["s3://source-bucket", "./test_data/"]);
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let (stats_sender, _) = async_channel::unbounded();

            let storage = S3StorageFactory::create(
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
                .get_object(
                    "data1",
                    None,
                    None,
                    Some("bytes=0-9".to_string()),
                    None,
                    SseCustomerKey { key: None },
                    None,
                    Some("\"0123456789abcdef0123456789abcdef-2\"".to_string()),
                )
                .await
                .unwrap_err();
            assert_eq!(
                e.downcast_ref::<S3syncError>(),
                Some(&S3syncError::SourceObjectModified),
                "dry_run={dry_run}, {e:?}"
            );

            // Without If-Match, a 412 is not an ETag mismatch.
            let e = storage
                .get_object(
                    "data1",
                    None,
                    None,
                    Some("bytes=0-9".to_string()),
                    None,
                    SseCustomerKey { key: None },
                    None,
                    None,
                )
                .await
                .unwrap_err();
            assert!(
                e.downcast_ref::<S3syncError>().is_none(),
                "dry_run={dry_run}, {e:?}"
            );
        }

        let methods: Vec<String> = fake_s3
            .requests()
            .iter()
            .map(|request| request.method.clone())
            .collect();
        assert_eq!(methods, vec!["GET", "GET", "HEAD", "HEAD"]);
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
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "s3://source-bucket",
            "s3://target-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        let storage = S3StorageFactory::create(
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

        assert!(storage.get_client().is_some());
        assert!(!storage.is_local_storage());
    }

    #[tokio::test]
    #[should_panic]
    async fn create_storage_panic() {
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
            "/source-dir",
            "s3://target-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        S3StorageFactory::create(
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
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "s3://source-bucket",
            "s3://target-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, stats_receiver) = async_channel::unbounded();

        let storage = S3StorageFactory::create(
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

        let stats_sender = storage.get_stats_sender();

        stats_sender.send(SyncBytes(0)).await.unwrap();
        assert_eq!(stats_receiver.recv().await.unwrap(), SyncBytes(0));
    }

    #[tokio::test]
    async fn generate_full_key_test() {
        init_dummy_tracing_subscriber();

        assert_eq!(generate_full_key("dir1/", "data1"), "dir1/data1");
        assert_eq!(generate_full_key("dir1", "data1"), "dir1data1");

        assert_eq!(generate_full_key("data1", "data1"), "data1data1");
    }

    #[test]
    fn get_annotation_checksum_algorithm_none_test() {
        init_dummy_tracing_subscriber();

        let source_annotation = GetObjectAnnotationOutput::builder().build();
        assert_eq!(get_annotation_checksum_algorithm(&source_annotation), None);
    }

    fn build_versioning_object(version_id: &str, is_latest: bool, secs: i64) -> S3syncObject {
        S3syncObject::Versioning(
            ObjectVersion::builder()
                .key("key1")
                .version_id(version_id)
                .is_latest(is_latest)
                .last_modified(aws_sdk_s3::primitives::DateTime::from_secs(secs))
                .build(),
        )
    }

    async fn receive_version_ids(
        receiver: &async_channel::Receiver<S3syncObject>,
        count: usize,
    ) -> Vec<String> {
        let mut version_ids = Vec::new();
        for _ in 0..count {
            let object = receiver.recv().await.unwrap();
            version_ids.push(object.version_id().unwrap().to_string());
        }
        version_ids
    }

    #[tokio::test]
    async fn send_object_versions_with_sort_test() {
        init_dummy_tracing_subscriber();

        let (sender, receiver) = async_channel::unbounded::<S3syncObject>();

        // The latest version is placed at the end of the input so that the
        // comparator evaluates it as `a`(a.is_latest() => Ordering::Greater).
        let mut object_versions = vec![
            build_versioning_object("v-mid", false, 200),
            build_versioning_object("v-old", false, 100),
            build_versioning_object("v-latest", true, 300),
        ];
        S3Storage::send_object_versions_with_sort(&sender, &mut object_versions)
            .await
            .unwrap();
        assert_eq!(
            receive_version_ids(&receiver, 3).await,
            vec!["v-old", "v-mid", "v-latest"]
        );

        // The latest version is placed at the beginning of the input so that the
        // comparator evaluates it as `b`(b.is_latest() => Ordering::Less).
        let mut object_versions = vec![
            build_versioning_object("v-latest", true, 300),
            build_versioning_object("v-mid", false, 200),
            build_versioning_object("v-old", false, 100),
        ];
        S3Storage::send_object_versions_with_sort(&sender, &mut object_versions)
            .await
            .unwrap();
        assert_eq!(
            receive_version_ids(&receiver, 3).await,
            vec!["v-old", "v-mid", "v-latest"]
        );
    }

    #[tokio::test]
    async fn send_object_versions_with_sort_test_same_time() {
        init_dummy_tracing_subscriber();

        let (sender, receiver) = async_channel::unbounded::<S3syncObject>();

        // The latest version is placed at the end of the input so that the
        // comparator evaluates it as `a`(a.is_latest() => Ordering::Greater).
        let mut object_versions = vec![
            build_versioning_object("v-mid", false, 200),
            build_versioning_object("v-old", false, 100),
            build_versioning_object("v-latest", true, 300),
        ];
        S3Storage::send_object_versions_with_sort(&sender, &mut object_versions)
            .await
            .unwrap();
        assert_eq!(
            receive_version_ids(&receiver, 3).await,
            vec!["v-old", "v-mid", "v-latest"]
        );

        // The latest version is placed at the beginning of the input so that the
        // comparator evaluates it as `b`(b.is_latest() => Ordering::Less).
        let mut object_versions = vec![
            build_versioning_object("v-latest", true, 300),
            build_versioning_object("v-mid", false, 200),
            build_versioning_object("v-old", false, 100),
        ];
        S3Storage::send_object_versions_with_sort(&sender, &mut object_versions)
            .await
            .unwrap();
        assert_eq!(
            receive_version_ids(&receiver, 3).await,
            vec!["v-old", "v-mid", "v-latest"]
        );

        // ListObjectVersions returns same-key versions in newest-first order.
        // If LastModified timestamps are equal, replay order must reverse the
        // original listing order so that older versions are sent first.
        let mut object_versions = vec![
            build_versioning_object("v-newer-same-second", false, 400),
            build_versioning_object("v-older-same-second", false, 400),
        ];
        S3Storage::send_object_versions_with_sort(&sender, &mut object_versions)
            .await
            .unwrap();
        assert_eq!(
            receive_version_ids(&receiver, 2).await,
            vec!["v-older-same-second", "v-newer-same-second"]
        );

        // Even when timestamps are equal, the latest version must still be sent last.
        let mut object_versions = vec![
            build_versioning_object("v-latest-same-second", true, 500),
            build_versioning_object("v-newer-same-second", false, 500),
            build_versioning_object("v-older-same-second", false, 500),
        ];
        S3Storage::send_object_versions_with_sort(&sender, &mut object_versions)
            .await
            .unwrap();
        assert_eq!(
            receive_version_ids(&receiver, 3).await,
            vec![
                "v-older-same-second",
                "v-newer-same-second",
                "v-latest-same-second"
            ]
        );
    }

    #[tokio::test]
    #[should_panic(expected = "s3 path not found")]
    async fn boxed_new_with_local_path_panic_test() {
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

        S3Storage::boxed_new(
            config,
            StoragePath::Local(PathBuf::from("./test_data")),
            create_pipeline_cancellation_token(),
            stats_sender,
            None,
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
        )
        .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn get_local_path_panic_test() {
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

        let storage = S3StorageFactory::create(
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

        let _ = storage.get_local_path();
    }

    async fn create_source_storage_with_invalid_endpoint(
        max_parallel_listings: &str,
        cancellation_token: PipelineCancellationToken,
    ) -> Storage {
        create_source_storage_with_endpoint(
            "https://invalid-s3-endpoint-url.6329313.local:65535",
            max_parallel_listings,
            cancellation_token,
        )
        .await
    }

    async fn create_source_storage_with_endpoint(
        endpoint_url: &str,
        max_parallel_listings: &str,
        cancellation_token: PipelineCancellationToken,
    ) -> Storage {
        let args = vec![
            "s3sync",
            "--source-access-key",
            "dummy_access_key",
            "--source-secret-access-key",
            "dummy_secret_access_key",
            "--aws-max-attempts",
            "1",
            "--source-endpoint-url",
            endpoint_url,
            "--source-force-path-style",
            "--source-region",
            "us-east-1",
            "--force-retry-count",
            "1",
            "--force-retry-interval-milliseconds",
            "1",
            "--max-parallel-listings",
            max_parallel_listings,
            "s3://dummy-bucket",
            "./test_data/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let (stats_sender, _) = async_channel::unbounded();

        S3StorageFactory::create(
            config.clone(),
            config.source.clone(),
            cancellation_token,
            stats_sender,
            config.source_client_config.clone(),
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await
    }

    #[tokio::test]
    async fn list_objects_error_cancels_pipeline() {
        init_dummy_tracing_subscriber();

        let cancellation_token = create_pipeline_cancellation_token();
        let storage =
            create_source_storage_with_invalid_endpoint("1", cancellation_token.clone()).await;
        let (sender, _receiver) = async_channel::bounded::<S3syncObject>(1000);

        assert!(
            storage
                .list_objects(&sender, 1000, false, true)
                .await
                .is_err()
        );
        assert!(cancellation_token.is_cancelled());
    }

    #[tokio::test]
    async fn list_objects_with_parallel_error_cancels_pipeline() {
        init_dummy_tracing_subscriber();

        let cancellation_token = create_pipeline_cancellation_token();
        let storage =
            create_source_storage_with_invalid_endpoint("16", cancellation_token.clone()).await;
        let (sender, _receiver) = async_channel::bounded::<S3syncObject>(1000);

        assert!(
            storage
                .list_objects(&sender, 1000, false, true)
                .await
                .is_err()
        );
        assert!(cancellation_token.is_cancelled());
    }

    // Answers ListObjectsV2 of the root with the object "a.dat" and the sub-prefix "dir/", and
    // that of the sub-prefix with `sub_prefix_status`.
    fn respond_to_parallel_listing(
        request: &fake_s3::RecordedRequest,
        sub_prefix_status: u16,
    ) -> fake_s3::FakeResponse {
        if request.target.contains("prefix=dir") {
            if sub_prefix_status != 200 {
                return fake_s3::FakeResponse::xml(
                    sub_prefix_status,
                    "<Error><Code>InternalError</Code></Error>",
                );
            }
            return fake_s3::FakeResponse::xml(
                200,
                "<ListBucketResult><Name>dummy-bucket</Name><Prefix>dir/</Prefix>\
                 <IsTruncated>false</IsTruncated></ListBucketResult>",
            );
        }
        fake_s3::FakeResponse::xml(
            200,
            "<ListBucketResult><Name>dummy-bucket</Name><Prefix></Prefix>\
             <IsTruncated>false</IsTruncated>\
             <Contents><Key>a.dat</Key><LastModified>2025-01-01T00:00:00.000Z</LastModified>\
             <ETag>&quot;0123456789abcdef0123456789abcdef&quot;</ETag><Size>1</Size></Contents>\
             <CommonPrefixes><Prefix>dir/</Prefix></CommonPrefixes></ListBucketResult>",
        )
    }

    #[tokio::test]
    async fn list_objects_with_parallel_sub_prefix_error_cancels_pipeline() {
        init_dummy_tracing_subscriber();

        let fake_s3 =
            fake_s3::FakeS3::start_with(|request| respond_to_parallel_listing(request, 500)).await;
        let cancellation_token = create_pipeline_cancellation_token();
        let storage = create_source_storage_with_endpoint(
            &fake_s3.endpoint_url,
            "16",
            cancellation_token.clone(),
        )
        .await;
        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);

        let error = storage
            .list_objects(&sender, 1000, false, true)
            .await
            .unwrap_err();

        assert!(
            format!("{error:#}").contains("Failed to list objects in sub-prefix."),
            "{error:#}"
        );
        assert!(cancellation_token.is_cancelled());
        // The object of the root was listed before the sub-prefix failed.
        assert_eq!(receiver.recv().await.unwrap().key(), "a.dat");
        assert!(
            fake_s3
                .requests()
                .iter()
                .any(|request| request.target.contains("prefix=dir"))
        );
    }

    // A closed receiver means that the pipeline no longer needs the listing, so it is not an
    // error and does not cancel the pipeline.
    #[tokio::test]
    async fn list_objects_with_parallel_to_closed_receiver_is_not_an_error() {
        init_dummy_tracing_subscriber();

        let fake_s3 =
            fake_s3::FakeS3::start_with(|request| respond_to_parallel_listing(request, 200)).await;
        let cancellation_token = create_pipeline_cancellation_token();
        let storage = create_source_storage_with_endpoint(
            &fake_s3.endpoint_url,
            "16",
            cancellation_token.clone(),
        )
        .await;
        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
        drop(receiver);

        storage
            .list_objects(&sender, 1000, false, true)
            .await
            .unwrap();

        assert!(!cancellation_token.is_cancelled());
        // The listing stopped at the first object, before the sub-prefix.
        assert!(
            !fake_s3
                .requests()
                .iter()
                .any(|request| request.target.contains("prefix=dir"))
        );
    }

    #[tokio::test]
    async fn list_object_versions_error_cancels_pipeline() {
        init_dummy_tracing_subscriber();

        let cancellation_token = create_pipeline_cancellation_token();
        let storage =
            create_source_storage_with_invalid_endpoint("1", cancellation_token.clone()).await;
        let (sender, _receiver) = async_channel::bounded::<S3syncObject>(1000);

        assert!(
            storage
                .list_object_versions(&sender, 1000, false)
                .await
                .is_err()
        );
        assert!(cancellation_token.is_cancelled());
    }

    // Accepts connections and reads requests, but never responds.
    async fn start_stalled_s3_endpoint() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let mut buffer = [0u8; 4096];
                    while matches!(stream.read(&mut buffer).await, Ok(n) if n > 0) {}
                });
            }
        });
        endpoint_url
    }

    // The listing must stop waiting for an in-flight request when the pipeline is cancelled, so
    // that a stalled response cannot keep the pipeline from finishing.
    async fn assert_listing_returns_on_cancellation_during_request(
        max_parallel_listings: &str,
        versioning: bool,
    ) {
        init_dummy_tracing_subscriber();

        let endpoint_url = start_stalled_s3_endpoint().await;
        let cancellation_token = create_pipeline_cancellation_token();
        let storage = create_source_storage_with_endpoint(
            &endpoint_url,
            max_parallel_listings,
            cancellation_token.clone(),
        )
        .await;
        let (sender, _receiver) = async_channel::bounded::<S3syncObject>(1000);

        let listing = tokio::spawn(async move {
            if versioning {
                storage.list_object_versions(&sender, 1000, false).await
            } else {
                storage.list_objects(&sender, 1000, false, true).await
            }
        });
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(!listing.is_finished());

        cancellation_token.cancel();

        tokio::time::timeout(std::time::Duration::from_secs(10), listing)
            .await
            .expect("the listing did not return after cancellation")
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn list_objects_returns_on_cancellation_during_request() {
        assert_listing_returns_on_cancellation_during_request("1", false).await;
    }

    #[tokio::test]
    async fn list_objects_with_parallel_returns_on_cancellation_during_request() {
        assert_listing_returns_on_cancellation_during_request("16", false).await;
    }

    #[tokio::test]
    async fn list_object_versions_returns_on_cancellation_during_request() {
        assert_listing_returns_on_cancellation_during_request("1", true).await;
    }

    #[tokio::test]
    async fn send_object_versions_with_sort_to_closed_receiver_is_not_an_error() {
        init_dummy_tracing_subscriber();

        // list_object_versions() must not cancel the pipeline when the receiver has closed.
        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1);
        drop(receiver);
        assert!(sender.is_closed());

        let mut object_versions = ObjectVersions::new();
        object_versions.push(S3syncObject::clone_versioning_object_with_key(
            &ObjectVersion::builder()
                .key("key")
                .version_id("version")
                .is_latest(true)
                .size(1)
                .last_modified(aws_sdk_s3::primitives::DateTime::from_secs(1))
                .build(),
            "key",
        ));

        S3Storage::send_object_versions_with_sort(&sender, &mut object_versions)
            .await
            .unwrap();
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

    mod paging {
        use super::*;
        use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
        use aws_smithy_runtime_api::client::result::ConnectorError;
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::http::{Response, StatusCode};
        use aws_smithy_types::body::SdkBody;
        use aws_smithy_types::retry::RetryConfig;
        use std::collections::VecDeque;
        use std::sync::Mutex;

        // An HTTP client that replays canned XML responses in order.
        #[derive(Debug, Clone)]
        struct ReplayHttpClient {
            responses: Arc<Mutex<VecDeque<String>>>,
            request_count: Arc<Mutex<usize>>,
        }

        impl ReplayHttpClient {
            fn new(responses: Vec<&str>) -> Self {
                Self {
                    responses: Arc::new(Mutex::new(
                        responses.into_iter().map(|r| r.to_string()).collect(),
                    )),
                    request_count: Arc::new(Mutex::new(0)),
                }
            }

            fn request_count(&self) -> usize {
                *self.request_count.lock().unwrap()
            }
        }

        impl HttpConnector for ReplayHttpClient {
            fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
                *self.request_count.lock().unwrap() += 1;
                match self.responses.lock().unwrap().pop_front() {
                    Some(body) => HttpConnectorFuture::ready(Ok(Response::new(
                        StatusCode::try_from(200).unwrap(),
                        SdkBody::from(body),
                    ))),
                    None => HttpConnectorFuture::ready(Err(ConnectorError::other(
                        "no more canned responses".into(),
                        None,
                    ))),
                }
            }
        }

        impl HttpClient for ReplayHttpClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                SharedHttpConnector::new(self.clone())
            }
        }

        async fn create_replay_storage(
            http_client: &ReplayHttpClient,
            max_parallel_listings: &str,
        ) -> Storage {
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
                "--max-parallel-listings",
                max_parallel_listings,
                "s3://source-bucket",
                "s3://target-bucket",
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let (stats_sender, _) = async_channel::unbounded();

            let s3_config = aws_sdk_s3::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .credentials_provider(Credentials::new("a", "b", None, None, "test"))
                .retry_config(RetryConfig::disabled())
                .http_client(http_client.clone())
                .build();

            S3Storage::boxed_new(
                config.clone(),
                config.source.clone(),
                create_pipeline_cancellation_token(),
                stats_sender,
                Some(Arc::new(Client::from_conf(s3_config))),
                None,
                None,
                None,
                Arc::new(AtomicBool::new(false)),
            )
            .await
        }

        const XML_HEADER: &str = r#"<?xml version="1.0" encoding="UTF-8"?>"#;

        fn object_parts_response(parts: &[(i32, i64)], paging: &str) -> String {
            let parts_xml: String = parts
                .iter()
                .map(|(n, size)| {
                    format!("<Part><PartNumber>{n}</PartNumber><Size>{size}</Size></Part>")
                })
                .collect();
            format!(
                r#"{XML_HEADER}<GetObjectAttributesResponse xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><ObjectParts>{paging}{parts_xml}</ObjectParts></GetObjectAttributesResponse>"#
            )
        }

        async fn get_parts(storage: &Storage) -> Result<Vec<ObjectPart>> {
            storage
                .get_object_parts_attributes(
                    "key1",
                    None,
                    1000,
                    None,
                    SseCustomerKey { key: None },
                    None,
                )
                .await
        }

        #[test]
        fn has_next_page_test() {
            assert!(has_next_page(Some(true), true));
            assert!(has_next_page(Some(true), false));
            assert!(!has_next_page(Some(false), true));
            assert!(!has_next_page(Some(false), false));
            assert!(has_next_page(None, true));
            assert!(!has_next_page(None, false));
        }

        #[test]
        fn has_marker_test() {
            assert!(has_marker(Some("token")));
            assert!(!has_marker(Some("")));
            assert!(!has_marker(None));
        }

        #[tokio::test]
        async fn get_object_parts_attributes_keeps_parts_on_empty_later_page() {
            init_dummy_tracing_subscriber();

            let first = object_parts_response(
                &[(1, 5), (2, 5)],
                "<PartsCount>2</PartsCount><IsTruncated>true</IsTruncated><NextPartNumberMarker>2</NextPartNumberMarker>",
            );
            let second = object_parts_response(&[], "<IsTruncated>false</IsTruncated>");
            let http_client = ReplayHttpClient::new(vec![&first, &second]);
            let storage = create_replay_storage(&http_client, "1").await;

            let parts = get_parts(&storage).await.unwrap();
            assert_eq!(parts.len(), 2);
            assert_eq!(http_client.request_count(), 2);
        }

        #[tokio::test]
        async fn get_object_parts_attributes_incomplete_parts_on_empty_later_page_is_error() {
            init_dummy_tracing_subscriber();

            // TotalPartsCount says 3 parts, but the later page is empty after 2 parts
            // (e.g. the object was overwritten between pages).
            let first = object_parts_response(
                &[(1, 5), (2, 5)],
                "<PartsCount>3</PartsCount><IsTruncated>true</IsTruncated><NextPartNumberMarker>2</NextPartNumberMarker>",
            );
            let second = object_parts_response(&[], "<IsTruncated>false</IsTruncated>");
            let http_client = ReplayHttpClient::new(vec![&first, &second]);
            let storage = create_replay_storage(&http_client, "1").await;

            assert!(get_parts(&storage).await.is_err());
            assert_eq!(http_client.request_count(), 2);
        }

        #[tokio::test]
        async fn get_object_parts_attributes_empty_later_page_without_total_parts_count_is_error() {
            init_dummy_tracing_subscriber();

            let first = object_parts_response(
                &[(1, 5), (2, 5)],
                "<IsTruncated>true</IsTruncated><NextPartNumberMarker>2</NextPartNumberMarker>",
            );
            let second = object_parts_response(&[], "<IsTruncated>false</IsTruncated>");
            let http_client = ReplayHttpClient::new(vec![&first, &second]);
            let storage = create_replay_storage(&http_client, "1").await;

            assert!(get_parts(&storage).await.is_err());
        }

        #[tokio::test]
        async fn get_object_parts_attributes_incomplete_parts_on_nonempty_last_page_is_error() {
            init_dummy_tracing_subscriber();

            // TotalPartsCount says 3 parts, but the listing ends after 2 parts, whether the last
            // page omits IsTruncated or says false.
            for last_paging in [
                "<PartsCount>3</PartsCount>",
                "<IsTruncated>false</IsTruncated>",
            ] {
                let first = object_parts_response(
                    &[(1, 5)],
                    "<PartsCount>3</PartsCount><NextPartNumberMarker>1</NextPartNumberMarker>",
                );
                let second = object_parts_response(&[(2, 5)], last_paging);
                let http_client = ReplayHttpClient::new(vec![&first, &second]);
                let storage = create_replay_storage(&http_client, "1").await;

                assert!(get_parts(&storage).await.is_err());
                assert_eq!(http_client.request_count(), 2);
            }
        }

        #[tokio::test]
        async fn get_object_parts_attributes_complete_parts_on_nonempty_last_page() {
            init_dummy_tracing_subscriber();

            let first = object_parts_response(
                &[(1, 5)],
                "<PartsCount>2</PartsCount><IsTruncated>true</IsTruncated><NextPartNumberMarker>1</NextPartNumberMarker>",
            );
            let second = object_parts_response(
                &[(2, 5)],
                "<PartsCount>2</PartsCount><IsTruncated>false</IsTruncated>",
            );
            let http_client = ReplayHttpClient::new(vec![&first, &second]);
            let storage = create_replay_storage(&http_client, "1").await;

            assert_eq!(get_parts(&storage).await.unwrap().len(), 2);
            assert_eq!(http_client.request_count(), 2);
        }

        #[tokio::test]
        async fn get_object_parts_attributes_empty_next_marker_without_is_truncated() {
            init_dummy_tracing_subscriber();

            let first = object_parts_response(&[(1, 5)], "<NextPartNumberMarker/>");
            let http_client = ReplayHttpClient::new(vec![&first]);
            let storage = create_replay_storage(&http_client, "1").await;

            let parts = get_parts(&storage).await.unwrap();
            assert_eq!(parts.len(), 1);
            assert_eq!(http_client.request_count(), 1);
        }

        #[tokio::test]
        async fn get_object_parts_attributes_empty_first_page_returns_empty() {
            init_dummy_tracing_subscriber();

            let first = object_parts_response(&[], "<IsTruncated>false</IsTruncated>");
            let http_client = ReplayHttpClient::new(vec![&first]);
            let storage = create_replay_storage(&http_client, "1").await;

            assert!(get_parts(&storage).await.unwrap().is_empty());
        }

        #[tokio::test]
        async fn get_object_parts_attributes_without_is_truncated() {
            init_dummy_tracing_subscriber();

            let first =
                object_parts_response(&[(1, 5)], "<NextPartNumberMarker>1</NextPartNumberMarker>");
            let second = object_parts_response(&[(2, 5)], "");
            let http_client = ReplayHttpClient::new(vec![&first, &second]);
            let storage = create_replay_storage(&http_client, "1").await;

            let parts = get_parts(&storage).await.unwrap();
            assert_eq!(parts.len(), 2);
            assert_eq!(http_client.request_count(), 2);
        }

        const LIST_OBJECTS_WITHOUT_IS_TRUNCATED: &str = r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>source-bucket</Name><Prefix></Prefix><KeyCount>1</KeyCount><MaxKeys>1000</MaxKeys><Contents><Key>key1</Key><LastModified>2020-01-01T00:00:00.000Z</LastModified><ETag>"etag"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents></ListBucketResult>"#;

        #[tokio::test]
        async fn list_objects_without_is_truncated() {
            init_dummy_tracing_subscriber();

            // "1" exercises sequential listing, "2" parallel listing.
            for max_parallel_listings in ["1", "2"] {
                let http_client = ReplayHttpClient::new(vec![LIST_OBJECTS_WITHOUT_IS_TRUNCATED]);
                let storage = create_replay_storage(&http_client, max_parallel_listings).await;
                let (sender, receiver) = async_channel::unbounded();

                storage
                    .list_objects(&sender, 1000, false, false)
                    .await
                    .unwrap();
                assert_eq!(receiver.len(), 1);
                assert_eq!(http_client.request_count(), 1);
            }
        }

        #[tokio::test]
        async fn list_objects_empty_continuation_token_without_is_truncated() {
            init_dummy_tracing_subscriber();

            let response = LIST_OBJECTS_WITHOUT_IS_TRUNCATED.replace(
                "</ListBucketResult>",
                "<NextContinuationToken></NextContinuationToken></ListBucketResult>",
            );
            // "1" exercises sequential listing, "2" parallel listing.
            for max_parallel_listings in ["1", "2"] {
                let http_client = ReplayHttpClient::new(vec![&response]);
                let storage = create_replay_storage(&http_client, max_parallel_listings).await;
                let (sender, receiver) = async_channel::unbounded();

                storage
                    .list_objects(&sender, 1000, false, false)
                    .await
                    .unwrap();
                assert_eq!(receiver.len(), 1);
                assert_eq!(http_client.request_count(), 1);
            }
        }

        const LIST_OBJECT_VERSIONS_WITHOUT_IS_TRUNCATED: &str = r#"<?xml version="1.0" encoding="UTF-8"?><ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>source-bucket</Name><Prefix></Prefix><KeyMarker></KeyMarker><VersionIdMarker></VersionIdMarker><MaxKeys>1000</MaxKeys><Version><Key>key1</Key><VersionId>v1</VersionId><IsLatest>true</IsLatest><LastModified>2020-01-01T00:00:00.000Z</LastModified><ETag>"etag"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Version></ListVersionsResult>"#;

        #[tokio::test]
        async fn list_object_versions_without_is_truncated() {
            init_dummy_tracing_subscriber();

            let http_client =
                ReplayHttpClient::new(vec![LIST_OBJECT_VERSIONS_WITHOUT_IS_TRUNCATED]);
            let storage = create_replay_storage(&http_client, "1").await;
            let (sender, receiver) = async_channel::unbounded();

            storage
                .list_object_versions(&sender, 1000, false)
                .await
                .unwrap();
            assert_eq!(receiver.len(), 1);
            assert_eq!(http_client.request_count(), 1);
        }

        #[tokio::test]
        async fn get_object_versions_without_is_truncated() {
            init_dummy_tracing_subscriber();

            let http_client =
                ReplayHttpClient::new(vec![LIST_OBJECT_VERSIONS_WITHOUT_IS_TRUNCATED]);
            let storage = create_replay_storage(&http_client, "1").await;

            let versions = storage.get_object_versions("key1", 1000).await.unwrap();
            assert_eq!(versions.len(), 1);
            assert_eq!(http_client.request_count(), 1);
        }

        fn list_object_versions_with_empty_next_key_marker() -> String {
            LIST_OBJECT_VERSIONS_WITHOUT_IS_TRUNCATED.replace(
                "</ListVersionsResult>",
                "<NextKeyMarker/><NextVersionIdMarker/></ListVersionsResult>",
            )
        }

        #[tokio::test]
        async fn list_object_versions_empty_next_key_marker_without_is_truncated() {
            init_dummy_tracing_subscriber();

            let response = list_object_versions_with_empty_next_key_marker();
            let http_client = ReplayHttpClient::new(vec![&response]);
            let storage = create_replay_storage(&http_client, "1").await;
            let (sender, receiver) = async_channel::unbounded();

            storage
                .list_object_versions(&sender, 1000, false)
                .await
                .unwrap();
            assert_eq!(receiver.len(), 1);
            assert_eq!(http_client.request_count(), 1);
        }

        #[tokio::test]
        async fn get_object_versions_empty_next_key_marker_without_is_truncated() {
            init_dummy_tracing_subscriber();

            let response = list_object_versions_with_empty_next_key_marker();
            let http_client = ReplayHttpClient::new(vec![&response]);
            let storage = create_replay_storage(&http_client, "1").await;

            let versions = storage.get_object_versions("key1", 1000).await.unwrap();
            assert_eq!(versions.len(), 1);
            assert_eq!(http_client.request_count(), 1);
        }
    }
}
