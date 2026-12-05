use anyhow::{Context, Result, anyhow};
use async_channel::Sender;
use async_trait::async_trait;
use aws_sdk_s3::Client;
use aws_sdk_s3::operation::copy_object::CopyObjectOutput;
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
use aws_sdk_s3::operation::upload_part::UploadPartOutput;
use aws_sdk_s3::operation::upload_part_copy::UploadPartCopyOutput;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{ChecksumMode, ObjectPart, ObjectVersion, RequestPayer, Tagging};
use aws_smithy_types::body::SdkBody;
use dyn_clone::DynClone;
use futures_util::stream::TryStreamExt;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Frame;
use leaky_bucket::RateLimiter;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use tokio::io::{AsyncRead, BufReader};
use tokio_util::io::ReaderStream;
use tracing::{error, warn};

use crate::Config;
use crate::config::ClientConfig;
use crate::storage::checksum::AdditionalChecksum;
use crate::types::async_callback::AsyncReadWithCallback;
use crate::types::error::S3syncError;
use crate::types::token::PipelineCancellationToken;
use crate::types::{
    AnnotationMap, ObjectChecksum, S3syncObject, SseCustomerKey, StoragePath, SyncStatistics,
};

pub mod additional_checksum_verify;
pub mod checksum;
pub mod e_tag_verify;
pub mod local;
pub mod s3;

#[cfg(test)]
pub(crate) mod test_helpers {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static TEMP_FILE_COUNTER: AtomicUsize = AtomicUsize::new(0);

    // Tests sharing the same file run in parallel. To make sure that no test reads a partially
    // written file, write to a unique temporary file first and then rename it into place.
    #[cfg_attr(coverage_nightly, coverage(off))]
    pub(crate) async fn create_large_file(path: &str, dir: &str, size: usize) {
        if PathBuf::from(path).try_exists().unwrap() {
            return;
        }

        tokio::fs::create_dir_all(dir).await.unwrap();

        let temp_path = format!(
            "{path}.tmp.{}.{}",
            std::process::id(),
            TEMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        let data = vec![0_u8; size];
        tokio::fs::write(&temp_path, data.as_slice()).await.unwrap();

        if let Err(e) = tokio::fs::rename(&temp_path, path).await {
            // On Windows, replacing a file that another test has opened may fail.
            // The file has already been created by another test in that case.
            let _ = tokio::fs::remove_file(&temp_path).await;
            if !PathBuf::from(path).try_exists().unwrap() {
                panic!("failed to rename {temp_path} to {path}: {e}");
            }
        }
    }
}

pub type Storage = Box<dyn StorageTrait + Send + Sync>;

pub struct StoragePair {
    pub source: Storage,
    pub target: Storage,
}

#[async_trait]
pub trait StorageFactory {
    #[allow(clippy::too_many_arguments)]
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
        object_to_list: Option<String>,
    ) -> Storage;
}

#[allow(clippy::too_many_arguments)]
#[async_trait]
pub trait StorageTrait: DynClone {
    fn is_local_storage(&self) -> bool;
    fn is_express_onezone_storage(&self) -> bool;
    async fn list_objects(
        &self,
        sender: &Sender<S3syncObject>,
        max_keys: i32,
        warn_as_error: bool,
        sync_with_delete: bool,
    ) -> Result<()>;
    async fn list_object_versions(
        &self,
        sender: &Sender<S3syncObject>,
        max_keys: i32,
        warn_as_error: bool,
    ) -> Result<()>;
    async fn list_object_annotations(
        &self,
        key: &str,
        version_id: Option<String>,
        max_annotation_results: i32,
    ) -> Result<AnnotationMap>;
    /// `if_match` is the ETag that the object must still have. If the object has been modified,
    /// a remote storage fails with `S3syncError::SourceObjectModified`.
    /// A local storage has no ETag and ignores it.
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
        if_match: Option<String>,
    ) -> Result<GetObjectOutput>;
    async fn get_object_versions(&self, key: &str, max_keys: i32) -> Result<Vec<ObjectVersion>>;
    async fn get_object_tagging(
        &self,
        key: &str,
        version_id: Option<String>,
    ) -> Result<GetObjectTaggingOutput>;
    async fn head_object(
        &self,
        key: &str,
        version_id: Option<String>,
        checksum_mode: Option<ChecksumMode>,
        range: Option<String>,
        sse_c: Option<String>,
        sse_c_key: SseCustomerKey,
        sse_c_key_md5: Option<String>,
    ) -> Result<HeadObjectOutput>;
    async fn head_object_first_part(
        &self,
        key: &str,
        version_id: Option<String>,
        checksum_mode: Option<ChecksumMode>,
        sse_c: Option<String>,
        sse_c_key: SseCustomerKey,
        sse_c_key_md5: Option<String>,
    ) -> Result<HeadObjectOutput>;

    async fn get_object_parts(
        &self,
        key: &str,
        version_id: Option<String>,
        sse_c: Option<String>,
        sse_c_key: SseCustomerKey,
        sse_c_key_md5: Option<String>,
    ) -> Result<Vec<ObjectPart>>;
    async fn get_object_parts_attributes(
        &self,
        key: &str,
        version_id: Option<String>,
        max_parts: i32,
        sse_c: Option<String>,
        sse_c_key: SseCustomerKey,
        sse_c_key_md5: Option<String>,
    ) -> Result<Vec<ObjectPart>>;
    async fn get_object_annotation(
        &self,
        key: &str,
        version_id: Option<String>,
        annotation_name: &str,
        checksum_mode: Option<ChecksumMode>,
    ) -> Result<GetObjectAnnotationOutput>;
    #[allow(clippy::too_many_arguments)]
    async fn put_object(
        &self,
        key: &str,
        source: Storage,
        source_size: u64,
        source_additional_checksum: Option<String>,
        get_object_output_first_chunk: GetObjectOutput,
        tagging: Option<String>,
        object_checksum: Option<ObjectChecksum>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        copy_source_if_match: Option<String>,
    ) -> Result<PutObjectOutput>;
    async fn put_object_tagging(
        &self,
        key: &str,
        version_id: Option<String>,
        tagging: Tagging,
    ) -> Result<PutObjectTaggingOutput>;
    async fn delete_object(
        &self,
        key: &str,
        version_id: Option<String>,
        if_match: Option<String>,
    ) -> Result<DeleteObjectOutput>;
    async fn delete_object_tagging(
        &self,
        key: &str,
        version_id: Option<String>,
    ) -> Result<DeleteObjectTaggingOutput>;
    async fn delete_object_annotation(
        &self,
        key: &str,
        target_version_id: Option<String>,
        annotation_name: &str,
    ) -> Result<DeleteObjectAnnotationOutput>;
    async fn copy_object_annotation(
        &self,
        key: &str,
        target_version_id: Option<String>,
        annotation_name: &str,
        source_annotation: GetObjectAnnotationOutput,
    ) -> Result<PutObjectAnnotationOutput>;
    async fn is_versioning_enabled(&self) -> Result<bool>;
    fn get_client(&self) -> Option<Arc<Client>>;
    fn get_stats_sender(&self) -> Sender<SyncStatistics>;
    async fn send_stats(&self, stats: SyncStatistics);
    fn get_local_path(&self) -> PathBuf;
    fn get_rate_limit_bandwidth(&self) -> Option<Arc<RateLimiter>>;
    fn generate_copy_source_key(&self, key: &str, version_id: Option<String>) -> String;
    fn set_warning(&self);
    /// The keys of the paths that the source listing with --delete did not find (a file or
    /// directory removed while listing, or a symlink whose target is not found), and skipped
    /// because --filter-exclude-regex may keep every object under them from being deleted.
    ///
    /// An empty key is the listed root, which every key is under. The delete stage fails before
    /// deleting anything if it would delete an object at or under one of them. Only a local
    /// storage records them.
    fn unlisted_keys(&self) -> Vec<String> {
        Vec::new()
    }
}

#[rustfmt::skip] // For coverage tool incorrectness
pub fn convert_to_buf_byte_stream_with_callback<R>(
    byte_stream: R,
    stats_sender: Sender<SyncStatistics>,
    rate_limit_bandwidth: Option<Arc<RateLimiter>>,
    additional_checksum: Option<Arc<AdditionalChecksum>>,
    object_checksum: Option<ObjectChecksum>,
) -> ByteStream
where
    R: AsyncRead + Send + 'static + Sync,
{
    let async_read = AsyncReadWithCallback::new(byte_stream, stats_sender, rate_limit_bandwidth, additional_checksum, object_checksum);

    let buf_reader = BufReader::new(async_read);

    let reader_stream = ReaderStream::new(buf_reader).map_ok(Frame::data);

    let stream_body = StreamBody::new(reader_stream);

    let boxed_body = BodyExt::boxed(stream_body);

    let sdk_body = SdkBody::from_body_1_x(boxed_body);

    ByteStream::new(sdk_body)
}

pub fn get_range_from_content_range(get_object_output: &GetObjectOutput) -> Option<(u64, u64)> {
    let content_range = get_object_output.content_range()?;
    let parts: Vec<&str> = content_range.split_whitespace().collect();
    if parts.len() == 2 {
        let range_parts: Vec<&str> = parts[1].split('/').collect();
        if range_parts.len() == 2 {
            let byte_range: Vec<&str> = range_parts[0].split('-').collect();
            if byte_range.len() == 2 {
                let start = byte_range[0].parse::<u64>().ok()?;
                let end = byte_range[1].parse::<u64>().ok()?;
                return Some((start, end));
            }
        }
    }

    None
}

/// Verifies that the complete length in the Content-Range of a ranged GetObject response is the
/// size of the source object that is being transferred.
///
/// The source object may be overwritten after it was listed. Then the parts of the object would be
/// taken from objects of different sizes. A retry compares the object with the same listed size,
/// so it cannot succeed: a mismatch is a `SourceObjectModified` error, and the object is synced on
/// the next run.
/// An unknown complete length (`*`) cannot be verified, so it is accepted.
pub fn verify_content_range_total_size(
    key: &str,
    get_object_output: &GetObjectOutput,
    expected_total_size: u64,
) -> Result<()> {
    let total_size = get_object_output
        .content_range()
        .and_then(|content_range| content_range.rsplit_once('/'))
        .map(|(_, total_size)| total_size.trim());
    if total_size == Some("*") {
        return Ok(());
    }

    if total_size.and_then(|total_size| total_size.parse::<u64>().ok()) == Some(expected_total_size)
    {
        return Ok(());
    }

    warn!(
        key = key,
        content_range = get_object_output.content_range(),
        expected_total_size = expected_total_size,
        "the source object size does not match the listed size. \
         the source object was modified after it was listed."
    );
    Err(anyhow!(S3syncError::SourceObjectModified))
}

/// Verifies that a ranged GetObject response is the requested range of the source object that is
/// being transferred.
///
/// The complete length is checked before the start and end: when the source object has shrunk
/// below the end of the requested range, the response is truncated to the new size, and the
/// object must be reported as modified, not as an unexpected response.
pub fn verify_ranged_get_object_output(
    key: &str,
    range: &str,
    get_object_output: &GetObjectOutput,
    expected_total_size: u64,
) -> Result<()> {
    if get_object_output.content_range().is_none() {
        error!("get_object() returned no content range. This is unexpected.");
        return Err(anyhow!(
            "get_object() returned no content range. This is unexpected. key={}.",
            key
        ));
    }

    verify_content_range_total_size(key, get_object_output, expected_total_size)?;

    let (request_start, request_end) =
        parse_range_header_string(range).context("failed to parse request range header")?;
    let (response_start, response_end) = get_range_from_content_range(get_object_output)
        .context("get_object() returned no content range")?;
    if (request_start != response_start) || (request_end != response_end) {
        return Err(anyhow!(
            "get_object() returned unexpected content range. \
            expected: {}-{}, actual: {}-{}",
            request_start,
            request_end,
            response_start,
            response_end,
        ));
    }

    Ok(())
}

pub fn verify_content_length(
    key: &str,
    get_object_output: &GetObjectOutput,
    expected_size: u64,
) -> Result<()> {
    if get_object_output.content_length() == Some(expected_size as i64) {
        return Ok(());
    }

    warn!(
        key = key,
        content_length = get_object_output.content_length(),
        expected_size = expected_size,
        "the source object size does not match the listed size. \
         the source object was modified after it was listed."
    );
    Err(anyhow!(S3syncError::SourceObjectModified))
}

pub fn convert_head_to_get_object_output(head_object_output: HeadObjectOutput) -> GetObjectOutput {
    GetObjectOutput::builder()
        .set_accept_ranges(head_object_output.accept_ranges().map(|s| s.to_string()))
        .set_body(Some(ByteStream::from(vec![])))
        .set_bucket_key_enabled(head_object_output.bucket_key_enabled())
        .set_cache_control(head_object_output.cache_control().map(|s| s.to_string()))
        .set_checksum_crc32(head_object_output.checksum_crc32().map(|s| s.to_string()))
        .set_checksum_crc32_c(head_object_output.checksum_crc32_c().map(|s| s.to_string()))
        .set_checksum_crc64_nvme(
            head_object_output
                .checksum_crc64_nvme()
                .map(|s| s.to_string()),
        )
        .set_checksum_sha1(head_object_output.checksum_sha1().map(|s| s.to_string()))
        .set_checksum_sha256(head_object_output.checksum_sha256().map(|s| s.to_string()))
        .set_checksum_md5(head_object_output.checksum_md5().map(|s| s.to_string()))
        .set_checksum_sha512(head_object_output.checksum_sha512().map(|s| s.to_string()))
        .set_checksum_xxhash128(
            head_object_output
                .checksum_xxhash128()
                .map(|s| s.to_string()),
        )
        .set_checksum_xxhash3(head_object_output.checksum_xxhash3().map(|s| s.to_string()))
        .set_checksum_xxhash64(
            head_object_output
                .checksum_xxhash64()
                .map(|s| s.to_string()),
        )
        .set_checksum_type(head_object_output.checksum_type().cloned())
        .set_content_disposition(
            head_object_output
                .content_disposition()
                .map(|s| s.to_string()),
        )
        .set_content_encoding(head_object_output.content_encoding().map(|s| s.to_string()))
        .set_content_language(head_object_output.content_language().map(|s| s.to_string()))
        .set_content_length(head_object_output.content_length())
        .set_content_range(head_object_output.content_range().map(|s| s.to_string()))
        .set_content_type(head_object_output.content_type().map(|s| s.to_string()))
        .set_delete_marker(head_object_output.delete_marker())
        .set_e_tag(head_object_output.e_tag().map(|s| s.to_string()))
        .set_expiration(head_object_output.expiration().map(|s| s.to_string()))
        .set_expires_string(head_object_output.expires_string().map(|s| s.to_string()))
        .set_last_modified(head_object_output.last_modified().cloned())
        .set_metadata(head_object_output.metadata().cloned())
        .set_missing_meta(head_object_output.missing_meta())
        .set_object_lock_legal_hold_status(
            head_object_output.object_lock_legal_hold_status().cloned(),
        )
        .set_object_lock_mode(head_object_output.object_lock_mode().cloned())
        .set_object_lock_retain_until_date(
            head_object_output.object_lock_retain_until_date().cloned(),
        )
        .set_parts_count(head_object_output.parts_count())
        .set_replication_status(head_object_output.replication_status().cloned())
        .set_request_charged(head_object_output.request_charged().cloned())
        .set_restore(head_object_output.restore().map(|s| s.to_string()))
        .set_server_side_encryption(head_object_output.server_side_encryption().cloned())
        .set_sse_customer_algorithm(
            head_object_output
                .sse_customer_algorithm()
                .map(|s| s.to_string()),
        )
        .set_sse_customer_key_md5(
            head_object_output
                .sse_customer_key_md5()
                .map(|s| s.to_string()),
        )
        .set_ssekms_key_id(head_object_output.ssekms_key_id().map(|s| s.to_string()))
        .set_storage_class(head_object_output.storage_class().cloned())
        .set_tag_count(head_object_output.tag_count())
        .set_version_id(head_object_output.version_id().map(|s| s.to_string()))
        .set_website_redirect_location(
            head_object_output
                .website_redirect_location()
                .map(|s| s.to_string()),
        )
        .build()
}

pub fn convert_copy_to_put_object_output(
    copy_object_output: CopyObjectOutput,
    size: i64,
) -> PutObjectOutput {
    PutObjectOutput::builder()
        .set_bucket_key_enabled(copy_object_output.bucket_key_enabled())
        .set_checksum_crc32(
            copy_object_output
                .copy_object_result()
                .unwrap()
                .checksum_crc32()
                .map(|s| s.to_string()),
        )
        .set_checksum_crc32_c(
            copy_object_output
                .copy_object_result()
                .unwrap()
                .checksum_crc32_c()
                .map(|s| s.to_string()),
        )
        .set_checksum_crc64_nvme(
            copy_object_output
                .copy_object_result()
                .unwrap()
                .checksum_crc64_nvme()
                .map(|s| s.to_string()),
        )
        .set_checksum_sha1(
            copy_object_output
                .copy_object_result()
                .unwrap()
                .checksum_sha1()
                .map(|s| s.to_string()),
        )
        .set_checksum_sha256(
            copy_object_output
                .copy_object_result()
                .unwrap()
                .checksum_sha256()
                .map(|s| s.to_string()),
        )
        .set_checksum_md5(
            copy_object_output
                .copy_object_result()
                .unwrap()
                .checksum_md5()
                .map(|s| s.to_string()),
        )
        .set_checksum_sha512(
            copy_object_output
                .copy_object_result()
                .unwrap()
                .checksum_sha512()
                .map(|s| s.to_string()),
        )
        .set_checksum_xxhash128(
            copy_object_output
                .copy_object_result()
                .unwrap()
                .checksum_xxhash128()
                .map(|s| s.to_string()),
        )
        .set_checksum_xxhash3(
            copy_object_output
                .copy_object_result()
                .unwrap()
                .checksum_xxhash3()
                .map(|s| s.to_string()),
        )
        .set_checksum_xxhash64(
            copy_object_output
                .copy_object_result()
                .unwrap()
                .checksum_xxhash64()
                .map(|s| s.to_string()),
        )
        .set_checksum_type(
            copy_object_output
                .copy_object_result()
                .unwrap()
                .checksum_type()
                .cloned(),
        )
        .set_e_tag(
            copy_object_output
                .copy_object_result()
                .unwrap()
                .e_tag()
                .map(|s| s.to_string()),
        )
        .set_expiration(
            copy_object_output
                .clone()
                .expiration()
                .map(|s| s.to_string()),
        )
        .set_request_charged(copy_object_output.request_charged().cloned())
        .set_server_side_encryption(copy_object_output.server_side_encryption().cloned())
        .set_size(Some(size))
        .set_sse_customer_algorithm(
            copy_object_output
                .sse_customer_algorithm()
                .map(|s| s.to_string()),
        )
        .set_sse_customer_key_md5(
            copy_object_output
                .sse_customer_key_md5()
                .map(|s| s.to_string()),
        )
        .set_ssekms_encryption_context(
            copy_object_output
                .ssekms_encryption_context()
                .map(|s| s.to_string()),
        )
        .set_ssekms_key_id(copy_object_output.ssekms_key_id().map(|s| s.to_string()))
        .set_version_id(copy_object_output.version_id().map(|s| s.to_string()))
        .build()
}

pub fn convert_copy_to_upload_part_output(
    upload_part_copy_output: UploadPartCopyOutput,
) -> UploadPartOutput {
    UploadPartOutput::builder()
        .set_server_side_encryption(upload_part_copy_output.server_side_encryption().cloned())
        .set_e_tag(
            upload_part_copy_output
                .copy_part_result()
                .unwrap()
                .e_tag()
                .map(|s| s.to_string()),
        )
        .set_checksum_crc32(
            upload_part_copy_output
                .copy_part_result()
                .unwrap()
                .checksum_crc32()
                .map(|s| s.to_string()),
        )
        .set_checksum_crc32_c(
            upload_part_copy_output
                .copy_part_result()
                .unwrap()
                .checksum_crc32_c()
                .map(|s| s.to_string()),
        )
        .set_checksum_crc64_nvme(
            upload_part_copy_output
                .copy_part_result()
                .unwrap()
                .checksum_crc64_nvme()
                .map(|s| s.to_string()),
        )
        .set_checksum_sha1(
            upload_part_copy_output
                .copy_part_result()
                .unwrap()
                .checksum_sha1()
                .map(|s| s.to_string()),
        )
        .set_checksum_sha256(
            upload_part_copy_output
                .copy_part_result()
                .unwrap()
                .checksum_sha256()
                .map(|s| s.to_string()),
        )
        .set_checksum_md5(
            upload_part_copy_output
                .copy_part_result()
                .unwrap()
                .checksum_md5()
                .map(|s| s.to_string()),
        )
        .set_checksum_sha512(
            upload_part_copy_output
                .copy_part_result()
                .unwrap()
                .checksum_sha512()
                .map(|s| s.to_string()),
        )
        .set_checksum_xxhash128(
            upload_part_copy_output
                .copy_part_result()
                .unwrap()
                .checksum_xxhash128()
                .map(|s| s.to_string()),
        )
        .set_checksum_xxhash3(
            upload_part_copy_output
                .copy_part_result()
                .unwrap()
                .checksum_xxhash3()
                .map(|s| s.to_string()),
        )
        .set_checksum_xxhash64(
            upload_part_copy_output
                .copy_part_result()
                .unwrap()
                .checksum_xxhash64()
                .map(|s| s.to_string()),
        )
        .set_sse_customer_algorithm(
            upload_part_copy_output
                .sse_customer_algorithm()
                .map(|s| s.to_string()),
        )
        .set_sse_customer_key_md5(
            upload_part_copy_output
                .sse_customer_key_md5()
                .map(|s| s.to_string()),
        )
        .set_ssekms_key_id(
            upload_part_copy_output
                .ssekms_key_id()
                .map(|s| s.to_string()),
        )
        .set_bucket_key_enabled(upload_part_copy_output.bucket_key_enabled())
        .set_request_charged(upload_part_copy_output.request_charged().cloned())
        .build()
}

#[derive(Clone)]
pub struct FileRange {
    pub offset: u64,
    pub size: u64,
}

pub fn parse_range_header(range_header: &str) -> Result<FileRange> {
    if !range_header.starts_with("bytes=") {
        return Err(anyhow!(
            "Range header must start with 'bytes=': {}",
            range_header
        ));
    }

    let range = range_header.trim_start_matches("bytes=");
    let parts: Vec<_> = range.split('-').collect();
    if parts.len() != 2 {
        return Err(anyhow!("Invalid range format: {}", range));
    }

    let offset = parts[0].parse::<u64>()?;
    let size = if parts[1].is_empty() {
        return Err(anyhow!("Invalid range format: {}", range));
    } else {
        let end = parts[1].parse::<u64>()?;
        if end < offset {
            return Err(anyhow!("End of range cannot be less than start: {}", range));
        }
        end - offset + 1
    };

    Ok(FileRange { offset, size })
}

pub fn parse_range_header_string(range: &str) -> Option<(u64, u64)> {
    let parts: Vec<&str> = range.trim_start_matches("bytes=").split('-').collect();
    if parts.len() == 2 {
        let start = parts[0].parse::<u64>().ok()?;
        let end = parts[1].parse::<u64>().ok()?;
        return Some((start, end));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::EnvFilter;

    #[test]
    fn get_range_from_content_range_test() {
        init_dummy_tracing_subscriber();

        let get_object_output = GetObjectOutput::builder()
            .set_content_length(Some(67589))
            .content_range("bytes 0-1000/67589")
            .build();
        let (start, end) = get_range_from_content_range(&get_object_output).unwrap();
        assert_eq!(start, 0);
        assert_eq!(end, 1000);

        let get_object_output = GetObjectOutput::builder()
            .set_content_length(Some(67589))
            .content_range("bytes 0-0/67589")
            .build();
        let (start, end) = get_range_from_content_range(&get_object_output).unwrap();
        assert_eq!(start, 0);
        assert_eq!(end, 0);

        let get_object_output = GetObjectOutput::builder()
            .set_content_length(Some(67589))
            .content_range("bytes 500-999/67589")
            .build();
        let (start, end) = get_range_from_content_range(&get_object_output).unwrap();
        assert_eq!(start, 500);
        assert_eq!(end, 999);

        let get_object_output = GetObjectOutput::builder()
            .set_content_length(Some(67589))
            .content_range("bytes 500-999/*")
            .build();
        let (start, end) = get_range_from_content_range(&get_object_output).unwrap();
        assert_eq!(start, 500);
        assert_eq!(end, 999);
    }

    #[test]
    fn get_range_from_content_range_error_test() {
        init_dummy_tracing_subscriber();

        let get_object_output = GetObjectOutput::builder()
            .set_content_length(Some(67589))
            .content_range("0-1000/67589")
            .build();
        assert_eq!(get_range_from_content_range(&get_object_output), None);

        let get_object_output = GetObjectOutput::builder()
            .set_content_length(Some(67589))
            .content_range("bytes 0-1000")
            .build();
        assert_eq!(get_range_from_content_range(&get_object_output), None);

        let get_object_output = GetObjectOutput::builder()
            .set_content_length(Some(67589))
            .content_range("bytes 0-/67589")
            .build();
        assert_eq!(get_range_from_content_range(&get_object_output), None);

        let get_object_output = GetObjectOutput::builder()
            .set_content_length(Some(67589))
            .content_range("bytes -1000/67589")
            .build();
        assert_eq!(get_range_from_content_range(&get_object_output), None);

        let get_object_output = GetObjectOutput::builder()
            .set_content_length(Some(67589))
            .content_range("bytes a-1000/67589")
            .build();
        assert_eq!(get_range_from_content_range(&get_object_output), None);

        let get_object_output = GetObjectOutput::builder()
            .set_content_length(Some(67589))
            .content_range("bytes 0-a/67589")
            .build();
        assert_eq!(get_range_from_content_range(&get_object_output), None);
    }

    #[test]
    fn verify_content_range_total_size_test() {
        init_dummy_tracing_subscriber();

        let get_object_output = GetObjectOutput::builder()
            .content_range("bytes 0-1000/67589")
            .build();
        assert!(verify_content_range_total_size("key", &get_object_output, 67589).is_ok());

        // An unknown complete length cannot be verified.
        let get_object_output = GetObjectOutput::builder()
            .content_range("bytes 0-1000/*")
            .build();
        assert!(verify_content_range_total_size("key", &get_object_output, 67589).is_ok());
    }

    #[test]
    fn verify_ranged_get_object_output_test() {
        init_dummy_tracing_subscriber();

        let get_object_output = GetObjectOutput::builder()
            .content_range("bytes 0-1000/67589")
            .build();
        verify_ranged_get_object_output("key", "bytes=0-1000", &get_object_output, 67589).unwrap();

        // An unknown complete length cannot be verified, but the range is still checked.
        let get_object_output = GetObjectOutput::builder()
            .content_range("bytes 0-1000/*")
            .build();
        verify_ranged_get_object_output("key", "bytes=0-1000", &get_object_output, 67589).unwrap();
        let e = verify_ranged_get_object_output("key", "bytes=0-2000", &get_object_output, 67589)
            .unwrap_err();
        assert!(e.downcast_ref::<S3syncError>().is_none(), "{e:?}");
    }

    #[test]
    fn verify_ranged_get_object_output_shrunk_source_is_source_object_modified() {
        init_dummy_tracing_subscriber();

        // The source object was listed with 10 MiB, but has been overwritten with 3 MiB: the
        // response to the first chunk request is truncated to the new size.
        let get_object_output = GetObjectOutput::builder()
            .content_range("bytes 0-3145727/3145728")
            .build();
        let e = verify_ranged_get_object_output(
            "key",
            "bytes=0-5242879",
            &get_object_output,
            10 * 1024 * 1024,
        )
        .unwrap_err();
        assert_eq!(
            e.downcast_ref::<S3syncError>(),
            Some(&S3syncError::SourceObjectModified),
            "{e:?}"
        );
    }

    #[test]
    fn verify_ranged_get_object_output_unexpected_response_is_not_source_object_modified() {
        init_dummy_tracing_subscriber();

        // The complete length is the listed size, but the range is not the requested one.
        let get_object_output = GetObjectOutput::builder()
            .content_range("bytes 0-999/67589")
            .build();
        let e = verify_ranged_get_object_output("key", "bytes=0-1000", &get_object_output, 67589)
            .unwrap_err();
        assert!(e.downcast_ref::<S3syncError>().is_none(), "{e:?}");

        // No Content-Range at all is an unexpected response.
        let get_object_output = GetObjectOutput::builder().build();
        let e = verify_ranged_get_object_output("key", "bytes=0-1000", &get_object_output, 67589)
            .unwrap_err();
        assert!(e.downcast_ref::<S3syncError>().is_none(), "{e:?}");
    }

    #[test]
    fn verify_content_length_test() {
        init_dummy_tracing_subscriber();

        for (content_length, expected_size) in [(6, 6), (0, 0)] {
            let get_object_output = GetObjectOutput::builder()
                .content_length(content_length)
                .build();
            verify_content_length("key", &get_object_output, expected_size).unwrap();
        }

        for get_object_output in [
            GetObjectOutput::builder().content_length(7).build(),
            GetObjectOutput::builder().content_length(5).build(),
            GetObjectOutput::builder().build(),
        ] {
            let e = verify_content_length("key", &get_object_output, 6).unwrap_err();
            assert_eq!(
                *e.downcast_ref::<S3syncError>().unwrap(),
                S3syncError::SourceObjectModified
            );
        }
    }

    #[test]
    fn verify_content_range_total_size_mismatch_is_source_object_modified() {
        init_dummy_tracing_subscriber();

        for content_range in [
            "bytes 0-1000/67590",
            "bytes 0-1000/67588",
            "bytes 0-1000/",
            "bytes 0-1000/abc",
            "bytes 0-1000",
        ] {
            let get_object_output = GetObjectOutput::builder()
                .content_range(content_range)
                .build();
            let e = verify_content_range_total_size("key", &get_object_output, 67589).unwrap_err();
            assert_eq!(
                *e.downcast_ref::<S3syncError>().unwrap(),
                S3syncError::SourceObjectModified,
                "content_range = {content_range}"
            );
        }

        let get_object_output = GetObjectOutput::builder().build();
        let e = verify_content_range_total_size("key", &get_object_output, 67589).unwrap_err();
        assert_eq!(
            *e.downcast_ref::<S3syncError>().unwrap(),
            S3syncError::SourceObjectModified
        );
    }

    #[test]
    fn test_parse_range_header() {
        let range = parse_range_header("bytes=55-120").unwrap();
        assert_eq!(range.offset, 55);
        assert_eq!(range.size, 66);

        assert!(parse_range_header("bytes=65-65").is_ok());
    }

    #[test]
    fn test_parse_range_header_error() {
        assert!(parse_range_header("0-55").is_err());
        assert!(parse_range_header("bytes=0-").is_err());
        assert!(parse_range_header("bytes=-55").is_err());
        assert!(parse_range_header("bytes=60-55").is_err());
        assert!(parse_range_header("bytes=65-64").is_err());
    }

    #[test]
    fn test_parse_range_header_string() {
        let (start, end) = parse_range_header_string("bytes=55-120").unwrap();
        assert_eq!(start, 55);
        assert_eq!(end, 120);

        assert!(parse_range_header("bytes=65-65").is_ok());
    }

    #[test]
    fn test_parse_range_header_string_error() {
        assert!(parse_range_header_string("bytes=0-").is_none());
        assert!(parse_range_header_string("bytes=-55").is_none());
    }

    #[test]
    fn get_range_from_content_range_without_hyphen_test() {
        init_dummy_tracing_subscriber();

        // The byte range part has no '-', so the length of the split result is not 2.
        let get_object_output = GetObjectOutput::builder()
            .set_content_length(Some(6))
            .content_range("bytes 04/6")
            .build();
        assert_eq!(get_range_from_content_range(&get_object_output), None);
    }

    #[test]
    fn test_parse_range_header_invalid_format_error() {
        init_dummy_tracing_subscriber();

        let result = parse_range_header("bytes=0");
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .starts_with("Invalid range format")
        );

        let result = parse_range_header("bytes=0-1-2");
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .starts_with("Invalid range format")
        );
    }

    // Every checksum field has a distinct value, so copying from a wrong field is detected.
    #[test]
    fn convert_head_to_get_object_output_checksums_test() {
        init_dummy_tracing_subscriber();

        let head_object_output = HeadObjectOutput::builder()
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
            .checksum_type(aws_sdk_s3::types::ChecksumType::FullObject)
            .build();

        let output = convert_head_to_get_object_output(head_object_output);

        assert_eq!(output.checksum_crc32(), Some("crc32"));
        assert_eq!(output.checksum_crc32_c(), Some("crc32c"));
        assert_eq!(output.checksum_crc64_nvme(), Some("crc64nvme"));
        assert_eq!(output.checksum_sha1(), Some("sha1"));
        assert_eq!(output.checksum_sha256(), Some("sha256"));
        assert_eq!(output.checksum_sha512(), Some("sha512"));
        assert_eq!(output.checksum_md5(), Some("md5"));
        assert_eq!(output.checksum_xxhash128(), Some("xxhash128"));
        assert_eq!(output.checksum_xxhash3(), Some("xxhash3"));
        assert_eq!(output.checksum_xxhash64(), Some("xxhash64"));
        assert_eq!(
            output.checksum_type(),
            Some(&aws_sdk_s3::types::ChecksumType::FullObject)
        );
    }

    #[test]
    fn convert_copy_to_put_object_output_checksums_test() {
        init_dummy_tracing_subscriber();

        let copy_object_output = CopyObjectOutput::builder()
            .copy_object_result(
                aws_sdk_s3::types::CopyObjectResult::builder()
                    .e_tag("etag")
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
                    .checksum_type(aws_sdk_s3::types::ChecksumType::Composite)
                    .build(),
            )
            .expiration("expiry-date=\"Fri, 23 Dec 2012 00:00:00 GMT\"")
            .sse_customer_algorithm("AES256")
            .sse_customer_key_md5("key_md5")
            .ssekms_encryption_context("context")
            .ssekms_key_id("kms_key")
            .version_id("version1")
            .build();

        let output = convert_copy_to_put_object_output(copy_object_output, 1234);

        assert_eq!(output.e_tag(), Some("etag"));
        assert_eq!(output.size(), Some(1234));
        assert_eq!(
            output.expiration(),
            Some("expiry-date=\"Fri, 23 Dec 2012 00:00:00 GMT\"")
        );
        assert_eq!(output.sse_customer_algorithm(), Some("AES256"));
        assert_eq!(output.sse_customer_key_md5(), Some("key_md5"));
        assert_eq!(output.ssekms_encryption_context(), Some("context"));
        assert_eq!(output.ssekms_key_id(), Some("kms_key"));
        assert_eq!(output.version_id(), Some("version1"));
        assert_eq!(output.checksum_crc32(), Some("crc32"));
        assert_eq!(output.checksum_crc32_c(), Some("crc32c"));
        assert_eq!(output.checksum_crc64_nvme(), Some("crc64nvme"));
        assert_eq!(output.checksum_sha1(), Some("sha1"));
        assert_eq!(output.checksum_sha256(), Some("sha256"));
        assert_eq!(output.checksum_sha512(), Some("sha512"));
        assert_eq!(output.checksum_md5(), Some("md5"));
        assert_eq!(output.checksum_xxhash128(), Some("xxhash128"));
        assert_eq!(output.checksum_xxhash3(), Some("xxhash3"));
        assert_eq!(output.checksum_xxhash64(), Some("xxhash64"));
        assert_eq!(
            output.checksum_type(),
            Some(&aws_sdk_s3::types::ChecksumType::Composite)
        );
    }

    #[test]
    fn convert_copy_to_upload_part_output_checksums_test() {
        init_dummy_tracing_subscriber();

        let upload_part_copy_output = UploadPartCopyOutput::builder()
            .copy_part_result(
                aws_sdk_s3::types::CopyPartResult::builder()
                    .e_tag("etag")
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
                    .build(),
            )
            .build();

        let output = convert_copy_to_upload_part_output(upload_part_copy_output);

        assert_eq!(output.e_tag(), Some("etag"));
        assert_eq!(output.checksum_crc32(), Some("crc32"));
        assert_eq!(output.checksum_crc32_c(), Some("crc32c"));
        assert_eq!(output.checksum_crc64_nvme(), Some("crc64nvme"));
        assert_eq!(output.checksum_sha1(), Some("sha1"));
        assert_eq!(output.checksum_sha256(), Some("sha256"));
        assert_eq!(output.checksum_sha512(), Some("sha512"));
        assert_eq!(output.checksum_md5(), Some("md5"));
        assert_eq!(output.checksum_xxhash128(), Some("xxhash128"));
        assert_eq!(output.checksum_xxhash3(), Some("xxhash3"));
        assert_eq!(output.checksum_xxhash64(), Some("xxhash64"));
    }

    #[test]
    fn test_parse_range_header_string_without_hyphen() {
        init_dummy_tracing_subscriber();

        assert!(parse_range_header_string("bytes=0").is_none());
        assert!(parse_range_header_string("bytes=0-1-2").is_none());
    }

    #[tokio::test]
    async fn create_large_file_test_helper() {
        init_dummy_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("large_data");
        let path = dir.join("1KiB.dat");
        let path_str = path.to_str().unwrap();
        let dir_str = dir.to_str().unwrap();

        // The first call creates the file.
        test_helpers::create_large_file(path_str, dir_str, 1024).await;
        assert_eq!(tokio::fs::metadata(&path).await.unwrap().len(), 1024);

        // The second call returns early because the file already exists.
        test_helpers::create_large_file(path_str, dir_str, 2048).await;
        assert_eq!(tokio::fs::metadata(&path).await.unwrap().len(), 1024);
    }

    // Tests share large files and run in parallel, so a caller must never see a partially written file.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn create_large_file_test_helper_concurrent() {
        init_dummy_tracing_subscriber();

        const SIZE: usize = 16 * 1024 * 1024;

        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("large_data");
        let path = dir.join("16MiB.dat");

        let mut handles = Vec::new();
        for _ in 0..16 {
            let path = path.to_str().unwrap().to_string();
            let dir = dir.to_str().unwrap().to_string();
            handles.push(tokio::spawn(async move {
                test_helpers::create_large_file(&path, &dir, SIZE).await;
                tokio::fs::metadata(&path).await.unwrap().len()
            }));
        }

        for handle in handles {
            assert_eq!(handle.await.unwrap(), SIZE as u64);
        }

        // No temporary files are left behind.
        let mut entries = tokio::fs::read_dir(&dir).await.unwrap();
        let mut count = 0;
        while entries.next_entry().await.unwrap().is_some() {
            count += 1;
        }
        assert_eq!(count, 1);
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
