use std::path::Path;

use crate::types::error::{S3syncError, is_cancelled_error};
use crate::types::token::PipelineCancellationToken;
use anyhow::{Result, anyhow};
use aws_sdk_s3::types::ServerSideEncryption;
use tokio::fs::File;
use tokio::io::AsyncReadExt;
use tokio::time::Instant;
use tracing::debug;

const UNKNOWN_E_TAG_VALUE: &str = "UNKNOWN";
pub(crate) const HASH_BUFFER_SIZE: usize = 8 * 1024 * 1024;

/// The result of reading one part of a file to be hashed.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReadPartResult {
    Completed,
    /// The file ended before the end of the part.
    UnexpectedEof,
    Cancelled,
}

/// Returns a buffer to hash parts of up to `max_part_size` bytes with `read_part()`.
///
/// A part (or a whole object, e.g. with a full object checksum) can be many gigabytes, so it is
/// never read into memory at once: the buffer holds at most `HASH_BUFFER_SIZE` bytes.
pub(crate) fn part_read_buffer(max_part_size: u64) -> Vec<u8> {
    vec![0u8; max_part_size.clamp(1, HASH_BUFFER_SIZE as u64) as usize]
}

pub(crate) fn max_part_size(object_parts: &[i64]) -> u64 {
    object_parts
        .iter()
        .copied()
        .max()
        .unwrap_or_default()
        .max(0) as u64
}

/// Reads exactly `part_size` bytes from `file`, and passes them to `consume` piece by piece.
///
/// An empty part is passed to `consume` once, as an empty piece. A non-empty part cannot be read
/// through an empty buffer, so it is an `InvalidInput` error.
pub(crate) async fn read_part<F>(
    file: &mut File,
    part_size: u64,
    buffer: &mut [u8],
    cancellation_token: &PipelineCancellationToken,
    mut consume: F,
) -> std::io::Result<ReadPartResult>
where
    F: FnMut(&[u8]),
{
    if buffer.is_empty() && 0 < part_size {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "the buffer to read a part is empty",
        ));
    }

    if part_size == 0 {
        // A checksum may record a part only once it has been updated (e.g. CRC32C), so an empty
        // part of a multipart object would otherwise be left out of the composite checksum.
        consume(&[]);
    }

    let mut remaining_bytes = part_size;
    while 0 < remaining_bytes {
        let read_size = remaining_bytes.min(buffer.len() as u64) as usize;
        if let Err(e) = file.read_exact(&mut buffer[..read_size]).await {
            return if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Ok(ReadPartResult::UnexpectedEof)
            } else {
                Err(e)
            };
        }
        consume(&buffer[..read_size]);
        remaining_bytes -= read_size as u64;

        if cancellation_token.is_cancelled() {
            return Ok(ReadPartResult::Cancelled);
        }
    }

    if cancellation_token.is_cancelled() {
        return Ok(ReadPartResult::Cancelled);
    }

    Ok(ReadPartResult::Completed)
}

/// Like `read_part()`, but a file that ends before the end of the part is an error.
pub(crate) async fn read_part_strictly<F>(
    file: &mut File,
    part_size: u64,
    buffer: &mut [u8],
    cancellation_token: &PipelineCancellationToken,
    consume: F,
) -> Result<()>
where
    F: FnMut(&[u8]),
{
    match read_part(file, part_size, buffer, cancellation_token, consume).await? {
        ReadPartResult::Completed => Ok(()),
        ReadPartResult::UnexpectedEof => {
            Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into())
        }
        ReadPartResult::Cancelled => Err(anyhow!(S3syncError::Cancelled)),
    }
}

/// Writes `message` to the debug log if hashing `path` failed because it was cancelled.
pub(crate) fn debug_if_cancelled(error: &anyhow::Error, path: &Path, message: &str) {
    if is_cancelled_error(error) {
        debug!(path = path.to_str(), "{message}");
    }
}

pub fn verify_e_tag(
    verify_multipart_upload: bool,
    source_sse_c: &Option<String>,
    target_sse_c: &Option<String>,
    source_sse: &Option<ServerSideEncryption>,
    source_e_tag: &Option<String>,
    target_sse: &Option<ServerSideEncryption>,
    target_e_tag: &Option<String>,
) -> Option<bool> {
    if source_sse_c.is_some() || target_sse_c.is_some() {
        return None;
    }

    if !is_verification_supported_sse(source_sse) || !is_verification_supported_sse(target_sse) {
        return None;
    }

    if source_e_tag.is_none() || target_e_tag.is_none() {
        return None;
    }

    let source_normalized_e_tag = normalize_e_tag(source_e_tag);
    let target_normalized_e_tag = normalize_e_tag(target_e_tag);

    if verify_multipart_upload {
        return Some(source_normalized_e_tag == target_normalized_e_tag);
    }

    if is_multipart_upload_e_tag(&source_normalized_e_tag)
        || is_multipart_upload_e_tag(&target_normalized_e_tag)
    {
        return None;
    }

    Some(source_normalized_e_tag == target_normalized_e_tag)
}

pub fn is_multipart_upload_e_tag(e_tag: &Option<String>) -> bool {
    if e_tag.is_none() {
        return false;
    }

    let find_result = e_tag.as_ref().unwrap().find('-');
    find_result.is_some()
}

pub fn generate_e_tag_hash(concatnated_md5_hash: &[u8], parts_count: i64) -> String {
    if parts_count == 0 {
        format!("{:?}", hex::encode(concatnated_md5_hash))
    } else {
        format!(
            "\"{:?}-{}\"",
            md5::compute(concatnated_md5_hash),
            parts_count
        )
    }
}

pub async fn generate_e_tag_hash_from_path(
    path: &Path,
    multipart_chunksize: usize,
    multipart_threshold: usize,
    cancellation_token: PipelineCancellationToken,
) -> Result<String> {
    debug!(
        path = path.to_str(),
        "generate_e_tag_hash_from_path() start. It will take a time if the file is large."
    );

    let etag_generate_start_time = Instant::now();

    let mut file = File::open(path).await?;

    let mut remaining_bytes = file.metadata().await?.len();

    if remaining_bytes < multipart_threshold as u64 {
        let mut buffer = part_read_buffer(remaining_bytes);
        let mut md5_context = md5::Context::new();
        read_part_strictly(
            &mut file,
            remaining_bytes,
            &mut buffer,
            &cancellation_token,
            |data| md5_context.consume(data),
        )
        .await
        .inspect_err(|e| {
            debug_if_cancelled(e, path, "generate_e_tag_hash_from_path() cancelled")
        })?;

        let final_etag = Ok(generate_e_tag_hash(md5_context.finalize().as_slice(), 0));
        debug!(
            path = path.to_str().unwrap(),
            duration_ms = etag_generate_start_time.elapsed().as_millis(),
            "generate_e_tag_hash_from_path() end."
        );
        return final_etag;
    }

    let mut parts_count = 0;
    let mut concatnated_md5_hash = Vec::new();
    // No part is larger than the chunk size.
    let mut buffer = part_read_buffer(remaining_bytes.min(multipart_chunksize as u64));
    while 0 < remaining_bytes {
        let real_chunksize: usize = if remaining_bytes < multipart_chunksize as u64 {
            remaining_bytes as usize
        } else {
            multipart_chunksize
        };

        let mut md5_context = md5::Context::new();
        read_part_strictly(
            &mut file,
            real_chunksize as u64,
            &mut buffer,
            &cancellation_token,
            |data| md5_context.consume(data),
        )
        .await
        .inspect_err(|e| {
            debug_if_cancelled(e, path, "generate_e_tag_hash_from_path() cancelled")
        })?;

        concatnated_md5_hash.extend_from_slice(md5_context.finalize().as_slice());
        remaining_bytes -= real_chunksize as u64;
        parts_count += 1;
    }

    let hash = Ok(generate_e_tag_hash(&concatnated_md5_hash, parts_count));
    debug!(
        path = path.to_str().unwrap(),
        duration_ms = etag_generate_start_time.elapsed().as_millis(),
        "generate_e_tag_hash_from_path() end."
    );

    hash
}

pub async fn generate_e_tag_hash_from_path_with_auto_chunksize(
    path: &Path,
    object_parts: Vec<i64>,
    cancellation_token: PipelineCancellationToken,
) -> Result<String> {
    debug!(
        path = path.to_str(),
        "generate_e_tag_hash_from_path_with_auto_chunksize() start. It will take a time if the file is large."
    );

    if object_parts.is_empty() {
        panic!("object_parts is empty");
    }

    let etag_generate_start_time = Instant::now();

    let mut file = File::open(path).await?;
    let file_size = file.metadata().await?.len();

    let mut parts_count = 0;
    let mut read_bytes: u64 = 0;
    let mut concatnated_md5_hash = Vec::new();
    let mut buffer = part_read_buffer(max_part_size(&object_parts));
    for chunksize in object_parts {
        let mut md5_context = md5::Context::new();
        let read_result = read_part(
            &mut file,
            chunksize as u64,
            &mut buffer,
            &cancellation_token,
            |data| md5_context.consume(data),
        )
        .await;
        match read_result {
            Err(e) => return Err(anyhow!("Failed to read: {:?}", e)),
            Ok(ReadPartResult::UnexpectedEof) => return Ok(UNKNOWN_E_TAG_VALUE.to_string()),
            Ok(ReadPartResult::Cancelled) => {
                debug!(
                    path = path.to_str().unwrap(),
                    "generate_e_tag_hash_from_path_with_auto_chunksize() cancelled."
                );
                return Err(anyhow!(S3syncError::Cancelled));
            }
            Ok(ReadPartResult::Completed) => {}
        }
        read_bytes += chunksize as u64;

        concatnated_md5_hash.extend_from_slice(md5_context.finalize().as_slice());
        parts_count += 1;
    }

    if read_bytes != file_size {
        return Ok(UNKNOWN_E_TAG_VALUE.to_string());
    }

    let hash = Ok(generate_e_tag_hash(&concatnated_md5_hash, parts_count));
    debug!(
        path = path.to_str().unwrap(),
        duration_ms = etag_generate_start_time.elapsed().as_millis(),
        "generate_e_tag_hash_from_path_with_auto_chunksize() end."
    );

    hash
}

/// Generates the ETag of a single-part object from a local file: the MD5 digest of the whole file.
///
/// The file is digested through a fixed-size buffer, so the memory usage does not depend on the file size.
async fn generate_whole_file_e_tag_hash_from_path(
    path: &Path,
    cancellation_token: PipelineCancellationToken,
) -> Result<String> {
    debug!(
        path = path.to_str(),
        "generate_whole_file_e_tag_hash_from_path() start. It will take a time if the file is large."
    );

    let etag_generate_start_time = Instant::now();

    let mut file = File::open(path).await?;
    let mut buffer = vec![0u8; HASH_BUFFER_SIZE];
    let mut md5_context = md5::Context::new();
    loop {
        let read_size = file.read(buffer.as_mut_slice()).await?;
        if read_size == 0 {
            break;
        }
        md5_context.consume(&buffer[..read_size]);

        if cancellation_token.is_cancelled() {
            debug!(
                path = path.to_str(),
                "generate_whole_file_e_tag_hash_from_path() cancelled"
            );
            return Err(anyhow!(S3syncError::Cancelled));
        }
    }

    let hash = generate_e_tag_hash(md5_context.finalize().as_slice(), 0);
    debug!(
        path = path.to_str(),
        duration_ms = etag_generate_start_time.elapsed().as_millis(),
        "generate_whole_file_e_tag_hash_from_path() end."
    );

    Ok(hash)
}

/// Generates the ETag of a local file for comparison with an S3 object when `--auto-chunksize` is enabled.
///
/// `object_parts` are the part sizes of the S3 object. If it is empty, the S3 object has no parts
/// information, so the S3 ETag decides how the local file is hashed.
pub async fn generate_e_tag_hash_from_path_for_check(
    path: &Path,
    s3_e_tag: &Option<String>,
    object_parts: Vec<i64>,
    multipart_chunksize: usize,
    multipart_threshold: usize,
    cancellation_token: PipelineCancellationToken,
) -> Result<String> {
    if !object_parts.is_empty() {
        return generate_e_tag_hash_from_path_with_auto_chunksize(
            path,
            object_parts,
            cancellation_token,
        )
        .await;
    }

    if !is_multipart_upload_e_tag(s3_e_tag) {
        // The S3 object is a single-part object, and its ETag is the MD5 digest of the whole object
        // regardless of the size. So we need to calculate the ETag from the whole file.
        return generate_whole_file_e_tag_hash_from_path(path, cancellation_token).await;
    }

    // The S3 object is a multipart upload, but the parts information is not available.
    generate_e_tag_hash_from_path(
        path,
        multipart_chunksize,
        multipart_threshold,
        cancellation_token,
    )
    .await
}

pub fn normalize_e_tag(e_tag: &Option<String>) -> Option<String> {
    if e_tag.is_none() {
        return e_tag.clone();
    }

    Some(e_tag.as_ref().unwrap().replace('\"', ""))
}
fn is_verification_supported_sse(sse: &Option<ServerSideEncryption>) -> bool {
    if sse.is_none() {
        return true;
    }

    ServerSideEncryption::Aes256 == *sse.as_ref().unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::test_helpers::create_large_file;
    use crate::types::token::create_pipeline_cancellation_token;
    use std::path::PathBuf;
    use tracing_subscriber::EnvFilter;

    pub const LARGE_FILE_PATH: &str = "./playground/large_data/50MiB";
    pub const LARGE_FILE_DIR: &str = "./playground/large_data/";
    pub const LARGE_FILE_SIZE: usize = 50 * 1024 * 1024;
    pub const LARGE_FILE_S3_MULTIPART_ETAG: &str = "\"73d8a713f6f80a5e82a0ea8c92f0cab1-7\"";
    pub const LARGE_FILE_S3_CHUNK_5MB_ETAG: &str = "\"264bd8c2d8d9f3350ef680af6ddc51f2-10\"";
    pub const LARGE_FILE_MD5_DIGEST: &str = "\"25e317773f308e446cc84c503a6d1f85\"";
    pub const LARGE_FILE_S3_AUTO_CHUNKSIZE_ETAG: &str = "\"e84d1a5ef1f6afdb0d2c3072adf5fba5-4\"";

    #[test]
    fn part_read_buffer_is_bounded() {
        init_dummy_tracing_subscriber();

        assert_eq!(part_read_buffer(0).len(), 1);
        assert_eq!(part_read_buffer(5).len(), 5);
        assert_eq!(
            part_read_buffer(HASH_BUFFER_SIZE as u64).len(),
            HASH_BUFFER_SIZE
        );
        // A part far larger than the memory is hashed through the same small buffer.
        assert_eq!(
            part_read_buffer(5 * 1024 * 1024 * 1024 * 1024).len(),
            HASH_BUFFER_SIZE
        );

        assert_eq!(max_part_size(&[]), 0);
        assert_eq!(max_part_size(&[3, 7, 5]), 7);
        assert_eq!(max_part_size(&[-1]), 0);
    }

    #[tokio::test]
    async fn read_part_consumes_the_part_piece_by_piece() {
        init_dummy_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("data");
        std::fs::write(&path, b"0123456789").unwrap();
        let mut file = File::open(&path).await.unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let mut buffer = vec![0u8; 3];

        let mut pieces: Vec<Vec<u8>> = Vec::new();
        let result = read_part(&mut file, 7, &mut buffer, &cancellation_token, |data| {
            pieces.push(data.to_vec())
        })
        .await
        .unwrap();
        assert_eq!(result, ReadPartResult::Completed);
        assert_eq!(
            pieces,
            vec![b"012".to_vec(), b"345".to_vec(), b"6".to_vec()]
        );

        // The next part starts where the previous one ended, and the file ends within it.
        let mut consumed = Vec::new();
        let result = read_part(&mut file, 4, &mut buffer, &cancellation_token, |data| {
            consumed.extend_from_slice(data)
        })
        .await
        .unwrap();
        assert_eq!(result, ReadPartResult::UnexpectedEof);
        assert_eq!(consumed, b"789".to_vec());
    }

    #[tokio::test]
    async fn read_part_consumes_an_empty_part() {
        init_dummy_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("data");
        std::fs::write(&path, b"").unwrap();
        let mut file = File::open(&path).await.unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let mut buffer = vec![0u8; 3];

        // An empty part is still a part: a checksum must hash it, even though it has no data.
        let mut pieces: Vec<Vec<u8>> = Vec::new();
        let result = read_part(&mut file, 0, &mut buffer, &cancellation_token, |data| {
            pieces.push(data.to_vec())
        })
        .await
        .unwrap();
        assert_eq!(result, ReadPartResult::Completed);
        assert_eq!(pieces, vec![Vec::<u8>::new()]);
    }

    #[tokio::test]
    async fn read_part_fails_with_an_empty_buffer() {
        init_dummy_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("data");
        std::fs::write(&path, b"0123456789").unwrap();
        let mut file = File::open(&path).await.unwrap();
        let cancellation_token = create_pipeline_cancellation_token();

        // Nothing could be read through an empty buffer, so the part would never end.
        let mut consumed = Vec::new();
        let error = read_part(&mut file, 10, &mut [], &cancellation_token, |data| {
            consumed.extend_from_slice(data)
        })
        .await
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert!(consumed.is_empty());

        // An empty part needs no buffer.
        let mut pieces: Vec<Vec<u8>> = Vec::new();
        let result = read_part(&mut file, 0, &mut [], &cancellation_token, |data| {
            pieces.push(data.to_vec())
        })
        .await
        .unwrap();
        assert_eq!(result, ReadPartResult::Completed);
        assert_eq!(pieces, vec![Vec::<u8>::new()]);
    }

    #[tokio::test]
    async fn read_part_stops_when_cancelled() {
        init_dummy_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("data");
        std::fs::write(&path, b"0123456789").unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        cancellation_token.cancel();
        let mut buffer = vec![0u8; 3];

        let mut file = File::open(&path).await.unwrap();
        let mut consumed = Vec::new();
        let result = read_part(&mut file, 10, &mut buffer, &cancellation_token, |data| {
            consumed.extend_from_slice(data)
        })
        .await
        .unwrap();
        assert_eq!(result, ReadPartResult::Cancelled);
        assert_eq!(consumed, b"012".to_vec());

        // An empty part is cancelled as well.
        let result = read_part(&mut file, 0, &mut buffer, &cancellation_token, |_| {})
            .await
            .unwrap();
        assert_eq!(result, ReadPartResult::Cancelled);

        let mut file = File::open(&path).await.unwrap();
        let result =
            read_part_strictly(&mut file, 10, &mut buffer, &cancellation_token, |_| {}).await;
        assert!(result.unwrap_err().downcast_ref::<S3syncError>().is_some());
    }

    #[tokio::test]
    async fn read_part_strictly_fails_when_the_file_is_too_short() {
        init_dummy_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("data");
        std::fs::write(&path, b"0123456789").unwrap();
        let mut file = File::open(&path).await.unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let mut buffer = vec![0u8; 3];

        let result =
            read_part_strictly(&mut file, 11, &mut buffer, &cancellation_token, |_| {}).await;
        let error = result.unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
    }

    #[test]
    fn is_verification_supported_sse_test() {
        init_dummy_tracing_subscriber();

        assert!(is_verification_supported_sse(&None));
        assert!(is_verification_supported_sse(&Some(
            ServerSideEncryption::Aes256
        )));
        assert!(!is_verification_supported_sse(&Some(
            ServerSideEncryption::AwsKms
        )));
    }

    #[test]
    fn normalize_e_tag_test() {
        init_dummy_tracing_subscriber();

        assert_eq!(normalize_e_tag(&None), None);
        assert_eq!(
            normalize_e_tag(&Some("\"b7c136b1987c972de7d0808e12221abe\"".to_string())),
            Some("b7c136b1987c972de7d0808e12221abe".to_string())
        );
        assert_eq!(
            normalize_e_tag(&Some("b7c136b1987c972de7d0808e12221abe".to_string())),
            Some("b7c136b1987c972de7d0808e12221abe".to_string())
        );
    }

    #[test]
    fn is_multipart_upload_e_tag_test() {
        init_dummy_tracing_subscriber();

        assert!(!is_multipart_upload_e_tag(&None));
        assert!(!is_multipart_upload_e_tag(&Some(
            "b7c136b1987c972de7d0808e12221abe".to_string()
        )));
        assert!(!is_multipart_upload_e_tag(&Some(
            "\"b7c136b1987c972de7d0808e12221abe\"".to_string()
        )));

        assert!(is_multipart_upload_e_tag(&Some(
            "b7c136b1987c972de7d0808e12221abe-2".to_string()
        )));
        assert!(is_multipart_upload_e_tag(&Some(
            "\"b7c136b1987c972de7d0808e12221abe-300\"".to_string()
        )));
    }

    #[test]
    fn verify_e_tag_with_multipart_test() {
        init_dummy_tracing_subscriber();

        let e_tag_1: &Option<String> = &Some("\"111136b1987c972de7d0808e4132423e\"".to_string());
        let e_tag_2: &Option<String> = &Some("\"222236b1987c972de7d0808e13241abe\"".to_string());

        let multipart_e_tag_1: &Option<String> =
            &Some("\"111136b1987c972de7d0808e4132423e-3\"".to_string());
        let multipart_e_tag_2: &Option<String> =
            &Some("\"222236b1987c972de7d0808e13241abe-4\"".to_string());

        let sse_aes = &Some(ServerSideEncryption::Aes256);
        let sse_kms = &Some(ServerSideEncryption::AwsKms);

        {
            assert_eq!(
                verify_e_tag(true, &None, &None, &None, e_tag_1, &None, e_tag_1),
                Some(true)
            );
            assert_eq!(
                verify_e_tag(
                    true,
                    &None,
                    &None,
                    &None,
                    multipart_e_tag_1,
                    &None,
                    multipart_e_tag_1
                ),
                Some(true)
            );
            assert_eq!(
                verify_e_tag(true, &None, &None, sse_aes, e_tag_1, sse_aes, e_tag_1),
                Some(true)
            );
            assert_eq!(
                verify_e_tag(
                    true,
                    &None,
                    &None,
                    sse_aes,
                    multipart_e_tag_1,
                    sse_aes,
                    multipart_e_tag_1
                ),
                Some(true)
            );

            assert_eq!(
                verify_e_tag(true, &None, &None, sse_aes, e_tag_1, &None, e_tag_1),
                Some(true)
            );
            assert_eq!(
                verify_e_tag(
                    true,
                    &None,
                    &None,
                    &None,
                    multipart_e_tag_1,
                    sse_aes,
                    multipart_e_tag_1
                ),
                Some(true)
            );
        }

        {
            assert_eq!(
                verify_e_tag(true, &None, &None, &None, e_tag_1, &None, e_tag_2),
                Some(false)
            );
            assert_eq!(
                verify_e_tag(
                    true,
                    &None,
                    &None,
                    &None,
                    multipart_e_tag_1,
                    &None,
                    multipart_e_tag_2
                ),
                Some(false)
            );
            assert_eq!(
                verify_e_tag(true, &None, &None, sse_aes, e_tag_1, sse_aes, e_tag_2),
                Some(false)
            );
            assert_eq!(
                verify_e_tag(
                    true,
                    &None,
                    &None,
                    sse_aes,
                    multipart_e_tag_1,
                    sse_aes,
                    multipart_e_tag_2
                ),
                Some(false)
            );
            assert_eq!(
                verify_e_tag(true, &None, &None, sse_aes, e_tag_1, &None, e_tag_2),
                Some(false)
            );
            assert_eq!(
                verify_e_tag(
                    true,
                    &None,
                    &None,
                    &None,
                    multipart_e_tag_1,
                    sse_aes,
                    multipart_e_tag_2
                ),
                Some(false)
            );
        }

        {
            assert_eq!(
                verify_e_tag(true, &None, &None, sse_kms, e_tag_1, &None, e_tag_1),
                None
            );
            assert_eq!(
                verify_e_tag(
                    true,
                    &None,
                    &None,
                    &None,
                    multipart_e_tag_1,
                    sse_kms,
                    multipart_e_tag_1
                ),
                None
            );
            assert_eq!(
                verify_e_tag(true, &None, &None, sse_kms, e_tag_1, sse_kms, e_tag_1),
                None
            );
            assert_eq!(
                verify_e_tag(
                    true,
                    &None,
                    &None,
                    sse_kms,
                    multipart_e_tag_1,
                    sse_kms,
                    multipart_e_tag_1
                ),
                None
            );

            assert_eq!(
                verify_e_tag(true, &None, &None, sse_kms, e_tag_1, &None, e_tag_1),
                None
            );
            assert_eq!(
                verify_e_tag(
                    true,
                    &None,
                    &None,
                    &None,
                    multipart_e_tag_1,
                    sse_kms,
                    multipart_e_tag_1
                ),
                None
            );
        }
    }

    #[test]
    fn verify_e_tag_without_multipart_test() {
        init_dummy_tracing_subscriber();

        let e_tag_1: &Option<String> = &Some("\"111136b1987c972de7d0808e4132423e\"".to_string());
        let e_tag_2: &Option<String> = &Some("\"222236b1987c972de7d0808e13241abe\"".to_string());

        let multipart_e_tag_1: &Option<String> =
            &Some("\"111136b1987c972de7d0808e4132423e-3\"".to_string());
        let multipart_e_tag_2: &Option<String> =
            &Some("\"222236b1987c972de7d0808e13241abe-4\"".to_string());

        let sse_aes = &Some(ServerSideEncryption::Aes256);
        let sse_kms = &Some(ServerSideEncryption::AwsKms);

        {
            assert_eq!(
                verify_e_tag(false, &None, &None, &None, e_tag_1, &None, e_tag_1),
                Some(true)
            );
            assert_eq!(
                verify_e_tag(
                    false,
                    &None,
                    &None,
                    &None,
                    multipart_e_tag_1,
                    &None,
                    multipart_e_tag_1
                ),
                None
            );
            assert_eq!(
                verify_e_tag(false, &None, &None, sse_aes, e_tag_1, sse_aes, e_tag_1),
                Some(true)
            );
            assert_eq!(
                verify_e_tag(
                    false,
                    &None,
                    &None,
                    sse_aes,
                    multipart_e_tag_1,
                    sse_aes,
                    multipart_e_tag_1
                ),
                None
            );

            assert_eq!(
                verify_e_tag(false, &None, &None, sse_aes, e_tag_1, &None, e_tag_1),
                Some(true)
            );
            assert_eq!(
                verify_e_tag(
                    false,
                    &None,
                    &None,
                    &None,
                    multipart_e_tag_1,
                    sse_aes,
                    multipart_e_tag_1
                ),
                None
            );
        }

        {
            assert_eq!(
                verify_e_tag(false, &None, &None, &None, e_tag_1, &None, e_tag_2),
                Some(false)
            );
            assert_eq!(
                verify_e_tag(
                    false,
                    &None,
                    &None,
                    &None,
                    multipart_e_tag_1,
                    &None,
                    multipart_e_tag_2
                ),
                None
            );
            assert_eq!(
                verify_e_tag(false, &None, &None, sse_aes, e_tag_1, sse_aes, e_tag_2),
                Some(false)
            );
            assert_eq!(
                verify_e_tag(
                    false,
                    &None,
                    &None,
                    sse_aes,
                    multipart_e_tag_1,
                    sse_aes,
                    multipart_e_tag_2
                ),
                None
            );
            assert_eq!(
                verify_e_tag(false, &None, &None, sse_aes, e_tag_1, &None, e_tag_2),
                Some(false)
            );
            assert_eq!(
                verify_e_tag(
                    false,
                    &None,
                    &None,
                    &None,
                    multipart_e_tag_1,
                    sse_aes,
                    multipart_e_tag_2
                ),
                None
            );
        }

        {
            assert_eq!(
                verify_e_tag(false, &None, &None, sse_kms, e_tag_1, &None, e_tag_1),
                None
            );
            assert_eq!(
                verify_e_tag(
                    false,
                    &None,
                    &None,
                    &None,
                    multipart_e_tag_1,
                    sse_kms,
                    multipart_e_tag_1
                ),
                None
            );
            assert_eq!(
                verify_e_tag(false, &None, &None, sse_kms, e_tag_1, sse_kms, e_tag_1),
                None
            );
            assert_eq!(
                verify_e_tag(
                    false,
                    &None,
                    &None,
                    sse_kms,
                    multipart_e_tag_1,
                    sse_kms,
                    multipart_e_tag_1
                ),
                None
            );

            assert_eq!(
                verify_e_tag(false, &None, &None, sse_kms, e_tag_1, &None, e_tag_1),
                None
            );
            assert_eq!(
                verify_e_tag(
                    false,
                    &None,
                    &None,
                    &None,
                    multipart_e_tag_1,
                    sse_kms,
                    multipart_e_tag_1
                ),
                None
            );
        }
    }

    #[tokio::test]
    async fn generate_e_tag_hash_from_path_test() {
        init_dummy_tracing_subscriber();

        create_large_file(LARGE_FILE_PATH, LARGE_FILE_DIR, LARGE_FILE_SIZE).await;

        assert_eq!(
            generate_e_tag_hash_from_path(
                &PathBuf::from(LARGE_FILE_PATH),
                8 * 1024 * 1024,
                8 * 1024 * 1024,
                create_pipeline_cancellation_token(),
            )
            .await
            .unwrap(),
            LARGE_FILE_S3_MULTIPART_ETAG.to_string()
        );

        assert_eq!(
            generate_e_tag_hash_from_path(
                &PathBuf::from(LARGE_FILE_PATH),
                100 * 1024 * 1024,
                100 * 1024 * 1024,
                create_pipeline_cancellation_token(),
            )
            .await
            .unwrap(),
            LARGE_FILE_MD5_DIGEST.to_string()
        );

        assert_eq!(
            generate_e_tag_hash_from_path(
                &PathBuf::from(LARGE_FILE_PATH),
                5 * 1024 * 1024,
                10 * 1024 * 1024,
                create_pipeline_cancellation_token(),
            )
            .await
            .unwrap(),
            LARGE_FILE_S3_CHUNK_5MB_ETAG.to_string()
        );
    }

    #[tokio::test]
    async fn generate_e_tag_hash_from_path_cancel_test() {
        init_dummy_tracing_subscriber();

        create_large_file(LARGE_FILE_PATH, LARGE_FILE_DIR, LARGE_FILE_SIZE).await;

        let cancel_token = create_pipeline_cancellation_token();
        cancel_token.cancel();

        assert!(
            generate_e_tag_hash_from_path(
                &PathBuf::from(LARGE_FILE_PATH),
                8 * 1024 * 1024,
                8 * 1024 * 1024,
                cancel_token,
            )
            .await
            .is_err()
        )
    }

    #[tokio::test]
    async fn generate_e_tag_hash_from_path_auto_chunksize_test() {
        init_dummy_tracing_subscriber();

        create_large_file(LARGE_FILE_PATH, LARGE_FILE_DIR, LARGE_FILE_SIZE).await;

        assert_eq!(
            generate_e_tag_hash_from_path_with_auto_chunksize(
                &PathBuf::from(LARGE_FILE_PATH),
                vec![17179870, 17179870, 17179870, 889190],
                create_pipeline_cancellation_token(),
            )
            .await
            .unwrap(),
            LARGE_FILE_S3_AUTO_CHUNKSIZE_ETAG
        );

        assert_eq!(
            generate_e_tag_hash_from_path_with_auto_chunksize(
                &PathBuf::from(LARGE_FILE_PATH),
                vec![17179870, 17179870, 17179870, 889191],
                create_pipeline_cancellation_token(),
            )
            .await
            .unwrap(),
            UNKNOWN_E_TAG_VALUE
        );

        assert_eq!(
            generate_e_tag_hash_from_path_with_auto_chunksize(
                &PathBuf::from(LARGE_FILE_PATH),
                vec![17179870, 17179870, 17179870, 889189],
                create_pipeline_cancellation_token(),
            )
            .await
            .unwrap(),
            UNKNOWN_E_TAG_VALUE
        );

        assert_eq!(
            generate_e_tag_hash_from_path_with_auto_chunksize(
                &PathBuf::from(LARGE_FILE_PATH),
                vec![17179870, 17179870, 889189],
                create_pipeline_cancellation_token(),
            )
            .await
            .unwrap(),
            UNKNOWN_E_TAG_VALUE
        );

        assert_eq!(
            generate_e_tag_hash_from_path_with_auto_chunksize(
                &PathBuf::from(LARGE_FILE_PATH),
                vec![17179870, 17179870, 17179870, 889190, 32],
                create_pipeline_cancellation_token(),
            )
            .await
            .unwrap(),
            UNKNOWN_E_TAG_VALUE
        );

        assert_eq!(
            generate_e_tag_hash_from_path_with_auto_chunksize(
                &PathBuf::from(LARGE_FILE_PATH),
                vec![17179870, 17179870],
                create_pipeline_cancellation_token(),
            )
            .await
            .unwrap(),
            UNKNOWN_E_TAG_VALUE
        );
    }

    #[tokio::test]
    async fn generate_e_tag_hash_from_path_for_check_single_part_over_threshold_test() {
        init_dummy_tracing_subscriber();

        create_large_file(LARGE_FILE_PATH, LARGE_FILE_DIR, LARGE_FILE_SIZE).await;

        // A single-part S3 object has no parts and a plain MD5 ETag, even if it is larger than the threshold.
        assert_eq!(
            generate_e_tag_hash_from_path_for_check(
                &PathBuf::from(LARGE_FILE_PATH),
                &Some(LARGE_FILE_MD5_DIGEST.to_string()),
                vec![],
                8 * 1024 * 1024,
                8 * 1024 * 1024,
                create_pipeline_cancellation_token(),
            )
            .await
            .unwrap(),
            LARGE_FILE_MD5_DIGEST.to_string()
        );

        assert_eq!(
            generate_e_tag_hash_from_path_for_check(
                &PathBuf::from(LARGE_FILE_PATH),
                &None,
                vec![],
                8 * 1024 * 1024,
                8 * 1024 * 1024,
                create_pipeline_cancellation_token(),
            )
            .await
            .unwrap(),
            LARGE_FILE_MD5_DIGEST.to_string()
        );
    }

    #[tokio::test]
    async fn generate_e_tag_hash_from_path_for_check_single_part_small_file_test() {
        init_dummy_tracing_subscriber();

        // (content, MD5 digest): an empty file, and a file much smaller than the hash buffer.
        let test_cases = [
            (b"".as_slice(), "\"d41d8cd98f00b204e9800998ecf8427e\""),
            (b"abc".as_slice(), "\"900150983cd24fb0d6963f7d28e17f72\""),
        ];

        for (content, expected_e_tag) in test_cases {
            let path = std::env::temp_dir().join(format!("s3sync_e_tag_{}", uuid::Uuid::new_v4()));
            tokio::fs::write(&path, content).await.unwrap();

            let e_tag = generate_e_tag_hash_from_path_for_check(
                &path,
                &Some(expected_e_tag.to_string()),
                vec![],
                8 * 1024 * 1024,
                8 * 1024 * 1024,
                create_pipeline_cancellation_token(),
            )
            .await;
            tokio::fs::remove_file(&path).await.unwrap();

            assert_eq!(e_tag.unwrap(), expected_e_tag.to_string());
        }
    }

    #[tokio::test]
    async fn generate_e_tag_hash_from_path_for_check_single_part_cancel_test() {
        init_dummy_tracing_subscriber();

        create_large_file(LARGE_FILE_PATH, LARGE_FILE_DIR, LARGE_FILE_SIZE).await;

        let cancellation_token = create_pipeline_cancellation_token();
        cancellation_token.cancel();

        let result = generate_e_tag_hash_from_path_for_check(
            &PathBuf::from(LARGE_FILE_PATH),
            &Some(LARGE_FILE_MD5_DIGEST.to_string()),
            vec![],
            8 * 1024 * 1024,
            8 * 1024 * 1024,
            cancellation_token,
        )
        .await;

        assert!(matches!(
            result.unwrap_err().downcast_ref::<S3syncError>(),
            Some(S3syncError::Cancelled)
        ));
    }

    #[tokio::test]
    async fn generate_e_tag_hash_from_path_for_check_single_part_missing_file_test() {
        init_dummy_tracing_subscriber();

        // A child of a fresh temporary directory can never collide with an existing file.
        let temp_dir = tempfile::tempdir().unwrap();

        let result = generate_e_tag_hash_from_path_for_check(
            &temp_dir.path().join("not_exist"),
            &Some(LARGE_FILE_MD5_DIGEST.to_string()),
            vec![],
            8 * 1024 * 1024,
            8 * 1024 * 1024,
            create_pipeline_cancellation_token(),
        )
        .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn generate_e_tag_hash_from_path_for_check_multipart_e_tag_without_parts_test() {
        init_dummy_tracing_subscriber();

        create_large_file(LARGE_FILE_PATH, LARGE_FILE_DIR, LARGE_FILE_SIZE).await;

        // No parts information but a multipart ETag: fall back to the configured chunksize.
        assert_eq!(
            generate_e_tag_hash_from_path_for_check(
                &PathBuf::from(LARGE_FILE_PATH),
                &Some(LARGE_FILE_S3_MULTIPART_ETAG.to_string()),
                vec![],
                8 * 1024 * 1024,
                8 * 1024 * 1024,
                create_pipeline_cancellation_token(),
            )
            .await
            .unwrap(),
            LARGE_FILE_S3_MULTIPART_ETAG.to_string()
        );
    }

    #[tokio::test]
    async fn generate_e_tag_hash_from_path_for_check_with_parts_test() {
        init_dummy_tracing_subscriber();

        create_large_file(LARGE_FILE_PATH, LARGE_FILE_DIR, LARGE_FILE_SIZE).await;

        assert_eq!(
            generate_e_tag_hash_from_path_for_check(
                &PathBuf::from(LARGE_FILE_PATH),
                &Some(LARGE_FILE_S3_AUTO_CHUNKSIZE_ETAG.to_string()),
                vec![17179870, 17179870, 17179870, 889190],
                8 * 1024 * 1024,
                8 * 1024 * 1024,
                create_pipeline_cancellation_token(),
            )
            .await
            .unwrap(),
            LARGE_FILE_S3_AUTO_CHUNKSIZE_ETAG
        );
    }

    #[tokio::test]
    async fn generate_e_tag_hash_from_path_auto_chunksize_cancel_test() {
        init_dummy_tracing_subscriber();

        create_large_file(LARGE_FILE_PATH, LARGE_FILE_DIR, LARGE_FILE_SIZE).await;

        let cancel_token = create_pipeline_cancellation_token();
        cancel_token.cancel();

        assert!(
            generate_e_tag_hash_from_path_with_auto_chunksize(
                &PathBuf::from(LARGE_FILE_PATH),
                vec![17179870, 17179870, 17179870, 889190],
                cancel_token,
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    #[should_panic(expected = "object_parts is empty")]
    async fn generate_e_tag_hash_from_path_auto_chunksize_empty_parts_panic_test() {
        init_dummy_tracing_subscriber();

        let _ = generate_e_tag_hash_from_path_with_auto_chunksize(
            &PathBuf::from("./test_data/5byte.dat"),
            vec![],
            create_pipeline_cancellation_token(),
        )
        .await;
    }

    #[cfg(target_family = "unix")]
    #[tokio::test]
    async fn generate_e_tag_hash_from_path_auto_chunksize_read_error_test() {
        init_dummy_tracing_subscriber();

        // Reading a directory fails with an error that is not UnexpectedEof.
        let result = generate_e_tag_hash_from_path_with_auto_chunksize(
            &PathBuf::from("./test_data"),
            vec![10],
            create_pipeline_cancellation_token(),
        )
        .await;

        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .starts_with("Failed to read")
        );
    }

    #[tokio::test]
    async fn generate_e_tag_hash_from_path_auto_chunksize_cancel_with_trace_test() {
        init_dummy_tracing_subscriber();
        let _guard = set_scoped_trace_subscriber();

        let cancel_token = create_pipeline_cancellation_token();
        cancel_token.cancel();

        let result = generate_e_tag_hash_from_path_with_auto_chunksize(
            &PathBuf::from("./test_data/5byte.dat"),
            vec![1],
            cancel_token,
        )
        .await;

        assert!(crate::types::error::is_cancelled_error(
            &result.err().unwrap()
        ));
    }

    // A thread-local subscriber that enables s3sync events so that lazily evaluated
    // tracing macro fields are executed.
    fn set_scoped_trace_subscriber() -> tracing::subscriber::DefaultGuard {
        tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_env_filter(EnvFilter::try_new("s3sync=trace").unwrap())
                .with_writer(std::io::sink)
                .finish(),
        )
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
