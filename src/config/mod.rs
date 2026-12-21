use crate::callback::event_manager::EventManager;
use crate::callback::filter_manager::FilterManager;
use crate::callback::preprocess_manager::PreprocessManager;
use crate::storage::local::fs_util;
use crate::types::{ClientConfigLocation, S3Credentials, SseCustomerKey, SseKmsKeyId, StoragePath};
use aws_sdk_s3::types::{
    ChecksumAlgorithm, ChecksumMode, ObjectCannedAcl, RequestPayer, ServerSideEncryption,
    StorageClass,
};
use aws_smithy_types::checksum_config::RequestChecksumCalculation;
use fancy_regex::Regex;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use time::OffsetDateTime;
use tokio::sync::Semaphore;

pub mod args;

#[derive(Debug, Clone)]
pub struct Config {
    pub source: StoragePath,
    pub target: StoragePath,
    pub show_no_progress: bool,
    pub source_client_config: Option<ClientConfig>,
    pub target_client_config: Option<ClientConfig>,
    pub force_retry_config: ForceRetryConfig,
    pub tracing_config: Option<TracingConfig>,
    pub transfer_config: TransferConfig,
    pub worker_size: u16,
    pub warn_as_error: bool,
    pub follow_symlinks: bool,
    pub head_each_target: bool,
    pub sync_with_delete: bool,
    pub disable_tagging: bool,
    pub sync_latest_tagging: bool,
    pub server_side_copy: bool,
    pub no_guess_mime_type: bool,
    pub disable_multipart_verify: bool,
    pub disable_etag_verify: bool,
    pub disable_additional_checksum_verify: bool,
    pub enable_versioning: bool,
    pub point_in_time: Option<OffsetDateTime>,
    pub storage_class: Option<StorageClass>,
    pub sse: Option<ServerSideEncryption>,
    pub sse_kms_key_id: SseKmsKeyId,
    pub source_sse_c: Option<String>,
    pub source_sse_c_key: SseCustomerKey,
    pub source_sse_c_key_md5: Option<String>,
    pub target_sse_c: Option<String>,
    pub target_sse_c_key: SseCustomerKey,
    pub target_sse_c_key_md5: Option<String>,
    pub canned_acl: Option<ObjectCannedAcl>,
    pub additional_checksum_mode: Option<ChecksumMode>,
    pub additional_checksum_algorithm: Option<ChecksumAlgorithm>,
    pub dry_run: bool,
    pub rate_limit_objects: Option<u32>,
    pub rate_limit_bandwidth: Option<u64>,
    pub max_parallel_listings: u16,
    pub object_listing_queue_size: u32,
    pub max_parallel_listing_max_depth: u16,
    pub allow_parallel_listings_in_express_one_zone: bool,
    pub cache_control: Option<String>,
    pub content_disposition: Option<String>,
    pub content_encoding: Option<String>,
    pub content_language: Option<String>,
    pub content_type: Option<String>,
    pub expires: Option<OffsetDateTime>,
    pub metadata: Option<HashMap<String, String>>,
    pub no_sync_system_metadata: bool,
    pub no_sync_user_defined_metadata: bool,
    pub website_redirect: Option<String>,
    pub tagging: Option<String>,
    pub filter_config: FilterConfig,
    pub put_last_modified_metadata: bool,
    pub max_keys: i32,
    pub auto_complete_shell: Option<clap_complete::shells::Shell>,
    pub disable_payload_signing: bool,
    pub disable_content_md5_header: bool,
    pub delete_excluded: bool,
    pub full_object_checksum: bool,
    pub allow_e2e_test_dangerous_simulation: bool,
    pub test_user_defined_callback: bool,
    pub cancellation_point: Option<String>,
    pub panic_simulation_point: Option<String>,
    pub error_simulation_point: Option<String>,
    pub source_accelerate: bool,
    pub target_accelerate: bool,
    pub source_request_payer: bool,
    pub target_request_payer: bool,
    pub report_sync_status: bool,
    pub report_metadata_sync_status: bool,
    pub report_tagging_sync_status: bool,
    pub report_annotations_sync_status: bool,
    pub event_manager: EventManager,
    pub preprocess_manager: PreprocessManager,
    pub preprocess_callback_lua_script: Option<String>,
    pub event_callback_lua_script: Option<String>,
    pub filter_callback_lua_script: Option<String>,
    pub allow_lua_os_library: bool,
    pub allow_lua_unsafe_vm: bool,
    pub lua_vm_memory_limit: usize,
    pub lua_callback_timeout_milliseconds: u64,
    pub if_match: bool,
    pub if_none_match: bool,
    pub copy_source_if_match: bool,
    pub disable_multipart_source_if_match: bool,
    pub max_delete: Option<u64>,
    pub ignore_glacier_warnings: bool,
    pub enable_sync_object_annotations: bool,
    pub sync_latest_object_annotations: bool,
    pub disable_check_annotation_etag: bool,
    pub enable_default_checksum: bool,
    pub additional_checksum_mode_by_default: bool,
}

impl Config {
    /// Turns the default CRC64NVME checksum off if the source or the target uses a custom
    /// endpoint URL that is not visible in the arguments (`AWS_ENDPOINT_URL`,
    /// `AWS_ENDPOINT_URL_S3` or `endpoint_url` in the profile), as S3-compatible storage may
    /// not support it. Checksum options given explicitly are kept.
    pub async fn disable_default_checksum_if_custom_endpoint(&mut self) {
        if !self.enable_default_checksum && !self.additional_checksum_mode_by_default {
            return;
        }

        // A local side also has a client config, which is never used. It must not be probed:
        // it would resolve an endpoint (and a region) from the default credential chain that
        // has nothing to do with the S3 side.
        let mut has_custom_endpoint_url = false;
        for (storage_path, client_config) in [
            (&self.source, &self.source_client_config),
            (&self.target, &self.target_client_config),
        ] {
            let (StoragePath::S3 { .. }, Some(client_config)) = (storage_path, client_config)
            else {
                continue;
            };

            if client_config.has_custom_endpoint_url().await {
                has_custom_endpoint_url = true;
                break;
            }
        }
        if !has_custom_endpoint_url {
            return;
        }

        tracing::debug!("custom endpoint url detected. default checksum is disabled.");

        if self.additional_checksum_mode_by_default {
            self.additional_checksum_mode = None;
            self.additional_checksum_mode_by_default = false;
        }

        if self.enable_default_checksum {
            // With the default checksum enabled, the algorithm of an S3 target is the default.
            if matches!(self.target, StoragePath::S3 { .. }) {
                self.additional_checksum_algorithm = None;
                self.full_object_checksum = false;
                for client_config in [
                    &mut self.source_client_config,
                    &mut self.target_client_config,
                ]
                .into_iter()
                .flatten()
                {
                    client_config.request_checksum_calculation =
                        RequestChecksumCalculation::WhenRequired;
                }
            }
            self.enable_default_checksum = false;
        }
    }

    pub fn is_sha1_digest_listing_required(&self) -> bool {
        is_sha1_digest_listing_required(self.sync_with_delete)
    }

    /// Returns the key that identifies an object in the source and target key maps.
    ///
    /// A local target lists a file under a normalized key, e.g. the S3 key "/dir//file" is
    /// stored in, and listed as, "dir/file". Source keys must be normalized in the same way, or
    /// the file is not recognized as the synced object (and is deleted with `--delete`).
    pub fn key_map_key<'a>(&self, key: &'a str) -> Cow<'a, str> {
        if self.is_target_local() {
            fs_util::key_listed_by_local_storage(key)
        } else {
            Cow::Borrowed(key)
        }
    }

    pub(crate) fn is_target_local(&self) -> bool {
        matches!(self.target, StoragePath::Local(_))
    }
}

fn is_sha1_digest_listing_required(sync_with_delete: bool) -> bool {
    !sync_with_delete
}

#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub client_config_location: ClientConfigLocation,
    pub credential: S3Credentials,
    pub region: Option<String>,
    pub endpoint_url: Option<String>,
    pub force_path_style: bool,
    pub accelerate: bool,
    pub request_payer: Option<RequestPayer>,
    pub retry_config: RetryConfig,
    pub cli_timeout_config: CLITimeoutConfig,
    pub disable_stalled_stream_protection: bool,
    pub request_checksum_calculation: RequestChecksumCalculation,
    pub parallel_upload_semaphore: Arc<Semaphore>,
}

#[derive(Debug, Clone)]
pub struct RetryConfig {
    pub aws_max_attempts: u32,
    pub initial_backoff_milliseconds: u64,
}

#[derive(Debug, Clone)]
pub struct CLITimeoutConfig {
    pub operation_timeout_milliseconds: Option<u64>,
    pub operation_attempt_timeout_milliseconds: Option<u64>,
    pub connect_timeout_milliseconds: Option<u64>,
    pub read_timeout_milliseconds: Option<u64>,
}

#[derive(Debug, Clone, Copy)]
pub struct TracingConfig {
    pub tracing_level: log::Level,
    pub json_tracing: bool,
    pub aws_sdk_tracing: bool,
    pub span_events_tracing: bool,
    pub disable_color_tracing: bool,
    pub stderr_tracing: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct ForceRetryConfig {
    pub force_retry_count: u32,
    pub force_retry_interval_milliseconds: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct TransferConfig {
    pub multipart_threshold: u64,
    pub multipart_chunksize: u64,
    pub auto_chunksize: bool,
}

impl TransferConfig {
    pub fn is_multipart_upload_required(&self, content_length: u64) -> bool {
        self.multipart_threshold <= content_length
    }
}

#[derive(Debug, Clone, Default)]
pub struct FilterConfig {
    pub before_time: Option<OffsetDateTime>,
    pub after_time: Option<OffsetDateTime>,
    pub remove_modified_filter: bool,
    pub check_size: bool,
    pub check_etag: bool,
    pub check_mtime_and_etag: bool,
    pub check_checksum_algorithm: Option<ChecksumAlgorithm>,
    pub check_mtime_and_additional_checksum: Option<ChecksumAlgorithm>,
    pub include_regex: Option<Regex>,
    pub exclude_regex: Option<Regex>,
    pub include_content_type_regex: Option<Regex>,
    pub exclude_content_type_regex: Option<Regex>,
    pub include_metadata_regex: Option<Regex>,
    pub exclude_metadata_regex: Option<Regex>,
    pub include_tag_regex: Option<Regex>,
    pub exclude_tag_regex: Option<Regex>,
    pub larger_size: Option<u64>,
    pub smaller_size: Option<u64>,
    pub filter_manager: FilterManager,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_multipart_upload_necessary() {
        init_dummy_tracing_subscriber();

        let transfer_config = TransferConfig {
            multipart_threshold: 8 * 1024 * 1024,
            multipart_chunksize: 8 * 1024 * 1024,
            auto_chunksize: false,
        };

        assert!(transfer_config.is_multipart_upload_required(8 * 1024 * 1024));
        assert!(transfer_config.is_multipart_upload_required((8 * 1024 * 1024) + 1));
        assert!(!transfer_config.is_multipart_upload_required((8 * 1024 * 1024) - 1));
    }

    #[test]
    fn is_sha1_digest_listing_required_test() {
        init_dummy_tracing_subscriber();

        assert!(is_sha1_digest_listing_required(false));
        assert!(!is_sha1_digest_listing_required(true));
    }

    fn init_dummy_tracing_subscriber() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter("dummy=trace")
            .try_init();
    }
}
