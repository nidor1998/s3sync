use crate::lua::lua_script_callback_engine::LuaScriptCallbackEngine;
use crate::types::preprocess_callback::{PreprocessCallback, UploadMetadata};
use crate::types::preprocess_callback::{PreprocessError, is_callback_cancelled};
use anyhow::{Context, Result};
use async_trait::async_trait;
use aws_sdk_s3::operation::get_object::GetObjectOutput;
use aws_sdk_s3::primitives::DateTimeFormat;
use aws_sdk_s3::types::{ObjectCannedAcl, RequestPayer, StorageClass};
use aws_smithy_types::DateTime;
use std::collections::HashMap;
use tracing::{error, trace};

pub struct LuaPreprocessCallback {
    lua: LuaScriptCallbackEngine,
}

impl LuaPreprocessCallback {
    #[allow(clippy::new_without_default)]
    pub fn new(
        memory_limit: usize,
        allow_lua_os_library: bool,
        unsafe_lua: bool,
        callback_timeout_milliseconds: u64,
    ) -> Self {
        let lua = if unsafe_lua {
            LuaScriptCallbackEngine::unsafe_new(memory_limit, callback_timeout_milliseconds)
        } else if allow_lua_os_library {
            LuaScriptCallbackEngine::new(memory_limit, callback_timeout_milliseconds)
        } else {
            LuaScriptCallbackEngine::new_without_os_io_libs(
                memory_limit,
                callback_timeout_milliseconds,
            )
        };

        Self { lua }
    }

    pub fn load_and_compile(&mut self, script_path: &str) -> Result<()> {
        let lua_script = std::fs::read(script_path)?;
        self.lua.load_and_compile(&String::from_utf8(lua_script)?)
    }
}

#[async_trait]
impl PreprocessCallback for LuaPreprocessCallback {
    async fn preprocess_before_upload(
        &mut self,
        key: &str,                            // The key of the object being uploaded
        source_object: &GetObjectOutput,      // The source object being uploaded(read only)
        upload_metadata: &mut UploadMetadata, // The metadata for the upload, which can be modified
    ) -> Result<()> {
        let result = self
            .preprocess_before_upload_by_lua(key, source_object, upload_metadata)
            .await;
        if let Err(err) = &result {
            if !is_callback_cancelled(err) {
                error!("Lua script preprocess callback error: {}", err);
            }
        }

        result
    }
}

impl LuaPreprocessCallback {
    // skipcq: RS-R1000
    async fn preprocess_before_upload_by_lua(
        &mut self,
        key: &str,                            // The key of the object being uploaded
        source_object: &GetObjectOutput,      // The source object being uploaded(read only)
        upload_metadata: &mut UploadMetadata, // The metadata for the upload, which can be modified
    ) -> Result<()> {
        self.lua.reset_deadline();

        let source_object_lua = self.lua.get_engine().create_table()?;

        source_object_lua.set("key", key)?;
        source_object_lua.set("accept_ranges", source_object.accept_ranges.clone())?;
        source_object_lua.set("bucket_key_enabled", source_object.bucket_key_enabled)?;
        source_object_lua.set("cache_control", source_object.cache_control.clone())?;
        source_object_lua.set("checksum_crc32", source_object.checksum_crc32.clone())?;
        source_object_lua.set("checksum_crc32_c", source_object.checksum_crc32_c.clone())?;
        source_object_lua.set(
            "checksum_crc64_nvme",
            source_object.checksum_crc64_nvme.clone(),
        )?;
        source_object_lua.set("checksum_sha1", source_object.checksum_sha1.clone())?;
        source_object_lua.set("checksum_sha256", source_object.checksum_sha256.clone())?;
        source_object_lua.set("checksum_md5", source_object.checksum_md5.clone())?;
        source_object_lua.set("checksum_sha512", source_object.checksum_sha512.clone())?;
        source_object_lua.set(
            "checksum_xxhash128",
            source_object.checksum_xxhash128.clone(),
        )?;
        source_object_lua.set("checksum_xxhash3", source_object.checksum_xxhash3.clone())?;
        source_object_lua.set("checksum_xxhash64", source_object.checksum_xxhash64.clone())?;
        source_object_lua.set(
            "checksum_type",
            source_object
                .checksum_type
                .clone()
                .map(|checksum_type| checksum_type.to_string()),
        )?;
        source_object_lua.set(
            "content_disposition",
            source_object.content_disposition.clone(),
        )?;
        source_object_lua.set("content_encoding", source_object.content_encoding.clone())?;
        source_object_lua.set("content_language", source_object.content_language.clone())?;
        source_object_lua.set("content_length", source_object.content_length)?;
        source_object_lua.set("content_range", source_object.content_range.clone())?;
        source_object_lua.set("content_type", source_object.content_type.clone())?;
        source_object_lua.set("e_tag", source_object.e_tag.clone())?;
        source_object_lua.set("expires_string", source_object.expires_string.clone())?;
        source_object_lua.set(
            "last_modified",
            source_object
                .last_modified
                .map(|last_modified| last_modified.to_string()),
        )?;
        let metadata = self.lua.get_engine().create_table()?;
        for (key, value) in source_object
            .metadata
            .clone()
            .unwrap_or_default()
            .into_iter()
        {
            metadata.set(key, value)?;
        }
        source_object_lua.set("metadata", metadata)?;
        source_object_lua.set("missing_meta", source_object.missing_meta)?;
        source_object_lua.set(
            "object_lock_legal_hold_status",
            source_object
                .object_lock_legal_hold_status
                .clone()
                .map(|status| status.to_string()),
        )?;
        source_object_lua.set(
            "object_lock_mode",
            source_object
                .object_lock_mode
                .clone()
                .map(|mode| mode.to_string()),
        )?;
        source_object_lua.set(
            "object_lock_retain_until_date",
            source_object
                .object_lock_retain_until_date
                .map(|date| date.to_string()),
        )?;
        source_object_lua.set("parts_count", source_object.parts_count)?;
        source_object_lua.set(
            "replication_status",
            source_object
                .replication_status
                .clone()
                .map(|status| status.to_string()),
        )?;
        source_object_lua.set(
            "request_charged",
            source_object
                .request_charged
                .clone()
                .map(|payer| payer.to_string()),
        )?;
        source_object_lua.set("restore", source_object.restore.clone())?;
        source_object_lua.set(
            "server_side_encryption",
            source_object
                .server_side_encryption
                .clone()
                .map(|encryption| encryption.to_string()),
        )?;
        source_object_lua.set(
            "sse_customer_algorithm",
            source_object.sse_customer_algorithm.clone(),
        )?;
        source_object_lua.set(
            "sse_customer_key_md5",
            source_object.sse_customer_key_md5.clone(),
        )?;
        source_object_lua.set("ssekms_key_id", source_object.ssekms_key_id.clone())?;
        source_object_lua.set(
            "storage_class",
            source_object
                .storage_class
                .clone()
                .map(|class| class.to_string()),
        )?;
        source_object_lua.set("tag_count", source_object.tag_count)?;
        source_object_lua.set("version_id", source_object.version_id.clone())?;
        source_object_lua.set(
            "website_redirect_location",
            source_object.website_redirect_location.clone(),
        )?;

        let upload_metadata_lua = self.lua.get_engine().create_table()?;
        upload_metadata_lua.set(
            "acl",
            upload_metadata.acl.clone().map(|acl| acl.to_string()),
        )?;
        upload_metadata_lua.set("cache_control", upload_metadata.cache_control.clone())?;
        upload_metadata_lua.set(
            "content_disposition",
            upload_metadata.content_disposition.clone(),
        )?;
        upload_metadata_lua.set("content_encoding", upload_metadata.content_encoding.clone())?;
        upload_metadata_lua.set("content_language", upload_metadata.content_language.clone())?;
        upload_metadata_lua.set("content_type", upload_metadata.content_type.clone())?;
        upload_metadata_lua.set(
            "expires_string",
            upload_metadata.expires.map(|expires| expires.to_string()),
        )?;
        let new_metadata = self.lua.get_engine().create_table()?;
        for (key, value) in upload_metadata
            .metadata
            .clone()
            .unwrap_or_default()
            .into_iter()
        {
            new_metadata.set(key, value)?;
        }
        upload_metadata_lua.set("metadata", new_metadata)?;
        upload_metadata_lua.set(
            "request_payer",
            upload_metadata
                .request_payer
                .clone()
                .map(|payer| payer.to_string()),
        )?;
        upload_metadata_lua.set(
            "storage_class",
            upload_metadata
                .storage_class
                .clone()
                .map(|class| class.to_string()),
        )?;
        upload_metadata_lua.set(
            "website_redirect_location",
            upload_metadata.website_redirect_location.clone(),
        )?;
        upload_metadata_lua.set("tagging", upload_metadata.tagging.clone())?;

        let func: mlua::Function = self.lua.get_engine().globals().get("preprocess_callback")?;
        let (result, modified_update_metadata): (bool, mlua::Table) = func
            .call_async((source_object_lua, upload_metadata_lua))
            .await?;

        let acl: Option<ObjectCannedAcl> =
            // skipcq: RS-W1006
            match get_optional_field::<String>(&modified_update_metadata, "acl")? {
                Some(acl_str) => acl_str
                    .parse::<ObjectCannedAcl>()
                    .context("acl parse error")?
                    .into(),
                None => None,
            };
        if let Some(acl) = &acl {
            // skipcq: RS-W1006
            #[allow(clippy::single_match)]
            match acl {
                #[allow(deprecated)]
                ObjectCannedAcl::Unknown(_) => {
                    error!("Lua preprocess callback returned an unknown ACL: {:?}", acl);
                    return Err(anyhow::Error::from(PreprocessError::Other(
                        "Unknown ACL".to_string(),
                    )));
                }
                _ => {}
            }
        }
        upload_metadata.acl = acl;
        upload_metadata.cache_control =
            get_optional_field(&modified_update_metadata, "cache_control")?;
        upload_metadata.content_disposition =
            get_optional_field(&modified_update_metadata, "content_disposition")?;
        upload_metadata.content_encoding =
            get_optional_field(&modified_update_metadata, "content_encoding")?;
        upload_metadata.content_language =
            get_optional_field(&modified_update_metadata, "content_language")?;
        upload_metadata.content_type =
            get_optional_field(&modified_update_metadata, "content_type")?;

        let expires: Option<DateTime> =
            match get_optional_field::<String>(&modified_update_metadata, "expires_string")? {
                Some(expires_str) => Some(
                    DateTime::from_str(&expires_str, DateTimeFormat::DateTime)
                        .context("expires_string parse error")?,
                ),
                None => None,
            };
        upload_metadata.expires = expires;
        let metadata_lua: Option<mlua::Table> =
            get_optional_field(&modified_update_metadata, "metadata")?;
        if let Some(metadata_table) = metadata_lua {
            let mut metadata: HashMap<String, String> = HashMap::new();
            for pair in metadata_table.pairs::<String, String>() {
                let (key, value) = pair?;
                metadata.insert(key, value);
            }
            upload_metadata.metadata = Some(metadata);
        } else {
            upload_metadata.metadata = None;
        }

        let request_payer: Option<RequestPayer> =
            match get_optional_field::<String>(&modified_update_metadata, "request_payer")? {
                Some(payer_str) => Some(
                    payer_str
                        .parse::<RequestPayer>()
                        .context("request_payer parse error")?,
                ),
                None => None,
            };
        if let Some(request_payer) = &request_payer {
            // skipcq: RS-W1006
            #[allow(clippy::single_match)]
            match request_payer {
                #[allow(deprecated)]
                RequestPayer::Unknown(_) => {
                    error!(
                        "Lua preprocess callback returned an unknown RequestPayer: {:?}",
                        request_payer
                    );
                    return Err(anyhow::Error::from(PreprocessError::Other(
                        "Unknown RequestPayer".to_string(),
                    )));
                }
                _ => {}
            }
        }
        upload_metadata.request_payer = request_payer;
        let storage_class: Option<StorageClass> =
            match get_optional_field::<String>(&modified_update_metadata, "storage_class")? {
                Some(class_str) => Some(
                    class_str
                        .parse::<StorageClass>()
                        .context("storage_class parse error")?,
                ),
                None => None,
            };
        if let Some(storage_class) = &storage_class {
            // skipcq: RS-W1006
            #[allow(clippy::single_match)]
            match storage_class {
                #[allow(deprecated)]
                StorageClass::Unknown(_) => {
                    error!(
                        "Lua preprocess callback returned an unknown StorageClass: {:?}",
                        storage_class
                    );
                    return Err(anyhow::Error::from(PreprocessError::Other(
                        "Unknown StorageClass".to_string(),
                    )));
                }
                _ => {}
            }
        }
        upload_metadata.storage_class = storage_class;

        upload_metadata.website_redirect_location =
            get_optional_field(&modified_update_metadata, "website_redirect_location")?;
        upload_metadata.tagging = get_optional_field(&modified_update_metadata, "tagging")?;

        trace!(
            "lua preprocess_callback upload_metadata: {:?}",
            upload_metadata
        );
        trace!("lua preprocess_callback result: {:?}", result);

        if !result {
            return Err(anyhow::Error::from(PreprocessError::Cancelled));
        }

        Ok(())
    }
}

// Reads an optional field from the table returned by the Lua preprocess callback.
// Only nil is treated as None; a value of the wrong type is an error so that the
// upload fails instead of silently clearing the field.
fn get_optional_field<T: mlua::FromLua>(table: &mlua::Table, name: &str) -> Result<Option<T>> {
    table
        .get::<Option<T>>(name)
        .with_context(|| format!("preprocess_callback returned an invalid value for '{name}'"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_s3::types::{
        ChecksumType, ObjectLockLegalHoldStatus, ObjectLockMode, ReplicationStatus, RequestCharged,
        ServerSideEncryption,
    };

    #[tokio::test]
    async fn create_callback() {
        let _callback = LuaPreprocessCallback::new(8 * 1024 * 1024, false, false, 0);
        let _callback = LuaPreprocessCallback::new(8 * 1024 * 1024, true, false, 0);
        let _callback = LuaPreprocessCallback::new(0, true, true, 0);
    }

    #[tokio::test]
    async fn preprocess_before_upload_with_all_fields() {
        let mut callback = LuaPreprocessCallback::new(8 * 1024 * 1024, false, false, 5000);
        callback
            .load_and_compile("./test_data/script/preprocess_callback.lua")
            .unwrap();

        // Every optional field is populated so the field-conversion closures execute.
        let source_object = GetObjectOutput::builder()
            .accept_ranges("bytes")
            .bucket_key_enabled(true)
            .cache_control("no-cache")
            .checksum_crc32("crc32")
            .checksum_crc32_c("crc32c")
            .checksum_crc64_nvme("crc64")
            .checksum_sha1("sha1")
            .checksum_sha256("sha256")
            .checksum_md5("md5")
            .checksum_sha512("sha512")
            .checksum_xxhash128("xxhash128")
            .checksum_xxhash3("xxhash3")
            .checksum_xxhash64("xxhash64")
            .checksum_type(ChecksumType::FullObject)
            .content_disposition("attachment")
            .content_encoding("deflate")
            .content_language("en-US")
            .content_length(6)
            .content_range("bytes 0-5/6")
            .content_type("text/plain")
            .e_tag("e_tag")
            .expires_string("2055-05-20T00:00:00.000Z")
            .last_modified(DateTime::from_secs(1))
            .metadata("key1", "value1")
            .missing_meta(0)
            .object_lock_legal_hold_status(ObjectLockLegalHoldStatus::On)
            .object_lock_mode(ObjectLockMode::Governance)
            .object_lock_retain_until_date(DateTime::from_secs(2))
            .parts_count(1)
            .replication_status(ReplicationStatus::Complete)
            .request_charged(RequestCharged::Requester)
            .restore("restore")
            .server_side_encryption(ServerSideEncryption::Aes256)
            .sse_customer_algorithm("AES256")
            .sse_customer_key_md5("md5")
            .ssekms_key_id("kms_key")
            .storage_class(StorageClass::Standard)
            .tag_count(1)
            .version_id("version1")
            .website_redirect_location("/redirect")
            .build();

        // The upload metadata is also fully populated to exercise its closures.
        let mut metadata = UploadMetadata {
            acl: Some(ObjectCannedAcl::Private),
            cache_control: Some("no-cache".to_string()),
            content_disposition: Some("attachment".to_string()),
            content_encoding: Some("deflate".to_string()),
            content_language: Some("en-US".to_string()),
            content_type: Some("text/plain".to_string()),
            expires: Some(DateTime::from_secs(3)),
            metadata: Some(HashMap::from([(
                "existing".to_string(),
                "value".to_string(),
            )])),
            request_payer: Some(RequestPayer::Requester),
            storage_class: Some(StorageClass::Standard),
            website_redirect_location: Some("/redirect".to_string()),
            tagging: Some("tag1=value1".to_string()),
        };

        callback
            .preprocess_before_upload("key1", &source_object, &mut metadata)
            .await
            .unwrap();

        // The lua script updates the metadata fields.
        assert_eq!(metadata.cache_control.unwrap(), "s-maxage=1604800");
        assert_eq!(metadata.content_type.unwrap(), "application/vnd.ms-excel");
    }

    // The script copies each checksum field into the user-defined metadata,
    // so a field passed to Lua under a wrong name or with a wrong value is detected.
    #[tokio::test]
    async fn preprocess_before_upload_checksum_fields_visible_from_lua() {
        let mut callback = LuaPreprocessCallback::new(8 * 1024 * 1024, false, false, 5000);
        callback
            .load_and_compile("./test_data/script/preprocess_callback_checksums.lua")
            .unwrap();

        let source_object = GetObjectOutput::builder()
            .checksum_crc32("crc32")
            .checksum_crc32_c("crc32c")
            .checksum_crc64_nvme("crc64nvme")
            .checksum_sha1("sha1")
            .checksum_sha256("sha256")
            .checksum_md5("md5")
            .checksum_sha512("sha512")
            .checksum_xxhash128("xxhash128")
            .checksum_xxhash3("xxhash3")
            .checksum_xxhash64("xxhash64")
            .checksum_type(ChecksumType::FullObject)
            .build();

        let mut metadata = UploadMetadata {
            acl: None,
            cache_control: None,
            content_disposition: None,
            content_encoding: None,
            content_language: None,
            content_type: None,
            expires: None,
            metadata: None,
            request_payer: None,
            storage_class: None,
            website_redirect_location: None,
            tagging: None,
        };

        callback
            .preprocess_before_upload("key1", &source_object, &mut metadata)
            .await
            .unwrap();

        let metadata = metadata.metadata.unwrap();
        let expected = HashMap::from([
            ("checksum_crc32".to_string(), "crc32".to_string()),
            ("checksum_crc32_c".to_string(), "crc32c".to_string()),
            ("checksum_crc64_nvme".to_string(), "crc64nvme".to_string()),
            ("checksum_sha1".to_string(), "sha1".to_string()),
            ("checksum_sha256".to_string(), "sha256".to_string()),
            ("checksum_md5".to_string(), "md5".to_string()),
            ("checksum_sha512".to_string(), "sha512".to_string()),
            ("checksum_xxhash128".to_string(), "xxhash128".to_string()),
            ("checksum_xxhash3".to_string(), "xxhash3".to_string()),
            ("checksum_xxhash64".to_string(), "xxhash64".to_string()),
            ("checksum_type".to_string(), "FULL_OBJECT".to_string()),
        ]);
        assert_eq!(metadata, expected);
    }

    fn empty_upload_metadata() -> UploadMetadata {
        UploadMetadata {
            acl: None,
            cache_control: Some("no-cache".to_string()),
            content_disposition: None,
            content_encoding: None,
            content_language: None,
            content_type: None,
            expires: None,
            metadata: None,
            request_payer: None,
            storage_class: None,
            website_redirect_location: None,
            tagging: Some("tag1=value1".to_string()),
        }
    }

    async fn run_preprocess_script(script: &str) -> (Result<()>, UploadMetadata) {
        let callback_script = format!(
            "function preprocess_callback(source_object, upload_metadata)\n{script}\nreturn true, upload_metadata\nend"
        );
        let mut callback = LuaPreprocessCallback::new(8 * 1024 * 1024, false, false, 5000);
        callback.lua.load_and_compile(&callback_script).unwrap();

        let source_object = GetObjectOutput::builder().build();
        let mut metadata = empty_upload_metadata();
        let result = callback
            .preprocess_before_upload("key1", &source_object, &mut metadata)
            .await;
        (result, metadata)
    }

    #[tokio::test]
    async fn preprocess_wrong_typed_fields_return_error() {
        let cases = [
            "upload_metadata.tagging = {a = \"b\"}",
            "upload_metadata.cache_control = true",
            "upload_metadata.content_disposition = {}",
            "upload_metadata.content_encoding = false",
            "upload_metadata.content_language = {}",
            "upload_metadata.content_type = true",
            "upload_metadata.website_redirect_location = {}",
            "upload_metadata.acl = true",
            "upload_metadata.expires_string = {}",
            "upload_metadata.request_payer = true",
            "upload_metadata.storage_class = {}",
            "upload_metadata.metadata = \"not a table\"",
        ];
        for case in cases {
            let (result, _) = run_preprocess_script(case).await;
            let err = result.expect_err(case);
            assert!(!is_callback_cancelled(&err), "{case}: {err:?}");
        }
    }

    #[tokio::test]
    async fn preprocess_nil_fields_clear_values() {
        let (result, metadata) = run_preprocess_script(
            "upload_metadata.tagging = nil\nupload_metadata.cache_control = nil",
        )
        .await;
        result.unwrap();
        assert!(metadata.tagging.is_none());
        assert!(metadata.cache_control.is_none());
    }

    #[tokio::test]
    async fn preprocess_unmodified_fields_are_kept() {
        let (result, metadata) = run_preprocess_script("").await;
        result.unwrap();
        assert_eq!(metadata.tagging.unwrap(), "tag1=value1");
        assert_eq!(metadata.cache_control.unwrap(), "no-cache");
    }
}
