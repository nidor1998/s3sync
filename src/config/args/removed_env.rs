use std::ffi::OsString;

/// Environment variables that were read into the options of the same name up to v1.66.0.
///
/// Ignoring them could silently make s3sync transfer or delete more objects than before (e.g.
/// without `MAX_DELETE` or `FILTER_EXCLUDE_REGEX`), so they are rejected instead.
///
/// `AWS_CONFIG_FILE` and `AWS_SHARED_CREDENTIALS_FILE` are not included, because the AWS SDK still
/// reads them. `AWS_MAX_ATTEMPTS` is not included either, because it is a standard AWS SDK variable
/// that is often set for other tools, and ignoring it only changes the number of retries.
pub(super) const REMOVED_ENV_VARS: &[&str] = &[
    "SHOW_NO_PROGRESS",
    "SERVER_SIDE_COPY",
    "FILTER_MTIME_BEFORE",
    "FILTER_MTIME_AFTER",
    "FILTER_SMALLER_SIZE",
    "FILTER_LARGER_SIZE",
    "FILTER_INCLUDE_REGEX",
    "FILTER_EXCLUDE_REGEX",
    "FILTER_INCLUDE_CONTENT_TYPE_REGEX",
    "FILTER_EXCLUDE_CONTENT_TYPE_REGEX",
    "FILTER_INCLUDE_METADATA_REGEX",
    "FILTER_EXCLUDE_METADATA_REGEX",
    "FILTER_INCLUDE_TAG_REGEX",
    "FILTER_EXCLUDE_TAG_REGEX",
    "REMOVE_MODIFIED_FILTER",
    "CHECK_SIZE",
    "CHECK_ETAG",
    "CHECK_MTIME_AND_ETAG",
    "CHECK_ADDITIONAL_CHECKSUM",
    "CHECK_MTIME_AND_ADDITIONAL_CHECKSUM",
    "ADDITIONAL_CHECKSUM_ALGORITHM",
    "FULL_OBJECT_CHECKSUM",
    "ENABLE_ADDITIONAL_CHECKSUM",
    "DISABLE_DEFAULT_CHECKSUM",
    "DISABLE_MULTIPART_VERIFY",
    "DISABLE_ETAG_VERIFY",
    "DISABLE_ADDITIONAL_CHECKSUM_VERIFY",
    "MULTIPART_THRESHOLD",
    "MULTIPART_CHUNKSIZE",
    "AUTO_CHUNKSIZE",
    "WEBSITE_REDIRECT",
    "NO_SYNC_SYSTEM_METADATA",
    "NO_SYNC_USER_DEFINED_METADATA",
    "DISABLE_TAGGING",
    "SYNC_LATEST_TAGGING",
    "ENABLE_SYNC_OBJECT_ANNOTATIONS",
    "DISABLE_CHECK_ANNOTATION_ETAG",
    "SYNC_LATEST_OBJECT_ANNOTATIONS",
    "ENABLE_VERSIONING",
    "POINT_IN_TIME",
    "REPORT_SYNC_STATUS",
    "REPORT_METADATA_SYNC_STATUS",
    "REPORT_TAGGING_SYNC_STATUS",
    "REPORT_ANNOTATIONS_SYNC_STATUS",
    "JSON_TRACING",
    "AWS_SDK_TRACING",
    "SPAN_EVENTS_TRACING",
    "DISABLE_COLOR_TRACING",
    "TRACING_STDERR",
    "INITIAL_BACKOFF_MILLISECONDS",
    "FORCE_RETRY_COUNT",
    "FORCE_RETRY_INTERVAL_MILLISECONDS",
    "OPERATION_TIMEOUT_MILLISECONDS",
    "OPERATION_ATTEMPT_TIMEOUT_MILLISECONDS",
    "CONNECT_TIMEOUT_MILLISECONDS",
    "READ_TIMEOUT_MILLISECONDS",
    "WARN_AS_ERROR",
    "IGNORE_SYMLINKS",
    "HEAD_EACH_TARGET",
    "NO_GUESS_MIME_TYPE",
    "MAX_KEYS",
    "PUT_LAST_MODIFIED_METADATA",
    "AUTO_COMPLETE_SHELL",
    "DISABLE_STALLED_STREAM_PROTECTION",
    "DISABLE_PAYLOAD_SIGNING",
    "DISABLE_CONTENT_MD5_HEADER",
    "DISABLE_EXPRESS_ONE_ZONE_ADDITIONAL_CHECKSUM",
    "DELETE_EXCLUDED",
    "COPY_SOURCE_IF_MATCH",
    "DISABLE_MULTIPART_SOURCE_IF_MATCH",
    "MAX_DELETE",
    "IGNORE_GLACIER_WARNINGS",
    #[cfg(feature = "lua_support")]
    "PREPROCESS_CALLBACK_LUA_SCRIPT",
    #[cfg(feature = "lua_support")]
    "EVENT_CALLBACK_LUA_SCRIPT",
    #[cfg(feature = "lua_support")]
    "FILTER_CALLBACK_LUA_SCRIPT",
    #[cfg(feature = "lua_support")]
    "ALLOW_LUA_OS_LIBRARY",
    #[cfg(feature = "lua_support")]
    "LUA_VM_MEMORY_LIMIT",
    #[cfg(feature = "lua_support")]
    "LUA_CALLBACK_TIMEOUT_MILLISECONDS",
    #[cfg(feature = "lua_support")]
    "ALLOW_LUA_UNSAFE_VM",
];

/// Return an error if any removed environment variable is set, whatever its value is.
///
/// Values are not included in the error, because they may be sensitive.
pub(super) fn check_removed_env_vars(
    get_env: impl Fn(&str) -> Option<OsString>,
) -> Result<(), String> {
    let specified: Vec<String> = REMOVED_ENV_VARS
        .iter()
        .filter(|name| get_env(name).is_some())
        .map(|name| format!("  {name} ({})", option_name(name)))
        .collect();

    if specified.is_empty() {
        return Ok(());
    }

    Err(format!(
        "the following environment variables are no longer supported:\n{}\n\n\
         Unset them, and specify the options on the command line instead if needed.\n",
        specified.join("\n")
    ))
}

fn option_name(env_name: &str) -> String {
    format!("--{}", env_name.to_lowercase().replace('_', "-"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_removed_env_var_is_accepted() {
        assert!(check_removed_env_vars(|_| None).is_ok());
    }

    #[test]
    fn each_removed_env_var_is_rejected() {
        for name in REMOVED_ENV_VARS {
            let error =
                check_removed_env_vars(|env| (env == *name).then(|| OsString::from("false")))
                    .unwrap_err();
            assert!(error.contains(&format!("  {name} ({})\n", option_name(name))));
        }
    }

    // The error message tells the user to use these options.
    #[test]
    fn removed_env_vars_match_options_not_read_from_env() {
        use crate::config::args::CLIArgs;
        use clap::CommandFactory;

        let command = CLIArgs::command();
        for name in REMOVED_ENV_VARS {
            let option = option_name(name);
            let arg = command
                .get_arguments()
                .find(|arg| arg.get_long() == option.strip_prefix("--"))
                .unwrap_or_else(|| panic!("option {option} not found"));
            assert!(arg.get_env().is_none(), "{option} is read from {name}");
        }
    }
}
