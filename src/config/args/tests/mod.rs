mod build_config;
mod options;
mod parse_credentials;
mod parse_storage;

#[test]
fn is_express_onezone_storage_test() {
    use super::*;

    assert!(is_express_onezone_storage("bucket--x-s3"));
    assert!(is_express_onezone_storage("bucket--xa-s3"));

    assert!(!is_express_onezone_storage("bucket-x-s3"));
    assert!(!is_express_onezone_storage("bucket--x-s3s"));
    assert!(!is_express_onezone_storage("bucket"));
}

// These option names are too generic to be read from the environment: a variable such as
// DELETE, DRY_RUN or CONTENT_TYPE may be set by a shell, a CI system or another tool for an
// unrelated purpose, and would silently change what s3sync does.
#[test]
fn generic_option_names_are_not_read_from_env() {
    use super::*;
    use clap::CommandFactory;

    const NO_ENV_OPTIONS: [&str; 14] = [
        "dry_run",
        "delete",
        "metadata",
        "acl",
        "sse",
        "expires",
        "tagging",
        "content_type",
        "content_encoding",
        "content_language",
        "content_disposition",
        "cache_control",
        "if_match",
        "if_none_match",
    ];

    let command = CLIArgs::command();
    for name in NO_ENV_OPTIONS {
        let arg = command
            .get_arguments()
            .find(|arg| arg.get_id() == name)
            .unwrap_or_else(|| panic!("option {name} not found"));
        assert!(
            arg.get_env().is_none(),
            "option {name} must not be read from an environment variable"
        );
    }
}
