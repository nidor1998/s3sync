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

// Only the options for connecting to the storages, performance, encryption, logging, retries and
// timeouts are read from the environment. The others decide what is synced, verified or deleted, so
// a variable set for an unrelated purpose must not silently change them.
#[test]
fn only_options_of_allowed_categories_are_read_from_env() {
    use super::*;
    use clap::CommandFactory;

    const ENV_CATEGORIES: [&str; 8] = [
        "AWS Configuration",
        "Source Options",
        "Target Options",
        "Performance",
        "Encryption",
        "Tracing/Logging",
        "Retry Options",
        "Timeout Options",
    ];
    // The variable name SSE is too generic. AWS_CONFIG_FILE and AWS_SHARED_CREDENTIALS_FILE are read
    // by the SDK itself, which expands `~` and ignores a missing file.
    const NO_ENV_OPTIONS: [&str; 3] = ["sse", "aws_config_file", "aws_shared_credentials_file"];

    for arg in CLIArgs::command().get_arguments() {
        let name = arg.get_id().as_str();
        let expected = arg
            .get_help_heading()
            .is_some_and(|heading| ENV_CATEGORIES.contains(&heading))
            && !NO_ENV_OPTIONS.contains(&name);
        assert_eq!(
            arg.get_env().is_some(),
            expected,
            "unexpected environment variable support of option {name}"
        );
    }
}
