#[cfg(test)]
mod tests {
    use crate::config::args::*;
    use crate::types::datetime::Rfc3339Ext;

    #[test]
    fn with_default_value() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert!(config.point_in_time.is_none());
    }

    #[test]
    fn with_custom_value() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--point-in-time",
            "2023-10-01T12:00:00Z",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert_eq!(
            config.point_in_time.unwrap().to_rfc3339(),
            "2023-10-01T12:00:00+00:00"
        );
    }

    #[test]
    fn with_custom_value_with_conflict() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-profile",
            "target_profile",
            "--point-in-time",
            "2023-10-01T12:00:00Z",
            "./test_data/source/dir1",
            "s3://target-bucket/",
        ];

        let config = build_config_from_args(args);

        assert!(config.is_err());
    }

    #[test]
    fn with_custom_value_conflict_express_onezone() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--point-in-time",
            "2023-10-01T12:00:00Z",
            "s3://bucket--x-s3/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args);

        assert!(config.is_err());
    }

    /// Set in the child process that `run_in_child_process` starts.
    const CHILD_PROCESS_ENV_VAR: &str = "S3SYNC_POINT_IN_TIME_TEST_CHILD_PROCESS";

    /// Runs the test `test_name` from this module again in a child process with `envs` set, and
    /// panics if it does not pass there.
    ///
    /// Setting the variables in this process instead would race with the other tests, which
    /// parse arguments on other threads and read the same variables.
    fn run_in_child_process(test_name: &str, envs: &[(&str, &str)]) {
        // module_path!() starts with the crate name, which the test filter does not include.
        let (_, module_path) = module_path!().split_once("::").unwrap();
        let full_test_name = format!("{module_path}::{test_name}");

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([&full_test_name, "--exact", "--test-threads=1"])
            .env(CHILD_PROCESS_ENV_VAR, "1")
            .envs(envs.iter().copied())
            .output()
            .unwrap();

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        // The filter must match exactly one test, so that a renamed test cannot pass silently.
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{full_test_name} failed in a child process\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
    }

    fn is_child_process() -> bool {
        std::env::var_os(CHILD_PROCESS_ENV_VAR).is_some()
    }

    fn point_in_time_args() -> Vec<&'static str> {
        vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--point-in-time",
            "2023-10-01T12:00:00Z",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ]
    }

    #[test]
    fn with_custom_value_sync_latest_options_disabled_by_env() {
        if !is_child_process() {
            run_in_child_process(
                "with_custom_value_sync_latest_options_disabled_by_env",
                &[
                    ("SYNC_LATEST_TAGGING", "false"),
                    ("SYNC_LATEST_OBJECT_ANNOTATIONS", "false"),
                ],
            );
            return;
        }

        init_dummy_tracing_subscriber();

        // clap treats a value from an environment variable as present even when it is false, so
        // a disabled option set in the environment must not be rejected as a conflict.
        let config = build_config_from_args(point_in_time_args()).unwrap();

        assert!(config.point_in_time.is_some());
        assert!(!config.sync_latest_tagging);
        assert!(!config.sync_latest_object_annotations);
    }

    #[test]
    fn with_custom_value_conflict_sync_latest_tagging_enabled_by_env() {
        if !is_child_process() {
            run_in_child_process(
                "with_custom_value_conflict_sync_latest_tagging_enabled_by_env",
                &[("SYNC_LATEST_TAGGING", "true")],
            );
            return;
        }

        init_dummy_tracing_subscriber();

        assert_eq!(
            build_config_from_args(point_in_time_args()).unwrap_err(),
            POINT_IN_TIME_SPECIFIED_WITH_SYNC_LATEST_OPTION
        );
    }

    #[test]
    fn with_custom_value_conflict_sync_latest_object_annotations_enabled_by_env() {
        if !is_child_process() {
            run_in_child_process(
                "with_custom_value_conflict_sync_latest_object_annotations_enabled_by_env",
                &[("SYNC_LATEST_OBJECT_ANNOTATIONS", "true")],
            );
            return;
        }

        init_dummy_tracing_subscriber();

        assert_eq!(
            build_config_from_args(point_in_time_args()).unwrap_err(),
            POINT_IN_TIME_SPECIFIED_WITH_SYNC_LATEST_OPTION
        );
    }

    #[test]
    fn with_custom_value_conflict_sync_latest_tagging() {
        init_dummy_tracing_subscriber();

        // --sync-latest-tagging implicitly enables --head-each-target, which conflicts with
        // --point-in-time.
        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--point-in-time",
            "2023-10-01T12:00:00Z",
            "--sync-latest-tagging",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        assert_eq!(
            build_config_from_args(args).unwrap_err(),
            POINT_IN_TIME_SPECIFIED_WITH_SYNC_LATEST_OPTION
        );
    }

    #[test]
    fn with_custom_value_conflict_sync_latest_object_annotations() {
        init_dummy_tracing_subscriber();

        // --sync-latest-object-annotations implicitly enables --head-each-target, which
        // conflicts with --point-in-time.
        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--point-in-time",
            "2023-10-01T12:00:00Z",
            "--sync-latest-object-annotations",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        assert_eq!(
            build_config_from_args(args).unwrap_err(),
            POINT_IN_TIME_SPECIFIED_WITH_SYNC_LATEST_OPTION
        );
    }

    #[test]
    fn with_invalid_value() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--point-in-time",
            "2030-10-01T12:00:00Z",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args);

        assert!(config.is_err());
    }

    fn init_dummy_tracing_subscriber() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter("dummy=trace")
            .try_init();
    }
}
