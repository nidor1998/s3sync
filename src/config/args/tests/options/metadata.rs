#[cfg(test)]
mod tests {
    use crate::config::args::*;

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

        assert!(config.metadata.is_none());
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
            "--metadata",
            "key1=value1,key2=value2",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert_eq!(config.metadata.as_ref().unwrap().len(), 2);
        assert_eq!(
            config.metadata.as_ref().unwrap().get("key1").unwrap(),
            "value1"
        );
        assert_eq!(
            config.metadata.as_ref().unwrap().get("key2").unwrap(),
            "value2"
        );
    }

    #[test]
    fn with_custom_value_error() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--metadata",
            "key1",
            "s3://source-bucket/source_key",
            "./test_data/source/",
        ];

        let config = build_config_from_args(args);

        assert!(config.is_err());
    }

    #[test]
    fn with_custom_value_local_target_conflict() {
        init_dummy_tracing_subscriber();

        // A well-formed value must still be rejected for a local target, because metadata
        // cannot be set on local files.
        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--metadata",
            "key1=value1,key2=value2",
            "s3://source-bucket/source_key",
            "./test_data/source/",
        ];

        let config = build_config_from_args(args);

        assert!(config.is_err());
        assert_eq!(
            config.err().unwrap(),
            TARGET_LOCAL_STORAGE_SPECIFIED_WITH_METADATA_OPTION
        );
    }

    fn init_dummy_tracing_subscriber() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter("dummy=trace")
            .try_init();
    }
}
