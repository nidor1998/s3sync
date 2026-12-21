#[cfg(test)]
mod tests {
    use crate::config::args::*;

    #[test]
    fn with_default_value_local_to_s3() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-profile",
            "target_profile",
            "./test_data/source/",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert!(config.enable_default_checksum);
        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert_eq!(config.additional_checksum_mode, None);
        assert_eq!(config.full_object_checksum, true);
    }

    #[test]
    fn with_default_value_s3_to_s3() {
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

        assert!(config.enable_default_checksum);
        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert_eq!(config.full_object_checksum, true);
    }

    #[test]
    fn with_default_value_s3_to_local() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "s3://source-bucket/source_key",
            "./test_data/target/",
        ];

        let config = build_config_from_args(args).unwrap();

        assert!(config.enable_default_checksum);
        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
    }

    #[test]
    fn with_custom_value_local_to_s3() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-profile",
            "target_profile",
            "--disable-default-checksum",
            "./test_data/source/",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert!(!config.enable_default_checksum);
        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, None);
        assert_eq!(config.full_object_checksum, false);
    }

    #[test]
    fn with_custom_value_s3_to_s3() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--disable-default-checksum",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert!(!config.enable_default_checksum);
        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, None);
        assert_eq!(config.full_object_checksum, false);
    }

    #[test]
    fn with_custom_value_s3_to_local() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--disable-default-checksum",
            "s3://source-bucket/source_key",
            "./test_data/target/",
        ];

        let config = build_config_from_args(args).unwrap();

        assert!(!config.enable_default_checksum);
        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, None);
    }

    #[test]
    fn with_default_value_local_to_s3_sha256() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-profile",
            "target_profile",
            "--additional-checksum-algorithm",
            "SHA256",
            "./test_data/source/",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert!(!config.enable_default_checksum);
        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Sha256)
        );
        assert_eq!(config.additional_checksum_mode, None);
        assert_eq!(config.full_object_checksum, false);
    }

    #[test]
    fn with_default_value_s3_to_s3_sha256() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--additional-checksum-algorithm",
            "SHA256",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert!(!config.enable_default_checksum);
        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Sha256)
        );
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert_eq!(config.full_object_checksum, false);
    }

    #[test]
    fn with_default_value_local_to_s3_with_custom_endpoint() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-endpoint-url",
            "https://custom-endpoint.com",
            "--target-profile",
            "target_profile",
            "./test_data/source/",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert!(!config.enable_default_checksum);
        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, None);
        assert_eq!(config.full_object_checksum, false);
    }

    #[test]
    fn with_default_value_s3_to_s3_with_custom_endpoint_both() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-endpoint-url",
            "https://custom-endpoint.com",
            "--target-endpoint-url",
            "https://custom-endpoint.com",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert!(!config.enable_default_checksum);
        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, None);
        assert_eq!(config.full_object_checksum, false);
    }

    #[test]
    fn with_default_value_s3_to_s3_with_custom_endpoint_source() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-endpoint-url",
            "https://custom-endpoint.com",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert!(!config.enable_default_checksum);
        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, None);
        assert_eq!(config.full_object_checksum, false);
    }

    #[test]
    fn with_default_value_s3_to_s3_with_custom_endpoint_target() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-endpoint-url",
            "https://custom-endpoint.com",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert!(!config.enable_default_checksum);
        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, None);
        assert_eq!(config.full_object_checksum, false);
    }

    #[test]
    fn with_default_value_s3_to_local_with_custom_endpoint() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-endpoint-url",
            "https://custom-endpoint.com",
            "--source-profile",
            "source_profile",
            "s3://source-bucket/source_key",
            "./test_data/target/",
        ];

        let config = build_config_from_args(args).unwrap();

        assert!(!config.enable_default_checksum);
        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, None);
    }

    #[tokio::test]
    async fn custom_endpoint_disables_default_checksum_local_to_s3() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-profile",
            "target_profile",
            "./test_data/source/",
            "s3://target-bucket/target_key",
        ];

        let mut config = build_config_from_args(args).unwrap();
        assert!(config.enable_default_checksum);

        // Simulates an endpoint URL that is not given by the arguments.
        config.target_client_config.as_mut().unwrap().endpoint_url =
            Some("https://my.endpoint.local".to_string());
        config.disable_default_checksum_if_custom_endpoint().await;

        assert!(!config.enable_default_checksum);
        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, None);
        assert!(!config.full_object_checksum);
        assert_eq!(
            config
                .target_client_config
                .unwrap()
                .request_checksum_calculation,
            RequestChecksumCalculation::WhenRequired
        );
    }

    #[tokio::test]
    async fn custom_endpoint_of_local_side_keeps_default_checksum() {
        // The client config of a local source or target is never used, so an endpoint URL
        // it resolves (e.g. from the default profile) must not turn the default checksum off.
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "--target-region",
            "us-east-1",
            "./test_data/source/",
            "s3://target-bucket/target_key",
        ];

        let mut config = build_config_from_args(args).unwrap();
        assert!(config.enable_default_checksum);
        let additional_checksum_algorithm = config.additional_checksum_algorithm.clone();

        config.source_client_config.as_mut().unwrap().endpoint_url =
            Some("https://my.endpoint.local".to_string());
        config.disable_default_checksum_if_custom_endpoint().await;

        assert!(config.enable_default_checksum);
        assert_eq!(
            config.additional_checksum_algorithm,
            additional_checksum_algorithm
        );

        let args = vec![
            "s3sync",
            "--source-access-key",
            "source_access_key",
            "--source-secret-access-key",
            "source_secret_access_key",
            "--source-region",
            "us-east-1",
            "s3://source-bucket/source_key",
            "./test_data/target/",
        ];

        let mut config = build_config_from_args(args).unwrap();
        assert!(config.additional_checksum_mode_by_default);

        config.target_client_config.as_mut().unwrap().endpoint_url =
            Some("https://my.endpoint.local".to_string());
        config.disable_default_checksum_if_custom_endpoint().await;

        assert!(config.additional_checksum_mode_by_default);
        assert!(config.additional_checksum_mode.is_some());
    }

    #[tokio::test]
    async fn custom_endpoint_disables_default_checksum_s3_to_s3() {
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

        let mut config = build_config_from_args(args).unwrap();
        assert!(config.enable_default_checksum);
        assert!(config.additional_checksum_mode_by_default);

        config.source_client_config.as_mut().unwrap().endpoint_url =
            Some("https://my.endpoint.local".to_string());
        config.disable_default_checksum_if_custom_endpoint().await;

        assert!(!config.enable_default_checksum);
        assert!(!config.additional_checksum_mode_by_default);
        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, None);
        assert!(!config.full_object_checksum);
    }

    #[tokio::test]
    async fn custom_endpoint_keeps_explicit_checksum_options() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--enable-additional-checksum",
            "--additional-checksum-algorithm",
            "SHA256",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let mut config = build_config_from_args(args).unwrap();
        assert!(!config.enable_default_checksum);
        assert!(!config.additional_checksum_mode_by_default);

        config.target_client_config.as_mut().unwrap().endpoint_url =
            Some("https://my.endpoint.local".to_string());
        config.disable_default_checksum_if_custom_endpoint().await;

        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Sha256)
        );
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert_eq!(
            config
                .target_client_config
                .unwrap()
                .request_checksum_calculation,
            RequestChecksumCalculation::WhenSupported
        );
    }

    #[tokio::test]
    async fn custom_endpoint_keeps_explicit_algorithm_and_drops_default_mode() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--additional-checksum-algorithm",
            "SHA256",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let mut config = build_config_from_args(args).unwrap();
        assert!(!config.enable_default_checksum);
        assert!(config.additional_checksum_mode_by_default);

        config.target_client_config.as_mut().unwrap().endpoint_url =
            Some("https://my.endpoint.local".to_string());
        config.disable_default_checksum_if_custom_endpoint().await;

        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Sha256)
        );
        assert_eq!(config.additional_checksum_mode, None);
    }

    #[test]
    fn with_default_value_express_onezone_to_s3() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "s3://source-bucket--usw2-az1--x-s3/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        // The default algorithm applies to the standard target, so the flag is on.
        assert!(config.enable_default_checksum);
        assert!(!config.additional_checksum_mode_by_default);
        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert_eq!(config.full_object_checksum, true);
    }

    #[test]
    fn with_disable_default_checksum_express_onezone_to_s3() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--disable-default-checksum",
            "s3://source-bucket--usw2-az1--x-s3/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert!(!config.enable_default_checksum);
        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
    }

    #[tokio::test]
    async fn custom_endpoint_disables_default_checksum_express_onezone_to_s3() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "s3://source-bucket--usw2-az1--x-s3/source_key",
            "s3://target-bucket/target_key",
        ];

        let mut config = build_config_from_args(args).unwrap();
        assert!(config.enable_default_checksum);

        config.target_client_config.as_mut().unwrap().endpoint_url =
            Some("https://my.endpoint.local".to_string());
        config.disable_default_checksum_if_custom_endpoint().await;

        assert!(!config.enable_default_checksum);
        assert_eq!(config.additional_checksum_algorithm, None);
        assert!(!config.full_object_checksum);
        // The mode comes from the Express One Zone source, not from the default.
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert_eq!(
            config
                .target_client_config
                .unwrap()
                .request_checksum_calculation,
            RequestChecksumCalculation::WhenRequired
        );
    }

    fn init_dummy_tracing_subscriber() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter("dummy=trace")
            .try_init();
    }
}
