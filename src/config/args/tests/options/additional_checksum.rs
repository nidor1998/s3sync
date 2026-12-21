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

        assert!(config.enable_default_checksum);
        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert_eq!(config.full_object_checksum, true);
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
            "--additional-checksum-algorithm",
            "SHA256",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert_eq!(
            config.additional_checksum_algorithm.unwrap(),
            ChecksumAlgorithm::Sha256
        );
    }

    #[test]
    fn with_custom_value_with_error() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--additional-checksum-algorithm",
            "SHA1132",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args);

        assert!(config.is_err());
    }

    #[test]
    fn with_custom_value_with_supported_algorithm_md5() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--additional-checksum-algorithm",
            "MD5",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert_eq!(
            config.additional_checksum_algorithm.unwrap(),
            ChecksumAlgorithm::Md5
        );
    }

    #[test]
    fn with_custom_value_with_supported_algorithm_xxhash128() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--additional-checksum-algorithm",
            "XXHASH128",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert_eq!(
            config.additional_checksum_algorithm.unwrap(),
            ChecksumAlgorithm::Xxhash128
        );
    }

    #[test]
    fn with_custom_value_with_supported_algorithm_xxhash3() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--additional-checksum-algorithm",
            "XXHASH3",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert_eq!(
            config.additional_checksum_algorithm.unwrap(),
            ChecksumAlgorithm::Xxhash3
        );
    }

    #[test]
    fn with_custom_value_with_supported_algorithm_xxhash64() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--additional-checksum-algorithm",
            "XXHASH64",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert_eq!(
            config.additional_checksum_algorithm.unwrap(),
            ChecksumAlgorithm::Xxhash64
        );
    }

    #[test]
    fn with_custom_value_with_supported_algorithm_sha512() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--additional-checksum-algorithm",
            "SHA512",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert_eq!(
            config.additional_checksum_algorithm.unwrap(),
            ChecksumAlgorithm::Sha512
        );
    }

    #[test]
    fn with_custom_value_with_conflict() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--additional-checksum-algorithm",
            "SHA256",
            "s3://source-bucket/source_key",
            "./test_data/target/dir1",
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
