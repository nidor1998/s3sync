#[cfg(test)]
mod tests {
    use crate::config::args::*;

    fn report_sync_status_args(options: &[&'static str]) -> Vec<&'static str> {
        let mut args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--report-sync-status",
        ];
        args.extend_from_slice(options);
        args.extend_from_slice(&[
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ]);
        args
    }

    #[test]
    fn reports_e_tag_by_default() {
        init_dummy_tracing_subscriber();

        let config = build_config_from_args(report_sync_status_args(&[])).unwrap();

        assert!(config.report_sync_status);
        assert!(config.filter_config.check_etag);
    }

    #[test]
    fn reports_additional_checksum() {
        init_dummy_tracing_subscriber();

        let config = build_config_from_args(report_sync_status_args(&[
            "--check-additional-checksum",
            "SHA256",
        ]))
        .unwrap();

        assert!(config.report_sync_status);
        assert!(!config.filter_config.check_etag);
        assert!(config.filter_config.check_checksum_algorithm.is_some());
    }

    #[test]
    fn accepts_check_mtime_and_etag() {
        init_dummy_tracing_subscriber();

        let config =
            build_config_from_args(report_sync_status_args(&["--check-mtime-and-etag"])).unwrap();

        assert!(config.report_sync_status);
    }

    // The report compares ETags or additional checksums of every object. A size check, or a
    // check that skips objects by their modification time, would report nothing for them.
    #[test]
    fn rejects_check_size() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            build_config_from_args(report_sync_status_args(&["--check-size"])).unwrap_err(),
            "--report-sync-status cannot be used with --check-size or --check-mtime-and-additional-checksum\n"
        );
    }

    #[test]
    fn rejects_check_mtime_and_additional_checksum() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            build_config_from_args(report_sync_status_args(&[
                "--check-mtime-and-additional-checksum",
                "SHA256",
            ]))
            .unwrap_err(),
            "--report-sync-status cannot be used with --check-size or --check-mtime-and-additional-checksum\n"
        );
    }

    #[test]
    fn check_size_is_accepted_without_report() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--check-size",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        assert!(build_config_from_args(args).is_ok());
    }

    fn init_dummy_tracing_subscriber() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter("dummy=trace")
            .try_init();
    }
}
