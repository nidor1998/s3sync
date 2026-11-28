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

        assert_eq!(config.lua_vm_memory_limit, 64 * 1024 * 1024);
    }

    #[test]
    fn with_zero_value() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--lua-vm-memory-limit",
            "0",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert_eq!(config.lua_vm_memory_limit, 0);
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn with_value_over_5gib() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--lua-vm-memory-limit",
            "6GiB",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        let config = build_config_from_args(args).unwrap();

        assert_eq!(config.lua_vm_memory_limit, 6 * 1024 * 1024 * 1024);
    }

    // On 32-bit platforms, a limit above usize::MAX must be rejected instead of wrapping.
    #[test]
    #[cfg(target_pointer_width = "32")]
    fn with_value_over_usize_max() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--lua-vm-memory-limit",
            "6GiB",
            "s3://source-bucket/source_key",
            "s3://target-bucket/target_key",
        ];

        assert!(build_config_from_args(args).is_err());
    }

    fn init_dummy_tracing_subscriber() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter("dummy=trace")
            .try_init();
    }
}
