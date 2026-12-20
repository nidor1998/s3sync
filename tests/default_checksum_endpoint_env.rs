#![cfg(e2e_test)]
#[cfg(test)]
mod common;

/// End-to-end test of the default additional checksum with a custom endpoint that is not visible
/// in the arguments (`AWS_ENDPOINT_URL_S3`).
///
/// The environment variable applies to the whole process, so this file has only one test.
#[cfg(test)]
mod tests {
    use std::convert::TryFrom;

    use common::*;
    use s3sync::config::Config;
    use s3sync::config::args::parse_from_args;
    use s3sync::pipeline::Pipeline;
    use s3sync::types::token::create_pipeline_cancellation_token;
    use uuid::Uuid;

    use super::*;

    const PROFILE: &str = "s3sync-e2e-test";
    const CASE1_DIR: &str = "./test_data/e2e_test/case1/";
    const ENDPOINT_URL_ENV: &str = "AWS_ENDPOINT_URL_S3";

    async fn run_sync(args: Vec<&str>) -> StatsCount {
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

        pipeline.run().await;
        assert!(!pipeline.has_error());
        assert!(!pipeline.has_warning());

        TestHelper::get_stats_count(pipeline.get_stats_receiver())
    }

    #[tokio::test]
    async fn endpoint_url_environment_variable_disables_default_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        // This code is used to test purpose only, and this is the only test of this process.
        unsafe {
            std::env::set_var(
                ENDPOINT_URL_ENV,
                format!("https://s3.{}.amazonaws.com", REGION),
            )
        };

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket1, REGION).await;
        helper.create_bucket(&bucket2, REGION).await;

        let default_url = format!("s3://{}/default/", bucket1);
        let explicit_url = format!("s3://{}/explicit/", bucket1);
        let target_bucket_url = format!("s3://{}", bucket2);
        let download_dir = format!("./playground/download_{}/", Uuid::new_v4());
        let download_dir2 = format!("./playground/download_{}/", Uuid::new_v4());
        TestHelper::delete_all_files(&download_dir);
        TestHelper::delete_all_files(&download_dir2);

        // Local to S3: the default checksum is not used.
        let stats = run_sync(vec![
            "s3sync",
            "--target-profile",
            PROFILE,
            CASE1_DIR,
            &default_url,
        ])
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 0);

        // Local to S3: a checksum option given explicitly is kept.
        let stats = run_sync(vec![
            "s3sync",
            "--target-profile",
            PROFILE,
            "--additional-checksum-algorithm",
            "CRC64NVME",
            CASE1_DIR,
            &explicit_url,
        ])
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 5);

        // S3 to S3: the checksum of the source objects is not verified.
        let stats = run_sync(vec![
            "s3sync",
            "--source-profile",
            PROFILE,
            "--target-profile",
            PROFILE,
            &explicit_url,
            &target_bucket_url,
        ])
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 0);

        // S3 to Local: the full object checksum of the source objects is not verified.
        let stats = run_sync(vec![
            "s3sync",
            "--source-profile",
            PROFILE,
            &explicit_url,
            &download_dir,
        ])
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 0);

        // S3 to Local: a checksum option given explicitly is kept.
        let stats = run_sync(vec![
            "s3sync",
            "--source-profile",
            PROFILE,
            "--enable-additional-checksum",
            &explicit_url,
            &download_dir2,
        ])
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 5);

        TestHelper::delete_all_files(&download_dir);
        TestHelper::delete_all_files(&download_dir2);
        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;

        // This code is used to test purpose only, and this is the only test of this process.
        unsafe { std::env::remove_var(ENDPOINT_URL_ENV) };
    }
}
