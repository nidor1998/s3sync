#![cfg(e2e_test)]
#[cfg(test)]
mod common;

#[cfg(test)]
mod tests {
    use super::*;
    use common::*;
    use s3sync::config::Config;
    use s3sync::config::args::parse_from_args;
    use s3sync::pipeline::Pipeline;
    use s3sync::types::token::create_pipeline_cancellation_token;
    use std::convert::TryFrom;
    use std::time::Duration;
    use uuid::Uuid;

    #[tokio::test]
    async fn local_to_s3_sync_report() {
        local_to_s3_sync_report_with_checksum("SHA256").await;
    }

    #[tokio::test]
    async fn local_to_s3_sync_report_sha512() {
        local_to_s3_sync_report_with_checksum("SHA512").await;
    }

    #[tokio::test]
    async fn local_to_s3_sync_report_md5() {
        local_to_s3_sync_report_with_checksum("MD5").await;
    }

    #[tokio::test]
    async fn local_to_s3_sync_report_xxhash128() {
        local_to_s3_sync_report_with_checksum("XXHASH128").await;
    }

    #[tokio::test]
    async fn local_to_s3_sync_report_xxhash3() {
        local_to_s3_sync_report_with_checksum("XXHASH3").await;
    }

    #[tokio::test]
    async fn local_to_s3_sync_report_xxhash64() {
        local_to_s3_sync_report_with_checksum("XXHASH64").await;
    }

    async fn local_to_s3_sync_report_with_checksum(checksum_algorithm: &str) {
        TestHelper::init_tracing_subscriber_for_report();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        let download_dir = format!("./playground/download_{}/", Uuid::new_v4());

        {
            helper.create_bucket(&bucket, REGION).await;
        }

        {
            let target_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--metadata",
                "key2=value2,key1=value1",
                "--tagging",
                "tag2=valueB&tag1=valueA",
                "./test_data/point_in_time/step1",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 2);
            assert_eq!(stats.checksum_verified, 2);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let target_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "./test_data/point_in_time/step1",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 2);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(!pipeline.has_warning());
        }

        {
            let target_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "./test_data/point_in_time/step2",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 5);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 3);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 2);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        {
            let target_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                "./test_data/point_in_time/step1",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 2);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(!pipeline.has_warning());
        }

        {
            let target_bucket_url = format!("s3://{}/step2/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                "./test_data/point_in_time/step2",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 5);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 5);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        {
            let target_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                "./test_data/point_in_time/step2",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 5);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 3);
            assert_eq!(sync_stats.etag_mismatch, 2);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        helper.delete_all_objects(&bucket).await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        {
            let target_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--sse",
                "aws:kms",
                "--metadata",
                "key2=value2,key1=value1",
                "--tagging",
                "tag2=valueB&tag1=valueA",
                "./test_data/point_in_time/step1",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 0);
            assert_eq!(stats.checksum_verified, 2);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let target_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "./test_data/point_in_time/step1",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 2);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(!pipeline.has_warning());
        }

        {
            let target_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                "./test_data/point_in_time/step1",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 2);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        helper.delete_all_objects(&bucket).await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        {
            let target_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--metadata",
                "key2=value2,key1=value1",
                "--tagging",
                "tag2=valueB&tag1=valueA",
                "./test_data/point_in_time/step1",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 2);
            assert_eq!(stats.checksum_verified, 0);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let target_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "./test_data/point_in_time/step1",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 2);

            assert!(pipeline.has_warning());
        }

        TestHelper::delete_all_files(&download_dir);
        helper.delete_bucket_with_cascade(&bucket).await;
    }

    #[tokio::test]
    async fn s3_to_local_sync_report() {
        s3_to_local_sync_report_with_checksum("SHA256").await;
    }

    #[tokio::test]
    async fn s3_to_local_sync_report_sha512() {
        s3_to_local_sync_report_with_checksum("SHA512").await;
    }

    #[tokio::test]
    async fn s3_to_local_sync_report_md5() {
        s3_to_local_sync_report_with_checksum("MD5").await;
    }

    #[tokio::test]
    async fn s3_to_local_sync_report_xxhash128() {
        s3_to_local_sync_report_with_checksum("XXHASH128").await;
    }

    #[tokio::test]
    async fn s3_to_local_sync_report_xxhash3() {
        s3_to_local_sync_report_with_checksum("XXHASH3").await;
    }

    #[tokio::test]
    async fn s3_to_local_sync_report_xxhash64() {
        s3_to_local_sync_report_with_checksum("XXHASH64").await;
    }

    async fn s3_to_local_sync_report_with_checksum(checksum_algorithm: &str) {
        TestHelper::init_tracing_subscriber_for_report();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        let download_dir = format!("./playground/download_{}/", Uuid::new_v4());

        {
            helper.create_bucket(&bucket, REGION).await;
        }

        {
            let target_bucket_url = format!("s3://{}", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--metadata",
                "key2=value2,key1=value1",
                "--tagging",
                "tag2=valueB&tag1=valueA",
                "./test_data/point_in_time",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 8);
            assert_eq!(stats.e_tag_verified, 8);
            assert_eq!(stats.checksum_verified, 8);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket);
            TestHelper::delete_all_files(&download_dir);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                &source_bucket_url,
                &download_dir,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 2);
            assert_eq!(stats.checksum_verified, 0);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                &source_bucket_url,
                &download_dir,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 2);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(!pipeline.has_warning());
        }

        {
            let source_bucket_url = format!("s3://{}/step2/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                &source_bucket_url,
                &download_dir,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 5);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 3);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 2);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                &source_bucket_url,
                &download_dir,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 2);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(!pipeline.has_warning());
        }

        {
            let source_bucket_url = format!("s3://{}/step2/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                &source_bucket_url,
                &download_dir,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 5);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 3);
            assert_eq!(sync_stats.etag_mismatch, 2);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        helper.delete_all_objects(&bucket).await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        {
            let target_bucket_url = format!("s3://{}", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--sse",
                "aws:kms",
                "--metadata",
                "key2=value2,key1=value1",
                "--tagging",
                "tag2=valueB&tag1=valueA",
                "./test_data/point_in_time",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 8);
            assert_eq!(stats.e_tag_verified, 0);
            assert_eq!(stats.checksum_verified, 8);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                &source_bucket_url,
                &download_dir,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 2);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                &source_bucket_url,
                &download_dir,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 2);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(!pipeline.has_warning());
        }

        helper.delete_all_objects(&bucket).await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        {
            let target_bucket_url = format!("s3://{}", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--metadata",
                "key2=value2,key1=value1",
                "--tagging",
                "tag2=valueB&tag1=valueA",
                "./test_data/point_in_time",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 8);
            assert_eq!(stats.e_tag_verified, 8);
            assert_eq!(stats.checksum_verified, 0);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                &source_bucket_url,
                &download_dir,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 2);

            assert!(pipeline.has_warning());
        }

        TestHelper::delete_all_files(&download_dir);
        helper.delete_all_objects(&bucket).await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        {
            helper
                .put_object_with_metadata(
                    &bucket,
                    "step1/../data2",
                    "./test_data/e2e_test/case1/data1",
                )
                .await;
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                &source_bucket_url,
                &download_dir,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 1);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 1);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        TestHelper::delete_all_files(&download_dir);
        helper.delete_bucket_with_cascade(&bucket).await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_report() {
        s3_to_s3_sync_report_with_checksum("SHA256").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_report_sha512() {
        s3_to_s3_sync_report_with_checksum("SHA512").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_report_md5() {
        s3_to_s3_sync_report_with_checksum("MD5").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_report_xxhash128() {
        s3_to_s3_sync_report_with_checksum("XXHASH128").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_report_xxhash3() {
        s3_to_s3_sync_report_with_checksum("XXHASH3").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_report_xxhash64() {
        s3_to_s3_sync_report_with_checksum("XXHASH64").await;
    }

    async fn s3_to_s3_sync_report_with_checksum(checksum_algorithm: &str) {
        TestHelper::init_tracing_subscriber_for_report();

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();
        let download_dir = format!("./playground/download_{}/", Uuid::new_v4());

        {
            helper.create_bucket(&bucket1, REGION).await;
            helper.create_bucket(&bucket2, REGION).await;
        }

        {
            let target_bucket_url = format!("s3://{}", bucket1);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--metadata",
                "key2=value2,key1=value1",
                "--tagging",
                "tag2=valueB&tag1=valueA",
                "./test_data/point_in_time",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 8);
            assert_eq!(stats.e_tag_verified, 8);
            assert_eq!(stats.checksum_verified, 8);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--enable-additional-checksum",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 2);
            assert_eq!(stats.checksum_verified, 2);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "--report-metadata-sync-status",
                "--report-tagging-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 2);
            assert_eq!(sync_stats.metadata_matches, 2);
            assert_eq!(sync_stats.tagging_matches, 2);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(!pipeline.has_warning());
        }

        {
            let source_bucket_url = format!("s3://{}/step2/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "--report-metadata-sync-status",
                "--report-tagging-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 5);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 2);
            assert_eq!(sync_stats.tagging_matches, 2);
            assert_eq!(sync_stats.not_found, 3);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 2);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                "--report-metadata-sync-status",
                "--report-tagging-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 2);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 2);
            assert_eq!(sync_stats.tagging_matches, 2);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(!pipeline.has_warning());
        }

        {
            let source_bucket_url = format!("s3://{}/step2/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                "--report-metadata-sync-status",
                "--report-tagging-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 5);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 2);
            assert_eq!(sync_stats.tagging_matches, 2);
            assert_eq!(sync_stats.not_found, 3);
            assert_eq!(sync_stats.etag_mismatch, 2);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        helper.delete_all_objects(&bucket1).await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        {
            let target_bucket_url = format!("s3://{}", bucket1);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--sse",
                "aws:kms",
                "--metadata",
                "key2=value2,key1=value1",
                "--tagging",
                "tag2=valueB&tag1=valueA",
                "./test_data/point_in_time",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 8);
            assert_eq!(stats.e_tag_verified, 0);
            assert_eq!(stats.checksum_verified, 8);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--sse",
                "aws:kms",
                "--enable-additional-checksum",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 0);
            assert_eq!(stats.checksum_verified, 2);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                "--report-metadata-sync-status",
                "--report-tagging-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 2);
            assert_eq!(sync_stats.tagging_matches, 2);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 2);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "--report-metadata-sync-status",
                "--report-tagging-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 2);
            assert_eq!(sync_stats.metadata_matches, 2);
            assert_eq!(sync_stats.tagging_matches, 2);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(!pipeline.has_warning());
        }

        helper.delete_all_objects(&bucket1).await;
        helper.delete_all_objects(&bucket2).await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        {
            let target_bucket_url = format!("s3://{}", bucket1);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--metadata",
                "key2=value2,key1=value1",
                "--tagging",
                "tag2=valueB&tag1=valueA",
                "./test_data/point_in_time",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 8);
            assert_eq!(stats.e_tag_verified, 8);
            assert_eq!(stats.checksum_verified, 0);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 2);
            assert_eq!(stats.checksum_verified, 0);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "--report-metadata-sync-status",
                "--report-tagging-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 2);
            assert_eq!(sync_stats.tagging_matches, 2);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 2);

            assert!(pipeline.has_warning());
        }

        /////////

        helper.delete_all_objects(&bucket1).await;
        helper.delete_all_objects(&bucket2).await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        {
            let target_bucket_url = format!("s3://{}", bucket1);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--sse",
                "aws:kms",
                "--metadata",
                "key2=value2,key1=value1",
                "--tagging",
                "tag2=valueB&tag1=valueA",
                "./test_data/point_in_time",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 8);
            assert_eq!(stats.e_tag_verified, 0);
            assert_eq!(stats.checksum_verified, 8);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--enable-additional-checksum",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 0);
            assert_eq!(stats.checksum_verified, 2);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 2);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        /////////

        helper.delete_all_objects(&bucket1).await;
        helper.delete_all_objects(&bucket2).await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        {
            let target_bucket_url = format!("s3://{}", bucket1);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--metadata",
                "key2=value2,key1=value1",
                "--tagging",
                "tag2=valueB&tag1=valueA",
                "./test_data/point_in_time",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 8);
            assert_eq!(stats.e_tag_verified, 8);
            assert_eq!(stats.checksum_verified, 8);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 2);
            assert_eq!(stats.checksum_verified, 0);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "--report-metadata-sync-status",
                "--report-tagging-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 2);
            assert_eq!(sync_stats.tagging_matches, 2);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 2);

            assert!(pipeline.has_warning());
        }

        TestHelper::delete_all_files(&download_dir);
        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_metadata_report() {
        s3_to_s3_sync_metadata_report_with_checksum("SHA256").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_metadata_report_sha512() {
        s3_to_s3_sync_metadata_report_with_checksum("SHA512").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_metadata_report_md5() {
        s3_to_s3_sync_metadata_report_with_checksum("MD5").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_metadata_report_xxhash128() {
        s3_to_s3_sync_metadata_report_with_checksum("XXHASH128").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_metadata_report_xxhash3() {
        s3_to_s3_sync_metadata_report_with_checksum("XXHASH3").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_metadata_report_xxhash64() {
        s3_to_s3_sync_metadata_report_with_checksum("XXHASH64").await;
    }

    async fn s3_to_s3_sync_metadata_report_with_checksum(checksum_algorithm: &str) {
        TestHelper::init_tracing_subscriber_for_report();

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();
        let download_dir = format!("./playground/download_{}/", Uuid::new_v4());

        {
            helper.create_bucket(&bucket1, REGION).await;
            helper.create_bucket(&bucket2, REGION).await;
        }

        {
            let target_bucket_url = format!("s3://{}", bucket1);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--content-disposition",
                TEST_CONTENT_DISPOSITION,
                "--content-encoding",
                TEST_CONTENT_ENCODING,
                "--content-language",
                TEST_CONTENT_LANGUAGE,
                "--cache-control",
                TEST_CACHE_CONTROL,
                "--content-type",
                TEST_CONTENT_TYPE,
                "--expires",
                TEST_EXPIRES,
                "--metadata",
                TEST_METADATA_STRING,
                "--tagging",
                TEST_TAGGING,
                "--website-redirect",
                TEST_WEBSITE_REDIRECT,
                "./test_data/point_in_time",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 8);
            assert_eq!(stats.e_tag_verified, 8);
            assert_eq!(stats.checksum_verified, 8);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--enable-additional-checksum",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 2);
            assert_eq!(stats.checksum_verified, 2);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "--report-metadata-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 2);
            assert_eq!(sync_stats.metadata_matches, 2);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(!pipeline.has_warning());
        }

        helper.delete_all_objects(&bucket2).await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--enable-additional-checksum",
                "--no-sync-system-metadata",
                "--no-sync-user-defined-metadata",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 2);
            assert_eq!(stats.checksum_verified, 2);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "--report-metadata-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 2);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.metadata_mismatch, 2);
            assert_eq!(sync_stats.tagging_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        helper.delete_all_objects(&bucket2).await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--enable-additional-checksum",
                "--content-disposition",
                TEST_CONTENT_DISPOSITION2,
                "--content-encoding",
                TEST_CONTENT_ENCODING2,
                "--content-language",
                TEST_CONTENT_LANGUAGE2,
                "--cache-control",
                TEST_CACHE_CONTROL2,
                "--content-type",
                TEST_CONTENT_TYPE2,
                "--expires",
                TEST_EXPIRES2,
                "--metadata",
                TEST_METADATA_STRING2,
                "--tagging",
                TEST_TAGGING2,
                "--website-redirect",
                TEST_WEBSITE_REDIRECT2,
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 2);
            assert_eq!(stats.checksum_verified, 2);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "--report-metadata-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 2);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.metadata_mismatch, 2);
            assert_eq!(sync_stats.tagging_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        TestHelper::delete_all_files(&download_dir);
        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_tagging_report() {
        s3_to_s3_sync_tagging_report_with_checksum("SHA256").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_tagging_report_sha512() {
        s3_to_s3_sync_tagging_report_with_checksum("SHA512").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_tagging_report_md5() {
        s3_to_s3_sync_tagging_report_with_checksum("MD5").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_tagging_report_xxhash128() {
        s3_to_s3_sync_tagging_report_with_checksum("XXHASH128").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_tagging_report_xxhash3() {
        s3_to_s3_sync_tagging_report_with_checksum("XXHASH3").await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_tagging_report_xxhash64() {
        s3_to_s3_sync_tagging_report_with_checksum("XXHASH64").await;
    }

    async fn s3_to_s3_sync_tagging_report_with_checksum(checksum_algorithm: &str) {
        TestHelper::init_tracing_subscriber_for_report();

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();
        let download_dir = format!("./playground/download_{}/", Uuid::new_v4());

        {
            helper.create_bucket(&bucket1, REGION).await;
            helper.create_bucket(&bucket2, REGION).await;
        }

        {
            let target_bucket_url = format!("s3://{}", bucket1);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--tagging",
                TEST_TAGGING,
                "./test_data/point_in_time",
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 8);
            assert_eq!(stats.e_tag_verified, 8);
            assert_eq!(stats.checksum_verified, 8);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--enable-additional-checksum",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 2);
            assert_eq!(stats.checksum_verified, 2);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "--report-tagging-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 2);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 2);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(!pipeline.has_warning());
        }

        helper.delete_all_objects(&bucket2).await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--enable-additional-checksum",
                "--disable-tagging",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 2);
            assert_eq!(stats.checksum_verified, 2);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "--report-tagging-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 2);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.metadata_mismatch, 0);
            assert_eq!(sync_stats.tagging_mismatch, 2);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        helper.delete_all_objects(&bucket2).await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--additional-checksum-algorithm",
                checksum_algorithm,
                "--enable-additional-checksum",
                "--tagging",
                TEST_TAGGING2,
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 2);
            assert_eq!(stats.checksum_verified, 2);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/step1/", bucket1);
            let target_bucket_url = format!("s3://{}/step1/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--check-additional-checksum",
                checksum_algorithm,
                "--report-sync-status",
                "--report-tagging-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 0);
            assert_eq!(sync_stats.checksum_matches, 2);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.metadata_mismatch, 0);
            assert_eq!(sync_stats.tagging_mismatch, 2);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);

            assert!(pipeline.has_warning());
        }

        TestHelper::delete_all_files(&download_dir);
        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn s3_to_s3_sync_annotation_report() {
        TestHelper::init_tracing_subscriber_for_report();

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();

        {
            helper.create_bucket(&bucket1, REGION).await;
            helper.create_bucket(&bucket2, REGION).await;
        }

        {
            helper
                .put_test_object(&bucket1, "test_object", "test_object_content")
                .await;
            helper
                .put_test_object(&bucket1, "test_object2", "test_object_2_content")
                .await;

            helper
                .put_object_annotation(
                    &bucket1,
                    "test_object",
                    None,
                    "test_annotation_name1",
                    "test_annotation_value1",
                    None,
                )
                .await;
            helper
                .put_object_annotation(
                    &bucket1,
                    "test_object",
                    None,
                    "test_annotation_name2",
                    "test_annotation_value2",
                    None,
                )
                .await;
            helper
                .put_object_annotation(
                    &bucket1,
                    "test_object2",
                    None,
                    "test_annotation_name3",
                    "test_annotation_value3",
                    None,
                )
                .await;
        }

        let source_bucket_url = format!("s3://{}", bucket1);
        let target_bucket_url = format!("s3://{}", bucket2);

        {
            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--enable-sync-object-annotations",
                &source_bucket_url,
                &target_bucket_url,
            ];

            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 2);
            assert_eq!(stats.e_tag_verified, 2);
            assert_eq!(stats.checksum_verified, 0);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_skip, 0);
        }

        {
            let source_bucket_url = format!("s3://{}/", bucket1);
            let target_bucket_url = format!("s3://{}/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                "--report-annotations-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 2);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);
            assert_eq!(sync_stats.annotation_matches, 3);
            assert_eq!(sync_stats.annotation_mismatch, 0);

            assert!(!pipeline.has_warning());
        }

        {
            helper
                .put_object_annotation(
                    &bucket1,
                    "test_object",
                    None,
                    "test_annotation_name1",
                    "test_annotation_value2",
                    None,
                )
                .await;
        }

        {
            let source_bucket_url = format!("s3://{}/", bucket1);
            let target_bucket_url = format!("s3://{}/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                "--report-annotations-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 2);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);
            assert_eq!(sync_stats.annotation_matches, 2);
            assert_eq!(sync_stats.annotation_mismatch, 1);

            assert!(pipeline.has_warning());
        }

        {
            helper
                .put_object_annotation(
                    &bucket2,
                    "test_object",
                    None,
                    "test_annotation_name1",
                    "test_annotation_value2",
                    None,
                )
                .await;
            helper
                .put_object_annotation(
                    &bucket1,
                    "test_object",
                    None,
                    "test_annotation_name_added",
                    "test_annotation_value_added",
                    None,
                )
                .await;
        }

        {
            let source_bucket_url = format!("s3://{}/", bucket1);
            let target_bucket_url = format!("s3://{}/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                "--report-annotations-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 2);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);
            assert_eq!(sync_stats.annotation_matches, 3);
            assert_eq!(sync_stats.annotation_mismatch, 1);

            assert!(pipeline.has_warning());
        }

        {
            let source_bucket_url = format!("s3://{}/", bucket1);
            let target_bucket_url = format!("s3://{}/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--sync-latest-object-annotations",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());
        }

        {
            let source_bucket_url = format!("s3://{}/", bucket1);
            let target_bucket_url = format!("s3://{}/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                "--report-annotations-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 2);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);
            assert_eq!(sync_stats.annotation_matches, 4);
            assert_eq!(sync_stats.annotation_mismatch, 0);

            assert!(!pipeline.has_warning());
        }

        {
            helper
                .put_object_annotation(
                    &bucket2,
                    "test_object",
                    None,
                    "test_annotation_new_name",
                    "test_annotation_new_value",
                    None,
                )
                .await;
        }

        {
            let source_bucket_url = format!("s3://{}/", bucket1);
            let target_bucket_url = format!("s3://{}/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                "--report-annotations-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 2);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 0);
            assert_eq!(sync_stats.tagging_matches, 0);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);
            assert_eq!(sync_stats.annotation_matches, 4);
            assert_eq!(sync_stats.annotation_mismatch, 1);

            assert!(pipeline.has_warning());
        }

        {
            let source_bucket_url = format!("s3://{}/", bucket1);
            let target_bucket_url = format!("s3://{}/", bucket2);

            let args = vec![
                "s3sync",
                "--disable-default-checksum",
                "--source-profile",
                "s3sync-e2e-test",
                "--target-profile",
                "s3sync-e2e-test",
                "--report-sync-status",
                "--report-metadata-sync-status",
                "--report-tagging-sync-status",
                "--report-annotations-sync-status",
                &source_bucket_url,
                &target_bucket_url,
            ];
            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());

            let sync_stats_tmp = pipeline.get_sync_stats_report();
            let sync_stats = sync_stats_tmp.lock().unwrap();
            assert_eq!(sync_stats.number_of_objects, 2);
            assert_eq!(sync_stats.etag_matches, 2);
            assert_eq!(sync_stats.checksum_matches, 0);
            assert_eq!(sync_stats.metadata_matches, 2);
            assert_eq!(sync_stats.tagging_matches, 2);
            assert_eq!(sync_stats.not_found, 0);
            assert_eq!(sync_stats.etag_mismatch, 0);
            assert_eq!(sync_stats.checksum_mismatch, 0);
            assert_eq!(sync_stats.etag_unknown, 0);
            assert_eq!(sync_stats.checksum_unknown, 0);
            assert_eq!(sync_stats.annotation_matches, 4);
            assert_eq!(sync_stats.annotation_mismatch, 1);

            assert!(pipeline.has_warning());
        }

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }
}
