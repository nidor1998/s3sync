#![cfg(e2e_test)]
#[cfg(test)]
mod common;

// Server-side copy of an archived (GLACIER, not restored) source object.
//
// S3 rejects the archived object in CopyObject (single part) or UploadPartCopy (multipart), not in
// GetObject as without --server-side-copy. The object must be skipped with a warning like any other
// Glacier InvalidObjectState, and the other objects must still be copied.
//
// Note: the GLACIER objects are deleted at the end of each test, before the minimum storage
// duration, so each run is charged a few days of it (prorated, for a few MiB).
#[cfg(test)]
mod tests {
    use aws_sdk_s3::types::StorageClass;

    use common::*;
    use s3sync::Config;
    use s3sync::config::args::parse_from_args;
    use s3sync::pipeline::Pipeline;
    use s3sync::types::token::create_pipeline_cancellation_token;

    use super::*;

    const GLACIER_OBJECT_KEY: &str = "glacier_object";
    const STANDARD_OBJECT_KEY: &str = "standard_object";

    const SINGLEPART_OBJECT_SIZE: usize = 1024;
    // Multipart with --multipart-threshold 5MiB --multipart-chunksize 5MiB: two UploadPartCopy.
    const MULTIPART_OBJECT_SIZE: usize = 6 * 1024 * 1024;

    async fn put_source_objects(helper: &TestHelper, bucket: &str, glacier_object_size: usize) {
        helper
            .put_sized_object_with_storage_class(
                bucket,
                GLACIER_OBJECT_KEY,
                glacier_object_size,
                StorageClass::Glacier,
            )
            .await;
        helper
            .put_sized_object_with_storage_class(
                bucket,
                STANDARD_OBJECT_KEY,
                SINGLEPART_OBJECT_SIZE,
                StorageClass::Standard,
            )
            .await;

        let head_object_output = helper.head_object(bucket, GLACIER_OBJECT_KEY, None).await;
        assert_eq!(
            *head_object_output.storage_class().unwrap(),
            StorageClass::Glacier
        );
    }

    async fn list_object_keys(helper: &TestHelper, bucket: &str) -> Vec<String> {
        helper
            .list_objects(bucket, "")
            .await
            .iter()
            .map(|object| object.key().unwrap().to_string())
            .collect()
    }

    #[tokio::test]
    async fn s3_to_s3_server_side_copy_glacier_object() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();

        helper.create_bucket(&bucket1, REGION).await;
        helper.create_bucket(&bucket2, REGION).await;
        put_source_objects(&helper, &bucket1, SINGLEPART_OBJECT_SIZE).await;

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
                "--server-side-copy",
                &source_bucket_url,
                &target_bucket_url,
            ];

            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());
            assert!(pipeline.has_warning());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 1);
            assert_eq!(stats.sync_warning, 1);
            assert_eq!(stats.sync_error, 0);

            assert_eq!(
                list_object_keys(&helper, &bucket2).await,
                vec![STANDARD_OBJECT_KEY.to_string()]
            );
        }

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn s3_to_s3_server_side_copy_glacier_object_multipart() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();

        helper.create_bucket(&bucket1, REGION).await;
        helper.create_bucket(&bucket2, REGION).await;
        put_source_objects(&helper, &bucket1, MULTIPART_OBJECT_SIZE).await;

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
                "--server-side-copy",
                "--multipart-threshold",
                "5MiB",
                "--multipart-chunksize",
                "5MiB",
                &source_bucket_url,
                &target_bucket_url,
            ];

            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());
            assert!(pipeline.has_warning());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 1);
            assert_eq!(stats.sync_warning, 1);
            assert_eq!(stats.sync_error, 0);

            assert_eq!(
                list_object_keys(&helper, &bucket2).await,
                vec![STANDARD_OBJECT_KEY.to_string()]
            );
            // The multipart upload created for the archived object has been aborted.
            assert!(helper.list_multipart_upload_keys(&bucket2).await.is_empty());
        }

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn s3_to_s3_server_side_copy_glacier_object_ignore_glacier_warnings() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();

        helper.create_bucket(&bucket1, REGION).await;
        helper.create_bucket(&bucket2, REGION).await;
        put_source_objects(&helper, &bucket1, SINGLEPART_OBJECT_SIZE).await;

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
                "--server-side-copy",
                "--ignore-glacier-warnings",
                &source_bucket_url,
                &target_bucket_url,
            ];

            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(!pipeline.has_error());
            assert!(!pipeline.has_warning());

            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_complete, 1);
            assert_eq!(stats.sync_warning, 0);
            assert_eq!(stats.sync_error, 0);

            assert_eq!(
                list_object_keys(&helper, &bucket2).await,
                vec![STANDARD_OBJECT_KEY.to_string()]
            );
        }

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn s3_to_s3_server_side_copy_glacier_object_warn_as_error() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();

        helper.create_bucket(&bucket1, REGION).await;
        helper.create_bucket(&bucket2, REGION).await;
        put_source_objects(&helper, &bucket1, SINGLEPART_OBJECT_SIZE).await;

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
                "--server-side-copy",
                "--warn-as-error",
                &source_bucket_url,
                &target_bucket_url,
            ];

            let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
            let cancellation_token = create_pipeline_cancellation_token();
            let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

            pipeline.run().await;
            assert!(pipeline.has_error());

            // The archived object is reported as a warning (turned into an error by
            // --warn-as-error), not as an unclassified sync error.
            let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
            assert_eq!(stats.sync_warning, 1);
            assert_eq!(stats.sync_error, 0);
        }

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }
}
