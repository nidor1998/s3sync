#![cfg(e2e_test)]
#[cfg(test)]
mod common;

/// End-to-end tests of the default additional checksum (CRC64NVME, full object checksum).
///
/// The other e2e tests run with `--disable-default-checksum`, so the default itself is tested here.
#[cfg(test)]
mod tests {
    use std::convert::TryFrom;

    use aws_sdk_s3::types::ChecksumType;
    use common::*;
    use s3sync::config::Config;
    use s3sync::config::args::parse_from_args;
    use s3sync::pipeline::Pipeline;
    use s3sync::types::token::create_pipeline_cancellation_token;
    use uuid::Uuid;

    use super::*;

    const PROFILE: &str = "s3sync-e2e-test";
    const CASE1_DIR: &str = "./test_data/e2e_test/case1/";
    const CASE1_KEYS: [&str; 5] = [
        "data1",
        "dir1/data1",
        "dir2/data2",
        "dir21/data1",
        "dir5/data3",
    ];
    const EMPTY_FILE_DIR: &str = "./test_data/e2e_test/case4/";
    const EMPTY_FILE_KEY: &str = "empty.dat";
    const EMPTY_CRC64NVME: &str = "AAAAAAAAAAA=";

    /// Runs a sync that must finish without an error and without a warning.
    async fn run_sync(args: Vec<&str>) -> StatsCount {
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let cancellation_token = create_pipeline_cancellation_token();
        let mut pipeline = Pipeline::new(config.clone(), cancellation_token).await;

        pipeline.run().await;
        assert!(!pipeline.has_error());
        assert!(!pipeline.has_warning());

        let stats = TestHelper::get_stats_count(pipeline.get_stats_receiver());
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        stats
    }

    async fn upload<'a>(options: &[&'a str], source_dir: &'a str, target: &'a str) -> StatsCount {
        let mut args = vec!["s3sync", "--target-profile", PROFILE];
        args.extend_from_slice(options);
        args.extend_from_slice(&[source_dir, target]);
        run_sync(args).await
    }

    async fn copy<'a>(options: &[&'a str], source: &'a str, target: &'a str) -> StatsCount {
        let mut args = vec![
            "s3sync",
            "--source-profile",
            PROFILE,
            "--target-profile",
            PROFILE,
        ];
        args.extend_from_slice(options);
        args.extend_from_slice(&[source, target]);
        run_sync(args).await
    }

    async fn download<'a>(options: &[&'a str], source: &'a str, target_dir: &'a str) -> StatsCount {
        let mut args = vec!["s3sync", "--source-profile", PROFILE];
        args.extend_from_slice(options);
        args.extend_from_slice(&[source, target_dir]);
        run_sync(args).await
    }

    async fn create_bucket(helper: &TestHelper) -> (String, String) {
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;
        let url = format!("s3://{}", bucket);
        (bucket, url)
    }

    fn new_download_dir() -> String {
        let download_dir = format!("./playground/download_{}/", Uuid::new_v4());
        TestHelper::delete_all_files(&download_dir);
        download_dir
    }

    fn regional_endpoint_url() -> String {
        format!("https://s3.{}.amazonaws.com", REGION)
    }

    /// Returns the CRC64NVME full object checksum of the object, which it must have.
    async fn full_object_crc64nvme(helper: &TestHelper, bucket: &str, key: &str) -> String {
        let head_object_output = helper.head_object(bucket, key, None).await;
        let checksum = head_object_output
            .checksum_crc64_nvme()
            .unwrap_or_else(|| panic!("{key} has no CRC64NVME checksum"))
            .to_string();

        assert!(!checksum.contains('-'), "{key} has a composite checksum");
        assert_eq!(
            head_object_output.checksum_type(),
            Some(&ChecksumType::FullObject)
        );
        checksum
    }

    async fn assert_case1_full_object_crc64nvme(helper: &TestHelper, bucket: &str) {
        for key in CASE1_KEYS {
            full_object_crc64nvme(helper, bucket, key).await;
        }
    }

    async fn assert_same_crc64nvme(helper: &TestHelper, source: &str, target: &str, key: &str) {
        assert_eq!(
            full_object_crc64nvme(helper, source, key).await,
            full_object_crc64nvme(helper, target, key).await
        );
    }

    /// Returns how many of the objects have a CRC64NVME full object checksum.
    async fn count_full_object_crc64nvme(helper: &TestHelper, bucket: &str, keys: &[&str]) -> u64 {
        let mut count = 0;
        for key in keys {
            let head_object_output = helper.head_object(bucket, key, None).await;
            if head_object_output
                .checksum_crc64_nvme()
                .is_some_and(|checksum| !checksum.contains('-'))
            {
                count += 1;
            }
        }
        count
    }

    fn assert_case1_downloaded(download_dir: &str) {
        for key in CASE1_KEYS {
            assert_eq!(
                TestHelper::read_file(&format!("{}{}", download_dir, key)),
                TestHelper::read_file(&format!("{}{}", CASE1_DIR, key))
            );
        }
    }

    fn assert_large_file_downloaded(download_dir: &str) {
        assert_eq!(
            TestHelper::md5_digest(&format!("{}{}", download_dir, LARGE_FILE_KEY)),
            TestHelper::md5_digest(LARGE_FILE_PATH)
        );
    }

    // ---------------------------------------------------------------------------------------
    // Local to S3
    // ---------------------------------------------------------------------------------------

    #[tokio::test]
    async fn local_to_s3_default_checksum_single() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;

        let stats = upload(&[], CASE1_DIR, &bucket1_url).await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 5);

        assert_case1_full_object_crc64nvme(&helper, &bucket1).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    #[tokio::test]
    async fn local_to_s3_default_checksum_multipart() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        TestHelper::create_large_file();

        let stats = upload(&[], LARGE_FILE_DIR, &bucket1_url).await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);

        // The object is a multipart upload, but its checksum is a full object checksum.
        let head_object_output = helper.head_object(&bucket1, LARGE_FILE_KEY, None).await;
        assert_eq!(head_object_output.e_tag(), Some(LARGE_FILE_S3_ETAG));
        full_object_crc64nvme(&helper, &bucket1, LARGE_FILE_KEY).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    // A file of the multipart threshold is uploaded with a multipart upload of one part.
    #[tokio::test]
    async fn local_to_s3_default_checksum_multipart_threshold() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        TestHelper::create_8mib_file();

        let stats = upload(&[], TEST_8MIB_FILE_DIR, &bucket1_url).await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);

        full_object_crc64nvme(&helper, &bucket1, TEST_8MIB_FILE_KEY).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    #[tokio::test]
    async fn default_checksum_empty_object() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;
        let download_dir = new_download_dir();

        let stats = upload(&[], EMPTY_FILE_DIR, &bucket1_url).await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.checksum_verified, 1);
        assert_eq!(
            full_object_crc64nvme(&helper, &bucket1, EMPTY_FILE_KEY).await,
            EMPTY_CRC64NVME
        );

        let stats = copy(&[], &bucket1_url, &bucket2_url).await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.checksum_verified, 1);
        assert_eq!(
            full_object_crc64nvme(&helper, &bucket2, EMPTY_FILE_KEY).await,
            EMPTY_CRC64NVME
        );

        let stats = download(&[], &bucket2_url, &download_dir).await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.checksum_verified, 1);
        assert!(TestHelper::read_file(&format!("{}{}", download_dir, EMPTY_FILE_KEY)).is_empty());

        TestHelper::delete_all_files(&download_dir);
        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn local_to_s3_disable_default_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        TestHelper::create_large_file();

        let stats = upload(&["--disable-default-checksum"], CASE1_DIR, &bucket1_url).await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 0);

        let stats = upload(
            &["--disable-default-checksum"],
            LARGE_FILE_DIR,
            &bucket1_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);

        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    // --disable-default-checksum does not affect a checksum option given explicitly.
    #[tokio::test]
    async fn local_to_s3_disable_default_checksum_keeps_explicit_algorithm() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;

        let stats = upload(
            &[
                "--disable-default-checksum",
                "--additional-checksum-algorithm",
                "CRC64NVME",
            ],
            CASE1_DIR,
            &bucket1_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 5);

        assert_case1_full_object_crc64nvme(&helper, &bucket1).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    // The algorithm given explicitly is used instead of the default one.
    #[tokio::test]
    async fn local_to_s3_explicit_algorithm_replaces_default_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        TestHelper::create_large_file();

        let stats = upload(
            &["--additional-checksum-algorithm", "SHA256"],
            CASE1_DIR,
            &bucket1_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 5);

        for key in CASE1_KEYS {
            let head_object_output = helper.head_object(&bucket1, key, None).await;
            assert!(head_object_output.checksum_sha256().is_some());
            assert!(head_object_output.checksum_crc64_nvme().is_none());
        }

        let stats = upload(
            &["--additional-checksum-algorithm", "SHA256"],
            LARGE_FILE_DIR,
            &bucket1_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);

        // Without --full-object-checksum, the checksum of a multipart upload is a composite one.
        let head_object_output = helper.head_object(&bucket1, LARGE_FILE_KEY, None).await;
        assert!(head_object_output.checksum_sha256().unwrap().contains('-'));
        assert!(head_object_output.checksum_crc64_nvme().is_none());

        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    #[tokio::test]
    async fn local_to_s3_explicit_crc64nvme() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        TestHelper::create_large_file();

        let stats = upload(
            &["--additional-checksum-algorithm", "CRC64NVME"],
            CASE1_DIR,
            &bucket1_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 5);
        assert_case1_full_object_crc64nvme(&helper, &bucket1).await;

        let stats = upload(
            &["--additional-checksum-algorithm", "CRC64NVME"],
            LARGE_FILE_DIR,
            &bucket1_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);
        full_object_crc64nvme(&helper, &bucket1, LARGE_FILE_KEY).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    // The object is still uploaded with the default checksum, but the checksum is not compared.
    #[tokio::test]
    async fn default_checksum_with_disable_additional_checksum_verify() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;
        TestHelper::create_large_file();

        let stats = upload(
            &["--disable-additional-checksum-verify"],
            CASE1_DIR,
            &bucket1_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 0);
        assert_case1_full_object_crc64nvme(&helper, &bucket1).await;

        let stats = upload(
            &["--disable-additional-checksum-verify"],
            LARGE_FILE_DIR,
            &bucket1_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);
        full_object_crc64nvme(&helper, &bucket1, LARGE_FILE_KEY).await;

        let stats = copy(
            &["--disable-additional-checksum-verify"],
            &bucket1_url,
            &bucket2_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 6);
        assert_eq!(stats.e_tag_verified, 6);
        assert_eq!(stats.checksum_verified, 0);
        for key in CASE1_KEYS {
            assert_same_crc64nvme(&helper, &bucket1, &bucket2, key).await;
        }
        assert_same_crc64nvme(&helper, &bucket1, &bucket2, LARGE_FILE_KEY).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn local_to_s3_default_checksum_with_disable_etag_verify() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;

        let stats = upload(&["--disable-etag-verify"], CASE1_DIR, &bucket1_url).await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 0);
        assert_eq!(stats.checksum_verified, 5);

        assert_case1_full_object_crc64nvme(&helper, &bucket1).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    #[tokio::test]
    async fn local_to_s3_default_checksum_dry_run() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;

        let stats = upload(&["--dry-run"], CASE1_DIR, &bucket1_url).await;
        assert_eq!(stats.checksum_verified, 0);
        assert!(helper.list_objects(&bucket1, "").await.is_empty());

        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    // A second run skips the objects that the default checksum was uploaded with.
    #[tokio::test]
    async fn local_to_s3_default_checksum_second_run_skips() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;

        let stats = upload(&[], CASE1_DIR, &bucket1_url).await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.checksum_verified, 5);

        let stats = upload(&[], CASE1_DIR, &bucket1_url).await;
        assert_eq!(stats.sync_complete, 0);
        assert_eq!(stats.sync_skip, 5);
        assert_eq!(stats.checksum_verified, 0);

        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    // With a custom endpoint, the default checksum is not used.
    #[tokio::test]
    async fn local_to_s3_target_endpoint_url_disables_default_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let endpoint_url = regional_endpoint_url();
        TestHelper::create_large_file();

        let options = [
            "--target-endpoint-url",
            endpoint_url.as_str(),
            "--target-region",
            REGION,
        ];

        let stats = upload(&options, CASE1_DIR, &bucket1_url).await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 0);

        let stats = upload(&options, LARGE_FILE_DIR, &bucket1_url).await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);

        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    // With a custom endpoint, a checksum option given explicitly is kept.
    #[tokio::test]
    async fn local_to_s3_target_endpoint_url_keeps_explicit_algorithm() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let endpoint_url = regional_endpoint_url();

        let stats = upload(
            &[
                "--target-endpoint-url",
                endpoint_url.as_str(),
                "--target-region",
                REGION,
                "--additional-checksum-algorithm",
                "CRC64NVME",
            ],
            CASE1_DIR,
            &bucket1_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 5);

        assert_case1_full_object_crc64nvme(&helper, &bucket1).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    // ---------------------------------------------------------------------------------------
    // S3 to S3
    // ---------------------------------------------------------------------------------------

    #[tokio::test]
    async fn s3_to_s3_default_checksum_single() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;

        upload(&[], CASE1_DIR, &bucket1_url).await;

        let stats = copy(&[], &bucket1_url, &bucket2_url).await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 5);

        for key in CASE1_KEYS {
            assert_same_crc64nvme(&helper, &bucket1, &bucket2, key).await;
        }

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn s3_to_s3_default_checksum_multipart() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;
        TestHelper::create_large_file();

        upload(&[], LARGE_FILE_DIR, &bucket1_url).await;

        let stats = copy(&[], &bucket1_url, &bucket2_url).await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);

        assert_same_crc64nvme(&helper, &bucket1, &bucket2, LARGE_FILE_KEY).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn s3_to_s3_default_checksum_multipart_auto_chunksize() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;
        TestHelper::create_large_file();

        upload(
            &["--multipart-chunksize", "5MiB"],
            LARGE_FILE_DIR,
            &bucket1_url,
        )
        .await;

        let stats = copy(&["--auto-chunksize"], &bucket1_url, &bucket2_url).await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);

        assert_same_crc64nvme(&helper, &bucket1, &bucket2, LARGE_FILE_KEY).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // A source object with a checksum of another algorithm is transferred without additional
    // checksum verification and without a warning. The target object gets the default checksum.
    #[tokio::test]
    async fn s3_to_s3_default_checksum_source_with_another_algorithm() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;

        helper.sync_test_data_with_sha256(&bucket1_url).await;

        let stats = copy(&[], &bucket1_url, &bucket2_url).await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 0);

        assert_case1_full_object_crc64nvme(&helper, &bucket2).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // A source object with a composite checksum is transferred without additional checksum
    // verification and without a warning.
    #[tokio::test]
    async fn s3_to_s3_default_checksum_source_with_composite_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;

        helper.sync_large_test_data_with_sha256(&bucket1_url).await;
        let head_object_output = helper.head_object(&bucket1, LARGE_FILE_KEY, None).await;
        assert!(head_object_output.checksum_sha256().unwrap().contains('-'));

        let stats = copy(&[], &bucket1_url, &bucket2_url).await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);

        full_object_crc64nvme(&helper, &bucket2, LARGE_FILE_KEY).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // A full object checksum of another algorithm cannot be compared with CRC64NVME either.
    #[tokio::test]
    async fn s3_to_s3_default_checksum_source_with_full_object_crc32() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;

        helper
            .sync_large_test_data_with_crc32_full_object_checksum(&bucket1_url)
            .await;

        let stats = copy(&[], &bucket1_url, &bucket2_url).await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);

        full_object_crc64nvme(&helper, &bucket2, LARGE_FILE_KEY).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // The source objects are uploaded without any checksum option. Amazon S3 may still store a
    // CRC64NVME checksum for them, so the checksum is verified for the objects that have one.
    // Either way, there is no warning.
    #[tokio::test]
    async fn s3_to_s3_default_checksum_source_uploaded_without_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;
        TestHelper::create_large_file();

        upload(&["--disable-default-checksum"], CASE1_DIR, &bucket1_url).await;
        upload(
            &["--disable-default-checksum"],
            LARGE_FILE_DIR,
            &bucket1_url,
        )
        .await;

        let mut keys = CASE1_KEYS.to_vec();
        keys.push(LARGE_FILE_KEY);
        let expected_checksum_verified =
            count_full_object_crc64nvme(&helper, &bucket1, &keys).await;

        let stats = copy(&[], &bucket1_url, &bucket2_url).await;
        assert_eq!(stats.sync_complete, 6);
        assert_eq!(stats.e_tag_verified, 6);
        assert_eq!(stats.checksum_verified, expected_checksum_verified);

        for key in keys {
            full_object_crc64nvme(&helper, &bucket2, key).await;
        }

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn s3_to_s3_default_checksum_with_enable_additional_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;
        TestHelper::create_large_file();

        upload(&[], CASE1_DIR, &bucket1_url).await;
        upload(&[], LARGE_FILE_DIR, &bucket1_url).await;

        let stats = copy(
            &["--enable-additional-checksum"],
            &bucket1_url,
            &bucket2_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 6);
        assert_eq!(stats.e_tag_verified, 6);
        assert_eq!(stats.checksum_verified, 6);

        assert_same_crc64nvme(&helper, &bucket1, &bucket2, LARGE_FILE_KEY).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // Even with --enable-additional-checksum, a source checksum of another algorithm cannot be
    // compared with the default checksum of the target, and that is not worth a warning.
    #[tokio::test]
    async fn s3_to_s3_default_checksum_with_enable_additional_checksum_and_another_algorithm() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;

        helper.sync_test_data_with_sha256(&bucket1_url).await;
        helper.sync_large_test_data_with_sha256(&bucket1_url).await;

        let stats = copy(
            &["--enable-additional-checksum"],
            &bucket1_url,
            &bucket2_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 6);
        assert_eq!(stats.e_tag_verified, 6);
        assert_eq!(stats.checksum_verified, 0);

        assert_case1_full_object_crc64nvme(&helper, &bucket2).await;
        full_object_crc64nvme(&helper, &bucket2, LARGE_FILE_KEY).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // With an explicit target algorithm, a full object checksum of the same algorithm is
    // verified by default.
    #[tokio::test]
    async fn s3_to_s3_explicit_algorithm_verifies_full_object_checksum_by_default() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;

        helper.sync_test_data_with_sha256(&bucket1_url).await;

        let stats = copy(
            &["--additional-checksum-algorithm", "SHA256"],
            &bucket1_url,
            &bucket2_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 5);

        for key in CASE1_KEYS {
            let source = helper.head_object(&bucket1, key, None).await;
            let target = helper.head_object(&bucket2, key, None).await;
            assert!(target.checksum_sha256().is_some());
            assert_eq!(source.checksum_sha256(), target.checksum_sha256());
            assert!(target.checksum_crc64_nvme().is_none());
        }

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // With an explicit target algorithm, a source object with the default checksum is
    // transferred without additional checksum verification and without a warning.
    #[tokio::test]
    async fn s3_to_s3_explicit_algorithm_source_with_default_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;

        upload(&[], CASE1_DIR, &bucket1_url).await;

        let stats = copy(
            &["--additional-checksum-algorithm", "SHA256"],
            &bucket1_url,
            &bucket2_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 0);

        for key in CASE1_KEYS {
            let target = helper.head_object(&bucket2, key, None).await;
            assert!(target.checksum_sha256().is_some());
        }

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // A composite checksum is verified only with --enable-additional-checksum.
    #[tokio::test]
    async fn s3_to_s3_explicit_algorithm_source_with_composite_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;
        let (bucket3, bucket3_url) = create_bucket(&helper).await;

        helper.sync_large_test_data_with_sha256(&bucket1_url).await;

        let stats = copy(
            &["--additional-checksum-algorithm", "SHA256"],
            &bucket1_url,
            &bucket2_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);

        let stats = copy(
            &[
                "--enable-additional-checksum",
                "--additional-checksum-algorithm",
                "SHA256",
            ],
            &bucket1_url,
            &bucket3_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);

        let source = helper.head_object(&bucket1, LARGE_FILE_KEY, None).await;
        for bucket in [&bucket2, &bucket3] {
            let target = helper.head_object(bucket, LARGE_FILE_KEY, None).await;
            assert_eq!(source.checksum_sha256(), target.checksum_sha256());
        }

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
        helper.delete_bucket_with_cascade(&bucket3).await;
    }

    #[tokio::test]
    async fn s3_to_s3_disable_default_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;
        TestHelper::create_large_file();

        upload(&[], CASE1_DIR, &bucket1_url).await;
        upload(&[], LARGE_FILE_DIR, &bucket1_url).await;

        let stats = copy(&["--disable-default-checksum"], &bucket1_url, &bucket2_url).await;
        assert_eq!(stats.sync_complete, 6);
        assert_eq!(stats.e_tag_verified, 6);
        assert_eq!(stats.checksum_verified, 0);

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // A custom endpoint of the source or of the target turns the default checksum off.
    #[tokio::test]
    async fn s3_to_s3_endpoint_url_disables_default_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;
        let (bucket3, bucket3_url) = create_bucket(&helper).await;
        let endpoint_url = regional_endpoint_url();

        upload(&[], CASE1_DIR, &bucket1_url).await;

        let stats = copy(
            &[
                "--source-endpoint-url",
                endpoint_url.as_str(),
                "--source-region",
                REGION,
            ],
            &bucket1_url,
            &bucket2_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 0);

        let stats = copy(
            &[
                "--target-endpoint-url",
                endpoint_url.as_str(),
                "--target-region",
                REGION,
            ],
            &bucket1_url,
            &bucket3_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 0);

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
        helper.delete_bucket_with_cascade(&bucket3).await;
    }

    // With a custom endpoint, checksum options given explicitly are kept.
    #[tokio::test]
    async fn s3_to_s3_endpoint_url_keeps_explicit_checksum_options() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;
        let endpoint_url = regional_endpoint_url();

        upload(&[], CASE1_DIR, &bucket1_url).await;

        let stats = copy(
            &[
                "--source-endpoint-url",
                endpoint_url.as_str(),
                "--source-region",
                REGION,
                "--target-endpoint-url",
                endpoint_url.as_str(),
                "--target-region",
                REGION,
                "--enable-additional-checksum",
                "--additional-checksum-algorithm",
                "CRC64NVME",
            ],
            &bucket1_url,
            &bucket2_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 5);

        for key in CASE1_KEYS {
            assert_same_crc64nvme(&helper, &bucket1, &bucket2, key).await;
        }

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // The CopyObject request is pinned to the ETag of HeadObject and sent with the default
    // checksum algorithm.
    #[tokio::test]
    async fn s3_to_s3_default_checksum_server_side_copy_single() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;

        upload(&[], CASE1_DIR, &bucket1_url).await;

        let stats = copy(&["--server-side-copy"], &bucket1_url, &bucket2_url).await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.checksum_verified, 5);

        for key in CASE1_KEYS {
            assert_same_crc64nvme(&helper, &bucket1, &bucket2, key).await;
        }

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn s3_to_s3_default_checksum_server_side_copy_multipart() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;
        TestHelper::create_large_file();

        upload(&[], LARGE_FILE_DIR, &bucket1_url).await;

        let stats = copy(&["--server-side-copy"], &bucket1_url, &bucket2_url).await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.checksum_verified, 1);

        assert_same_crc64nvme(&helper, &bucket1, &bucket2, LARGE_FILE_KEY).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // The copy of a source object with another algorithm gets the default checksum, and it is
    // not compared with the checksum of the source object.
    #[tokio::test]
    async fn s3_to_s3_default_checksum_server_side_copy_source_with_another_algorithm() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;

        helper.sync_test_data_with_sha256(&bucket1_url).await;

        let stats = copy(&["--server-side-copy"], &bucket1_url, &bucket2_url).await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.checksum_verified, 0);

        assert_case1_full_object_crc64nvme(&helper, &bucket2).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // --disable-multipart-source-if-match also disables the pinning of the CopyObject request.
    #[tokio::test]
    async fn s3_to_s3_server_side_copy_single_with_disable_multipart_source_if_match() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;

        upload(&[], CASE1_DIR, &bucket1_url).await;

        let stats = copy(
            &["--server-side-copy", "--disable-multipart-source-if-match"],
            &bucket1_url,
            &bucket2_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.checksum_verified, 5);

        for key in CASE1_KEYS {
            assert_same_crc64nvme(&helper, &bucket1, &bucket2, key).await;
        }

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // --copy-source-if-match takes precedence over the pinning to the ETag of HeadObject.
    #[tokio::test]
    async fn s3_to_s3_server_side_copy_with_copy_source_if_match() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;
        TestHelper::create_large_file();

        upload(&[], CASE1_DIR, &bucket1_url).await;
        upload(&[], LARGE_FILE_DIR, &bucket1_url).await;

        let stats = copy(
            &["--server-side-copy", "--copy-source-if-match"],
            &bucket1_url,
            &bucket2_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 6);
        assert_eq!(stats.checksum_verified, 6);

        for key in CASE1_KEYS {
            assert_same_crc64nvme(&helper, &bucket1, &bucket2, key).await;
        }
        assert_same_crc64nvme(&helper, &bucket1, &bucket2, LARGE_FILE_KEY).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn s3_to_s3_disable_default_checksum_server_side_copy() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;

        upload(&[], CASE1_DIR, &bucket1_url).await;

        let stats = copy(
            &["--server-side-copy", "--disable-default-checksum"],
            &bucket1_url,
            &bucket2_url,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.checksum_verified, 0);

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn s3_to_s3_default_checksum_versioning() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let (bucket2, bucket2_url) = create_bucket(&helper).await;
        helper.enable_bucket_versioning(&bucket1).await;
        helper.enable_bucket_versioning(&bucket2).await;
        TestHelper::create_large_file();

        upload(&[], CASE1_DIR, &bucket1_url).await;
        upload(&[], LARGE_FILE_DIR, &bucket1_url).await;

        let stats = copy(&["--enable-versioning"], &bucket1_url, &bucket2_url).await;
        assert_eq!(stats.sync_complete, 6);
        assert_eq!(stats.checksum_verified, 6);

        for key in CASE1_KEYS {
            assert_same_crc64nvme(&helper, &bucket1, &bucket2, key).await;
        }
        assert_same_crc64nvme(&helper, &bucket1, &bucket2, LARGE_FILE_KEY).await;

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // ---------------------------------------------------------------------------------------
    // S3 to Local
    // ---------------------------------------------------------------------------------------

    #[tokio::test]
    async fn s3_to_local_default_checksum_single() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let download_dir = new_download_dir();

        upload(&[], CASE1_DIR, &bucket1_url).await;

        let stats = download(&[], &bucket1_url, &download_dir).await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 5);
        assert_case1_downloaded(&download_dir);

        TestHelper::delete_all_files(&download_dir);
        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    #[tokio::test]
    async fn s3_to_local_default_checksum_multipart() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let download_dir = new_download_dir();
        TestHelper::create_large_file();

        upload(&[], LARGE_FILE_DIR, &bucket1_url).await;

        let stats = download(&[], &bucket1_url, &download_dir).await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);
        assert_large_file_downloaded(&download_dir);

        TestHelper::delete_all_files(&download_dir);
        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    // A full object checksum of any algorithm is verified by default.
    #[tokio::test]
    async fn s3_to_local_default_checksum_source_with_full_object_sha256() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let download_dir = new_download_dir();

        helper.sync_test_data_with_sha256(&bucket1_url).await;

        let stats = download(&[], &bucket1_url, &download_dir).await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 5);
        assert_case1_downloaded(&download_dir);

        TestHelper::delete_all_files(&download_dir);
        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    #[tokio::test]
    async fn s3_to_local_default_checksum_source_with_full_object_crc32() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let download_dir = new_download_dir();

        helper
            .sync_large_test_data_with_crc32_full_object_checksum(&bucket1_url)
            .await;

        let stats = download(&[], &bucket1_url, &download_dir).await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);
        assert_large_file_downloaded(&download_dir);

        TestHelper::delete_all_files(&download_dir);
        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    // A composite checksum is verified only with --enable-additional-checksum.
    #[tokio::test]
    async fn s3_to_local_default_checksum_source_with_composite_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let download_dir = new_download_dir();
        let download_dir2 = new_download_dir();

        helper.sync_large_test_data_with_sha256(&bucket1_url).await;
        let head_object_output = helper.head_object(&bucket1, LARGE_FILE_KEY, None).await;
        assert!(head_object_output.checksum_sha256().unwrap().contains('-'));

        let stats = download(&[], &bucket1_url, &download_dir).await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);
        assert_large_file_downloaded(&download_dir);

        let stats = download(
            &["--enable-additional-checksum"],
            &bucket1_url,
            &download_dir2,
        )
        .await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);
        assert_large_file_downloaded(&download_dir2);

        TestHelper::delete_all_files(&download_dir);
        TestHelper::delete_all_files(&download_dir2);
        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    // The source objects are uploaded without any checksum option. Amazon S3 may still store a
    // CRC64NVME checksum for them, so the checksum is verified for the objects that have one.
    // Either way, there is no warning.
    #[tokio::test]
    async fn s3_to_local_default_checksum_source_uploaded_without_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let download_dir = new_download_dir();
        TestHelper::create_large_file();

        upload(&["--disable-default-checksum"], CASE1_DIR, &bucket1_url).await;
        upload(
            &["--disable-default-checksum"],
            LARGE_FILE_DIR,
            &bucket1_url,
        )
        .await;

        let mut keys = CASE1_KEYS.to_vec();
        keys.push(LARGE_FILE_KEY);
        let expected_checksum_verified =
            count_full_object_crc64nvme(&helper, &bucket1, &keys).await;

        let stats = download(&[], &bucket1_url, &download_dir).await;
        assert_eq!(stats.sync_complete, 6);
        assert_eq!(stats.e_tag_verified, 6);
        assert_eq!(stats.checksum_verified, expected_checksum_verified);
        assert_case1_downloaded(&download_dir);
        assert_large_file_downloaded(&download_dir);

        TestHelper::delete_all_files(&download_dir);
        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    #[tokio::test]
    async fn s3_to_local_disable_default_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let download_dir = new_download_dir();
        TestHelper::create_large_file();

        upload(&[], CASE1_DIR, &bucket1_url).await;
        upload(&[], LARGE_FILE_DIR, &bucket1_url).await;

        let stats = download(&["--disable-default-checksum"], &bucket1_url, &download_dir).await;
        assert_eq!(stats.sync_complete, 6);
        assert_eq!(stats.e_tag_verified, 6);
        assert_eq!(stats.checksum_verified, 0);
        assert_case1_downloaded(&download_dir);
        assert_large_file_downloaded(&download_dir);

        TestHelper::delete_all_files(&download_dir);
        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    // --disable-default-checksum does not affect --enable-additional-checksum.
    #[tokio::test]
    async fn s3_to_local_disable_default_checksum_keeps_enable_additional_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let download_dir = new_download_dir();

        upload(&[], CASE1_DIR, &bucket1_url).await;

        let stats = download(
            &["--disable-default-checksum", "--enable-additional-checksum"],
            &bucket1_url,
            &download_dir,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 5);
        assert_case1_downloaded(&download_dir);

        TestHelper::delete_all_files(&download_dir);
        helper.delete_bucket_with_cascade(&bucket1).await;
    }

    #[tokio::test]
    async fn s3_to_local_source_endpoint_url_disables_default_checksum() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let (bucket1, bucket1_url) = create_bucket(&helper).await;
        let download_dir = new_download_dir();
        let download_dir2 = new_download_dir();
        let endpoint_url = regional_endpoint_url();

        upload(&[], CASE1_DIR, &bucket1_url).await;

        let stats = download(
            &[
                "--source-endpoint-url",
                endpoint_url.as_str(),
                "--source-region",
                REGION,
            ],
            &bucket1_url,
            &download_dir,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 0);
        assert_case1_downloaded(&download_dir);

        // A checksum option given explicitly is kept.
        let stats = download(
            &[
                "--source-endpoint-url",
                endpoint_url.as_str(),
                "--source-region",
                REGION,
                "--enable-additional-checksum",
            ],
            &bucket1_url,
            &download_dir2,
        )
        .await;
        assert_eq!(stats.sync_complete, 5);
        assert_eq!(stats.e_tag_verified, 5);
        assert_eq!(stats.checksum_verified, 5);
        assert_case1_downloaded(&download_dir2);

        TestHelper::delete_all_files(&download_dir);
        TestHelper::delete_all_files(&download_dir2);
        helper.delete_bucket_with_cascade(&bucket1).await;
    }
}
