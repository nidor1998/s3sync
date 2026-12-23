use aws_config::meta::region::{ProvideRegion, RegionProviderChain};
use aws_config::retry::RetryConfig;
use aws_config::{BehaviorVersion, ConfigLoader};
use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};
use aws_sdk_s3::Client;
use aws_sdk_s3::config::Builder;
use std::borrow::Cow;
use std::time::Duration;

use crate::config::ClientConfig;
use aws_smithy_runtime_api::client::stalled_stream_protection::StalledStreamProtectionConfig;
use aws_smithy_types::timeout::TimeoutConfig;
use aws_types::SdkConfig;
use aws_types::os_shim_internal::{Env, Fs};
use aws_types::region::Region;
use aws_types::service_config::ServiceConfigKey;

impl ClientConfig {
    /// Returns true if the S3 client built from this config uses a custom endpoint URL.
    ///
    /// Besides `endpoint_url` of this config, this covers the endpoints the SDK loads by itself:
    /// `AWS_ENDPOINT_URL`/`AWS_ENDPOINT_URL_S3` and `endpoint_url` in the profile.
    pub async fn has_custom_endpoint_url(&self) -> bool {
        resolve_endpoint_url(&self.load_sdk_config().await).is_some()
    }

    pub async fn create_client(&self) -> Client {
        self.build_client(None).await
    }

    /// Creates the S3 client used for `bucket`.
    ///
    /// Unlike `create_client()`, `s3.addressing_style = path` in the profile is not applied to
    /// a bucket given as an ARN, which the SDK rejects with path-style addressing.
    pub(crate) async fn create_client_for_bucket(&self, bucket: &str) -> Client {
        self.build_client(Some(bucket)).await
    }

    async fn build_client(&self, bucket: Option<&str>) -> Client {
        let mut config_builder = Builder::from(&self.load_sdk_config().await)
            .force_path_style(self.resolve_force_path_style(bucket).await)
            .request_checksum_calculation(self.request_checksum_calculation)
            .accelerate(self.accelerate);

        if let Some(timeout_config) = self.build_timeout_config() {
            config_builder = config_builder.timeout_config(timeout_config);
        }

        Client::from_conf(config_builder.build())
    }

    /// Returns true if path-style addressing is requested by `force_path_style` of this config
    /// or by `s3.addressing_style = path` in the profile.
    ///
    /// The SDK does not read `addressing_style` by itself, so the profile the SDK config is
    /// loaded from (the specified one, otherwise `AWS_PROFILE` or `default`) is read here.
    ///
    /// The profile setting is a preference shared by every command that uses the profile, so
    /// it is ignored where the SDK rejects path-style addressing: with Transfer Acceleration
    /// and with a bucket given as an ARN. `force_path_style` is explicit and is kept as is.
    async fn resolve_force_path_style(&self, bucket: Option<&str>) -> bool {
        if self.force_path_style {
            return true;
        }

        if self.accelerate || bucket.is_some_and(is_arn_bucket) {
            return false;
        }

        let profile_name = match &self.credential {
            crate::types::S3Credentials::Profile(profile_name) => {
                Some(Cow::Owned(profile_name.clone()))
            }
            _ => None,
        };
        // Read the same files as the SDK config, so that the addressing style does not come
        // from a different file than the endpoint URL and the region.
        let profile_files = self.build_profile_files().unwrap_or_default();

        // An unreadable or invalid config file is reported by the SDK when it matters.
        let Ok(profile_set) =
            aws_config::profile::load(&Fs::real(), &Env::real(), &profile_files, profile_name)
                .await
        else {
            return false;
        };

        profile_set
            .get("s3")
            .and_then(parse_s3_addressing_style)
            .is_some_and(|addressing_style| addressing_style.eq_ignore_ascii_case("path"))
    }

    async fn load_sdk_config(&self) -> SdkConfig {
        self.build_sdk_config_loader().load().await
    }

    fn build_sdk_config_loader(&self) -> ConfigLoader {
        let config_loader = if self.disable_stalled_stream_protection {
            aws_config::defaults(BehaviorVersion::latest())
                .stalled_stream_protection(StalledStreamProtectionConfig::disabled())
        } else {
            aws_config::defaults(BehaviorVersion::latest())
                .stalled_stream_protection(StalledStreamProtectionConfig::enabled().build())
        };
        let mut config_loader = self
            .load_config_credential(config_loader)
            .retry_config(self.build_retry_config());

        if let Some(region_provider) = self.build_region_provider() {
            config_loader = config_loader.region(region_provider);
        }

        // Select the profile for the whole SDK config, not only for the credentials and the
        // region. Otherwise the remaining profile settings, such as `endpoint_url` in the
        // `[services ...]` section the profile refers to, are read from the default profile.
        if let crate::types::S3Credentials::Profile(profile_name) = &self.credential {
            config_loader = config_loader.profile_name(profile_name);
        }

        // The custom file locations apply with every credential, as AWS_CONFIG_FILE and
        // AWS_SHARED_CREDENTIALS_FILE do. Without a profile, the SDK selects the profile in them
        // as in its default files (AWS_PROFILE, otherwise `default`).
        if let Some(profile_files) = self.build_profile_files() {
            config_loader = config_loader.profile_files(profile_files);
        }

        if let Some(endpoint_url) = &self.endpoint_url {
            config_loader = config_loader.endpoint_url(endpoint_url);
        };

        config_loader
    }

    fn load_config_credential(&self, mut config_loader: ConfigLoader) -> ConfigLoader {
        match &self.credential {
            crate::types::S3Credentials::Credentials { access_keys } => {
                let credentials = aws_sdk_s3::config::Credentials::new(
                    access_keys.access_key.to_string(),
                    access_keys.secret_access_key.to_string(),
                    access_keys.session_token.clone(),
                    None,
                    "",
                );
                config_loader = config_loader.credentials_provider(credentials);
            }
            crate::types::S3Credentials::Profile(profile_name) => {
                let mut builder = aws_config::profile::ProfileFileCredentialsProvider::builder();

                if let Some(profile_files) = self.build_profile_files() {
                    builder = builder.profile_files(profile_files)
                }

                config_loader =
                    config_loader.credentials_provider(builder.profile_name(profile_name).build());
            }
            crate::types::S3Credentials::FromEnvironment => {}
            crate::types::S3Credentials::NoSignRequest => {
                config_loader = config_loader.no_credentials();
            }
        }
        config_loader
    }

    // Returns None to let the SDK config resolve the region with the default chain of the SDK
    // (environment variables, the profile, IMDS). Unlike `or_default_provider()`, that chain reads
    // the profile files of the SDK config, so it honors the custom file locations.
    fn build_region_provider(&self) -> Option<Box<dyn ProvideRegion>> {
        if matches!(
            &self.credential,
            crate::types::S3Credentials::FromEnvironment
                | crate::types::S3Credentials::NoSignRequest
        ) {
            return self
                .region
                .clone()
                .map(|region| Box::new(Region::new(region)) as Box<dyn ProvideRegion>);
        }

        let mut builder = aws_config::profile::ProfileFileRegionProvider::builder();

        if let Some(profile_files) = self.build_profile_files() {
            builder = builder.profile_files(profile_files);
        }

        if let crate::types::S3Credentials::Profile(profile_name) = &self.credential {
            builder = builder.profile_name(profile_name)
        }

        Some(Box::new(
            RegionProviderChain::first_try(self.region.clone().map(Region::new))
                .or_else(builder.build()),
        ))
    }

    // Build a single EnvConfigFiles covering BOTH the config and credentials
    // files so profile resolution sees the same set of files for region and
    // credentials. Custom paths are wired in for whichever flag the user
    // supplied; the default location is included for the other kind so that
    // e.g. `--aws-config-file` does not silently drop `~/.aws/credentials`.
    // Returns None when neither path is provided so the SDK uses its defaults.
    fn build_profile_files(&self) -> Option<EnvConfigFiles> {
        let aws_config_file = self.client_config_location.aws_config_file.as_ref();
        let aws_shared_credentials_file = self
            .client_config_location
            .aws_shared_credentials_file
            .as_ref();

        if aws_config_file.is_none() && aws_shared_credentials_file.is_none() {
            return None;
        }

        let mut builder = EnvConfigFiles::builder();

        match aws_config_file {
            Some(path) => builder = builder.with_file(EnvConfigFileKind::Config, path),
            None => builder = builder.include_default_config_file(true),
        }

        match aws_shared_credentials_file {
            Some(path) => builder = builder.with_file(EnvConfigFileKind::Credentials, path),
            None => builder = builder.include_default_credentials_file(true),
        }

        Some(builder.build())
    }

    fn build_retry_config(&self) -> RetryConfig {
        RetryConfig::standard()
            .with_max_attempts(self.retry_config.aws_max_attempts)
            .with_initial_backoff(std::time::Duration::from_millis(
                self.retry_config.initial_backoff_milliseconds,
            ))
    }

    fn build_timeout_config(&self) -> Option<TimeoutConfig> {
        // TimeoutConfig is optional, but setting each timeout to None does not cause the SDK to use default timeouts.
        let operation_timeout = self
            .cli_timeout_config
            .operation_timeout_milliseconds
            .map(Duration::from_millis);
        let operation_attempt_timeout = self
            .cli_timeout_config
            .operation_attempt_timeout_milliseconds
            .map(Duration::from_millis);
        let connect_timeout = self
            .cli_timeout_config
            .connect_timeout_milliseconds
            .map(Duration::from_millis);
        let read_timeout = self
            .cli_timeout_config
            .read_timeout_milliseconds
            .map(Duration::from_millis);

        if operation_timeout.is_none()
            && operation_attempt_timeout.is_none()
            && connect_timeout.is_none()
            && read_timeout.is_none()
        {
            return None;
        }

        let mut builder = TimeoutConfig::builder();

        builder = if let Some(operation_timeout) = operation_timeout {
            builder.operation_timeout(operation_timeout)
        } else {
            builder
        };

        builder = if let Some(operation_attempt_timeout) = operation_attempt_timeout {
            builder.operation_attempt_timeout(operation_attempt_timeout)
        } else {
            builder
        };

        builder = if let Some(connect_timeout) = connect_timeout {
            builder.connect_timeout(connect_timeout)
        } else {
            builder
        };

        builder = if let Some(read_timeout) = read_timeout {
            builder.read_timeout(read_timeout)
        } else {
            builder
        };

        Some(builder.build())
    }
}

// Extracts `addressing_style` from the nested `s3` settings of a profile, which the SDK keeps
// as raw `key = value` lines.
fn parse_s3_addressing_style(s3_settings: &str) -> Option<&str> {
    s3_settings.lines().find_map(|line| {
        let (key, value) = line.split_once('=')?;
        (key.trim() == "addressing_style").then(|| value.trim())
    })
}

// Returns true if the bucket is given as an ARN, e.g. a Multi-Region Access Point.
fn is_arn_bucket(bucket: &str) -> bool {
    bucket.starts_with("arn:")
}

// Resolves the endpoint URL in the same order as `aws_sdk_s3::config::Builder::from(&SdkConfig)`.
fn resolve_endpoint_url(sdk_config: &SdkConfig) -> Option<String> {
    if sdk_config.get_origin("endpoint_url").is_client_config() {
        return sdk_config.endpoint_url().map(str::to_string);
    }

    let service_config_key = ServiceConfigKey::builder()
        .service_id("S3")
        .env("AWS_ENDPOINT_URL")
        .profile("endpoint_url")
        .build()
        .expect("all fields are set");

    sdk_config
        .service_config()
        .and_then(|service_config| service_config.load_config(service_config_key))
        .or_else(|| sdk_config.endpoint_url().map(str::to_string))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{AccessKeys, ClientConfigLocation};
    use aws_smithy_types::checksum_config::RequestChecksumCalculation;
    use std::sync::Arc;
    use tokio::sync::Semaphore;
    use tracing_subscriber::EnvFilter;

    #[test]
    fn resolve_endpoint_url_without_endpoint_url() {
        let sdk_config = SdkConfig::builder().build();

        assert_eq!(resolve_endpoint_url(&sdk_config), None);
    }

    #[test]
    fn resolve_endpoint_url_with_endpoint_url() {
        let sdk_config = SdkConfig::builder()
            .endpoint_url("https://my.endpoint.local")
            .build();

        assert_eq!(
            resolve_endpoint_url(&sdk_config),
            Some("https://my.endpoint.local".to_string())
        );
    }

    #[tokio::test]
    async fn create_client_from_credentials() {
        init_dummy_tracing_subscriber();

        let client_config = ClientConfig {
            client_config_location: ClientConfigLocation {
                aws_config_file: None,
                aws_shared_credentials_file: None,
            },
            credential: crate::types::S3Credentials::Credentials {
                access_keys: AccessKeys {
                    access_key: "my_access_key".to_string(),
                    secret_access_key: "my_secret_access_key".to_string(),
                    session_token: Some("my_session_token".to_string()),
                },
            },
            region: Some("my-region".to_string()),
            endpoint_url: Some("https://my.endpoint.local".to_string()),
            force_path_style: false,
            retry_config: crate::config::RetryConfig {
                aws_max_attempts: 10,
                initial_backoff_milliseconds: 100,
            },
            cli_timeout_config: crate::config::CLITimeoutConfig {
                operation_timeout_milliseconds: None,
                operation_attempt_timeout_milliseconds: None,
                connect_timeout_milliseconds: None,
                read_timeout_milliseconds: None,
            },
            disable_stalled_stream_protection: false,
            request_checksum_calculation: RequestChecksumCalculation::WhenRequired,
            parallel_upload_semaphore: Arc::new(Semaphore::new(1)),
            accelerate: false,
            request_payer: None,
        };

        assert!(client_config.has_custom_endpoint_url().await);

        let client = client_config.create_client().await;

        let retry_config = client.config().retry_config().unwrap();
        assert_eq!(retry_config.max_attempts(), 10);
        assert_eq!(
            retry_config.initial_backoff(),
            std::time::Duration::from_millis(100)
        );

        let timeout_config = client.config().timeout_config().unwrap();
        assert!(timeout_config.operation_timeout().is_none());
        assert!(timeout_config.operation_attempt_timeout().is_none());
        assert!(timeout_config.connect_timeout().is_some());
        assert!(timeout_config.read_timeout().is_none());
        assert!(timeout_config.has_timeouts());

        // AWS SDK have default connect timeout
        assert_eq!(
            timeout_config.connect_timeout(),
            Some(Duration::from_millis(3100))
        );

        assert_eq!(
            client.config().region().unwrap().to_string(),
            "my-region".to_string()
        );
    }

    #[tokio::test]
    async fn create_client_from_credentials_with_default_region() {
        init_dummy_tracing_subscriber();

        let client_config = ClientConfig {
            client_config_location: ClientConfigLocation {
                aws_config_file: None,
                aws_shared_credentials_file: None,
            },
            credential: crate::types::S3Credentials::Credentials {
                access_keys: AccessKeys {
                    access_key: "my_access_key".to_string(),
                    secret_access_key: "my_secret_access_key".to_string(),
                    session_token: Some("my_session_token".to_string()),
                },
            },
            region: None,
            endpoint_url: Some("https://my.endpoint.local".to_string()),
            force_path_style: false,
            retry_config: crate::config::RetryConfig {
                aws_max_attempts: 10,
                initial_backoff_milliseconds: 100,
            },
            cli_timeout_config: crate::config::CLITimeoutConfig {
                operation_timeout_milliseconds: Some(1000),
                operation_attempt_timeout_milliseconds: Some(2000),
                connect_timeout_milliseconds: Some(3000),
                read_timeout_milliseconds: Some(4000),
            },
            disable_stalled_stream_protection: false,
            request_checksum_calculation: RequestChecksumCalculation::WhenRequired,
            parallel_upload_semaphore: Arc::new(Semaphore::new(1)),
            accelerate: false,
            request_payer: None,
        };

        let client = client_config.create_client().await;

        let retry_config = client.config().retry_config().unwrap();
        assert_eq!(retry_config.max_attempts(), 10);
        assert_eq!(
            retry_config.initial_backoff(),
            std::time::Duration::from_millis(100)
        );

        let timeout_config = client.config().timeout_config().unwrap();
        assert_eq!(
            timeout_config.operation_timeout(),
            Some(Duration::from_millis(1000))
        );
        assert_eq!(
            timeout_config.operation_attempt_timeout(),
            Some(Duration::from_millis(2000))
        );
        assert_eq!(
            timeout_config.connect_timeout(),
            Some(Duration::from_millis(3000))
        );
        assert_eq!(
            timeout_config.read_timeout(),
            Some(Duration::from_millis(4000))
        );
        assert!(timeout_config.has_timeouts());
    }

    #[tokio::test]
    async fn create_client_no_sign_request() {
        init_dummy_tracing_subscriber();

        let client_config = ClientConfig {
            client_config_location: ClientConfigLocation {
                aws_config_file: None,
                aws_shared_credentials_file: None,
            },
            credential: crate::types::S3Credentials::NoSignRequest,
            region: Some("us-east-1".to_string()),
            endpoint_url: None,
            force_path_style: false,
            retry_config: crate::config::RetryConfig {
                aws_max_attempts: 10,
                initial_backoff_milliseconds: 100,
            },
            cli_timeout_config: crate::config::CLITimeoutConfig {
                operation_timeout_milliseconds: None,
                operation_attempt_timeout_milliseconds: None,
                connect_timeout_milliseconds: None,
                read_timeout_milliseconds: None,
            },
            disable_stalled_stream_protection: false,
            request_checksum_calculation: RequestChecksumCalculation::WhenRequired,
            parallel_upload_semaphore: Arc::new(Semaphore::new(1)),
            accelerate: false,
            request_payer: None,
        };

        let client = client_config.create_client().await;

        assert_eq!(
            client.config().region().unwrap().to_string(),
            "us-east-1".to_string()
        );
    }

    #[tokio::test]
    async fn create_client_from_custom_profile() {
        init_dummy_tracing_subscriber();

        let client_config = ClientConfig {
            client_config_location: ClientConfigLocation {
                aws_config_file: Some("./test_data/test_config/config".into()),
                aws_shared_credentials_file: Some("./test_data/test_config/credentials".into()),
            },
            credential: crate::types::S3Credentials::Profile("aws".to_string()),
            region: Some("my-region".to_string()),
            endpoint_url: Some("https://my.endpoint.local".to_string()),
            force_path_style: false,
            retry_config: crate::config::RetryConfig {
                aws_max_attempts: 10,
                initial_backoff_milliseconds: 100,
            },
            cli_timeout_config: crate::config::CLITimeoutConfig {
                operation_timeout_milliseconds: None,
                operation_attempt_timeout_milliseconds: None,
                connect_timeout_milliseconds: None,
                read_timeout_milliseconds: None,
            },
            disable_stalled_stream_protection: false,
            request_checksum_calculation: RequestChecksumCalculation::WhenRequired,
            parallel_upload_semaphore: Arc::new(Semaphore::new(1)),
            accelerate: false,
            request_payer: None,
        };

        let client = client_config.create_client().await;

        let retry_config = client.config().retry_config().unwrap();
        assert_eq!(retry_config.max_attempts(), 10);
        assert_eq!(
            retry_config.initial_backoff(),
            std::time::Duration::from_millis(100)
        );

        assert_eq!(
            client.config().region().unwrap().to_string(),
            "my-region".to_string()
        );
    }

    #[tokio::test]
    async fn create_client_from_custom_timeout() {
        init_dummy_tracing_subscriber();

        let client_config = ClientConfig {
            client_config_location: ClientConfigLocation {
                aws_config_file: Some("./test_data/test_config/config".into()),
                aws_shared_credentials_file: Some("./test_data/test_config/credentials".into()),
            },
            credential: crate::types::S3Credentials::Profile("aws".to_string()),
            region: Some("my-region".to_string()),
            endpoint_url: Some("https://my.endpoint.local".to_string()),
            force_path_style: false,
            retry_config: crate::config::RetryConfig {
                aws_max_attempts: 10,
                initial_backoff_milliseconds: 100,
            },
            cli_timeout_config: crate::config::CLITimeoutConfig {
                operation_timeout_milliseconds: Some(1000),
                operation_attempt_timeout_milliseconds: None,
                connect_timeout_milliseconds: None,
                read_timeout_milliseconds: None,
            },
            disable_stalled_stream_protection: false,
            request_checksum_calculation: RequestChecksumCalculation::WhenRequired,
            parallel_upload_semaphore: Arc::new(Semaphore::new(1)),
            accelerate: false,
            request_payer: None,
        };

        let client = client_config.create_client().await;

        let retry_config = client.config().retry_config().unwrap();
        assert_eq!(retry_config.max_attempts(), 10);
        assert_eq!(
            retry_config.initial_backoff(),
            std::time::Duration::from_millis(100)
        );

        let timeout_config = client.config().timeout_config().unwrap();
        assert_eq!(
            timeout_config.operation_timeout(),
            Some(Duration::from_millis(1000))
        );
        assert!(timeout_config.operation_attempt_timeout().is_none());
        assert!(timeout_config.connect_timeout().is_some());
        assert!(timeout_config.read_timeout().is_none());
        assert!(timeout_config.has_timeouts());

        assert_eq!(
            client.config().region().unwrap().to_string(),
            "my-region".to_string()
        );
    }

    #[tokio::test]
    async fn create_client_from_custom_timeout_case2() {
        init_dummy_tracing_subscriber();

        let client_config = ClientConfig {
            client_config_location: ClientConfigLocation {
                aws_config_file: Some("./test_data/test_config/config".into()),
                aws_shared_credentials_file: Some("./test_data/test_config/credentials".into()),
            },
            credential: crate::types::S3Credentials::Profile("aws".to_string()),
            region: Some("my-region".to_string()),
            endpoint_url: Some("https://my.endpoint.local".to_string()),
            force_path_style: false,
            retry_config: crate::config::RetryConfig {
                aws_max_attempts: 10,
                initial_backoff_milliseconds: 100,
            },
            cli_timeout_config: crate::config::CLITimeoutConfig {
                operation_timeout_milliseconds: None,
                operation_attempt_timeout_milliseconds: None,
                connect_timeout_milliseconds: Some(1000),
                read_timeout_milliseconds: None,
            },
            disable_stalled_stream_protection: false,
            request_checksum_calculation: RequestChecksumCalculation::WhenRequired,
            parallel_upload_semaphore: Arc::new(Semaphore::new(1)),
            accelerate: false,
            request_payer: None,
        };

        let client = client_config.create_client().await;

        let retry_config = client.config().retry_config().unwrap();
        assert_eq!(retry_config.max_attempts(), 10);
        assert_eq!(
            retry_config.initial_backoff(),
            std::time::Duration::from_millis(100)
        );

        let timeout_config = client.config().timeout_config().unwrap();
        assert!(timeout_config.connect_timeout().is_some());
        assert!(timeout_config.operation_attempt_timeout().is_none());
        assert!(timeout_config.connect_timeout().is_some());
        assert!(timeout_config.read_timeout().is_none());
        assert!(timeout_config.has_timeouts());

        assert_eq!(
            client.config().region().unwrap().to_string(),
            "my-region".to_string()
        );
    }

    #[tokio::test]
    async fn create_client_from_default_profile() {
        init_dummy_tracing_subscriber();

        let client_config = ClientConfig {
            client_config_location: ClientConfigLocation {
                aws_config_file: Some("./test_data/test_config/config".into()),
                aws_shared_credentials_file: Some("./test_data/test_config/credentials".into()),
            },
            credential: crate::types::S3Credentials::Profile("default".to_string()),
            region: None,
            endpoint_url: Some("https://my.endpoint.local".to_string()),
            force_path_style: false,
            retry_config: crate::config::RetryConfig {
                aws_max_attempts: 10,
                initial_backoff_milliseconds: 100,
            },
            cli_timeout_config: crate::config::CLITimeoutConfig {
                operation_timeout_milliseconds: None,
                operation_attempt_timeout_milliseconds: None,
                connect_timeout_milliseconds: None,
                read_timeout_milliseconds: None,
            },
            disable_stalled_stream_protection: false,
            request_checksum_calculation: RequestChecksumCalculation::WhenRequired,
            parallel_upload_semaphore: Arc::new(Semaphore::new(1)),
            accelerate: false,
            request_payer: None,
        };

        let client = client_config.create_client().await;

        let retry_config = client.config().retry_config().unwrap();
        assert_eq!(retry_config.max_attempts(), 10);
        assert_eq!(
            retry_config.initial_backoff(),
            std::time::Duration::from_millis(100)
        );

        assert_eq!(
            client.config().region().unwrap().to_string(),
            "us-west-1".to_string()
        );
    }

    // In cloud environment, this test may fail because of the lack of credentials.
    #[cfg(e2e_test)]
    #[tokio::test]
    async fn create_client_from_env() {
        init_dummy_tracing_subscriber();

        let client_config = ClientConfig {
            client_config_location: ClientConfigLocation {
                aws_config_file: Some("./test_data/test_config/config".into()),
                aws_shared_credentials_file: Some("./test_data/test_config/credentials".into()),
            },
            credential: crate::types::S3Credentials::FromEnvironment,
            region: None,
            endpoint_url: Some("https://my.endpoint.local".to_string()),
            force_path_style: false,
            retry_config: crate::config::RetryConfig {
                aws_max_attempts: 10,
                initial_backoff_milliseconds: 100,
            },
            cli_timeout_config: crate::config::CLITimeoutConfig {
                operation_timeout_milliseconds: None,
                operation_attempt_timeout_milliseconds: None,
                connect_timeout_milliseconds: None,
                read_timeout_milliseconds: None,
            },
            disable_stalled_stream_protection: false,
            request_checksum_calculation: RequestChecksumCalculation::WhenRequired,
            parallel_upload_semaphore: Arc::new(Semaphore::new(1)),
            accelerate: false,
            request_payer: None,
        };

        let _ = client_config.create_client().await;
    }

    #[tokio::test]
    async fn create_client_from_custom_profile_overriding_region() {
        init_dummy_tracing_subscriber();

        let client_config = ClientConfig {
            client_config_location: ClientConfigLocation {
                aws_config_file: Some("./test_data/test_config/config".into()),
                aws_shared_credentials_file: Some("./test_data/test_config/credentials".into()),
            },
            credential: crate::types::S3Credentials::Profile("aws".to_string()),
            region: Some("my-region2".to_string()),
            endpoint_url: Some("https://my.endpoint.local".to_string()),
            force_path_style: false,
            retry_config: crate::config::RetryConfig {
                aws_max_attempts: 10,
                initial_backoff_milliseconds: 100,
            },
            cli_timeout_config: crate::config::CLITimeoutConfig {
                operation_timeout_milliseconds: None,
                operation_attempt_timeout_milliseconds: None,
                connect_timeout_milliseconds: None,
                read_timeout_milliseconds: None,
            },
            disable_stalled_stream_protection: false,
            request_checksum_calculation: RequestChecksumCalculation::WhenRequired,
            parallel_upload_semaphore: Arc::new(Semaphore::new(1)),
            accelerate: false,
            request_payer: None,
        };

        let client = client_config.create_client().await;

        let retry_config = client.config().retry_config().unwrap();
        assert_eq!(retry_config.max_attempts(), 10);
        assert_eq!(
            retry_config.initial_backoff(),
            std::time::Duration::from_millis(100)
        );

        assert_eq!(
            client.config().region().unwrap().to_string(),
            "my-region2".to_string()
        );
    }

    #[tokio::test]
    async fn create_client_from_profile_defined_in_config_file_only() {
        // Profile `from_config_only` exists ONLY in the custom config file
        // (not in the credentials file). Resolving its credentials requires
        // the ProfileFileCredentialsProvider to also read --aws-config-file.
        use aws_sdk_s3::config::ProvideCredentials;

        init_dummy_tracing_subscriber();

        let client_config = ClientConfig {
            client_config_location: ClientConfigLocation {
                aws_config_file: Some("./test_data/test_config/config".into()),
                aws_shared_credentials_file: Some("./test_data/test_config/credentials".into()),
            },
            credential: crate::types::S3Credentials::Profile("from_config_only".to_string()),
            region: None,
            endpoint_url: Some("https://my.endpoint.local".to_string()),
            force_path_style: false,
            retry_config: crate::config::RetryConfig {
                aws_max_attempts: 10,
                initial_backoff_milliseconds: 100,
            },
            cli_timeout_config: crate::config::CLITimeoutConfig {
                operation_timeout_milliseconds: None,
                operation_attempt_timeout_milliseconds: None,
                connect_timeout_milliseconds: None,
                read_timeout_milliseconds: None,
            },
            disable_stalled_stream_protection: false,
            request_checksum_calculation: RequestChecksumCalculation::WhenRequired,
            parallel_upload_semaphore: Arc::new(Semaphore::new(1)),
            accelerate: false,
            request_payer: None,
        };

        // Inspect the loaded SdkConfig directly because aws-sdk-s3's
        // Client::config().credentials_provider() is deprecated and always
        // returns None.
        let sdk_config = client_config.load_sdk_config().await;

        assert_eq!(
            sdk_config.region().unwrap().to_string(),
            "eu-west-1".to_string()
        );

        let provider = sdk_config
            .credentials_provider()
            .expect("credentials provider must be set for Profile credentials");
        let creds = provider
            .provide_credentials()
            .await
            .expect("credentials must resolve from --aws-config-file");

        assert_eq!(creds.access_key_id(), "config_only_access_key");
        assert_eq!(creds.secret_access_key(), "config_only_secret_access_key");
    }

    #[tokio::test]
    async fn create_client_from_profile_with_services_endpoint_url() {
        // `--source-profile`/`--target-profile` must select the profile for the whole
        // SDK config, not only for the credentials and the region. Otherwise
        // `endpoint_url` in the `[services ...]` section the profile refers to is ignored.
        init_dummy_tracing_subscriber();

        let mut client_config = create_client_config_with_location(ClientConfigLocation {
            aws_config_file: Some("./test_data/test_config/config".into()),
            aws_shared_credentials_file: Some("./test_data/test_config/credentials".into()),
        });
        client_config.credential =
            crate::types::S3Credentials::Profile("with_services".to_string());

        // `AWS_ENDPOINT_URL`/`AWS_ENDPOINT_URL_S3` of the host take precedence over the
        // profile, so they are kept out of this load.
        let sdk_config = client_config
            .build_sdk_config_loader()
            .empty_test_environment()
            .load()
            .await;

        assert_eq!(
            resolve_endpoint_url(&sdk_config),
            Some("https://services.endpoint.local".to_string())
        );
        assert!(client_config.has_custom_endpoint_url().await);
    }

    fn create_client_config_with_profile(profile_name: &str) -> ClientConfig {
        let mut client_config = create_client_config_with_location(ClientConfigLocation {
            aws_config_file: Some("./test_data/test_config/config".into()),
            aws_shared_credentials_file: Some("./test_data/test_config/credentials".into()),
        });
        client_config.credential = crate::types::S3Credentials::Profile(profile_name.to_string());
        client_config
    }

    #[tokio::test]
    async fn force_path_style_from_profile_addressing_style() {
        // `s3.addressing_style = path` in the profile is honored, as the AWS CLI does.
        init_dummy_tracing_subscriber();

        let client_config = create_client_config_with_profile("with_path_style");

        assert!(client_config.resolve_force_path_style(None).await);
    }

    #[tokio::test]
    async fn force_path_style_not_set_by_other_addressing_styles() {
        init_dummy_tracing_subscriber();

        // `virtual` (and `auto`) keep the SDK default.
        let client_config = create_client_config_with_profile("with_virtual_style");
        assert!(!client_config.resolve_force_path_style(None).await);

        // No `s3` settings in the profile.
        let client_config = create_client_config_with_profile("aws");
        assert!(!client_config.resolve_force_path_style(None).await);

        // The profile does not exist.
        let client_config = create_client_config_with_profile("no_such_profile");
        assert!(!client_config.resolve_force_path_style(None).await);
    }

    #[tokio::test]
    async fn force_path_style_option_takes_precedence_over_profile() {
        init_dummy_tracing_subscriber();

        let mut client_config = create_client_config_with_profile("with_virtual_style");
        client_config.force_path_style = true;

        assert!(client_config.resolve_force_path_style(None).await);
    }

    #[tokio::test]
    async fn force_path_style_from_profile_ignored_with_accelerate() {
        // The SDK rejects path-style addressing with Transfer Acceleration.
        init_dummy_tracing_subscriber();

        let mut client_config = create_client_config_with_profile("with_path_style");
        client_config.accelerate = true;

        assert!(!client_config.resolve_force_path_style(None).await);
        assert!(
            !client_config
                .resolve_force_path_style(Some("my-bucket"))
                .await
        );
    }

    #[tokio::test]
    async fn force_path_style_from_profile_ignored_with_arn_bucket() {
        // The SDK rejects path-style addressing with a bucket given as an ARN.
        init_dummy_tracing_subscriber();

        let client_config = create_client_config_with_profile("with_path_style");

        assert!(
            !client_config
                .resolve_force_path_style(Some("arn:aws:s3::111111111111:accesspoint/xxxx.mrap"))
                .await
        );
        assert!(
            client_config
                .resolve_force_path_style(Some("my-bucket"))
                .await
        );
    }

    #[tokio::test]
    async fn force_path_style_option_kept_with_accelerate_and_arn_bucket() {
        // The explicit option is not overridden.
        init_dummy_tracing_subscriber();

        let mut client_config = create_client_config_with_profile("with_path_style");
        client_config.force_path_style = true;
        client_config.accelerate = true;

        assert!(
            client_config
                .resolve_force_path_style(Some("arn:aws:s3::111111111111:accesspoint/xxxx.mrap"))
                .await
        );
    }

    #[test]
    fn parse_addressing_style_from_s3_settings() {
        assert_eq!(
            parse_s3_addressing_style("\naddressing_style = path"),
            Some("path")
        );
        assert_eq!(
            parse_s3_addressing_style("\nmax_concurrent_requests = 20\naddressing_style=virtual"),
            Some("virtual")
        );
        assert_eq!(
            parse_s3_addressing_style("\nmax_concurrent_requests = 20"),
            None
        );
        assert_eq!(parse_s3_addressing_style(""), None);
    }

    #[test]
    fn build_profile_files_with_config_file_only() {
        init_dummy_tracing_subscriber();

        // The default credentials file location is included when only
        // --aws-config-file is specified.
        let client_config = create_client_config_with_location(ClientConfigLocation {
            aws_config_file: Some("./test_data/test_config/config".into()),
            aws_shared_credentials_file: None,
        });

        assert!(client_config.build_profile_files().is_some());
    }

    #[test]
    fn build_profile_files_with_credentials_file_only() {
        init_dummy_tracing_subscriber();

        // The default config file location is included when only
        // --aws-shared-credentials-file is specified.
        let client_config = create_client_config_with_location(ClientConfigLocation {
            aws_config_file: None,
            aws_shared_credentials_file: Some("./test_data/test_config/credentials".into()),
        });

        assert!(client_config.build_profile_files().is_some());
    }

    fn create_client_config_without_profile(
        credential: crate::types::S3Credentials,
    ) -> ClientConfig {
        let mut client_config = create_client_config_with_location(ClientConfigLocation {
            aws_config_file: Some("./test_data/test_config/config_with_default_services".into()),
            aws_shared_credentials_file: Some("./test_data/test_config/credentials".into()),
        });
        client_config.credential = credential;
        client_config
    }

    #[tokio::test]
    async fn custom_files_used_without_profile() {
        // Without --source-profile/--target-profile, --aws-config-file and
        // --aws-shared-credentials-file must still be read, as AWS_CONFIG_FILE and
        // AWS_SHARED_CREDENTIALS_FILE are. Otherwise the endpoint, the region and the
        // credentials silently come from ~/.aws instead.
        use aws_sdk_s3::config::ProvideCredentials;

        init_dummy_tracing_subscriber();

        let client_config =
            create_client_config_without_profile(crate::types::S3Credentials::FromEnvironment);

        // The environment of the host (e.g. AWS_PROFILE, AWS_REGION, AWS_ENDPOINT_URL) is kept
        // out of this load.
        let sdk_config = client_config
            .build_sdk_config_loader()
            .empty_test_environment()
            .load()
            .await;

        assert_eq!(
            sdk_config.region().unwrap().to_string(),
            "eu-central-1".to_string()
        );
        assert_eq!(
            resolve_endpoint_url(&sdk_config),
            Some("https://default.endpoint.local".to_string())
        );

        let credentials = sdk_config
            .credentials_provider()
            .unwrap()
            .provide_credentials()
            .await
            .unwrap();
        assert_eq!(credentials.access_key_id(), "my_default_profile_access_key");
        assert_eq!(
            credentials.secret_access_key(),
            "my_default_profile_secret_access_key"
        );
    }

    #[tokio::test]
    async fn custom_files_used_with_no_sign_request() {
        init_dummy_tracing_subscriber();

        let client_config =
            create_client_config_without_profile(crate::types::S3Credentials::NoSignRequest);

        let sdk_config = client_config
            .build_sdk_config_loader()
            .empty_test_environment()
            .load()
            .await;

        assert_eq!(
            sdk_config.region().unwrap().to_string(),
            "eu-central-1".to_string()
        );
        assert_eq!(
            resolve_endpoint_url(&sdk_config),
            Some("https://default.endpoint.local".to_string())
        );
        assert!(sdk_config.credentials_provider().is_none());
    }

    #[tokio::test]
    async fn custom_files_used_with_access_keys() {
        // The access keys of the command line are used, and the other settings come from the
        // custom files.
        use aws_sdk_s3::config::ProvideCredentials;

        init_dummy_tracing_subscriber();

        let client_config =
            create_client_config_without_profile(crate::types::S3Credentials::Credentials {
                access_keys: AccessKeys {
                    access_key: "my_access_key".to_string(),
                    secret_access_key: "my_secret_access_key".to_string(),
                    session_token: None,
                },
            });

        let sdk_config = client_config
            .build_sdk_config_loader()
            .empty_test_environment()
            .load()
            .await;

        assert_eq!(
            resolve_endpoint_url(&sdk_config),
            Some("https://default.endpoint.local".to_string())
        );

        let credentials = sdk_config
            .credentials_provider()
            .unwrap()
            .provide_credentials()
            .await
            .unwrap();
        assert_eq!(credentials.access_key_id(), "my_access_key");
    }

    #[tokio::test]
    async fn explicit_region_and_endpoint_url_take_precedence_over_custom_files_without_profile() {
        init_dummy_tracing_subscriber();

        let mut client_config =
            create_client_config_without_profile(crate::types::S3Credentials::FromEnvironment);
        client_config.region = Some("my-region".to_string());
        client_config.endpoint_url = Some("https://my.endpoint.local".to_string());

        let sdk_config = client_config
            .build_sdk_config_loader()
            .empty_test_environment()
            .load()
            .await;

        assert_eq!(
            sdk_config.region().unwrap().to_string(),
            "my-region".to_string()
        );
        assert_eq!(
            resolve_endpoint_url(&sdk_config),
            Some("https://my.endpoint.local".to_string())
        );
    }

    #[test]
    fn build_profile_files_without_files() {
        init_dummy_tracing_subscriber();

        let client_config = create_client_config_with_location(ClientConfigLocation {
            aws_config_file: None,
            aws_shared_credentials_file: None,
        });

        assert!(client_config.build_profile_files().is_none());
    }

    fn create_client_config_with_location(
        client_config_location: ClientConfigLocation,
    ) -> ClientConfig {
        ClientConfig {
            client_config_location,
            credential: crate::types::S3Credentials::Profile("aws".to_string()),
            region: None,
            endpoint_url: None,
            force_path_style: false,
            retry_config: crate::config::RetryConfig {
                aws_max_attempts: 10,
                initial_backoff_milliseconds: 100,
            },
            cli_timeout_config: crate::config::CLITimeoutConfig {
                operation_timeout_milliseconds: None,
                operation_attempt_timeout_milliseconds: None,
                connect_timeout_milliseconds: None,
                read_timeout_milliseconds: None,
            },
            disable_stalled_stream_protection: false,
            request_checksum_calculation: RequestChecksumCalculation::WhenRequired,
            parallel_upload_semaphore: Arc::new(Semaphore::new(1)),
            accelerate: false,
            request_payer: None,
        }
    }

    fn init_dummy_tracing_subscriber() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                EnvFilter::try_from_default_env()
                    .or_else(|_| EnvFilter::try_new("dummy=trace"))
                    .unwrap(),
            )
            .try_init();
    }
}
