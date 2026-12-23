// Integration tests that drive the compiled `s3sync` binary against local directories only.
// These do not touch AWS and run as part of the normal `cargo test` run (they are not gated
// behind the `e2e_test` cfg).

use std::fs;
use std::process::Command;

fn s3sync_command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_s3sync"));
    // Local-to-local runs need no AWS configuration; clear it for isolation.
    command.env_remove("AWS_PROFILE");
    command.env_remove("AWS_ACCESS_KEY_ID");
    command.env_remove("AWS_SECRET_ACCESS_KEY");
    command.env_remove("AWS_SESSION_TOKEN");
    command.env_remove("RUST_LOG");
    command
}

#[test]
fn auto_complete_shell_outputs_completion() {
    let output = s3sync_command()
        .args(["--auto-complete-shell", "bash"])
        .output()
        .unwrap();

    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("s3sync"));
}

#[test]
fn invalid_args_exit_with_error() {
    // --enable-versioning requires both storages to be S3; local paths make it invalid.
    let temp_dir = tempfile::tempdir().unwrap();
    let source = temp_dir.path().join("source");
    let target = temp_dir.path().join("target");
    fs::create_dir_all(&source).unwrap();
    fs::create_dir_all(&target).unwrap();

    let output = s3sync_command()
        .arg("--allow-both-local-storage")
        .arg("--enable-versioning")
        .arg(source.to_str().unwrap())
        .arg(target.to_str().unwrap())
        .output()
        .unwrap();

    assert!(!output.status.success());
}

#[test]
fn local_to_local_sync_succeeds_with_tracing() {
    let temp_dir = tempfile::tempdir().unwrap();
    let source = temp_dir.path().join("source");
    let target = temp_dir.path().join("target");
    fs::create_dir_all(&source).unwrap();
    fs::create_dir_all(&target).unwrap();
    fs::write(source.join("data.dat"), b"hello world").unwrap();

    let output = s3sync_command()
        .arg("-v")
        .arg("--disable-color-tracing")
        .arg("--allow-both-local-storage")
        .arg(source.to_str().unwrap())
        .arg(target.to_str().unwrap())
        .output()
        .unwrap();

    assert!(output.status.success());
    let copied = fs::read(target.join("data.dat")).unwrap();
    assert_eq!(copied, b"hello world");
}

#[test]
fn local_to_local_sync_stderr_tracing_succeeds() {
    let temp_dir = tempfile::tempdir().unwrap();
    let source = temp_dir.path().join("source");
    let target = temp_dir.path().join("target");
    fs::create_dir_all(&source).unwrap();
    fs::create_dir_all(&target).unwrap();
    fs::write(source.join("data.dat"), b"data12").unwrap();

    let output = s3sync_command()
        .arg("-v")
        .arg("--aws-sdk-tracing")
        .arg("--allow-both-local-storage")
        .arg(source.to_str().unwrap())
        .arg(target.to_str().unwrap())
        .output()
        .unwrap();

    assert!(output.status.success());
    assert!(target.join("data.dat").exists());
}

#[test]
#[cfg(target_family = "unix")]
fn local_to_local_sync_warning_exit_code() {
    use std::os::unix::fs::PermissionsExt;

    assert!(
        !nix::unistd::geteuid().is_root(),
        "tests must not run as root"
    );

    let temp_dir = tempfile::tempdir().unwrap();
    let source = temp_dir.path().join("source");
    let target = temp_dir.path().join("target");
    fs::create_dir_all(&source).unwrap();
    fs::create_dir_all(&target).unwrap();

    // A readable file is synced successfully, while an unreadable subdirectory makes the
    // directory listing emit a SyncWarning, so s3sync exits with the warning exit code (3).
    fs::write(source.join("data.dat"), b"hello world").unwrap();
    let locked_subdir = source.join("locked");
    fs::create_dir(&locked_subdir).unwrap();
    fs::set_permissions(&locked_subdir, fs::Permissions::from_mode(0o000)).unwrap();

    let output = s3sync_command()
        .arg("--allow-both-local-storage")
        .arg(source.to_str().unwrap())
        .arg(target.to_str().unwrap())
        .output()
        .unwrap();

    // Restore permissions so the temp dir can be cleaned up.
    fs::set_permissions(&locked_subdir, fs::Permissions::from_mode(0o755)).unwrap();

    assert_eq!(output.status.code(), Some(3));
}

/// Run a local-to-local sync with the environment variables, and return the output and whether the
/// object was transferred.
fn sync_with_env(envs: &[(&str, &str)]) -> (std::process::Output, bool) {
    let temp_dir = tempfile::tempdir().unwrap();
    let source = temp_dir.path().join("source");
    let target = temp_dir.path().join("target");
    fs::create_dir_all(&source).unwrap();
    fs::create_dir_all(&target).unwrap();
    fs::write(source.join("data.dat"), b"hello world").unwrap();

    let output = s3sync_command()
        .envs(envs.iter().copied())
        .arg("--allow-both-local-storage")
        .arg(source.to_str().unwrap())
        .arg(target.to_str().unwrap())
        .output()
        .unwrap();

    (output, target.join("data.dat").exists())
}

#[test]
fn removed_env_vars_exit_with_error() {
    let (output, transferred) = sync_with_env(&[
        ("MAX_DELETE", "10"),
        ("FILTER_EXCLUDE_REGEX", "secret-pattern"),
    ]);

    assert_eq!(output.status.code(), Some(2));
    assert!(!transferred);

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("MAX_DELETE (--max-delete)"), "{stderr}");
    assert!(
        stderr.contains("FILTER_EXCLUDE_REGEX (--filter-exclude-regex)"),
        "{stderr}"
    );
    assert!(!stderr.contains("secret-pattern"), "{stderr}");
}

#[test]
fn removed_env_vars_with_generic_names_exit_with_error() {
    for (name, option) in [
        ("DRY_RUN", "--dry-run"),
        ("DELETE", "--delete"),
        ("IF_MATCH", "--if-match"),
        ("IF_NONE_MATCH", "--if-none-match"),
        ("CONTENT_TYPE", "--content-type"),
        ("CONTENT_ENCODING", "--content-encoding"),
        ("CONTENT_LANGUAGE", "--content-language"),
        ("CONTENT_DISPOSITION", "--content-disposition"),
        ("CACHE_CONTROL", "--cache-control"),
        ("EXPIRES", "--expires"),
        ("METADATA", "--metadata"),
        ("TAGGING", "--tagging"),
        ("ACL", "--acl"),
        ("SSE", "--sse"),
    ] {
        let (output, transferred) = sync_with_env(&[(name, "true")]);

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{name}: {stderr}");
        assert!(!transferred, "{name}");
        assert!(
            stderr.contains(&format!("  {name} ({option})\n")),
            "{stderr}"
        );
    }
}

#[test]
fn removed_env_var_with_empty_value_exits_with_error() {
    let (output, transferred) = sync_with_env(&[("FILTER_INCLUDE_REGEX", "")]);

    assert_eq!(output.status.code(), Some(2));
    assert!(!transferred);
}

#[test]
fn auto_complete_shell_ignores_removed_env_vars() {
    let output = s3sync_command()
        .env("MAX_DELETE", "10")
        .args(["--auto-complete-shell", "bash"])
        .output()
        .unwrap();

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(!output.stdout.is_empty());
}

#[test]
fn supported_and_aws_sdk_env_vars_are_accepted() {
    let (output, transferred) = sync_with_env(&[
        ("WORKER_SIZE", "4"),
        // Read by the AWS SDK.
        ("AWS_CONFIG_FILE", "/nonexistent/config"),
        ("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent/credentials"),
        ("JSON_TRACING", "true"),
        ("AWS_MAX_ATTEMPTS", "5"),
        ("READ_TIMEOUT_MILLISECONDS", "1000"),
    ]);

    assert!(output.status.success());
    assert!(transferred);
}
