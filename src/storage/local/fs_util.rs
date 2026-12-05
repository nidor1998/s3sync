use std::borrow::Cow;
use std::fs::FileTimes;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result};
use aws_sdk_s3::primitives::DateTime;
use regex::Regex;
use tempfile::NamedTempFile;
use tracing::debug;
#[cfg(unix)]
use tracing::warn;

pub fn check_directory_traversal(key: &str) -> bool {
    key.split(['/', '\\']).any(segment_is_dot_traversal)
}

fn segment_is_dot_traversal(seg: &str) -> bool {
    !seg.is_empty() && seg.trim_end_matches([' ', '.']).is_empty()
}

pub async fn get_file_size(path: &PathBuf) -> Result<u64> {
    Ok(regular_file_metadata(path).await?.len())
}

/// Returns whether `path` (following symlinks) is a regular file.
///
/// A regular file is also opened, so that a file that cannot be read is reported as an error.
pub async fn is_regular_file(path: &PathBuf) -> Result<bool> {
    if !tokio::fs::metadata(path).await?.is_file() {
        return Ok(false);
    }

    open_and_stat_regular_file(path).await?;
    Ok(true)
}

pub async fn get_last_modified(path: &PathBuf) -> Result<DateTime> {
    Ok(DateTime::from(
        regular_file_metadata(path).await?.modified()?,
    ))
}

/// Returns the metadata of `path` (following symlinks) only if it is a regular file.
///
/// The file type is checked with stat(2) before opening, because opening a special file such as
/// a FIFO for reading blocks until a writer appears, and a socket cannot be opened at all.
async fn regular_file_metadata(path: &PathBuf) -> std::io::Result<std::fs::Metadata> {
    if !tokio::fs::metadata(path).await?.is_file() {
        return Err(not_a_regular_file_error(path));
    }

    open_and_stat_regular_file(path).await
}

/// Opens `path` without blocking and returns its metadata, taken from the opened handle, only if
/// it is a regular file.
///
/// The path may be replaced with a FIFO after it was checked with stat(2). On Unix, it is opened
/// with O_NONBLOCK, so that opening a FIFO returns at once instead of blocking until a writer
/// appears, and the file type is verified with fstat(2) on the handle that was opened. The handle
/// is only used for fstat(2) and is closed here, so O_NONBLOCK never affects any read (it has no
/// effect on regular files anyway).
///
/// This only protects this lookup. A caller that reads the file opens the path again with a
/// normal blocking open, so it should call this right before that open to keep the window in
/// which the path can be swapped for a FIFO as small as possible.
async fn open_and_stat_regular_file(path: &Path) -> std::io::Result<std::fs::Metadata> {
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK);

    let metadata = options.open(path).await?.metadata().await?;
    if !metadata.is_file() {
        return Err(not_a_regular_file_error(path));
    }

    Ok(metadata)
}

fn not_a_regular_file_error(path: &Path) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        format!("not a regular file: {}", path.to_string_lossy()),
    )
}

pub fn set_last_modified(
    path: PathBuf,
    key: &str,
    seconds: i64,
    nanos: u32,
) -> std::io::Result<()> {
    let mtime = unix_time_to_system_time(seconds, nanos)?;
    std::fs::set_times(
        key_to_file_path(path, key),
        FileTimes::new().set_modified(mtime),
    )
}

/// Converts a Unix timestamp (`seconds` may be negative, `nanos` is always added forward) to `SystemTime`.
///
/// `nanos` must be less than 1,000,000,000; otherwise `InvalidInput` is returned (as `utimensat` does).
fn unix_time_to_system_time(seconds: i64, nanos: u32) -> std::io::Result<SystemTime> {
    if nanos >= 1_000_000_000 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("last modified time nanoseconds are out of range: nanos={nanos}"),
        ));
    }

    let whole_seconds = if seconds >= 0 {
        SystemTime::UNIX_EPOCH.checked_add(Duration::from_secs(seconds.unsigned_abs()))
    } else {
        SystemTime::UNIX_EPOCH.checked_sub(Duration::from_secs(seconds.unsigned_abs()))
    };

    whole_seconds
        .and_then(|time| time.checked_add(Duration::from_nanos(u64::from(nanos))))
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("last modified time is out of range: seconds={seconds}, nanos={nanos}"),
            )
        })
}

pub fn is_key_a_directory(key: &str) -> bool {
    if cfg!(windows) && key.ends_with('\\') {
        return true;
    }

    key.ends_with('/')
}

pub async fn create_temp_file_from_key(path: &Path, key: &str) -> Result<NamedTempFile> {
    create_directory_if_necessary(path, key).await?;

    let temp_directory_path = key_to_directory_without_filename(path.to_path_buf(), key);
    // NamedTempFile is created with 0o600, so the content being downloaded is never readable by
    // others. The final mode is applied by persist_temp_file() just before the rename.
    let file =
        NamedTempFile::new_in(temp_directory_path).context("NamedTempFile::new_in failed.")?;
    Ok(file)
}

/// Moves the temporary file to `real_path`.
///
/// The temporary file is 0o600 while it is written and verified. On Unix, just before the rename,
/// it gets its final mode:
/// - when an existing regular file is overwritten, its permission bits (except
///   setuid/setgid/sticky), so that overwriting never loosens access that was set on it. The new
///   file is owned by the user running the sync, so it is first given the old file's group
///   (which succeeds when that user is a member of it). When it still has another group, its
///   group bits are restricted to the old file's "other" bits, because the members of the new
///   group may only have had "other" access to the old file. ACLs are not copied: on a file
///   with an extended POSIX ACL the group bits are the ACL mask, so the owning group of the new
///   file may get more access than its ACL entry gave it on the old file;
/// - otherwise, the mode that any new file created in that directory gets (0o666 restricted by
///   the umask, or by a default ACL). It is probed once per directory and cached.
///
/// The data is already written and verified at this point, so a failure to work out or apply the
/// final mode does not fail the transfer: a warning is logged and the file is persisted with
/// 0o600. This happens, for example, on filesystems that reject chmod (some FUSE, SMB/CIFS or
/// vfat mounts) or when the probe file cannot be created because the disk or quota is full.
pub fn persist_temp_file(temp_file: NamedTempFile, real_path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let directory = temp_file.path().parent().unwrap_or(Path::new("."));
        if let Some(mode) = final_mode(temp_file.as_file(), real_path, directory) {
            if let Err(e) = temp_file
                .as_file()
                .set_permissions(std::fs::Permissions::from_mode(mode))
            {
                let path = real_path.to_string_lossy();
                warn!(
                    path = path.as_ref(),
                    mode = format!("{mode:o}"),
                    error = e.to_string(),
                    "failed to set the file mode. the file is kept with mode 600."
                );
            }
        }
    }

    temp_file.persist(real_path)?;
    Ok(())
}

/// Returns the final mode for `temp_file`, which is persisted to `real_path` from `directory`,
/// or `None` (after logging a warning) when it cannot be worked out.
///
/// When `real_path` is an existing regular file, `temp_file` may also be given its group.
#[cfg(unix)]
fn final_mode(temp_file: &std::fs::File, real_path: &Path, directory: &Path) -> Option<u32> {
    match std::fs::symlink_metadata(real_path) {
        Ok(metadata) if metadata.is_file() => Some(existing_file_mode(temp_file, &metadata)),
        _ => match cached_new_file_mode_in(directory) {
            Ok(mode) => Some(mode),
            Err(e) => {
                let path = real_path.to_string_lossy();
                warn!(
                    path = path.as_ref(),
                    error = format!("{e:#}"),
                    "failed to determine the mode for a new file. the file is kept with mode 600."
                );
                None
            }
        },
    }
}

/// Returns the mode for `temp_file` that replaces the existing file described by `existing`.
///
/// `temp_file` is first given the existing file's group when it has another one. If that fails,
/// the group bits are restricted to the existing file's "other" bits, so that the members of the
/// new group get no access that they did not have to the existing file.
#[cfg(unix)]
fn existing_file_mode(temp_file: &std::fs::File, existing: &std::fs::Metadata) -> u32 {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let mode = existing.permissions().mode() & 0o777;

    let same_group = match temp_file.metadata() {
        Ok(metadata) if metadata.gid() == existing.gid() => true,
        Ok(_) => match std::os::unix::fs::fchown(temp_file, None, Some(existing.gid())) {
            Ok(()) => true,
            Err(e) => {
                debug!(
                    gid = existing.gid(),
                    error = e.to_string(),
                    "failed to give the new file the group of the file it replaces."
                );
                false
            }
        },
        Err(e) => {
            debug!(
                error = e.to_string(),
                "failed to read the group of the new file."
            );
            false
        }
    };

    if same_group {
        mode
    } else {
        restrict_group_bits_to_other_bits(mode)
    }
}

#[cfg(unix)]
fn restrict_group_bits_to_other_bits(mode: u32) -> u32 {
    let other_bits_as_group_bits = (mode & 0o007) << 3;
    (mode & 0o707) | (mode & other_bits_as_group_bits)
}

/// The maximum number of directories whose probed new file mode is cached. The cache is cleared
/// when it is full, so that it stays small when a sync writes to very many directories.
#[cfg(unix)]
const NEW_FILE_MODE_CACHE_CAPACITY: usize = 1024;

#[cfg(unix)]
static NEW_FILE_MODE_CACHE: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<PathBuf, u32>>,
> = std::sync::LazyLock::new(Default::default);

/// Returns `new_file_mode_in(directory)`, probing each directory only once.
///
/// Files are usually written to a few directories many times, so probing for every new file
/// would double the metadata operations of a sync to an empty directory. A failed probe is not
/// cached, so it is retried for the next file.
#[cfg(unix)]
fn cached_new_file_mode_in(directory: &Path) -> Result<u32> {
    if let Some(mode) = lock_new_file_mode_cache().get(directory) {
        return Ok(*mode);
    }

    // The probe is done without the lock, so that a slow filesystem does not block the other
    // workers. Two workers may probe the same directory at the same time, which is harmless.
    let mode = new_file_mode_in(directory)?;

    let mut cache = lock_new_file_mode_cache();
    if cache.len() >= NEW_FILE_MODE_CACHE_CAPACITY {
        cache.clear();
    }
    cache.insert(directory.to_path_buf(), mode);
    Ok(mode)
}

#[cfg(unix)]
fn lock_new_file_mode_cache()
-> std::sync::MutexGuard<'static, std::collections::HashMap<PathBuf, u32>> {
    // The cache only holds plain values, so it is still valid after a panic in another thread.
    NEW_FILE_MODE_CACHE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Returns the mode that a new file created with 0o666 in `directory` gets.
///
/// The umask cannot be read without setting it (umask(2)), which is process-wide and would
/// affect files that other threads create meanwhile. So an empty probe file is created instead,
/// and the kernel applies the umask (or the directory's default ACL) to it like to any new file.
/// The probe never holds any data.
#[cfg(unix)]
fn new_file_mode_in(directory: &Path) -> Result<u32> {
    use std::os::unix::fs::PermissionsExt;
    let probe = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o666))
        .tempfile_in(directory)
        .context("tempfile::Builder::tempfile_in failed.")?;
    let mode = probe
        .as_file()
        .metadata()
        .context("std::fs::File::metadata() failed.")?
        .permissions()
        .mode()
        & 0o777;
    Ok(mode)
}

pub async fn create_directory_hierarchy_from_key(path: PathBuf, key: &str) -> Result<bool> {
    let directory_path = key_to_directory_without_filename(path, key);

    let result = directory_path.try_exists();
    if result.is_ok() && result? {
        return Ok(false);
    }

    tokio::fs::create_dir_all(&directory_path)
        .await
        .context("tokio::fs::create_dir_all() failed.")?;

    let directory = directory_path.to_string_lossy().to_string();
    debug!(key = key, directory = directory, "directory created.");

    Ok(true)
}

pub fn remove_root_slash(key: &str) -> String {
    let re = Regex::new(r"^/+").unwrap();
    re.replace(key, "").to_string()
}

/// Returns the key under which the local storage lists the file that `key` is stored in.
///
/// Leading slashes are removed when the file is written (see `key_to_file_path()`), and the file
/// system ignores repeated slashes, so the keys "/dir//file" and "dir/file" are the same file.
///
/// On Windows, a backslash in a key is a directory separator of the file's path as well, and the
/// local storage lists it as a slash, so the keys "dir\\file" and "dir/file" are the same file.
pub fn key_listed_by_local_storage(key: &str) -> Cow<'_, str> {
    listed_key(key, cfg!(windows))
}

fn listed_key(key: &str, backslash_is_separator: bool) -> Cow<'_, str> {
    let is_separator = |c: char| c == '/' || (backslash_is_separator && c == '\\');

    let has_backslash = backslash_is_separator && key.contains('\\');
    if !key.starts_with('/') && !key.contains("//") && !has_backslash {
        return Cow::Borrowed(key);
    }

    let mut listed_key = String::with_capacity(key.len());
    for c in key.trim_start_matches(is_separator).chars() {
        if is_separator(c) {
            if !listed_key.ends_with('/') {
                listed_key.push('/');
            }
            continue;
        }
        listed_key.push(c);
    }

    Cow::Owned(listed_key)
}

pub fn key_to_file_path(path: PathBuf, key: &str) -> PathBuf {
    let file = convert_os_specific_directory_char(&remove_root_slash(key));
    let lossy_path = path.to_string_lossy();

    format!("{lossy_path}{file}").into()
}

async fn create_directory_if_necessary(path: &Path, key: &str) -> Result<bool> {
    create_directory_hierarchy_from_key(path.to_path_buf(), key).await?;

    Ok(true)
}

fn key_to_directory_without_filename(path: PathBuf, key: &str) -> PathBuf {
    let lossy_path = path.to_string_lossy();
    let directory_from_key = remove_file_name_if_exist(
        convert_os_specific_directory_char(&remove_root_slash(key)).into(),
    )
    .to_string_lossy()
    .to_string();
    format!("{lossy_path}{directory_from_key}").into()
}

pub fn remove_file_name_if_exist(path: PathBuf) -> PathBuf {
    let mut path_str = path.to_str().unwrap().to_string();
    if path_str.ends_with(std::path::MAIN_SEPARATOR) {
        path_str.pop();
        return PathBuf::from(path_str);
    }

    // An empty path (from a key consisting only of slashes) has no parent: it is the root.
    path.parent().map(Path::to_path_buf).unwrap_or_default()
}

fn convert_os_specific_directory_char(key: &str) -> String {
    key.replace('/', std::path::MAIN_SEPARATOR_STR)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::EnvFilter;

    const TEST_DATA_SIZE: u64 = 5;

    #[test]
    fn key_listed_by_local_storage_test() {
        init_dummy_tracing_subscriber();

        assert_eq!(key_listed_by_local_storage("file"), "file");
        assert_eq!(key_listed_by_local_storage("dir/file"), "dir/file");
        assert_eq!(key_listed_by_local_storage("/file"), "file");
        assert_eq!(key_listed_by_local_storage("///dir/file"), "dir/file");
        assert_eq!(
            key_listed_by_local_storage("dir//sub///file"),
            "dir/sub/file"
        );
        assert_eq!(key_listed_by_local_storage("//dir//file"), "dir/file");
        assert_eq!(key_listed_by_local_storage("dir/"), "dir/");
        assert_eq!(key_listed_by_local_storage("/"), "");
        assert_eq!(key_listed_by_local_storage(""), "");

        assert!(matches!(
            key_listed_by_local_storage("dir/file"),
            Cow::Borrowed(_)
        ));
    }

    #[test]
    fn key_listed_by_local_storage_backslash_test() {
        init_dummy_tracing_subscriber();

        // On Windows, a backslash in a key is a directory separator of the file's path, and
        // the local storage lists it as a slash.
        assert_eq!(listed_key("dir\\file", true), "dir/file");
        assert_eq!(listed_key("dir\\sub/file", true), "dir/sub/file");
        assert_eq!(listed_key("\\file", true), "file");
        assert_eq!(listed_key("/\\dir\\\\sub/\\file", true), "dir/sub/file");
        assert_eq!(listed_key("dir\\", true), "dir/");
        assert_eq!(listed_key("//dir//file", true), "dir/file");
        assert!(matches!(listed_key("dir/file", true), Cow::Borrowed(_)));

        // Elsewhere, a backslash is an ordinary character of a file name.
        assert_eq!(listed_key("dir\\file", false), "dir\\file");
        assert_eq!(listed_key("\\file", false), "\\file");
        assert_eq!(listed_key("/dir\\\\file", false), "dir\\\\file");
        assert!(matches!(listed_key("dir\\file", false), Cow::Borrowed(_)));

        assert_eq!(
            key_listed_by_local_storage("dir\\file"),
            if cfg!(windows) {
                "dir/file"
            } else {
                "dir\\file"
            }
        );
    }

    #[test]
    fn check_directory_traversal_test() {
        init_dummy_tracing_subscriber();

        assert!(check_directory_traversal(".."));
        assert!(check_directory_traversal("."));
        assert!(check_directory_traversal("..."));
        assert!(check_directory_traversal("./."));
        assert!(check_directory_traversal("../.."));
        assert!(check_directory_traversal("/../.."));
        assert!(check_directory_traversal("/./.."));
        assert!(check_directory_traversal(".. \\xyz"));
        assert!(check_directory_traversal(".. \\"));

        assert!(check_directory_traversal("../etc/passwd"));
        assert!(check_directory_traversal("./etc/passwd"));
        assert!(check_directory_traversal("./etc/ /passwd"));
        assert!(check_directory_traversal(".../etc/passwd"));
        assert!(check_directory_traversal("dir1/dir2/../../etc/passwd"));
        assert!(check_directory_traversal("/xyz/data/../../etc/passwd"));
        assert!(check_directory_traversal("dir1/dir2/././etc/passwd"));
        assert!(check_directory_traversal("/xyz/data/././etc/passwd"));
        assert!(check_directory_traversal("..\\etc\\passwd"));
        assert!(check_directory_traversal("dir1\\dir2\\..\\..\\etc\\passwd"));
        assert!(check_directory_traversal(
            "\\xyz\\data\\..\\..\\etc\\passwd"
        ));
        assert!(check_directory_traversal(
            "c:\\xyz\\data\\..\\..\\etc\\passwd"
        ));
        assert!(check_directory_traversal("./etc/passwd"));
        assert!(check_directory_traversal("/etc/./passwd"));
        assert!(check_directory_traversal("\\xyz\\data\\.\\.\\etc\\passwd"));
        assert!(check_directory_traversal(
            "c:\\xyz\\data\\.\\.\\etc\\passwd"
        ));

        assert!(!check_directory_traversal("/etc/passwd"));
        assert!(!check_directory_traversal("etc/passwd"));
        assert!(!check_directory_traversal("passwd"));
        assert!(!check_directory_traversal("/xyz/test.jpg"));
        assert!(!check_directory_traversal("/xyz/test..jpg"));
        assert!(!check_directory_traversal("..jpg"));
        assert!(!check_directory_traversal("xyz/..jpg"));
        assert!(!check_directory_traversal("xyz/.jpg"));
        assert!(!check_directory_traversal(".jpg"));
        assert!(!check_directory_traversal("..jpg"));
        assert!(!check_directory_traversal(".jpg."));
        assert!(!check_directory_traversal("jpg."));
        assert!(!check_directory_traversal("jpg ."));

        assert!(!check_directory_traversal("\\etc\\passwd"));
        assert!(!check_directory_traversal("etc\\passwd"));
        assert!(!check_directory_traversal("\\xyz\\test.jpg"));
        assert!(!check_directory_traversal("\\xyz\\test..jpg"));
        assert!(!check_directory_traversal("\\xyz\\.jpg"));
        assert!(!check_directory_traversal("\\xyz\\..jpg"));
        assert!(!check_directory_traversal("\\xyz\\..jpg."));
    }

    #[tokio::test]
    async fn get_file_size_test() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            get_file_size(&PathBuf::from("test_data/5byte.dat"))
                .await
                .unwrap(),
            TEST_DATA_SIZE
        );
    }

    #[tokio::test]
    async fn get_file_last_modified_test() {
        init_dummy_tracing_subscriber();

        get_last_modified(&PathBuf::from("test_data/5byte.dat"))
            .await
            .unwrap();
    }

    #[test]
    fn is_key_directory_test() {
        init_dummy_tracing_subscriber();

        assert!(is_key_a_directory("/dir/"));
        assert!(is_key_a_directory("dir/"));
        assert!(is_key_a_directory("/dir1/dir2/"));

        assert!(!is_key_a_directory("/dir"));
        assert!(!is_key_a_directory("dir"));
        assert!(!is_key_a_directory("/dir1/dir2"));
    }

    #[test]
    #[cfg(target_family = "windows")]
    fn is_key_directory_windows_test() {
        init_dummy_tracing_subscriber();

        assert!(is_key_a_directory("\\dir\\"));
        assert!(is_key_a_directory("dir\\"));
        assert!(is_key_a_directory("\\dir1\\dir\\"));

        assert!(!is_key_a_directory("\\dir"));
        assert!(!is_key_a_directory("dir"));
        assert!(!is_key_a_directory("\\dir1\\dir2"));
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn open_and_stat_regular_file_does_not_block_on_fifo() {
        init_dummy_tracing_subscriber();

        let dir = tempfile::tempdir().unwrap();

        let file_path = dir.path().join("file");
        std::fs::write(&file_path, b"data").unwrap();
        assert_eq!(
            open_and_stat_regular_file(&file_path).await.unwrap().len(),
            4
        );

        // The path may be swapped for a FIFO after the stat(2) check. Opening it must neither block
        // until a writer appears nor succeed.
        let fifo_path = dir.path().join("pipe");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo_path)
            .status()
            .unwrap();
        assert!(status.success(), "mkfifo failed");

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            open_and_stat_regular_file(&fifo_path),
        )
        .await;
        if result.is_err() {
            // Release the blocked open so that the runtime can shut down.
            let fifo_path = fifo_path.clone();
            std::thread::spawn(move || {
                let _ = std::fs::OpenOptions::new().write(true).open(fifo_path);
            });
        }

        let e = result.expect("opening a FIFO blocked").unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::InvalidInput);
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn create_temp_file_from_key_test() {
        init_dummy_tracing_subscriber();

        create_temp_file_from_key(Path::new("playground/"), "tempdir/filename")
            .await
            .unwrap();
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn create_temp_file_from_key_is_private_until_persisted() {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;

        init_dummy_tracing_subscriber();

        let dir = tempfile::tempdir().unwrap();
        let mode_of = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o7777;

        // The content being downloaded must never be readable by others, whatever the final mode.
        let mut temp_file = create_temp_file_from_key(dir.path(), "new.dat")
            .await
            .unwrap();
        assert_eq!(mode_of(temp_file.path()), 0o600);
        temp_file.write_all(b"data").unwrap();
        assert_eq!(mode_of(temp_file.path()), 0o600);

        // A new file gets the mode that any new file in that directory gets.
        let real_path = dir.path().join("new.dat");
        persist_temp_file(temp_file, &real_path).unwrap();
        let reference_path = dir.path().join("reference");
        std::fs::File::create(&reference_path).unwrap();
        assert_eq!(mode_of(&real_path), mode_of(&reference_path));

        // An existing file keeps its mode (without setuid/setgid/sticky).
        let existing_path = dir.path().join("existing.dat");
        std::fs::write(&existing_path, b"old").unwrap();
        std::fs::set_permissions(&existing_path, std::fs::Permissions::from_mode(0o4640)).unwrap();
        let temp_file = create_temp_file_from_key(dir.path(), "existing.dat")
            .await
            .unwrap();
        assert_eq!(mode_of(temp_file.path()), 0o600);
        persist_temp_file(temp_file, &existing_path).unwrap();
        assert_eq!(mode_of(&existing_path), 0o640);
        assert_eq!(std::fs::read(&existing_path).unwrap(), b"");
    }

    #[test]
    #[cfg(target_family = "unix")]
    fn final_mode_is_none_when_the_probe_fails() {
        use std::os::unix::fs::PermissionsExt;

        init_dummy_tracing_subscriber();

        let dir = tempfile::tempdir().unwrap();
        let missing_directory = dir.path().join("missing");
        let temp_file = NamedTempFile::new_in(dir.path()).unwrap();

        // A new file whose mode cannot be probed is left as it is instead of failing.
        assert_eq!(
            final_mode(
                temp_file.as_file(),
                &dir.path().join("new.dat"),
                &missing_directory
            ),
            None
        );

        // An existing file does not need the probe.
        let existing_path = dir.path().join("existing.dat");
        std::fs::write(&existing_path, b"old").unwrap();
        std::fs::set_permissions(&existing_path, std::fs::Permissions::from_mode(0o640)).unwrap();
        assert_eq!(
            final_mode(temp_file.as_file(), &existing_path, &missing_directory),
            Some(0o640)
        );
    }

    #[test]
    #[cfg(target_family = "unix")]
    fn new_file_mode_is_probed_once_per_directory() {
        init_dummy_tracing_subscriber();

        let dir = tempfile::tempdir().unwrap();
        let directory = dir.path().join("probed");
        std::fs::create_dir(&directory).unwrap();

        let mode = cached_new_file_mode_in(&directory).unwrap();
        assert_eq!(mode, new_file_mode_in(&directory).unwrap());

        // The directory is not probed again, so the cached mode is returned even though a probe
        // would now fail.
        std::fs::remove_dir(&directory).unwrap();
        assert!(new_file_mode_in(&directory).is_err());
        assert_eq!(cached_new_file_mode_in(&directory).unwrap(), mode);

        // A failed probe is not cached.
        let missing_directory = dir.path().join("missing");
        assert!(cached_new_file_mode_in(&missing_directory).is_err());
        std::fs::create_dir(&missing_directory).unwrap();
        assert!(cached_new_file_mode_in(&missing_directory).is_ok());
    }

    #[test]
    #[cfg(target_family = "unix")]
    fn restrict_group_bits_to_other_bits_test() {
        assert_eq!(restrict_group_bits_to_other_bits(0o660), 0o600);
        assert_eq!(restrict_group_bits_to_other_bits(0o664), 0o644);
        assert_eq!(restrict_group_bits_to_other_bits(0o646), 0o646);
        assert_eq!(restrict_group_bits_to_other_bits(0o674), 0o644);
        assert_eq!(restrict_group_bits_to_other_bits(0o777), 0o777);
        assert_eq!(restrict_group_bits_to_other_bits(0o000), 0o000);
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn persist_temp_file_keeps_the_group_of_an_existing_file() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        init_dummy_tracing_subscriber();

        let dir = tempfile::tempdir().unwrap();
        let existing_path = dir.path().join("existing.dat");
        std::fs::write(&existing_path, b"old").unwrap();
        let directory_gid = std::fs::metadata(&existing_path).unwrap().gid();

        // Another group that this user is a member of, so that the existing file can be given it.
        let mut groups = vec![0 as libc::gid_t; 1024];
        // SAFETY: groups has room for groups.len() entries.
        let count = unsafe { libc::getgroups(groups.len() as libc::c_int, groups.as_mut_ptr()) };
        assert!(count >= 0, "getgroups() failed");
        groups.truncate(count as usize);
        let Some(other_gid) = groups.into_iter().find(|gid| *gid != directory_gid) else {
            return;
        };
        std::os::unix::fs::chown(&existing_path, None, Some(other_gid)).unwrap();
        std::fs::set_permissions(&existing_path, std::fs::Permissions::from_mode(0o660)).unwrap();

        let temp_file = create_temp_file_from_key(dir.path(), "existing.dat")
            .await
            .unwrap();
        assert_eq!(temp_file.as_file().metadata().unwrap().gid(), directory_gid);
        persist_temp_file(temp_file, &existing_path).unwrap();

        let metadata = std::fs::metadata(&existing_path).unwrap();
        assert_eq!(metadata.gid(), other_gid);
        assert_eq!(metadata.permissions().mode() & 0o777, 0o660);
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn create_directory_hierarchy_from_key_unix() {
        init_dummy_tracing_subscriber();

        create_directory_hierarchy_from_key(PathBuf::from("playground/"), "testdir1/filename")
            .await
            .unwrap();

        assert!(
            !create_directory_hierarchy_from_key(PathBuf::from("playground/"), "testdir1/",)
                .await
                .unwrap()
        );

        create_directory_hierarchy_from_key(
            PathBuf::from("playground/"),
            "testdir3/testdir4/filename",
        )
        .await
        .unwrap();

        assert!(
            !create_directory_hierarchy_from_key(
                PathBuf::from("playground/"),
                "testdir3/testdir4/",
            )
            .await
            .unwrap()
        );
    }

    #[tokio::test]
    #[cfg(target_family = "windows")]
    async fn create_directory_hierarchy_from_key_windows() {
        init_dummy_tracing_subscriber();

        create_directory_hierarchy_from_key(PathBuf::from("playground\\"), "testdir1/filename")
            .await
            .unwrap();

        assert!(
            !create_directory_hierarchy_from_key(PathBuf::from("playground\\"), "testdir1/",)
                .await
                .unwrap()
        );

        create_directory_hierarchy_from_key(
            PathBuf::from("playground\\"),
            "testdir3/testdir4/filename",
        )
        .await
        .unwrap();

        assert!(
            !create_directory_hierarchy_from_key(
                PathBuf::from("playground\\"),
                "testdir3/testdir4/",
            )
            .await
            .unwrap()
        );
    }

    #[test]
    #[cfg(target_family = "unix")]
    fn key_to_local_directory_path_unix() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1"), "key/")
                .to_str()
                .unwrap(),
            "dir1key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1/"), "key/")
                .to_str()
                .unwrap(),
            "dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1/"), "/key/")
                .to_str()
                .unwrap(),
            "dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1/"), "key/file1")
                .to_str()
                .unwrap(),
            "dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1/"), "/key/file1")
                .to_str()
                .unwrap(),
            "dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("./dir1/"), "key/")
                .to_str()
                .unwrap(),
            "./dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("./dir1/"), "/key/")
                .to_str()
                .unwrap(),
            "./dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("./dir1/"), "key/file1")
                .to_str()
                .unwrap(),
            "./dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("./dir1/"), "/key/file1")
                .to_str()
                .unwrap(),
            "./dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("/dir1/"), "key/")
                .to_str()
                .unwrap(),
            "/dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("/dir1/"), "/key/")
                .to_str()
                .unwrap(),
            "/dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("/dir1/"), "/key/file1")
                .to_str()
                .unwrap(),
            "/dir1/key".to_string()
        );
    }

    #[test]
    #[cfg(target_family = "unix")]
    fn key_to_local_path_unix() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1/"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1/"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1/"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1/data/".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1/"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1/"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1/"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1/data/".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("/xyz/dir1/"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "/xyz/dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("/xyz/dir1/"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            "/xyz/dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("/xyz/dir1/"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            "/xyz/dir1/data/".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("./dir1/"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "./dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("./dir1/"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            "./dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("./dir1/"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            "./dir1/data/".to_string()
        );
    }

    #[test]
    #[cfg(target_family = "windows")]
    fn key_to_local_path_windows() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1\\"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1\\"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1\\"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1\\data\\".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1\\"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1\\"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1\\"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1\\data\\".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("c:\\xyz\\dir1\\"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "c:\\xyz\\dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("c:\\xyz\\dir1\\"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            "c:\\xyz\\dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("c:\\xyz\\dir1\\"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            "c:\\xyz\\dir1\\data\\".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from(".\\dir1\\"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            ".\\dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from(".\\dir1\\"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            ".\\dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from(".\\dir1\\"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            ".\\dir1\\data\\".to_string()
        );
    }

    #[test]
    fn remove_file_name_if_exist_empty_path() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("")),
            PathBuf::from("")
        );
    }

    #[tokio::test]
    async fn create_directory_hierarchy_from_slash_only_key() {
        init_dummy_tracing_subscriber();

        let temp_dir = tempfile::tempdir().unwrap();
        let path = PathBuf::from(format!(
            "{}{}",
            temp_dir.path().to_str().unwrap(),
            std::path::MAIN_SEPARATOR
        ));

        // A key consisting only of slashes refers to the root directory, which exists.
        for key in ["/", "//", "///"] {
            assert!(
                !create_directory_hierarchy_from_key(path.clone(), key)
                    .await
                    .unwrap()
            );
        }
    }

    #[test]
    #[cfg(target_family = "unix")]
    fn remove_file_name_if_exist_unix() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("dir1/file1"))
                .to_str()
                .unwrap(),
            "dir1"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("dir1/dir2/"))
                .to_str()
                .unwrap(),
            "dir1/dir2"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("/dir1/file1"))
                .to_str()
                .unwrap(),
            "/dir1"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("/dir1/dir2/"))
                .to_str()
                .unwrap(),
            "/dir1/dir2"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("./dir1/file1"))
                .to_str()
                .unwrap(),
            "./dir1"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("./dir1/dir2/"))
                .to_str()
                .unwrap(),
            "./dir1/dir2"
        );
    }

    #[test]
    #[cfg(target_family = "windows")]
    fn remove_file_name_if_exist_windows() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("dir1\\file1"))
                .to_str()
                .unwrap(),
            "dir1"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("dir1\\dir2\\"))
                .to_str()
                .unwrap(),
            "dir1\\dir2"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("c:\\dir1\\file1"))
                .to_str()
                .unwrap(),
            "c:\\dir1"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("c:\\dir1\\dir2\\"))
                .to_str()
                .unwrap(),
            "c:\\dir1\\dir2"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from(".\\dir1\\file1"))
                .to_str()
                .unwrap(),
            ".\\dir1"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from(".\\dir1\\dir2\\"))
                .to_str()
                .unwrap(),
            ".\\dir1\\dir2"
        );
    }

    #[test]
    #[cfg(target_family = "windows")]
    fn key_to_local_directory_path_windows() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1\\"), "key/")
                .to_str()
                .unwrap(),
            "dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1\\"), "/key/")
                .to_str()
                .unwrap(),
            "dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1\\"), "key/file1")
                .to_str()
                .unwrap(),
            "dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1\\"), "/key/file1")
                .to_str()
                .unwrap(),
            "dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from(".\\dir1\\"), "key/")
                .to_str()
                .unwrap(),
            ".\\dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from(".\\dir1\\"), "/key/")
                .to_str()
                .unwrap(),
            ".\\dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from(".\\dir1\\"), "key/file1")
                .to_str()
                .unwrap(),
            ".\\dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from(".\\dir1\\"), "/key/file1")
                .to_str()
                .unwrap(),
            ".\\dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("c:\\dir1\\"), "key/")
                .to_str()
                .unwrap(),
            "c:\\dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("c:\\dir1\\"), "/key/")
                .to_str()
                .unwrap(),
            "c:\\dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("c:\\dir1\\"), "/key/file1")
                .to_str()
                .unwrap(),
            "c:\\dir1\\key".to_string()
        );
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn set_last_modification_time_unix() {
        init_dummy_tracing_subscriber();

        set_last_modified("./test_data/".into(), "5byte.dat", 0, 0).unwrap();
        let mtime = get_last_modified(&"./test_data/5byte.dat".into())
            .await
            .unwrap();
        assert_eq!(mtime.secs(), 0);
        assert_eq!(mtime.subsec_nanos(), 0);

        set_last_modified("./test_data/".into(), "5byte.dat", 777, 999).unwrap();
        let mtime = get_last_modified(&"./test_data/5byte.dat".into())
            .await
            .unwrap();
        assert_eq!(mtime.secs(), 777);
        assert_eq!(mtime.subsec_nanos(), 999);
    }

    #[test]
    fn unix_time_to_system_time_converts_positive_and_negative_seconds() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            unix_time_to_system_time(0, 0).unwrap(),
            SystemTime::UNIX_EPOCH
        );
        assert_eq!(
            unix_time_to_system_time(777, 999).unwrap(),
            SystemTime::UNIX_EPOCH + Duration::new(777, 999)
        );
        assert_eq!(
            unix_time_to_system_time(-2, 500_000_000).unwrap(),
            SystemTime::UNIX_EPOCH - Duration::from_millis(1_500)
        );
    }

    // On Unix, `SystemTime` can represent every `i64` second value, so only Windows
    // (100ns intervals since 1601) can overflow from `seconds` alone.
    #[cfg(windows)]
    #[test]
    fn unix_time_to_system_time_rejects_out_of_range_seconds() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            unix_time_to_system_time(i64::MAX, 0).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn unix_time_to_system_time_rejects_out_of_range_nanos() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            unix_time_to_system_time(10, 1_000_000_000)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert_eq!(
            unix_time_to_system_time(10, 999_999_999).unwrap(),
            SystemTime::UNIX_EPOCH + Duration::new(10, 999_999_999)
        );
    }

    #[tokio::test]
    #[cfg(target_family = "windows")]
    async fn set_last_modification_time_windows() {
        init_dummy_tracing_subscriber();

        set_last_modified(".\\test_data\\".into(), "5byte.dat", 0, 0).unwrap();
        let mtime = get_last_modified(&"./test_data/5byte.dat".into())
            .await
            .unwrap();
        assert_eq!(mtime.secs(), 0);
        assert_eq!(mtime.subsec_nanos(), 0);

        set_last_modified(".\\test_data\\".into(), "5byte.dat", 777, 999).unwrap();
        let mtime = get_last_modified(&"./test_data/5byte.dat".into())
            .await
            .unwrap();
        assert_eq!(mtime.secs(), 777);
    }

    #[test]
    fn remove_root_slash_test() {
        init_dummy_tracing_subscriber();

        assert_eq!(remove_root_slash("/"), "");
        assert_eq!(remove_root_slash("//"), "");
        assert_eq!(remove_root_slash("/dir1"), "dir1");
        assert_eq!(remove_root_slash("//dir1"), "dir1");
        assert_eq!(remove_root_slash("///dir1"), "dir1");
        assert_eq!(remove_root_slash("//dir1/"), "dir1/");

        assert_eq!(remove_root_slash("/dir1/dir2/dir3"), "dir1/dir2/dir3");
        assert_eq!(remove_root_slash("//dir1/dir2/dir3"), "dir1/dir2/dir3");
        assert_eq!(remove_root_slash("///dir1/dir2/dir3"), "dir1/dir2/dir3");

        assert_eq!(remove_root_slash("dir1/dir2/dir3"), "dir1/dir2/dir3");
        assert_eq!(remove_root_slash("dir1/dir2/dir3/"), "dir1/dir2/dir3/");

        assert_eq!(remove_root_slash("key1"), "key1");
        assert_eq!(remove_root_slash("key1/"), "key1/");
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
