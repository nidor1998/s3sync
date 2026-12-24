# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.67.0] - 2026-12-24

### Fixed

- Fixed the sync failing with `--server-side-copy` when a source object is archived (e.g. in Glacier Flexible
  Retrieval or Deep Archive, and not restored). The failed `CopyObject` / `UploadPartCopy` was not recognized as a
  Glacier `InvalidObjectState`, so the sync exited with an error even with `--ignore-glacier-warnings`. Such an object
  is now skipped with a warning (an error with `--warn-as-error`), or silently with `--ignore-glacier-warnings`, as
  without `--server-side-copy`.
- Fixed `--aws-config-file` / `--aws-shared-credentials-file` being ignored without `--source-profile` /
  `--target-profile`. The endpoint URL, the region and the credentials were silently read from the default files
  (`~/.aws/config`, `~/.aws/credentials`) instead, so s3sync could sync or delete objects in a different storage
  than intended. The custom files are now read with any credential, as `AWS_CONFIG_FILE` /
  `AWS_SHARED_CREDENTIALS_FILE` are: without a profile, the profile in `AWS_PROFILE` (otherwise `default`) is used.
  If you pass these options without a profile, check the `default` profile of the custom files before updating.

### Changed

- [Breaking change] Only the options in the following sections of `--help` are now read from environment variables:
  AWS Configuration, Source Options, Target Options, Performance, Encryption, Tracing/Logging, Retry Options and
  Timeout Options (except `--sse`, which has not been read since v1.66.0, and `--aws-config-file` /
  `--aws-shared-credentials-file`). A variable set for an unrelated purpose could silently change what s3sync syncs,
  verifies or deletes, or run a Lua script. Set the other options on the command line instead.
    - s3sync now exits with an error (exit code `2`) if a variable that is no longer read is set, whatever its
      value is, even if the option is also specified on the command line. Ignoring it could make s3sync transfer or
      delete more objects than before (e.g. without `MAX_DELETE` or `FILTER_EXCLUDE_REGEX`). The error lists the
      variables to unset and the corresponding options.
    - This includes the variables that have not been read since v1.66.0, which v1.66.0 ignored: `DRY_RUN`, `DELETE`,
      `IF_MATCH`, `IF_NONE_MATCH`, `CONTENT_TYPE`, `CONTENT_ENCODING`, `CONTENT_LANGUAGE`, `CONTENT_DISPOSITION`,
      `CACHE_CONTROL`, `EXPIRES`, `METADATA`, `TAGGING`, `ACL` and `SSE`. Their names are generic, so unset them for
      s3sync (e.g. `env -u DELETE s3sync ...`) if another tool needs them.
    - The options in the following sections are no longer read from environment variables: General, Filtering,
      Update Checking, Verification, Multipart Settings, Metadata/Headers, Tagging, Object Annotation, Versioning,
      Reporting, Advanced, Lua scripting support and Dangerous.
    - `RUST_LOG` and the environment variables of the AWS SDK (e.g. `AWS_PROFILE`) are not affected.
    - `AWS_CONFIG_FILE` / `AWS_SHARED_CREDENTIALS_FILE` are no longer read into `--aws-config-file` /
      `--aws-shared-credentials-file`. The AWS SDK still reads them, as the AWS CLI does: `~` is expanded, and a
      missing file is ignored. Before, with `--source-profile` / `--target-profile`, s3sync read the path as is and
      failed if the file did not exist.
- Updated dependencies

## [1.66.0] - 2026-12-21

An additional checksum (CRC64NVME) is now used by default with Amazon S3, and access points for directory buckets are
supported. This release contains a breaking change: some options are no longer read from environment variables.

### Security

- Updated `serde_json` to `v1.0.157` to address
  [RUSTSEC-2026-0649](https://rustsec.org/advisories/RUSTSEC-2026-0649), in which deserializing a `RawValue` from a
  `serde_json::Map` skipped JSON validation, so that the `RawValue` could hold content that was not a single valid
  JSON value. s3sync does not use `RawValue`.

### Added

- Support access points for directory buckets (Amazon S3 Express One Zone).
  A source or target whose name ends with `--xa-s3` (e.g. `s3://my-access-point--apne1-az4--xa-s3`) is now handled
  as S3 Express One Zone, in the same way as a directory bucket name ending with `--x-s3`: additional checksum
  verification (CRC64NVME) is used by default, the `Content-MD5` header is not sent, parallel listing is disabled by
  default, and the options that S3 Express One Zone does not support (e.g. `--enable-versioning`, `--check-etag`)
  are rejected. Previously, such an access point was handled as a general purpose bucket.
  The access point can also be specified by its ARN
  (e.g. `s3://arn:aws:s3express:ap-northeast-1:000000000000:accesspoint/my-access-point--apne1-az4--xa-s3`).
  Only the access point name of the ARN is used; the region is taken from the usual configuration.
- Added `--disable-default-checksum`, which turns off the default additional checksum (CRC64NVME) described below.
- Path-style addressing is now also enabled by `s3.addressing_style = path` in the AWS config file, as the AWS CLI
  does, so `--source-force-path-style` / `--target-force-path-style` is no longer needed with such a profile. The
  setting is read from the profile specified by `--source-profile` / `--target-profile`, otherwise from the profile
  the AWS SDK uses (`AWS_PROFILE` or `default`). It is ignored with `--source-accelerate` / `--target-accelerate`
  and for a bucket given as an ARN, where path-style addressing cannot be used.

### Fixed

- Fixed `--source-profile` / `--target-profile` being used only for the credentials and the region. The other
  settings of the profile, such as `endpoint_url` in the `[services ...]` section the profile refers to, were read
  from the default profile, so a profile for an S3-compatible storage did not work without
  `--source-endpoint-url` / `--target-endpoint-url`. The other SDK settings of the specified profile (e.g.
  `use_fips_endpoint`, `use_dualstack_endpoint`) now take effect as well.
- Fixed a false additional checksum mismatch when an S3 source object was overwritten during a multipart transfer,
  after its first chunk was downloaded and before its checksum was read with `HeadObject`. Such an object is now
  skipped with a warning (an error with `--warn-as-error`) and synced on the next run.
- Fixed the sync failing when a local source file shrank while its additional checksum was calculated. Such a file is
  now skipped with a warning (an error with `--warn-as-error`) and synced on the next run.

### Changed

- An additional checksum (CRC64NVME, full object checksum) is now used by default with Amazon S3, without any option.
  Previously, an additional checksum was used only with `--additional-checksum-algorithm` /
  `--enable-additional-checksum` (or with S3 Express One Zone).
    - Local to S3: the object is uploaded with CRC64NVME, and the checksum calculated from the local file is compared
      with the one S3 returns.
    - S3 to S3: the target object is uploaded with CRC64NVME, and it is compared with the checksum of the source
      object if the source object has a CRC64NVME checksum.
    - S3 to Local: if the source object has a full object checksum, it is compared with the checksum calculated from
      the downloaded file.
    - A source object without a comparable checksum (no additional checksum, another algorithm, or a composite
      checksum) is transferred without additional checksum verification and without a warning. A composite checksum
      is still verified with `--enable-additional-checksum`, so a default sync does not need
      `s3:GetObjectAttributes`.
    - The default is not used when `--disable-default-checksum` or `--additional-checksum-algorithm` is specified, or
      when a custom endpoint is used for the source or the target (`--source-endpoint-url`/`--target-endpoint-url`,
      `AWS_ENDPOINT_URL`/`AWS_ENDPOINT_URL_S3`, or `endpoint_url` in the profile), because S3-compatible storage may
      not support CRC64NVME. Checksum options given explicitly are kept.
    - With `--additional-checksum-algorithm` and an S3 source (without a custom endpoint or
      `--disable-default-checksum`), the full object checksum of the source object is now verified if it has the
      specified algorithm, without `--enable-additional-checksum`. Otherwise it is skipped without a warning.
    - S3 Express One Zone keeps its own default (`--disable-express-one-zone-additional-checksum`).
- A full object checksum (CRC64NVME) mismatch now fails the sync with an error. Previously, it was reported as a
  warning. This also applies when `--additional-checksum-algorithm CRC64NVME` is specified explicitly. A local source
  file that was modified during the transfer (its modification time or size has changed) is reported with a warning
  instead (an error with `--warn-as-error`) and does not fail the whole sync. The upload is already committed at that
  point, so the object in the target storage does not match the source and is not synced on the next run by default:
  it needs a re-sync.
- `--disable-additional-checksum-verify` no longer requires `--additional-checksum-algorithm`, so that it can be used
  with the default additional checksum: the object is uploaded with CRC64NVME, but the checksum is not verified.
  It also disables the additional checksum verification of a downloaded file (S3 to Local).
- With `--server-side-copy`, the `CopyObject` request of an object below the multipart threshold is now sent with
  `x-amz-copy-source-if-match` of the ETag that `HeadObject` returned, like the `UploadPartCopy` requests of a
  multipart upload. If the source object has been overwritten in between, it is skipped with a warning (an error with
  `--warn-as-error`) and synced on the next run, instead of failing the sync with a CRC64NVME mismatch.
  `--disable-multipart-source-if-match` also disables this, and `--copy-source-if-match` still takes precedence.
- The warning for an S3 source object that is skipped because it was modified after it was listed now mentions
  `--disable-multipart-source-if-match`, because a storage that rejects `If-Match` causes the same skip on every run.
- [Breaking change] The following options are no longer read from environment variables. Their variable names are
  too generic: a shell, a CI system or another tool may set them for an unrelated purpose, which could silently
  change what s3sync does (e.g. `DELETE=true` enabled `--delete`). Set these options on the command line instead.
    - `--dry-run` (`DRY_RUN`), `--delete` (`DELETE`), `--if-match` (`IF_MATCH`), `--if-none-match` (`IF_NONE_MATCH`)
    - `--content-type` (`CONTENT_TYPE`), `--content-encoding` (`CONTENT_ENCODING`), `--content-language`
      (`CONTENT_LANGUAGE`), `--content-disposition` (`CONTENT_DISPOSITION`), `--cache-control` (`CACHE_CONTROL`),
      `--expires` (`EXPIRES`)
    - `--metadata` (`METADATA`), `--tagging` (`TAGGING`), `--acl` (`ACL`), `--sse` (`SSE`)

  All other options are still read from their environment variables.
- Moved the minimum publish age for dependency resolution from `.cargo/config.toml` back to
  `.cargo/min-publish-age.toml`.
- aws-sdk-s3 `v1.163.0 -> v1.166.0`
- Updated other dependencies

## [1.65.0] - 2026-12-06

Bug fix release. Using Claude Fable 5.2, we identified a number of bugs in s3sync and fixed all of the major ones.

### Added

- Added `--disable-multipart-source-if-match`. The reads of an S3 source in a multipart transfer are now pinned to the
  ETag of the first chunk (see below). Use this option for S3-compatible storages that reject `If-Match` on ranged
  requests with `412 Precondition Failed`, which would otherwise skip every multipart object.

### Fixed

- Fixed `--delete` deleting target objects that still existed in the S3 source after the source listing had failed.
  The deletion stage could start before the listing error was recorded, with an incomplete list of source keys. It
  is now never started after a failed source listing.
- Fixed `--delete` deleting target objects that still existed in a local source when a file or directory vanished
  while it was listed (e.g. a directory renamed during the sync), or when a symlink's target was not found (e.g. a
  symlink to a disk that is not mounted). The files under such a path were missing from the listing with no warning,
  so their objects were deleted. With `--delete`, the sync now fails in these cases and nothing is deleted.
    - With `--filter-exclude-regex` (and without `--delete-excluded`), the sync fails only if it would delete an
      object under such a path, and it fails before deleting anything.
    - `--ignore-symlinks` does not cover a source path that is itself a symlink: it is always followed, so the sync
      fails if its target is not found.
    - Without `--delete`, a vanished file or directory and a dangling symlink are still skipped silently.
    - A socket, FIFO or device file in the source is now skipped with a warning instead of a debug log, because the
      object at its key is deleted from the target with `--delete`.
- Fixed `--delete` removing files that had just been synced from S3 to local storage, and the next run downloading
  them again, when the S3 source prefix had no trailing slash (e.g. `s3://bucket/dir`), when a key contained repeated
  slashes (e.g. `dir//file`), or, on Windows, when a key contained a backslash. The S3 keys did not match the keys the
  local target lists. Two S3 keys that are stored in the same local file are now reported with a warning.
- Fixed an object that was overwritten during a multipart transfer being spliced from the old and the new object.
  The ranged `GetObject` requests for parts 2..N (and the `UploadPartCopy` requests with `--server-side-copy`) are
  now sent with `If-Match` (`x-amz-copy-source-if-match`) of the first chunk's ETag. If the object has been modified,
  it is skipped with a warning and synced on the next run. This also applies to multipart downloads to local storage.
- Fixed a source object that was overwritten after it was listed being synced as a success with the wrong content.
  A larger single-part object was truncated to the listed size, and the complete length of a ranged `GetObject` was
  not checked. The size of the downloaded object is now compared with the listed size. If it differs, the object is
  skipped with a warning (an error with `--warn-as-error`) and synced on the next run. A source object that shrank
  during a ranged transfer is now skipped in the same way instead of failing the sync.
- Fixed `--point-in-time` applying the filters (size, mtime, regex, Lua and user-defined filters) to every listed
  version before choosing the version at the point in time. A filter could drop the version that existed at that
  time, so that an older version was restored instead, or drop a delete marker, so that a deleted object was
  restored. The filters now apply to the version at the point in time, and the key is skipped if it is filtered out.
- Fixed `--point-in-time` being accepted with `--sync-latest-tagging` or `--sync-latest-object-annotations`. The
  latest tagging and annotations were copied instead of the ones at the point in time, and the object at the point
  in time could be skipped. These combinations are now rejected with an argument error.
- Fixed a sync with `--enable-versioning` or `--point-in-time` failing when a source version was removed after the
  listing (e.g. by a lifecycle rule). Such a version is now skipped with a warning, like a removed object.
- Fixed every object being copied again on every run with `--check-etag` and `--sync-latest-tagging` or
  `--sync-latest-object-annotations`.
- Fixed an object being skipped when its additional checksums matched but its sizes differed. Objects of different
  sizes cannot have the same content, so the object is now synced with a warning, and with `--report-sync-status` it
  is reported as a checksum mismatch.
- Fixed a panic ("ETags are same but sizes are different.") when the ETags of an object matched but its sizes
  differed, e.g. with an S3-compatible storage or an object overwritten during the sync. The object is now synced
  with a warning, and with `--report-sync-status` it is reported as an ETag mismatch.
- Fixed a newer source object being skipped on every run with `--check-mtime-and-additional-checksum` when either
  side had no additional checksum, and with `--check-mtime-and-etag` when the ETags could not be compared (e.g. an
  object encrypted with SSE-KMS). The object is now synced if the source is newer than the target, with the existing
  warning. `--check-additional-checksum` and `--check-etag` still skip such an object with a warning.
- Fixed `--report-sync-status` with `--check-size` producing an empty report and a successful exit even when objects
  differed, and with `--check-mtime-and-additional-checksum` reporting the ETag instead of the checksum. These
  combinations are now rejected with an argument error.
- Fixed the final checksum of an S3 source object being read with the target's `--additional-checksum-algorithm`
  instead of the source object's algorithm. An object with a full object checksum failed to sync with "failed to get
  object attributes information" (e.g. with a local target), and a ranged transfer reported a false checksum mismatch
  when the algorithms differed. An S3 target now verifies the checksum only when it uses the same algorithm;
  otherwise, the verification is skipped with a warning.
- Fixed the "additional checksum algorithm is different from the target storage" warning being reported for every
  object of an S3 source with `--enable-additional-checksum` (or an Express One Zone source) when the S3 target had no
  `--additional-checksum-algorithm`. The target calculates no additional checksum then, so there is nothing to verify.
- Fixed a whole object being read into memory to calculate the ETag or additional checksum of a local file when the
  object had a full object checksum, or was a single-part object verified with `--auto-chunksize`. A large download
  could exhaust the memory. Local files are now hashed through a buffer of at most 8MiB.
- Fixed a multipart upload of an object that needs more than 10,000 parts uploading 10,000 parts and then failing,
  on every retry. It now fails before the upload starts, with an error that states the smallest
  `--multipart-chunksize` that fits. With `--auto-chunksize`, the parts of the source object are used, so this check
  does not apply.
- Fixed the remaining parts of a multipart transfer still being started, and transferred for nothing, after a part
  had failed. The failure was noticed only once every part had been started. No new part is started after a part
  has failed. This also applies to multipart downloads to local storage.
- Fixed a panic with `--auto-chunksize` for a single-part object of 5MiB or more with an additional checksum when its
  final checksum was unknown (e.g. the `HeadObject` for it failed).
- Fixed a panic when an S3-compatible storage omitted `IsTruncated` from a `ListObjectsV2`, `ListObjectVersions` or
  `GetObjectAttributes` response. Also, an empty later page of object parts no longer discards the parts already
  collected, and a list of parts shorter than the part count of the object is now an error instead of producing a
  wrong checksum or chunk layout.
- Fixed `--max-delete N` deleting only N-1 objects (and `--max-delete 1` deleting nothing). It now allows N deletions.
- Fixed `--metadata` being silently ignored with a local target. It is now rejected with an argument error, like the
  other metadata options.
- Fixed every file downloaded to local storage being created with mode `0600` regardless of the umask, and an
  overwritten file's mode being reset to `0600` (Unix).
    - A new file now gets the mode that a new file in its directory gets (from the umask or a default ACL).
    - An overwritten file keeps its permission bits (without setuid, setgid and sticky) and its group. If the group
      cannot be kept, the group bits are restricted to the file's "other" bits. An ACL is not copied.
    - If the final mode cannot be applied (e.g. on a FUSE, SMB/CIFS or vfat mount that rejects `chmod`), the file is
      kept with mode `0600` and a warning is logged, instead of the download failing.
- Fixed a named pipe (FIFO) in the local source, or at a local target path, hanging the sync. Special files such as
  FIFOs and sockets are now skipped as non-regular files without being opened.
- Fixed a panic, or a key silently left unsynced, when the local target path for a key that does not end in `/` was a
  directory. The key now fails with an error.
- Fixed a panic when a local file name was not valid UTF-8. Such a file cannot have an S3 key, so it is now skipped
  with a warning (an error with `--warn-as-error`, or with `--delete` in a local source). With
  `--max-parallel-listings`, a directory with such a name was skipped silently with every file under it.
- Fixed a panic in a local target for an S3 key that consists only of slashes (e.g. `/`).
- Fixed a panic when a local file was removed while it was being listed.
- Fixed a local file whose metadata or ETag could not be read failing the whole listing without a warning. It is now
  skipped with a warning, and the sync fails only with `--warn-as-error` or with `--delete` in a local source.
- Fixed a panic in a Lua event callback when the Lua VM ran out of memory (`--lua-vm-memory-limit`). A warning is
  logged instead.
- Fixed a Lua preprocess callback that returned a wrongly typed `upload_metadata` field (e.g. `cache_control = true`)
  silently clearing that field. The upload of the object now fails with a preprocess error.
- Fixed `--lua-callback-timeout-milliseconds` not applying to the top level of a Lua script, so a long or endless
  loop there hung the startup.
- Fixed `--lua-vm-memory-limit` values above 5GiB passing the argument check and then failing.

### Changed

- With `--delete`, a local target directory or file that cannot be read is skipped with a warning again (an error
  with `--warn-as-error`), as before 1.64.1. Only the source listing decides what is deleted, so a read failure is
  an error with `--delete` only in a local source.
- Added the `libc` crate as a direct dependency on Unix.
- aws-sdk-s3 `v1.161.0 -> v1.163.0`
- Updated other dependencies

## [1.64.1] - 2026-11-28

Bug fix release.

### Fixed

- Fixed S3 prefix parsing so that the prefix of an S3 path (`s3://bucket/prefix`) is used exactly as given, because
  any UTF-8 string is a valid S3 key. Previously, the path was parsed as a URL, so a different key could be
  addressed silently.
    - `?` and `#` are now part of the prefix. Previously, the prefix was truncated at these characters (e.g.
      `s3://bucket/data#old/` was treated as `data`).
    - Percent escapes are no longer decoded (e.g. `%20` stays `%20` instead of becoming a space), and a prefix such
      as `%FF` is no longer rejected.
    - `.` and `..` segments are no longer collapsed (e.g. `a/../b` stays `a/../b` instead of becoming `b`).
    - `?` or `#` directly after the bucket name (e.g. `s3://bucket?x`) is rejected with an argument error.
- Fixed a panic when a sync warning (a force retryable error, object not found, access denied, a failed
  precondition, or a Glacier `InvalidObjectState`) occurred with `--enable-versioning`. The warning event for an
  object with several versions now has no source version ID.
- Fixed a panic when a ranged `GetObject` for the second or later part failed while downloading an object from S3
  to local storage in multiple parts. The error is now returned and handled like any other download error.
- Fixed a panic in the Lua filter callback when a delete marker reached it with `--enable-versioning` or
  `--point-in-time`. A delete marker has no checksum, so its checksum fields are now `nil`.
- Fixed `--metadata` discarding the s3sync origin metadata added by `--enable-versioning` and
  `--put-last-modified-metadata`. With `--enable-versioning`, the missing origin version ID caused the same
  versions to be synced again on every run.
- Fixed force retry (`--force-retry-count`) not being applied to timeouts and connection errors in
  `CreateMultipartUpload`, `UploadPart`, `UploadPartCopy`, `CompleteMultipartUpload` and `CopyObject`. Previously,
  these errors failed the sync immediately.
    - A failure to abort the multipart upload after such an error no longer replaces the original error, so the
      object is still force-retried. The abort failure is logged as a warning.
- Fixed the remaining parts of a multipart upload continuing to upload after one part had failed. They kept
  uploading to the aborted multipart upload, held upload permits, and had their bytes counted a second time when
  the object was retried. The remaining parts are now stopped as soon as a part fails.
- Fixed a false ETag mismatch with `--check-etag` and `--auto-chunksize` when an object had been uploaded in a
  single part but the local file was not smaller than the multipart threshold of the checking run. An ETag without
  the `-N` suffix is the MD5 digest of the whole object, so the whole local file is now digested instead of
  calculating a multipart ETag. Previously, such objects were treated as modified.
- Fixed parallel listing of local directories (`--max-parallel-listings`) listing subdirectories one at a time.
  Subdirectories are now listed concurrently.
- Fixed `--delete` deleting target objects that still existed in the local source. A local directory or file that
  could not be read (e.g. permission denied) was skipped with a warning, so the objects under it were treated as
  removed from the source and deleted from the target. With `--delete`, such a failure is now an error and
  nothing is deleted.
    - This also applies to a local target, so a target directory or file that cannot be read now fails the sync
      instead of being skipped with a warning.
    - A file that is removed while the local storage is being listed is now skipped without a warning.
      Previously, it was reported as a warning (an error with `--warn-as-error`).
    - A symbolic link loop is still skipped with a warning, because it hides no files.
- Fixed `--if-match` being ignored for single-part objects with `--server-side-copy`. The `If-Match` header was
  not added to `CopyObject` requests, so the target object was overwritten unconditionally. Multipart copies were
  not affected.
- Fixed every object synced from S3 to local storage being counted as skipped when a preprocess callback was
  registered (e.g. `--preprocess-callback-lua-script`). A `SYNC_CANCEL` event was also triggered for each object.
  The files themselves were downloaded correctly. A preprocess callback is not called for a local target, so
  these objects are now counted as synced.

### Changed

- Removed the `percent-encoding` crate.
- Documented that size suffixes are case-sensitive in the help text of `--filter-smaller-size`,
  `--filter-larger-size`, `--rate-limit-bandwidth`, `--multipart-threshold`, `--multipart-chunksize`, and
  `--lua-vm-memory-limit`, and in a new `Size suffixes` section of `FULL_README.md`. A suffix ending in a lowercase
  `b` means bits, not bytes (e.g. `8mb` is 1MB). The behavior is unchanged.
- Updated other dependencies

## [1.64.0] - 2026-11-24

Added support for the MD5, SHA512, XXHASH128, XXHASH3 and XXHASH64 additional checksum algorithms.

### Added

- Added `MD5`, `SHA512`, `XXHASH128`, `XXHASH3` and `XXHASH64` as additional checksum algorithms, alongside the
  existing `CRC32`, `CRC32C`, `CRC64NVME`, `SHA1` and `SHA256`. They are accepted by the following options.
    - `--additional-checksum-algorithm`
    - `--check-additional-checksum`
    - `--check-mtime-and-additional-checksum`

### Fixed

- Fixed a false checksum mismatch with `--check-additional-checksum` when an object had been uploaded in a single
  part but the local file was not smaller than the multipart threshold of the checking run. A checksum without the
  `-N` suffix means that the object was uploaded in a single part, so hash-based algorithms (such as `SHA1` and
  `SHA256`) now digest the whole local file instead of calculating a composite checksum. Previously, such objects
  were treated as modified and uploaded again.

### Changed

- MSRV `1.99.0 -> 1.100.0`
- Added the `twox-hash` crate for the XXHash checksums.
- Moved the minimum publish age for dependency resolution from `.cargo/min-publish-age.toml` to `.cargo/config.toml`.
- Updated other dependencies

## [1.63.0] - 2026-11-22

Update for the end of life (EOL) of the `chrono` crate and Lua 5.4.

### Security

- Replaced the unmaintained `chrono` crate with `time`
  ([RUSTSEC-2026-0543](https://rustsec.org/advisories/RUSTSEC-2026-0543)).
- Updated `libz-sys` to `v1.1.33` to address
  [RUSTSEC-2026-0544](https://rustsec.org/advisories/RUSTSEC-2026-0544).
- Shortened the minimum publish age for dependency resolution (`.cargo/min-publish-age.toml`) from 7 days to 3 days
  so that security fixes in dependencies can be adopted sooner.

### Changed

- [Breaking change] `--filter-mtime-before`, `--filter-mtime-after`, `--point-in-time` and `--expires` (and their
  environment variables) now accept only strict RFC 3339 timestamps. Inputs that were previously accepted, such as an
  offset without a colon (`2023-02-19T12:00:00+0900`), a ` UTC` suffix (`2023-02-19T12:00:00 UTC`) or leading
  whitespace, are now rejected with an argument error. A leap second (`:60`) is accepted only at 23:59 on the last
  day of a month and is treated as `23:59:59.999999999`; elsewhere it is rejected. Standard RFC 3339 timestamps such
  as `2023-02-19T12:00:00Z` and `2023-02-19T12:00:00+09:00` work as before.
- [Breaking change] The embedded Lua engine is now Lua 5.5 (previously Lua 5.4). Lua 5.5 is not fully compatible
  with Lua 5.4 (for example, `for` loop control variables are now read-only, and `global` is now a reserved word), so
  existing Lua scripts may need to be updated. See
  [Incompatibilities with the Previous Version](https://www.lua.org/manual/5.5/manual.html#8) in the Lua 5.5 manual.
- aws-sdk-s3 `v1.157.0 -> v1.161.0`
- MSRV `1.94.1 -> 1.99.0`
- Replaced the `filetime` crate with `std::fs::set_times` for setting the modification time of local files.
- Updated other dependencies

## [1.62.5] - 2026-11-14

Monthly update.

### Security

- Updated `rustls-webpki` to `v0.103.16` to address
  [RUSTSEC-2026-0382](https://rustsec.org/advisories/RUSTSEC-2026-0382), in which certificate verification could
  accept certificate paths containing distrusted emSign intermediates whose private keys are now publicly known.
- Updated `tokio` to `v1.54.1` to address
  [RUSTSEC-2026-0386](https://rustsec.org/advisories/RUSTSEC-2026-0386), an I/O-safety soundness issue in the
  `AsyncFd` constructors. s3sync does not use `AsyncFd`.
- Updated `ctutils` to `v0.4.8` and `crypto-bigint` to `v0.7.10` (used by SigV4a signing) to address
  [RUSTSEC-2026-0385](https://rustsec.org/advisories/RUSTSEC-2026-0385) and
  [RUSTSEC-2026-0387](https://rustsec.org/advisories/RUSTSEC-2026-0387), in which operations intended to be
  constant-time could execute secret-dependent branches, potentially leaking secrets through timing side channels.
- Updated `libz-sys` to `v1.1.32` to address
  [RUSTSEC-2026-0418](https://rustsec.org/advisories/RUSTSEC-2026-0418), in which its build script printed the full
  build environment, including any secrets, into the `target/` directory. This affects only building s3sync from
  source with the `version` feature (enabled by default); the s3sync binary itself is not affected.
- Removed the unmaintained `pin-utils` crate from the dependency tree
  ([RUSTSEC-2026-0441](https://rustsec.org/advisories/RUSTSEC-2026-0441)).

### Changed

- aws-sdk-s3 `v1.152.0 -> v1.157.0`
- Updated other dependencies

## [1.62.4] - 2026-10-17

Monthly update.

### Security

- Updated `rustls` to `v0.23.46` to address
  [RUSTSEC-2026-0349](https://rustsec.org/advisories/RUSTSEC-2026-0349), in which the client recorded the
  server-selected key exchange group from an unauthenticated ServerHello, allowing a network attacker to downgrade
  later connections to the same server name to classical-only key exchange. The impact is loss of post-quantum
  confidentiality for affected connections; there is no key compromise or authentication bypass.

### Changed

- aws-sdk-s3 `v1.146.1 -> v1.152.0`
- Updated other dependencies

## [1.62.3] - 2026-09-22

Documentation update.

### Changed

- S3-compatible storage (MinIO, Cloudflare R2, Backblaze B2, Wasabi, Ceph RGW, DigitalOcean Spaces, IBM COS, and
  similar) is now documented as **supported on a best-effort basis**, replacing the previous "deprecated / strictly
  as-is, with no support or assistance" wording. Such services remain outside the official test matrix, and features
  that depend on Amazon S3 semantics (CRC64NVME and the other additional checksum algorithms, full-object checksums,
  ETag-based conditional write/delete, object annotations, versioning and point-in-time snapshots, S3 Express One Zone)
  may be unavailable or behave differently against non-AWS endpoints. Bug reports about S3-compatible storage are now
  welcome, at lower priority than Amazon S3 issues and with no guarantee of a fix. This is a documentation and support
  policy change only; no behavior of s3sync itself has changed.
- Replaced the `Non-Goals` section of the READMEs with a `Maintenance Model` section that describes the dependency
  update policy (regular, roughly monthly updates, sooner when a security advisory requires it) and how new SDK/S3
  features are evaluated for adoption.
- Reworded the `Scope` and `About testing` sections: Amazon S3 is described as the **primary** target rather than the
  only supported platform, and requests for general S3 management operations now point
  at [s7cmd](https://github.com/nidor1998/s7cmd) or the AWS CLI (`aws s3api`).
- Set `/STACK:2000000` via target-specific `rustflags` for `aarch64-pc-windows-msvc`, and dropped the
  `lto = "thin"` / `codegen-units = 16` workaround from `.cargo/config.toml`.

## [1.62.2] - 2026-09-19

Monthly update.

### Security

- Updated `rustls` to `v0.23.45` to address
  [RUSTSEC-2026-0285](https://rustsec.org/advisories/RUSTSEC-2026-0285), in which TLS 1.3 handshake messages sent
  at the wrong encryption level were accepted when they followed a key-changing message in the same record. The
  handshake transcript is still authenticated, so a network-position attacker cannot alter or complete a handshake.

### Changed

- aws-sdk-s3 `v1.143.0 -> v1.146.1`
- Updated other dependencies

## [1.62.1] - 2026-08-21

Monthly update.

### Security

- Updated `h2` to `v0.4.18` to address
  [RUSTSEC-2026-0258](https://rustsec.org/advisories/RUSTSEC-2026-0258), in which empty HTTP/2 DATA frames were queued
  without limit, allowing unbounded memory usage or a panic on a stream that is not actively drained.

### Changed

- aws-sdk-s3 `v1.140.0 -> v1.143.0`
- Updated other dependencies

## [1.62.0] - 2026-08-08

### Changed

- [Breaking change] The s3sync CLI now exits with code 130 (128 + SIGINT, the conventional shell encoding for
  termination by signal) when a sync is interrupted by Ctrl+C (SIGINT). Previously an interrupted run exited with
  code 0, 3 or 1 depending on when the interrupt arrived, so it could be indistinguishable from a successful run.
  This change affects only the CLI binary; the library API is unchanged.

## [1.61.2] - 2026-08-03

### Fixed

- Generating a shell completion script into a closed pipe (e.g. `s3sync --auto-complete-shell bash | head 1` when the reader exits without consuming the script) no longer panics with `failed to write completion file: Broken pipe`.


## [1.61.1] - 2026-07-26

### Changed

- aws-sdk-s3 `v1.138.1 -> v1.140.0`
- Updated other dependencies

## [1.61.0] - 2026-07-24

### Changed

- [Breaking change] The positional `source`/`target` arguments no longer read their values from the `SOURCE`/`TARGET` environment
  variables. These generic variable names could unintentionally override the command line arguments.

## [1.60.0] - 2026-07-20

Monthly update.

### Security

- Credential-related command line options (`--source-access-key`, `--source-secret-access-key`,
  `--source-session-token`, `--target-access-key`, `--target-secret-access-key`, `--target-session-token`,
  `--source-sse-c-key`, `--source-sse-c-key-md5`, `--target-sse-c-key`, `--target-sse-c-key-md5`) no longer
  display their values in `--help` output when set via environment variables.

### Fixed

- Corrected `ONE-ZONE_IA` to `ONEZONE_IA` in `--storage-class`/`--annotation-storage-class` options and documentation.
- Ensured stable object version sorting when multiple versions share the same last-modified second, by falling back to
  the original `ListObjectVersions` (newest-first) order as a tie-breaker.
- `--check-etag` with SSE-C now uses the source SSE-C parameters (instead of the target's) when retrieving the source
  object's ETag.
- `--force-retry-count` now applies to HeadObject failures.
- A `DeleteMarker` now reports size `0` and no ETag, instead of panicking.
- Prevented a panic when an object's `Expiration` contains an invalid `expiry-date`.
- Stricter validation of S3 path prefixes during argument parsing, including a check for invalid percent-encoded
  characters.
- Stricter format validation of `--metadata` values (e.g. a leading comma is now rejected).
- A warning is now reported when a source object's `Expires` value cannot be parsed as an HTTP date; the value falls
  back to `None` instead of being silently dropped.
- When downloading to local storage, object verification now runs on the temporary file before it is persisted to the
  final path, so an object that fails verification never becomes visible at the destination. This also resolves a
  potential race condition around `set_last_modified`.
- `--force-retry-count` now applies to object annotation API errors (`ListObjectAnnotations`, `GetObjectAnnotation`,
  `PutObjectAnnotation`, `DeleteObjectAnnotation`).

### Changed

- aws-sdk-s3 `v1.137.0 -> v1.138.1`
- MSRV `1.91.1 -> 1.94.1`
- Updated other dependencies

## [1.59.0] - 2026-07-04

### Added

- Added object annotations support.
    - `--enable-sync-object-annotations`
    - `--disable-check-annotation-etag`
    - `--sync-latest-object-annotations`
    - `--report-annotations-sync-status`

## [1.58.9] - 2026-06-27

Monthly update.

### Security

- Harden directory traversal check used when saving S3 objects to local
  files: reject `.` and `..` path segments (previously only `../` and
  `..\` were caught), and detect separators on both `/` and `\`. Does not
  affect S3 access itself.

### Changed

- aws-sdk-s3 `v1.133.0 -> v1.137.0`
- Updated other dependencies

## [1.58.8] - 2026-05-25

Monthly update.

### Changed

- aws-sdk-s3 `v1.131.0 -> v1.133.0`
- Updated other dependencies

## [1.58.7] - 2026-05-17

### Changed

- AWS SDK for Rust does not support the new checksums XXHash64/3/128, MD5, and SHA-512, so an error check has been added
  to prevent these from being specified as additional checksums. We plan to remove this restriction when AWS SDK for
  Rust supports these new checksums.

## [1.58.6] - 2026-04-28

### Changed

- Removed `aarch64-pc-windows-msvc` (`windows-11-arm`) from CI build/test matrix while the release artifact for that
  target stays suspended.

## [1.58.5] - 2026-04-28

### Changed

- Suspended `windows-aarch64` (`aarch64-pc-windows-msvc`) release artifact: `link.exe` keeps failing with
  `LNK1322: cannot avoid potential ARM hazard (Cortex-A53 MPCore processor bug #843419)` and the workarounds tried in
  1.58.1–1.58.3 have not stabilised the build. Pre-built binaries for this target will resume once a reliable fix is in
  place.
- Switched the `aarch64-pc-windows-msvc` target to `lto = "thin"` with `codegen-units = 16` via target-specific
  `rustflags` (no longer release-blocking, but kept to make local/CI builds for that target succeed).

## [1.58.2] - 2026-04-27

### Changed

- Added `/OPT:REF` and `/OPT:ICF` linker flags for `aarch64-pc-windows-msvc` to reduce binary size via dead code/data
  elimination and identical COMDAT folding.

## [1.58.1] - 2026-04-27

### Fixed

- Reverted Windows `/STACK` size from `2097152` back to `2000000` to work around an `aarch64-pc-windows-msvc` linker
  failure (`LNK1322: cannot avoid potential ARM hazard (Cortex-A53 MPCore processor bug #843419)`).

## [1.58.0] - 2026-04-27

### Added

- Added `--source-no-sign-request` flag for anonymous access to public source buckets
- Added `--tracing-stderr` flag to redirect all tracing to stderr

### Security

- Disabled default features on `aws-config` and `aws-sdk-s3` to drop the legacy `rustls` alias that pulls rustls 0.21 (
  vulnerable rustls-webpki 0.101.x, RUSTSEC-2026-0098). The modern `default-https-client` feature, which uses rustls
  0.23 via `aws-smithy-http-client`, is re-enabled explicitly.

### Changed

- aws-sdk-s3 `v1.127.0 -> v1.131.0`
- shadow-rs `v1.7.1 -> v2.0.0`
- tokio `v1.50.0 -> v1.52.1`
- hyper `v1.8.1 -> v1.9.0`
- fancy-regex `v0.17.0 -> v0.18.0`
- Updated dependencies

### Fixed

- Stop panicking with "failed printing to stdout: Broken pipe" when output is piped to a consumer that closes early (
  e.g. `s3sync ... | wc -l` followed by Ctrl-C). Tracing writes now swallow `BrokenPipe`, and the indicator's trailing
  newline no longer unwraps the write/flush result.

## [1.57.1] - 2026-03-28

### Changed

- Updated dependencies
- Switch Dockerfile builder image from `debian:trixie` with manual rustup to `rust:1-trixie`

## [1.57.0] - 2026-03-20

### Added

- Added `--lua-callback-timeout-milliseconds` option to prevent runaway Lua scripts from blocking the sync pipeline (
  default: 10000ms, 0 to disable)

### Changed

- aws-sdk-s3 `v1.124.0 -> v1.127.0`
- clap `v4.5.60 -> v4.6.0`
- MSRV `1.91.0 -> 1.91.1`
- Updated deny.toml with advisories, bans, and sources sections
- Updated dependencies

## [1.56.1] - 2026-03-06

### Security

- fixed CVE-2026-3336

### Changed

- Updated dependencies

## [1.56.0] - 2026-02-27

### Changed

- aws-sdk-s3 `v1.122.0 -> v1.124.0`
- Added aarch64-pc-windows-msvc target configuration with static CRT linking
- Refactored
- Updated dependencies
- Updated docs

### Fixed

- Fixed event processing and added a statistical report condition that targets only the PIPELINE_END event.

## [1.55.1] - 2026-02-11

### Added

- Added Windows ARM64 binary build to GitHub releases

### Changed

- aws-sdk-s3 `v1.121.0 -> v1.122.0`
- Refactored
- Updated dependencies
- Updated docs

## [1.55.0] - 2026-01-31

### Added

- Added Lua 5.5 support  
  By default, s3sync uses Lua 5.4. If you want to use Lua 5.5, you can
  modify [Cargo.toml](https://github.com/nidor1998/s3sync/blob/main/Cargo.toml) and rebuild s3sync.  
  The following is an example of how to build with Lua 5.5 support.

  ```toml  
  mlua = { version = "0.11.6", features = ["lua55", "async", "send", "vendored"], optional = true }
  ```

### Changed

- aws-sdk-s3 `v1.120.0 -> v1.121.0`
- Refactored
- Updated dependencies
- Updated docs

## [1.54.2] - 2026-01-23

### Changed

- aws-sdk-s3 `v1.119.0 -> v1.120.0`
- Updated dependencies
- Updated docs

### Security

- [RUSTSEC-2026-0002](https://rustsec.org/advisories/RUSTSEC-2026-0002)

## [1.54.1] - 2025-12-26

### Changed

- Refactored
- Change docker base image to `debian:trixie`
- Updated dependencies
    - aws-sdk-s3 `v1.115.0 -> v1.119.0`
- Updated docs

## [1.54.0] - 2025-11-28

### Added

- `--if-none-match` option

### Fixed

- Transferring from S3 fails in special cases  
  [#167](https://github.com/nidor1998/s3sync/issues/167)

### Changed

- Refactored
- Updated dependencies
    - Migrated from deprecated crc64fast-nvme to crc-fast-rust(1.6.0)

## [1.53.0] - 2025-11-01

### Changed

- Support for Windows 10 has ended
- MSRV = 1.88.0
- aws-sdk-s3 = "1.110.0"
- Suppressed warnings from a new version of clippy
- Updated dependencies
- Updated docs
- Updated help message

## [1.52.1] - 2025-10-04

### Changed

- Added Cargo examples
- aws-sdk-s3 = "1.107.0"
- Updated dependencies
- Updated docs

### Fixed

- Fixed a bug that `Pipeline::get_errors_and_consume()` does not return errors in certain cases.

## [1.52.0] - 2025-10-02

### Changed

- Added `stats_etag_mismatch`, `stats_checksum_mismatch` field to `STATS_REPORT` event data
- Added `Pipeline::get_sync_stats()` function to get the statistics of the transfer in the library
- Updated dependencies

### Fixed

- Fixed a bug that does not trigger `STATS_REPORT` event outside s3sync CLI.

## [1.51.0] - 2025-09-30

### Changed

- Added `STATS_REPORT` event to the event callback system  
  This event is triggered after the PIPELINE_END event. This event contains the statistics of the transfer.
- Updated dependencies

## [1.50.0] - 2025-09-29

### Changed

- Improved event callback system  
  Even if dry-run is enabled, SYNC_COMPLETE event will be triggered.
- Improved event data information in the event callback system  
  For example, SYNC_CHECKSUM_VERIFIED event now includes size, modified time, etag.
- Updated dependencies

## [1.49.0] - 2025-09-28

### Changed

- Added a single file upload functionality from local to S3  
  Previously, you could specify a directory path as the source to upload files from local to S3.  
  Now, you can upload a single file from local to S3 with `s3sync <local-file-path> s3://bucket-name/prefix/`
  command.  
  This command uploads the specified local file to the specified S3 bucket and prefix.  
  The local file name is preserved in the S3 object name.
- Improved error messages when deleting objects from S3
- Updated dependencies

## [1.48.0] - 2025-09-23

### Changed

- Added `--ignore-glacier-warnings` option  
  Previously, when getting an object that needs to be restored from Glacier, s3sync fails with an error.
  Now by default, s3sync shows a warning message and skips to transfer the object.  
  With this option, s3sync ignores the warning and skips to transfer the object.
- Updated dependencies

## [1.47.1] - 2025-09-20

### Changed

- Updated dependencies
- Updated docs

### Fixed

- `--server-side-copy` fails if the source object contains special
  characters [#152](https://github.com/nidor1998/s3sync/issues/152)

## [1.47.0] - 2025-09-18

### Changed

- Added `--if-match` and `--copy-source-if-match` options  
  These options allow conditional operations based on ETag matching.
- Added `--max-delete'` option  
  This option is like rsync's `--max-delete` option.
- Updated dependencies
- Updated docs

## [1.46.0] - 2025-09-15

### Changed

- Added Linux musl statically linked binary build to release assets
- Added `--show-no-progress` option
- Improved debug/trace tracing messages
- Updated dependencies
- Updated docs

## [1.45.0] - 2025-09-14

### Changed

- Improved error/cancel handling
- aws-sdk-s3 = "1.105.0"
- Updated dependencies
- Updated docs

## [1.44.0] - 2025-09-12

### Changed

- Added dry_run info to an event callback
- [Breaking change] `EventManager::register_callback()` now takes the dry_run parameter  
  This is because the above feature requires it.
- Improved error handling in async functions  
  Even if an async function fails with Rust panic, s3sync can handle it as an error.
- Updated dependencies
- Updated docs

## [1.43.1] - 2025-09-11

### Changed

- Improved error handling in async functions
- Updated dependencies
- Updated docs

## [1.43.0] - 2025-09-10

### Changed

- Added proxy support  
  s3sync supports for proxy environment variables (`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY`).  
  s3sync automatically respects these proxy environment variables.
- [Breaking change] Removed `legacy_hyper014_feature`  
  This feature is no longer needed because AWS SDK for Rust natively supports proxy.
- aws-sdk-s3 = "1.105.0"
- Updated dependencies
- Updated docs

## [1.42.2] - 2025-09-08

### Changed

- Updated docs
- Updated dependencies

## [1.42.1] - 2025-09-07

### Changed

- Improved tests
- Changed the coverage analysis tool used from cargo-tarpaulin (ptrace) to cargo-llvm-cov  
  This is because recently analysis with cargo-tarpaulin (ptrace) started to fail with this binary.  
  But the LLVM-based coverage result is significantly different from the ptrace-based one.  
  LLVM-based coverage analysis ignores some codes regardless of their execution status.  
  So, the coverage percentage may be lower than before.
- Updated dependencies

## [1.42.0] - 2025-09-04

### Changed

- Added `--disable-additional-checksum-verify` option  
  This option disables additional checksum verification after uploading to S3.   
  But the hash of the object has been stored in the metadata of the object.
- Improve dry-run logic for some S3 compatible storage
- Updated dependencies

## [1.41.0] - 2025-08-31

### Changed

- Refined release build optimization settings  
  Setting lto = "fat" and strip = "symbols" in Cargo.toml for `release` build.  
  This significantly reduces the binary size at the cost of longer build time and higher memory usage during CLI binary
  release build.  
  And stripping symbols may make CLI binary debugging more difficult. (rarely needed)
- Updated dependencies

## [1.40.1] - 2025-08-30

### Changed

- Updated dependencies
- aws-sdk-s3 = "1.104.0"

### Fixed

- [Security] [tracing-subscriber 0.3.20](https://github.com/tokio-rs/tracing/releases/tag/tracing-subscriber-0.3.20)  
  ANSI Escape Sequence Injection (CVE-2025-58160)

## [1.40.0] - 2025-08-27

### Changed

- [Breaking change] `--delete-excluded` option  
  Earlier, `--delete` option deleted objects that are not in the source, ignoring exclude filtering options.  
  Now, `--filter-exclude-regex` filtering option is applied to `--delete` option.  
  Exclude filters other than `--filter-exclude-regex` will not prevent an object from being deleted.  
  If you want to delete objects that are not in the source, ignoring `--filter-exclude-regex`, use `--delete-excluded`
  option.

- Updated dependencies.

## [1.39.0] - 2025-08-25

### Changed

- Added `--max-parallel-listing-max-depth` option  
  By default, s3sync lists objects in the source and target buckets/local files in parallel up to the second level of
  subdirectories or prefixes.  
  And deeper levels are listed without parallelization.
  This is because parallel listing at deeper levels may not improve performance.  
  But in some cases, parallel listing at deeper levels may improve performance.
  You can configure the maximum depth of parallel listing workers with `--max-parallel-listing-max-depth` option.

- Updated dependencies.

## [1.38.0] - 2025-08-24

### Changed

- Support sync summary log  
  At the end of the sync, s3sync logs a summary of the sync statistics.  
  To log the summary, use `-v` option.
  ```bash
  $ s3sync --additional-checksum-algorithm SHA256 -v --json-tracing test_data s3://xxxxx |tail -1 |jq
  {
    "timestamp": "2025-08-24T08:36:35.034711Z",
    "level": "INFO",
    "fields": {
      "message": "sync summary",
      "transferred_byte": 464519168,
      "transferred_byte_per_sec": 77385200,
      "transferred_object": 40,
      "transferred_object_per_sec": 6,
      "etag_verified": 40,
      "checksum_verified": 40,
      "deleted": 0,
      "skipped": 0,
      "error": 0,
      "warning": 0,
      "duration_sec": 6.002687375
    }
  }
  $
  ```
- Updated dependencies.

## [1.37.0] - 2025-08-24

### Changed

- Support parallel object listing  
  By default, s3sync lists objects in the source and target buckets/local in parallel (default 16 workers).  
  The parallel listing is enabled when the root has subdirectories or prefixes.  
  For example, if the source is `s3://bucket-name/prefix` and there are many objects under `prefix/dir1`,
  `prefix/dir2`, ..., `prefix/dir16`, s3sync lists objects under these prefixes in parallel.
  But If the source has only one subdirectory under `prefix/`, s3sync does not list objects in parallel.

  You can configure the number of parallel listing workers with `--max-parallel-listings` option.  
  If set to `1`, parallel listing is disabled.

  This feature can significantly improve performance with incremental transfer when there are many objects in the source
  and target bucket/local.

  With express one zone storage class, parallel listing may return in progress multipart upload objects.   
  So, parallel listing is disabled by default when the source or target bucket uses express one zone storage class.   
  You can enable it with `--allow-parallel-listings-in-express-one-zone` option.

  When `--enable-versioning` or `--point-in-time` option is specified, parallel listing is disabled.  
  Note: Parallel listing may use CPU and memory.

- Updated dependencies.

### Fixed

- Fixed a bug that does not log sync complete message.

## [1.36.0] - 2025-08-17

### Changed

- Support `SYNC_WRITE` event in the event callback system.  
  This event is triggered when an object (or part of an object) is written to a target.
- Support `SYNC_FILTERED` event in the event callback system.  
  If an object is filtered out, this event is triggered. EventData.message will contain the reason for filtering.
- Updated dependencies.

## [1.35.0] - 2025-08-15

### Changed

- Support Look-around with regular expressions.   
  Look-around features are invaluable for filtering objects with complex patterns.  
  For example, `'^(?!.*&test=true).*stage=first'` can be used to filter objects that do not contain `test=true` in the
  tag and contain `stage=first` in the tag.  
  And you can also create regular expressions that combine multiple logical conditions with look-around features.  
  This feature reduces the need for Lua scripts or custom callback Rust codes to filter objects with complex patterns.  
  Note: This feature has been implemented with [fancy-regex](https://github.com/fancy-regex/fancy-regex) crate, which
  falls back to regex crate if a given regex is not `fancy`.
- Updated documentation.
- Updated dependencies.
- aws-sdk-s3 = "1.103.0"

## [1.34.1] - 2025-08-14

### Changed

- Improved x86_64 linux performance in the highly loaded environment.
- Updated documentation.
- Updated dependencies.

### Fixed

- [Security] Fixed a bug that caused the `--allow-lua-os-library` is not enough to disable command execution in a Lua
  script.  
  Now, `--allow-lua-os-library` limits the use of
  Lua [Input and Output Facilities](https://www.lua.org/manual/5.4/manual.html#6.8).

## [1.34.0] - 2025-08-13

### Changed

- [Library] Lua scripting support  
  You can specify Lua scripting support CLI arguments in the library.
- aws-sdk-s3 = "1.102.0"
- Updated documentation.
- Updated dependencies.

## [1.33.0] - 2025-08-12

### Changed

- Lua scripting support  
  You can use Lua script to implement custom filtering, event handling, preprocessing before transferring objects to
  S3.  
  `--preprocess-callback-lua-script`, `--event-callback-lua-script`, `--filter-callback-lua-script` options are
  available for this purpose.  
  Lua is generally recognized as a fast scripting language. Lua engine is embedded in s3sync, so you can use Lua script
  without any additional dependencies.  
  For example, you can use Lua script to implement custom preprocessing logic, such as dynamically modifying the object
  attributes(e.g., metadata, tagging) before transferring it to S3.  
  By default, Lua script run as safe mode, so it cannot use Lua os library functions.   
  If you want to allow more Lua libraries, you can use `--allow-lua-os-library`, `--allow-lua-unsafe-vm` option.  
  See [Lua script example](https://github.com/nidor1998/s3sync/tree/main/src/lua/script/)
- Updated dependencies.

## [1.32.0] - 2025-08-10

### Changed

- Support a user defined callback while listing the source
- Updated dependencies.

## [1.31.0] - 2025-08-08

### Changed

- Support Amazon S3 Access Points ARNs  
  Access Point alias is also supported (As before).
- aws-sdk-s3 = "1.101.0"
- Updated dependencies.

## [1.30.0] - 2025-08-06

### Changed

- Support user-defined event callback within s3sync CLI  
  If you are familiar with Rust, you can use `UserDefinedEventCallback` to implement custom event handling logic, such
  as logging or monitoring and custom actions before and after synchronization.  
  Thanks to Rust's clear compiler error messages and robust language features, even software engineers unfamiliar with
  the language can implement it easily.  
  To use `UserDefinedEventCallback`, you need to implement the `EventCallback` trait and rebuild the s3sync binary.

## [1.29.0] - 2025-08-04

### Changed

- Support a preprocess callback before uploading to S3 within the library  
  We can use this to modify the object attributes(e.g. metadata, tagging) dynamically before uploading to s3.  
  See [docs.rs](https://docs.rs/s3sync/latest/s3sync/) for more information.
- Updated dependencies.

## [1.28.0] - 2025-08-03

### Changed

- Support an event callback system within the library  
  See [docs.rs](https://docs.rs/s3sync/latest/s3sync/) for more information.
- Updated dependencies.

## [1.27.0] - 2025-07-27

### Changed

- Added Multi-Region Access Point support.
- aws-sdk-s3 = "1.100.0"
- Updated dependencies.

## [1.26.1] - 2025-07-21

### Changed

- Updated documentation.

## [1.26.0] - 2025-07-20

### Changed

- Rust Edition 2024 build
- Updated documentation.
- Updated dependencies.

## [1.25.2] - 2025-07-20

### Changed

- Updated help message.

## [1.25.1] - 2025-07-19

### Changed

- Updated documentation.
- MSRV = 1.86.0(From 1.25.0)

## [1.25.0] - 2025-07-18

### Changed

- Added `--report-sync-status` option.
- Added `--report-metadata-sync-status` option.
- Added `--report-tagging-sync-status` option.
- aws-sdk-s3 = "1.98.0"
- Updated dependencies.

## [1.24.0] - 2025-07-16

### Changed

- Added `--point-in-time` option.
- Updated dependencies.

### Fixed

- Fixed statistics issue when `--server-side-copy`.

## [1.23.0] - 2025-07-15

### Changed

- Added `--filter-include-content-type-regex` option.
- Added `--filter-exclude-content-type-regex` option.

## [1.22.1] - 2025-07-14

### Changed

- Improved a help message.
- Updated dependencies.

### Fixed

- Fixed the skip statistics issue when tag/metadata-based filtering is used.

## [1.22.0] - 2025-07-12

### Changed

- Added `--filter-include-metadata-regex` option.
- Added `--filter-exclude-metadata-regex` option.
- Added `--filter-include-tag-regex` option.
- Added `--filter-exclude-tag-regex` option.
- Added `--no-sync-system-metadata` option.
- Added `--no-sync-user-defined-metadata` option.
- Updated dependencies.

## [1.21.1] - 2025-07-12

### Changed

- Improved tests.

## [1.21.0] - 2025-07-11

### Changed

- Added `--operation-timeout-milliseconds` option.
- Added `--operation-attempt-timeout-milliseconds` option.
- Added `--connect-timeout-milliseconds` option.
- Added `--read-timeout-milliseconds` option.
- Improved socket error handling.

## [1.20.0] - 2025-07-11

### Changed

- Add help message grouping using help_heading in CLI  
  https://github.com/nidor1998/s3sync/issues/90
- updated dependencies.

## [1.19.0] - 2025-07-10

### Changed

- Added `--website-redirect` option.
- Improved tests.
- Refactored.
- updated dependencies.

### Fixed

- Fixed `--tagging` option bug that does not work with `--server-side-copy` option.

## [1.18.0] - 2025-07-09

### Changed

- [Breaking change] Distinct exit code for warnings. https://github.com/nidor1998/s3sync#cli-process-exit-codes
- Added `--server-side-copy` option.
- updated dependencies.

## [1.17.0] - 2025-07-06

### Changed

- Added `--check-mtime-and-etag` option.
- Added `--check-mtime-and-additional-checksum` option.
- Added `--source-request-payer`, `--target-request-payer` options.
- updated dependencies.

## [1.16.0] - 2025-07-03

### Changed

- [Breaking change]Disabled proxy support by default. https://github.com/nidor1998/s3sync/issues/78
- aws-sdk-s3 = "1.96.0"
- updated dependencies.
- MSRV = 1.85.0

### Fixed

- Fixed unnecessary etag check in dry-run mode.

## [1.15.0] - 2025-06-22

### Changed

- Added Amazon S3 Transfer Acceleration support.

## [1.14.0] - 2025-06-22

### Changed

- Multipart Upload/download large files from/to S3 in parallel
- aws-sdk-s3 = "1.93.0"
- updated dependencies.

### Fixed

- Fixed `--auto-chunksize` bug that warn E-tag mismatch.
- Fixed an issue where bandwidth restrictions did not function correctly during high loads, causing applications to
  freeze.

## [1.13.4] - 2025-06-08

### Changed

- Refactored. Removed unnecessary unwrap().
- aws-sdk-s3 = "1.91.0"
- updated dependencies.

## [1.13.3] - 2025-05-28

### Changed

- Improved tests.
- Refactored

## [1.13.2] - 2025-05-26

### Changed

- aws-sdk-s3 = "1.88.0"
- Refactored

## [1.13.1] - 2025-05-21

### Fixed

- fixed exit code when s3sync fails. https://github.com/nidor1998/s3sync/issues/68
- fixed latest version of clippy warnings.

### Changed

- MSRV = 1.82.0
- aws-sdk-s3 = "1.86.0"

## [1.13.0] - 2025-04-07

### Changed

Added default additional checksum verification for Express One Zone.

see https://github.com/nidor1998/s3sync/issues/65

### Changed

- aws-sdk-s3 = "1.82.0"

## [1.12.3] - 2025-03-27

### Changed

- Improved tests.
- Refactored

## [1.12.2] - 2025-03-24

### Changed

- Improved tests.
- Refactored

## [1.12.1] - 2025-03-17

### Changed

Improved e2e test.

## [1.12.0] - 2025-03-15

### Changed

Changed to using Hyper 1.x internally, Some features are not available in Hyper 1.x, so separated as
`legacy_hyper014_feature` feature.

`--no-verify-ssl`, `--http-proxy` `--https-proxy` options require `legacy_hyper014_feature` feature.It is enabled by
default.

see https://github.com/nidor1998/s3sync/issues/59.

## [1.11.0] - 2025-03-12

### Added

Support DSSE-KMS encryption with `--sse aws:kms:dsse` option.

### Changed

- aws-sdk-s3 = "1.79.0"

## [1.10.3] - 2025-03-08

### Fixed

- Fix: `--auto-chunksize` bug. #55

### Changed

- aws-sdk-s3 = "1.76.0"

## [1.10.2] - 2025-02-14

### Changed

- Updated README.md

## [1.10.1] - 2025-02-13

### Fixed

- Fix: `--enable-additional-checksum` bug. #51

## [1.10.0] - 2025-02-10

### Added

Support CRC32/CRC32C full object checksum with `--full-object-checksum` option.

## [1.9.0] - 2025-02-07

### Added

Added `--disable-content-md5-header` option. It disables the ETag verification for the uploaded object.

### Changed

- aws-sdk-s3 = "1.74.0"

## [1.8.0] - 2025-02-05

### Added

- Added CRC64NVME checksum support.
    - Currently, Only CRC64NVME checksum is supported for full object checksum.

### Changed

- aws-sdk-s3 = "1.72.0"

## [1.7.2] - 2025-01-25

### Changed

- aws-sdk-s3 = "1.71.0"

## [1.7.1] - 2024-12-25

### Fixed

- Fix conditional compilation of build script without version feature #42

## [1.7.0] - 2024-12-21

### Added

- Added disable payload signing `--disable-payload-signing` option.

### Changed

- aws-sdk-s3 = "1.66.0"
- Supported Rust Versions (MSRV) = 1.81.0

## [1.6.2] - 2024-11-23

### Changed

- aws-sdk-s3 = "1.62.0"

## [1.6.1] - 2024-09-23

### Changed

- aws-sdk-s3 = "1.51.0"
- Supported Rust Versions (MSRV) = 1.78.0

## [1.6.0] - 2024-07-20

### Fixed

- `--delete` option does not stop the pipeline after a failure
- `--disable-stalled-stream-protection` not working #32

### Changed

- aws-sdk-s3 = "1.41.0"

## [1.5.0] - 2024-06-15

### Added

- Added Additional checksum(SHA256/SHA1/CRC32/CRC32C) based incremental transfer `--check-additional-checksum` option.
- Added `get_errors_and_consume()` to `Pipeline` to get errors.

### Changed

- aws-sdk-s3 = "1.36.0"

## [1.4.0] - 2024-06-02

### Added

- Added HTTPS proxy authentication support.
- Added `--check-etag` and `--check-etag` & `--auto-chunksize` option.

### Changed

- aws-sdk-s3 = "1.32.0"

## [1.3.0] - 2024-04-28

### Added

- Added [Stalled-stream protection](https://github.com/awslabs/aws-sdk-rust/discussions/956) support(enabled by
  default).
- Added Express One Zone integration tests.

### Changed

- aws-sdk-s3 = "1.24.0"

## [1.2.0] - 2024-03-28

### Added

- Added Amazon S3 Express One Zone storage class support.

### Changed

- aws-sdk-s3 = "1.21.0"

## [1.1.0] - 2023-12-25

### Fixed

- fixed `--aws-sdk-tracing` bug.

### Changed

- aws-sdk-s3 = "1.11.0"

## [1.0.0] - 2023-11-28

### Changed

- Initial release.
- aws-sdk-s3 = "1.1.0" 