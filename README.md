# s3sync

[![Crates.io](https://img.shields.io/crates/v/s3sync.svg)](https://crates.io/crates/s3sync)
[![Crates.io](https://img.shields.io/crates/d/s3sync?label=downloads%20%28crates.io%29)](https://crates.io/crates/s3sync)
[![GitHub](https://img.shields.io/github/downloads/nidor1998/s3sync/total?label=downloads%20%28GitHub%29)](https://github.com/nidor1998/s3sync/releases)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
![MSRV](https://img.shields.io/badge/msrv-1.100.0-red)
![CI](https://github.com/nidor1998/s3sync/actions/workflows/ci.yml/badge.svg?branch=main)
[![codecov](https://codecov.io/gh/nidor1998/s3sync/branch/main/graph/badge.svg?token=GO3DGS2BR4)](https://codecov.io/gh/nidor1998/s3sync)

> **Note on issues:** This project continues to be maintained, and binaries will keep being released. However, to
> consolidate discussion across
> the [s3sync](https://github.com/nidor1998/s3sync) / [s3util-rs](https://github.com/nidor1998/s3util-rs) / [s3rm-rs](https://github.com/nidor1998/s3rm-rs) / [s3ls-rs](https://github.com/nidor1998/s3ls-rs)
> family, **please file new issues in the [s7cmd](https://github.com/nidor1998/s7cmd) repository** instead of
> here. [s7cmd](https://github.com/nidor1998/s7cmd) bundles these tools as subcommands built on the same underlying
> code,
> so its behavior matches the standalone binaries and it can be used in their place. **Before opening an issue, please
> read the Scope sections in the READMEs of [s7cmd](https://github.com/nidor1998/s7cmd) and each
> project ([s3sync](https://github.com/nidor1998/s3sync) / [s3util-rs](https://github.com/nidor1998/s3util-rs) / [s3rm-rs](https://github.com/nidor1998/s3rm-rs) / [s3ls-rs](https://github.com/nidor1998/s3ls-rs)) — requests outside the documented scope will generally be declined. Existing issues in this repository will continue
> to be handled as usual.

## Overview

s3sync is a reliable, flexible, and fast synchronization tool for S3.  
It serves as an alternative to the AWS CLI’s `aws s3 sync` command, offering more powerful features and better
performance.

**This document is a summary of s3sync. For more detailed information, please refer to
the [full README](https://github.com/nidor1998/s3sync/blob/main/FULL_README.md).**

### Demo

`c8i.xlarge (4 vCPU, 8 GB)` with 180 workers, local to S3, 50,000 objects (10 KiB each)

This demo shows the integrity check features (MD5 and SHA256) and performance (4,300 objects/sec).  
The final command performs an incremental transfer based on modification time, enabling fast incremental transfers.

![demo](media/demo.webp)

## Who is this for?

s3sync is designed for users who need to synchronize data with Amazon S3.  
This tool is specifically tailored for those who require reliable synchronization capabilities and evidence of data
integrity.

If you don't use s3sync for synchronization, you can use s3sync for checking the integrity of objects that have been
transferred by other tools, such as AWS CLI, Rclone, s5cmd, and other S3 storage tools.  
In general, it is recommended to verify with other tools if you want to ensure that the objects have been transferred
correctly.

## Features highlights

- Reliable: In-depth end-to-end object integrity check  
  s3sync calculates ETag(MD5 or equivalent) for each object and compares them with the ETag in the target.  
  An object that exists in the local disk is read from the disk and compared with the checksum in the source or
  target.  
  In the case of S3 to S3, s3sync simply compares ETags that are calculated by S3.  
  With Amazon S3, s3sync also uses an additional checksum (CRC64NVME, full object) by default: it is stored with each
  uploaded object and verified. A CRC64NVME mismatch fails the sync.  
  Optionally, s3sync can also calculate and compare another additional checksum(CRC64NVME/CRC32/CRC32C/SHA1/SHA256/SHA512/MD5/XXHASH64/XXHASH3/XXHASH128) for each
  object.

  s3sync always shows the integrity check result, so you can verify that the synchronization was successful.

  ```bash
  $ s3sync --additional-checksum-algorithm SHA256 test_data s3://xxxxx
  772.00 KiB | 772.00 KiB/sec,  transferred 100 objects | 100 objects/sec,  etag verified 100 objects,  checksum verified 100 objects ...(omitted)
  ```

  `transferred 100 objects | 100 objects/sec,  etag verified 100 objects,  checksum verified 100 objects` means that all
  objects have been transferred and ETag(MD5 or equivalent) and additional checksum(SHA256 in this case) have been
  verified successfully.  
  If you want to get detailed evidence of the integrity check, you can use `Sync statistics report` feature(see below).

- Multiple ways
    - Local to S3
    - S3 to Local
    - S3 to S3 (cross-region, same-region, same-account, cross-account)

- Flexible filtering
    - Key, `ContentType`, user-defined metadata and tagging by regular expression.
    - Size and modified time
    - Custom filtering with a Lua script or User-defined callback function (Rust)

- Incremental transfer  
  There are many ways to transfer objects:
    - Modified time based (default)
    - Size-based
    - ETag(MD5 or equivalent) based
    - Additional checksum(CRC64NVME/CRC32/CRC32C/SHA1/SHA256/SHA512/MD5/XXHASH64/XXHASH3/XXHASH128) based

- Easy to use  
  s3sync is designed to be easy to use.  
  s3sync has over 100 command line options, this is because there are many use cases.  
  But the default settings are reasonable for most cases of reliable synchronization.

  For example, In an IAM role environment, the following command will transfer all objects from the local directory to
  the S3 bucket and verify the integrity of the transferred objects using ETag(MD5 or equivalent).  
  If something goes wrong, s3sync will display a warning or error message to help you understand the issue.

  ```bash
  s3sync /path/to/local s3://bucket-name/prefix
  ```

- Fast  
  s3sync is implemented in Rust and uses the AWS SDK for Rust, which supports multithreaded asynchronous I/O.  
  In my environment(`s3sync 1.45.0(glibc)/c7a.xlarge(4vCPU, 8GB)/200GB IOPS SSD(io 1)`, with 160 workers), uploading
  from local to S3 achieved about 4,300 objects/sec (small
  objects 10KiB),  
  in the case of large objects(6GiB each, total 96GiB, `--max-parallel-uploads 48`), about 256.72 MiB/sec, 6.5
  minutes,

- Versioning support  
  All versions of the object can be synchronized. (Except intermediate delete markers)

- Point-in-time snapshot  
  With a versioning-enabled S3 bucket, you can transfer objects at a specific point in time.

- Lua scripting support   
  You can use a [Lua](https://www.lua.org) (5.5) script to implement custom filtering, event handling, preprocessing
  before transferring objects to S3.  
  `--preprocess-callback-lua-script`, `--event-callback-lua-script`, `--filter-callback-lua-script` options are
  available
  for this purpose.  
  Lua is widely recognized as a fast scripting language. The Lua engine is embedded in s3sync, so you can use Lua script
  without any additional dependencies.  
  For example, you can use Lua script to implement custom preprocessing logic, such as dynamically modifying the object
  attributes(e.g., metadata, tagging) before transferring it to S3.  
  By default, Lua scripts run in safe mode, so they cannot use Lua’s OS or I/O library functions.  
  If you want to allow more Lua libraries, you can use `--allow-lua-os-library`, `--allow-lua-unsafe-vm` option.  
  With Lua third-party C libraries, you can use more complex logic, like querying databases, requesting web APIs, etc.

  See [Lua script example](https://github.com/nidor1998/s3sync/tree/main/src/lua/script/)

  Note: `--preprocess-callback-lua-script` can not modify the object's key or content itself.

- Amazon S3 Express One Zone support  
  s3sync can be used
  with [Amazon S3 Express one Zone](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-express-Endpoints.html).  
  [Access points for directory buckets](https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-points-directory-buckets.html)
  are also supported.

- Object Annotation support  
  For S3-to-S3 transfers, s3sync can sync objects along with their object annotations.  
  Use the `--enable-sync-object-annotations`/`--sync-latest-object-annotations` option to sync objects together with
  their annotations.

  s3sync updates only the annotations that have changed. To detect changes, it compares objects by their ETag where
  possible; when the ETag cannot be used (for example, when SSE-KMS encryption is enabled), it falls back to the
  object's Last-Modified timestamp.  
  If s3sync fails to create, update, or delete an annotation, the object transfer is treated as a failure; the object
  itself, however, is not deleted.

  Note that copying annotations requires additional API calls.

  Annotations can be synced in parallel (`--max-parallel-uploads`).  
  With the `--server-side-copy` option, Amazon S3 copies the annotations to the target bucket entirely within Amazon
  S3.  
  However, Amazon S3's `CopyPart` API (used by server-side copy) does not copy the annotations of objects that were
  multipart-uploaded.  
  So even when `--server-side-copy` is specified, use the `--enable-sync-object-annotations`/
  `--sync-latest-object-annotations` option if you need to copy the annotations of multipart-uploaded objects.  
  s3sync verifies an object's annotations against its ETag (MD5 or equivalent) where possible, or against an additional
  checksum obtained from the source bucket.

  With `--report-annotations-sync-status`, annotation sync status can be reported even when synchronization is performed
  by a tool other than s3sync.

- Sync statistics report  
  s3sync can check and report the synchronization status at any time.  
  Sync statistics report feature supports objects that any tools have transferred, such as AWS CLI, Rclone, s5cmd, and
  other S3 storage tools.  
  And s3sync supports multipart upload and guesses chunk size automatically and verifies the integrity of the uploaded
  objects. (`--auto-chunksize` option).  
  `--auto-chunksize` option is useful for S3 compatible storage that does not support additional checksum.

  For example, If you want to know all the objects transferred by AWS CLI(of course, you can use s3sync) have been
  transferred correctly(checksum based), the following command will show the report.
  ```bash
  aws s3 sync test_data s3://xxxx/
  s3sync --check-additional-checksum CRC64NVME --json-tracing --report-sync-status test_data s3://xxxx/ |tail -2 |jq
  ```

  The following is an example of the report (the last two lines of the above command).

  <details>
  <summary>Click to expand to view report </summary>

  ```json
  {
    "timestamp": "2025-07-17T22:41:51.457601Z",
    "level": "INFO",
    "fields": {
      "name": "SYNC_STATUS",
      "type": "CHECKSUM",
      "status": "MATCHES",
      "key": "dir7/data4.dat",
      "checksum_algorithm": "CRC64NVME",
      "source_checksum": "YE4jTLSB/cA=",
      "target_checksum": "YE4jTLSB/cA=",
      "source_version_id": "",
      "target_version_id": "",
      "source_last_modified": "2025-06-14T03:52:21.843+00:00",
      "target_last_modified": "2025-07-17T22:40:51+00:00",
      "source_size": 22020096,
      "target_size": 22020096
    }
  }
  {
    "timestamp": "2025-07-17T22:41:51.473349Z",
    "level": "INFO",
    "fields": {
      "name": "REPORT_SUMMARY",
      "number_of_objects": 40,
      "etag_matches": 0,
      "checksum_matches": 40,
      "metadata_matches": 0,
      "tagging_matches": 0,
      "not_found": 0,
      "etag_mismatch": 0,
      "checksum_mismatch": 0,
      "metadata_mismatch": 0,
      "tagging_mismatch": 0,
      "etag_unknown": 0,
      "checksum_unknown": 0
    }
  }
  ```

  </details>

  You can check the synchronization status of the object's tagging, metadata, annotation with
  `--report-metadata-sync-status`,
  `--report-tagging-sync-status` and `--report-annotations-sync-status` option.

- Robust retry logic  
  For long-time running operations, s3sync has a robust original retry logic in addition to AWS SDK's retry logic.

- CI/CD friendly  
  s3sync is designed to be used in CI/CD pipelines.
    - JSON tracing(logging) support(`--json-tracing` option)
    - Explicit exit code  
      `0` for success, `1` for error, `2` for invalid arguments, `3` for warnings(e.g., ETag mismatch), `130` for
      interruption by Ctrl-C (SIGINT), `101` for abnormal termination (e.g., Rust panic, it's a bug of s3sync)
    - Supports connection, performance and encryption options via environment variables  
      Only the options in the following sections of `--help` are read from environment variables (except `--sse`,
      `--aws-config-file` and `--aws-shared-credentials-file`): AWS Configuration, Source Options, Target Options,
      Performance and Encryption. `AWS_CONFIG_FILE` and `AWS_SHARED_CREDENTIALS_FILE` are read by the AWS SDK.  
      The other options must be specified on the command line, so that a variable set for another purpose cannot change
      what s3sync does.  
      If a variable that was supported up to v1.66.0 but no longer is (e.g. `MAX_DELETE`, `FILTER_EXCLUDE_REGEX`) is
      set, s3sync exits with an error, so that it is not silently ignored. The exception is `AWS_MAX_ATTEMPTS`, which is
      ignored because it is often set for other tools. Use `--aws-max-attempts` instead.

- Multiple platforms support  
  On Linux(x86_64, aarch64), macOS(aarch64, x86_64) and Windows(x86_64, aarch64) are fully tested and supported.  
  s3sync is distributed as a single binary with no dependencies (except glibc), so it can be easily run on the above
  platforms.  
  Linux musl statically linked binary is also available.

## Requirements

- x86_64 Linux (kernel 3.2 or later)
- ARM64 Linux (kernel 4.1 or later)
- Windows 11 (x86_64, aarch64)
- macOS 11.0 or later (aarch64, x86_64)

All features are tested on the above platforms.

## License

This project is licensed under the Apache-2.0 License.

## Installation

Download the latest binary from [GitHub Releases](https://github.com/nidor1998/s3sync/releases)

You should build Intel Mac binaries yourself.

## As a Rust library

s3sync can be used as a Rust library.  
s3sync CLI is a very thin wrapper of the s3sync library. You can use all features of s3sync CLI in the library.

See [docs.rs](https://docs.rs/s3sync/latest/s3sync/) for more information.

## About testing

**Primary target: Amazon S3.**

s3sync has many end-to-end and unit tests that run against Amazon S3 every time a new version is released.
S3-compatible storage is not part of that test matrix and is not tested at release time: there is no official
certification for S3-compatible storage and behavior varies across providers, so comprehensive testing is not possible.
Such services are supported on a best-effort basis; see the [Scope](#scope) section for details.

## Security assumptions

s3sync is built on a fundamental security assumption: **both the object storage system and the specific bucket you
synchronize with must be trusted.**

Within this trust model, s3sync implements the security measures you would reasonably expect of a synchronization tool:
encrypted transport (TLS/HTTPS) for data in transit, end-to-end integrity verification (ETag, MD5, SHA256, and CRC
checksums), support for server-side encryption, and secure handling of credentials through the standard AWS credential
providers. These measures protect the confidentiality and integrity of your data against transport-level and accidental
threats.

However, s3sync assumes that the storage endpoint is honest and non-adversarial — that it correctly implements the S3
API and returns the data, metadata, and checksum values it actually stores, without tampering. The integrity
verification features are **not** a defense against a malicious or compromised storage backend that deliberately returns
falsified data or forged checksums. Against such an adversarial endpoint, these guarantees do not hold.

Crucially, trust must extend to the **bucket**, not just the storage provider. Even when the object storage system
itself is fully trustworthy, a bucket can still be adversarial — for example, a bucket you do not control, a shared
bucket writable by others, or one whose objects, metadata, or checksums were crafted by an attacker. If you synchronize
*from* such a bucket, the data and metadata it serves are already untrusted at the source, and s3sync's guarantees no
longer apply. A trusted storage provider hosting an untrusted bucket is, for the purposes of this security model, an
untrusted source.

Synchronizing with an untrusted, compromised, or non-conformant endpoint or bucket is outside s3sync's security model.
Selecting a trustworthy storage provider, and ensuring that every bucket you synchronize with is one you control or
trust — including its credentials, encryption, and access policies — remains your responsibility.

## More information

For more information, please refer to the [full README](https://github.com/nidor1998/s3sync/blob/main/FULL_README.md)

### Scope

s3sync targets **Amazon S3** as its primary platform and is optimized for Amazon S3 behavior and performance.

S3-compatible storage (MinIO, Cloudflare R2, Backblaze B2, Wasabi, Ceph RGW, DigitalOcean Spaces, IBM COS, and similar)
is supported on a **best-effort basis**. Such services are generally usable via `--source-endpoint-url` /
`--target-endpoint-url` (and `--source-force-path-style` / `--target-force-path-style` when path-style addressing is
required; `endpoint_url` and `s3.addressing_style = path` of the AWS CLI profile are honored as well), but they are
not part of the official test matrix, so behavior can differ between services and change
between releases.

This is a structural consequence of building on `aws-sdk-rust`, which is generated from AWS service models and assumes
Amazon S3 semantics (checksum headers, endpoint resolution, signing variants, response schemas). Features that depend
on AWS-specific semantics may be unavailable or behave differently against non-AWS endpoints — notably CRC64NVME and
the other additional checksum algorithms, full-object checksums, ETag-based conditional write/delete, object
annotation, versioning and point-in-time snapshots, and Amazon S3 Express One Zone support. Core synchronization with
ETag (MD5 or equivalent) verification is the most likely to work as documented.
By default, the reads of an S3 source in a multipart transfer are sent with `If-Match` of the ETag returned for the
first chunk. With a storage that rejects `If-Match` on ranged requests with `412 Precondition Failed`, every object
transferred with multipart is skipped on every run; use `--disable-multipart-source-if-match` for such a storage.

Bug reports about S3-compatible storage are welcome and will be looked at on a best-effort basis, but they are lower
priority than Amazon S3 issues, fixes are not guaranteed, and problems that originate in the storage service itself
belong with that service's operator.

s3sync is a synchronization tool with end-to-end integrity verification. It is **not** intended to be a drop-in
replacement for, or behaviorally compatible with, any other S3 client — examples include the AWS CLI (`aws s3 sync`,
`aws s3 cp`, `aws s3api`), `s5cmd`, `s3cmd`, `rclone`, `mc`, etc. Its command-line flags, sync semantics, output, and
exit codes are designed around reliable transfers with verifiable checksums — not interoperability with another tool's
interface. Output formats and flag names will not be adjusted to match any external tool, and scripts written against
another S3 client should not be expected to work with s3sync unmodified. If you need general S3 management (presign,
ACLs, bucket policies, lifecycle, etc.), use a more comprehensive tool such
as [s7cmd](https://github.com/nidor1998/s7cmd) or the [AWS CLI](https://aws.amazon.com/cli/) (`aws s3api`); if you need
compatibility with a specific tool's flag set, use that tool.

## Maintenance Model

s3sync is maintained as a personal project. The project is considered functionally complete, and development going
forward is limited to maintenance. New features are not actively solicited. If you need guaranteed enterprise support,
this is not the tool for you.

**Dependency update policy**

The AWS SDK for Rust and the other dependencies are updated on a regular, roughly monthly cadence, and sooner when a
security advisory requires it.

When an update introduces new S3 features, API additions, or client settings, they are evaluated and adopted as needed
— that is, when they matter for correctness, safety, or the existing feature set. Not every new SDK capability will be
surfaced as a s3sync option; additions that fall outside the [Scope](#scope) above are intentionally left out.

Critical bug fixes are applied on a best-effort basis.

## Contributing

While this project began as a personal hobby, it has been built with careful attention to production-quality standards.

- Bug reports are welcome, but responses are not guaranteed.
- Since this project is considered functionally complete, I will not accept any feature requests.
- If you find this project useful, feel free to fork and modify it as you wish.

**Issue and PR lifecycle**

To keep the tracker focused, an issue or PR with no activity for 30 days is labeled `stale` and closed 7 days later
unless a new comment (or, for PRs, a new commit) is added. Items labeled `pinned` or `security` are exempt; PRs are also
exempt from `pinned`. Closed items can always be reopened.
