/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

use crate::io::walk::S3Walker;
use crate::types::FailedTransferPolicy;
use aws_smithy_types::error::operation::BuildError;

use std::{
    fmt,
    path::{Path, PathBuf},
};

/// Input type for downloading multiple objects from Amazon S3.
///
/// Walk behaviour (prefix, filter, pagination) is configured by supplying an
/// [`S3Walker`] via [`walker`](DownloadObjectsInputBuilder::walker). When not
/// set, the default walker lists the whole bucket.
///
/// By default, each object's full key is its path under [`destination`](Self::destination).
/// With [`strip_prefix`](Self::strip_prefix) enabled, the walker's
/// [`prefix`](crate::io::walk::S3WalkerBuilder::prefix) is removed from the
/// local path if it ends with the download delimiter (default `/`). For
/// example, with the prefix `photos/`, the key `photos/2023/a.jpg` is written
/// to `<destination>/2023/a.jpg` instead of `<destination>/photos/2023/a.jpg`.
/// A prefix such as `photos` still selects both `photos/a.jpg` and
/// `photos-old/b.jpg` and leaves both paths intact. Any configured
/// [`delimiter`](Self::delimiter) is replaced by the platform's path separator
/// after stripping.
///
/// 0-byte objects whose key ends in `/` (folder markers) are skipped. A key
/// whose local path resolves outside the destination, or to the destination
/// directory itself, is not downloaded. It is reported as a failure and
/// handled by the [`failure_policy`](Self::failure_policy).
///
/// Before any object is downloaded, the destination is checked: a directory
/// that does not exist is created, together with any missing parents, with
/// the platform's default permissions. A destination that exists and is not a
/// directory fails the transfer with
/// [`ErrorKind::InputInvalid`](crate::error::ErrorKind::InputInvalid), and a
/// directory that cannot be created fails it with
/// [`ErrorKind::IOError`](crate::error::ErrorKind::IOError). Both are returned
/// by [`DownloadObjectsHandle::join`](crate::operation::download_objects::DownloadObjectsHandle::join).
///
/// `.` and `..` components in the destination are resolved lexically, without
/// following symbolic links: `./out` and `out/../out` both name `out`, and
/// files are written under that form.
#[non_exhaustive]
#[derive(Clone)]
pub struct DownloadObjectsInput {
    /// The bucket name containing the object(s).
    pub bucket: Option<String>,

    /// The destination directory to which files should be downloaded. Created
    /// if it does not exist.
    pub destination: Option<PathBuf>,

    /// Character used to group keys.
    pub delimiter: Option<String>,

    /// Remove the walker's directory prefix from local paths. Defaults to `false`.
    pub strip_prefix: bool,

    /// The failure policy to use when any individual object download fails.
    pub failure_policy: FailedTransferPolicy,

    /// Walker configuration. See [`S3Walker`] for available options.
    /// `None` selects the default walker (filters out 0-byte folder markers).
    pub walker: Option<S3Walker>,

    /// Per-request cap on concurrently-materialized child download transfers.
    ///
    /// Acts as a memory backstop: the scheduler's hierarchical fair-share
    /// scheduling drives throughput and rate-limits the walker naturally,
    /// so this knob primarily bounds the working-set size of in-flight
    /// child handles. Defaults to 512.
    pub max_concurrent_downloads: Option<usize>,
}

impl DownloadObjectsInput {
    /// Creates a new builder.
    pub fn builder() -> DownloadObjectsInputBuilder {
        DownloadObjectsInputBuilder::default()
    }

    /// The bucket name containing the object(s).
    pub fn bucket(&self) -> Option<&str> {
        self.bucket.as_deref()
    }

    /// The destination directory to which files should be downloaded.
    pub fn destination(&self) -> Option<&Path> {
        self.destination.as_deref()
    }

    /// Character used to group keys.
    pub fn delimiter(&self) -> Option<&str> {
        self.delimiter.as_deref()
    }

    /// Whether to remove the walker's directory prefix from local paths.
    pub fn strip_prefix(&self) -> bool {
        self.strip_prefix
    }

    /// The failure policy to use when any individual object download fails.
    pub fn failure_policy(&self) -> &FailedTransferPolicy {
        &self.failure_policy
    }

    /// The walker configuration for listing objects.
    pub fn walker(&self) -> Option<&S3Walker> {
        self.walker.as_ref()
    }

    /// Per-request cap on concurrently-materialized child download transfers.
    pub fn max_concurrent_downloads(&self) -> Option<usize> {
        self.max_concurrent_downloads
    }
}

impl fmt::Debug for DownloadObjectsInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DownloadObjectsInput")
            .field("bucket", &self.bucket)
            .field("destination", &self.destination)
            .field("delimiter", &self.delimiter)
            .field("strip_prefix", &self.strip_prefix)
            .field("failure_policy", &self.failure_policy)
            .field("walker", &self.walker.is_some())
            .field("max_concurrent_downloads", &self.max_concurrent_downloads)
            .finish()
    }
}

/// A builder for [`DownloadObjectsInput`].
#[non_exhaustive]
#[derive(Clone, Default)]
pub struct DownloadObjectsInputBuilder {
    pub(crate) bucket: Option<String>,
    pub(crate) destination: Option<PathBuf>,
    pub(crate) delimiter: Option<String>,
    pub(crate) strip_prefix: bool,
    pub(crate) failure_policy: FailedTransferPolicy,
    pub(crate) walker: Option<S3Walker>,
    pub(crate) max_concurrent_downloads: Option<usize>,
}

impl DownloadObjectsInputBuilder {
    /// Set the bucket name. Required.
    pub fn bucket(mut self, input: impl Into<String>) -> Self {
        self.bucket = Some(input.into());
        self
    }

    /// Set the bucket name.
    pub fn set_bucket(mut self, input: Option<String>) -> Self {
        self.bucket = input;
        self
    }

    /// The bucket name.
    pub fn get_bucket(&self) -> Option<&str> {
        self.bucket.as_deref()
    }

    /// Set the destination directory. Required; an empty path counts as unset.
    /// Created, with any missing parents, if it does not exist.
    pub fn destination(mut self, input: impl Into<PathBuf>) -> Self {
        self.destination = Some(input.into());
        self
    }

    /// Set the destination directory.
    pub fn set_destination(mut self, input: Option<PathBuf>) -> Self {
        self.destination = input;
        self
    }

    /// The destination directory.
    pub fn get_destination(&self) -> Option<&Path> {
        self.destination.as_deref()
    }

    /// Character used to group keys.
    pub fn delimiter(mut self, input: impl Into<String>) -> Self {
        self.delimiter = Some(input.into());
        self
    }

    /// Character used to group keys.
    pub fn set_delimiter(mut self, input: Option<String>) -> Self {
        self.delimiter = input;
        self
    }

    /// Character used to group keys.
    pub fn get_delimiter(&self) -> Option<&str> {
        self.delimiter.as_deref()
    }

    /// Remove the walker's prefix from local paths if it ends with the
    /// download delimiter (default `/`). Defaults to `false`.
    /// See [`DownloadObjectsInput`] for how keys map to paths.
    pub fn strip_prefix(mut self, input: bool) -> Self {
        self.strip_prefix = input;
        self
    }

    /// Set [`strip_prefix`](Self::strip_prefix). `None` restores the default of `false`.
    pub fn set_strip_prefix(mut self, input: Option<bool>) -> Self {
        self.strip_prefix = input.unwrap_or_default();
        self
    }

    /// Whether to remove the walker's directory prefix from local paths.
    pub fn get_strip_prefix(&self) -> bool {
        self.strip_prefix
    }

    /// The failure policy to use when any individual object download fails.
    /// Defaults to [`FailedTransferPolicy::Abort`].
    pub fn failure_policy(mut self, input: FailedTransferPolicy) -> Self {
        self.failure_policy = input;
        self
    }

    /// Sets the failure policy to use when any individual object download fails.
    ///
    /// `None` selects the default, [`FailedTransferPolicy::Abort`].
    pub fn set_failure_policy(mut self, input: Option<FailedTransferPolicy>) -> Self {
        self.failure_policy = input.unwrap_or_default();
        self
    }

    /// The failure policy.
    pub fn get_failure_policy(&self) -> &FailedTransferPolicy {
        &self.failure_policy
    }

    /// Walker configuration (prefix, filter, pagination, etc.).
    ///
    /// The walker's prefix selects the objects to download. It only affects
    /// local paths when [`strip_prefix`](Self::strip_prefix) is enabled.
    /// When not set, the default walker lists the whole bucket.
    pub fn walker(mut self, input: S3Walker) -> Self {
        self.walker = Some(input);
        self
    }

    /// Walker configuration.
    pub fn set_walker(mut self, input: Option<S3Walker>) -> Self {
        self.walker = input;
        self
    }

    /// Walker configuration.
    pub fn get_walker(&self) -> Option<&S3Walker> {
        self.walker.as_ref()
    }

    /// Per-request cap on concurrently-materialized child download transfers.
    /// Defaults to 512.
    pub fn max_concurrent_downloads(mut self, input: usize) -> Self {
        self.max_concurrent_downloads = Some(input);
        self
    }

    /// Per-request cap on concurrently-materialized child download transfers.
    pub fn set_max_concurrent_downloads(mut self, input: Option<usize>) -> Self {
        self.max_concurrent_downloads = input;
        self
    }

    /// Per-request cap on concurrently-materialized child download transfers.
    pub fn get_max_concurrent_downloads(&self) -> Option<usize> {
        self.max_concurrent_downloads
    }

    /// Consume the builder and construct a [`DownloadObjectsInput`].
    pub fn build(self) -> Result<DownloadObjectsInput, BuildError> {
        if self.bucket.is_none() {
            return Err(BuildError::missing_field("bucket", "A bucket is required"));
        }
        if self.destination.is_none() {
            return Err(BuildError::missing_field(
                "destination",
                "Destination directory is required",
            ));
        }
        Ok(DownloadObjectsInput {
            bucket: self.bucket,
            destination: self.destination,
            delimiter: self.delimiter,
            strip_prefix: self.strip_prefix,
            failure_policy: self.failure_policy,
            walker: self.walker,
            max_concurrent_downloads: self.max_concurrent_downloads,
        })
    }
}

impl fmt::Debug for DownloadObjectsInputBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DownloadObjectsInputBuilder")
            .field("bucket", &self.bucket)
            .field("destination", &self.destination)
            .field("delimiter", &self.delimiter)
            .field("strip_prefix", &self.strip_prefix)
            .field("failure_policy", &self.failure_policy)
            .field("walker", &self.walker.is_some())
            .field("max_concurrent_downloads", &self.max_concurrent_downloads)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::DownloadObjectsInput;
    use crate::types::FailedTransferPolicy;

    // ref: awslabs/aws-s3-transfer-manager-rs#275
    #[test]
    fn strip_prefix_defaults_to_false_and_none_restores_it() {
        let builder = DownloadObjectsInput::builder()
            .bucket("test-bucket")
            .destination("out");
        assert!(!builder.get_strip_prefix());
        let builder = builder.set_strip_prefix(Some(true));
        assert!(builder.get_strip_prefix());
        assert!(builder.clone().build().unwrap().strip_prefix());
        let input = builder.set_strip_prefix(None).build().unwrap();
        assert!(!input.strip_prefix());
    }

    // `set_failure_policy` replaces the policy, and `None` restores the
    // default rather than keeping a previously set policy.
    #[test]
    fn set_failure_policy_replaces_and_none_restores_default() {
        let builder = DownloadObjectsInput::builder()
            .bucket("test-bucket")
            .destination("/tmp/test")
            .set_failure_policy(Some(FailedTransferPolicy::Continue));
        assert_eq!(
            builder.get_failure_policy(),
            &FailedTransferPolicy::Continue
        );
        let input = builder
            .set_failure_policy(None)
            .build()
            .expect("valid input");
        assert_eq!(input.failure_policy(), &FailedTransferPolicy::Abort);
    }

    #[test]
    fn test_no_destination_error() {
        let err = DownloadObjectsInput::builder()
            .bucket("test-bucket")
            .build()
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("Destination directory is required"));
    }

    #[test]
    fn test_no_bucket_error() {
        let err = DownloadObjectsInput::builder()
            .destination("/tmp/test")
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("A bucket is required"));
    }

    /// Verify the pipeline-depth resolution expression used in `orchestrate()`
    /// clamps an explicit `0` to `1` (mirrors the global ConcurrencyMode::Explicit guard).
    #[test]
    fn max_concurrent_downloads_zero_clamped_to_one() {
        let input = DownloadObjectsInput::builder()
            .bucket("test-bucket")
            .destination("/tmp/test")
            .max_concurrent_downloads(0)
            .build()
            .expect("valid input");
        // Replicate the resolution expression from `DownloadObjects::orchestrate`.
        let resolved = input
            .max_concurrent_downloads()
            .map(|n| n.max(1))
            .unwrap_or(crate::operation::DEFAULT_MAX_CONCURRENT_CHILDREN);
        assert_eq!(
            1, resolved,
            "an explicit 0 must be clamped to 1 to avoid wedging the transfer"
        );
    }

    #[test]
    fn max_concurrent_downloads_none_uses_default() {
        let input = DownloadObjectsInput::builder()
            .bucket("test-bucket")
            .destination("/tmp/test")
            .build()
            .expect("valid input");
        let resolved = input
            .max_concurrent_downloads()
            .map(|n| n.max(1))
            .unwrap_or(crate::operation::DEFAULT_MAX_CONCURRENT_CHILDREN);
        assert_eq!(crate::operation::DEFAULT_MAX_CONCURRENT_CHILDREN, resolved);
    }

    #[test]
    fn max_concurrent_downloads_nonzero_preserved() {
        let input = DownloadObjectsInput::builder()
            .bucket("test-bucket")
            .destination("/tmp/test")
            .max_concurrent_downloads(4)
            .build()
            .expect("valid input");
        let resolved = input
            .max_concurrent_downloads()
            .map(|n| n.max(1))
            .unwrap_or(crate::operation::DEFAULT_MAX_CONCURRENT_CHILDREN);
        assert_eq!(4, resolved);
    }
}
