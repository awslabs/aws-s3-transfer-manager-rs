/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::io::walk::S3Walker;
use crate::telemetry::TARGET_TRANSFER_DOWNLOAD_OBJECTS;
use crate::types::FailedTransferPolicy;

use super::{DownloadObjectsHandle, DownloadObjectsInputBuilder};

/// Fluent builder for constructing a multiple object download.
///
/// Walk behaviour (prefix, filter, pagination) is configured by supplying an
/// [`S3Walker`] via [`walker`](Self::walker). The walker's prefix selects the
/// objects. By default each object is written at its full key under the destination.
/// See [`DownloadObjectsInput`](super::DownloadObjectsInput) for the full
/// rules.
///
/// See [`Client::download_objects`](crate::Client::download_objects) for how
/// each object is written to its destination and what a successful `join`
/// does and does not guarantee about persistence.
#[derive(Debug)]
pub struct DownloadObjectsFluentBuilder {
    handle: Arc<crate::client::Handle>,
    inner: DownloadObjectsInputBuilder,
}

impl DownloadObjectsFluentBuilder {
    pub(crate) fn new(handle: Arc<crate::client::Handle>) -> Self {
        Self {
            handle,
            inner: std::default::Default::default(),
        }
    }

    /// Initiate download of multiple objects.
    #[tracing::instrument(skip_all, level = "debug", target = TARGET_TRANSFER_DOWNLOAD_OBJECTS, name = "initiate-download-objects", fields(
        bucket = self.inner.bucket.as_deref().unwrap_or_default(),
        destination = self.inner.destination.as_deref().map(|p| p.to_str().unwrap_or_default()).unwrap_or_default(),
    ))]
    pub fn initiate(self) -> Result<DownloadObjectsHandle, crate::error::Error> {
        let input = self.inner.build()?;
        crate::operation::download_objects::DownloadObjects::orchestrate(self.handle, input)
    }

    /// The S3 bucket name containing the object(s) to download. Required.
    pub fn bucket(mut self, input: impl Into<String>) -> Self {
        self.inner = self.inner.bucket(input);
        self
    }

    /// The S3 bucket name.
    pub fn set_bucket(mut self, input: Option<String>) -> Self {
        self.inner = self.inner.set_bucket(input);
        self
    }

    /// The S3 bucket name.
    pub fn get_bucket(&self) -> Option<&str> {
        self.inner.get_bucket()
    }

    /// The local directory to download into. Required: an unset or empty path
    /// fails [`initiate`](Self::initiate) with
    /// [`ErrorKind::InputInvalid`](crate::error::ErrorKind::InputInvalid).
    ///
    /// Created, with any missing parents, if it does not exist. A destination
    /// that exists and is not a directory fails the transfer with
    /// [`ErrorKind::InputInvalid`](crate::error::ErrorKind::InputInvalid) from
    /// [`join`](DownloadObjectsHandle::join). See
    /// [`DownloadObjectsInput`](super::DownloadObjectsInput) for how keys map
    /// to paths.
    pub fn destination(mut self, input: impl Into<PathBuf>) -> Self {
        self.inner = self.inner.destination(input);
        self
    }

    /// The local directory to download into.
    pub fn set_destination(mut self, input: Option<PathBuf>) -> Self {
        self.inner = self.inner.set_destination(input);
        self
    }

    /// The local directory to download into.
    pub fn get_destination(&self) -> Option<&Path> {
        self.inner.get_destination()
    }

    /// Character used to group keys.
    pub fn delimiter(mut self, input: impl Into<String>) -> Self {
        self.inner = self.inner.delimiter(input);
        self
    }

    /// Character used to group keys.
    pub fn set_delimiter(mut self, input: Option<String>) -> Self {
        self.inner = self.inner.set_delimiter(input);
        self
    }

    /// Character used to group keys.
    pub fn get_delimiter(&self) -> Option<&str> {
        self.inner.get_delimiter()
    }

    /// Remove the walker's prefix from local paths if it ends with the
    /// download delimiter (default `/`). Defaults to `false`.
    ///
    /// With `strip_prefix(true)` and the prefix `photos/`, `photos/2023/a.jpg`
    /// is written to `2023/a.jpg` under the destination. A prefix such as
    /// `photos` only filters the listing and leaves local paths intact.
    pub fn strip_prefix(mut self, input: bool) -> Self {
        self.inner = self.inner.strip_prefix(input);
        self
    }

    /// Set [`strip_prefix`](Self::strip_prefix). `None` restores the default of `false`.
    pub fn set_strip_prefix(mut self, input: Option<bool>) -> Self {
        self.inner = self.inner.set_strip_prefix(input);
        self
    }

    /// Whether to remove the walker's directory prefix from local paths.
    pub fn get_strip_prefix(&self) -> bool {
        self.inner.get_strip_prefix()
    }

    /// The failure policy to use when any individual object download fails.
    /// Defaults to [`FailedTransferPolicy::Abort`].
    pub fn failure_policy(mut self, input: FailedTransferPolicy) -> Self {
        self.inner = self.inner.failure_policy(input);
        self
    }

    /// Sets the failure policy to use when any individual object download fails.
    ///
    /// `None` selects the default, [`FailedTransferPolicy::Abort`].
    pub fn set_failure_policy(mut self, input: Option<FailedTransferPolicy>) -> Self {
        self.inner = self.inner.set_failure_policy(input);
        self
    }

    /// The failure policy.
    pub fn get_failure_policy(&self) -> &FailedTransferPolicy {
        self.inner.get_failure_policy()
    }

    /// Walker configuration (prefix, filter, pagination, etc.).
    ///
    /// The walker's prefix selects the objects to download. It only affects
    /// local paths when [`strip_prefix`](Self::strip_prefix) is enabled.
    /// When not set, the default walker lists the whole bucket.
    pub fn walker(mut self, input: S3Walker) -> Self {
        self.inner = self.inner.walker(input);
        self
    }

    /// Walker configuration.
    pub fn set_walker(mut self, input: Option<S3Walker>) -> Self {
        self.inner = self.inner.set_walker(input);
        self
    }

    /// Walker configuration.
    pub fn get_walker(&self) -> Option<&S3Walker> {
        self.inner.get_walker()
    }

    /// Per-request cap on concurrently-materialized child download transfers.
    /// Defaults to 512.
    pub fn max_concurrent_downloads(mut self, input: usize) -> Self {
        self.inner = self.inner.max_concurrent_downloads(input);
        self
    }

    /// Per-request cap on concurrently-materialized child download transfers.
    pub fn set_max_concurrent_downloads(mut self, input: Option<usize>) -> Self {
        self.inner = self.inner.set_max_concurrent_downloads(input);
        self
    }

    /// Per-request cap on concurrently-materialized child download transfers.
    pub fn get_max_concurrent_downloads(&self) -> Option<usize> {
        self.inner.get_max_concurrent_downloads()
    }
}

impl crate::operation::download_objects::input::DownloadObjectsInputBuilder {
    /// Initiate a download transfer for multiple objects with this input using the given client.
    pub fn initiate_with(
        self,
        client: &crate::Client,
    ) -> Result<DownloadObjectsHandle, crate::error::Error> {
        let mut fluent_builder = client.download_objects();
        fluent_builder.inner = self;
        fluent_builder.initiate()
    }
}
