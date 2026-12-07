/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! [`OperationRecorder`]: an S3 client interceptor that records each request attempt.

use std::sync::{Arc, Mutex};

use aws_s3_transfer::types::ChecksumAlgorithm;
use aws_sdk_s3::config::interceptors::{
    BeforeTransmitInterceptorContextRef, FinalizerInterceptorContextRef,
};
use aws_sdk_s3::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_smithy_runtime_api::client::orchestrator::Metadata;
use aws_smithy_types::config_bag::{Storable, StoreReplace};

/// One request attempt the S3 client sent.
#[derive(Debug, Clone)]
pub(crate) struct RecordedAttempt {
    /// The operation name.
    pub(crate) operation: String,
    /// The checksum algorithm the request carried a value for, as an `x-amz-checksum-<algorithm>`
    /// header or as an aws-chunked trailer named by `x-amz-trailer`. `None` when it carried no
    /// checksum.
    pub(crate) checksum: Option<ChecksumAlgorithm>,
    /// The `partNumber` query parameter of the request URI, if any.
    pub(crate) part_number: Option<u32>,
    /// The HTTP status of the attempt's response. `None` when the attempt got no response, or has
    /// not finished.
    pub(crate) status: Option<u16>,
}

/// The index in [`OperationRecorder::seen`] of the current attempt, kept in the operation's config
/// bag from `read_before_transmit` until `read_after_attempt` records the attempt's status.
#[derive(Debug, Clone, Copy)]
struct AttemptIndex(usize);

impl Storable for AttemptIndex {
    type Storer = StoreReplace<Self>;
}

/// The `partNumber` query parameter of `uri`, if it has one that parses.
fn part_number(uri: &str) -> Option<u32> {
    let (_, query) = uri.split_once('?')?;
    query
        .split('&')
        .find_map(|pair| pair.strip_prefix("partNumber="))?
        .parse()
        .ok()
}

/// The checksum algorithm whose value `headers` carry or name as a trailer.
///
/// `x-amz-checksum-type` and `x-amz-checksum-mode` name no algorithm and are skipped. A header
/// for an algorithm the SDK does not model maps to `ChecksumAlgorithm::Unknown`.
fn sent_checksum(headers: &aws_smithy_runtime_api::http::Headers) -> Option<ChecksumAlgorithm> {
    const PREFIX: &str = "x-amz-checksum-";
    let header_names = headers.iter().map(|(name, _)| name);
    let trailer_names = headers.get("x-amz-trailer").into_iter();
    header_names
        .chain(trailer_names)
        .map(str::to_ascii_lowercase)
        .find_map(|name| {
            let algorithm = name.strip_prefix(PREFIX)?;
            (algorithm != "type" && algorithm != "mode")
                .then(|| ChecksumAlgorithm::from(algorithm.to_ascii_uppercase().as_str()))
        })
}

/// Records every request attempt the S3 client sends.
#[derive(Debug, Clone, Default)]
pub(crate) struct OperationRecorder {
    /// Attempts in send order, one entry per attempt.
    seen: Arc<Mutex<Vec<RecordedAttempt>>>,
}

impl OperationRecorder {
    /// Recorded attempts of `operation`, in send order.
    pub(crate) fn attempts(&self, operation: &str) -> Vec<RecordedAttempt> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|a| a.operation == operation)
            .cloned()
            .collect()
    }

    /// Number of recorded attempts of `operation`.
    pub(crate) fn count(&self, operation: &str) -> usize {
        self.attempts(operation).len()
    }
}

impl Intercept for OperationRecorder {
    fn name(&self) -> &'static str {
        "OperationRecorder"
    }

    // Runs once per attempt, so SDK retries are counted.
    fn read_before_transmit(
        &self,
        context: &BeforeTransmitInterceptorContextRef<'_>,
        _rc: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), aws_sdk_s3::error::BoxError> {
        if let Some(metadata) = cfg.load::<Metadata>() {
            let mut seen = self.seen.lock().unwrap();
            seen.push(RecordedAttempt {
                operation: metadata.name().to_string(),
                checksum: sent_checksum(context.request().headers()),
                part_number: part_number(context.request().uri()),
                status: None,
            });
            let index = AttemptIndex(seen.len() - 1);
            drop(seen);
            cfg.interceptor_state().store_put(index);
        }
        Ok(())
    }

    // Runs once per attempt, after it finishes. The index is cleared so that an attempt that fails
    // before it is transmitted does not overwrite the status of the one before it.
    fn read_after_attempt(
        &self,
        context: &FinalizerInterceptorContextRef<'_>,
        _rc: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), aws_sdk_s3::error::BoxError> {
        if let Some(&AttemptIndex(index)) = cfg.load::<AttemptIndex>() {
            cfg.interceptor_state().unset::<AttemptIndex>();
            self.seen.lock().unwrap()[index].status =
                context.response().map(|r| r.status().as_u16());
        }
        Ok(())
    }
}
