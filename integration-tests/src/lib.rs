/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! Integration tests for aws-s3-transfer.
//!
//! These tests use s3-mock-server to test the full transfer manager flow
//! against a real HTTP server, validating the public API without mocking internals.

#![cfg(test)]

mod assertions;
mod download;
mod download_objects;
mod download_retry;
mod harness;
mod integrity;
mod metrics;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod network_interfaces;
mod test_data;
mod test_util;
mod upload;
mod upload_objects;
mod upload_retry;
mod upload_source_change;
