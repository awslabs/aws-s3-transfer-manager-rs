/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! Append uploads to a directory bucket.
//!
//! Each test drives `upload().append(true)` and checks the stored bytes, the requests the
//! transfer manager sent, and the error a rejected append reports. A target the caller sets in
//! full is sent as one PutObject; a partial or missing one is read from HeadObject first. Every
//! test runs the same assertions on the mock and on real S3 in a directory bucket, except the
//! general purpose bucket test, which the transfer manager rejects before sending a request.

use aws_s3_transfer::error::ErrorKind;
use aws_s3_transfer::io::InputStream;
use aws_s3_transfer::operation::upload::UploadOutput;
use aws_s3_transfer::types::checksum::{Crc32, Crc64Nvme};
use aws_s3_transfer::types::ChecksumStrategy;

use crate::assertions::describe_error;
use crate::harness::{target_tests, ClientOptions, Target, TmTestClient};
use crate::test_util::data::{fill_object_bytes, object_bytes};
use crate::test_util::object::{assert_nothing_stored, assert_stored_bytes, digest, Alg};
use crate::test_util::recorder::OperationRecorder;

/// The logical key every test appends to.
const KEY: &str = "log";

/// The seed of the bytes every test writes. Append `i` writes the object's bytes at its offset,
/// so after any number of appends the object holds `object_bytes(SEED, len)`.
const SEED: u32 = 7;

/// Length of each append. Odd, so appends don't land on a power-of-two boundary.
const CHUNK: u64 = 64 * 1024 + 3;

/// A transfer manager client on `t`'s backend and the recorder of every request attempt its S3
/// client sends.
fn recorded_client(t: &TmTestClient) -> (aws_s3_transfer::Client, OperationRecorder) {
    let recorder = OperationRecorder::default();
    let client = t.client_with(ClientOptions {
        recorder: Some(recorder.clone()),
        ..Default::default()
    });
    (client, recorder)
}

/// The object's bytes in `[offset, offset + len)`.
fn bytes_at(offset: u64, len: u64) -> Vec<u8> {
    let mut buf = vec![0; len as usize];
    fill_object_bytes(SEED, offset, &mut buf);
    buf
}

/// An append builder for the object's bytes in `[offset, offset + CHUNK)`, with no target set.
fn append_at(
    client: &aws_s3_transfer::Client,
    t: &TmTestClient,
    offset: u64,
) -> aws_s3_transfer::operation::upload::builders::UploadFluentBuilder {
    client
        .upload()
        .bucket(t.bucket())
        .key(t.key(KEY))
        .append(true)
        .body(InputStream::from(bytes_at(offset, CHUNK)))
}

/// Sends `builder` and panics unless it succeeds.
async fn send(
    builder: aws_s3_transfer::operation::upload::builders::UploadFluentBuilder,
) -> UploadOutput {
    builder
        .initiate()
        .expect("initiate append")
        .join()
        .await
        .unwrap_or_else(|e| panic!("append failed: {}", describe_error(&e)))
}

/// Sends `builder` and panics unless it fails.
async fn send_err(
    builder: aws_s3_transfer::operation::upload::builders::UploadFluentBuilder,
) -> aws_s3_transfer::error::Error {
    match builder.initiate() {
        Err(e) => e,
        Ok(handle) => match handle.join().await {
            Err(e) => e,
            Ok(output) => panic!("append succeeded: {output:?}"),
        },
    }
}

/// Panics unless `output` reports CRC64NVME with the checksum of the [`CHUNK`] bytes appended at
/// `offset`. S3 answers an append with the checksum of the appended data, not of the object, so
/// for `offset > 0` a whole-object checksum fails this.
fn assert_appended_checksum(output: &UploadOutput, offset: u64) {
    assert_eq!(
        output.checksum_algorithm(),
        Some(&aws_s3_transfer::types::ChecksumAlgorithm::Crc64Nvme)
    );
    assert_eq!(
        output.checksum_crc64_nvme(),
        Some(digest(Alg::Crc64Nvme, SEED, offset, CHUNK).as_str()),
        "the checksum of the append at offset {offset}"
    );
}

/// Panics unless `error` is an input error that names the HeadObject request it was checked
/// against.
fn assert_input_invalid(error: &aws_s3_transfer::error::Error) {
    assert_eq!(
        error.kind(),
        &ErrorKind::InputInvalid,
        "unexpected error: {}",
        describe_error(error)
    );
    // The message is the error's source; `Display` of the error itself is only its kind.
    let source = std::error::Error::source(error)
        .map(ToString::to_string)
        .unwrap_or_default();
    assert!(
        source.contains("HeadObject request ID"),
        "input error does not name the HeadObject request: {source:?}"
    );
}

/// Panics unless `error` is a service error with `code` from `operation`.
fn assert_service_error(error: &aws_s3_transfer::error::Error, operation: &str, code: &str) {
    assert_eq!(
        (error.kind(), error.operation_name(), error.code()),
        (&ErrorKind::ServiceError, Some(operation), Some(code)),
        "unexpected error: {}",
        describe_error(error)
    );
}

/// Creates the object with one append of [`CHUNK`] bytes and returns its output.
async fn create(t: &TmTestClient) -> UploadOutput {
    let (client, _) = recorded_client(t);
    send(append_at(&client, t, 0)).await
}

/// An append to a missing key with no target reads HeadObject, finds nothing, and creates the
/// object at offset 0. The output's size is the object's size after the append.
async fn test_append_creates_missing_object(target: Target) {
    let t = target.connect().await;
    let (client, recorder) = recorded_client(&t);

    let output = send(append_at(&client, &t, 0)).await;

    assert_eq!(output.size(), Some(CHUNK as i64));
    assert!(output.e_tag().is_some(), "append output has no ETag");
    assert_appended_checksum(&output, 0);
    assert_eq!(recorder.count("HeadObject"), 1);
    assert_eq!(recorder.count("PutObject"), 1);
    assert_stored_bytes(&t, KEY, SEED, CHUNK).await;
    t.shutdown().await;
}

/// Appends that continue from the previous output's size and ETag send no HeadObject, and the
/// object ends up holding every append in order.
async fn test_chained_appends_skip_head_object(target: Target) {
    let t = target.connect().await;
    let first = create(&t).await;
    let (client, recorder) = recorded_client(&t);

    let mut size = first.size().expect("append output has a size");
    let mut etag = first.e_tag().map(str::to_owned);
    for _ in 0..3 {
        let output = send(
            append_at(&client, &t, size as u64)
                .write_offset_bytes(size)
                .set_if_match(etag.clone())
                .checksum_strategy(ChecksumStrategy::full_object(Crc64Nvme)),
        )
        .await;
        assert_eq!(output.size(), Some(size + CHUNK as i64));
        assert_appended_checksum(&output, size as u64);
        size = output.size().unwrap();
        etag = output.e_tag().map(str::to_owned);
    }

    assert_eq!(recorder.count("HeadObject"), 0);
    assert_eq!(recorder.count("PutObject"), 3);
    assert_stored_bytes(&t, KEY, SEED, 4 * CHUNK).await;
    t.shutdown().await;
}

/// An append with no target to an object a regular upload wrote reads the offset, ETag and
/// algorithm from HeadObject, and lands at the object's end.
async fn test_append_to_uploaded_object_reads_head_object(target: Target) {
    let t = target.connect().await;
    t.put(
        KEY,
        object_bytes(SEED, CHUNK as usize),
        ChecksumStrategy::full_object(Crc64Nvme),
    )
    .await;
    let (client, recorder) = recorded_client(&t);

    let output = send(append_at(&client, &t, CHUNK)).await;

    assert_eq!(output.size(), Some(2 * CHUNK as i64));
    assert_appended_checksum(&output, CHUNK);
    assert_eq!(recorder.count("HeadObject"), 1);
    assert_eq!(recorder.count("PutObject"), 1);
    assert_stored_bytes(&t, KEY, SEED, 2 * CHUNK).await;
    t.shutdown().await;
}

/// A write offset that doesn't match HeadObject's size fails with `InputInvalid` before any
/// PutObject, and leaves the object unchanged.
async fn test_stale_offset_fails_before_put_object(target: Target) {
    let t = target.connect().await;
    create(&t).await;
    let (client, recorder) = recorded_client(&t);

    let error = send_err(append_at(&client, &t, 0).write_offset_bytes(0)).await;

    assert_input_invalid(&error);
    assert_eq!(recorder.count("PutObject"), 0);
    assert_stored_bytes(&t, KEY, SEED, CHUNK).await;
    t.shutdown().await;
}

/// A full target with an ETag the object no longer has is sent as is, and S3 rejects the
/// PutObject with `PreconditionFailed`, leaving the object unchanged.
async fn test_stale_etag_fails_put_object(target: Target) {
    let t = target.connect().await;
    let first = create(&t).await;
    let stale_etag = first.e_tag().expect("append output has an ETag").to_owned();
    let (client, _) = recorded_client(&t);
    send(append_at(&client, &t, CHUNK)).await;
    let (client, recorder) = recorded_client(&t);

    let error = send_err(
        append_at(&client, &t, 2 * CHUNK)
            .write_offset_bytes(2 * CHUNK as i64)
            .if_match(stale_etag)
            .checksum_strategy(ChecksumStrategy::full_object(Crc64Nvme)),
    )
    .await;

    assert_service_error(&error, "PutObject", "PreconditionFailed");
    assert_eq!(recorder.count("HeadObject"), 0);
    assert_stored_bytes(&t, KEY, SEED, 2 * CHUNK).await;
    t.shutdown().await;
}

/// An algorithm that doesn't match the object's, with the rest of the target unset, fails with
/// `InputInvalid` before any PutObject.
async fn test_algorithm_mismatch_fails_before_put_object(target: Target) {
    let t = target.connect().await;
    create(&t).await;
    let (client, recorder) = recorded_client(&t);

    let error = send_err(
        append_at(&client, &t, CHUNK).checksum_strategy(ChecksumStrategy::full_object(Crc32)),
    )
    .await;

    assert_input_invalid(&error);
    assert_eq!(recorder.count("PutObject"), 0);
    assert_stored_bytes(&t, KEY, SEED, CHUNK).await;
    t.shutdown().await;
}

/// A full target whose algorithm doesn't match the object's is sent as is, and S3 rejects the
/// PutObject with `InvalidRequest`, leaving the object unchanged.
async fn test_algorithm_mismatch_fails_put_object(target: Target) {
    let t = target.connect().await;
    let first = create(&t).await;
    let (client, recorder) = recorded_client(&t);

    let error = send_err(
        append_at(&client, &t, CHUNK)
            .write_offset_bytes(CHUNK as i64)
            .set_if_match(first.e_tag().map(str::to_owned))
            .checksum_strategy(ChecksumStrategy::full_object(Crc32)),
    )
    .await;

    assert_service_error(&error, "PutObject", "InvalidRequest");
    assert_eq!(recorder.count("HeadObject"), 0);
    assert_stored_bytes(&t, KEY, SEED, CHUNK).await;
    t.shutdown().await;
}

/// An append to a general purpose bucket fails with `InputInvalid` before any request is sent.
/// An S3-compatible server could ignore the write offset and replace the object, so the transfer
/// manager doesn't rely on the server to reject it.
async fn test_general_purpose_bucket_is_rejected(target: Target) {
    let t = target.connect().await;
    let (client, recorder) = recorded_client(&t);

    let error = send_err(append_at(&client, &t, 0)).await;

    assert_eq!(
        error.kind(),
        &ErrorKind::InputInvalid,
        "unexpected error: {}",
        describe_error(&error)
    );
    assert_eq!(recorder.count("HeadObject"), 0);
    assert_eq!(recorder.count("PutObject"), 0);
    assert_nothing_stored(&t, KEY).await;
    t.shutdown().await;
}

/// An expected value set on `checksum_strategy` is sent as the checksum of this append's data.
/// The correct value succeeds; a value of other bytes fails with `BadDigest` and leaves the
/// object unchanged.
async fn test_expected_value_checks_the_appended_data(target: Target) {
    let t = target.connect().await;
    create(&t).await;
    let (client, _) = recorded_client(&t);
    let strategy =
        |value: String| ChecksumStrategy::full_object(Crc64Nvme).with_expected_value(value);

    let wrong = digest(Alg::Crc64Nvme, SEED, 0, CHUNK);
    let error = send_err(append_at(&client, &t, CHUNK).checksum_strategy(strategy(wrong))).await;
    assert_service_error(&error, "PutObject", "BadDigest");
    assert_stored_bytes(&t, KEY, SEED, CHUNK).await;

    let right = digest(Alg::Crc64Nvme, SEED, CHUNK, CHUNK);
    let output = send(append_at(&client, &t, CHUNK).checksum_strategy(strategy(right))).await;
    assert_appended_checksum(&output, CHUNK);
    assert_stored_bytes(&t, KEY, SEED, 2 * CHUNK).await;
    t.shutdown().await;
}

/// An append from a file body (`InputStream::from_path`) sends the file's bytes, which land at the
/// object's end.
async fn test_file_body_append(target: Target) {
    let t = target.connect().await;
    create(&t).await;
    let (client, _) = recorded_client(&t);
    let file = tempfile::NamedTempFile::new().expect("temp file");
    std::fs::write(file.path(), bytes_at(CHUNK, CHUNK)).expect("write temp file");

    let output = send(
        client
            .upload()
            .bucket(t.bucket())
            .key(t.key(KEY))
            .append(true)
            .body(InputStream::from_path(file.path()).expect("open temp file")),
    )
    .await;

    assert_eq!(output.size(), Some(2 * CHUNK as i64));
    assert_appended_checksum(&output, CHUNK);
    assert_stored_bytes(&t, KEY, SEED, 2 * CHUNK).await;
    t.shutdown().await;
}

/// A PutObject that S3 applies but never answers is retried after the attempt timeout. The object
/// already grew and has a new ETag, so the retry's offset and `If-Match` are both stale and the
/// retry is rejected; which code the server reports depends on which check it runs first. The
/// append's bytes are stored once and the upload still fails: the caller sees an error for data
/// that landed.
async fn test_retry_after_applied_append_fails(target: Target) {
    let t = target
        .connect_mock_configured(None, |b| {
            b.timeout_config(
                aws_smithy_types::timeout::TimeoutConfig::builder()
                    .operation_attempt_timeout(std::time::Duration::from_secs(1))
                    .build(),
            )
        })
        .await;
    let first = send(append_at(t.tm(), &t, 0)).await;
    t.mock().expect("mock target").insert_fault(
        t.bucket(),
        &t.key(KEY),
        s3_mock_server::FaultType::WithholdResponseHeaders,
        0,
        s3_mock_server::Occurrence::Once,
    );

    let error = send_err(
        append_at(t.tm(), &t, CHUNK)
            .write_offset_bytes(CHUNK as i64)
            .set_if_match(first.e_tag().map(str::to_owned))
            .checksum_strategy(ChecksumStrategy::full_object(Crc64Nvme)),
    )
    .await;

    assert!(
        matches!(
            (error.kind(), error.operation_name(), error.code()),
            (
                ErrorKind::ServiceError,
                Some("PutObject"),
                Some("PreconditionFailed" | "InvalidWriteOffset")
            )
        ),
        "unexpected error: {}",
        describe_error(&error)
    );
    assert_stored_bytes(&t, KEY, SEED, 2 * CHUNK).await;
    t.shutdown().await;
}

target_tests! {
    test_expected_value_checks_the_appended_data: [mock_express, real_express];
    test_file_body_append: [mock_express, real_express];
    test_retry_after_applied_append_fails: [mock_express];
    test_append_creates_missing_object: [mock_express, real_express];
    test_chained_appends_skip_head_object: [mock_express, real_express];
    test_append_to_uploaded_object_reads_head_object: [mock_express, real_express];
    test_stale_offset_fails_before_put_object: [mock_express, real_express];
    test_stale_etag_fails_put_object: [mock_express, real_express];
    test_algorithm_mismatch_fails_before_put_object: [mock_express, real_express];
    test_algorithm_mismatch_fails_put_object: [mock_express, real_express];
    test_general_purpose_bucket_is_rejected: [mock_gp, real_gp];
}
