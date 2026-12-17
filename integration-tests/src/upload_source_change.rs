/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! An upload from a file fails when the file changes while it is uploaded.
//!
//! Each test changes the source from an S3 client interceptor when the transfer manager starts
//! a chosen request, before the request's body is read. The file
//! grows, shrinks, or is rewritten at the same size with a later modification time. The tests
//! check what the caller gets from `join`, how many attempts the S3 client made, that a
//! multipart upload is aborted, and that nothing is stored.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use aws_s3_transfer::error::ErrorKind;
use aws_s3_transfer::io::InputStream;
use aws_sdk_s3::config::interceptors::BeforeSerializationInterceptorContextRef;
use aws_sdk_s3::config::{ConfigBag, Intercept, SharedInterceptor};
use aws_smithy_runtime_api::client::interceptors::context::Input;

use crate::assertions::describe_error;
use crate::harness::{ClientOptions, Target, TmTestClient};
use crate::test_util::object::{assert_nothing_stored, write_object_file, MIB};
use crate::test_util::recorder::OperationRecorder;

/// The part size of [`client`]. Uploads larger than [`MULTIPART_THRESHOLD`] use parts of this
/// size.
const PART_SIZE: u64 = 5 * MIB;

/// The multipart threshold of [`client`].
const MULTIPART_THRESHOLD: u64 = 8 * MIB;

/// A single PUT source: several of the body's 1 MiB chunks, so the file changes before the
/// last chunk is read.
const SINGLE_PUT_LEN: u64 = 2 * MIB + 17;

/// A multipart source of eight parts.
const MULTIPART_LEN: u64 = 8 * PART_SIZE;

const KEY: &str = "obj";

/// How a test changes the source file.
#[derive(Debug, Clone, Copy)]
enum Change {
    /// Appends bytes, as a log that is still being written does.
    Grow,
    /// Truncates the file to half its size.
    Shrink,
    /// Rewrites the first bytes in place and sets a later modification time, so the size stays
    /// the same. The time is set explicitly so the test doesn't depend on the filesystem's
    /// timestamp resolution.
    Rewrite,
}

impl Change {
    const ALL: [Change; 3] = [Change::Grow, Change::Shrink, Change::Rewrite];

    fn apply(self, path: &Path) {
        use std::io::{Seek, SeekFrom, Write};
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .expect("open source to change it");
        match self {
            Change::Grow => {
                file.seek(SeekFrom::End(0)).unwrap();
                file.write_all(b"appended").unwrap();
            }
            Change::Shrink => {
                let len = file.metadata().unwrap().len();
                file.set_len(len / 2).unwrap();
            }
            Change::Rewrite => {
                let modified = file.metadata().unwrap().modified().unwrap();
                file.write_all(b"rewritten").unwrap();
                file.set_modified(modified + Duration::from_secs(3600))
                    .unwrap();
            }
        }
    }
}

/// The request whose start a test changes the source at.
#[derive(Debug, Clone, Copy)]
enum Operation {
    PutObject,
    CreateMultipartUpload,
    UploadPart,
    /// The `UploadPart` with this part number.
    UploadPartNumber(i32),
}

impl Operation {
    /// Whether `input` is this operation's input.
    fn is(self, input: &Input) -> bool {
        use aws_sdk_s3::operation::{
            create_multipart_upload::CreateMultipartUploadInput, put_object::PutObjectInput,
            upload_part::UploadPartInput,
        };
        match self {
            Operation::PutObject => input.downcast_ref::<PutObjectInput>().is_some(),
            Operation::CreateMultipartUpload => {
                input.downcast_ref::<CreateMultipartUploadInput>().is_some()
            }
            Operation::UploadPart => input.downcast_ref::<UploadPartInput>().is_some(),
            Operation::UploadPartNumber(number) => input
                .downcast_ref::<UploadPartInput>()
                .is_some_and(|input| input.part_number() == Some(number)),
        }
    }
}

/// Applies a [`Change`] to a file the first time the S3 client starts `operation`.
#[derive(Debug)]
struct ChangeSourceOnce {
    operation: Operation,
    path: PathBuf,
    change: Change,
    fired: AtomicBool,
}

impl Intercept for ChangeSourceOnce {
    fn name(&self) -> &'static str {
        "ChangeSourceOnce"
    }

    // Runs once per operation, before the request is serialized: the transfer manager has
    // opened the file, and the request's body has not been read.
    fn read_before_execution(
        &self,
        context: &BeforeSerializationInterceptorContextRef<'_>,
        _cfg: &mut ConfigBag,
    ) -> Result<(), aws_sdk_s3::error::BoxError> {
        // The operation's metadata isn't in the config bag yet, so the input's type names it.
        if self.operation.is(context.input()) && !self.fired.swap(true, Ordering::SeqCst) {
            self.change.apply(&self.path);
        }
        Ok(())
    }
}

/// A transfer manager client on `t`'s backend that sends one request at a time, records every
/// attempt, and applies `change` to `path` when it first starts `operation`.
///
/// One request at a time keeps the multipart reads behind the change: the transfer manager
/// doesn't read the later parts before the first `UploadPart` starts. It also keeps the mock
/// server below the macOS loopback buffer limits.
fn client(
    t: &TmTestClient,
    operation: Operation,
    path: &Path,
    change: Change,
) -> (aws_s3_transfer::Client, OperationRecorder) {
    let recorder = OperationRecorder::default();
    let interceptor = ChangeSourceOnce {
        operation,
        path: path.to_owned(),
        change,
        fired: AtomicBool::new(false),
    };
    let client = t.client_with(ClientOptions {
        part_size: Some(PART_SIZE),
        multipart_threshold: Some(MULTIPART_THRESHOLD),
        concurrency: Some(1),
        recorder: Some(recorder.clone()),
        interceptor: Some(SharedInterceptor::new(interceptor)),
        ..Default::default()
    });
    (client, recorder)
}

/// Uploads `path` under [`KEY`] and returns the error `join` reports.
async fn upload_expecting_failure(
    t: &TmTestClient,
    client: &aws_s3_transfer::Client,
    path: &Path,
    change: Change,
) -> aws_s3_transfer::error::Error {
    client
        .upload()
        .bucket(t.bucket())
        .key(t.key(KEY))
        .body(InputStream::from_path(path).expect("open upload source"))
        .initiate()
        .expect("initiate upload")
        .join()
        .await
        .expect_err(&format!(
            "an upload whose source changed ({change:?}) must fail"
        ))
}

/// Panics unless `error` is an `IOError` whose message names `path` and whose source chain names
/// the change.
fn assert_source_changed(error: &aws_s3_transfer::error::Error, path: &Path, change: Change) {
    assert!(
        error.to_string().contains(&path.display().to_string()),
        "{change:?}: the error does not name the file: {error}"
    );
    assert_eq!(
        error.kind(),
        &ErrorKind::IOError,
        "{change:?}: {}",
        describe_error(error)
    );
    let chain: Vec<String> =
        std::iter::successors(Some(error as &dyn std::error::Error), |e| e.source())
            .map(ToString::to_string)
            .collect();
    let chain = chain.join(": ");
    assert!(
        chain.contains("changed after the upload recorded its size"),
        "{change:?}: {chain}"
    );
}

/// A single PUT from a file that grows, shrinks or is rewritten after the transfer manager
/// opened it fails with `IOError` after one attempt, and nothing is stored.
async fn single_put_fails_when_the_source_changes(target: Target) {
    let t = target.connect().await;
    for change in Change::ALL {
        let source = tempfile::NamedTempFile::new().expect("create upload source");
        write_object_file(source.path(), 0x5543_0001, SINGLE_PUT_LEN);
        let (client, recorder) = client(&t, Operation::PutObject, source.path(), change);

        let error = upload_expecting_failure(&t, &client, source.path(), change).await;

        assert_source_changed(&error, source.path(), change);
        assert_eq!(
            recorder.count("PutObject"),
            1,
            "{change:?}: PutObject attempts"
        );
        assert_nothing_stored(&t, KEY).await;
    }
    t.shutdown().await;
}

/// A multipart upload from a file that grows, shrinks or is rewritten after its first part was
/// read fails with `IOError`, sends no `CompleteMultipartUpload`, aborts the upload once, and
/// stores nothing.
async fn multipart_fails_when_the_source_changes(target: Target) {
    let t = target.connect().await;
    for change in Change::ALL {
        let source = tempfile::NamedTempFile::new().expect("create upload source");
        write_object_file(source.path(), 0x5543_0002, MULTIPART_LEN);
        let (client, recorder) = client(&t, Operation::UploadPart, source.path(), change);

        let error = upload_expecting_failure(&t, &client, source.path(), change).await;

        assert_source_changed(&error, source.path(), change);
        let parts = MULTIPART_LEN / PART_SIZE;
        assert!(
            (recorder.count("UploadPart") as u64) < parts,
            "{change:?}: every part was sent"
        );
        assert_eq!(recorder.count("CompleteMultipartUpload"), 0, "{change:?}");
        assert_eq!(recorder.count("AbortMultipartUpload"), 1, "{change:?}");
        assert_nothing_stored(&t, KEY).await;
    }
    t.shutdown().await;
}

/// A multipart upload from a file that grows or shrinks after the `InputStream` was built, and
/// before the transfer manager opened it, fails with `IOError` and aborts the upload. The length
/// was taken from the file's size, so it no longer matches. A same-size rewrite at this point
/// doesn't fail: the upload reads the file as it is when opened.
async fn multipart_fails_when_the_source_size_changes_before_the_upload_opens_it(target: Target) {
    let t = target.connect().await;
    for change in [Change::Grow, Change::Shrink] {
        let source = tempfile::NamedTempFile::new().expect("create upload source");
        write_object_file(source.path(), 0x5543_0003, MULTIPART_LEN);
        // The file is opened after CreateMultipartUpload returns.
        let (client, recorder) =
            client(&t, Operation::CreateMultipartUpload, source.path(), change);

        let error = upload_expecting_failure(&t, &client, source.path(), change).await;

        assert_source_changed(&error, source.path(), change);
        assert_eq!(recorder.count("UploadPart"), 0, "{change:?}");
        assert_eq!(recorder.count("AbortMultipartUpload"), 1, "{change:?}");
        assert_nothing_stored(&t, KEY).await;
    }
    t.shutdown().await;
}

/// A multipart upload from a file that grows, shrinks or is rewritten after its last part was read
/// sends every part, then fails with `IOError` before `CompleteMultipartUpload`, aborts the upload,
/// and stores nothing. Only the check before completion sees this change.
async fn multipart_fails_when_the_source_changes_after_the_last_part_is_read(target: Target) {
    let t = target.connect().await;
    let parts = MULTIPART_LEN / PART_SIZE;
    for change in Change::ALL {
        let source = tempfile::NamedTempFile::new().expect("create upload source");
        write_object_file(source.path(), 0x5543_0004, MULTIPART_LEN);
        // With one request at a time, the last part is read before its UploadPart starts.
        let last_part = Operation::UploadPartNumber(parts as i32);
        let (client, recorder) = client(&t, last_part, source.path(), change);

        let error = upload_expecting_failure(&t, &client, source.path(), change).await;

        assert_source_changed(&error, source.path(), change);
        assert_eq!(
            recorder.count("UploadPart") as u64,
            parts,
            "{change:?}: every part is sent"
        );
        assert_eq!(recorder.count("CompleteMultipartUpload"), 0, "{change:?}");
        assert_eq!(recorder.count("AbortMultipartUpload"), 1, "{change:?}");
        assert_nothing_stored(&t, KEY).await;
    }
    t.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn single_put_fails_when_the_source_changes_mock_gp() {
    single_put_fails_when_the_source_changes(Target::mock_gp()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multipart_fails_when_the_source_changes_mock_gp() {
    multipart_fails_when_the_source_changes(Target::mock_gp()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multipart_fails_when_the_source_size_changes_before_the_upload_opens_it_mock_gp() {
    multipart_fails_when_the_source_size_changes_before_the_upload_opens_it(Target::mock_gp())
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multipart_fails_when_the_source_changes_after_the_last_part_is_read_mock_gp() {
    multipart_fails_when_the_source_changes_after_the_last_part_is_read(Target::mock_gp()).await;
}
