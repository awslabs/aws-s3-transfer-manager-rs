/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! A file that is shorter than its sized length when it is read fails the
//! upload, and no request body carries bytes that are not the file's.

use std::sync::{Arc, Mutex};

use aws_s3_transfer::config::{MemoryBudgetConfig, MemoryConfig, PartSize, RuntimeConfig};
use aws_s3_transfer::io::InputStream;
use aws_s3_transfer::memory::BufferPool;
use aws_s3_transfer::types::ByteSize;
use aws_sdk_s3::config::{Credentials, SharedCredentialsProvider};
use aws_smithy_runtime_api::client::http::{
    http_client_fn, HttpConnector, HttpConnectorFuture, SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
use aws_smithy_runtime_api::client::result::ConnectorError;
use aws_smithy_types::body::SdkBody;
use aws_smithy_types::byte_stream::ByteStream;
use aws_smithy_types::retry::RetryConfig;

/// Fills every file the first upload sends. No byte of the second file
/// matches it.
const MARKER: &[u8] = b"SECRET!!";

/// One request as the in-process S3 received it.
#[derive(Debug)]
struct Recorded {
    method: String,
    uri: String,
    /// Whether the body uses `aws-chunked` content encoding.
    aws_chunked: bool,
    /// The body bytes received before the body ended or failed.
    body: Vec<u8>,
    /// Whether the body stream failed before its end.
    body_failed: bool,
}

/// In-process S3 that drains and records every request body. A request whose
/// body fails gets a connector error; every other request succeeds.
#[derive(Debug, Clone, Default)]
struct RecordingS3 {
    requests: Arc<Mutex<Vec<Recorded>>>,
}

impl RecordingS3 {
    fn take(&self) -> Vec<Recorded> {
        std::mem::take(&mut *self.requests.lock().unwrap())
    }
}

impl HttpConnector for RecordingS3 {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let method = request.method().to_owned();
        let uri = request.uri().to_owned();
        let aws_chunked = request
            .headers()
            .get("content-encoding")
            .is_some_and(|encoding| encoding.contains("aws-chunked"));
        let requests = self.requests.clone();
        let mut body = ByteStream::new(request.into_body());
        HttpConnectorFuture::new(async move {
            let mut received = Vec::new();
            let mut body_failed = false;
            while let Some(frame) = body.next().await {
                match frame {
                    Ok(bytes) => received.extend_from_slice(&bytes),
                    Err(_) => {
                        body_failed = true;
                        break;
                    }
                }
            }
            requests.lock().unwrap().push(Recorded {
                method: method.clone(),
                uri: uri.clone(),
                aws_chunked,
                body: received,
                body_failed,
            });
            if body_failed {
                return Err(ConnectorError::other("request body failed".into(), None));
            }
            let (status, body) = match method.as_str() {
                "POST" if !uri.contains("uploadId") => (
                    200,
                    "<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>key</Key>\
                     <UploadId>upload-id</UploadId></InitiateMultipartUploadResult>",
                ),
                "POST" => (
                    200,
                    "<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>key</Key>\
                     <ETag>\"etag\"</ETag></CompleteMultipartUploadResult>",
                ),
                "DELETE" => (204, ""),
                _ => (200, ""),
            };
            let mut response = HttpResponse::new(status.try_into().unwrap(), SdkBody::from(body));
            response.headers_mut().insert("ETag", "\"etag\"");
            Ok(response)
        })
    }
}

/// Builds a client on `runtime` with 5 MiB parts and threshold, a 64 MiB pool,
/// and SDK retries disabled, that sends every request to `s3`.
fn client(s3: &RecordingS3, runtime: RuntimeConfig) -> aws_s3_transfer::Client {
    let connector = SharedHttpConnector::new(s3.clone());
    let sdk_config = aws_types::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::from_static("us-west-2"))
        .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
        .http_client(http_client_fn(move |_, _| connector.clone()))
        .retry_config(RetryConfig::disabled())
        .build();
    let pool = BufferPool::builder()
        .memory_budget(MemoryBudgetConfig::Limit(ByteSize::mib(64)))
        .build()
        .unwrap();
    aws_s3_transfer::Client::new(
        aws_s3_transfer::Config::builder()
            .s3_config(&sdk_config)
            .runtime_config(runtime)
            .memory(MemoryConfig::Explicit(pool))
            .part_size(PartSize::Target(ByteSize::mib(5)))
            .multipart_threshold(PartSize::Target(ByteSize::mib(5)))
            .build()
            .unwrap(),
    )
}

fn contains_marker(body: &[u8]) -> bool {
    body.windows(MARKER.len()).any(|window| window == MARKER)
}

/// The payload bytes of `request`, with `aws-chunked` framing removed. A body
/// that ends inside a chunk yields the bytes received of that chunk.
fn payload(request: &Recorded) -> Vec<u8> {
    if !request.aws_chunked {
        return request.body.clone();
    }
    let mut payload = Vec::new();
    let mut rest = &request.body[..];
    while let Some(line_end) = rest.windows(2).position(|w| w == b"\r\n") {
        let size = std::str::from_utf8(&rest[..line_end]).unwrap();
        let size = usize::from_str_radix(size.split(';').next().unwrap(), 16).unwrap();
        if size == 0 {
            break;
        }
        rest = &rest[line_end + 2..];
        let chunk = &rest[..size.min(rest.len())];
        payload.extend_from_slice(chunk);
        rest = &rest[(chunk.len() + 2).min(rest.len())..];
    }
    payload
}

/// Uploads a file of `len` bytes filled with [`MARKER`], which leaves the
/// marker in the pool's returned storage. Then sizes a second file of `len`
/// bytes, truncates it to `shrunk_to` bytes, and uploads it.
///
/// The second upload fails, and none of its request bodies contains the
/// marker or a byte other than the file's.
async fn assert_shrunk_file_upload_sends_only_file_bytes(
    runtime: RuntimeConfig,
    len: usize,
    shrunk_to: u64,
) {
    let s3 = RecordingS3::default();
    let tm = client(&s3, runtime);
    let dir = tempfile::tempdir().unwrap();

    let first = dir.path().join("first");
    std::fs::write(&first, MARKER.repeat(len / MARKER.len())).unwrap();
    tm.upload()
        .bucket("bucket")
        .key("first")
        .body(InputStream::from_path(&first).unwrap())
        .initiate()
        .unwrap()
        .join()
        .await
        .expect("the first upload succeeds");
    let first_requests = s3.take();
    assert!(
        first_requests.iter().any(|r| contains_marker(&r.body)),
        "the first upload sent the marker"
    );

    let second = dir.path().join("second");
    std::fs::write(&second, vec![b'v'; len]).unwrap();
    let body = InputStream::from_path(&second).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&second)
        .unwrap()
        .set_len(shrunk_to)
        .unwrap();
    let result = tm
        .upload()
        .bucket("bucket")
        .key("second")
        .body(body)
        .initiate()
        .unwrap()
        .join()
        .await;
    let requests = s3.take();

    let summary: Vec<_> = requests
        .iter()
        .map(|r| (r.method.as_str(), r.body.len(), r.body_failed))
        .collect();
    for request in &requests {
        assert!(
            !contains_marker(&request.body),
            "{} {} sent the first file's bytes; requests: {summary:?}",
            request.method,
            request.uri
        );
    }
    for request in requests.iter().filter(|r| r.method == "PUT") {
        let payload = payload(request);
        let foreign = payload.iter().position(|&byte| byte != b'v');
        assert!(
            foreign.is_none(),
            "{} {} sent a byte that is not the second file's at payload offset {foreign:?} \
             ({} of {} payload bytes are zero); requests: {summary:?}",
            request.method,
            request.uri,
            payload.iter().filter(|&&byte| byte == 0).count(),
            payload.len(),
        );
    }
    let error = result.expect_err("the upload of a shrunk file fails");
    assert!(
        !requests
            .iter()
            .any(|r| r.method == "POST" && r.uri.contains("uploadId")),
        "CompleteMultipartUpload was sent; error: {error:?}; requests: {summary:?}"
    );
}

#[tokio::test]
async fn shrunk_file_put_object_sends_only_file_bytes_on_managed_runtime() {
    assert_shrunk_file_upload_sends_only_file_bytes(RuntimeConfig::default(), 64 * 1024, 10).await;
}

#[tokio::test]
async fn shrunk_file_put_object_sends_only_file_bytes_on_tokio_runtime() {
    assert_shrunk_file_upload_sends_only_file_bytes(
        RuntimeConfig::multi_thread_tokio(),
        64 * 1024,
        10,
    )
    .await;
}

#[tokio::test]
async fn shrunk_file_multipart_upload_sends_only_file_bytes_on_managed_runtime() {
    assert_shrunk_file_upload_sends_only_file_bytes(
        RuntimeConfig::default(),
        ByteSize::mib(12).as_usize(),
        ByteSize::mib(7).as_u64(),
    )
    .await;
}

#[tokio::test]
async fn shrunk_file_multipart_upload_sends_only_file_bytes_on_tokio_runtime() {
    assert_shrunk_file_upload_sends_only_file_bytes(
        RuntimeConfig::multi_thread_tokio(),
        ByteSize::mib(12).as_usize(),
        ByteSize::mib(7).as_u64(),
    )
    .await;
}
