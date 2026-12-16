/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! The S3 client's `sleep_impl` drives the transfer manager's own timers on
//! the default managed runtime: the retry backoff and the download hedge
//! deadline.
//!
//! Each test installs a sleep whose timers stay pending until the test releases
//! them, then shows that the transfer waits at the timer under test while it is
//! held and proceeds once it is released. With that timer on any other clock,
//! the transfer advances while the sleep holds. The SDK's own timers on these
//! paths only race work that completes, so holding them stalls no request, and
//! completing a short one at once is harmless because no response body here is
//! ever pending.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use aws_s3_transfer::config::{ConcurrencyMode, PartSize};
use aws_s3_transfer::types::ByteSize;
use aws_sdk_s3::config::{
    AsyncSleep, Credentials, SharedAsyncSleep, SharedCredentialsProvider, Sleep,
};
use aws_smithy_runtime_api::client::http::{
    http_client_fn, HttpConnector, HttpConnectorFuture, SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
use aws_smithy_runtime_api::client::result::ConnectorError;
use aws_smithy_types::body::SdkBody;
use aws_smithy_types::byte_stream::ByteStream;
use aws_smithy_types::retry::RetryConfig;
use bytes::Bytes;
use test_common::drain;
use tokio::sync::watch;

/// Real time to hold timers closed while asserting that no request is
/// reissued. It exceeds the first transient backoff ceiling (100 ms) and the
/// hedge deadline's seed floor (1 s) with margin, so a backoff or deadline on
/// any other clock reissues within it.
const CLOSED_WINDOW: Duration = Duration::from_millis(2_500);

/// Upper bound on any real-time wait for an expected event.
const EVENT_TIMEOUT: Duration = Duration::from_secs(30);

/// A sleep that holds each timer of at least `min` until the next
/// [`release`](Self::release) after it was requested, and records the
/// duration of each timer it holds. Shorter timers complete at once.
#[derive(Debug, Clone)]
struct GatedSleep {
    min: Duration,
    releases: Arc<watch::Sender<u64>>,
    held: Arc<Mutex<Vec<Duration>>>,
}

impl GatedSleep {
    fn new(min: Duration) -> Self {
        Self {
            min,
            releases: Arc::new(watch::channel(0).0),
            held: Arc::default(),
        }
    }

    /// Durations of the timers held so far, in request order.
    fn held(&self) -> Vec<Duration> {
        self.held.lock().unwrap().clone()
    }

    /// Completes every held timer. Timers requested later wait for a later
    /// release.
    fn release(&self) {
        self.releases.send_modify(|releases| *releases += 1);
    }
}

impl AsyncSleep for GatedSleep {
    fn sleep(&self, duration: Duration) -> Sleep {
        if duration < self.min {
            return Sleep::new(std::future::ready(()));
        }
        let mut releases = self.releases.subscribe();
        let requested_at = *releases.borrow_and_update();
        self.held.lock().unwrap().push(duration);
        Sleep::new(async move {
            // Err means the sender is gone; the timer then never completes.
            if releases.wait_for(|n| *n > requested_at).await.is_err() {
                std::future::pending::<()>().await;
            }
        })
    }
}

/// Waits in real time until `condition` holds, panicking after [`EVENT_TIMEOUT`].
async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    tokio::time::timeout(EVENT_TIMEOUT, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

/// Shared configuration with SDK retries disabled, so every reissue comes from
/// the transfer manager's own retry loop.
fn sdk_config(
    connector: impl HttpConnector + Clone + 'static,
    sleep: &GatedSleep,
) -> aws_types::SdkConfig {
    let connector = SharedHttpConnector::new(connector);
    aws_types::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::from_static("us-west-2"))
        .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
        .http_client(http_client_fn(move |_, _| connector.clone()))
        .retry_config(RetryConfig::disabled())
        .sleep_impl(SharedAsyncSleep::new(sleep.clone()))
        .build()
}

/// In-process S3 that fails the first PUT with a transient I/O error after
/// reading its body and accepts every later PUT.
#[derive(Debug, Clone)]
struct FirstPutFails {
    puts: Arc<AtomicUsize>,
    sleep: GatedSleep,
    /// How many timers `sleep` held when the first PUT failed: every later
    /// timer was requested after the failure.
    held_at_failure: Arc<OnceLock<usize>>,
}

impl FirstPutFails {
    fn new(sleep: &GatedSleep) -> Self {
        Self {
            puts: Arc::default(),
            sleep: sleep.clone(),
            held_at_failure: Arc::default(),
        }
    }

    /// Whether `sleep` held a timer requested after the first PUT failed.
    fn timer_held_after_failure(&self) -> bool {
        self.held_at_failure
            .get()
            .is_some_and(|&n| self.sleep.held().len() > n)
    }
}

impl HttpConnector for FirstPutFails {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let n = self.puts.fetch_add(1, Ordering::SeqCst);
        let body = request.into_body();
        let this = self.clone();
        HttpConnectorFuture::new(async move {
            ByteStream::new(body).collect().await.unwrap();
            if n == 0 {
                this.held_at_failure
                    .set(this.sleep.held().len())
                    .expect("only the first PUT fails");
                return Err(ConnectorError::io("connection reset".into()));
            }
            let mut response = HttpResponse::new(200.try_into().unwrap(), SdkBody::empty());
            response.headers_mut().insert("ETag", "\"etag\"");
            Ok(response)
        })
    }
}

/// A transient PutObject failure on the default managed runtime is reissued
/// only after the configured sleep releases the backoff: the backoff awaits
/// that sleep. With the backoff on any other clock, the second PUT is sent
/// while every timer is held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_backoff_waits_on_configured_sleep_on_managed_runtime() {
    let sleep = GatedSleep::new(Duration::ZERO);
    let s3 = FirstPutFails::new(&sleep);
    let tm = aws_s3_transfer::Client::new(
        aws_s3_transfer::Config::builder()
            .s3_config(&sdk_config(s3.clone(), &sleep))
            .build()
            .expect("valid config"),
    );

    let upload = tm
        .upload()
        .bucket("bucket")
        .key("key")
        .body(Bytes::from_static(b"payload").into())
        .initiate()
        .unwrap();
    let upload = tokio::spawn(upload.join());

    // The backoff is the first timer requested after the first PUT fails;
    // timers requested earlier, such as stalled-stream protection's check
    // interval that starts with the PUT, do not count. A retry sent first
    // ends the wait, so a backoff on another clock fails the assertion below
    // rather than this wait.
    wait_until("the backoff timer or the retry", || {
        s3.timer_held_after_failure() || s3.puts.load(Ordering::SeqCst) >= 2
    })
    .await;
    tokio::time::sleep(CLOSED_WINDOW).await;
    assert_eq!(
        s3.puts.load(Ordering::SeqCst),
        1,
        "the retry was sent before the configured sleep released the backoff"
    );

    sleep.release();
    tokio::time::timeout(EVENT_TIMEOUT, upload)
        .await
        .expect("upload completes once the backoff is released")
        .unwrap()
        .expect("upload succeeds on the retry");
    assert_eq!(s3.puts.load(Ordering::SeqCst), 2);
}

/// In-process S3 serving one object by HEAD and ranged GET. The ranged GET
/// numbered `stall_get` (0-based, in arrival order) never responds.
#[derive(Debug, Clone)]
struct StallingObject {
    data: Bytes,
    stall_get: usize,
    gets: Arc<AtomicUsize>,
}

impl HttpConnector for StallingObject {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let len = self.data.len();
        if request.method() == "HEAD" {
            let mut response = HttpResponse::new(200.try_into().unwrap(), SdkBody::empty());
            response
                .headers_mut()
                .insert("Content-Length", len.to_string());
            response.headers_mut().insert("ETag", "\"etag\"");
            return HttpConnectorFuture::ready(Ok(response));
        }
        let n = self.gets.fetch_add(1, Ordering::SeqCst);
        if n == self.stall_get {
            let pending: Pin<Box<dyn Future<Output = _> + Send>> = Box::pin(std::future::pending());
            return HttpConnectorFuture::new(pending);
        }
        let range = request
            .headers()
            .get("Range")
            .expect("ranged GET")
            .strip_prefix("bytes=")
            .expect("byte range")
            .to_owned();
        let (start, end) = range.split_once('-').expect("closed range");
        let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
        let mut response = HttpResponse::new(
            206.try_into().unwrap(),
            SdkBody::from(self.data.slice(start..=end)),
        );
        let headers = response.headers_mut();
        headers.insert("Content-Length", (end - start + 1).to_string());
        headers.insert("Content-Range", format!("bytes {start}-{end}/{len}"));
        headers.insert("ETag", "\"etag\"");
        HttpConnectorFuture::ready(Ok(response))
    }
}

/// A ranged GET that never responds, once the hedge has warm latency samples,
/// is cancelled and reissued only after the configured sleep releases the
/// deadline: the hedge deadline is that sleep. With the deadline on any other
/// clock, the reissue is sent while the deadline is held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hedge_deadline_waits_on_configured_sleep_on_managed_runtime() {
    // A 12-part object fetched one part at a time: the first 10 GETs complete
    // and warm the hedge (it arms after 10 samples), and the 11th stalls with
    // the deadline armed.
    let part_size = ByteSize::mib(5);
    let parts = 12;
    let data: Bytes = (0..part_size.as_usize() * parts)
        .map(|i| (i % 251) as u8)
        .collect::<Vec<_>>()
        .into();
    let stall_get = 10;
    // Hold only timers of at least 500 ms: the deadline is at least its 1 s
    // seed floor, and the backoff before the reissue is at most the 100 ms
    // transient ceiling, so the deadline is the only timer that holds the
    // reissue. After the release, later deadlines stay held, so no further GET
    // hedges.
    let sleep = GatedSleep::new(Duration::from_millis(500));
    let s3 = StallingObject {
        data: data.clone(),
        stall_get,
        gets: Arc::default(),
    };
    let tm = aws_s3_transfer::Client::new(
        aws_s3_transfer::Config::builder()
            .s3_config(&sdk_config(s3.clone(), &sleep))
            .part_size(PartSize::Target(part_size))
            .concurrency(ConcurrencyMode::Explicit(1))
            .build()
            .expect("valid config"),
    );

    let mut download = tm
        .download()
        .bucket("bucket")
        .key("key")
        .initiate()
        .unwrap();
    let body = tokio::spawn(async move { drain(&mut download).await });

    wait_until("the stalled GET", || {
        s3.gets.load(Ordering::SeqCst) > stall_get
    })
    .await;
    tokio::time::sleep(CLOSED_WINDOW).await;
    assert_eq!(
        s3.gets.load(Ordering::SeqCst),
        stall_get + 1,
        "the hedge reissued before the configured sleep released the deadline"
    );

    sleep.release();
    let body = tokio::time::timeout(EVENT_TIMEOUT, body)
        .await
        .expect("download completes once the deadline is released")
        .unwrap()
        .expect("download succeeds after the hedge");
    assert_eq!(body, data);
    assert_eq!(s3.gets.load(Ordering::SeqCst), parts + 1);
}
