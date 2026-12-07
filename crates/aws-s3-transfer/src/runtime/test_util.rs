/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! Runtime test support: future polling without an async runtime, managed
//! shutdown, and sleeps for the transfer manager's timers.

use std::{
    future::Future,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    thread,
};

struct ThreadWake(thread::Thread);

impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

pub(crate) fn block_on<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(ThreadWake(thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => thread::park(),
        }
    }
}

/// Requests shutdown through the runtime adapter and joins owned threads.
///
/// Caller-owned Tokio runtimes remain the test fixture's responsibility.
pub(crate) async fn shutdown(handle: &crate::client::Handle) {
    let completion = handle.runtime.shutdown_completion();
    handle.runtime.shutdown();
    if let Some(completion) = completion {
        tokio::time::timeout(std::time::Duration::from_secs(5), completion.wait())
            .await
            .expect("managed threads did not finish test teardown")
            .expect("managed thread shutdown failed");
    }
}

/// The sleep a runtime receives when configuration sets none.
pub(crate) fn tokio_sleep() -> aws_sdk_s3::config::SharedAsyncSleep {
    super::default_sleep()
}

/// A sleep that completes at once and records every requested duration.
#[derive(Debug, Clone, Default)]
pub(crate) struct RecordingSleep {
    requested: Arc<std::sync::Mutex<Vec<std::time::Duration>>>,
}

impl RecordingSleep {
    /// Durations requested so far, in request order.
    pub(crate) fn requested(&self) -> Vec<std::time::Duration> {
        self.requested.lock().unwrap().clone()
    }

    /// This sleep as the shared form the transfer manager's timers take.
    pub(crate) fn as_shared_sleep(&self) -> aws_sdk_s3::config::SharedAsyncSleep {
        aws_sdk_s3::config::SharedAsyncSleep::new(self.clone())
    }
}

impl aws_sdk_s3::config::AsyncSleep for RecordingSleep {
    fn sleep(&self, duration: std::time::Duration) -> aws_sdk_s3::config::Sleep {
        self.requested.lock().unwrap().push(duration);
        aws_sdk_s3::config::Sleep::new(std::future::ready(()))
    }
}
