/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! Multi-producer, single-consumer submission queue with opportunistic batching.
//!
//! Multiple producers push items concurrently into a fixed-capacity backing array.
//! The last producer to complete a submission becomes the consumer and receives a
//! [`SubmissionGuard`] with contiguous access to the batch.
//!
//! Producers follow the [`enter`](SubmissionQueue::enter) / [`push`](Submission::push) /
//! [`submit`](Submission::submit) protocol. A `Mutex` + `Condvar` pair protects
//! submission state (a pending count and a flushing flag); the critical section
//! only increments or decrements integers. Slot claiming and writing is lock-free
//! (atomic `fetch_add` on the tail index).
//!
//! ```text
//!  Producer threads                            Consumer (last out)
//!  ┌──────────┐ ┌──────────┐ ┌──────────┐
//!  │ enter()  │ │ enter()  │ │ enter()  │
//!  │ push(w1) │ │ push(w2) │ │ push(w3) │
//!  │ submit() │ │ submit() │ │ submit() │──→ SubmissionGuard
//!  │ = None   │ │ = None   │ │ = Some   │    ┌─────────────────┐
//!  └──────────┘ └──────────┘ └──────────┘    │ [w1, w2, w3]    │
//!                                            │ as_slice()      │
//!                                            │ as_mut_slice()  │
//!                                            │ drain() → iter  │
//!                                            └─────────────────┘
//!
//!  ┌─────────────────────────────────────────────────────────┐
//!  │ Backing array (fixed capacity, reused across rounds)    │
//!  │ ┌────┬────┬────┬────┬────┬────┬────┬────┐               │
//!  │ │ w1 │ w2 │ w3 │    │    │    │    │    │               │
//!  │ └────┴────┴────┴────┴────┴────┴────┴────┘               │
//!  │   ▲                  ▲                                  │
//!  │   0              tail (atomic)                          │
//!  └─────────────────────────────────────────────────────────┘
//! ```

use std::mem::MaybeUninit;

use crossbeam_utils::CachePadded;

use super::cell::UnsafeCell;
use super::sync::atomic::{AtomicUsize, Ordering};
use super::sync::{Condvar, Mutex};

/// Multi-producer submission queue backed by a fixed-capacity array.
///
/// Producers call [`enter`](Self::enter) to join a round, [`push`](Submission::push)
/// to write items into the backing array, and [`submit`](Submission::submit) to
/// complete their participation. The last producer to submit receives a
/// [`SubmissionGuard`] with access to the batch. Capacity is fixed at construction.
pub(crate) struct SubmissionQueue<T> {
    slots: Box<[UnsafeCell<MaybeUninit<T>>]>,
    tail: CachePadded<AtomicUsize>,
    state: Mutex<State>,
    not_flushing: Condvar,
    capacity: usize,
}

struct State {
    pending: usize,
    flushing: bool,
}

// Number of currently-live `Submission` handles held by this thread
// across nested `SubmissionQueue::enter` calls.
//
// The first `enter()` on a thread takes the shared-state path (grabs
// the state lock, increments `pending`, blocks on `not_flushing` if a
// flush is in progress). Subsequent re-entrant `enter()` calls on the
// same thread skip that path and participate as nested producers — they
// can still `push` items, but they don't bump `pending` and won't
// deadlock waiting for a flush that the outer frame owns.
//
// The counter is per-thread because `pending` is a global count of
// distinct producers, not a count of `Submission` handles. A single
// thread that re-enters via scheduler recursion is still one producer
// from the queue's perspective.
//
// The `loom::thread_local!` variant under `cfg(s3_tm_loom)` is per-
// loom-thread; `std::thread_local!` would be shared across all loom-
// simulated threads (they run on a single OS thread) and mis-classify
// separate loom threads as nested re-entries.
#[cfg(not(all(test, s3_tm_loom)))]
std::thread_local! {
    static SUBMISSION_DEPTH: core::cell::Cell<u32> = const { core::cell::Cell::new(0) };
}

#[cfg(all(test, s3_tm_loom))]
loom::thread_local! {
    static SUBMISSION_DEPTH: core::cell::Cell<u32> = core::cell::Cell::new(0);
}

fn incr_depth() -> u32 {
    SUBMISSION_DEPTH.with(|c| {
        let depth = c.get();
        c.set(depth + 1);
        depth
    })
}

fn decr_depth() {
    SUBMISSION_DEPTH.with(|c| c.set(c.get() - 1));
}

// Safety: producers write to distinct slots (claimed via atomic fetch_add on
// tail). The flusher has exclusive access after all producers exit. T: Send is
// required because items cross thread boundaries.
unsafe impl<T: Send> Send for SubmissionQueue<T> {}
unsafe impl<T: Send> Sync for SubmissionQueue<T> {}

/// Participation in a submission round. Provides [`push`](Self::push) access to
/// the queue and is consumed by [`submit`](Self::submit) to complete the round.
///
/// A `Submission` may be either *primary* or *nested*. The first `enter()` on
/// a thread returns a primary handle that holds one unit of the queue's global
/// `pending` count. Subsequent re-entrant `enter()` calls on the same thread
/// return nested handles — they can push items but don't affect `pending`.
///
/// If dropped without calling `submit` (e.g. due to a panic), the destructor
/// correctly accounts for both primary and nested cases.
pub(crate) struct Submission<'a, T> {
    sq: &'a SubmissionQueue<T>,
    /// True when this handle came from a re-entrant `enter()` on the same
    /// thread and does not own a unit of `pending`.
    nested: bool,
}

/// Exclusive access to items from a completed submission. Provides slice access
/// for inspection or grouping and [`drain`](Self::drain) for consuming items.
///
/// On drop, any undrained items are dropped and the queue is reset for the next
/// round, unblocking producers parked in [`enter`](SubmissionQueue::enter).
pub(crate) struct SubmissionGuard<'a, T> {
    sq: &'a SubmissionQueue<T>,
    count: usize,
    next: usize,
}

impl<T> SubmissionQueue<T> {
    /// Create a queue with the given fixed capacity.
    ///
    /// # Panics
    ///
    /// Panics if `capacity` is zero.
    pub(crate) fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "capacity must be non-zero");
        let slots: Box<[UnsafeCell<MaybeUninit<T>>]> = (0..capacity)
            .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
            .collect();
        Self {
            slots,
            tail: CachePadded::new(AtomicUsize::new(0)),
            state: Mutex::new(State {
                pending: 0,
                flushing: false,
            }),
            not_flushing: Condvar::new(),
            capacity,
        }
    }

    /// Enter a submission round.
    ///
    /// For the first call on a given thread, this blocks while a flush is in
    /// progress and then increments the global `pending` count. For re-entrant
    /// calls on the same thread, it returns a nested handle immediately
    /// without blocking or bumping `pending` — the outer primary handle
    /// already owns this thread's contribution to the round.
    pub(crate) fn enter(&self) -> Submission<'_, T> {
        let depth = incr_depth();
        if depth > 0 {
            // Re-entrant on this thread — the outer primary handle already
            // holds the pending contribution; we just participate in pushes.
            return Submission {
                sq: self,
                nested: true,
            };
        }
        let mut state = self.state.lock();
        let mut parked = false;
        while state.flushing {
            if !parked {
                tracing::trace!(
                    target: crate::telemetry::TARGET_SCHEDULING,
                    phase = "enter_blocked",
                    pending = state.pending,
                    "enter blocked on flush in progress"
                );
                parked = true;
            }
            state = self.not_flushing.wait(state);
        }
        if parked {
            tracing::trace!(
                target: crate::telemetry::TARGET_SCHEDULING,
                phase = "enter_unblocked",
                pending = state.pending,
                "enter unblocked"
            );
        }
        state.pending += 1;
        Submission {
            sq: self,
            nested: false,
        }
    }

    /// Number of items the queue can hold per round.
    #[allow(dead_code)] // TODO: runtime observability
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }
}

impl<'a, T> Submission<'a, T> {
    /// Push an item into the next available slot. Returns `Err(item)` if the
    /// queue is full.
    ///
    /// Slot claiming is lock-free — it uses an atomic `fetch_add` on the tail
    /// index.
    #[inline]
    pub(crate) fn push(&self, item: T) -> Result<(), T> {
        let idx = self.sq.tail.fetch_add(1, Ordering::Relaxed);
        if idx >= self.sq.capacity {
            self.sq.tail.fetch_sub(1, Ordering::Relaxed);
            return Err(item);
        }
        // Safety: this slot was uniquely claimed via atomic fetch_add.
        self.sq.slots[idx].with_mut(|ptr| unsafe { (*ptr).write(item) });
        Ok(())
    }

    /// Complete the submission.
    ///
    /// For a primary handle, decrements `pending`. If this was the last
    /// primary out, transitions the queue into the flushing phase and returns
    /// a [`SubmissionGuard`] granting exclusive access to the batch.
    ///
    /// For a nested handle, returns `None` immediately — the outer primary
    /// will perform the flush. Items pushed via the nested handle remain in
    /// the queue and are included in that flush.
    pub(crate) fn submit(self) -> Option<SubmissionGuard<'a, T>> {
        decr_depth();
        if self.nested {
            std::mem::forget(self);
            return None;
        }
        let sq = self.sq;
        std::mem::forget(self);
        let mut state = sq.state.lock();
        state.pending -= 1;
        if state.pending == 0 {
            state.flushing = true;
            drop(state);
            let count = sq.tail.swap(0, Ordering::Relaxed).min(sq.capacity);
            tracing::trace!(
                target: crate::telemetry::TARGET_SCHEDULING,
                phase = "flush_start",
                count,
                "submission flush starting",
            );
            Some(SubmissionGuard { sq, count, next: 0 })
        } else {
            // Deliberately not logging the no-flush path: it fires on every
            // submit under concurrent producers and drowns useful events.
            // The absence of `flush_start` over time is the diagnostic
            // signal (stuck flushing => no flush_start; stuck pending =>
            // flush_start fires but with unexpected `count` or never).
            None
        }
    }
}

impl<T> Drop for Submission<'_, T> {
    fn drop(&mut self) {
        decr_depth();
        if self.nested {
            // A nested handle owns no `pending` contribution and no slot
            // ownership. Items it pushed are claimed by the outer primary.
            return;
        }
        let mut state = self.sq.state.lock();
        state.pending -= 1;
        if state.pending == 0 && !state.flushing {
            let count = self
                .sq
                .tail
                .swap(0, Ordering::Relaxed)
                .min(self.sq.capacity);
            for i in 0..count {
                // Safety: slots 0..count were filled by producers and no
                // SubmissionGuard exists, so we have exclusive access.
                self.sq.slots[i].with_mut(|ptr| unsafe { (*ptr).assume_init_drop() });
            }
        }
    }
}

impl<T> SubmissionGuard<'_, T> {
    /// Number of items in this batch.
    #[allow(dead_code)] // TODO: runtime observability
    pub(crate) fn len(&self) -> usize {
        self.count - self.next
    }

    /// Whether the batch is empty.
    #[allow(dead_code)] // TODO: runtime observability
    pub(crate) fn is_empty(&self) -> bool {
        self.next >= self.count
    }

    /// View the remaining items as a shared slice.
    ///
    /// Safety relies on flushing being true (no producers are writing) and all
    /// slots in `next..count` being initialized.
    #[allow(dead_code)] // TODO: wire into runtime dispatch
    pub(crate) fn as_slice(&self) -> &[T] {
        // Safety: flushing is true so no producers are writing. All slots in
        // next..count were initialized by producers.
        //
        // We derive the pointer from the boxed slice (a single allocation),
        // not from an individual UnsafeCell, so the provenance covers the
        // entire range. UnsafeCell<MaybeUninit<T>> is #[repr(transparent)]
        // through both layers, so the cast is layout-correct.
        unsafe {
            let base = self.sq.slots.as_ptr().add(self.next) as *const T;
            std::slice::from_raw_parts(base, self.count - self.next)
        }
    }

    /// View the remaining items as a mutable slice.
    ///
    /// Safety relies on flushing being true (no producers are writing) and all
    /// slots in `next..count` being initialized.
    #[allow(dead_code)] // TODO: wire into runtime dispatch
    pub(crate) fn as_mut_slice(&mut self) -> &mut [T] {
        // Safety: same as as_slice, plus we have exclusive &mut access.
        unsafe {
            let base = self.sq.slots.as_ptr().add(self.next) as *mut T;
            std::slice::from_raw_parts_mut(base, self.count - self.next)
        }
    }

    /// Iterate over the submitted items, consuming each one.
    pub(crate) fn drain(&mut self) -> impl Iterator<Item = T> + '_ {
        (self.next..self.count).map(|i| {
            self.next = i + 1;
            // Safety: the flusher has exclusive access — all producers have
            // exited and flushing is true, blocking new entrants.
            self.sq.slots[i].with_mut(|ptr| unsafe { (*ptr).assume_init_read() })
        })
    }
}

impl<T> Drop for SubmissionGuard<'_, T> {
    fn drop(&mut self) {
        for i in self.next..self.count {
            self.sq.slots[i].with_mut(|ptr| unsafe { (*ptr).assume_init_drop() });
        }
        let mut state = self.sq.state.lock();
        state.flushing = false;
        self.sq.not_flushing.notify_all();
        tracing::trace!(
            target: crate::telemetry::TARGET_SCHEDULING,
            phase = "flush_end",
            "submission flush complete",
        );
    }
}

impl<T> Drop for SubmissionQueue<T> {
    fn drop(&mut self) {
        let count = self.tail.load(Ordering::Relaxed).min(self.capacity);
        for i in 0..count {
            self.slots[i].with_mut(|ptr| unsafe { (*ptr).assume_init_drop() });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    #[derive(Debug, Clone)]
    struct DropCounter(Arc<AtomicUsize>);
    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    fn drop_counter() -> (DropCounter, Arc<AtomicUsize>) {
        let count = Arc::new(AtomicUsize::new(0));
        (DropCounter(Arc::clone(&count)), count)
    }

    #[test]
    fn single_producer() {
        let q = SubmissionQueue::new(8);
        let s = q.enter();
        for i in [0, 10, 20] {
            s.push(i).unwrap();
        }
        let mut guard = s.submit().expect("single producer is last out");
        let items: Vec<_> = guard.drain().collect();
        assert_eq!(items, vec![0, 10, 20]);
    }

    #[test]
    fn submit_resets_for_next_round() {
        let q = SubmissionQueue::new(8);

        let s = q.enter();
        s.push(10).unwrap();
        s.push(20).unwrap();
        let mut guard = s.submit().unwrap();
        let items: Vec<_> = guard.drain().collect();
        assert_eq!(items, vec![10, 20]);
        drop(guard);

        let s = q.enter();
        s.push(30).unwrap();
        let mut guard = s.submit().unwrap();
        let items: Vec<_> = guard.drain().collect();
        assert_eq!(items, vec![30]);
    }

    #[test]
    fn push_returns_err_when_full() {
        let q = SubmissionQueue::<i32>::new(2);
        let s = q.enter();
        s.push(1).unwrap();
        s.push(2).unwrap();
        assert_eq!(s.push(3), Err(3));
        let mut guard = s.submit().unwrap();
        let items: Vec<_> = guard.drain().collect();
        assert_eq!(items, vec![1, 2]);
    }

    #[test]
    fn empty_round() {
        let q = SubmissionQueue::<i32>::new(8);
        let s = q.enter();
        let mut guard = s.submit().unwrap();
        assert!(guard.is_empty());
        assert_eq!(guard.len(), 0);
        assert_eq!(guard.drain().count(), 0);
    }

    #[test]
    fn multi_producer_all_items_flushed() {
        let q = Arc::new(SubmissionQueue::new(64));
        let flushed = Arc::new(AtomicUsize::new(0));

        let threads: Vec<_> = (0..8)
            .map(|i| {
                let q = Arc::clone(&q);
                let flushed = Arc::clone(&flushed);
                std::thread::spawn(move || {
                    let s = q.enter();
                    s.push(i).unwrap();
                    if let Some(mut guard) = s.submit() {
                        flushed.fetch_add(guard.drain().count(), Ordering::Relaxed);
                    }
                })
            })
            .collect();

        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(flushed.load(Ordering::Relaxed), 8);
    }

    #[test]
    fn stress_multi_round() {
        const ROUNDS: usize = 1000;
        const PRODUCERS: usize = 8;

        let total = Arc::new(AtomicUsize::new(0));

        for _ in 0..ROUNDS {
            let q = Arc::new(SubmissionQueue::new(PRODUCERS * 2));
            let total = Arc::clone(&total);

            let threads: Vec<_> = (0..PRODUCERS)
                .map(|i| {
                    let q = Arc::clone(&q);
                    let total = Arc::clone(&total);
                    std::thread::spawn(move || {
                        let s = q.enter();
                        s.push(i).unwrap();
                        if let Some(mut guard) = s.submit() {
                            total.fetch_add(guard.drain().count(), Ordering::Relaxed);
                        }
                    })
                })
                .collect();

            for t in threads {
                t.join().unwrap();
            }
        }

        assert_eq!(total.load(Ordering::Relaxed), ROUNDS * PRODUCERS);
    }

    /// The threads that have emitted `enter`'s `enter_blocked` trace event,
    /// recorded by a process-wide subscriber that this function installs on
    /// first use.
    ///
    /// The subscriber is process-wide because tracing caches whether a
    /// callsite is enabled when the callsite is first hit. With a subscriber
    /// scoped to one thread, another test's thread can hit `enter_blocked`
    /// first, cache it as disabled, and the event is then never delivered.
    /// A process-wide one leaves a much narrower window: a first hit that runs
    /// while the subscriber is being installed can still cache the callsite
    /// as disabled. `enter_parks_during_flush` rebuilds the cache after
    /// installing to narrow it further.
    ///
    /// The subscriber enables only events from this file on
    /// `TARGET_SCHEDULING` and produces no output. It is the only global
    /// subscriber in the lib tests; another one would make this install, or
    /// that one, fail.
    fn parked_threads() -> &'static std::sync::Mutex<Vec<std::thread::ThreadId>> {
        struct OnParked;

        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for OnParked {
            fn enabled(
                &self,
                metadata: &tracing::Metadata<'_>,
                _: tracing_subscriber::layer::Context<'_, S>,
            ) -> bool {
                metadata.is_event()
                    && metadata.target() == crate::telemetry::TARGET_SCHEDULING
                    && metadata.file() == Some(file!())
            }

            fn on_event(
                &self,
                event: &tracing::Event<'_>,
                _: tracing_subscriber::layer::Context<'_, S>,
            ) {
                struct Phase(bool);
                impl tracing::field::Visit for Phase {
                    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                        self.0 |= field.name() == "phase" && value == "enter_blocked";
                    }
                    fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {
                    }
                }
                let mut phase = Phase(false);
                event.record(&mut phase);
                if phase.0 {
                    PARKED.lock().unwrap().push(std::thread::current().id());
                }
            }
        }

        static PARKED: std::sync::Mutex<Vec<std::thread::ThreadId>> =
            std::sync::Mutex::new(Vec::new());
        static INSTALL: std::sync::Once = std::sync::Once::new();
        INSTALL.call_once(|| {
            use tracing_subscriber::layer::SubscriberExt;
            tracing::subscriber::set_global_default(tracing_subscriber::registry().with(OnParked))
                .expect(
                    "parked_threads installs the only global tracing subscriber in the lib tests",
                );
        });
        &PARKED
    }

    /// `enter` on another thread parks during a flush and returns only after
    /// the flusher drops its guard.
    ///
    /// The flusher waits until the entrant's thread reports that it is
    /// parking. `enter` emits that report while it holds the state lock, and
    /// it then either waits, which releases the lock, or, if it does not wait,
    /// increments `pending` before releasing it. The flusher then takes the
    /// lock: `pending` is still zero only if the entrant released the lock by
    /// waiting. It then records the release and drops the guard, which takes
    /// the same lock, so the entrant observes the release once `enter`
    /// returns. An `enter` that never reports parking, or that reports and
    /// returns within the same hold of the lock, fails on any host. One that
    /// releases the lock between reporting and returning without waiting for
    /// the flush is caught only if it increments `pending` before the flusher
    /// checks it, or reads the release before the flusher records it. If no
    /// report arrives within 30 s the flusher panics, which drops the guard
    /// and fails the test with that message rather than hanging.
    ///
    /// The report can be lost, which fails a correct `enter` after 30 s: a
    /// first hit of `enter_blocked` on another thread that computes the
    /// callsite's interest before the subscriber is installed, and stores it
    /// after the rebuild below, leaves the callsite disabled. Closing that
    /// window needs a hook in `enter` itself.
    #[test]
    fn enter_parks_during_flush() {
        let parked = parked_threads();
        let entrant = std::thread::current().id();
        let q = Arc::new(SubmissionQueue::new(8));
        let flushing = Arc::new(AtomicBool::new(false));
        let returned = Arc::new(AtomicBool::new(false));
        let released = Arc::new(AtomicBool::new(false));

        let q2 = Arc::clone(&q);
        let flushing2 = Arc::clone(&flushing);
        let returned2 = Arc::clone(&returned);
        let released2 = Arc::clone(&released);
        let flusher = std::thread::spawn(move || {
            let s = q2.enter();
            s.push(1).unwrap();
            let guard = s.submit().unwrap();
            flushing2.store(true, Ordering::Release);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            while !parked.lock().unwrap().contains(&entrant) && !returned2.load(Ordering::Acquire) {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the entrant never reported parking"
                );
                std::thread::yield_now();
            }
            // Read before asserting: a failing assertion must not unwind while
            // the lock is held, or the std backend's poisoned lock aborts the
            // process when `guard` drops.
            let pending = q2.state.lock().pending;
            assert_eq!(pending, 0, "enter returned while the flush was in progress");
            released2.store(true, Ordering::Release);
            drop(guard);
        });

        while !flushing.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
        // A first hit of `enter_blocked` on another thread that finished
        // registering while the subscriber was being installed may have cached
        // the callsite as disabled; recompute it now that the subscriber is
        // installed. This cannot undo a registration still in progress.
        tracing::callsite::rebuild_interest_cache();
        let s = q.enter();
        let was_released = released.load(Ordering::Acquire);
        returned.store(true, Ordering::Release);
        if let Err(panic) = flusher.join() {
            std::panic::resume_unwind(panic);
        }
        assert!(
            was_released,
            "enter returned while the flush was in progress"
        );
        s.submit();
    }

    #[test]
    fn drop_unflushed_items() {
        let (dc, drops) = drop_counter();
        {
            let q = SubmissionQueue::new(8);
            let s = q.enter();
            s.push(dc.clone()).unwrap();
            s.push(dc.clone()).unwrap();
            s.push(dc).unwrap();
            let _guard = s.submit().unwrap();
        }
        assert_eq!(drops.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn drain_then_drop_no_double_free() {
        let (dc, drops) = drop_counter();
        {
            let q = SubmissionQueue::new(8);
            let s = q.enter();
            s.push(dc.clone()).unwrap();
            s.push(dc).unwrap();
            let mut guard = s.submit().unwrap();
            let items: Vec<_> = guard.drain().collect();
            drop(items);
            assert_eq!(drops.load(Ordering::Relaxed), 2);
            drop(guard);
        }
        assert_eq!(drops.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn submission_drop_without_submit() {
        let (dc, drops) = drop_counter();
        let q = SubmissionQueue::new(8);
        {
            let s = q.enter();
            s.push(dc.clone()).unwrap();
            // drop Submission without submit — simulates panic path
        }
        assert_eq!(drops.load(Ordering::Relaxed), 1);

        // Queue is usable for a new round.
        let s = q.enter();
        s.push(dc).unwrap();
        let mut guard = s.submit().unwrap();
        assert_eq!(guard.drain().count(), 1);
    }

    #[test]
    fn batch_slice_access() {
        let q = SubmissionQueue::new(8);
        let s = q.enter();
        s.push(10).unwrap();
        s.push(20).unwrap();
        s.push(30).unwrap();
        let mut guard = s.submit().unwrap();
        assert_eq!(guard.as_slice(), &[10, 20, 30]);
        guard.as_mut_slice().reverse();
        let items: Vec<_> = guard.drain().collect();
        assert_eq!(items, vec![30, 20, 10]);
    }

    #[test]
    fn multiple_pushes_per_producer() {
        let q = SubmissionQueue::new(8);
        let s = q.enter();
        for i in 0..5 {
            s.push(i).unwrap();
        }
        let mut guard = s.submit().unwrap();
        let items: Vec<_> = guard.drain().collect();
        assert_eq!(items, vec![0, 1, 2, 3, 4]);
    }

    #[test]
    fn concurrent_push_and_flush_interleaving() {
        let q = Arc::new(SubmissionQueue::new(64));
        let total = Arc::new(AtomicUsize::new(0));
        let flushing = Arc::new(AtomicBool::new(false));

        // Thread A: enter, push, submit, hold guard for 50ms
        let q_a = Arc::clone(&q);
        let total_a = Arc::clone(&total);
        let flushing_a = Arc::clone(&flushing);
        let a = std::thread::spawn(move || {
            let s = q_a.enter();
            s.push(1).unwrap();
            let mut guard = s.submit().unwrap();
            flushing_a.store(true, Ordering::Release);
            std::thread::sleep(std::time::Duration::from_millis(50));
            total_a.fetch_add(guard.drain().count(), Ordering::Relaxed);
            drop(guard);
        });

        // Wait for A to hold the guard
        while !flushing.load(Ordering::Acquire) {
            std::thread::yield_now();
        }

        // Threads B and C: enter (will park), push, submit
        let mut handles = vec![];
        for _ in 0..2 {
            let q = Arc::clone(&q);
            let total = Arc::clone(&total);
            handles.push(std::thread::spawn(move || {
                let s = q.enter();
                s.push(1).unwrap();
                if let Some(mut guard) = s.submit() {
                    total.fetch_add(guard.drain().count(), Ordering::Relaxed);
                }
            }));
        }

        a.join().unwrap();
        for h in handles {
            h.join().unwrap();
        }

        assert_eq!(total.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn reentrant_enter_does_not_deadlock() {
        // A single thread entering twice must not deadlock on `pending`.
        // The primary handle holds the `pending` contribution; the nested
        // handle is a no-op from the queue's perspective.
        let q: SubmissionQueue<i32> = SubmissionQueue::new(8);

        let outer = q.enter();
        outer.push(1).unwrap();

        // Nested enter on the same thread.
        let inner = q.enter();
        inner.push(2).unwrap();
        assert!(
            inner.submit().is_none(),
            "nested submit never returns a guard"
        );

        // Outer sees both items in its flush.
        let mut guard = outer.submit().expect("primary should flush");
        let items: Vec<_> = guard.drain().collect();
        assert_eq!(items.len(), 2);
        assert!(items.contains(&1));
        assert!(items.contains(&2));
    }

    #[test]
    fn reentrant_enter_does_not_bump_pending() {
        // Verify `pending` stays at 1 through re-entrant enter/submit cycles.
        let q: SubmissionQueue<i32> = SubmissionQueue::new(4);

        let outer = q.enter();
        assert_eq!(q.state.lock().pending, 1);

        let inner = q.enter();
        assert_eq!(
            q.state.lock().pending,
            1,
            "nested enter must not bump pending"
        );

        inner.submit();
        assert_eq!(
            q.state.lock().pending,
            1,
            "nested submit must not touch pending"
        );

        outer.submit();
        assert_eq!(q.state.lock().pending, 0);
    }

    #[test]
    fn nested_submission_drop_is_safe() {
        // Dropping a nested submission without calling submit must not
        // decrement pending or clean up slots.
        let q: SubmissionQueue<i32> = SubmissionQueue::new(4);
        let outer = q.enter();
        outer.push(10).unwrap();

        {
            let inner = q.enter();
            inner.push(20).unwrap();
            // inner drops here without submit
        }

        assert_eq!(
            q.state.lock().pending,
            1,
            "nested drop must not change pending"
        );

        let mut guard = outer.submit().expect("outer should flush");
        let items: Vec<_> = guard.drain().collect();
        assert_eq!(items.len(), 2, "both items should reach the flush");
    }

    #[test]
    fn cross_thread_entries_still_independent() {
        // Thread-local depth must not affect other threads. Backpressure
        // semantics for distinct threads remain as before.
        let q = Arc::new(SubmissionQueue::<i32>::new(8));

        let q2 = Arc::clone(&q);
        let outer = q.enter();
        assert_eq!(q.state.lock().pending, 1);

        let handle = std::thread::spawn(move || {
            let s = q2.enter();
            assert_eq!(
                q2.state.lock().pending,
                2,
                "different thread must bump pending"
            );
            s.push(1).unwrap();
            s.submit();
        });
        handle.join().unwrap();

        assert_eq!(q.state.lock().pending, 1);
        outer.submit();
    }

    #[test]
    fn reentrant_enter_during_push_overflow() {
        // The outer frame fills the queue; a nested enter on the same thread
        // cannot push more, mirroring the behaviour the outer would see.
        let q: SubmissionQueue<i32> = SubmissionQueue::new(2);

        let outer = q.enter();
        outer.push(1).unwrap();
        outer.push(2).unwrap();
        // Outer has filled the queue.

        let inner = q.enter();
        assert!(
            inner.push(3).is_err(),
            "queue is full, nested push should fail just like outer"
        );
        inner.submit();

        let mut guard = outer.submit().expect("outer flushes");
        let items: Vec<_> = guard.drain().collect();
        assert_eq!(items.len(), 2);
    }
}

#[cfg(all(test, s3_tm_loom))]
mod loom_tests {
    use super::super::sync::atomic::AtomicUsize as LoomAtomicUsize;
    use super::super::sync::Arc;
    use super::super::thread;
    use super::*;

    #[test]
    fn two_producers_both_flushed() {
        loom::model(|| {
            let q = Arc::new(SubmissionQueue::new(4));
            let total = Arc::new(LoomAtomicUsize::new(0));

            let q2 = Arc::clone(&q);
            let t2 = Arc::clone(&total);
            let h = thread::spawn(move || {
                let s = q2.enter();
                s.push(1).unwrap();
                if let Some(mut guard) = s.submit() {
                    t2.fetch_add(guard.drain().count(), Ordering::Relaxed);
                }
            });

            let s = q.enter();
            s.push(2).unwrap();
            if let Some(mut guard) = s.submit() {
                total.fetch_add(guard.drain().count(), Ordering::Relaxed);
            }

            h.join().unwrap();
            assert_eq!(total.load(Ordering::Relaxed), 2);
        });
    }

    #[test]
    fn enter_blocks_during_flush() {
        loom::model(|| {
            let q = Arc::new(SubmissionQueue::new(4));

            // Thread 1: enter, push, submit, drain, drop guard
            let q2 = Arc::clone(&q);
            let h = thread::spawn(move || {
                let s = q2.enter();
                s.push(10).unwrap();
                if let Some(mut guard) = s.submit() {
                    let _: Vec<_> = guard.drain().collect();
                    // guard dropped here, unblocking enter()
                }
            });

            // Thread 2: enter (may block if thread 1 holds guard), push, submit
            let s = q.enter();
            s.push(20).unwrap();
            if let Some(mut guard) = s.submit() {
                let _: Vec<_> = guard.drain().collect();
            }

            h.join().unwrap();
        });
    }

    #[test]
    fn capacity_exhaustion() {
        loom::model(|| {
            let q = Arc::new(SubmissionQueue::new(1));

            let q2 = Arc::clone(&q);
            let h = thread::spawn(move || {
                let s = q2.enter();
                let _ = s.push(1);
                if let Some(mut guard) = s.submit() {
                    let _: Vec<_> = guard.drain().collect();
                }
            });

            let s = q.enter();
            let _ = s.push(2);
            if let Some(mut guard) = s.submit() {
                let _: Vec<_> = guard.drain().collect();
            }

            h.join().unwrap();
        });
    }

    #[test]
    fn drop_without_submit() {
        loom::model(|| {
            let q = Arc::new(SubmissionQueue::new(4));

            let q2 = Arc::clone(&q);
            let h = thread::spawn(move || {
                let s = q2.enter();
                s.push(1).unwrap();
                // drop without submit — exercises the panic/cleanup path
            });

            h.join().unwrap();

            let s = q.enter();
            s.push(2).unwrap();
            let mut guard = s.submit().unwrap();
            let items: Vec<_> = guard.drain().collect();
            assert_eq!(items, vec![2]);
        });
    }

    #[test]
    fn partial_drain_then_drop() {
        loom::model(|| {
            let q = Arc::new(SubmissionQueue::new(4));
            let total = Arc::new(LoomAtomicUsize::new(0));

            let q2 = Arc::clone(&q);
            let t2 = Arc::clone(&total);
            let h = thread::spawn(move || {
                let s = q2.enter();
                s.push(10).unwrap();
                s.push(20).unwrap();
                if let Some(mut guard) = s.submit() {
                    // Drain only one item, drop guard with remainder
                    if let Some(_val) = guard.drain().next() {
                        t2.fetch_add(1, Ordering::Relaxed);
                    }
                    // guard drops here — remaining items must be dropped exactly once
                }
            });

            let s = q.enter();
            s.push(30).unwrap();
            if let Some(mut guard) = s.submit() {
                total.fetch_add(guard.drain().count(), Ordering::Relaxed);
            }

            h.join().unwrap();
            // All 3 items accounted for (drained or dropped)
            assert!(total.load(Ordering::Relaxed) >= 1);
        });
    }

    #[test]
    fn three_producers_multiple_pushes() {
        loom::model(|| {
            let q = Arc::new(SubmissionQueue::new(8));
            let total = Arc::new(LoomAtomicUsize::new(0));

            let mut handles = Vec::new();
            for _ in 0..2 {
                let q = Arc::clone(&q);
                let total = Arc::clone(&total);
                handles.push(thread::spawn(move || {
                    let s = q.enter();
                    s.push(1).unwrap();
                    s.push(2).unwrap();
                    if let Some(mut guard) = s.submit() {
                        total.fetch_add(guard.drain().count(), Ordering::Relaxed);
                    }
                }));
            }

            let s = q.enter();
            s.push(3).unwrap();
            s.push(4).unwrap();
            if let Some(mut guard) = s.submit() {
                total.fetch_add(guard.drain().count(), Ordering::Relaxed);
            }

            for h in handles {
                h.join().unwrap();
            }
            assert_eq!(total.load(Ordering::Relaxed), 6);
        });
    }
}
