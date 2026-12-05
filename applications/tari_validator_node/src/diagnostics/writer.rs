//   Copyright 2026 The Tari Project
//   SPDX-License-Identifier: BSD-3-Clause

use std::time::Duration;

use log::*;
use tari_ootle_common_types::diagnostics::DiagnosticEvent;
use tari_ootle_storage::{DiagnosticEventStore, DiagnosticRetention};
use tari_shutdown::ShutdownSignal;
use tokio::{sync::mpsc, task::JoinHandle, time};

use crate::{
    config::DiagnosticsConfig,
    diagnostics::handle::{DiagnosticsHandle, DroppedCounter},
};

const LOG_TARGET: &str = "tari::validator_node::diagnostics";

/// Bounds the backlog of events waiting to be written. Emitters never block on a full channel, so
/// this only decides how large a burst is absorbed before events start being dropped.
const CHANNEL_CAPACITY: usize = 1024;
/// Events are batched into one write transaction up to this many at a time.
const MAX_BATCH: usize = 64;
const FLUSH_INTERVAL: Duration = Duration::from_millis(200);

/// Starts the background writer. Returns a handle for emitters and the task's join handle; when
/// diagnostics are disabled the handle discards everything and no task is spawned.
pub fn spawn<TStore>(
    store: TStore,
    config: &DiagnosticsConfig,
    shutdown: ShutdownSignal,
) -> (DiagnosticsHandle, Option<JoinHandle<Result<(), anyhow::Error>>>)
where
    TStore: DiagnosticEventStore + Send + Sync + 'static,
{
    if !config.enabled {
        info!(target: LOG_TARGET, "Diagnostic event log is disabled");
        return (DiagnosticsHandle::disabled(), None);
    }

    let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
    let handle = DiagnosticsHandle::new(tx, config.min_level);
    let writer = Writer {
        store,
        rx,
        dropped: handle.dropped_counter(),
        retention: config.retention(),
    };

    let join_handle = tokio::spawn(async move {
        writer.run(shutdown).await;
        Ok(())
    });

    (handle, Some(join_handle))
}

struct Writer<TStore> {
    store: TStore,
    rx: mpsc::Receiver<DiagnosticEvent>,
    dropped: DroppedCounter,
    retention: DiagnosticRetention,
}

impl<TStore: DiagnosticEventStore> Writer<TStore> {
    async fn run(mut self, mut shutdown: ShutdownSignal) {
        info!(
            target: LOG_TARGET,
            "📓 Diagnostic event log started (keeping up to {} events for up to {}s)",
            self.retention.max_events,
            self.retention.max_age.as_secs()
        );

        let mut interval = time::interval(FLUSH_INTERVAL);
        interval.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
        let mut batch = Vec::with_capacity(MAX_BATCH);

        loop {
            let recv_limit = MAX_BATCH.saturating_sub(batch.len()).max(1);
            tokio::select! {
                biased;
                _ = shutdown.wait() => {
                    // Drain whatever is already queued: the last events before a shutdown are
                    // usually the interesting ones.
                    while let Ok(event) = self.rx.try_recv() {
                        batch.push(event);
                    }
                    self.flush(&mut batch);
                    break;
                },
                received = self.rx.recv_many(&mut batch, recv_limit) => {
                    if received == 0 {
                        self.flush(&mut batch);
                        break;
                    }
                    if batch.len() >= MAX_BATCH {
                        self.flush(&mut batch);
                    }
                },
                _ = interval.tick() => {
                    self.flush(&mut batch);
                },
            }
        }

        info!(target: LOG_TARGET, "💤 Diagnostic event log stopped");
    }

    fn flush(&self, batch: &mut Vec<DiagnosticEvent>) {
        let mut attempted_append = false;

        // Flush full `MAX_BATCH` chunks first so that `batch` has strictly fewer than `MAX_BATCH`
        // entries left before any synthetic `diagnostics.dropped` summary event is appended.
        while batch.len() >= MAX_BATCH {
            attempted_append = true;
            if let Err(err) = self.store.diagnostic_events_append(&batch[..MAX_BATCH]) {
                warn!(target: LOG_TARGET, "Failed to write {MAX_BATCH} diagnostic event(s): {err}");
            }
            batch.drain(..MAX_BATCH);
        }

        let dropped = self.dropped.take();
        if dropped > 0 {
            batch.push(
                DiagnosticEvent::warn(
                    "diagnostics.dropped",
                    format!("{dropped} diagnostic event(s) were dropped because the writer fell behind"),
                )
                .with_field("count", dropped),
            );
        }

        if !batch.is_empty() {
            attempted_append = true;
            if let Err(err) = self.store.diagnostic_events_append(batch) {
                // Losing diagnostics must never take the node down, and re-emitting the failure as an
                // event would just fail the same way. Restore `dropped` so the next successful flush
                // still reports the lost events.
                self.dropped.restore(dropped);
                warn!(target: LOG_TARGET, "Failed to write {} diagnostic event(s): {err}", batch.len());
            }
            batch.clear();
        }

        if !attempted_append {
            return;
        }

        match self.store.diagnostic_events_prune(self.retention) {
            Ok(stats) if stats.total() > 0 => {
                debug!(
                    target: LOG_TARGET,
                    "Pruned {} diagnostic event(s) ({} over the count bound, {} expired)",
                    stats.total(),
                    stats.deleted_by_count,
                    stats.deleted_by_age
                );
            },
            Ok(_) => {},
            Err(err) => warn!(target: LOG_TARGET, "Failed to prune diagnostic events: {err}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        Mutex,
        atomic::{AtomicBool, Ordering},
    };

    use tari_ootle_common_types::diagnostics::{DiagnosticEventFilter, DiagnosticEventRecord};
    use tari_ootle_storage::{DiagnosticEventPage, DiagnosticPruneStats, StorageError};
    use tari_shutdown::Shutdown;

    use super::*;

    #[derive(Clone, Default)]
    struct RecordingStore {
        batches: Arc<Mutex<Vec<Vec<DiagnosticEvent>>>>,
        fail_writes: Arc<AtomicBool>,
    }

    impl RecordingStore {
        fn all_events(&self) -> Vec<DiagnosticEvent> {
            self.batches.lock().unwrap().iter().flatten().cloned().collect()
        }

        fn batch_sizes(&self) -> Vec<usize> {
            self.batches.lock().unwrap().iter().map(Vec::len).collect()
        }
    }

    impl DiagnosticEventStore for RecordingStore {
        fn diagnostic_events_append(&self, events: &[DiagnosticEvent]) -> Result<Option<u64>, StorageError> {
            if self.fail_writes.load(Ordering::SeqCst) {
                return Err(StorageError::General {
                    details: "injected write failure".to_string(),
                });
            }
            self.batches.lock().unwrap().push(events.to_vec());
            Ok(Some(1))
        }

        fn diagnostic_events_query(&self, _: &DiagnosticEventPage) -> Result<Vec<DiagnosticEventRecord>, StorageError> {
            Ok(vec![])
        }

        fn diagnostic_events_clear(&self, _: &DiagnosticEventFilter) -> Result<usize, StorageError> {
            Ok(0)
        }

        fn diagnostic_events_prune(&self, _: DiagnosticRetention) -> Result<DiagnosticPruneStats, StorageError> {
            Ok(DiagnosticPruneStats::default())
        }

        fn diagnostic_events_bounds(&self) -> Result<Option<(u64, u64)>, StorageError> {
            Ok(None)
        }
    }

    #[tokio::test]
    async fn writer_stops_and_flushes_when_all_handles_are_dropped() {
        let store = RecordingStore::default();
        let shutdown = Shutdown::new();
        let (handle, join_handle) = spawn(store.clone(), &DiagnosticsConfig::default(), shutdown.to_signal());
        let join_handle = join_handle.expect("writer task must spawn when enabled");

        handle.emit(DiagnosticEvent::info("test.event", "hello"));
        drop(handle);

        tokio::time::timeout(Duration::from_millis(250), join_handle)
            .await
            .expect("writer task hung after all DiagnosticsHandles were dropped")
            .unwrap()
            .unwrap();

        let events = store.all_events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].topic, "test.event");
    }

    #[tokio::test]
    async fn writer_bounds_store_appends_to_max_batch_across_partial_reads() {
        let store = RecordingStore::default();
        let shutdown = Shutdown::new();
        let (handle, join_handle) = spawn(store.clone(), &DiagnosticsConfig::default(), shutdown.to_signal());
        let join_handle = join_handle.expect("writer task must spawn when enabled");

        // Let the writer consume the initial immediate tick and park on `recv_many`.
        tokio::task::yield_now().await;

        for i in 0..50 {
            handle.emit(DiagnosticEvent::info("test.partial", format!("first-{i}")));
        }
        tokio::task::yield_now().await;
        assert!(store.batch_sizes().is_empty(), "50 < MAX_BATCH should stay buffered");

        for i in 0..50 {
            handle.emit(DiagnosticEvent::info("test.partial", format!("second-{i}")));
        }
        tokio::task::yield_now().await;

        shutdown.trigger();
        join_handle.await.unwrap().unwrap();

        let sizes = store.batch_sizes();
        assert_eq!(store.all_events().len(), 100);
        assert!(
            sizes.iter().all(|&len| len <= MAX_BATCH),
            "expected every append batch <= {MAX_BATCH}, got {sizes:?}"
        );
    }

    #[tokio::test]
    async fn writer_bounds_store_appends_to_max_batch_on_shutdown_drain() {
        let store = RecordingStore::default();
        let shutdown = Shutdown::new();
        let (handle, join_handle) = spawn(store.clone(), &DiagnosticsConfig::default(), shutdown.to_signal());
        let join_handle = join_handle.expect("writer task must spawn when enabled");

        for i in 0..(MAX_BATCH * 3 + 7) {
            handle.emit(DiagnosticEvent::info("test.shutdown", format!("ev-{i}")));
        }
        shutdown.trigger();
        join_handle.await.unwrap().unwrap();

        let sizes = store.batch_sizes();
        assert_eq!(store.all_events().len(), MAX_BATCH * 3 + 7);
        assert!(
            sizes.iter().all(|&len| len <= MAX_BATCH),
            "expected every shutdown drain append <= {MAX_BATCH}, got {sizes:?}"
        );
    }

    #[tokio::test]
    async fn writer_retains_dropped_event_count_across_transient_append_failure() {
        let store = RecordingStore {
            batches: Arc::new(Mutex::new(Vec::new())),
            fail_writes: Arc::new(AtomicBool::new(true)),
        };
        let shutdown = Shutdown::new();
        let (handle, join_handle) = spawn(store.clone(), &DiagnosticsConfig::default(), shutdown.to_signal());
        let join_handle = join_handle.expect("writer task must spawn when enabled");

        // Overflow the bounded channel before the writer runs so 5 events are dropped.
        for i in 0..(CHANNEL_CAPACITY + 5) {
            handle.emit(DiagnosticEvent::info("test.flood", format!("ev-{i}")));
        }

        // Let the writer drain all queued batches while `fail_writes == true`.
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }

        // Re-enable store writes, emit one trigger event, and shut down cleanly.
        store.fail_writes.store(false, Ordering::SeqCst);
        handle.emit(DiagnosticEvent::info("test.recovered", "after transient failure"));
        shutdown.trigger();
        join_handle.await.unwrap().unwrap();

        let dropped_events: Vec<_> = store
            .all_events()
            .into_iter()
            .filter(|ev| ev.topic == "diagnostics.dropped")
            .collect();
        assert_eq!(
            dropped_events.len(),
            1,
            "transient write failure must not lose the dropped-event counter"
        );
        assert_eq!(dropped_events[0].fields.get("count").map(String::as_str), Some("5"));
    }
}
