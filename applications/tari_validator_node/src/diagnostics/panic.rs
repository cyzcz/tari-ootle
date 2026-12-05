//   Copyright 2026 The Tari Project
//   SPDX-License-Identifier: BSD-3-Clause

use std::sync::{
    Arc,
    Mutex,
    PoisonError,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

use tari_ootle_common_types::diag_event;
use tari_ootle_storage::DiagnosticEventStore;

type Recorder = Box<dyn Fn(&str, &str) + Send + Sync>;

struct InstalledRecorder {
    id: u64,
    recording: AtomicBool,
    recorder: Recorder,
}

/// The installed recorder, tagged with the id of the guard that owns it.
static PANIC_RECORDER: Mutex<Option<Arc<InstalledRecorder>>> = Mutex::new(None);
static NEXT_RECORDER_ID: AtomicU64 = AtomicU64::new(0);

/// Lets the process-wide panic hook write a `node.panic` event.
///
/// The write goes straight to the store rather than through [`DiagnosticsHandle`], because by the
/// time a panic reaches the hook the writer task may already be gone.
///
/// The recorder owns `store` until the returned guard is dropped, so the guard must not outlive the
/// node: the store stays open, and its database locked, for as long as the recorder holds it. A
/// later install replaces the recorder, and dropping an earlier guard then leaves it in place.
///
/// [`DiagnosticsHandle`]: super::DiagnosticsHandle
#[must_use = "dropping the guard uninstalls the recorder"]
pub fn install_panic_recorder<TStore>(store: TStore) -> PanicRecorderGuard
where TStore: DiagnosticEventStore + Send + Sync + 'static {
    let id = NEXT_RECORDER_ID.fetch_add(1, Ordering::Relaxed);
    let recorder: Recorder = Box::new(move |location, message| {
        let event = diag_event!(error, "node.panic", "Panicked at {location}: {message}",
            location => location,
            message => message,
            thread => std::thread::current().name().unwrap_or("<unnamed>")
        );
        let _ignore = store.diagnostic_events_append(&[event]);
    });
    let installed = Arc::new(InstalledRecorder {
        id,
        recording: AtomicBool::new(false),
        recorder,
    });
    let replaced = PANIC_RECORDER
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .replace(installed);
    drop(replaced);
    PanicRecorderGuard { id }
}

/// Uninstalls the panic recorder, releasing its store, when dropped.
#[derive(Debug)]
pub struct PanicRecorderGuard {
    id: u64,
}

impl Drop for PanicRecorderGuard {
    fn drop(&mut self) {
        let removed = {
            let mut slot = PANIC_RECORDER.lock().unwrap_or_else(PoisonError::into_inner);
            if slot.as_ref().is_some_and(|installed| installed.id == self.id) {
                slot.take()
            } else {
                None
            }
        };
        // Dropped outside the lock: this is what closes the store.
        drop(removed);
    }
}

/// Records a panic, if a recorder has been installed.
///
/// Only the first panic per installed recorder is recorded: a panic raised from inside the store
/// while recording would re-enter here and could deadlock on the same lock it panicked holding.
pub fn record_panic(location: &str, message: &str) {
    let installed = {
        let Ok(slot) = PANIC_RECORDER.try_lock() else {
            return;
        };
        let Some(installed) = slot.as_ref() else {
            return;
        };
        Arc::clone(installed)
    };
    if installed.recording.swap(true, Ordering::SeqCst) {
        return;
    }
    (installed.recorder)(location, message);
}

#[cfg(test)]
mod tests {
    use tari_ootle_common_types::diagnostics::{DiagnosticEvent, DiagnosticEventFilter, DiagnosticEventRecord};
    use tari_ootle_storage::{DiagnosticEventPage, DiagnosticPruneStats, DiagnosticRetention, StorageError};

    use super::*;

    #[derive(Clone, Default)]
    struct NullStore(Arc<()>);

    impl DiagnosticEventStore for NullStore {
        fn diagnostic_events_append(&self, _: &[DiagnosticEvent]) -> Result<Option<u64>, StorageError> {
            Ok(None)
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

    // All cases share the process-wide slot, so serialize them under one lock.
    static TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn guard_releases_the_store_it_installed() {
        let _serial = TEST_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
        let first = NullStore::default();
        let first_guard = install_panic_recorder(first.clone());
        assert_eq!(Arc::strong_count(&first.0), 2);
        drop(first_guard);
        assert_eq!(Arc::strong_count(&first.0), 1);

        let older = NullStore::default();
        let newer = NullStore::default();
        let older_guard = install_panic_recorder(older.clone());
        let newer_guard = install_panic_recorder(newer.clone());
        assert_eq!(Arc::strong_count(&older.0), 1);
        drop(older_guard);
        assert_eq!(Arc::strong_count(&newer.0), 2);
        drop(newer_guard);
        assert_eq!(Arc::strong_count(&newer.0), 1);
    }

    #[derive(Clone, Default)]
    struct RecordingStore {
        events: Arc<Mutex<Vec<DiagnosticEvent>>>,
        reenter_once: Arc<AtomicBool>,
    }

    impl DiagnosticEventStore for RecordingStore {
        fn diagnostic_events_append(&self, events: &[DiagnosticEvent]) -> Result<Option<u64>, StorageError> {
            self.events.lock().unwrap().extend_from_slice(events);
            if self.reenter_once.swap(false, Ordering::SeqCst) {
                record_panic("store.rs:1", "reentrant panic inside store");
            }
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

    #[test]
    fn reinstalling_panic_recorder_records_first_panic_of_each_instance_and_suppresses_duplicates() {
        let _serial = TEST_LOCK.lock().unwrap_or_else(PoisonError::into_inner);

        let first_store = RecordingStore {
            events: Arc::new(Mutex::new(Vec::new())),
            reenter_once: Arc::new(AtomicBool::new(true)),
        };
        let first_guard = install_panic_recorder(first_store.clone());
        record_panic("worker.rs:10", "first node panic");
        record_panic("worker.rs:20", "cascading teardown panic");
        drop(first_guard);

        let first_recorded = first_store.events.lock().unwrap().clone();
        assert_eq!(first_recorded.len(), 1);
        assert_eq!(
            first_recorded[0].fields.get("message").map(String::as_str),
            Some("first node panic")
        );

        let second_store = RecordingStore::default();
        let second_guard = install_panic_recorder(second_store.clone());
        record_panic("worker.rs:30", "restarted node panic");
        record_panic("worker.rs:40", "second cascading panic");
        drop(second_guard);

        let second_recorded = second_store.events.lock().unwrap().clone();
        assert_eq!(
            second_recorded.len(),
            1,
            "a newly installed recorder must record its own first panic"
        );
        assert_eq!(
            second_recorded[0].fields.get("message").map(String::as_str),
            Some("restarted node panic")
        );
    }
}
