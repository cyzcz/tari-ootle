//   Copyright 2026 The Tari Project
//   SPDX-License-Identifier: BSD-3-Clause

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use tari_ootle_common_types::diagnostics::{DiagnosticEvent, DiagnosticLevel, DiagnosticSink};
use tokio::sync::mpsc;

/// The emit side of the diagnostic event log. Cheap to clone and safe to call from any thread:
/// emitting never blocks, never fails, and never touches the database.
#[derive(Debug, Clone)]
pub struct DiagnosticsHandle {
    inner: Option<Arc<Inner>>,
}

#[derive(Debug, Clone, Default)]
pub(super) struct DroppedCounter(Arc<AtomicU64>);

impl DroppedCounter {
    pub(super) fn increment(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn take(&self) -> u64 {
        self.0.swap(0, Ordering::Relaxed)
    }

    pub(super) fn restore(&self, count: u64) {
        if count > 0 {
            self.0.fetch_add(count, Ordering::Relaxed);
        }
    }
}

#[derive(Debug)]
struct Inner {
    sender: mpsc::Sender<DiagnosticEvent>,
    min_level: DiagnosticLevel,
    dropped: DroppedCounter,
}

impl DiagnosticsHandle {
    pub(super) fn new(sender: mpsc::Sender<DiagnosticEvent>, min_level: DiagnosticLevel) -> Self {
        Self {
            inner: Some(Arc::new(Inner {
                sender,
                min_level,
                dropped: DroppedCounter::default(),
            })),
        }
    }

    /// A handle that discards everything, for when diagnostics are switched off.
    pub fn disabled() -> Self {
        Self { inner: None }
    }

    pub fn is_enabled(&self) -> bool {
        self.inner.is_some()
    }

    pub fn emit(&self, event: DiagnosticEvent) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        if event.level < inner.min_level {
            return;
        }
        if inner.sender.try_send(event).is_err() {
            inner.dropped.increment();
        }
    }

    /// Returns a clone of the dropped-event counter without retaining a channel sender, so the
    /// background writer can observe channel closure when all external handles are dropped.
    pub(super) fn dropped_counter(&self) -> DroppedCounter {
        self.inner
            .as_ref()
            .map_or_else(DroppedCounter::default, |inner| inner.dropped.clone())
    }
}

impl DiagnosticSink for DiagnosticsHandle {
    fn emit(&self, event: DiagnosticEvent) {
        DiagnosticsHandle::emit(self, event);
    }
}
