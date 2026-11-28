use parking_lot::Mutex;
use scheduler_core::{TraceEvent, TraceSink};
use tracing::info;

/// Structured trace sink that logs events via `tracing` and retains an in-memory buffer
/// for CLI summary reporting and assertions.
#[derive(Debug, Default)]
pub struct JsonTraceSink {
    events: Mutex<Vec<TraceEvent>>,
}

impl JsonTraceSink {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn snapshot(&self) -> Vec<TraceEvent> {
        self.events.lock().clone()
    }
}

impl TraceSink for JsonTraceSink {
    fn record(&self, event: TraceEvent) {
        let serialized = serde_json::to_string(&event).unwrap_or_else(|_| "{}".to_string());
        info!(target: "scheduler_trace", trace_event = %serialized, "trace event recorded");
        self.events.lock().push(event);
    }
}
