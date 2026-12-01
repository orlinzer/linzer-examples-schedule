use std::time::Duration;

use crate::model::{
    ExecutionContext, SchedulerError, TaskId, TaskOutcome, TaskRecord, TaskSpec, TaskStatus,
    TraceEvent,
};

/// Monotonic time source abstraction.
///
/// Use [`crate::VirtualClock`] in tests for deterministic zero-sleep simulation and
/// `SystemClock` (in `scheduler-runtime`) in production.
pub trait Clock: Send + Sync {
    /// Returns monotonic elapsed time since the clock's origin.
    fn now(&self) -> Duration;
}

/// Pluggable task execution backend.
///
/// - `v1` default: `TokioWorkerPool` in `scheduler-runtime`
/// - `v2+` roadmap: work-stealing or distributed lease-based worker pools
pub trait TaskExecutor: Send + Sync {
    /// Executes a task attempt under the provided [`ExecutionContext`].
    fn execute(
        &self,
        task: &TaskSpec,
        ctx: &ExecutionContext,
    ) -> Result<TaskOutcome, SchedulerError>;
}

/// Pluggable task state persistence boundary.
///
/// - `v1` default: `InMemoryStateStore` in `scheduler-runtime`
/// - `v2+` roadmap: `SQLite` / `PostgreSQL` WAL persistence for crash recovery
pub trait StateStore: Send + Sync {
    fn insert_task(&self, record: TaskRecord) -> Result<(), SchedulerError>;
    fn get_task(&self, id: &TaskId) -> Result<Option<TaskRecord>, SchedulerError>;
    fn update_status(
        &self,
        id: &TaskId,
        status: TaskStatus,
        updated_at: Duration,
    ) -> Result<(), SchedulerError>;
    fn list_tasks(&self) -> Result<Vec<TaskRecord>, SchedulerError>;
}

/// Pluggable structured execution trace sink.
///
/// - `v1` default: structured CLI / JSON trace sink
/// - `v2+` roadmap: `OpenTelemetry` tracing and Prometheus metrics exporter
pub trait TraceSink: Send + Sync {
    fn record(&self, event: TraceEvent);
}

/// No-op [`TraceSink`] useful for quiet benchmarks and unit tests.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopTraceSink;

impl TraceSink for NoopTraceSink {
    fn record(&self, _event: TraceEvent) {}
}
