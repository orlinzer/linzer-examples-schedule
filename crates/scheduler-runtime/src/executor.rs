use std::sync::Arc;

use scheduler_core::{ExecutionContext, SchedulerError, TaskExecutor, TaskOutcome, TaskSpec};
use tokio::sync::Semaphore;

/// Bounded-concurrency worker pool adapter for [`TaskExecutor`].
///
/// Milestone M1 establishes the concurrency boundary and cancellation check; full async
/// task dispatch, retries, and resource-budget enforcement land in Milestone M2.
#[derive(Debug, Clone)]
pub struct TokioWorkerPool {
    max_workers: usize,
    permits: Arc<Semaphore>,
}

impl TokioWorkerPool {
    pub fn new(max_workers: usize) -> Result<Self, SchedulerError> {
        if max_workers == 0 {
            return Err(SchedulerError::Executor(
                "max_workers must be greater than zero".to_string(),
            ));
        }

        Ok(Self {
            max_workers,
            permits: Arc::new(Semaphore::new(max_workers)),
        })
    }

    #[must_use]
    pub const fn max_workers(&self) -> usize {
        self.max_workers
    }

    #[must_use]
    pub fn available_workers(&self) -> usize {
        self.permits.available_permits()
    }
}

impl TaskExecutor for TokioWorkerPool {
    fn execute(
        &self,
        _task: &TaskSpec,
        ctx: &ExecutionContext,
    ) -> Result<TaskOutcome, SchedulerError> {
        if ctx.cancellation.is_cancelled() {
            return Ok(TaskOutcome::Cancelled);
        }

        let _permit = self
            .permits
            .try_acquire()
            .map_err(|_| SchedulerError::Executor("worker pool capacity exhausted".to_string()))?;

        Ok(TaskOutcome::Succeeded)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use scheduler_core::{
        CancellationToken, ExecutionContext, SchedulerEngine, TaskOutcome, TaskSpec, TaskStatus,
    };

    use super::*;
    use crate::{InMemoryStateStore, JsonTraceSink, SystemClock};

    #[test]
    fn worker_pool_rejects_zero_workers() {
        assert!(TokioWorkerPool::new(0).is_err());
    }

    #[test]
    fn runtime_adapters_wire_into_scheduler_engine() {
        let clock = Arc::new(SystemClock::new());
        let store = Arc::new(InMemoryStateStore::new());
        let trace = Arc::new(JsonTraceSink::new());
        let engine = SchedulerEngine::new(clock, store, Arc::clone(&trace));
        let pool = TokioWorkerPool::new(2).expect("valid pool");

        let spec = TaskSpec::new("t-1", "Smoke task");
        let record = engine.submit(spec.clone()).expect("submit succeeds");
        assert_eq!(record.status, TaskStatus::Ready);

        let ctx = ExecutionContext {
            attempt: 1,
            dispatched_at: Duration::ZERO,
            cancellation: CancellationToken::new(),
        };
        assert_eq!(pool.execute(&spec, &ctx), Ok(TaskOutcome::Succeeded));
        assert_eq!(trace.snapshot().len(), 2);
    }
}
