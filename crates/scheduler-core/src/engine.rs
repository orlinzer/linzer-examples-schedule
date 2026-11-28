use std::sync::Arc;

use crate::model::{
    SchedulerError, TaskId, TaskRecord, TaskSpec, TaskStatus, TraceEvent, TraceEventKind,
};
use crate::ports::{Clock, StateStore, TraceSink};

/// Pure core scheduling engine parameterized over its hexagonal port traits.
///
/// Milestone M1 establishes the submission boundary, state transitions, and deterministic
/// tracing; full DAG resolution, priority queues, resource quotas, retries, and deadlines
/// land in Milestone M2.
pub struct SchedulerEngine<C, S, T>
where
    C: Clock,
    S: StateStore,
    T: TraceSink,
{
    clock: Arc<C>,
    store: Arc<S>,
    trace: Arc<T>,
}

impl<C, S, T> SchedulerEngine<C, S, T>
where
    C: Clock,
    S: StateStore,
    T: TraceSink,
{
    #[must_use]
    pub const fn new(clock: Arc<C>, store: Arc<S>, trace: Arc<T>) -> Self {
        Self {
            clock,
            store,
            trace,
        }
    }

    /// Validates and registers a task specification into the scheduler state store.
    pub fn submit(&self, spec: TaskSpec) -> Result<TaskRecord, SchedulerError> {
        if spec.dependencies.contains(&spec.id) {
            return Err(SchedulerError::SelfDependency(spec.id));
        }

        if self.store.get_task(&spec.id)?.is_some() {
            return Err(SchedulerError::DuplicateTask(spec.id));
        }

        let now = self.clock.now();
        let initial_status = if spec.dependencies.is_empty() {
            TaskStatus::Ready
        } else {
            TaskStatus::Pending
        };

        let record = TaskRecord {
            spec,
            status: initial_status,
            attempt: 0,
            submitted_at: now,
            updated_at: now,
        };

        self.store.insert_task(record.clone())?;
        self.emit_trace(
            record.spec.id.clone(),
            TraceEventKind::Submitted,
            Some(format!("priority={:?}", record.spec.priority)),
        );
        if initial_status == TaskStatus::Ready {
            self.emit_trace(record.spec.id.clone(), TraceEventKind::Ready, None);
        }

        Ok(record)
    }

    /// Retrieves the current stored record for a task ID.
    pub fn get_task(&self, id: &TaskId) -> Result<Option<TaskRecord>, SchedulerError> {
        self.store.get_task(id)
    }

    /// Lists all tasks currently stored in the scheduler.
    pub fn list_tasks(&self) -> Result<Vec<TaskRecord>, SchedulerError> {
        self.store.list_tasks()
    }

    fn emit_trace(&self, task_id: TaskId, kind: TraceEventKind, detail: Option<String>) {
        let timestamp_ms = u64::try_from(self.clock.now().as_millis()).unwrap_or(u64::MAX);
        self.trace.record(TraceEvent {
            timestamp_ms,
            task_id,
            kind,
            detail,
        });
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use super::*;
    use crate::clock::VirtualClock;
    use crate::model::Priority;
    use crate::ports::NoopTraceSink;

    #[derive(Default)]
    struct TestStore {
        tasks: Mutex<HashMap<TaskId, TaskRecord>>,
    }

    impl StateStore for TestStore {
        fn insert_task(&self, record: TaskRecord) -> Result<(), SchedulerError> {
            let mut guard = self
                .tasks
                .lock()
                .map_err(|e| SchedulerError::StateStore(e.to_string()))?;
            guard.insert(record.spec.id.clone(), record);
            Ok(())
        }

        fn get_task(&self, id: &TaskId) -> Result<Option<TaskRecord>, SchedulerError> {
            let guard = self
                .tasks
                .lock()
                .map_err(|e| SchedulerError::StateStore(e.to_string()))?;
            Ok(guard.get(id).cloned())
        }

        fn update_status(
            &self,
            id: &TaskId,
            status: TaskStatus,
            updated_at: Duration,
        ) -> Result<(), SchedulerError> {
            let mut guard = self
                .tasks
                .lock()
                .map_err(|e| SchedulerError::StateStore(e.to_string()))?;
            let record = guard
                .get_mut(id)
                .ok_or_else(|| SchedulerError::TaskNotFound(id.clone()))?;
            record.status = status;
            record.updated_at = updated_at;
            Ok(())
        }

        fn list_tasks(&self) -> Result<Vec<TaskRecord>, SchedulerError> {
            let guard = self
                .tasks
                .lock()
                .map_err(|e| SchedulerError::StateStore(e.to_string()))?;
            Ok(guard.values().cloned().collect())
        }
    }

    #[test]
    fn virtual_clock_advances_deterministically() {
        let clock = VirtualClock::new(Duration::from_millis(10));
        assert_eq!(clock.now(), Duration::from_millis(10));
        assert_eq!(
            clock.advance(Duration::from_millis(25)),
            Duration::from_millis(35)
        );
        assert_eq!(clock.now(), Duration::from_millis(35));
    }

    #[test]
    fn submit_sets_ready_and_rejects_self_dependency_and_duplicates() {
        let clock = Arc::new(VirtualClock::new(Duration::from_millis(100)));
        let store = Arc::new(TestStore::default());
        let trace = Arc::new(NoopTraceSink);
        let engine = SchedulerEngine::new(clock, store, trace);

        let task = TaskSpec::new("extract", "Extract dataset").with_priority(Priority::High);
        let record = engine.submit(task.clone()).expect("first submit succeeds");
        assert_eq!(record.status, TaskStatus::Ready);
        assert_eq!(record.submitted_at, Duration::from_millis(100));

        assert_eq!(
            engine.submit(task),
            Err(SchedulerError::DuplicateTask(TaskId::new("extract")))
        );

        let bad = TaskSpec::new("loop", "Self-dependent").with_dependency(TaskId::new("loop"));
        assert_eq!(
            engine.submit(bad),
            Err(SchedulerError::SelfDependency(TaskId::new("loop")))
        );
    }

    #[test]
    fn priority_orders_critical_above_low() {
        assert!(Priority::Critical > Priority::High);
        assert!(Priority::High > Priority::Normal);
        assert!(Priority::Normal > Priority::Low);
    }
}
