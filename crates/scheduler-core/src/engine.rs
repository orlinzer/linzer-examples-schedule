use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::model::{
    CancellationToken, DispatchedTask, ExecutionContext, Priority, ResourceId, SchedulerError,
    SchedulerSummary, TaskId, TaskOutcome, TaskRecord, TaskSpec, TaskStatus, TraceEvent,
    TraceEventKind,
};
use crate::ports::{Clock, StateStore, TraceSink};
use crate::resources::ResourceManager;

#[derive(Debug, Clone, Eq, PartialEq)]
struct ReadyEntry {
    priority: Priority,
    seq: u64,
    task_id: TaskId,
}

impl Ord for ReadyEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.priority
            .cmp(&other.priority)
            .then_with(|| other.seq.cmp(&self.seq))
            .then_with(|| other.task_id.cmp(&self.task_id))
    }
}

impl PartialOrd for ReadyEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct RetryEntry {
    ready_at: Duration,
    priority: Priority,
    seq: u64,
    task_id: TaskId,
}

impl Ord for RetryEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.ready_at
            .cmp(&other.ready_at)
            .then_with(|| other.priority.cmp(&self.priority))
            .then_with(|| self.seq.cmp(&other.seq))
            .then_with(|| self.task_id.cmp(&other.task_id))
    }
}

impl PartialOrd for RetryEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug)]
struct RunningTask {
    cancellation: CancellationToken,
}

#[derive(Debug)]
struct TaskNode {
    spec: TaskSpec,
    status: TaskStatus,
    attempt: u32,
    seq: u64,
}

#[derive(Debug, Default)]
struct EngineState {
    next_seq: u64,
    tasks: HashMap<TaskId, TaskNode>,
    dependencies: HashMap<TaskId, HashSet<TaskId>>,
    dependents: HashMap<TaskId, Vec<TaskId>>,
    ready_queue: BinaryHeap<ReadyEntry>,
    retry_queue: BinaryHeap<Reverse<RetryEntry>>,
    running: HashMap<TaskId, RunningTask>,
    resources: ResourceManager,
}

impl EngineState {
    fn would_create_cycle(&self, candidate_id: &TaskId, deps: &[TaskId]) -> bool {
        let mut stack: Vec<&TaskId> = deps.iter().collect();
        let mut visited: HashSet<&TaskId> = HashSet::new();

        while let Some(current) = stack.pop() {
            if current == candidate_id {
                return true;
            }
            if !visited.insert(current) {
                continue;
            }
            if let Some(parents) = self.dependencies.get(current) {
                for parent in parents {
                    stack.push(parent);
                }
            }
        }
        false
    }

    fn all_dependencies_succeeded(&self, id: &TaskId) -> bool {
        let Some(deps) = self.dependencies.get(id) else {
            return true;
        };
        deps.iter().all(|dep| {
            self.tasks
                .get(dep)
                .is_some_and(|node| node.status == TaskStatus::Succeeded)
        })
    }

    fn any_dependency_failed_or_cancelled(&self, id: &TaskId) -> Option<TaskId> {
        let deps = self.dependencies.get(id)?;
        for dep in deps {
            if let Some(node) = self.tasks.get(dep)
                && matches!(
                    node.status,
                    TaskStatus::Failed | TaskStatus::Cancelled | TaskStatus::TimedOut
                )
            {
                return Some(dep.clone());
            }
        }
        None
    }
}

/// Pure core scheduling engine parameterized over its hexagonal port traits.
///
/// Supports task priorities (with FIFO tie-breaking), DAG dependency resolution & cycle
/// detection, bounded resource quotas, deadlines, capped exponential backoff retries, and
/// cooperative + cascading cancellation.
pub struct SchedulerEngine<C, S, T>
where
    C: Clock,
    S: StateStore,
    T: TraceSink,
{
    clock: Arc<C>,
    store: Arc<S>,
    trace: Arc<T>,
    state: Mutex<EngineState>,
}

impl<C, S, T> SchedulerEngine<C, S, T>
where
    C: Clock,
    S: StateStore,
    T: TraceSink,
{
    #[must_use]
    pub fn new(clock: Arc<C>, store: Arc<S>, trace: Arc<T>) -> Self {
        Self {
            clock,
            store,
            trace,
            state: Mutex::new(EngineState::default()),
        }
    }

    /// Registers a bounded shared resource pool (e.g., `cpu`, `gpu`, `db-conn`).
    pub fn register_resource(
        &self,
        resource: ResourceId,
        capacity: u64,
    ) -> Result<(), SchedulerError> {
        let mut state = self.lock_state()?;
        state.resources.register(resource, capacity);
        Ok(())
    }

    /// Returns currently available units for a registered resource.
    pub fn available_resource(&self, resource: &ResourceId) -> Result<Option<u64>, SchedulerError> {
        let state = self.lock_state()?;
        Ok(state.resources.available(resource))
    }

    /// Validates and registers a task specification into the scheduler state machine.
    pub fn submit(&self, spec: TaskSpec) -> Result<TaskRecord, SchedulerError> {
        if spec.retry_policy.max_attempts == 0 {
            return Err(SchedulerError::InvalidRetryPolicy(spec.id));
        }

        if spec.dependencies.contains(&spec.id) {
            return Err(SchedulerError::SelfDependency(spec.id));
        }

        let mut state = self.lock_state()?;

        if state.tasks.contains_key(&spec.id) {
            return Err(SchedulerError::DuplicateTask(spec.id));
        }

        state
            .resources
            .validate_requirements(&spec.id, &spec.resources)?;

        if state.would_create_cycle(&spec.id, &spec.dependencies) {
            return Err(SchedulerError::DependencyCycle(spec.id));
        }

        let now = self.clock.now();
        let seq = state.next_seq;
        state.next_seq = state.next_seq.saturating_add(1);

        let dep_set: HashSet<TaskId> = spec.dependencies.iter().cloned().collect();
        for dep in &dep_set {
            state
                .dependents
                .entry(dep.clone())
                .or_default()
                .push(spec.id.clone());
        }
        state.dependencies.insert(spec.id.clone(), dep_set);

        let expired = spec.deadline.is_some_and(|deadline| now >= deadline);
        let failed_parent = state.any_dependency_failed_or_cancelled(&spec.id);
        let ready_now =
            !expired && failed_parent.is_none() && state.all_dependencies_succeeded(&spec.id);

        let initial_status = if expired {
            TaskStatus::TimedOut
        } else if failed_parent.is_some() {
            TaskStatus::Cancelled
        } else if ready_now {
            TaskStatus::Ready
        } else {
            TaskStatus::Pending
        };

        let task_id = spec.id.clone();
        let priority = spec.priority;

        state.tasks.insert(
            task_id.clone(),
            TaskNode {
                spec: spec.clone(),
                status: initial_status,
                attempt: 0,
                seq,
            },
        );

        let record = TaskRecord {
            spec,
            status: initial_status,
            attempt: 0,
            submitted_at: now,
            updated_at: now,
        };

        self.store.insert_task(record.clone())?;
        self.emit_trace(
            task_id.clone(),
            TraceEventKind::Submitted,
            Some(format!("priority={priority:?}")),
        );

        match initial_status {
            TaskStatus::Ready => {
                state.ready_queue.push(ReadyEntry {
                    priority,
                    seq,
                    task_id: task_id.clone(),
                });
                self.emit_trace(task_id, TraceEventKind::Ready, None);
            }
            TaskStatus::TimedOut => {
                self.emit_trace(
                    task_id.clone(),
                    TraceEventKind::TimedOut,
                    Some("deadline already elapsed at submission".to_string()),
                );
                self.cascade_cancel(&mut state, &task_id, now, "upstream timed out")?;
            }
            TaskStatus::Cancelled => {
                let detail = failed_parent.map(|p| format!("upstream '{p}' failed or cancelled"));
                self.emit_trace(task_id.clone(), TraceEventKind::Cancelled, detail);
                self.cascade_cancel(&mut state, &task_id, now, "upstream cancelled")?;
            }
            _ => {}
        }

        Ok(record)
    }

    /// Advances time-sensitive state transitions: promotes due retries and expires deadlines.
    pub fn tick(&self) -> Result<(), SchedulerError> {
        let mut state = self.lock_state()?;
        let now = self.clock.now();
        self.tick_locked(&mut state, now)
    }

    /// Dispatches up to `max_tasks` highest-priority ready tasks whose resource quotas fit.
    ///
    /// Uses work-conserving scheduling: if a high-priority task cannot currently acquire its
    /// resources, lower-priority tasks whose resources fit can still run without head-of-line blocking.
    pub fn dispatch_ready(&self, max_tasks: usize) -> Result<Vec<DispatchedTask>, SchedulerError> {
        let mut state = self.lock_state()?;
        let now = self.clock.now();
        self.tick_locked(&mut state, now)?;

        let mut dispatched = Vec::new();
        let mut deferred = Vec::new();

        while dispatched.len() < max_tasks {
            let Some(entry) = state.ready_queue.pop() else {
                break;
            };

            let Some(node_status) = state.tasks.get(&entry.task_id).map(|n| n.status) else {
                continue;
            };
            if node_status != TaskStatus::Ready {
                continue;
            }

            let requirements = state.tasks[&entry.task_id].spec.resources.clone();
            if !state.resources.try_acquire(&requirements) {
                deferred.push(entry);
                continue;
            }

            let node = state
                .tasks
                .get_mut(&entry.task_id)
                .ok_or_else(|| SchedulerError::TaskNotFound(entry.task_id.clone()))?;
            node.status = TaskStatus::Running;
            node.attempt = node.attempt.saturating_add(1);
            let attempt = node.attempt;
            let spec = node.spec.clone();

            let cancellation = CancellationToken::new();
            state.running.insert(
                entry.task_id.clone(),
                RunningTask {
                    cancellation: cancellation.clone(),
                },
            );

            self.store
                .update_status(&entry.task_id, TaskStatus::Running, now)?;
            self.emit_trace(
                entry.task_id,
                TraceEventKind::Dispatched,
                Some(format!("attempt={attempt}")),
            );

            dispatched.push(DispatchedTask {
                spec,
                ctx: ExecutionContext {
                    attempt,
                    dispatched_at: now,
                    cancellation,
                },
            });
        }

        for entry in deferred {
            state.ready_queue.push(entry);
        }

        Ok(dispatched)
    }

    /// Records the completion of a running task attempt, releasing resources and unblocking dependents.
    pub fn complete(
        &self,
        id: &TaskId,
        outcome: TaskOutcome,
    ) -> Result<TaskStatus, SchedulerError> {
        let mut state = self.lock_state()?;
        let now = self.clock.now();

        let running = state
            .running
            .remove(id)
            .ok_or_else(|| SchedulerError::TaskNotRunning(id.clone()))?;

        let (spec, attempt, seq) = {
            let node = state
                .tasks
                .get(id)
                .ok_or_else(|| SchedulerError::TaskNotFound(id.clone()))?;
            (node.spec.clone(), node.attempt, node.seq)
        };

        state.resources.release(&spec.resources);

        let effective_outcome = if running.cancellation.is_cancelled() {
            TaskOutcome::Cancelled
        } else {
            outcome
        };

        let new_status = match effective_outcome {
            TaskOutcome::Succeeded => {
                if let Some(node) = state.tasks.get_mut(id) {
                    node.status = TaskStatus::Succeeded;
                }
                self.store.update_status(id, TaskStatus::Succeeded, now)?;
                self.emit_trace(id.clone(), TraceEventKind::Succeeded, None);
                self.unblock_dependents(&mut state, id, now)?;
                TaskStatus::Succeeded
            }
            TaskOutcome::Cancelled => {
                if let Some(node) = state.tasks.get_mut(id) {
                    node.status = TaskStatus::Cancelled;
                }
                self.store.update_status(id, TaskStatus::Cancelled, now)?;
                self.emit_trace(id.clone(), TraceEventKind::Cancelled, None);
                self.cascade_cancel(&mut state, id, now, "upstream cancelled")?;
                TaskStatus::Cancelled
            }
            TaskOutcome::Failed { reason } => {
                if attempt < spec.retry_policy.max_attempts {
                    let backoff = spec.retry_policy.backoff_for_attempt(attempt);
                    let ready_at = now.saturating_add(backoff);
                    if spec.deadline.is_some_and(|deadline| ready_at >= deadline) {
                        if let Some(node) = state.tasks.get_mut(id) {
                            node.status = TaskStatus::TimedOut;
                        }
                        self.store.update_status(id, TaskStatus::TimedOut, now)?;
                        self.emit_trace(
                            id.clone(),
                            TraceEventKind::TimedOut,
                            Some(format!("retry backoff exceeds deadline after: {reason}")),
                        );
                        self.cascade_cancel(&mut state, id, now, "upstream timed out")?;
                        TaskStatus::TimedOut
                    } else {
                        if let Some(node) = state.tasks.get_mut(id) {
                            node.status = TaskStatus::Retrying;
                        }
                        state.retry_queue.push(Reverse(RetryEntry {
                            ready_at,
                            priority: spec.priority,
                            seq,
                            task_id: id.clone(),
                        }));
                        self.store.update_status(id, TaskStatus::Retrying, now)?;
                        self.emit_trace(
                            id.clone(),
                            TraceEventKind::RetryScheduled,
                            Some(format!(
                                "attempt={attempt}/{} backoff_ms={} reason={reason}",
                                spec.retry_policy.max_attempts,
                                backoff.as_millis()
                            )),
                        );
                        TaskStatus::Retrying
                    }
                } else {
                    if let Some(node) = state.tasks.get_mut(id) {
                        node.status = TaskStatus::Failed;
                    }
                    self.store.update_status(id, TaskStatus::Failed, now)?;
                    self.emit_trace(id.clone(), TraceEventKind::Failed, Some(reason));
                    self.cascade_cancel(&mut state, id, now, "upstream failed")?;
                    TaskStatus::Failed
                }
            }
        };

        Ok(new_status)
    }

    /// Cooperatively cancels a task and cascades cancellation to downstream dependents.
    pub fn cancel(&self, id: &TaskId) -> Result<TaskStatus, SchedulerError> {
        let mut state = self.lock_state()?;
        let now = self.clock.now();

        let current_status = state
            .tasks
            .get(id)
            .map(|n| n.status)
            .ok_or_else(|| SchedulerError::TaskNotFound(id.clone()))?;

        if current_status.is_terminal() {
            return Ok(current_status);
        }

        if current_status == TaskStatus::Running {
            if let Some(running) = state.running.get(id) {
                running.cancellation.cancel();
            }
            self.cascade_cancel(&mut state, id, now, "upstream cancelled")?;
            return Ok(TaskStatus::Running);
        }

        if let Some(node) = state.tasks.get_mut(id) {
            node.status = TaskStatus::Cancelled;
        }
        self.store.update_status(id, TaskStatus::Cancelled, now)?;
        self.emit_trace(
            id.clone(),
            TraceEventKind::Cancelled,
            Some("cancelled before execution".to_string()),
        );
        self.cascade_cancel(&mut state, id, now, "upstream cancelled")?;
        Ok(TaskStatus::Cancelled)
    }

    /// Returns the earliest timestamp when a retry becomes ready or a pending task hits its deadline.
    pub fn next_wakeup(&self) -> Result<Option<Duration>, SchedulerError> {
        let state = self.lock_state()?;
        let mut earliest = state.retry_queue.peek().map(|entry| entry.0.ready_at);

        for node in state.tasks.values() {
            if !node.status.is_terminal()
                && node.status != TaskStatus::Running
                && let Some(deadline) = node.spec.deadline
            {
                earliest = Some(match earliest {
                    Some(current) => current.min(deadline),
                    None => deadline,
                });
            }
        }

        Ok(earliest)
    }

    /// Returns `true` when every submitted task has reached a terminal state.
    pub fn is_drained(&self) -> Result<bool, SchedulerError> {
        Ok(self.summary()?.active() == 0)
    }

    /// Returns aggregate counts of tasks across all lifecycle states.
    pub fn summary(&self) -> Result<SchedulerSummary, SchedulerError> {
        let state = self.lock_state()?;
        let mut summary = SchedulerSummary::default();
        for node in state.tasks.values() {
            match node.status {
                TaskStatus::Pending => summary.pending += 1,
                TaskStatus::Ready => summary.ready += 1,
                TaskStatus::Running => summary.running += 1,
                TaskStatus::Retrying => summary.retrying += 1,
                TaskStatus::Succeeded => summary.succeeded += 1,
                TaskStatus::Failed => summary.failed += 1,
                TaskStatus::Cancelled => summary.cancelled += 1,
                TaskStatus::TimedOut => summary.timed_out += 1,
            }
        }
        Ok(summary)
    }

    /// Retrieves the current stored record for a task ID.
    pub fn get_task(&self, id: &TaskId) -> Result<Option<TaskRecord>, SchedulerError> {
        self.store.get_task(id)
    }

    /// Lists all tasks currently stored in the scheduler.
    pub fn list_tasks(&self) -> Result<Vec<TaskRecord>, SchedulerError> {
        self.store.list_tasks()
    }

    fn tick_locked(&self, state: &mut EngineState, now: Duration) -> Result<(), SchedulerError> {
        // 1. Expire any non-running, non-terminal task whose deadline has elapsed.
        let expired_ids: Vec<TaskId> = state
            .tasks
            .iter()
            .filter(|(_, node)| {
                !node.status.is_terminal()
                    && node.status != TaskStatus::Running
                    && node.spec.deadline.is_some_and(|deadline| now >= deadline)
            })
            .map(|(id, _)| id.clone())
            .collect();

        for id in expired_ids {
            if let Some(node) = state.tasks.get_mut(&id) {
                if node.status.is_terminal() {
                    continue;
                }
                node.status = TaskStatus::TimedOut;
            }
            self.store.update_status(&id, TaskStatus::TimedOut, now)?;
            self.emit_trace(
                id.clone(),
                TraceEventKind::TimedOut,
                Some("deadline expired before dispatch".to_string()),
            );
            self.cascade_cancel(state, &id, now, "upstream timed out")?;
        }

        // 2. Promote retrying tasks whose backoff window has elapsed.
        while let Some(Reverse(entry)) = state.retry_queue.peek() {
            if entry.ready_at > now {
                break;
            }
            let Some(Reverse(due)) = state.retry_queue.pop() else {
                break;
            };
            let Some(node) = state.tasks.get_mut(&due.task_id) else {
                continue;
            };
            if node.status != TaskStatus::Retrying {
                continue;
            }
            node.status = TaskStatus::Ready;
            state.ready_queue.push(ReadyEntry {
                priority: due.priority,
                seq: due.seq,
                task_id: due.task_id.clone(),
            });
            self.store
                .update_status(&due.task_id, TaskStatus::Ready, now)?;
            self.emit_trace(
                due.task_id,
                TraceEventKind::Ready,
                Some("retry backoff elapsed".to_string()),
            );
        }

        Ok(())
    }

    fn unblock_dependents(
        &self,
        state: &mut EngineState,
        completed_parent: &TaskId,
        now: Duration,
    ) -> Result<(), SchedulerError> {
        let Some(children) = state.dependents.get(completed_parent).cloned() else {
            return Ok(());
        };

        for child_id in children {
            let should_promote = state
                .tasks
                .get(&child_id)
                .is_some_and(|n| n.status == TaskStatus::Pending)
                && state.all_dependencies_succeeded(&child_id);

            if !should_promote {
                continue;
            }

            let (priority, seq, expired) = {
                let Some(node) = state.tasks.get_mut(&child_id) else {
                    continue;
                };
                let is_expired = node.spec.deadline.is_some_and(|d| now >= d);
                node.status = if is_expired {
                    TaskStatus::TimedOut
                } else {
                    TaskStatus::Ready
                };
                (node.spec.priority, node.seq, is_expired)
            };

            if expired {
                self.store
                    .update_status(&child_id, TaskStatus::TimedOut, now)?;
                self.emit_trace(
                    child_id.clone(),
                    TraceEventKind::TimedOut,
                    Some("deadline expired while waiting for dependencies".to_string()),
                );
                self.cascade_cancel(state, &child_id, now, "upstream timed out")?;
            } else {
                state.ready_queue.push(ReadyEntry {
                    priority,
                    seq,
                    task_id: child_id.clone(),
                });
                self.store
                    .update_status(&child_id, TaskStatus::Ready, now)?;
                self.emit_trace(child_id, TraceEventKind::Ready, None);
            }
        }

        Ok(())
    }

    fn cascade_cancel(
        &self,
        state: &mut EngineState,
        root: &TaskId,
        now: Duration,
        reason: &str,
    ) -> Result<(), SchedulerError> {
        let mut queue: VecDeque<TaskId> = VecDeque::new();
        if let Some(children) = state.dependents.get(root) {
            for child in children {
                queue.push_back(child.clone());
            }
        }

        while let Some(child_id) = queue.pop_front() {
            let Some(status) = state.tasks.get(&child_id).map(|n| n.status) else {
                continue;
            };
            if status.is_terminal() {
                continue;
            }

            if status == TaskStatus::Running {
                if let Some(running) = state.running.get(&child_id) {
                    running.cancellation.cancel();
                }
            } else {
                if let Some(node) = state.tasks.get_mut(&child_id) {
                    node.status = TaskStatus::Cancelled;
                }
                self.store
                    .update_status(&child_id, TaskStatus::Cancelled, now)?;
                self.emit_trace(
                    child_id.clone(),
                    TraceEventKind::Cancelled,
                    Some(reason.to_string()),
                );
            }

            if let Some(next_children) = state.dependents.get(&child_id) {
                for next in next_children {
                    queue.push_back(next.clone());
                }
            }
        }

        Ok(())
    }

    fn lock_state(&self) -> Result<std::sync::MutexGuard<'_, EngineState>, SchedulerError> {
        self.state
            .lock()
            .map_err(|err| SchedulerError::StateStore(format!("engine lock poisoned: {err}")))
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
    use crate::model::{Priority, ResourceId, RetryPolicy};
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

    fn make_engine(
        initial: Duration,
    ) -> (
        Arc<VirtualClock>,
        SchedulerEngine<VirtualClock, TestStore, NoopTraceSink>,
    ) {
        let clock = Arc::new(VirtualClock::new(initial));
        let store = Arc::new(TestStore::default());
        let trace = Arc::new(NoopTraceSink);
        let engine = SchedulerEngine::new(Arc::clone(&clock), store, trace);
        (clock, engine)
    }

    #[test]
    fn dispatches_in_priority_order_with_fifo_tie_breaking() {
        let (_clock, engine) = make_engine(Duration::ZERO);
        engine
            .submit(TaskSpec::new("low", "Low").with_priority(Priority::Low))
            .unwrap();
        engine
            .submit(TaskSpec::new("high-1", "High 1").with_priority(Priority::High))
            .unwrap();
        engine
            .submit(TaskSpec::new("crit", "Critical").with_priority(Priority::Critical))
            .unwrap();
        engine
            .submit(TaskSpec::new("high-2", "High 2").with_priority(Priority::High))
            .unwrap();

        let batch = engine.dispatch_ready(10).unwrap();
        let ids: Vec<&str> = batch.iter().map(|d| d.spec.id.as_str()).collect();
        assert_eq!(ids, vec!["crit", "high-1", "high-2", "low"]);
    }

    #[test]
    fn resolves_diamond_dag_dependencies() {
        let (_clock, engine) = make_engine(Duration::ZERO);
        engine.submit(TaskSpec::new("a", "Root")).unwrap();
        engine
            .submit(TaskSpec::new("b", "Left").with_dependency(TaskId::new("a")))
            .unwrap();
        engine
            .submit(TaskSpec::new("c", "Right").with_dependency(TaskId::new("a")))
            .unwrap();
        engine
            .submit(
                TaskSpec::new("d", "Join")
                    .with_dependency(TaskId::new("b"))
                    .with_dependency(TaskId::new("c")),
            )
            .unwrap();

        let first = engine.dispatch_ready(10).unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].spec.id, TaskId::new("a"));

        engine
            .complete(&TaskId::new("a"), TaskOutcome::Succeeded)
            .unwrap();

        let second = engine.dispatch_ready(10).unwrap();
        let ids: Vec<&str> = second.iter().map(|d| d.spec.id.as_str()).collect();
        assert_eq!(ids, vec!["b", "c"]);

        engine
            .complete(&TaskId::new("b"), TaskOutcome::Succeeded)
            .unwrap();
        assert!(engine.dispatch_ready(10).unwrap().is_empty());

        engine
            .complete(&TaskId::new("c"), TaskOutcome::Succeeded)
            .unwrap();
        let final_batch = engine.dispatch_ready(10).unwrap();
        assert_eq!(final_batch.len(), 1);
        assert_eq!(final_batch[0].spec.id, TaskId::new("d"));
    }

    #[test]
    fn detects_transitive_dependency_cycles() {
        let (_clock, engine) = make_engine(Duration::ZERO);
        engine
            .submit(TaskSpec::new("a", "A").with_dependency(TaskId::new("c")))
            .unwrap();
        engine
            .submit(TaskSpec::new("b", "B").with_dependency(TaskId::new("a")))
            .unwrap();

        let err = engine
            .submit(TaskSpec::new("c", "C").with_dependency(TaskId::new("b")))
            .unwrap_err();
        assert_eq!(err, SchedulerError::DependencyCycle(TaskId::new("c")));
    }

    #[test]
    fn enforces_resource_quotas_with_work_conserving_dispatch() {
        let (_clock, engine) = make_engine(Duration::ZERO);
        engine.register_resource(ResourceId::new("gpu"), 4).unwrap();

        engine
            .submit(
                TaskSpec::new("big-1", "Big 1")
                    .with_priority(Priority::High)
                    .with_resource(ResourceId::new("gpu"), 3),
            )
            .unwrap();
        engine
            .submit(
                TaskSpec::new("big-2", "Big 2")
                    .with_priority(Priority::High)
                    .with_resource(ResourceId::new("gpu"), 3),
            )
            .unwrap();
        engine
            .submit(
                TaskSpec::new("small", "Small")
                    .with_priority(Priority::Low)
                    .with_resource(ResourceId::new("gpu"), 1),
            )
            .unwrap();

        // big-1 (3) + small (1) fit in capacity 4 while big-2 (3) waits
        let first = engine.dispatch_ready(10).unwrap();
        let ids: Vec<&str> = first.iter().map(|d| d.spec.id.as_str()).collect();
        assert_eq!(ids, vec!["big-1", "small"]);
        assert_eq!(
            engine.available_resource(&ResourceId::new("gpu")).unwrap(),
            Some(0)
        );

        engine
            .complete(&TaskId::new("big-1"), TaskOutcome::Succeeded)
            .unwrap();
        let second = engine.dispatch_ready(10).unwrap();
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].spec.id, TaskId::new("big-2"));
    }

    #[test]
    fn retries_with_exponential_backoff_using_virtual_clock() {
        let (clock, engine) = make_engine(Duration::ZERO);
        let policy = RetryPolicy::new(3, Duration::from_millis(100), Duration::from_millis(250));
        engine
            .submit(TaskSpec::new("flaky", "Flaky task").with_retry_policy(policy))
            .unwrap();

        // Attempt 1 fails -> 100ms backoff
        let d1 = engine.dispatch_ready(1).unwrap();
        assert_eq!(d1[0].ctx.attempt, 1);
        assert_eq!(
            engine
                .complete(
                    &TaskId::new("flaky"),
                    TaskOutcome::Failed {
                        reason: "transient".to_string()
                    }
                )
                .unwrap(),
            TaskStatus::Retrying
        );

        // Before 100ms, nothing dispatches
        clock.advance(Duration::from_millis(99));
        assert!(engine.dispatch_ready(1).unwrap().is_empty());

        // At 100ms, Attempt 2 dispatches and fails -> 200ms backoff (ready at 300ms)
        clock.advance(Duration::from_millis(1));
        let d2 = engine.dispatch_ready(1).unwrap();
        assert_eq!(d2[0].ctx.attempt, 2);
        engine
            .complete(
                &TaskId::new("flaky"),
                TaskOutcome::Failed {
                    reason: "transient-2".to_string(),
                },
            )
            .unwrap();
        assert_eq!(
            engine.next_wakeup().unwrap(),
            Some(Duration::from_millis(300))
        );

        // At 300ms, Attempt 3 succeeds
        clock.advance(Duration::from_millis(200));
        let d3 = engine.dispatch_ready(1).unwrap();
        assert_eq!(d3[0].ctx.attempt, 3);
        assert_eq!(
            engine
                .complete(&TaskId::new("flaky"), TaskOutcome::Succeeded)
                .unwrap(),
            TaskStatus::Succeeded
        );
        assert!(engine.is_drained().unwrap());
    }

    #[test]
    fn expires_deadlines_and_cascades_cancellation() {
        let (clock, engine) = make_engine(Duration::ZERO);
        engine
            .submit(TaskSpec::new("parent", "Parent").with_deadline(Duration::from_millis(50)))
            .unwrap();
        engine
            .submit(TaskSpec::new("child", "Child").with_dependency(TaskId::new("parent")))
            .unwrap();

        clock.advance(Duration::from_millis(60));
        assert!(engine.dispatch_ready(10).unwrap().is_empty());

        assert_eq!(
            engine
                .get_task(&TaskId::new("parent"))
                .unwrap()
                .unwrap()
                .status,
            TaskStatus::TimedOut
        );
        assert_eq!(
            engine
                .get_task(&TaskId::new("child"))
                .unwrap()
                .unwrap()
                .status,
            TaskStatus::Cancelled
        );
        assert!(engine.is_drained().unwrap());
    }

    #[test]
    fn cooperative_cancellation_signals_running_task_and_cascades() {
        let (_clock, engine) = make_engine(Duration::ZERO);
        engine.submit(TaskSpec::new("run", "Running")).unwrap();
        engine
            .submit(TaskSpec::new("after", "Downstream").with_dependency(TaskId::new("run")))
            .unwrap();

        let dispatched = engine.dispatch_ready(1).unwrap();
        assert!(!dispatched[0].ctx.cancellation.is_cancelled());

        engine.cancel(&TaskId::new("run")).unwrap();
        assert!(dispatched[0].ctx.cancellation.is_cancelled());
        assert_eq!(
            engine
                .get_task(&TaskId::new("after"))
                .unwrap()
                .unwrap()
                .status,
            TaskStatus::Cancelled
        );

        assert_eq!(
            engine
                .complete(&TaskId::new("run"), TaskOutcome::Succeeded)
                .unwrap(),
            TaskStatus::Cancelled
        );
    }
}
