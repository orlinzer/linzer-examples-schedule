use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Unique identifier for a scheduled task.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TaskId(pub String);

impl TaskId {
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Unique identifier for a bounded shared resource (e.g., `"cpu"`, `"gpu"`, `"db-conn"`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ResourceId(pub String);

impl ResourceId {
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }
}

impl fmt::Display for ResourceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Scheduling priority ordered from lowest to highest urgency.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub enum Priority {
    Low = 0,
    #[default]
    Normal = 1,
    High = 2,
    Critical = 3,
}

/// Resource units required by a task while executing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceRequirement {
    pub resource: ResourceId,
    pub units: u64,
}

/// Retry and exponential backoff configuration for failed tasks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(5),
        }
    }
}

/// Declarative specification for a task submitted to the scheduler.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskSpec {
    pub id: TaskId,
    pub name: String,
    pub priority: Priority,
    pub dependencies: Vec<TaskId>,
    pub resources: Vec<ResourceRequirement>,
    pub deadline: Option<Duration>,
    pub retry_policy: RetryPolicy,
}

impl TaskSpec {
    #[must_use]
    pub fn new(id: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            id: TaskId::new(id),
            name: name.into(),
            priority: Priority::Normal,
            dependencies: Vec::new(),
            resources: Vec::new(),
            deadline: None,
            retry_policy: RetryPolicy::default(),
        }
    }

    #[must_use]
    pub const fn with_priority(mut self, priority: Priority) -> Self {
        self.priority = priority;
        self
    }

    #[must_use]
    pub fn with_dependency(mut self, dependency: TaskId) -> Self {
        self.dependencies.push(dependency);
        self
    }

    #[must_use]
    pub fn with_resource(mut self, resource: ResourceId, units: u64) -> Self {
        self.resources.push(ResourceRequirement { resource, units });
        self
    }
}

/// Lifecycle state of a task managed by the scheduler.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskStatus {
    Pending,
    Ready,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    TimedOut,
}

/// Stored representation of a task and its lifecycle metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRecord {
    pub spec: TaskSpec,
    pub status: TaskStatus,
    pub attempt: u32,
    pub submitted_at: Duration,
    pub updated_at: Duration,
}

/// Cooperative cancellation token shared between the scheduler and running tasks.
#[derive(Debug, Clone, Default)]
pub struct CancellationToken {
    cancelled: Arc<AtomicBool>,
}

impl CancellationToken {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

/// Runtime context handed to a [`crate::TaskExecutor`] when dispatching a task.
#[derive(Debug, Clone)]
pub struct ExecutionContext {
    pub attempt: u32,
    pub dispatched_at: Duration,
    pub cancellation: CancellationToken,
}

/// Terminal outcome returned by an executor attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskOutcome {
    Succeeded,
    Failed { reason: String },
    Cancelled,
}

/// Structured trace event emitted by the scheduler via [`crate::TraceSink`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceEvent {
    pub timestamp_ms: u64,
    pub task_id: TaskId,
    pub kind: TraceEventKind,
    pub detail: Option<String>,
}

/// Event kinds recorded in execution traces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TraceEventKind {
    Submitted,
    Ready,
    Dispatched,
    Succeeded,
    Failed,
    Cancelled,
}

/// Domain errors returned by the scheduler and its ports.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum SchedulerError {
    #[error("task '{0}' already exists")]
    DuplicateTask(TaskId),

    #[error("task '{0}' cannot depend on itself")]
    SelfDependency(TaskId),

    #[error("dependency cycle detected involving task '{0}'")]
    DependencyCycle(TaskId),

    #[error("task '{0}' not found")]
    TaskNotFound(TaskId),

    #[error("executor error: {0}")]
    Executor(String),

    #[error("state store error: {0}")]
    StateStore(String),
}
