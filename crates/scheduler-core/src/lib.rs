//! Pure, runtime-agnostic scheduling core: domain models, hexagonal port traits,
//! bounded resource quota manager, deterministic [`VirtualClock`], and the core
//! [`SchedulerEngine`].
//!
//! This crate intentionally has **zero** async runtime dependencies (`tokio` is forbidden here)
//! so scheduling invariants remain deterministic and independently testable.

pub mod clock;
pub mod engine;
pub mod model;
pub mod ports;
pub mod resources;

pub use clock::VirtualClock;
pub use engine::SchedulerEngine;
pub use model::{
    CancellationToken, DispatchedTask, ExecutionContext, Priority, ResourceId, ResourceRequirement,
    RetryPolicy, SchedulerError, SchedulerSummary, TaskId, TaskOutcome, TaskRecord, TaskSpec,
    TaskStatus, TraceEvent, TraceEventKind,
};
pub use ports::{Clock, NoopTraceSink, StateStore, TaskExecutor, TraceSink};
pub use resources::ResourceManager;
