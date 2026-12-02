//! Runtime adapters for `scheduler-core`: [`SystemClock`], [`InMemoryStateStore`],
//! [`JsonTraceSink`], [`TokioWorkerPool`], and the async [`SchedulerRunner`].

pub mod clock;
pub mod executor;
pub mod runner;
pub mod store;
pub mod trace;

pub use clock::SystemClock;
pub use executor::TokioWorkerPool;
pub use runner::{BoxTaskFuture, SchedulerRunner};
pub use store::InMemoryStateStore;
pub use trace::JsonTraceSink;
