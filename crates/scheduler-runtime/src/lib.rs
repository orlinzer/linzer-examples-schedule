//! Runtime adapters for `scheduler-core`: [`SystemClock`], [`InMemoryStateStore`],
//! [`JsonTraceSink`], and [`TokioWorkerPool`].

pub mod clock;
pub mod executor;
pub mod store;
pub mod trace;

pub use clock::SystemClock;
pub use executor::TokioWorkerPool;
pub use store::InMemoryStateStore;
pub use trace::JsonTraceSink;
