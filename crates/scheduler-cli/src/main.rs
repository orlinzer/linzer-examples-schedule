use std::env;
use std::error::Error;
use std::sync::Arc;

use scheduler_core::{
    CancellationToken, Clock, ExecutionContext, Priority, SchedulerEngine, TaskExecutor, TaskId,
    TaskSpec,
};
use scheduler_runtime::{InMemoryStateStore, JsonTraceSink, SystemClock, TokioWorkerPool};
use tracing::info;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Clone)]
struct CliConfig {
    workers: usize,
}

impl CliConfig {
    fn from_env() -> Result<Self, String> {
        let workers = match env::var("SCHEDULER_WORKERS") {
            Ok(raw) => raw.parse::<usize>().map_err(|_| {
                format!("SCHEDULER_WORKERS must be a positive integer, got '{raw}'")
            })?,
            Err(_) => 4,
        };

        if workers == 0 {
            return Err("SCHEDULER_WORKERS must be >= 1".to_string());
        }

        Ok(Self { workers })
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .json()
        .init();

    let config = CliConfig::from_env().map_err(std::io::Error::other)?;
    let clock = Arc::new(SystemClock::new());
    let store = Arc::new(InMemoryStateStore::new());
    let trace = Arc::new(JsonTraceSink::new());
    let engine = SchedulerEngine::new(Arc::clone(&clock), store, Arc::clone(&trace));
    let pool = TokioWorkerPool::new(config.workers)?;

    let extract = TaskSpec::new("extract", "Extract raw telemetry").with_priority(Priority::High);
    let transform = TaskSpec::new("transform", "Normalize batch")
        .with_priority(Priority::Normal)
        .with_dependency(TaskId::new("extract"));

    engine.submit(extract.clone())?;
    engine.submit(transform)?;

    let ctx = ExecutionContext {
        attempt: 1,
        dispatched_at: clock.now(),
        cancellation: CancellationToken::new(),
    };
    let outcome = pool.execute(&extract, &ctx)?;

    info!(
        workers = pool.max_workers(),
        tasks_registered = engine.list_tasks()?.len(),
        trace_events = trace.snapshot().len(),
        ?outcome,
        "scheduler-cli walking skeleton completed"
    );

    Ok(())
}
