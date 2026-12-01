use std::env;
use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use scheduler_core::{
    CancellationToken, Priority, ResourceId, RetryPolicy, SchedulerEngine, TaskId, TaskOutcome,
    TaskSpec,
};
use scheduler_runtime::{InMemoryStateStore, JsonTraceSink, SchedulerRunner, SystemClock};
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
    let engine = Arc::new(SchedulerEngine::new(
        Arc::clone(&clock),
        store,
        Arc::clone(&trace),
    ));

    engine.register_resource(ResourceId::new("cpu"), 4)?;
    engine.register_resource(ResourceId::new("gpu"), 1)?;

    // Multi-stage DAG demonstrating priority, resource quotas, and exponential-backoff retry.
    engine.submit(
        TaskSpec::new("extract-eu", "Extract EU shard")
            .with_priority(Priority::High)
            .with_resource(ResourceId::new("cpu"), 2),
    )?;
    engine.submit(
        TaskSpec::new("extract-us", "Extract US shard")
            .with_priority(Priority::High)
            .with_resource(ResourceId::new("cpu"), 2),
    )?;
    engine.submit(
        TaskSpec::new("validate-schema", "Validate merged schema")
            .with_priority(Priority::Normal)
            .with_dependency(TaskId::new("extract-eu"))
            .with_dependency(TaskId::new("extract-us"))
            .with_resource(ResourceId::new("cpu"), 1)
            .with_retry_policy(RetryPolicy::new(
                3,
                Duration::from_millis(20),
                Duration::from_millis(100),
            )),
    )?;
    engine.submit(
        TaskSpec::new("train-model", "Train model on GPU")
            .with_priority(Priority::Critical)
            .with_dependency(TaskId::new("validate-schema"))
            .with_resource(ResourceId::new("gpu"), 1),
    )?;
    engine.submit(
        TaskSpec::new("publish-report", "Publish summary artifact")
            .with_priority(Priority::Critical)
            .with_dependency(TaskId::new("train-model")),
    )?;

    let validate_failures = Arc::new(AtomicU32::new(0));
    let runner = SchedulerRunner::new(Arc::clone(&engine), clock, config.workers)?;

    let summary = runner
        .run_until_drained(
            move |spec, ctx| {
                let failures = Arc::clone(&validate_failures);
                Box::pin(async move {
                    if ctx.cancellation.is_cancelled() {
                        return TaskOutcome::Cancelled;
                    }
                    if spec.id.as_str() == "validate-schema"
                        && failures.fetch_add(1, Ordering::SeqCst) == 0
                    {
                        return TaskOutcome::Failed {
                            reason: "simulated transient validation timeout".to_string(),
                        };
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    TaskOutcome::Succeeded
                })
            },
            CancellationToken::new(),
        )
        .await?;

    info!(
        workers = config.workers,
        total = summary.total(),
        succeeded = summary.succeeded,
        failed = summary.failed,
        cancelled = summary.cancelled,
        timed_out = summary.timed_out,
        trace_events = trace.snapshot().len(),
        "scheduler-cli M2 DAG workload completed"
    );

    Ok(())
}
