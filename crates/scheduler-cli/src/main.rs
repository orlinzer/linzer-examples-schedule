use std::env;
use std::error::Error;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use scheduler_core::{
    CancellationToken, Priority, ResourceId, RetryPolicy, SchedulerEngine, SchedulerSummary,
    TaskId, TaskOutcome, TaskSpec, TraceEvent,
};
use scheduler_runtime::{InMemoryStateStore, JsonTraceSink, SchedulerRunner, SystemClock};
use tracing::info;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Etl,
    Contention,
    Deadline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutputFormat {
    Table,
    Json,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CliOptions {
    workers: usize,
    scenario: Scenario,
    format: OutputFormat,
}

impl CliOptions {
    fn parse(args: &[String]) -> Result<Self, String> {
        let mut workers = match env::var("SCHEDULER_WORKERS") {
            Ok(raw) => raw.parse::<usize>().map_err(|_| {
                format!("SCHEDULER_WORKERS must be a positive integer, got '{raw}'")
            })?,
            Err(_) => 4,
        };
        let mut scenario = Scenario::Etl;
        let mut format = OutputFormat::Table;

        let mut idx = 0;
        while idx < args.len() {
            match args[idx].as_str() {
                "--scenario" => {
                    let val = args.get(idx + 1).ok_or_else(|| {
                        "--scenario requires a value (etl|contention|deadline)".to_string()
                    })?;
                    scenario = match val.as_str() {
                        "etl" => Scenario::Etl,
                        "contention" => Scenario::Contention,
                        "deadline" => Scenario::Deadline,
                        other => {
                            return Err(format!(
                                "unknown scenario '{other}' (expected etl, contention, or deadline)"
                            ));
                        }
                    };
                    idx += 2;
                }
                "--format" => {
                    let val = args
                        .get(idx + 1)
                        .ok_or_else(|| "--format requires a value (table|json)".to_string())?;
                    format = match val.as_str() {
                        "table" => OutputFormat::Table,
                        "json" => OutputFormat::Json,
                        other => {
                            return Err(format!(
                                "unknown format '{other}' (expected table or json)"
                            ));
                        }
                    };
                    idx += 2;
                }
                "--workers" => {
                    let val = args
                        .get(idx + 1)
                        .ok_or_else(|| "--workers requires a positive integer".to_string())?;
                    workers = val.parse::<usize>().map_err(|_| {
                        format!("--workers must be a positive integer, got '{val}'")
                    })?;
                    idx += 2;
                }
                "--help" | "-h" => {
                    return Err(
                        "Usage: scheduler-cli [--scenario etl|contention|deadline] [--format table|json] [--workers N]"
                            .to_string(),
                    );
                }
                other => return Err(format!("unrecognized argument '{other}'")),
            }
        }

        if workers == 0 {
            return Err("workers must be >= 1".to_string());
        }

        Ok(Self {
            workers,
            scenario,
            format,
        })
    }
}

fn format_trace_table(
    scenario: Scenario,
    summary: SchedulerSummary,
    events: &[TraceEvent],
) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "=== linzer-examples-schedule :: scenario={scenario:?} ==="
    );
    let _ = writeln!(
        out,
        "{:<8} {:<18} {:<16} DETAIL",
        "TIME(ms)", "TASK", "EVENT"
    );
    let _ = writeln!(out, "{}", "-".repeat(72));
    for ev in events {
        let detail = ev.detail.as_deref().unwrap_or("-");
        let _ = writeln!(
            out,
            "{:<8} {:<18} {:<16} {}",
            ev.timestamp_ms,
            ev.task_id.as_str(),
            format!("{:?}", ev.kind),
            detail
        );
    }
    let _ = writeln!(out, "{}", "-".repeat(72));
    let _ = writeln!(
        out,
        "Summary: total={} succeeded={} failed={} cancelled={} timed_out={} events={}",
        summary.total(),
        summary.succeeded,
        summary.failed,
        summary.cancelled,
        summary.timed_out,
        events.len()
    );
    out
}

fn load_scenario(
    scenario: Scenario,
    engine: &SchedulerEngine<SystemClock, InMemoryStateStore, JsonTraceSink>,
) -> Result<(), Box<dyn Error>> {
    engine.register_resource(ResourceId::new("cpu"), 4)?;
    engine.register_resource(ResourceId::new("gpu"), 4)?;

    match scenario {
        Scenario::Etl => {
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
                    .with_resource(ResourceId::new("gpu"), 2),
            )?;
            engine.submit(
                TaskSpec::new("publish-report", "Publish summary artifact")
                    .with_priority(Priority::Critical)
                    .with_dependency(TaskId::new("train-model")),
            )?;
        }
        Scenario::Contention => {
            for (idx, (id, priority, gpu_units)) in [
                ("train-large-a", Priority::High, 3_u64),
                ("train-large-b", Priority::High, 3_u64),
                ("embed-small-1", Priority::Normal, 1_u64),
                ("embed-small-2", Priority::Low, 1_u64),
                ("eval-critical", Priority::Critical, 2_u64),
            ]
            .into_iter()
            .enumerate()
            {
                engine.submit(
                    TaskSpec::new(id, format!("GPU workload #{idx}"))
                        .with_priority(priority)
                        .with_resource(ResourceId::new("gpu"), gpu_units),
                )?;
            }
        }
        Scenario::Deadline => {
            engine.submit(
                TaskSpec::new("slow-upstream", "Slow upstream task")
                    .with_priority(Priority::High)
                    .with_resource(ResourceId::new("cpu"), 4),
            )?;
            engine.submit(
                TaskSpec::new("tight-deadline", "Tight SLA task")
                    .with_priority(Priority::Normal)
                    .with_dependency(TaskId::new("slow-upstream"))
                    .with_deadline(Duration::from_millis(5)),
            )?;
            engine.submit(
                TaskSpec::new("downstream-report", "Depends on tight SLA")
                    .with_dependency(TaskId::new("tight-deadline")),
            )?;
            engine.submit(
                TaskSpec::new("critical-audit", "Independent critical audit")
                    .with_priority(Priority::Critical),
            )?;
        }
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let raw_args: Vec<String> = env::args().skip(1).collect();
    let options = match CliOptions::parse(&raw_args) {
        Ok(opts) => opts,
        Err(msg) => {
            eprintln!("{msg}");
            std::process::exit(if raw_args.iter().any(|a| a == "--help" || a == "-h") {
                0
            } else {
                2
            });
        }
    };

    let default_filter = match options.format {
        OutputFormat::Table => "warn",
        OutputFormat::Json => "info",
    };
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_filter)),
        )
        .json()
        .init();

    let clock = Arc::new(SystemClock::new());
    let store = Arc::new(InMemoryStateStore::new());
    let trace = Arc::new(JsonTraceSink::new());
    let engine = Arc::new(SchedulerEngine::new(
        Arc::clone(&clock),
        store,
        Arc::clone(&trace),
    ));

    load_scenario(options.scenario, &engine)?;

    let validate_failures = Arc::new(AtomicU32::new(0));
    let runner = SchedulerRunner::new(Arc::clone(&engine), clock, options.workers)?;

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
                    let delay_ms = if spec.id.as_str() == "slow-upstream" {
                        25
                    } else {
                        10
                    };
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    TaskOutcome::Succeeded
                })
            },
            CancellationToken::new(),
        )
        .await?;

    let events = trace.snapshot();
    match options.format {
        OutputFormat::Table => {
            print!("{}", format_trace_table(options.scenario, summary, &events));
        }
        OutputFormat::Json => {
            info!(
                scenario = ?options.scenario,
                workers = options.workers,
                total = summary.total(),
                succeeded = summary.succeeded,
                failed = summary.failed,
                cancelled = summary.cancelled,
                timed_out = summary.timed_out,
                trace_events = events.len(),
                "scheduler-cli workload completed"
            );
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use scheduler_core::TraceEventKind;

    use super::*;

    #[test]
    fn parses_cli_flags_and_rejects_invalid_values() {
        let args: Vec<String> = [
            "--scenario",
            "contention",
            "--format",
            "json",
            "--workers",
            "8",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let parsed = CliOptions::parse(&args).expect("valid args");
        assert_eq!(parsed.scenario, Scenario::Contention);
        assert_eq!(parsed.format, OutputFormat::Json);
        assert_eq!(parsed.workers, 8);

        let bad: Vec<String> = vec!["--workers".to_string(), "0".to_string()];
        assert!(CliOptions::parse(&bad).is_err());
    }

    #[test]
    fn renders_readable_trace_table() {
        let summary = SchedulerSummary {
            succeeded: 1,
            ..SchedulerSummary::default()
        };
        let events = vec![TraceEvent {
            timestamp_ms: 12,
            task_id: TaskId::new("extract"),
            kind: TraceEventKind::Succeeded,
            detail: None,
        }];
        let table = format_trace_table(Scenario::Etl, summary, &events);
        assert!(table.contains("TIME(ms)"));
        assert!(table.contains("extract"));
        assert!(table.contains("succeeded=1"));
    }
}
