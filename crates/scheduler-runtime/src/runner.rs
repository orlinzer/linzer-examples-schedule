use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use scheduler_core::{
    CancellationToken, Clock, ExecutionContext, SchedulerEngine, SchedulerError, SchedulerSummary,
    StateStore, TaskId, TaskOutcome, TaskSpec, TraceSink,
};
use tokio::sync::{Semaphore, mpsc};

/// Boxed async task future returned by handlers executed on [`SchedulerRunner`].
pub type BoxTaskFuture = Pin<Box<dyn Future<Output = TaskOutcome> + Send>>;

/// Multi-threaded Tokio driver that connects [`SchedulerEngine`] to concurrent async workers.
pub struct SchedulerRunner<C, S, T>
where
    C: Clock + 'static,
    S: StateStore + 'static,
    T: TraceSink + 'static,
{
    engine: Arc<SchedulerEngine<C, S, T>>,
    clock: Arc<C>,
    max_workers: usize,
}

impl<C, S, T> SchedulerRunner<C, S, T>
where
    C: Clock + 'static,
    S: StateStore + 'static,
    T: TraceSink + 'static,
{
    pub fn new(
        engine: Arc<SchedulerEngine<C, S, T>>,
        clock: Arc<C>,
        max_workers: usize,
    ) -> Result<Self, SchedulerError> {
        if max_workers == 0 {
            return Err(SchedulerError::Executor(
                "max_workers must be greater than zero".to_string(),
            ));
        }

        Ok(Self {
            engine,
            clock,
            max_workers,
        })
    }

    /// Drives the scheduler until every task reaches a terminal state or `shutdown` is cancelled.
    pub async fn run_until_drained<F>(
        &self,
        handler: F,
        shutdown: CancellationToken,
    ) -> Result<SchedulerSummary, SchedulerError>
    where
        F: Fn(TaskSpec, ExecutionContext) -> BoxTaskFuture + Send + Sync + 'static,
    {
        let handler = Arc::new(handler);
        let permits = Arc::new(Semaphore::new(self.max_workers));
        let (tx, mut rx) = mpsc::unbounded_channel::<(TaskId, TaskOutcome)>();
        let mut in_flight: usize = 0;

        loop {
            if shutdown.is_cancelled() {
                break;
            }

            let capacity = permits.available_permits();
            if capacity > 0 {
                let batch = self.engine.dispatch_ready(capacity)?;
                for dispatched in batch {
                    let permit = permits
                        .clone()
                        .try_acquire_owned()
                        .map_err(|_| SchedulerError::Executor("semaphore exhausted".to_string()))?;
                    let tx_clone = tx.clone();
                    let handler_clone = Arc::clone(&handler);
                    let task_id = dispatched.spec.id.clone();

                    in_flight += 1;
                    tokio::spawn(async move {
                        let _permit = permit;
                        let outcome = handler_clone(dispatched.spec, dispatched.ctx).await;
                        let _ = tx_clone.send((task_id, outcome));
                    });
                }
            }

            if in_flight == 0 && self.engine.is_drained()? {
                break;
            }

            let sleep_duration = self.engine.next_wakeup()?.map(|wakeup| {
                let now = self.clock.now();
                wakeup.saturating_sub(now)
            });

            if let Some(delay) = sleep_duration {
                tokio::select! {
                    Some((task_id, outcome)) = rx.recv() => {
                        in_flight = in_flight.saturating_sub(1);
                        self.engine.complete(&task_id, outcome)?;
                    }
                    () = tokio::time::sleep(delay) => {
                        self.engine.tick()?;
                    }
                }
            } else if in_flight > 0 {
                if let Some((task_id, outcome)) = rx.recv().await {
                    in_flight = in_flight.saturating_sub(1);
                    self.engine.complete(&task_id, outcome)?;
                }
            } else {
                // Defensive yield if a task is waiting on an external/unsatisfied dependency.
                tokio::time::sleep(Duration::from_millis(5)).await;
                self.engine.tick()?;
                if self.engine.is_drained()? {
                    break;
                }
            }
        }

        // Wait for any remaining spawned workers to unwind cleanly on shutdown.
        while in_flight > 0 {
            if let Some((task_id, outcome)) = rx.recv().await {
                in_flight = in_flight.saturating_sub(1);
                let _ = self.engine.complete(&task_id, outcome);
            } else {
                break;
            }
        }

        self.engine.summary()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    use scheduler_core::{
        CancellationToken, Priority, ResourceId, RetryPolicy, SchedulerEngine, TaskId, TaskOutcome,
        TaskSpec,
    };

    use super::*;
    use crate::{InMemoryStateStore, JsonTraceSink, SystemClock};

    #[tokio::test]
    async fn runner_executes_concurrent_dag_with_retry_and_resource_quota() {
        let clock = Arc::new(SystemClock::new());
        let store = Arc::new(InMemoryStateStore::new());
        let trace = Arc::new(JsonTraceSink::new());
        let engine = Arc::new(SchedulerEngine::new(
            Arc::clone(&clock),
            store,
            Arc::clone(&trace),
        ));

        engine
            .register_resource(ResourceId::new("gpu"), 1)
            .expect("register gpu");

        engine
            .submit(TaskSpec::new("fetch-a", "Fetch A").with_priority(Priority::High))
            .unwrap();
        engine
            .submit(TaskSpec::new("fetch-b", "Fetch B").with_priority(Priority::High))
            .unwrap();
        engine
            .submit(
                TaskSpec::new("validate", "Validate")
                    .with_dependency(TaskId::new("fetch-a"))
                    .with_dependency(TaskId::new("fetch-b"))
                    .with_retry_policy(RetryPolicy::new(
                        2,
                        Duration::from_millis(10),
                        Duration::from_millis(50),
                    )),
            )
            .unwrap();
        engine
            .submit(
                TaskSpec::new("train", "Train GPU")
                    .with_priority(Priority::Critical)
                    .with_dependency(TaskId::new("validate"))
                    .with_resource(ResourceId::new("gpu"), 1),
            )
            .unwrap();

        let validate_attempts = Arc::new(AtomicU32::new(0));
        let attempts_ref = Arc::clone(&validate_attempts);

        let runner = SchedulerRunner::new(Arc::clone(&engine), clock, 4).unwrap();
        let summary = runner
            .run_until_drained(
                move |spec, _ctx| {
                    let attempts_clone = Arc::clone(&attempts_ref);
                    Box::pin(async move {
                        if spec.id.as_str() == "validate"
                            && attempts_clone.fetch_add(1, Ordering::SeqCst) == 0
                        {
                            return TaskOutcome::Failed {
                                reason: "transient checksum mismatch".to_string(),
                            };
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        TaskOutcome::Succeeded
                    })
                },
                CancellationToken::new(),
            )
            .await
            .expect("runner succeeds");

        assert_eq!(summary.succeeded, 4);
        assert_eq!(summary.failed, 0);
        assert_eq!(validate_attempts.load(Ordering::SeqCst), 2);
        assert!(trace.snapshot().len() >= 12);
    }
}
