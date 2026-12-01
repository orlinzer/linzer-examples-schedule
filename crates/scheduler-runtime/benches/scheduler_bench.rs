use std::sync::Arc;
use std::time::Duration;

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use scheduler_core::{
    CancellationToken, NoopTraceSink, Priority, ResourceId, SchedulerEngine, TaskId, TaskOutcome,
    TaskSpec, VirtualClock,
};
use scheduler_runtime::{InMemoryStateStore, SchedulerRunner, SystemClock};

fn bench_submit_dispatch_complete(c: &mut Criterion) {
    let mut group = c.benchmark_group("core_submit_dispatch_complete");
    group.sample_size(20);

    for &count in &[1_000_usize, 10_000_usize] {
        group.throughput(Throughput::Elements(count as u64));
        group.bench_with_input(BenchmarkId::from_parameter(count), &count, |b, &n| {
            b.iter_batched(
                || {
                    let clock = Arc::new(VirtualClock::new(Duration::ZERO));
                    let store = Arc::new(InMemoryStateStore::new());
                    let trace = Arc::new(NoopTraceSink);
                    let engine = SchedulerEngine::new(clock, store, trace);
                    let specs: Vec<TaskSpec> = (0..n)
                        .map(|i| {
                            let priority = match i % 4 {
                                0 => Priority::Critical,
                                1 => Priority::High,
                                2 => Priority::Normal,
                                _ => Priority::Low,
                            };
                            TaskSpec::new(format!("t-{i}"), "bench-task").with_priority(priority)
                        })
                        .collect();
                    (engine, specs)
                },
                |(engine, specs)| {
                    for spec in specs {
                        engine.submit(spec).expect("submit");
                    }
                    let dispatched = engine.dispatch_ready(n).expect("dispatch");
                    for item in dispatched {
                        engine
                            .complete(&item.spec.id, TaskOutcome::Succeeded)
                            .expect("complete");
                    }
                },
                BatchSize::LargeInput,
            );
        });
    }

    group.finish();
}

fn bench_layered_dag_resolution(c: &mut Criterion) {
    let mut group = c.benchmark_group("core_layered_dag");
    group.sample_size(25);

    let stages = 10_usize;
    let width = 100_usize;
    let total = stages * width;
    group.throughput(Throughput::Elements(total as u64));

    group.bench_function("10x100_dag_1000_tasks", |b| {
        b.iter_batched(
            || {
                let clock = Arc::new(VirtualClock::new(Duration::ZERO));
                let store = Arc::new(InMemoryStateStore::new());
                let trace = Arc::new(NoopTraceSink);
                let engine = SchedulerEngine::new(clock, store, trace);
                for stage in 0..stages {
                    for idx in 0..width {
                        let mut spec = TaskSpec::new(format!("s{stage}-t{idx}"), "dag-node");
                        if stage > 0 {
                            let parent_a = format!("s{}-t{idx}", stage - 1);
                            let parent_b = format!("s{}-t{}", stage - 1, (idx + 1) % width);
                            spec = spec
                                .with_dependency(TaskId::new(parent_a))
                                .with_dependency(TaskId::new(parent_b));
                        }
                        engine.submit(spec).expect("submit dag");
                    }
                }
                engine
            },
            |engine| {
                while !engine.is_drained().expect("drained") {
                    let batch = engine.dispatch_ready(width).expect("dispatch");
                    for item in batch {
                        engine
                            .complete(&item.spec.id, TaskOutcome::Succeeded)
                            .expect("complete");
                    }
                }
            },
            BatchSize::SmallInput,
        );
    });

    group.finish();
}

fn bench_resource_contention(c: &mut Criterion) {
    let mut group = c.benchmark_group("core_resource_contention");
    group.sample_size(25);

    let count = 500_usize;
    group.throughput(Throughput::Elements(count as u64));

    group.bench_function("500_tasks_gpu_pool_8", |b| {
        b.iter_batched(
            || {
                let clock = Arc::new(VirtualClock::new(Duration::ZERO));
                let store = Arc::new(InMemoryStateStore::new());
                let trace = Arc::new(NoopTraceSink);
                let engine = SchedulerEngine::new(clock, store, trace);
                engine
                    .register_resource(ResourceId::new("gpu"), 8)
                    .expect("register gpu");
                for i in 0..count {
                    let units = if i % 3 == 0 { 4 } else { 2 };
                    let priority = if i % 5 == 0 {
                        Priority::Critical
                    } else {
                        Priority::Normal
                    };
                    engine
                        .submit(
                            TaskSpec::new(format!("gpu-{i}"), "gpu-task")
                                .with_priority(priority)
                                .with_resource(ResourceId::new("gpu"), units),
                        )
                        .expect("submit");
                }
                engine
            },
            |engine| {
                while !engine.is_drained().expect("drained") {
                    let batch = engine.dispatch_ready(8).expect("dispatch");
                    for item in batch {
                        engine
                            .complete(&item.spec.id, TaskOutcome::Succeeded)
                            .expect("complete");
                    }
                }
            },
            BatchSize::SmallInput,
        );
    });

    group.finish();
}

fn bench_tokio_runner_scaling(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("tokio runtime");

    let mut group = c.benchmark_group("runtime_worker_scaling");
    group.sample_size(15);

    let task_count = 500_usize;
    group.throughput(Throughput::Elements(task_count as u64));

    for &workers in &[1_usize, 2_usize, 4_usize] {
        group.bench_with_input(
            BenchmarkId::new("workers", workers),
            &workers,
            |b, &worker_count| {
                b.iter(|| {
                    rt.block_on(async {
                        let clock = Arc::new(SystemClock::new());
                        let store = Arc::new(InMemoryStateStore::new());
                        let trace = Arc::new(NoopTraceSink);
                        let engine =
                            Arc::new(SchedulerEngine::new(Arc::clone(&clock), store, trace));
                        for i in 0..task_count {
                            engine
                                .submit(TaskSpec::new(format!("w-{i}"), "worker-task"))
                                .expect("submit");
                        }
                        let runner =
                            SchedulerRunner::new(engine, clock, worker_count).expect("runner");
                        let summary = runner
                            .run_until_drained(
                                |_spec, _ctx| Box::pin(async { TaskOutcome::Succeeded }),
                                CancellationToken::new(),
                            )
                            .await
                            .expect("run");
                        assert_eq!(summary.succeeded, task_count);
                    });
                });
            },
        );
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_submit_dispatch_complete,
    bench_layered_dag_resolution,
    bench_resource_contention,
    bench_tokio_runner_scaling
);
criterion_main!(benches);
