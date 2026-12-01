# Benchmarks & Methodology

All microbenchmarks live in [scheduler_bench.rs](../crates/scheduler-runtime/benches/scheduler_bench.rs) and use `Criterion.rs` with `NoopTraceSink` and `InMemoryStateStore` to measure pure scheduling overhead without stdout I/O skew.

## How to Reproduce

```bash
# Quick run (~10 seconds)
cargo bench --bench scheduler_bench -- --quick

# Full statistical run with HTML reports under target/criterion/
cargo bench --bench scheduler_bench
```

## Baseline Results (`--quick`, Rust 1.96, Linux x86_64)

| Benchmark | Workload | Median Time | Throughput |
| --- | --- | --- | --- |
| `core_submit_dispatch_complete/1000` | 1,000 mixed-priority tasks (submit + dispatch + complete) | `1.26 ms` | `~791k tasks/sec` |
| `core_submit_dispatch_complete/10000` | 10,000 mixed-priority tasks (submit + dispatch + complete) | `19.93 ms` | `~502k tasks/sec` |
| `core_layered_dag/10x100_dag_1000_tasks` | 10-stage × 100-wide diamond DAG (1,000 tasks, 1,800 edges) | `1.51 ms` | `~660k tasks/sec` |
| `core_resource_contention/500_tasks_gpu_pool_8` | 500 tasks competing for 8 GPU units (work-conserving dispatch) | `9.49 ms` | `~52.7k tasks/sec` |
| `runtime_worker_scaling/workers/1` | 500 async Tokio tasks on 1 worker permit | `4.15 ms` | `~120.5k tasks/sec` |
| `runtime_worker_scaling/workers/2` | 500 async Tokio tasks on 2 worker permits | `2.69 ms` | `~185.9k tasks/sec` |
| `runtime_worker_scaling/workers/4` | 500 async Tokio tasks on 4 worker permits | `2.57 ms` | `~194.6k tasks/sec` |
