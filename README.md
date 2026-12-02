# linzer-examples-schedule

[![CI](https://github.com/orlinzer/linzer-examples-schedule/actions/workflows/ci.yml/badge.svg)](https://github.com/orlinzer/linzer-examples-schedule/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](./LICENSE)

High-Performance Task & Resource Scheduling Engine in **Rust (Edition 2024)** — demonstrating pure-core state-machine architecture, deterministic `VirtualClock` concurrency testing, bounded resource quota control, and reproducible `Criterion.rs` microbenchmarks.

---

## Observed Performance & CLI Trace Proof

```text
$ cargo run --package scheduler-cli
=== linzer-examples-schedule :: scenario=Etl ===
TIME(ms) TASK               EVENT            DETAIL
------------------------------------------------------------------------
0        extract-eu         Dispatched       attempt=1
0        extract-us         Dispatched       attempt=1
11       validate-schema    Dispatched       attempt=1
11       validate-schema    RetryScheduled   attempt=1/3 backoff_ms=20 reason=simulated transient validation timeout
33       validate-schema    Dispatched       attempt=2
44       validate-schema    Succeeded        -
44       train-model        Dispatched       attempt=1
55       publish-report     Dispatched       attempt=1
67       publish-report     Succeeded        -
------------------------------------------------------------------------
Summary: total=5 succeeded=5 failed=0 cancelled=0 timed_out=0 events=23
```

| Benchmark (`Criterion.rs --quick`) | Workload | Median Time | Throughput |
| --- | --- | --- | --- |
| `core_submit_dispatch_complete/1000` | 1,000 mixed-priority tasks (submit + dispatch + complete) | `1.26 ms` | **`~791k tasks/sec`** |
| `core_submit_dispatch_complete/10000` | 10,000 mixed-priority tasks | `19.93 ms` | **`~502k tasks/sec`** |
| `core_layered_dag/10x100_dag_1000_tasks` | 10-stage × 100-wide diamond DAG (1,800 edges) | `1.51 ms` | **`~660k tasks/sec`** |
| `core_resource_contention/500_tasks_gpu_pool_8` | 500 tasks competing for 8 GPU units | `9.49 ms` | **`~52.7k tasks/sec`** |
| `runtime_worker_scaling/workers/4` | 500 async Tokio tasks on 4 worker permits | `2.57 ms` | **`~195k tasks/sec`** |

---

## Architecture

```mermaid
flowchart TD
    SUB["Library / CLI Submission API"] --> DAG["DAG Validator & Cycle Detector"]
    DAG --> CORE["Pure Core Scheduler State Machine (scheduler-core, zero tokio)"]
    CLK["Clock Trait: SystemClock / VirtualClock"] --> CORE
    RES["Bounded ResourceManager (Atomic Quotas)"] <--> CORE
    STORE["StateStore Trait: InMemory v1 / WAL v2+"] <--> CORE
    CORE -->|"Priority Ready Heap + Retry Queue"| RUN["SchedulerRunner & TaskExecutor (Tokio + Semaphore)"]
    RUN -->|"Completion / Retry / Cancel"| CORE
    CORE --> TRACE["TraceSink Trait: CLI Table & JSON v1 / OTel v2+"]
```

### Cargo Workspace Layout

```text
├── crates/
│   ├── scheduler-core/     # Pure state machine, ResourceManager, VirtualClock & 4 port traits (ZERO tokio)
│   ├── scheduler-runtime/  # SystemClock, InMemoryStateStore, JsonTraceSink, TokioWorkerPool, SchedulerRunner & Criterion benches
│   └── scheduler-cli/      # Multi-scenario CLI demo runner (etl, contention, deadline) with ASCII table & JSON output
├── docs/benchmarks.md      # Full Criterion.rs methodology and baseline results
├── rust-toolchain.toml     # Stable Rust toolchain + rustfmt & clippy
└── Cargo.toml              # Edition 2024, rust-version = "1.85", unsafe_code = "forbid", clippy::pedantic
```

---

## Quickstart

Zero external infrastructure or containers required (`Rust >= 1.85`):

```bash
# 1. Run default multi-stage ETL DAG demo (ASCII timeline)
cargo run --package scheduler-cli

# 2. Try resource contention or deadline-cascade scenarios
cargo run --package scheduler-cli -- --scenario contention
cargo run --package scheduler-cli -- --scenario deadline
cargo run --package scheduler-cli -- --scenario etl --format json

# 3. Run full lint, deterministic unit/integration tests, and Criterion microbenchmarks
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --all-targets
cargo bench --bench scheduler_bench -- --quick
```

---

## Key Engineering Highlights

- **Compile-time async isolation (`scheduler-core`):** Core scheduling state machine has zero `tokio` or thread-runtime dependencies, enforcing deterministic invariants and sub-millisecond unit tests.
- **Zero-sleep deterministic time (`VirtualClock`):** Lock-free `AtomicU64` virtual clock tests deadlines, capped exponential-backoff retries, and cancellation cascades with zero wall-clock flakiness.
- **Work-conserving resource scheduling (`ResourceManager`):** Atomic all-or-nothing quota acquisition prevents partial-allocation deadlocks while letting smaller ready tasks bypass blocked large tasks without head-of-line stalling.
- **DAG safety & cascading propagation:** Transitive cycle detection on submission (`O(V + E)` DFS), automatic unblocking when all parents succeed, and automatic downstream cancellation when an upstream task fails, cancels, or misses its deadline.
- **Strict Rust hygiene:** `#![forbid(unsafe_code)]`, workspace-wide `clippy::pedantic` with `-D warnings`, and static dispatch (`SchedulerEngine<C, S, T>`) on the hot scheduling path.

---

## Design Decisions & Trade-offs

| Decision | Why | Alternative Rejected | When to Revisit |
| --- | --- | --- | --- |
| Split pure `scheduler-core` (no `tokio`) from `scheduler-runtime` | Guarantees scheduling invariants are deterministic, auditable, and testable without async runtime jitter | Single crate coupling `tokio::time` directly into scheduler state | Never — keeping core pure pays off for every new runtime/persistence adapter |
| Generic static dispatch `SchedulerEngine<C, S, T>` | Zero vtable indirection on hot submit/dispatch/complete paths (`~791k tasks/sec`) | `Arc<dyn Trait>` dynamic dispatch inside core | If runtime plugin hot-swapping of multiple `StateStore` implementations in one binary is required |
| Work-conserving scan over `BinaryHeap` when resources are full | Prevents head-of-line blocking when a 3-GPU high-priority task waits while 1-GPU tasks can utilize free capacity | Strict FIFO head-of-line blocking | Add aging/fair-share boost if low-priority tasks starve large high-priority requests |
| In-memory `parking_lot::RwLock` `StateStore` as `v1` default | Zero external setup so reviewers can benchmark and test immediately on any laptop | Requiring PostgreSQL/SQLite out of the box | Enable WAL `StateStore` adapter in `v2+` when crash-recovery across process restarts is needed |

---

## Verification & Benchmarks

- **Formatting & Static Analysis:** `cargo fmt --all -- --check` and `cargo clippy --workspace --all-targets -- -D warnings`
- **Tests:** `cargo test --workspace --all-targets` (**12 unit/integration tests + 7 benchmark smoke checks**)
- **Benchmarks:** See [docs/benchmarks.md](./docs/benchmarks.md) for exact `Criterion.rs` commands and machine baseline.

---

## Production Roadmap (`v2+` Pluggable Adapters)

| Port Trait | `v1` Lightweight Default (Laptop-Ready) | `v2+` Planned Production Adapter | Activation Mechanism |
| --- | --- | --- | --- |
| `Clock` | `SystemClock` + `VirtualClock` | Hybrid logical clock for distributed leases | Feature flag / runtime wiring |
| `TaskExecutor` | `TokioWorkerPool` & `SchedulerRunner` | Work-stealing / distributed lease worker pool | Pluggable `TaskExecutor` impl |
| `StateStore` | `InMemoryStateStore` (`parking_lot`) | SQLite / PostgreSQL WAL crash-recovery store | Cargo feature `wal-sqlite` / `wal-postgres` |
| `TraceSink` | `JsonTraceSink` + CLI ASCII timeline | OpenTelemetry tracing & Prometheus metrics | Cargo feature `otel` |
| Control Plane | Library API + `scheduler-cli` | gRPC (`tonic`) + HTTP admin/metrics API (`:8300`) | Optional `scheduler-server` crate |

### Explicit `v1` Non-Goals
- Distributed consensus / Raft cluster coordination
- Web-based admin UI
- Full timezone-aware cron calendar DSL
