# linzer-examples-schedule

High-Performance Task & Resource Scheduling Engine — a focused Rust systems engineering reference project demonstrating deterministic scheduling, concurrency control, clean module boundaries, and reproducible microbenchmarks.

## Architectural Approach: Lightweight `v1` + Pluggable `v2+` Stack

This repository is engineered with **pure-core / trait-driven boundaries** from day 1:
- **`v1` (Lightweight Default):** Zero external infrastructure — compiles and runs fast on any low-spec laptop (`cargo test`, `cargo run`, `cargo bench`).
- **`v2+` (Production-Scale Roadmap):** Core scheduling state machine logic is isolated behind clean Rust traits in its own zero-async crate so persistence, telemetry, distributed execution, and network control planes can be added as pluggable adapters without touching core scheduling invariants.

| Layer / Trait | `v1` Lightweight Default (Laptop-Ready) | `v2+` Planned Production Adapter |
| --- | --- | --- |
| **Toolchain & Layout** | Rust Edition `2024` (stable via `rust-toolchain.toml`, `rust-version = "1.85"`), Cargo workspace | Same workspace with feature-gated adapter crates |
| **Core Scheduler** | `scheduler-core` — pure, runtime-agnostic state machine (zero `tokio` dependency: priorities, DAG, resource quotas, retries, deadlines, cancellation) | Pluggable scheduling policies (EDF, fair-share, weighted priority) |
| **`Clock`** | `SystemClock` (runtime) + deterministic `VirtualClock` (tests) | Monotonic / hybrid logical clock for distributed nodes |
| **`TaskExecutor`** | `TokioWorkerPool` (`scheduler-runtime`, multi-threaded `tokio` + `parking_lot`) | Work-stealing / distributed lease-based worker pool |
| **`StateStore`** | `InMemoryStateStore` (zero-dependency fast path) | SQLite / PostgreSQL WAL persistence & crash recovery |
| **`TraceSink`** | Structured CLI / JSON execution trace sink | OpenTelemetry tracing & Prometheus metrics exporter |
| **Interface / Control Plane** | Library API + `scheduler-cli` workload runner | gRPC (`tonic`) & HTTP admin/metrics API (port `8300`) |
| **Benchmarks** | Reproducible `Criterion.rs` microbenchmarks | Automated regression tracking in CI |

## Architecture Overview

```mermaid
flowchart TD
    SUB["Library / CLI Submission API"] --> DAG["DAG Validator & Dependency Graph"]
    DAG --> CORE["Pure Core Scheduler State Machine"]
    CLK["Clock Trait: System / Virtual"] --> CORE
    RES["Resource Quota & Lock Manager"] <--> CORE
    STORE["StateStore Trait: In-Memory v1 / WAL v2+"] <--> CORE
    CORE -->|"Ready Priority Queue"| EXEC["TaskExecutor Trait: Tokio Pool v1 / Distributed v2+"]
    EXEC -->|"Completion / Retry / Cancel"| CORE
    EXEC --> TRACE["TraceSink Trait: CLI v1 / OTel + Prometheus v2+"]
```

## Planned Cargo Workspace Layout

```text
├── crates/
│   ├── scheduler-core/     # Pure, runtime-agnostic scheduling state machine, traits & VirtualClock (no tokio)
│   ├── scheduler-runtime/  # TokioWorkerPool, SystemClock, InMemoryStateStore & Criterion.rs benchmarks
│   └── scheduler-cli/      # CLI workload runner demonstrating multi-stage DAG/resource trace execution
├── rust-toolchain.toml     # Stable toolchain + rustfmt & clippy components
└── Cargo.toml              # Workspace manifest (edition = "2024", rust-version = "1.85")
```

## `v1` MVP Scope

- **Pure, runtime-agnostic scheduling core (`scheduler-core`):** Supports task priorities, DAG dependency resolution with cycle detection, bounded resource quotas/locks, deadlines, exponential backoff retries, and cooperative cancellation — with compile-time isolation from async runtimes.
- **Deterministic virtual clock (`Clock` trait):** Decouples scheduling logic from wall-clock time so tests simulate deadlines, jitter, retries, and contention in milliseconds with zero flaky sleeps.
- **Concurrent worker executor (`TaskExecutor` trait):** Multi-threaded `tokio` + `parking_lot` execution runtime (`scheduler-runtime`) respecting resource budgets and clean shutdown semantics.
- **CLI workload runner (`TraceSink` trait):** `scheduler-cli` executes realistic multi-stage DAG/resource workloads with structured execution trace output.
- **Reproducible benchmarks:** `Criterion.rs` suite measuring scheduling throughput (10k–100k tasks), dispatch latency, and multi-thread contention scaling.

## `v1` Non-Goals (Intentional Boundaries)

- Distributed consensus / Raft cluster coordination
- Web-based admin UI
- Full timezone-aware cron calendar DSL

## Verification & Benchmarks

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --all-targets
cargo run --package scheduler-cli
cargo bench --bench scheduler_bench -- --quick
```

See [docs/benchmarks.md](./docs/benchmarks.md) for full `Criterion.rs` methodology and observed throughput/scaling results (`~791k tasks/sec` core dispatch on 1,000 tasks, `~660k tasks/sec` on a 1,000-node layered DAG).

## Status

M4 (CLI Trace Timeline & Multi-Scenario Demo) complete. Next milestone: M5 (Senior/Lead Docs, Audit & `v1.0.0` Release).
