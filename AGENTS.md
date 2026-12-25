# AGENTS.md

Operating instructions for AI coding agents working in `linzer-examples-schedule` (Rust Cargo workspace scheduler example).

## Commands

- `./run.sh help` — list available commands
- `./run.sh git-hooks-init` — enable local `.githooks/` (`pre-commit` + `pre-push`)
- `./run.sh validate-sh` — validate shell scripts
- `cargo test --workspace` — run workspace tests

## Rules

- Branch from `dev` and open a PR targeting `main`.
- Never commit secrets or local environment files.
