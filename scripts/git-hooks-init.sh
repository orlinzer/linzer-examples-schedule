#!/bin/sh
# DESC: Configure Git to use the repository .githooks directory
set -eu

ROOT_DIR="$(cd "$(dirname "$0")/.." >/dev/null 2>&1 && pwd)"
cd "$ROOT_DIR"

git config core.hooksPath .githooks
chmod +x .githooks/*
echo "Configured core.hooksPath=.githooks"
