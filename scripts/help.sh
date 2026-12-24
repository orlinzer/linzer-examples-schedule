#!/bin/sh
# DESC: Show available commands and their descriptions
set -eu

SCRIPTS_DIR="$(cd "$(dirname "$0")" >/dev/null 2>&1 && pwd)"

echo "Usage: ./run.sh <command> [args...]"
echo ""
echo "Available commands:"
echo "-------------------"

for script in "$SCRIPTS_DIR"/*.sh; do
    [ -e "$script" ] || continue

    cmd_name="$(basename "$script" .sh)"
    desc="$(grep -m 1 '^# DESC:' "$script" | sed 's/^# DESC:[[:space:]]*//' || true)"

    if [ -n "$desc" ]; then
        printf "  %-18s %s\n" "$cmd_name" "$desc"
    else
        printf "  %-18s\n" "$cmd_name"
    fi
done

echo ""
