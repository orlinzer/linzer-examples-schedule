#!/bin/sh
set -eu

DIR="$(cd "$(dirname "$0")" >/dev/null 2>&1 && pwd)"
SCRIPTS_DIR="${DIR}/scripts"

COMMAND="${1:-}"

if [ -n "$COMMAND" ]; then
    shift
    if [ -f "${SCRIPTS_DIR}/${COMMAND}.sh" ]; then
        exec sh "${SCRIPTS_DIR}/${COMMAND}.sh" "$@"
    else
        echo "Error: Command '${COMMAND}' not found." >&2
        echo "" >&2
        exec sh "${SCRIPTS_DIR}/help.sh"
    fi
else
    exec sh "${SCRIPTS_DIR}/help.sh"
fi
