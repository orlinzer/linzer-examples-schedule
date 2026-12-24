#!/bin/sh
# DESC: Validate POSIX syntax (and shellcheck if installed) for shell scripts
set -eu

ROOT_DIR="$(cd "$(dirname "$0")/.." >/dev/null 2>&1 && pwd)"
cd "$ROOT_DIR"

validate_file() {
    file="$1"
    first_line="$(head -n 1 "$file" 2>/dev/null || true)"
    case "$first_line" in
        *bash*)
            bash -n "$file"
            ;;
        *)
            sh -n "$file"
            ;;
    esac
}

echo "Validating shell scripts..."

if [ $# -gt 0 ]; then
    for file in "$@"; do
        [ -f "$file" ] || continue
        validate_file "$file"
    done
    if command -v shellcheck >/dev/null 2>&1; then
        shellcheck "$@"
    else
        echo "Note: shellcheck not installed; ran POSIX syntax checks only."
    fi
else
    TMP_LIST="$(mktemp)"
    trap 'rm -f "$TMP_LIST"' EXIT

    find . \
        -path "./.git" -prune -o \
        -path "./node_modules" -prune -o \
        -path "./target" -prune -o \
        -path "./build" -prune -o \
        -path "./dist" -prune -o \
        -type f -name "*.sh" -print | sort > "$TMP_LIST"

    while IFS= read -r file; do
        [ -n "$file" ] || continue
        validate_file "$file"
    done < "$TMP_LIST"

    if command -v shellcheck >/dev/null 2>&1; then
        xargs shellcheck < "$TMP_LIST"
    else
        echo "Note: shellcheck not installed; ran POSIX syntax checks only."
    fi
fi

echo "SUCCESS: Shell script validation passed."
