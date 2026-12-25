#!/bin/sh
# DESC: Open a release Pull Request from dev to main on GitHub (never auto-merges)
set -eu

ROOT_DIR="$(pwd)"
TODAY="$(date +%Y-%m-%d)"
DRY_RUN=0
TITLE="release: promote dev to main (${TODAY})"
REPO_SLUG=""

print_usage() {
    cat <<'EOF'
Usage: ./run.sh pr-dev-to-main [options]

Open a Pull Request from dev -> main on GitHub when origin/dev has commits ahead
of origin/main. Auto-detects the repository slug from the current directory's
Git remote. Never auto-merges any Pull Request.

Options:
  --dry-run         Preview whether a release PR would be opened or skipped
  --title <text>    Custom Pull Request title
  --repo <slug>     Explicit owner/repo override
  -h, --help        Show this help message
EOF
}

while [ $# -gt 0 ]; do
    case "$1" in
        --dry-run)
            DRY_RUN=1
            shift
            ;;
        --title)
            if [ $# -lt 2 ]; then
                echo "Error: --title requires a non-empty string." >&2
                exit 1
            fi
            TITLE="$2"
            shift 2
            ;;
        --repo)
            if [ $# -lt 2 ]; then
                echo "Error: --repo requires an owner/repo slug." >&2
                exit 1
            fi
            REPO_SLUG="$2"
            shift 2
            ;;
        -h|--help)
            print_usage
            exit 0
            ;;
        *)
            echo "Error: Unknown option '$1'." >&2
            print_usage >&2
            exit 1
            ;;
    esac
done

if ! command -v gh >/dev/null 2>&1; then
    echo "Error: GitHub CLI (gh) is required to open Pull Requests." >&2
    exit 1
fi

if ! gh auth status >/dev/null 2>&1; then
    echo "Error: gh is not authenticated. Run 'gh auth login' first." >&2
    exit 1
fi

if [ -z "$REPO_SLUG" ]; then
    REPO_SLUG="$(gh repo view --json nameWithOwner -q .nameWithOwner)"
fi

if [ -z "$REPO_SLUG" ]; then
    echo "Error: Could not detect GitHub repository slug. Pass --repo owner/name." >&2
    exit 1
fi

git -C "$ROOT_DIR" fetch origin dev main --quiet

ahead="$(git -C "$ROOT_DIR" rev-list --count origin/main..origin/dev)"
if [ "$ahead" -eq 0 ]; then
    echo "[skip] ${REPO_SLUG}: origin/dev has no commits ahead of origin/main."
    exit 0
fi

existing="$(gh pr list -R "$REPO_SLUG" --base main --head dev --state open --json url --jq '.[0].url // empty')"
if [ -n "$existing" ]; then
    echo "[exists] ${REPO_SLUG}: $existing"
    exit 0
fi

if [ "$DRY_RUN" -eq 1 ]; then
    echo "[dry-run] Would open dev -> main PR on ${REPO_SLUG} (${ahead} commits ahead): ${TITLE}"
    exit 0
fi

commits="$(git -C "$ROOT_DIR" log --oneline -n 30 origin/main..origin/dev)"
pr_body="$(printf "Promotes %s commit(s) from \`dev\` to \`main\` in \`%s\`.\n\n### Commits included (\`origin/main..origin/dev\`)\n\`\`\`\n%s\n\`\`\`\n\n> **PR-Only Policy:** Opened without merging. Review and merge when ready.\n" "$ahead" "$REPO_SLUG" "$commits")"

pr_url="$(gh pr create -R "$REPO_SLUG" --base main --head dev --title "$TITLE" --body "$pr_body")"
echo "[created] ${REPO_SLUG}: ${pr_url}"
