#!/usr/bin/env bash
# Declarative, ordered rollback/teardown script for Row 42 Sprites 2 resources.
# Supports --dry-run (prints exact rollback plan without mutating live resources).

set -euo pipefail

FLY_ORG="${FLY_ORG:-}"
KEEPER_SPRITE="${ROW42_KEEPER_SPRITE:-row42-keeper}"
DRILL_SPRITE="${ROW42_DRILL_SPRITE:-row42-drill}"
GRANT_ID="${ROW42_GRANT_ID:-keeper-to-drill}"
AUTOMATION_NAME="${ROW42_AUTOMATION_NAME:-weekly-restore-drill}"
DRY_RUN=false

usage() {
  cat <<'EOF'
Usage: scripts/teardown.sh --org <fly-org> [--dry-run]

Options:
  --org <slug>   Fly.io organization slug (or FLY_ORG env var)
  --dry-run      Enumerate exact rollback steps without mutating live resources
  -h, --help     Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --org) FLY_ORG="$2"; shift 2 ;;
    --dry-run) DRY_RUN=true; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

if [[ -z "$FLY_ORG" ]]; then
  if [[ "$DRY_RUN" == "true" ]]; then
    FLY_ORG="<FLY_ORG>"
  else
    echo "Error: --org (or FLY_ORG) is required for live teardown." >&2
    usage >&2
    exit 2
  fi
fi

run_step() {
  local label="$1"
  shift
  if [[ "$DRY_RUN" == "true" ]]; then
    printf '[dry-run] %s\n  cmd: %s\n' "$label" "$*"
  else
    printf '[teardown] %s\n' "$label"
    "$@" || echo "[teardown] warning: step returned non-zero (resource may already be absent)"
  fi
}

echo "=== Row 42 Rollback Sequence (dry_run=$DRY_RUN, org=$FLY_ORG) ==="

run_step "1. Pause weekly cron automation ($AUTOMATION_NAME on $KEEPER_SPRITE)" \
  flyctl sprites automations pause "$KEEPER_SPRITE" "$AUTOMATION_NAME" --org "$FLY_ORG"

run_step "2. Wait for any in-flight drill sessions to settle" \
  sleep 5

run_step "3. Delete weekly cron automation ($AUTOMATION_NAME)" \
  flyctl sprites automations delete "$KEEPER_SPRITE" "$AUTOMATION_NAME" --org "$FLY_ORG" --yes

run_step "4. Revoke internal service grant ($GRANT_ID)" \
  flyctl sprites grants delete "$GRANT_ID" --service drill-api --org "$FLY_ORG" --yes

echo "[manual-step] 5. Revoke Box Sprites Connector OAuth connection in Fly Dashboard (https://fly.io/dashboard/$FLY_ORG/sprites/connectors -> Remove connection) and Box Account Settings -> Apps."

run_step "6a. Destroy keeper Sprite ($KEEPER_SPRITE)" \
  flyctl sprites destroy "$KEEPER_SPRITE" --org "$FLY_ORG" --yes

run_step "6b. Destroy drill Sprite ($DRILL_SPRITE)" \
  flyctl sprites destroy "$DRILL_SPRITE" --org "$FLY_ORG" --yes

run_step "7a. Verify remaining Sprites list" \
  flyctl sprites list --org "$FLY_ORG"

run_step "7b. Verify remaining service grants list" \
  flyctl sprites grants list --org "$FLY_ORG"

echo "=== Teardown sequence complete (dry_run=$DRY_RUN) ==="
