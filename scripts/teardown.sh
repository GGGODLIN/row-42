#!/usr/bin/env bash
# Declarative, ordered rollback/teardown script for Row 42 Sprites 2 resources.
# Supports --dry-run (prints exact rollback plan without mutating live resources).

set -euo pipefail

FLY_ORG="${FLY_ORG:-}"
KEEPER_SPRITE="${ROW42_KEEPER_SPRITE:-row42-keeper}"
DRILL_SPRITE="${ROW42_DRILL_SPRITE:-row42-drill}"
GRANT_ID="${ROW42_GRANT_ID:-keeper-to-drill}"
AUTOMATION_NAME="${ROW42_AUTOMATION_NAME:-weekly-restore-drill}"
SETTLE_TIMEOUT_S="${ROW42_TEARDOWN_SETTLE_TIMEOUT_S:-65}"
DRY_RUN=false
FAILED=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --org) FLY_ORG="$2"; shift 2 ;;
    --dry-run) DRY_RUN=true; shift ;;
    *) echo "Usage: scripts/teardown.sh --org <fly-org> [--dry-run]" >&2; exit 2 ;;
  esac
done

if [[ -z "$FLY_ORG" ]]; then
  if [[ "$DRY_RUN" == "true" ]]; then
    FLY_ORG="<FLY_ORG>"
  else
    echo "Error: --org (or FLY_ORG) is required for live teardown." >&2
    exit 2
  fi
fi

run_step() {
  local label="$1"
  shift
  if [[ "$DRY_RUN" == "true" ]]; then
    printf '[dry-run] %s\n  cmd: %s\n' "$label" "$*"
    return 0
  fi
  printf '[teardown] %s\n' "$label"
  local out
  if out="$("$@" 2>&1)"; then
    [[ -n "$out" ]] && printf '%s\n' "$out"
    return 0
  fi
  printf '%s\n' "$out" >&2
  if grep -Eiq 'not[[:space:]]+found|does not exist|no such|404' <<<"$out"; then
    echo "[teardown] resource already absent; continuing"
    return 0
  fi
  echo "[teardown] ERROR: step failed: $label" >&2
  FAILED=$((FAILED + 1))
  return 1
}

wait_for_in_flight_settle() {
  if [[ "$DRY_RUN" == "true" ]]; then
    printf '[dry-run] 2. Poll %s for active run locks to clear (up to %ss, >= 60s cron timeout)\n' "$KEEPER_SPRITE" "$SETTLE_TIMEOUT_S"
    return 0
  fi
  printf '[teardown] 2. Waiting up to %ss for in-flight drill sessions on %s to finish...\n' "$SETTLE_TIMEOUT_S" "$KEEPER_SPRITE"
  local elapsed=0
  while (( elapsed < SETTLE_TIMEOUT_S )); do
    local info_out
    if ! info_out="$(flyctl sprites info "$KEEPER_SPRITE" --org "$FLY_ORG" 2>&1)"; then
      echo "[teardown] $KEEPER_SPRITE unavailable/absent; skipping settle wait"
      return 0
    fi
    if grep -Eq 'Status:[[:space:]]*suspended' <<<"$info_out"; then
      echo "[teardown] $KEEPER_SPRITE is suspended (0 active sessions)"
      return 0
    fi
    local locks_count
    locks_count="$(flyctl sprites exec -s "$KEEPER_SPRITE" --org "$FLY_ORG" -- sh -c 'ls -1 /var/lib/row42/.keeper.db.locks/*.lock 2>/dev/null | wc -l' 2>/dev/null | tr -d '[:space:]' || echo 0)"
    if [[ "$locks_count" == "0" ]]; then
      echo "[teardown] 0 active run locks on $KEEPER_SPRITE"
      return 0
    fi
    sleep 5
    elapsed=$((elapsed + 5))
  done
  echo "[teardown] ERROR: timed out after ${SETTLE_TIMEOUT_S}s waiting for in-flight drills to settle; aborting destroy" >&2
  FAILED=$((FAILED + 1))
  return 1
}

echo "=== Row 42 Rollback Sequence (dry_run=$DRY_RUN, org=$FLY_ORG) ==="

run_step "1. Pause weekly cron automation ($AUTOMATION_NAME on $KEEPER_SPRITE)" \
  flyctl sprites automations pause "$KEEPER_SPRITE" "$AUTOMATION_NAME" --org "$FLY_ORG" || true

wait_for_in_flight_settle || exit 1

run_step "3. Delete weekly cron automation ($AUTOMATION_NAME)" \
  flyctl sprites automations delete "$KEEPER_SPRITE" "$AUTOMATION_NAME" --org "$FLY_ORG" --yes || true

run_step "4. Revoke internal service grant ($GRANT_ID)" \
  flyctl sprites grants delete "$GRANT_ID" --service drill-api --org "$FLY_ORG" --yes || true

echo "[manual-step] 5. Revoke Box Sprites Connector OAuth connection in Fly Dashboard (https://fly.io/dashboard/$FLY_ORG/sprites/connectors -> Remove connection) and Box Account Settings -> Apps (cannot be verified via flyctl)."

run_step "6a. Destroy keeper Sprite ($KEEPER_SPRITE)" \
  flyctl sprites destroy "$KEEPER_SPRITE" --org "$FLY_ORG" --yes || true

run_step "6b. Destroy drill Sprite ($DRILL_SPRITE)" \
  flyctl sprites destroy "$DRILL_SPRITE" --org "$FLY_ORG" --yes || true

if [[ "$DRY_RUN" == "true" ]]; then
  run_step "7a. Verify remaining Sprites list excludes $KEEPER_SPRITE and $DRILL_SPRITE" \
    flyctl sprites list --org "$FLY_ORG"
  run_step "7b. Verify remaining service grants list excludes $GRANT_ID" \
    flyctl sprites grants list --org "$FLY_ORG"
  echo "=== Teardown dry-run complete (no live resources mutated) ==="
  exit 0
fi

echo "[teardown] 7a. Verifying remaining Sprites list..."
SPRITES_OUT="$(flyctl sprites list --org "$FLY_ORG")"
printf '%s\n' "$SPRITES_OUT"
for s in "$KEEPER_SPRITE" "$DRILL_SPRITE"; do
  if grep -Fwq "$s" <<<"$SPRITES_OUT"; then
    echo "[teardown] ERROR: Sprite $s still present after destroy" >&2
    FAILED=$((FAILED + 1))
  fi
done

echo "[teardown] 7b. Verifying remaining service grants list..."
GRANTS_OUT="$(flyctl sprites grants list --org "$FLY_ORG")"
printf '%s\n' "$GRANTS_OUT"
if grep -Fwq "$GRANT_ID" <<<"$GRANTS_OUT"; then
  echo "[teardown] ERROR: Service grant $GRANT_ID still present after revoke" >&2
  FAILED=$((FAILED + 1))
fi

if (( FAILED > 0 )); then
  echo "=== Teardown INCOMPLETE ($FAILED verification error(s)) ===" >&2
  exit 1
fi

echo "=== Fly.io Sprites teardown verified clean (complete manual Box OAuth revocation in step 5) ==="
