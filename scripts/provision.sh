#!/usr/bin/env bash
# Declarative, idempotent Fly.io Sprites 2 provisioning script for Row 42.
# Enforces deny-all egress on row42-drill BEFORE enabling drill-api and keeper.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FLY_ORG="${FLY_ORG:-}"
CONFIG_PATH="${ROW42_DEPLOY_CONFIG:-}"
KEEPER_SPRITE="${ROW42_KEEPER_SPRITE:-row42-keeper}"
DRILL_SPRITE="${ROW42_DRILL_SPRITE:-row42-drill}"
GRANT_ID="${ROW42_GRANT_ID:-keeper-to-drill}"
AUTOMATION_NAME="${ROW42_AUTOMATION_NAME:-weekly-restore-drill}"
CRON_EXPR="${ROW42_CRON_EXPR:-0 9 * * 0}"
CRON_TZ="${ROW42_CRON_TZ:-America/Los_Angeles}"
SPEND_LIMIT_USD="${ROW42_SPEND_LIMIT_USD:-0.45}"
IDLE_TIMEOUT="${ROW42_IDLE_TIMEOUT:-30s}"
REMOTE_APP_DIR="/srv/row42"
REMOTE_DATA_DIR="/var/lib/row42"
MAKE_PUBLIC=true

usage() {
  cat <<'EOF'
Usage: scripts/provision.sh --org <fly-org> --config <deploy-json> [options]

Options:
  --org <slug>            Fly.io organization slug (or FLY_ORG env var)
  --config <path>         Path to runtime deploy JSON (copy from config/deploy.example.json)
  --spend-limit <usd>     Per-Sprite monthly spend limit in USD (default: 0.45)
  --private-keeper        Keep row42-keeper URL private (default: --url-auth public)
  -h, --help              Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --org) FLY_ORG="$2"; shift 2 ;;
    --config) CONFIG_PATH="$2"; shift 2 ;;
    --spend-limit) SPEND_LIMIT_USD="$2"; shift 2 ;;
    --private-keeper) MAKE_PUBLIC=false; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

if [[ -z "$FLY_ORG" || -z "$CONFIG_PATH" ]]; then
  echo "Error: --org and --config are required." >&2
  usage >&2
  exit 2
fi

if [[ ! -f "$CONFIG_PATH" ]]; then
  echo "Error: config file not found: $CONFIG_PATH" >&2
  exit 2
fi

command -v flyctl >/dev/null 2>&1 || { echo "Error: flyctl is required." >&2; exit 2; }

ensure_sprite() {
  local name="$1"
  local label="$2"
  if flyctl sprites info "$name" --org "$FLY_ORG" >/dev/null 2>&1; then
    echo "[provision] Sprite $name already exists; updating labels and idle policy..."
    flyctl sprites config update "$name" --org "$FLY_ORG" \
      --clear-labels --label "$label" \
      --auto-idle --idle-timeout "$IDLE_TIMEOUT" \
      --max-cpus 1 --max-ram-gb 1 --yes
  else
    echo "[provision] Creating Sprite $name (label=$label)..."
    flyctl sprites create "$name" --org "$FLY_ORG" \
      --label "$label" --max-cpus 1 --max-ram-gb 1 --idle-timeout "$IDLE_TIMEOUT" --yes
  fi
}

echo "[provision] 1/7 Ensuring Sprites ($DRILL_SPRITE, $KEEPER_SPRITE)..."
ensure_sprite "$DRILL_SPRITE" "drill"
ensure_sprite "$KEEPER_SPRITE" "keeper"

echo "[provision] 2/7 Applying per-Sprite spend limits (\$$SPEND_LIMIT_USD each)..."
flyctl sprites spend-limit set "$DRILL_SPRITE" "$SPEND_LIMIT_USD" --org "$FLY_ORG" --yes
flyctl sprites spend-limit set "$KEEPER_SPRITE" "$SPEND_LIMIT_USD" --org "$FLY_ORG" --yes

echo "[provision] 3/7 Deploying isolated code to $DRILL_SPRITE and locking egress DENY * FIRST..."
flyctl sprites exec -s "$DRILL_SPRITE" --org "$FLY_ORG" -- \
  sh -c "sudo mkdir -p $REMOTE_APP_DIR/row42 /tmp/row42-drill && sudo chown -R sprite:sprite $REMOTE_APP_DIR /tmp/row42-drill"

flyctl sprites file push -s "$DRILL_SPRITE" --org "$FLY_ORG" -p \
  "$REPO_ROOT/row42/__init__.py" \
  "$REPO_ROOT/row42/drill_server.py" \
  "$REMOTE_APP_DIR/row42/"

flyctl sprites exec -s "$DRILL_SPRITE" --org "$FLY_ORG" -- \
  sudo chown -R sprite:sprite "$REMOTE_APP_DIR" /tmp/row42-drill

# Enforce host-level deny-all egress BEFORE registering/starting drill-api
printf '%s\n' '{"rules":[{"domain":"*","action":"deny"}]}' | \
  flyctl sprites network-policy set "$DRILL_SPRITE" --org "$FLY_ORG" --file - --yes

POLICY_OUT="$(flyctl sprites network-policy show -s "$DRILL_SPRITE" --org "$FLY_ORG")"
echo "$POLICY_OUT"
if ! grep -q "deny" <<<"$POLICY_OUT"; then
  echo "Error: failed to verify deny-all network policy on $DRILL_SPRITE" >&2
  exit 1
fi

flyctl sprites config update "$DRILL_SPRITE" --org "$FLY_ORG" --url-auth sprite --yes
flyctl sprites services register "$DRILL_SPRITE" drill-api --org "$FLY_ORG" \
  --port 8081 --protocol http --cwd "$REMOTE_APP_DIR" --restart always --state running \
  --description "Row 42 isolated no-net SQLite restore worker" \
  -- python3 -m row42.drill_server --host 0.0.0.0 --port 8081 --work-root /tmp/row42-drill

echo "[provision] 4/7 Ensuring internal service grant ($GRANT_ID: keeper -> drill-api)..."
if flyctl sprites grants get "$GRANT_ID" --service drill-api --org "$FLY_ORG" >/dev/null 2>&1; then
  flyctl sprites grants update "$GRANT_ID" --service drill-api --org "$FLY_ORG" \
    --source-label keeper --target-label drill \
    --description "Allow keeper to invoke drill-api on egress-locked drill Sprite" --yes
else
  flyctl sprites grants create "$GRANT_ID" --org "$FLY_ORG" \
    --service drill-api --source-label keeper --target-label drill \
    --description "Allow keeper to invoke drill-api on egress-locked drill Sprite" --yes
fi

echo "[provision] 5/7 Deploying keeper code, static UI, and private runtime config to $KEEPER_SPRITE..."
flyctl sprites exec -s "$KEEPER_SPRITE" --org "$FLY_ORG" -- \
  sh -c "sudo mkdir -p $REMOTE_APP_DIR/row42 $REMOTE_APP_DIR/web $REMOTE_APP_DIR/scripts $REMOTE_DATA_DIR && sudo chown -R sprite:sprite $REMOTE_APP_DIR $REMOTE_DATA_DIR && chmod 700 $REMOTE_DATA_DIR"

flyctl sprites file push -s "$KEEPER_SPRITE" --org "$FLY_ORG" -p \
  "$REPO_ROOT/row42/__init__.py" \
  "$REPO_ROOT/row42/box_gateway.py" \
  "$REPO_ROOT/row42/drill_client.py" \
  "$REPO_ROOT/row42/drill_contract.py" \
  "$REPO_ROOT/row42/fixtures.py" \
  "$REPO_ROOT/row42/keeper_server.py" \
  "$REPO_ROOT/row42/ledger.py" \
  "$REPO_ROOT/row42/sanitizer.py" \
  "$REPO_ROOT/row42/verdict.py" \
  "$REMOTE_APP_DIR/row42/"

flyctl sprites file push -s "$KEEPER_SPRITE" --org "$FLY_ORG" -p \
  "$REPO_ROOT/web/index.html" \
  "$REPO_ROOT/web/styles.css" \
  "$REPO_ROOT/web/app.js" \
  "$REMOTE_APP_DIR/web/"

flyctl sprites file push -s "$KEEPER_SPRITE" --org "$FLY_ORG" -p \
  "$REPO_ROOT/scripts/run_drill.py" \
  "$REPO_ROOT/scripts/diagnose.py" \
  "$REPO_ROOT/scripts/generate_fixtures.py" \
  "$REMOTE_APP_DIR/scripts/"

flyctl sprites file push -s "$KEEPER_SPRITE" --org "$FLY_ORG" -p \
  "$CONFIG_PATH" "$REMOTE_DATA_DIR/deploy.json"

flyctl sprites exec -s "$KEEPER_SPRITE" --org "$FLY_ORG" -- \
  sh -c "sudo chown -R sprite:sprite $REMOTE_APP_DIR $REMOTE_DATA_DIR && sudo chmod 755 $REMOTE_APP_DIR/scripts/*.py && sudo chmod 600 $REMOTE_DATA_DIR/deploy.json"

flyctl sprites services register "$KEEPER_SPRITE" http --org "$FLY_ORG" \
  --port 8080 --protocol http --cwd "$REMOTE_APP_DIR" --restart always --state running \
  --description "Row 42 public demo UI and keeper HTTP API" \
  -- python3 -m row42.keeper_server --config "$REMOTE_DATA_DIR/deploy.json"

if [[ "$MAKE_PUBLIC" == "true" ]]; then
  flyctl sprites config update "$KEEPER_SPRITE" --org "$FLY_ORG" --url-auth public --yes
else
  flyctl sprites config update "$KEEPER_SPRITE" --org "$FLY_ORG" --url-auth sprite --yes
fi

echo "[provision] 6/7 Registering weekly Sprites 2 cron automation ($AUTOMATION_NAME)..."
flyctl sprites automations create "$KEEPER_SPRITE" "$AUTOMATION_NAME" --org "$FLY_ORG" \
  --cron "$CRON_EXPR" --timezone "$CRON_TZ" \
  --after sleep_if_woken --timeout 60s --exec --yes \
  -- python3 "$REMOTE_APP_DIR/scripts/run_drill.py" \
     --config "$REMOTE_DATA_DIR/deploy.json" --trigger cron --fixture ghost_wal_cp

echo "[provision] 7/7 Read-back verification..."
flyctl sprites info "$DRILL_SPRITE" --org "$FLY_ORG"
echo "---"
flyctl sprites info "$KEEPER_SPRITE" --org "$FLY_ORG"
echo "---"
flyctl sprites grants list --org "$FLY_ORG"
echo "---"
flyctl sprites automations list -s "$KEEPER_SPRITE" --org "$FLY_ORG"
echo "---"
flyctl sprites spend-limit "$KEEPER_SPRITE" --org "$FLY_ORG"
flyctl sprites spend-limit "$DRILL_SPRITE" --org "$FLY_ORG"
echo "[provision] Done."
