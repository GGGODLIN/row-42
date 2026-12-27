# Row 42 — Ghost of Backups Past

**An authority-separated SQLite backup-restore verification agent on Fly.io Sprites 2 + Box Connector.**

- **Live Public Demo (no login required):** [https://row42-keeper-canis.sprites.app/](https://row42-keeper-canis.sprites.app/)
- **47-Second Real-Screen Walkthrough Video:** [https://youtu.be/vMcdm_soPR0](https://youtu.be/vMcdm_soPR0)
- **Scrubbed Live Status JSON:** [https://row42-keeper-canis.sprites.app/status.json](https://row42-keeper-canis.sprites.app/status.json)
- **Public View-Only Box Receipts Folder:** [https://app.box.com/s/5j4oi9y8y5zerjdr1qpdaoissijqqv4d](https://app.box.com/s/5j4oi9y8y5zerjdr1qpdaoissijqqv4d)
- **Permanent Timestamped Live-Run Archive (2026-12-27 UTC):** [docs/live-receipts-2026-12-27.json](/docs/live-receipts-2026-12-27.json)

---

## Who It's For & The Silent Failure It Catches

Personal developers and self-hosters who back up SQLite databases (`cp app.db`) to cloud storage like Box often check file timestamps, file size, or even `PRAGMA integrity_check = ok` and assume recovery is safe.

When SQLite runs in WAL mode with an active reader or uncheckpointed write-ahead log, copying `app.db` uploads a valid, fresh-timestamped database of the exact same byte size (`8,192 B`) that passes `PRAGMA integrity_check = ok` — while silently losing recently committed rows that only exist in `app.db-wal`.

**Row 42** runs scheduled and on-demand restore drills on two authority-separated **Fly.io Sprites 2** sandboxes:
1. It downloads the backup from Box through the keyless **Box Sprites Connector** (zero raw OAuth tokens or API keys inside either Sprite).
2. It ships the raw bytes over a **Sprites internal service grant** to an egress-locked second Sprite (`row42-drill`) with zero Connectors and a host-enforced deny-all outbound network policy.
3. It restores the database inside an isolated process group, verifies `PRAGMA integrity_check`, row count, newest row ID/date, outbound DNS/HTTP denial, and guest policy immutability (`403 network_policy_read_only`), computes a deterministic 4-state verdict (`PASS`, `STALE_DATA_LOSS`, `CORRUPT`, `INCONCLUSIVE`), and uploads a PII-scrubbed JSON receipt back to Box.

---

## Measured Comparison: Naive Backup Check vs. Row 42 Live Restore

All results below are real measurements captured on **2026-12-27 UTC** across live `row42-keeper` → `row42-drill` → Box Sprites Connector (see [docs/live-receipts-2026-12-27.json](/docs/live-receipts-2026-12-27.json) for full exported receipts):

| Synthetic Box Fixture | File Size | Naive Check (Box Upload + Size + `PRAGMA integrity_check`) | Row 42 Isolated Restore Verdict | Live Run ID & Timing |
|---|---:|---|---|---|
| `ghost_wal_cp.db` (`cp app.db` in WAL mode) | 8,192 B | **False Green** (upload ✓ · 8,192 B ✓ · `PRAGMA = ok` ✓) | **`STALE_DATA_LOSS`** — 41/42 rows, newest `2026-09-28` (**missing Row 42 / 89 days behind**) | `run_8735a2ca466d` (owner, `1,687 ms`) & `run_d72964724006` (cron, `3,366 ms`) |
| `healthy_backup.db` (SQLite `.backup` API) | 8,192 B | Green (upload ✓ · 8,192 B ✓ · `PRAGMA = ok` ✓) | **`PASS`** — 42/42 rows, newest `2026-12-26` (0 missing, 0 days lag) | `run_09e0617a20f3` (owner, `2,925 ms`, Box receipt uploaded) |
| `corrupt_truncated.db` (truncated transfer) | 4,096 B | Fails `PRAGMA` (`malformed`) | **`CORRUPT`** — halted on `PRAGMA integrity_check` failure | `run_af5523e68634` (owner, `1,561 ms`, Box receipt uploaded) |

Every live run above recorded:
- `keyless_env_token_count: 0` (zero Box credentials in `row42-keeper` or `row42-drill` process environment)
- `egress_blocked: true` (`row42-drill` cannot resolve external DNS or open outbound sockets)
- `policy_immutable_403: true` (`sprite-env policy network delete` inside `row42-drill` refused with `403 network_policy_read_only`)

Additionally, live delete-protection verification proved:
- All 3 owner runs (`run_09e0617a20f3`, `run_af5523e68634`, `run_8735a2ca466d`) recorded `delete_protection_status: "PROTECTED"` in [docs/live-receipts-2026-12-27.json](/docs/live-receipts-2026-12-27.json); headless weekly cron runs (`run_d72964724006`) leave `delete_protection_status: null` unless explicitly probed.
- Independent live `POST https://row42-keeper-canis.sprites.app/api/delete-check` (`{"fixture_id":"ghost_wal_cp"}`) returned `HTTP 200` with `{"fixture_id": "ghost_wal_cp", "status": "PROTECTED", "http_status": 403, "attribution": "gateway_policy"}` (auditing `DELETE /2.0/files/{file_id}` refusal with `request_id` in the SQLite `delete_checks` table).

### Verbatim Live Production `latest_run` (`GET https://row42-keeper-canis.sprites.app/status.json`)

```json
{
  "schema_version": 1,
  "run_id": "run_399ca996f1d2",
  "lifecycle_status": "completed",
  "fixture_id": "ghost_wal_cp",
  "trigger_source": "owner",
  "execution_mode": "LIVE_BOX_RECEIPT_UPLOADED",
  "captured_at": "2026-12-27T08:56:14Z",
  "integrity_ok": true,
  "row_count": 41,
  "expected_row_count": 42,
  "newest_row_date": "2026-09-28",
  "expected_newest_date": "2026-12-26",
  "missing_rows": 1,
  "lag_days": 89,
  "verdict": "STALE_DATA_LOSS",
  "upload_status": "uploaded",
  "receipt_filename": "receipt-run_399ca996f1d2.json",
  "egress_blocked": true,
  "policy_immutable_403": true,
  "delete_protection_status": null,
  "keyless_env_token_count": 0,
  "stage_timings_ms": { "download_ms": 1290, "drill_ms": 8492, "upload_ms": 927, "total_ms": 10716 },
  "gateway_summary": { "http_status": 201, "attribution": "box_upstream" },
  "drill_reachability": { "dns_ok": true, "tcp_ok": true, "health_ok": true, "connect_ms": 0 },
  "error_stage": null
}
```

And the exact 3-fixture comparison reproduced locally in `<2s` (`python3 scripts/repro_local.py`):

```text
=== Row 42 Local SQLite WAL Restore Reproduction ===
- ghost_wal_cp       |  8192 B | integrity_ok=True  | rows=  41/42 | newest=2026-09-28 | lag_days=  89 | verdict=STALE_DATA_LOSS
- healthy_backup     |  8192 B | integrity_ok=True  | rows=  42/42 | newest=2026-12-26 | lag_days=   0 | verdict=PASS
- corrupt_truncated  |  4096 B | integrity_ok=False | rows=None/42 | newest=      None | lag_days=None | verdict=CORRUPT
```

---

## Live Walkthrough Screenshots

| Catching Silent WAL Data Loss (`STALE_DATA_LOSS`) | Verified Online `.backup` Restore (`PASS`) |
|---|---|
| ![Hero verdict catching missing Row 42](https://raw.githubusercontent.com/GGGODLIN/row-42/main/docs/screenshots/01-hero-stale-data-loss.png) | ![Live healthy backup restore drill](https://raw.githubusercontent.com/GGGODLIN/row-42/main/docs/screenshots/02-live-pass-drill.png) |
| *Above-the-fold verdict: Box upload ✓ and `PRAGMA integrity_check = ok` ✓, yet isolated restore catches Row 42 missing (89 days behind).* | *Interactive public click runs a real keyless Box read and no-net restore (`42/42` rows, 0 Box writes) while preserving the last verified Box receipt.* |

| Live Two-Sprite Security Boundary Proofs | Logged-Out Box View-Only Receipts Folder |
|---|---|
| ![Two-Sprite security boundary proofs](https://raw.githubusercontent.com/GGGODLIN/row-42/main/docs/screenshots/03-security-boundary-proofs.png) | ![Public View-Only Box receipts folder](https://raw.githubusercontent.com/GGGODLIN/row-42/main/docs/screenshots/04-box-view-only-receipts.png) |
| *Live `DELETE` probe returns `PROTECTED · HTTP 403 (gateway_policy)` alongside `EGRESS LOCKED` (`DENY *`, `403 network_policy_read_only`) and `0 RAW TOKENS`.* | *Judges can inspect scrubbed `receipt-run_*.json` files uploaded by `row42-keeper` directly in Box without logging in.* |

---

## Two-Sprite Authority Separation Architecture

```text
+--------------------------+        Keyless Box Connector         +------------------------------+
|  Box (Synthetic Demo)    | <==================================> |  Sprite 1: row42-keeper      |
|  - row42-backups/        |  http://sprite.internal/v1/gateway/  |  - Label: keeper             |
|  - row42-receipts/       |  - 0 raw Box tokens in Sprite env    |  - Public UI (--url-auth     |
|    (View-Only shared)    |  - DELETE /2.0/files/{id} -> 403     |    public) + SQLite ledger   |
+--------------------------+                                      |  - Weekly cron automation    |
                                                                  |    (--after sleep_if_woken)  |
                                                                  +--------------+---------------+
                                                                                 |
                                                       Sprites Internal Service Grant
                                                       (keeper-to-drill -> drill-api :8081)
                                                       http://drill-api--row42-drill.sprite.internal
                                                                                 |
                                                                                 v
                                                                  +------------------------------+
                                                                  |  Sprite 2: row42-drill       |
                                                                  |  - Label: drill (private)    |
                                                                  |  - 0 Connectors (denied)     |
                                                                  |  - Egress policy: DENY *     |
                                                                  |  - Self policy edit -> 403   |
                                                                  |  - Isolated SQLite restore   |
                                                                  +------------------------------+
```

### Empirically Verified Security Boundaries (No Overclaiming)

1. **Keyless Connector Isolation**: `row42-keeper` resolves its Box gateway dynamically via `http://sprite.internal/v1/gateway/list` (no hardcoded `connection_id` or OAuth token). `row42-drill` receives `connections: []` and `restricted: sprite is missing required labels: keeper`.
2. **Observed Box Connector Write/Delete Boundary**:
   - `DELETE /2.0/files/{id}` → **Blocked by Fly Box Connector** (`HTTP 403`, `{"error":"endpoint is not supported by the Box connector"}`). Judges can re-verify this live via **"Verify Delete Protection (Synthetic Fixture)"**.
   - `POST /2.0/files/{id}/content` → **Blocked by Fly Box Connector** (`HTTP 403`).
   - `POST /upload/files/content` (new upload) and `POST /upload/files/{id}/content` (version upload under Box `root_readwrite`) → **Forwarded by Box Connector** (`HTTP 201`). Because Box requires `root_readwrite`, Row 42 enforces **0 Box writes for anonymous public clicks** (`/api/drills` and `/api/delete-check` are read/probe only; only weekly cron and Bearer-authenticated owner runs upload receipts to `row42-receipts/`).
3. **Host-Enforced Egress Lock on `row42-drill`**: Outbound internet access is blocked at the host boundary (`{"rules":[{"domain":"*","action":"deny"}]}`), `row42-keeper` still reaches `drill-api` over the internal service grant while deny-all egress is active, and guest attempts to delete the policy (`sprite-env policy network delete`) fail with `403 network_policy_read_only`.
4. **Public Abuse & Credit Protection**: Passive page loads (`GET /`, `GET /status.json`) wake only `row42-keeper` (never `row42-drill`), anonymous live drills are restricted to the 3 fixed synthetic fixture IDs with single-flight coalescing and a 6/min sliding-window rate limit (`HTTP 429` + `Retry-After`), both Sprites auto-sleep after 30s idle, and each Sprite has a `$0.45` monthly spend limit.

---

## Try It Locally in One Command (Zero Dependencies)

Requires only Python 3.10+ standard library (no `pip install`, no cloud credentials):

```bash
python3 scripts/repro_local.py
```

This generates the 3 synthetic SQLite WAL fixtures in a temporary directory, starts an isolated loopback `drill` server, executes all 3 restore drills, and prints the exact `STALE_DATA_LOSS` (`41/42` rows, `89` days behind despite `8,192 B` and `PRAGMA integrity_check = ok`), `PASS`, and `CORRUPT` verdicts.

### Run the Automated Test Suite (30 Tests, Conditional PBT `P1–P5` + Playwright UI)

```bash
python3 -W error::ResourceWarning -m unittest discover -s tests -v
```

- `tests/test_ticket02_fixtures_and_drill.py`: deterministic WAL fixture reproduction, payload/header validation, process-group timeout cleanup, stdlib-only check.
- `tests/test_ticket03_keeper_core.py`: verdict engine (`P1` 250-case PBT), strict allowlist PII/secret sanitizer (`P2` 150-case PBT + positive/negative controls), monotonic SQLite run lifecycle state machine (`P3` 120-sequence PBT + Bounded V1 + replay), drill contract v1 finite exhaustive matrix (`P5`).
- `tests/test_ticket04_keeper_api_and_cli.py`: dynamic Box gateway discovery, auth/allowlist/delete-honesty finite exhaustive matrix (`P4`), single-flight coalescing, `429`/`409` handling, `diagnose.py` and `run_drill.py` CLIs.
- `tests/test_ticket05_web_ui.py`: real Chromium Playwright acceptance across passive load, all 3 live fixtures, delete protection `PROTECTED`/`UNVERIFIED` + retry, `completed_upload_failed` receipt separation, `429` recovery, and desktop/mobile overflow checks.

---

## Deploy, Diagnose & Roll Back on Fly.io Sprites 2

1. Copy [config/deploy.example.json](/config/deploy.example.json) to a private local path (never commit runtime tokens), fill in your Box folder/file IDs, and connect the Box Sprites Connector in Fly Dashboard scoped to `name_prefix: row42-keeper` + `sprite_labels: ["keeper"]`.
2. Provision both Sprites, host-enforced deny-all egress, internal service grant, spend limits, public URL, and weekly cron automation:
   ```bash
   ./scripts/provision.sh --org <your-fly-org> --config /path/to/deploy.json
   ```
3. Run 3 AM operator diagnostics inside `row42-keeper` (`<60s`, scrubbed output):
   ```bash
   flyctl sprites exec -s row42-keeper --org <your-fly-org> -- \
     python3 /srv/row42/scripts/diagnose.py --latest --db /var/lib/row42/keeper.db
   ```
4. Preview or execute clean rollback:
   ```bash
   ./scripts/teardown.sh --org <your-fly-org> --dry-run
   ```

---

## Historical Capture Fallback Notice

Fly.io's cardless Free Plan `$1.00` welcome credit carries a 7-day validity window (expiring **2027-01-03** on the demo org). If the live Sprite URL is asleep behind a billing gate during late judging, all verified 2026-12-27 UTC live-run receipts remain permanently inspectable in [docs/live-receipts-2026-12-27.json](/docs/live-receipts-2026-12-27.json) and the [View-Only Box Receipts Folder](https://app.box.com/s/5j4oi9y8y5zerjdr1qpdaoissijqqv4d), and the entire SQLite WAL restore mechanism can be reproduced locally in `<2s` with `python3 scripts/repro_local.py`.

## License

[MIT](/LICENSE)
