# Row 42 — Ghost of Backups Past (Fly.io Hack-mas 2026 Submission)

## Who It's For

**Solo developers, indie hackers, and self-hosters** who back up SQLite databases (`cp app.db` or scheduled sync scripts) to cloud storage like Box and assume that a fresh timestamp, matching byte size, and `PRAGMA integrity_check = ok` mean their data can be restored.

When SQLite runs in WAL mode with an active reader or uncheckpointed write-ahead log, copying `app.db` uploads a valid `8,192 B` file whose header and B-tree pass `PRAGMA integrity_check = ok` — while silently losing newly committed rows still sitting in `app.db-wal` (in the synthetic demo, Row 42 is missing, leaving the backup 89 days behind).

## What Row 42 Does

**Row 42** is a personal restore-verification agent built across **two authority-separated Fly.io Sprites 2 sandboxes** and the **keyless Box Sprites Connector**:

1. **Sprite 1 (`row42-keeper`, label `keeper`)** wakes on a weekly Sprites 2 cron schedule (`0 9 * * 0`, `America/Los_Angeles`, `--after sleep_if_woken`) or on-demand via the public demo URL, downloads a SQLite backup from Box through `http://sprite.internal/v1/gateway/` with **zero raw Box tokens inside either Sprite**, and never deletes Box files or alters Box sharing permissions (the optional delete-protection button sends a synthetic `DELETE` probe specifically to prove Fly's Box Connector refuses it with `HTTP 403`).
2. **Sprite 2 (`row42-drill`, label `drill`, private)** holds **zero Connectors** and a **host-enforced deny-all egress policy (`{"rules":[{"domain":"*","action":"deny"}]}`)**. `row42-keeper` sends the raw backup bytes over a Sprites internal service grant (`keeper-to-drill`).
3. Inside an isolated temporary workspace and process group, `row42-drill` runs `PRAGMA integrity_check`, verifies row count and newest row date, proves outbound DNS/HTTP is blocked and guest policy mutation is refused (`403 network_policy_read_only`), and returns a deterministic 4-state verdict (`PASS`, `STALE_DATA_LOSS`, `CORRUPT`, or `INCONCLUSIVE`).
4. For scheduled weekly cron and authenticated owner runs, `row42-keeper` uploads a PII-scrubbed JSON receipt back to a View-Only shared Box folder (`row42-receipts/`). Anonymous public visitors can trigger real keyless Box downloads, isolated no-net restores, and live `DELETE /2.0/files/{id}` gateway-refusal proofs with **0 Box writes**.

## Screenshot Gallery (Absolute URLs)

1. **Catching Silent WAL Data Loss (`STALE_DATA_LOSS`)** — `ghost_wal_cp.db` passes Box upload (`8,192 B`) and `PRAGMA integrity_check = ok`, yet isolated restore proves Row 42 is missing (41/42 rows, 89 days behind).  
   ![Row 42 hero verdict catching missing Row 42](https://raw.githubusercontent.com/GGGODLIN/row-42/main/docs/screenshots/01-hero-stale-data-loss.png)
2. **Verified Online `.backup` Restore (`PASS`)** — Clicking "Run Live Restore Drill" on `Healthy Backup (.backup)` executes a real keyless Box download and no-net restore (`42/42` rows, 0 days lag, 0 Box writes) while preserving the last uploaded Box receipt.  
   ![Row 42 live PASS restore drill](https://raw.githubusercontent.com/GGGODLIN/row-42/main/docs/screenshots/02-live-pass-drill.png)
3. **Live Two-Sprite Security Boundary Proofs** — One click sends `DELETE` through Fly's Box Connector and proves `PROTECTED · HTTP 403 (gateway_policy)`, paired with `EGRESS LOCKED` (`DENY *` + `403 network_policy_read_only`) and `0 RAW TOKENS`.  
   ![Row 42 security boundary proofs](https://raw.githubusercontent.com/GGGODLIN/row-42/main/docs/screenshots/03-security-boundary-proofs.png)
4. **Logged-Out Box View-Only Receipts Folder** — Judges can open the View-Only Box shared folder without signing in and inspect `receipt-run_*.json` receipts uploaded by `row42-keeper`.  
   ![Row 42 Box View-Only receipts folder](https://raw.githubusercontent.com/GGGODLIN/row-42/main/docs/screenshots/04-box-view-only-receipts.png)

---

## Hack-mas Google Form Field Answers

- **What is your agent called?**  
  `Row 42 — Ghost of Backups Past`
- **What does your agent do? (A sentence or two is perfect.)**  
  `Row 42 is an authority-separated SQLite backup-restore verification agent that pulls backups from Box through Fly's keyless Box Connector on one Sprite and restores them inside a second egress-locked, zero-Connector Sprite to catch silent WAL data loss that passes file-size checks and PRAGMA integrity_check = ok. Scheduled runs upload scrubbed JSON receipts back to Box, while public demo clicks run live keyless reads, isolated restores, and live HTTP 403 Box delete-protection proofs with zero Box writes.`
- **Which Sprites connector (or connectors) did you use?**  
  `Box (Sprites Connector scoped to label "keeper" on row42-keeper; denied on row42-drill)`
- **Link to your code (public GitHub repo):**  
  `https://github.com/GGGODLIN/row-42`
- **Link to your demo (public Sprite URL):**  
  `https://row42-keeper-canis.sprites.app/`
- **Is there anything else you'd like the judges to know?**  
  `Targeting Grand Prize + Box Partner Prize. 47-second real-screen walkthrough video: https://youtu.be/vMcdm_soPR0 . Built from scratch during Hack-mas with zero third-party runtime dependencies (Python 3 stdlib + vanilla HTML/CSS/JS, 30 automated tests including Conditional PBT P1-P5 and real Chromium Playwright UI acceptance). Public View-Only Box receipts folder (no login required): https://app.box.com/s/5j4oi9y8y5zerjdr1qpdaoissijqqv4d . Note on Fly.io Free Plan billing: the cardless $1.00 welcome credit on the demo org expires Jan 3, 2027 — if the live Sprite URL is gated during Jan 4-7 judging, permanent timestamped 2026-12-27 UTC live-run receipts live in docs/live-receipts-2026-12-27.json + the Box View-Only folder, and the entire WAL failure & isolated restore reproduces locally in <2s with "python3 scripts/repro_local.py".`

---

## Social Post Draft (`@flydotio` Tag Required by Rules)

> Built **Row 42** for @flydotio Hack-mas — an authority-separated SQLite backup-restore agent on 2 Sprites + the keyless Box Connector.
>
> `cp app.db` in SQLite WAL mode uploads an 8,192 B file that passes `PRAGMA integrity_check = ok` while silently losing the latest committed row (Row 42, leaving the backup 89 days behind) sitting in `-wal`.
>
> Row 42 splits trust across two Sprites:
> - `row42-keeper`: keyless Box Connector (`0` raw tokens, `DELETE` refused with `403 gateway_policy`)
> - `row42-drill`: `0` Connectors, host-enforced `DENY *` egress (`403 network_policy_read_only`), isolated SQLite restore
>
> Live public demo (no login): https://row42-keeper-canis.sprites.app/
> 47s walkthrough video: https://youtu.be/vMcdm_soPR0
> Code (zero runtime deps, 30 tests): https://github.com/GGGODLIN/row-42
> Box View-Only receipts: https://app.box.com/s/5j4oi9y8y5zerjdr1qpdaoissijqqv4d
