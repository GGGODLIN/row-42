"""Deterministic synthetic SQLite WAL backup fixture generator."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import shutil
import sqlite3
import tempfile
from pathlib import Path
from typing import Any

from row42 import SCHEMA_VERSION

EXPECTED_ROW_COUNT = 42
EXPECTED_MAX_ID = 42
EXPECTED_NEWEST_DATE = "2026-12-26"
GHOST_NEWEST_DATE = "2026-09-28"
GHOST_ROW_COUNT = 41

FIXTURE_SPECS: dict[str, dict[str, str]] = {
    "ghost_wal_cp": {
        "filename": "ghost_wal_cp.db",
        "label": "Ghost WAL Copy (cp app.db)",
        "description": (
            "Copied with cp during WAL mode while a reader held a snapshot: "
            "8,192 B, fresh mtime, PRAGMA integrity_check = ok, yet silently missing Row 42."
        ),
    },
    "healthy_backup": {
        "filename": "healthy_backup.db",
        "label": "Healthy SQLite Backup (.backup)",
        "description": (
            "Captured via SQLite online backup API: 8,192 B, PRAGMA integrity_check = ok, "
            "all 42 committed rows through 2026-12-26 intact."
        ),
    },
    "corrupt_truncated": {
        "filename": "corrupt_truncated.db",
        "label": "Truncated SQLite Backup (Interrupted Transfer)",
        "description": (
            "Truncated mid-transfer to 4,096 B: fails PRAGMA integrity_check immediately."
        ),
    },
}


def _sha1_hex(path: Path) -> str:
    return hashlib.sha1(path.read_bytes()).hexdigest()


def _seed_entries(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE entries (
            id INTEGER PRIMARY KEY,
            title TEXT NOT NULL,
            amount_cents INTEGER NOT NULL,
            recorded_at TEXT NOT NULL
        )
        """
    )
    start = dt.date(2026, 8, 19)
    rows = []
    for i in range(1, GHOST_ROW_COUNT + 1):
        entry_date = (start + dt.timedelta(days=i - 1)).isoformat()
        rows.append((i, f"Ledger checkpoint entry #{i:02d}", 1000 * i, entry_date))
    assert rows[-1][3] == GHOST_NEWEST_DATE
    conn.executemany(
        "INSERT INTO entries (id, title, amount_cents, recorded_at) VALUES (?, ?, ?, ?)",
        rows,
    )
    conn.commit()


def generate_fixtures(out_dir: Path) -> dict[str, Any]:
    """Generate the 3 canonical synthetic SQLite fixtures and single-source manifest.json."""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    healthy_path = out_dir / FIXTURE_SPECS["healthy_backup"]["filename"]
    ghost_path = out_dir / FIXTURE_SPECS["ghost_wal_cp"]["filename"]
    corrupt_path = out_dir / FIXTURE_SPECS["corrupt_truncated"]["filename"]

    with tempfile.TemporaryDirectory(prefix="row42-gen-") as tmp_dir:
        live_path = Path(tmp_dir) / "live.db"
        writer = sqlite3.connect(live_path)
        reader: sqlite3.Connection | None = None
        try:
            writer.execute("PRAGMA page_size = 4096")
            writer.execute("PRAGMA journal_mode = WAL")
            _seed_entries(writer)
            # Flush rows 1..41 completely into the main DB file before opening a reader snapshot.
            writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")

            # Open an active read transaction so SQLite cannot checkpoint subsequent writes into live.db.
            reader = sqlite3.connect(live_path)
            reader.execute("BEGIN")
            reader.execute("SELECT COUNT(*) FROM entries").fetchone()

            # Commit Row 42: durable in live.db-wal, invisible to naive file copy of live.db.
            writer.execute(
                "INSERT INTO entries (id, title, amount_cents, recorded_at) VALUES (?, ?, ?, ?)",
                (
                    EXPECTED_MAX_ID,
                    "Row 42: Year-end reconciliation & tax reserve",
                    420000,
                    EXPECTED_NEWEST_DATE,
                ),
            )
            writer.commit()

            # 1. Naive file copy (`cp app.db`) — misses Row 42 while keeping integrity=ok & 8192B size.
            shutil.copy2(live_path, ghost_path)

            # 2. Proper online SQLite backup (`.backup`) — includes Row 42 atomically.
            if healthy_path.exists():
                healthy_path.unlink()
            dst = sqlite3.connect(healthy_path)
            try:
                writer.backup(dst)
            finally:
                dst.close()
        finally:
            if reader is not None:
                reader.close()
            writer.close()

    # 3. Truncated backup — first 4,096 bytes of healthy_backup.db (corrupt page structure).
    healthy_bytes = healthy_path.read_bytes()
    corrupt_path.write_bytes(healthy_bytes[:4096])

    freshness_ref = {
        "expected_row_count": EXPECTED_ROW_COUNT,
        "expected_max_id": EXPECTED_MAX_ID,
        "expected_newest_date": EXPECTED_NEWEST_DATE,
    }

    fixtures_meta: dict[str, Any] = {}
    for fixture_id, spec in FIXTURE_SPECS.items():
        path = out_dir / spec["filename"]
        fixtures_meta[fixture_id] = {
            "fixture_id": fixture_id,
            "filename": spec["filename"],
            "label": spec["label"],
            "description": spec["description"],
            "size_bytes": path.stat().st_size,
            "sha1": _sha1_hex(path),
            "freshness_reference": dict(freshness_ref),
        }

    manifest = {
        "schema_version": SCHEMA_VERSION,
        "fixtures": fixtures_meta,
    }
    (out_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return manifest
