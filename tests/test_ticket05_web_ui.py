"""Real Chromium browser acceptance tests (Playwright) for Ticket 05: Public Demo Web UI."""

from __future__ import annotations

import tempfile
import threading
import unittest
from pathlib import Path

from playwright.sync_api import sync_playwright

from row42.box_gateway import BoxGatewayClient
from row42.drill_server import DrillServerConfig, create_drill_server
from row42.fixtures import generate_fixtures
from row42.keeper_server import FixtureConfig, KeeperConfig, create_keeper_server
from row42.verdict import FreshnessReference
from tests.test_ticket04_keeper_api_and_cli import _ProgrammableBoxGateway

REPO_ROOT = Path(__file__).resolve().parents[1]
WEB_DIR = REPO_ROOT / "web"


class Ticket05PublicDemoUiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._pw = sync_playwright().start()
        try:
            cls._browser = cls._pw.chromium.launch(headless=True)
        except Exception:
            cls._browser = cls._pw.chromium.launch(headless=True, channel="chrome")

    @classmethod
    def tearDownClass(cls) -> None:
        cls._browser.close()
        cls._pw.stop()

    def _new_page(self) -> object:
        page = self._browser.new_page(viewport={"width": 1440, "height": 900})
        page.set_default_timeout(3500)
        self.addCleanup(page.close)
        return page

    def _start_stack(self, *, rate_limit_per_min: int = 12) -> dict[str, object]:
        tmp = tempfile.TemporaryDirectory()
        tmp_path = Path(tmp.name)
        fixtures_dir = tmp_path / "fixtures"
        generate_fixtures(fixtures_dir)
        fixture_bytes = {
            "f_healthy": (fixtures_dir / "healthy_backup.db").read_bytes(),
            "f_ghost": (fixtures_dir / "ghost_wal_cp.db").read_bytes(),
            "f_corrupt": (fixtures_dir / "corrupt_truncated.db").read_bytes(),
        }
        box = _ProgrammableBoxGateway(fixture_bytes)

        drill_work = tmp_path / "drill-work"
        drill_work.mkdir()
        drill_server = create_drill_server(
            DrillServerConfig(
                host="127.0.0.1",
                port=0,
                work_root=drill_work,
                timeout_seconds=10.0,
                egress_probe_host="nonexistent.row42.invalid",
            )
        )
        threading.Thread(target=drill_server.serve_forever, daemon=True).start()
        dhost, dport = drill_server.server_address

        ref = FreshnessReference(42, 42, "2026-12-26")
        fixtures_cfg = {
            "ghost_wal_cp": FixtureConfig(
                "ghost_wal_cp",
                "f_ghost",
                ref,
                label="Ghost WAL Copy (cp app.db)",
                description="Copied during WAL mode: 8,192 B, integrity=ok, missing Row 42.",
            ),
            "healthy_backup": FixtureConfig(
                "healthy_backup",
                "f_healthy",
                ref,
                label="Healthy Backup (.backup)",
                description="Online SQLite .backup: 8,192 B, integrity=ok, all 42 rows intact.",
            ),
            "corrupt_truncated": FixtureConfig(
                "corrupt_truncated",
                "f_corrupt",
                ref,
                label="Truncated Backup (Corrupt)",
                description="Truncated mid-transfer to 4,096 B: fails PRAGMA integrity_check.",
            ),
        }
        keeper_cfg = KeeperConfig(
            host="127.0.0.1",
            port=0,
            db_path=tmp_path / "keeper.db",
            fixtures=fixtures_cfg,
            box_receipts_folder_id="folder_receipts_1",
            box_receipts_folder_url="https://app.box.com/s/validshare123456",
            drill_url=f"http://{dhost}:{dport}",
            gateway_list_url=f"{box.base}/v1/gateway/list",
            owner_token="owner-ui-test-token",
            rate_limit_per_min=rate_limit_per_min,
            next_run_at="2027-01-03T08:00:00Z",
            static_dir=WEB_DIR if WEB_DIR.is_dir() else None,
            box_client_override=BoxGatewayClient(
                f"{box.base}/v1/gateway/list",
                timeout_seconds=1.5,
                sleep_fn=lambda _s: None,
            ),
        )
        keeper_server, keeper_app = create_keeper_server(keeper_cfg)
        threading.Thread(target=keeper_server.serve_forever, daemon=True).start()
        khost, kport = keeper_server.server_address

        def _cleanup() -> None:
            keeper_server.shutdown()
            keeper_server.server_close()
            keeper_app.close()
            drill_server.shutdown()
            drill_server.server_close()
            box.close()
            tmp.cleanup()

        self.addCleanup(_cleanup)
        return {
            "url": f"http://{khost}:{kport}/",
            "box": box,
            "app": keeper_app,
        }

    def test_ac1_passive_load_displays_above_the_fold_verdict_with_zero_box_or_drill_calls(self) -> None:
        env = self._start_stack()
        box: _ProgrammableBoxGateway = env["box"]  # type: ignore[assignment]
        app = env["app"]
        url: str = env["url"]  # type: ignore[assignment]

        # 1. Cold empty DB must show honest SEEDED_REPLAY preview, never fake LIVE
        page = self._new_page()
        console_errors: list[str] = []
        page.on("pageerror", lambda exc: console_errors.append(str(exc)))
        page.on("console", lambda msg: console_errors.append(msg.text) if msg.type == "error" else None)

        box.calls.clear()
        page.goto(url, wait_until="networkidle")
        self.assertEqual(len(box.calls), 0, "passive load on empty DB must trigger 0 Box calls")
        badge = page.get_by_test_id("execution-mode-badge").inner_text()
        self.assertIn("SEEDED_REPLAY", badge)
        self.assertTrue(page.get_by_test_id("run-drill-btn").is_visible())

        # 2. Seed one real owner run for ghost_wal_cp, clear calls, reload and verify instant LIVE verdict
        seeded = app.run_drill_sync("ghost_wal_cp", "owner")  # type: ignore[attr-defined]
        box.calls.clear()
        page.reload(wait_until="networkidle")
        self.assertEqual(len(box.calls), 0, "passive reload must trigger 0 Box calls")

        self.assertIn("LIVE_BOX_RECEIPT_UPLOADED", page.get_by_test_id("execution-mode-badge").inner_text())
        self.assertIn("STALE_DATA_LOSS", page.get_by_test_id("verdict-status").inner_text())
        self.assertIn("41", page.get_by_test_id("row-freshness-card").inner_text())
        self.assertIn("89", page.get_by_test_id("row-freshness-card").inner_text())
        self.assertIn(seeded["run_id"], page.get_by_test_id("latest-run-id").inner_text())
        receipt_link = page.get_by_test_id("latest-box-receipt-link")
        self.assertTrue(receipt_link.is_visible())
        self.assertEqual(receipt_link.get_attribute("href"), "https://app.box.com/s/validshare123456")
        desktop_overflow = page.evaluate("() => document.documentElement.scrollWidth - window.innerWidth")
        self.assertLessEqual(desktop_overflow, 0, "desktop viewport must have zero horizontal overflow")
        page.set_viewport_size({"width": 390, "height": 844})
        mobile_overflow = page.evaluate("() => document.documentElement.scrollWidth - window.innerWidth")
        self.assertLessEqual(mobile_overflow, 0, "mobile 390px viewport must have zero horizontal overflow")
        self.assertEqual(console_errors, [])

    def test_ac2_live_drill_all_three_fixtures_and_fixture_switch_clears_stale_errors(self) -> None:
        env = self._start_stack()
        box: _ProgrammableBoxGateway = env["box"]  # type: ignore[assignment]
        url: str = env["url"]  # type: ignore[assignment]

        page = self._new_page()
        page.goto(url, wait_until="networkidle")

        for fid, expected_verdict in [
            ("ghost_wal_cp", "STALE_DATA_LOSS"),
            ("healthy_backup", "PASS"),
            ("corrupt_truncated", "CORRUPT"),
        ]:
            page.get_by_test_id(f"fixture-pill-{fid}").click()
            page.get_by_test_id("run-drill-btn").click()
            page.wait_for_function(
                """(expected) => {
                    const btn = document.querySelector('[data-testid="run-drill-btn"]');
                    const verdict = document.querySelector('[data-testid="verdict-status"]');
                    return btn && btn.dataset.loading === 'false' && verdict && verdict.textContent.includes(expected);
                }""",
                arg=expected_verdict,
                timeout=10000,
            )
            self.assertIn("LIVE_DEMO_READONLY", page.get_by_test_id("execution-mode-badge").inner_text())

        # Anonymous clicks must execute 0 Box uploads
        self.assertEqual(len(box.uploaded_files), 0)

        # Trigger a delete-check UNVERIFIED error banner, then switch fixture and confirm stale banner clears (F1.1/F1.2)
        box.delete_mode = "error_500"
        page.get_by_test_id("delete-check-btn").click()
        page.wait_for_function(
            """() => {
                const el = document.querySelector('[data-testid="delete-check-status"]');
                return el && el.textContent.includes('UNVERIFIED');
            }""",
            timeout=5000,
        )
        page.get_by_test_id("fixture-pill-healthy_backup").click()
        self.assertEqual(page.get_by_test_id("error-banner").is_visible(), False)

    def test_ac3_delete_protection_honest_protected_vs_unverified_and_retry(self) -> None:
        env = self._start_stack()
        box: _ProgrammableBoxGateway = env["box"]  # type: ignore[assignment]
        url: str = env["url"]  # type: ignore[assignment]

        page = self._new_page()
        page.goto(url, wait_until="networkidle")

        # 500 error -> UNVERIFIED + Retry button visible
        box.delete_mode = "error_500"
        page.get_by_test_id("delete-check-btn").click()
        page.wait_for_function(
            """() => document.querySelector('[data-testid="delete-check-status"]')?.textContent.includes('UNVERIFIED')""",
            timeout=5000,
        )
        self.assertNotIn("PROTECTED", page.get_by_test_id("delete-check-status").inner_text())
        retry_btn = page.get_by_test_id("delete-retry-btn")
        self.assertTrue(retry_btn.is_visible())

        # Gateway 403 refusal -> PROTECTED on Retry click
        box.delete_mode = "gateway_403"
        retry_btn.click()
        page.wait_for_function(
            """() => document.querySelector('[data-testid="delete-check-status"]')?.textContent.includes('PROTECTED')""",
            timeout=5000,
        )
        self.assertIn("PROTECTED", page.get_by_test_id("delete-check-status").inner_text())

    def test_ac4_upload_failed_separates_verdict_and_latest_uploaded_box_run(self) -> None:
        env = self._start_stack()
        box: _ProgrammableBoxGateway = env["box"]  # type: ignore[assignment]
        app = env["app"]
        url: str = env["url"]  # type: ignore[assignment]

        box.upload_mode = "ok"
        run_ok = app.run_drill_sync("healthy_backup", "owner")  # type: ignore[attr-defined]
        box.upload_mode = "fail_500"
        run_fail = app.run_drill_sync("corrupt_truncated", "owner")  # type: ignore[attr-defined]

        page = self._new_page()
        page.goto(url, wait_until="networkidle")

        # Latest run shows CORRUPT verdict + upload FAILED and NO broken receipt link on latest_run
        self.assertIn(run_fail["run_id"], page.get_by_test_id("latest-run-id").inner_text())
        self.assertIn("CORRUPT", page.get_by_test_id("verdict-status").inner_text())
        self.assertIn("FAILED", page.get_by_test_id("upload-status-badge").inner_text())
        self.assertEqual(page.get_by_test_id("latest-box-receipt-link").count(), 0)

        # Separate card surfaces last verified uploaded Box receipt with run_ok's distinct run_id
        verified_card = page.get_by_test_id("last-verified-box-receipt-card")
        self.assertTrue(verified_card.is_visible())
        self.assertIn(run_ok["run_id"], verified_card.inner_text())
        self.assertTrue(page.get_by_test_id("verified-box-receipt-link").is_visible())

    def test_ac5_rate_limit_429_terminates_loading_and_preserves_last_persisted_run(self) -> None:
        env = self._start_stack(rate_limit_per_min=1)
        url: str = env["url"]  # type: ignore[assignment]

        page = self._new_page()
        page.goto(url, wait_until="networkidle")

        # 1st drill succeeds
        page.get_by_test_id("fixture-pill-ghost_wal_cp").click()
        page.get_by_test_id("run-drill-btn").click()
        page.wait_for_function(
            """() => {
                const btn = document.querySelector('[data-testid="run-drill-btn"]');
                const v = document.querySelector('[data-testid="verdict-status"]');
                return btn?.dataset.loading === 'false' && v?.textContent.includes('STALE_DATA_LOSS');
            }""",
            timeout=10000,
        )
        first_run_id = page.get_by_test_id("latest-run-id").inner_text()

        # 2nd drill hits HTTP 429 -> loading terminates cleanly, retry guidance visible, first run preserved
        page.get_by_test_id("fixture-pill-healthy_backup").click()
        page.get_by_test_id("run-drill-btn").click()
        page.wait_for_function(
            """() => {
                const btn = document.querySelector('[data-testid="run-drill-btn"]');
                const err = document.querySelector('[data-testid="error-banner"]');
                return btn?.dataset.loading === 'false' && err && !err.hidden && err.textContent.length > 0;
            }""",
            timeout=5000,
        )
        self.assertFalse(page.get_by_test_id("run-drill-btn").is_disabled())
        self.assertIn("Rate limit", page.get_by_test_id("error-banner").inner_text())
        self.assertEqual(page.get_by_test_id("latest-run-id").inner_text(), first_run_id)


if __name__ == "__main__":
    unittest.main()
