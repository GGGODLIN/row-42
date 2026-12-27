"""Real Chromium browser acceptance tests (Playwright) for Ticket 05: Public Demo Web UI."""

from __future__ import annotations

import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any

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
            "ghost_wal_cp": FixtureConfig("ghost_wal_cp", "f_ghost", ref),
            "healthy_backup": FixtureConfig("healthy_backup", "f_healthy", ref),
            "corrupt_truncated": FixtureConfig("corrupt_truncated", "f_corrupt", ref),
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
        drill_calls = {"count": 0}
        orig_exec = keeper_app.drill.execute_drill

        def _count_drill(run_id: str, payload: bytes, **kwargs: Any) -> Any:
            drill_calls["count"] += 1
            return orig_exec(run_id, payload, **kwargs)

        keeper_app.drill.execute_drill = _count_drill  # type: ignore[method-assign]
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
            "drill_calls": drill_calls,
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

        # 2. Seed one real owner run for ghost_wal_cp, clear calls, reload and verify instant LIVE verdict (<1s, above fold, 0 drill calls)
        drill_calls: dict[str, int] = env["drill_calls"]  # type: ignore[assignment]
        seeded = app.run_drill_sync("ghost_wal_cp", "owner")  # type: ignore[attr-defined]
        box.calls.clear()
        drill_calls["count"] = 0
        t0 = time.monotonic()
        page.reload(wait_until="domcontentloaded")
        page.wait_for_function(
            """() => document.querySelector('[data-testid="execution-mode-badge"]')?.textContent.includes('LIVE_BOX_RECEIPT_UPLOADED')""",
            timeout=1000,
        )
        self.assertLess(time.monotonic() - t0, 1.0, "canonical verdict must render within 1s")
        self.assertEqual(len(box.calls), 0, "passive reload must trigger 0 Box calls")
        self.assertEqual(drill_calls["count"], 0, "passive reload must trigger 0 drill calls")
        hero_box = page.locator(".verdict-panel").bounding_box()
        assert hero_box is not None
        self.assertLessEqual(hero_box["y"] + hero_box["height"], 900, "verdict hero must fit above the 900px fold")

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

    def test_review_regressions_timeouts_races_honesty_429_polling_errors_and_focus(self) -> None:
        # JS-01: Stalled /api/runs/* and /api/delete-check terminate cleanly via AbortController when clock advances 46s
        env1 = self._start_stack()
        page1 = self._new_page()
        page1.clock.install()
        page1.route("**/api/runs/*", lambda route: None)  # intentionally never fulfills
        page1.route("**/api/delete-check", lambda route: None)
        page1.goto(env1["url"], wait_until="domcontentloaded")  # type: ignore[arg-type]
        page1.wait_for_function("""() => document.querySelector('[data-testid="run-drill-btn"]') !== null""")
        page1.get_by_test_id("run-drill-btn").click()
        page1.get_by_test_id("delete-check-btn").click()
        page1.wait_for_function(
            """() => document.querySelector('[data-testid="run-drill-btn"]')?.dataset.loading === 'true'"""
        )
        page1.clock.fast_forward(46000)
        page1.wait_for_function(
            """() => {
                const dBtn = document.querySelector('[data-testid="run-drill-btn"]');
                const delBtn = document.querySelector('[data-testid="delete-check-btn"]');
                const retry = document.querySelector('[data-testid="delete-retry-btn"]');
                const delSt = document.querySelector('[data-testid="delete-check-status"]');
                const err = document.querySelector('[data-testid="error-banner"]');
                return dBtn?.dataset.loading === 'false' && !dBtn.disabled
                    && !delBtn.disabled && retry && !retry.hidden
                    && delSt?.textContent.includes('UNVERIFIED')
                    && err && !err.hidden;
            }""",
            timeout=5000,
        )
        page1.unroute_all(behavior="ignoreErrors")

        # JS-02: Delayed /status.json neither blocks fixture selection nor clobbers newer drill run
        env2 = self._start_stack()
        env2["app"].run_drill_sync("corrupt_truncated", "owner")  # type: ignore[attr-defined]
        page2 = self._new_page()
        status_release = threading.Event()

        def _delay_status(route: Any) -> None:
            status_release.wait(timeout=3.0)
            route.continue_()

        page2.route("**/status.json", _delay_status)
        page2.goto(env2["url"], wait_until="domcontentloaded")  # type: ignore[arg-type]
        page2.get_by_test_id("fixture-pill-healthy_backup").click()
        page2.get_by_test_id("run-drill-btn").click()
        page2.wait_for_function(
            """() => {
                const btn = document.querySelector('[data-testid="run-drill-btn"]');
                const v = document.querySelector('[data-testid="verdict-status"]');
                return btn?.dataset.loading === 'false' && v?.textContent.includes('PASS');
            }""",
            timeout=8000,
        )
        healthy_run_id = page2.get_by_test_id("latest-run-id").inner_text()
        status_release.set()
        page2.wait_for_timeout(300)
        self.assertEqual(page2.get_by_test_id("latest-run-id").inner_text(), healthy_run_id)
        self.assertIn("PASS", page2.get_by_test_id("verdict-status").inner_text())
        page2.unroute_all(behavior="ignoreErrors")

        # JS-03 & JS-09: Switching fixture mid-download aborts old drill & observes active stepper step
        env3 = self._start_stack()
        box3: _ProgrammableBoxGateway = env3["box"]  # type: ignore[assignment]
        gate3 = threading.Event()
        started3 = threading.Event()
        box3.download_gate = gate3
        box3.download_started = started3
        box3.download_500_remaining = 5
        page3 = self._new_page()
        page3.goto(env3["url"], wait_until="networkidle")  # type: ignore[arg-type]
        page3.get_by_test_id("fixture-pill-healthy_backup").click()
        page3.get_by_test_id("run-drill-btn").click()
        self.assertTrue(started3.wait(timeout=5.0))
        # Intermediate stepper step 1 must be active while downloading
        page3.wait_for_function(
            """() => document.querySelector('[data-testid="drill-stepper"] [data-step="1"]')?.dataset.state === 'active'""",
            timeout=3000,
        )
        # Switch fixture to corrupt mid-flight -> loading clears immediately & late Healthy failure does NOT overwrite
        page3.get_by_test_id("fixture-pill-corrupt_truncated").click()
        self.assertFalse(page3.get_by_test_id("run-drill-btn").is_disabled())
        gate3.set()
        page3.wait_for_timeout(400)
        box3.download_gate = None
        box3.download_started = None
        box3.download_500_remaining = 0
        self.assertEqual(page3.get_by_test_id("error-banner").is_visible(), False)
        self.assertNotEqual(page3.get_by_test_id("latest-fixture-id").inner_text(), "healthy_backup")

        # JS-04: Interrupted download shows Download Interrupted + NOT VERIFIED (never green Present/0 RAW TOKENS)
        env4 = self._start_stack()
        app4 = env4["app"]
        app4.ledger.create_run("run_int_dl", "owner", "ghost_wal_cp", "f_ghost")  # type: ignore[attr-defined]
        app4.ledger.mark_downloading("run_int_dl")  # type: ignore[attr-defined]
        app4.ledger.reconcile_orphans_on_startup()  # type: ignore[attr-defined]
        page4 = self._new_page()
        page4.goto(env4["url"], wait_until="networkidle")  # type: ignore[arg-type]
        self.assertEqual(page4.get_by_test_id("box-upload-card").get_attribute("data-state"), "fail")
        self.assertIn("Interrupted", page4.get_by_test_id("box-upload-value").inner_text())
        self.assertEqual(page4.get_by_test_id("keyless-audit-status").get_attribute("data-state"), "idle")
        self.assertIn("NOT VERIFIED", page4.get_by_test_id("keyless-audit-status").inner_text())

        # JS-05 & JS-07: 429 adopts newer server latest_run & delete-check success preserves drill 429 error
        env5 = self._start_stack(rate_limit_per_min=1)
        app5 = env5["app"]
        app5.run_drill_sync("ghost_wal_cp", "owner")  # type: ignore[attr-defined]
        page5 = self._new_page()
        page5.goto(env5["url"], wait_until="networkidle")  # type: ignore[arg-type]
        self.assertIn("STALE_DATA_LOSS", page5.get_by_test_id("verdict-status").inner_text())
        # Visitor B runs Healthy and exhausts anonymous quota
        newer_ok = app5.run_drill_sync("healthy_backup", "owner")  # type: ignore[attr-defined]
        app5._drill_limiter.allow()  # type: ignore[attr-defined]
        # Trigger 429 on A -> hero updates to newer_ok PASS
        page5.get_by_test_id("run-drill-btn").click()
        page5.wait_for_function(
            """(rid) => document.querySelector('[data-testid="latest-run-id"]')?.textContent === rid""",
            arg=newer_ok["run_id"],
            timeout=5000,
        )
        self.assertIn("PASS", page5.get_by_test_id("verdict-status").inner_text())
        self.assertIn("Rate limit", page5.get_by_test_id("error-banner").inner_text())
        # Delete-check succeeding must NOT clear the active drill 429 error (JS-07)
        page5.get_by_test_id("delete-check-btn").click()
        page5.wait_for_function(
            """() => document.querySelector('[data-testid="delete-check-status"]')?.textContent.includes('PROTECTED')""",
            timeout=5000,
        )
        self.assertIn("Rate limit", page5.get_by_test_id("error-banner").inner_text())

        # JS-06 & JS-08 & S5 & S6: Non-terminal latest_run on init keeps prior verified verdict on hero
        # while resuming read-only poll; Step 2 only marks done once health_ok=true; Space keeps focus
        env6 = self._start_stack()
        box6: _ProgrammableBoxGateway = env6["box"]  # type: ignore[assignment]
        app6 = env6["app"]
        # Seed a verified uploaded Box receipt first (STALE_DATA_LOSS)
        verified_prior = app6.run_drill_sync("ghost_wal_cp", "owner")  # type: ignore[attr-defined]
        gate6 = threading.Event()
        started6 = threading.Event()
        box6.download_gate = gate6
        box6.download_started = started6
        # Start background drill on server before visitor opens page
        app6.trigger_anonymous_drill("healthy_backup")  # type: ignore[attr-defined]
        self.assertTrue(started6.wait(timeout=5.0))
        page6 = self._new_page()
        page6.goto(env6["url"], wait_until="domcontentloaded")  # type: ignore[arg-type]
        # S6: Above-the-fold hero must show verified_prior STALE_DATA_LOSS (NOT INCONCLUSIVE) while new drill runs
        page6.wait_for_function(
            """(rid) => document.querySelector('[data-testid="latest-run-id"]')?.textContent === rid""",
            arg=verified_prior["run_id"],
            timeout=5000,
        )
        self.assertIn("STALE_DATA_LOSS", page6.get_by_test_id("verdict-status").inner_text())
        # S5: Verify computeStepStates keeps Step 2 active while drilling before health_ok=true
        step_states = page6.evaluate(
            """async () => {
                const mod = await import('/static/app.js');
                return {
                    preHealth: mod.computeStepStates('drilling', null, { dns_ok: true, tcp_ok: true, health_ok: false }),
                    postHealth: mod.computeStepStates('drilling', null, { dns_ok: true, tcp_ok: true, health_ok: true }),
                };
            }"""
        )
        self.assertEqual(step_states["preHealth"], ["done", "active", "idle", "idle", "idle"])
        self.assertEqual(step_states["postHealth"], ["done", "done", "active", "active", "idle"])
        # Release download -> passive visitor automatically polls GET /api/runs/<id> to terminal PASS (JS-06)
        gate6.set()
        page6.wait_for_function(
            """() => document.querySelector('[data-testid="verdict-status"]')?.textContent.includes('PASS')""",
            timeout=8000,
        )
        box6.download_gate = None
        box6.download_started = None
        # Check JS-08 ARIA group role & keyboard focus retention after Space selection
        self.assertEqual(page6.get_by_test_id("fixture-list").get_attribute("role"), "group")
        pill = page6.get_by_test_id("fixture-pill-healthy_backup")
        pill.focus()
        page6.keyboard.press("Space")
        focused_tid = page6.evaluate("() => document.activeElement?.getAttribute('data-testid')")
        self.assertEqual(focused_tid, "fixture-pill-healthy_backup")


if __name__ == "__main__":
    unittest.main()
