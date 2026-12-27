const BOX_SHARED_LINK_RE = /^https:\/\/(?:[a-z0-9-]+\.)?app\.box\.com\/s\/[A-Za-z0-9]{8,64}$/;
const TERMINAL_LIFECYCLES = new Set([
  "completed",
  "completed_upload_failed",
  "failed",
  "interrupted",
]);
const POLL_INTERVAL_MS = 120;
const POLL_TIMEOUT_MS = 45000;
const REQUEST_TIMEOUT_MS = 15000;

const FIXTURE_DEFAULTS = [
  {
    fixture_id: "ghost_wal_cp",
    label: "Ghost WAL Copy (cp app.db)",
    description: "Copied during WAL mode: 8,192 B, integrity=ok, missing Row 42.",
  },
  {
    fixture_id: "healthy_backup",
    label: "Healthy Backup (.backup)",
    description: "Online SQLite .backup: 8,192 B, integrity=ok, all 42 rows intact.",
  },
  {
    fixture_id: "corrupt_truncated",
    label: "Truncated Backup (Corrupt)",
    description: "Truncated mid-transfer to 4,096 B: fails PRAGMA integrity_check.",
  },
];

export function buildSeededReplayRun() {
  return {
    schema_version: 1,
    run_id: "seeded-preview",
    lifecycle_status: "completed",
    fixture_id: "ghost_wal_cp",
    trigger_source: null,
    execution_mode: "SEEDED_REPLAY",
    captured_at: null,
    integrity_ok: true,
    row_count: 41,
    expected_row_count: 42,
    newest_row_date: "2026-09-28",
    expected_newest_date: "2026-12-26",
    missing_rows: 1,
    lag_days: 89,
    verdict: "STALE_DATA_LOSS",
    upload_status: null,
    receipt_filename: null,
    egress_blocked: null,
    policy_immutable_403: null,
    delete_protection_status: null,
    keyless_env_token_count: null,
    stage_timings_ms: { download_ms: null, drill_ms: null, upload_ms: null, total_ms: null },
    gateway_summary: { http_status: null, attribution: null },
    drill_reachability: { dns_ok: null, tcp_ok: null, health_ok: null, connect_ms: null },
    error_stage: null,
  };
}

export function sanitizeBoxHref(url) {
  if (typeof url === "string" && BOX_SHARED_LINK_RE.test(url)) {
    return url;
  }
  return null;
}

export function canShowBoxReceiptLink(run, boxFolderUrl) {
  if (!run || !sanitizeBoxHref(boxFolderUrl)) {
    return false;
  }
  return run.upload_status === "uploaded" || run.upload_status === "reconciled_existing";
}

export function computeStepStates(lifecycleStatus, errorStage) {
  const states = ["idle", "idle", "idle", "idle", "idle"];
  if (!lifecycleStatus) {
    return states;
  }
  if (lifecycleStatus === "created" || lifecycleStatus === "downloading") {
    states[0] = "active";
    return states;
  }
  if (lifecycleStatus === "drilling") {
    states[0] = "done";
    states[1] = "done";
    states[2] = "active";
    states[3] = "active";
    return states;
  }
  if (lifecycleStatus === "verdict_computed" || lifecycleStatus === "uploading") {
    return ["done", "done", "done", "done", "active"];
  }
  if (lifecycleStatus === "completed" || lifecycleStatus === "completed_upload_failed") {
    return ["done", "done", "done", "done", "done"];
  }
  if (lifecycleStatus === "failed" || lifecycleStatus === "interrupted") {
    const stageIndex = {
      created: 0,
      downloading: 0,
      drilling: 2,
      uploading: 4,
    }[errorStage] ?? 4;
    for (let i = 0; i < states.length; i += 1) {
      if (i < stageIndex) {
        states[i] = "done";
      } else if (i === stageIndex) {
        states[i] = "error";
      }
    }
    return states;
  }
  return states;
}

function formatUploadBadge(run) {
  if (!run || run.execution_mode === "SEEDED_REPLAY") {
    return { text: "OFFLINE REPLAY PREVIEW", state: "seeded" };
  }
  const map = {
    uploaded: { text: "BOX RECEIPT UPLOADED", state: "uploaded" },
    reconciled_existing: { text: "BOX RECEIPT RECONCILED", state: "reconciled_existing" },
    failed: { text: "UPLOAD FAILED", state: "failed" },
    skipped_by_policy: { text: "READ-ONLY · 0 BOX WRITES", state: "skipped_by_policy" },
    pending: { text: "UPLOAD PENDING", state: "pending" },
  };
  return map[run.upload_status] ?? { text: "NO RECEIPT UPLOAD", state: "seeded" };
}

function createReceiptAnchor(href, testId, label) {
  const anchor = document.createElement("a");
  anchor.className = "receipt-link-btn";
  anchor.dataset.testid = testId;
  anchor.href = href;
  anchor.target = "_blank";
  anchor.rel = "noopener noreferrer";
  anchor.textContent = label;
  return anchor;
}

const state = {
  fixtures: [...FIXTURE_DEFAULTS],
  selectedFixtureId: "ghost_wal_cp",
  userSelectedFixture: false,
  activeRun: null,
  latestUploadedBoxRun: null,
  boxReceiptsFolderUrl: null,
  schedule: null,
  drillLoading: false,
  drillLifecycle: null,
  drillErrorStage: null,
  drillSeq: 0,
  drillAbortController: null,
  deleteCheckLoading: false,
  deleteCheck: null,
  deleteSeq: 0,
  deleteAbortController: null,
  errors: {
    init: null,
    drill: null,
    deleteCheck: null,
  },
};

const dom = {
  errorBanner: document.querySelector('[data-testid="error-banner"]'),
  modeBadge: document.querySelector('[data-testid="execution-mode-badge"]'),
  verdictPanel: document.querySelector(".verdict-panel"),
  verdictStatus: document.querySelector('[data-testid="verdict-status"]'),
  uploadStatusBadge: document.querySelector('[data-testid="upload-status-badge"]'),
  latestRunId: document.querySelector('[data-testid="latest-run-id"]'),
  latestFixtureId: document.querySelector('[data-testid="latest-fixture-id"]'),
  latestCapturedAt: document.querySelector('[data-testid="latest-captured-at"]'),
  boxUploadCard: document.querySelector('[data-testid="box-upload-card"]'),
  boxUploadMark: document.querySelector('[data-testid="box-upload-mark"]'),
  boxUploadValue: document.querySelector('[data-testid="box-upload-value"]'),
  boxUploadDetail: document.querySelector('[data-testid="box-upload-detail"]'),
  integrityCard: document.querySelector('[data-testid="integrity-card"]'),
  integrityMark: document.querySelector('[data-testid="integrity-mark"]'),
  integrityValue: document.querySelector('[data-testid="integrity-value"]'),
  integrityDetail: document.querySelector('[data-testid="integrity-detail"]'),
  freshnessCard: document.querySelector('[data-testid="row-freshness-card"]'),
  freshnessMark: document.querySelector('[data-testid="freshness-mark"]'),
  freshnessValue: document.querySelector('[data-testid="freshness-value"]'),
  freshnessDetail: document.querySelector('[data-testid="freshness-detail"]'),
  latestReceiptSlot: document.querySelector('[data-testid="latest-receipt-slot"]'),
  verifiedCard: document.querySelector('[data-testid="last-verified-box-receipt-card"]'),
  verifiedRunId: document.querySelector('[data-testid="verified-run-id"]'),
  verifiedRunMeta: document.querySelector('[data-testid="verified-run-meta"]'),
  verifiedLinkSlot: document.querySelector('[data-testid="verified-receipt-link-slot"]'),
  fixtureList: document.querySelector('[data-testid="fixture-list"]'),
  runDrillBtn: document.querySelector('[data-testid="run-drill-btn"]'),
  runDrillLabel: document.querySelector('[data-testid="run-drill-label"]'),
  stepperItems: Array.from(document.querySelectorAll('[data-testid="drill-stepper"] .step-item')),
  deleteCheckBtn: document.querySelector('[data-testid="delete-check-btn"]'),
  deleteRetryBtn: document.querySelector('[data-testid="delete-retry-btn"]'),
  deleteCheckStatus: document.querySelector('[data-testid="delete-check-status"]'),
  deleteCheckDetail: document.querySelector('[data-testid="delete-check-detail"]'),
  egressProofStatus: document.querySelector('[data-testid="egress-proof-status"]'),
  egressProbeValue: document.querySelector('[data-testid="egress-probe-value"]'),
  policyImmutableValue: document.querySelector('[data-testid="policy-immutable-value"]'),
  keylessAuditStatus: document.querySelector('[data-testid="keyless-audit-status"]'),
  keylessTokenCount: document.querySelector('[data-testid="keyless-token-count"]'),
  scheduleNextRun: document.querySelector('[data-testid="schedule-next-run"]'),
  scheduleLastAttempt: document.querySelector('[data-testid="schedule-last-attempt"]'),
  scheduleLastSuccess: document.querySelector('[data-testid="schedule-last-success"]'),
  drillReachabilitySummary: document.querySelector('[data-testid="drill-reachability-summary"]'),
};

function renderErrorBanner() {
  const messages = [state.errors.drill, state.errors.deleteCheck, state.errors.init].filter(Boolean);
  if (messages.length > 0) {
    dom.errorBanner.textContent = messages.join(" | ");
    dom.errorBanner.hidden = false;
  } else {
    dom.errorBanner.textContent = "";
    dom.errorBanner.hidden = true;
  }
}

function renderFixturePills() {
  const existingButtons = new Map(
    Array.from(dom.fixtureList.querySelectorAll("button[data-fixture-id]")).map((btn) => [
      btn.dataset.fixtureId,
      btn,
    ])
  );
  const nextIds = new Set(state.fixtures.map((f) => f.fixture_id));
  for (const [fid, btn] of existingButtons.entries()) {
    if (!nextIds.has(fid)) {
      btn.remove();
      existingButtons.delete(fid);
    }
  }
  for (const fixture of state.fixtures) {
    const isSelected = fixture.fixture_id === state.selectedFixtureId;
    let btn = existingButtons.get(fixture.fixture_id);
    if (!btn) {
      btn = document.createElement("button");
      btn.type = "button";
      btn.dataset.testid = `fixture-pill-${fixture.fixture_id}`;
      btn.dataset.fixtureId = fixture.fixture_id;
      const name = document.createElement("span");
      name.className = "fixture-name";
      const desc = document.createElement("span");
      desc.className = "fixture-desc";
      btn.append(name, desc);
      dom.fixtureList.append(btn);
    }
    btn.classList.add("fixture-pill");
    btn.classList.toggle("is-selected", isSelected);
    btn.setAttribute("aria-pressed", isSelected ? "true" : "false");
    const nameEl = btn.querySelector(".fixture-name");
    const descEl = btn.querySelector(".fixture-desc");
    if (nameEl) {
      nameEl.textContent = fixture.label || fixture.fixture_id;
    }
    if (descEl) {
      descEl.textContent = fixture.description || "";
    }
  }
}

function renderVerdictHero(run) {
  const mode = run.execution_mode ?? "SEEDED_REPLAY";
  dom.modeBadge.textContent = mode;
  dom.modeBadge.dataset.mode = mode;

  const verdict = run.verdict ?? "INCONCLUSIVE";
  dom.verdictPanel.dataset.verdict = verdict;
  dom.verdictStatus.dataset.verdict = verdict;
  dom.verdictStatus.textContent = verdict;

  const uploadInfo = formatUploadBadge(run);
  dom.uploadStatusBadge.textContent = uploadInfo.text;
  dom.uploadStatusBadge.dataset.upload = uploadInfo.state;

  dom.latestRunId.textContent = run.run_id ?? "seeded-preview";
  dom.latestFixtureId.textContent = run.fixture_id ?? "ghost_wal_cp";
  dom.latestCapturedAt.textContent = run.captured_at ?? "No live run recorded yet";

  // 1. Box Upload card (distinguish pass / fail / unknown honestly)
  const downloadNotDone =
    (run.lifecycle_status === "failed" || run.lifecycle_status === "interrupted") &&
    (run.error_stage === "downloading" || run.error_stage === "created" || run.error_stage === null);
  const downloadInProgress =
    run.lifecycle_status === "created" || run.lifecycle_status === "downloading";
  if (downloadNotDone) {
    dom.boxUploadCard.dataset.state = "fail";
    dom.boxUploadMark.textContent = "✗";
    dom.boxUploadValue.textContent =
      run.lifecycle_status === "interrupted" ? "Download Interrupted" : "Download Failed";
    dom.boxUploadDetail.textContent = "Box Connector fetch did not complete";
  } else if (downloadInProgress) {
    dom.boxUploadCard.dataset.state = "warn";
    dom.boxUploadMark.textContent = "?";
    dom.boxUploadValue.textContent = "Fetching from Box…";
    dom.boxUploadDetail.textContent = `Box Connector reading ${run.fixture_id ?? "fixture"}`;
  } else {
    dom.boxUploadCard.dataset.state = "pass";
    dom.boxUploadMark.textContent = "✓";
    dom.boxUploadValue.textContent = "Present on Box";
    dom.boxUploadDetail.textContent = `Synthetic fixture · ${run.fixture_id ?? "ghost_wal_cp"}`;
  }

  // 2. PRAGMA integrity_check card
  if (run.integrity_ok === true) {
    dom.integrityCard.dataset.state = "pass";
    dom.integrityMark.textContent = "✓";
    dom.integrityValue.textContent = "ok";
    dom.integrityDetail.textContent = "SQLite header & B-tree passed PRAGMA";
  } else if (run.integrity_ok === false) {
    dom.integrityCard.dataset.state = "fail";
    dom.integrityMark.textContent = "✗";
    dom.integrityValue.textContent = "malformed";
    dom.integrityDetail.textContent = "PRAGMA integrity_check rejected file";
  } else {
    dom.integrityCard.dataset.state = "fail";
    dom.integrityMark.textContent = "?";
    dom.integrityValue.textContent = "unavailable";
    dom.integrityDetail.textContent = "Drill did not return PRAGMA result";
  }

  // 3. Row 42 Freshness card
  if (verdict === "PASS") {
    dom.freshnessCard.dataset.state = "pass";
    dom.freshnessMark.textContent = "✓";
    dom.freshnessValue.textContent = `${run.row_count ?? 42} / ${run.expected_row_count ?? 42} rows`;
    dom.freshnessDetail.textContent = `0 days lag · ${run.newest_row_date ?? "2026-12-26"} matches manifest`;
  } else if (verdict === "STALE_DATA_LOSS") {
    const actual = run.row_count ?? 41;
    const expected = run.expected_row_count ?? 42;
    const lag = run.lag_days ?? 89;
    const newest = run.newest_row_date ?? "2026-09-28";
    const expectedDate = run.expected_newest_date ?? "2026-12-26";
    dom.freshnessCard.dataset.state = "warn";
    dom.freshnessMark.textContent = "✗";
    dom.freshnessValue.textContent = `${actual} / ${expected} rows`;
    dom.freshnessDetail.textContent = `${lag} days behind · ${newest} vs ${expectedDate}`;
  } else if (verdict === "CORRUPT") {
    dom.freshnessCard.dataset.state = "fail";
    dom.freshnessMark.textContent = "✗";
    dom.freshnessValue.textContent = "Unreadable DB";
    dom.freshnessDetail.textContent = "Restore halted on corrupt SQLite file";
  } else {
    dom.freshnessCard.dataset.state = "warn";
    dom.freshnessMark.textContent = "?";
    dom.freshnessValue.textContent = `${run.row_count ?? "—"} rows`;
    dom.freshnessDetail.textContent = "Freshness reference unavailable";
  }

  // Receipt link ONLY mounted when upload_status is uploaded/reconciled_existing and valid URL exists
  dom.latestReceiptSlot.replaceChildren();
  const validHref = sanitizeBoxHref(state.boxReceiptsFolderUrl);
  if (canShowBoxReceiptLink(run, validHref)) {
    const label = run.receipt_filename
      ? `View Box Receipt (${run.receipt_filename})`
      : "View Box Receipt";
    dom.latestReceiptSlot.append(
      createReceiptAnchor(validHref, "latest-box-receipt-link", label)
    );
  }

  // Separate Last Verified Uploaded Box Receipt card when latest_uploaded_box_run is distinct
  const verifiedRun = state.latestUploadedBoxRun;
  const showSeparateVerified =
    verifiedRun !== null &&
    canShowBoxReceiptLink(verifiedRun, validHref) &&
    (!canShowBoxReceiptLink(run, validHref) || verifiedRun.run_id !== run.run_id);

  dom.verifiedLinkSlot.replaceChildren();
  if (showSeparateVerified) {
    dom.verifiedRunId.textContent = verifiedRun.run_id ?? "—";
    dom.verifiedRunMeta.textContent = `${verifiedRun.fixture_id ?? ""} · ${verifiedRun.verdict ?? ""} · ${verifiedRun.captured_at ?? ""}`;
    dom.verifiedLinkSlot.append(
      createReceiptAnchor(validHref, "verified-box-receipt-link", "View Verified Box Receipt")
    );
    dom.verifiedCard.hidden = false;
  } else {
    dom.verifiedCard.hidden = true;
  }
}

function renderStepper(run) {
  const lifecycle = state.drillLoading
    ? state.drillLifecycle ?? "created"
    : state.drillLifecycle ?? (run.execution_mode === "SEEDED_REPLAY" ? null : run.lifecycle_status);
  const errStage = state.drillLoading ? null : state.drillErrorStage ?? run.error_stage;
  const states = computeStepStates(lifecycle, errStage);
  dom.stepperItems.forEach((item, idx) => {
    item.dataset.state = states[idx] ?? "idle";
  });
}

function renderControls() {
  dom.runDrillBtn.dataset.loading = state.drillLoading ? "true" : "false";
  dom.runDrillBtn.disabled = state.drillLoading;
  dom.runDrillLabel.textContent = state.drillLoading
    ? "Running Live Restore Drill…"
    : "Run Live Restore Drill";
}

function renderSecurityProofs(run) {
  // 1. Delete protection status
  const liveDel = state.deleteCheck;
  const runDel = run.delete_protection_status;
  if (liveDel) {
    if (liveDel.status === "PROTECTED") {
      dom.deleteCheckStatus.dataset.state = "pass";
      const httpText = liveDel.http_status ? ` · HTTP ${liveDel.http_status}` : "";
      const attrText = liveDel.attribution ? ` (${liveDel.attribution})` : "";
      dom.deleteCheckStatus.textContent = `PROTECTED${httpText}${attrText}`;
      dom.deleteCheckDetail.textContent = `Verified gateway refusal on synthetic fixture ${liveDel.fixture_id}: Box Connector refused DELETE before reaching Box deletion.`;
      dom.deleteRetryBtn.hidden = true;
    } else {
      dom.deleteCheckStatus.dataset.state = "fail";
      const httpText = liveDel.http_status ? ` · HTTP ${liveDel.http_status}` : "";
      dom.deleteCheckStatus.textContent = `UNVERIFIED${httpText}`;
      dom.deleteCheckDetail.textContent = "Could not verify gateway refusal due to upstream error or timeout. Use Retry to test again.";
      dom.deleteRetryBtn.hidden = false;
    }
  } else if (runDel === "PROTECTED") {
    dom.deleteCheckStatus.dataset.state = "pass";
    dom.deleteCheckStatus.textContent = "PROTECTED";
    dom.deleteCheckDetail.textContent = "Last recorded probe observed verifiable Box Connector gateway refusal.";
    dom.deleteRetryBtn.hidden = true;
  } else if (runDel === "UNVERIFIED") {
    dom.deleteCheckStatus.dataset.state = "fail";
    dom.deleteCheckStatus.textContent = "UNVERIFIED";
    dom.deleteCheckDetail.textContent = "Last delete-protection probe was inconclusive. Use Retry to re-verify.";
    dom.deleteRetryBtn.hidden = false;
  } else {
    dom.deleteCheckStatus.dataset.state = "idle";
    dom.deleteCheckStatus.textContent = "NOT CHECKED";
    dom.deleteCheckDetail.textContent = "Sends DELETE to the selected synthetic Box fixture through the Sprites Box Connector. Renders PROTECTED only on verifiable gateway refusal.";
    dom.deleteRetryBtn.hidden = true;
  }
  dom.deleteCheckBtn.disabled = state.deleteCheckLoading;
  dom.deleteRetryBtn.disabled = state.deleteCheckLoading;

  // 2. Host-enforced egress lock
  if (run.egress_blocked === true) {
    dom.egressProofStatus.dataset.state = "pass";
    dom.egressProofStatus.textContent = "EGRESS LOCKED";
    dom.egressProbeValue.textContent = "Blocked (Could not resolve host)";
  } else if (run.egress_blocked === false) {
    dom.egressProofStatus.dataset.state = "fail";
    dom.egressProofStatus.textContent = "EGRESS OPEN";
    dom.egressProbeValue.textContent = "Outbound request reached network";
  } else {
    dom.egressProofStatus.dataset.state = "idle";
    dom.egressProofStatus.textContent = "PENDING LIVE DRILL";
    dom.egressProbeValue.textContent = "Run live drill to inspect";
  }

  if (run.policy_immutable_403 === true) {
    dom.policyImmutableValue.textContent = "Blocked (403 network_policy_read_only)";
  } else if (run.policy_immutable_403 === false) {
    dom.policyImmutableValue.textContent = "Not confirmed (guest CLI unavailable or non-403)";
  } else {
    dom.policyImmutableValue.textContent = "Run live drill to inspect";
  }

  // 3. Keyless audit (green ONLY when a live run explicitly measured 0 raw tokens)
  const tokenCount = run.keyless_env_token_count;
  if (tokenCount === 0 && run.execution_mode !== "SEEDED_REPLAY") {
    dom.keylessAuditStatus.dataset.state = "pass";
    dom.keylessAuditStatus.textContent = "0 RAW TOKENS";
    dom.keylessTokenCount.textContent = "0 raw Box tokens in env";
  } else if (typeof tokenCount === "number" && tokenCount > 0) {
    dom.keylessAuditStatus.dataset.state = "fail";
    dom.keylessAuditStatus.textContent = `${tokenCount} ENV TOKENS`;
    dom.keylessTokenCount.textContent = `${tokenCount} Box token vars found in env`;
  } else {
    dom.keylessAuditStatus.dataset.state = "idle";
    dom.keylessAuditStatus.textContent = "NOT VERIFIED";
    dom.keylessTokenCount.textContent =
      run.execution_mode === "SEEDED_REPLAY"
        ? "Run live drill to inspect"
        : "Env audit not measured on this run";
  }
}

function renderObservability(run) {
  const sched = state.schedule ?? {};
  dom.scheduleNextRun.textContent = sched.next_run_at ?? "Weekly cron (not set)";
  dom.scheduleLastAttempt.textContent = sched.last_attempt_at ?? "None yet";
  dom.scheduleLastSuccess.textContent = sched.last_success_at ?? "None yet";

  const reach = run.drill_reachability ?? {};
  if (reach.dns_ok === null || reach.dns_ok === undefined) {
    dom.drillReachabilitySummary.textContent = "Passive load (drill asleep)";
  } else {
    const dns = reach.dns_ok ? "DNS ✓" : "DNS ✗";
    const tcp = reach.tcp_ok ? "TCP ✓" : "TCP ✗";
    const health = reach.health_ok ? "Health ✓" : "Health ✗";
    const ms = typeof reach.connect_ms === "number" ? ` · ${reach.connect_ms} ms` : "";
    dom.drillReachabilitySummary.textContent = `${dns} ${tcp} ${health}${ms}`;
  }
}

function render() {
  const run = state.activeRun ?? buildSeededReplayRun();
  renderErrorBanner();
  renderFixturePills();
  renderVerdictHero(run);
  renderStepper(run);
  renderControls();
  renderSecurityProofs(run);
  renderObservability(run);
}

function handleFixtureSelect(fixtureId) {
  state.userSelectedFixture = true;
  state.selectedFixtureId = fixtureId;

  state.drillSeq += 1;
  if (state.drillAbortController) {
    state.drillAbortController.abort("fixture_switched");
    state.drillAbortController = null;
  }
  state.drillLoading = false;
  state.drillLifecycle = null;
  state.drillErrorStage = null;
  state.errors.drill = null;

  state.deleteSeq += 1;
  if (state.deleteAbortController) {
    state.deleteAbortController.abort("fixture_switched");
    state.deleteAbortController = null;
  }
  state.deleteCheckLoading = false;
  state.deleteCheck = null;
  state.errors.deleteCheck = null;
  render();
}

function sleep(ms, signal) {
  return new Promise((resolve) => {
    if (signal?.aborted) {
      resolve();
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    function onAbort() {
      clearTimeout(timer);
      resolve();
    }
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

async function fetchJsonWithTimeout(url, options, timeoutMs, externalSignal) {
  const controller = new AbortController();
  let timedOut = false;
  const onExternalAbort = () => controller.abort(externalSignal?.reason ?? "aborted");
  if (externalSignal) {
    if (externalSignal.aborted) {
      controller.abort(externalSignal.reason ?? "aborted");
    } else {
      externalSignal.addEventListener("abort", onExternalAbort, { once: true });
    }
  }
  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort("timeout");
  }, Math.max(1, timeoutMs));
  try {
    const res = await fetch(url, { ...(options ?? {}), signal: controller.signal });
    const jsonPromise = res.json().catch(() => ({}));
    const payload = await Promise.race([
      jsonPromise,
      new Promise((_, reject) => {
        if (controller.signal.aborted) {
          reject(new DOMException("Aborted", "AbortError"));
          return;
        }
        controller.signal.addEventListener(
          "abort",
          () => reject(new DOMException("Aborted", "AbortError")),
          { once: true }
        );
      }),
    ]);
    return { res, payload };
  } catch (err) {
    if (timedOut) {
      const timeoutErr = new Error("Request timed out");
      timeoutErr.code = "TIMEOUT";
      throw timeoutErr;
    }
    throw err;
  } finally {
    clearTimeout(timer);
    externalSignal?.removeEventListener("abort", onExternalAbort);
  }
}

async function fetchStatusPayload(timeoutMs = REQUEST_TIMEOUT_MS) {
  const { res, payload } = await fetchJsonWithTimeout(
    "/status.json",
    { cache: "no-store" },
    timeoutMs
  );
  if (!res.ok) {
    throw new Error(`status HTTP ${res.status}`);
  }
  return payload;
}

async function pollRunUntilTerminal(runId, mySeq, controller, { setLoading }) {
  const deadline = Date.now() + POLL_TIMEOUT_MS;
  while (Date.now() < deadline) {
    if (mySeq !== state.drillSeq || controller.signal.aborted) {
      return "aborted";
    }
    const remaining = deadline - Date.now();
    if (remaining <= 0) {
      break;
    }
    const stepTimeout = Math.max(100, Math.min(REQUEST_TIMEOUT_MS, remaining));
    let pollRes;
    let run;
    try {
      const fetched = await fetchJsonWithTimeout(
        `/api/runs/${encodeURIComponent(runId)}`,
        { cache: "no-store" },
        stepTimeout,
        controller.signal
      );
      pollRes = fetched.res;
      run = fetched.payload;
    } catch (err) {
      if (mySeq !== state.drillSeq || controller.signal.aborted) {
        return "aborted";
      }
      if (err?.code === "TIMEOUT" && Date.now() >= deadline) {
        break;
      }
      throw err;
    }
    if (mySeq !== state.drillSeq || controller.signal.aborted) {
      return "aborted";
    }
    if (pollRes.ok && run && typeof run === "object") {
      state.drillLifecycle = run.lifecycle_status;
      state.drillErrorStage = run.error_stage ?? null;
      if (TERMINAL_LIFECYCLES.has(run.lifecycle_status)) {
        state.activeRun = run;
        if (run.lifecycle_status === "failed" || run.lifecycle_status === "interrupted") {
          state.errors.drill = `Restore drill ${run.lifecycle_status} during ${run.error_stage ?? "execution"}. Inspect /status.json or retry.`;
        }
        if (setLoading) {
          state.drillLoading = false;
        }
        render();
        return "terminal";
      }
      render();
    }
    const waitMs = Math.min(POLL_INTERVAL_MS, Math.max(0, deadline - Date.now()));
    if (waitMs <= 0) {
      break;
    }
    await sleep(waitMs, controller.signal);
  }
  return "timeout";
}

async function runLiveDrill() {
  if (state.drillLoading) {
    return;
  }
  if (state.drillAbortController) {
    state.drillAbortController.abort("superseded");
  }
  const controller = new AbortController();
  state.drillAbortController = controller;
  state.drillSeq += 1;
  const mySeq = state.drillSeq;
  state.errors.drill = null;
  state.drillLoading = true;
  state.drillLifecycle = "created";
  state.drillErrorStage = null;
  render();

  try {
    const { res, payload } = await fetchJsonWithTimeout(
      "/api/drills",
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ fixture_id: state.selectedFixtureId }),
      },
      REQUEST_TIMEOUT_MS,
      controller.signal
    );
    if (mySeq !== state.drillSeq) {
      return;
    }

    if (res.status === 429) {
      const retryAfter = payload.retry_after_seconds ?? res.headers.get("Retry-After") ?? 60;
      if (payload.latest_run && typeof payload.latest_run === "object") {
        if (TERMINAL_LIFECYCLES.has(payload.latest_run.lifecycle_status)) {
          state.activeRun = payload.latest_run;
          state.drillLifecycle = null;
          state.drillErrorStage = null;
        } else if (!state.activeRun) {
          state.activeRun = payload.latest_run;
          state.drillLifecycle = payload.latest_run.lifecycle_status;
        } else {
          state.drillLifecycle = null;
        }
      } else {
        state.drillLifecycle = null;
      }
      state.errors.drill = `Rate limit reached — retry in ${retryAfter}s. Last persisted run remains shown below.`;
      state.drillLoading = false;
      render();
      return;
    }

    if (!res.ok || !payload.run_id) {
      state.errors.drill = `Unable to start restore drill (HTTP ${res.status}). Check /status.json or retry.`;
      state.drillLifecycle = null;
      state.drillLoading = false;
      render();
      return;
    }

    const runId = payload.run_id;
    state.drillLifecycle = payload.lifecycle_status ?? "created";
    render();

    const outcome = await pollRunUntilTerminal(runId, mySeq, controller, { setLoading: true });
    if (outcome === "timeout" && mySeq === state.drillSeq) {
      state.errors.drill = `Drill polling timed out after 45s for ${runId}. Click Run Live Restore Drill to retry or inspect /status.json.`;
      state.drillLifecycle = null;
      state.drillLoading = false;
      render();
    }
  } catch (err) {
    if (mySeq === state.drillSeq) {
      state.errors.drill =
        err?.code === "TIMEOUT"
          ? "Restore drill request timed out. Click Run Live Restore Drill to retry or inspect /status.json."
          : "Network error contacting keeper service. Retry when connectivity returns.";
      state.drillLifecycle = null;
      state.drillLoading = false;
      render();
    }
  } finally {
    if (mySeq === state.drillSeq) {
      if (state.drillAbortController === controller) {
        state.drillAbortController = null;
      }
      if (state.drillLoading) {
        state.drillLoading = false;
        render();
      }
    }
  }
}

async function runDeleteProtectionCheck() {
  if (state.deleteCheckLoading) {
    return;
  }
  if (state.deleteAbortController) {
    state.deleteAbortController.abort("superseded");
  }
  const controller = new AbortController();
  state.deleteAbortController = controller;
  state.deleteSeq += 1;
  const mySeq = state.deleteSeq;
  state.deleteCheckLoading = true;
  state.errors.deleteCheck = null;
  render();

  try {
    const { res, payload } = await fetchJsonWithTimeout(
      "/api/delete-check",
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ fixture_id: state.selectedFixtureId }),
      },
      REQUEST_TIMEOUT_MS,
      controller.signal
    );
    if (mySeq !== state.deleteSeq) {
      return;
    }
    if (res.status === 429) {
      const retryAfter = payload.retry_after_seconds ?? res.headers.get("Retry-After") ?? 60;
      state.deleteCheck = {
        fixture_id: state.selectedFixtureId,
        status: "UNVERIFIED",
        http_status: 429,
        attribution: "unknown",
      };
      state.errors.deleteCheck = `Rate limit reached for delete-protection check — retry in ${retryAfter}s.`;
    } else if (!res.ok) {
      state.deleteCheck = {
        fixture_id: state.selectedFixtureId,
        status: "UNVERIFIED",
        http_status: res.status,
        attribution: "unknown",
      };
      state.errors.deleteCheck = `Delete protection probe returned UNVERIFIED (HTTP ${res.status}). Retry to re-check gateway policy.`;
    } else {
      const verifiedStatus = payload.status === "PROTECTED" ? "PROTECTED" : "UNVERIFIED";
      state.deleteCheck = {
        fixture_id: payload.fixture_id ?? state.selectedFixtureId,
        status: verifiedStatus,
        http_status: payload.http_status ?? null,
        attribution: payload.attribution ?? "unknown",
      };
      if (verifiedStatus === "UNVERIFIED") {
        const codeLabel = payload.http_status ? `HTTP ${payload.http_status}` : "timeout/error";
        state.errors.deleteCheck = `Delete protection check returned UNVERIFIED (${codeLabel}). Gateway refusal was not verified — use Retry to re-probe.`;
      } else {
        state.errors.deleteCheck = null;
      }
    }
  } catch (err) {
    if (mySeq === state.deleteSeq) {
      state.deleteCheck = {
        fixture_id: state.selectedFixtureId,
        status: "UNVERIFIED",
        http_status: null,
        attribution: "unknown",
      };
      state.errors.deleteCheck =
        err?.code === "TIMEOUT"
          ? "Delete protection check timed out (UNVERIFIED). Use Retry to re-probe."
          : "Delete protection check returned UNVERIFIED (network error). Use Retry to re-probe.";
    }
  } finally {
    if (mySeq === state.deleteSeq) {
      if (state.deleteAbortController === controller) {
        state.deleteAbortController = null;
      }
      state.deleteCheckLoading = false;
      render();
    }
  }
}

async function init() {
  // Wire interactive controls immediately before any network fetch settles.
  dom.fixtureList.addEventListener("click", (event) => {
    const btn = event.target.closest("button[data-fixture-id]");
    if (btn && btn.dataset.fixtureId) {
      handleFixtureSelect(btn.dataset.fixtureId);
    }
  });
  dom.runDrillBtn.addEventListener("click", runLiveDrill);
  dom.deleteCheckBtn.addEventListener("click", runDeleteProtectionCheck);
  dom.deleteRetryBtn.addEventListener("click", runDeleteProtectionCheck);
  render();

  const initDrillSeq = state.drillSeq;

  try {
    const status = await fetchStatusPayload(REQUEST_TIMEOUT_MS);
    state.latestUploadedBoxRun = status.latest_uploaded_box_run ?? null;
    state.boxReceiptsFolderUrl = status.box_receipts_folder_url ?? null;
    state.schedule = status.schedule ?? null;
    state.errors.init = null;

    // Never overwrite a user-triggered drill that started while /status.json was in flight.
    if (state.drillSeq === initDrillSeq && !state.drillLoading) {
      state.activeRun = status.latest_run ?? null;
      const latest = status.latest_run;
      if (latest && latest.run_id && !TERMINAL_LIFECYCLES.has(latest.lifecycle_status)) {
        state.drillLifecycle = latest.lifecycle_status;
        render();
        const controller = new AbortController();
        state.drillAbortController = controller;
        try {
          const outcome = await pollRunUntilTerminal(latest.run_id, initDrillSeq, controller, {
            setLoading: false,
          });
          if (outcome === "terminal" && state.drillSeq === initDrillSeq) {
            try {
              const refreshed = await fetchStatusPayload(REQUEST_TIMEOUT_MS);
              if (state.drillSeq === initDrillSeq) {
                state.latestUploadedBoxRun = refreshed.latest_uploaded_box_run ?? state.latestUploadedBoxRun;
                state.schedule = refreshed.schedule ?? state.schedule;
                render();
              }
            } catch (_refreshErr) {
              // Keep terminal run already rendered.
            }
          }
        } catch (_pollErr) {
          // Leave snapshot visible if background read-only poll fails.
        } finally {
          if (state.drillAbortController === controller) {
            state.drillAbortController = null;
          }
        }
        return;
      }
    }
    render();
  } catch (_err) {
    if (state.drillSeq === initDrillSeq && !state.activeRun) {
      state.errors.init = "Unable to load /status.json — displaying offline SEEDED_REPLAY preview.";
      render();
    }
  }
}

init();
