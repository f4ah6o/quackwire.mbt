import { createQuackWireRuntime } from './runtime.js';

export const SQL_PRESETS = {
  summary: `SELECT
  subsystem,
  COUNT(*) AS samples,
  COUNT(metric) AS valid_pts,
  ROUND(AVG(metric), 2) AS mean_val,
  ROUND(MAX(metric), 2) AS peak_val,
  SUM(CASE WHEN is_fault THEN 1 ELSE 0 END) AS faults
FROM telemetry
GROUP BY subsystem
ORDER BY subsystem;`,

  macro: `CREATE OR REPLACE MACRO anomaly_band(val, mu, sd) AS
  CASE
    WHEN val IS NULL THEN 'SENSOR_NULL'
    WHEN zscore(val, mu, sd) >= 1.8 THEN 'HIGH_SPIKE'
    ELSE 'NOMINAL'
  END;

SELECT
  ts_ms,
  subsystem,
  ROUND(metric, 2) AS temp_c,
  zscore(metric, 80.0, 11.5) AS z_idx,
  anomaly_band(metric, 80.0, 11.5) AS band
FROM telemetry
WHERE channel_id = 0
ORDER BY ts_ms DESC
LIMIT 12;`,

  percent: `SELECT
  ts_ms,
  stream_id,
  subsystem,
  ROUND(metric, 2) AS peak_metric,
  ROUND(aux, 1) AS thrust_kn
FROM telemetry
WHERE metric IS NOT NULL
ORDER BY metric DESC
LIMIT 5%;`,

  recursive: `WITH RECURSIVE wire_chain(step_no, seq_id, ts_ms, kind, credit_kb) AS (
  SELECT 1, seq, ts_ms, kind, kb(credit_limit)
  FROM qmux_events
  WHERE seq = 1
  UNION ALL
  SELECT c.step_no + 1, e.seq, e.ts_ms, e.kind, kb(e.credit_limit)
  FROM wire_chain AS c
  JOIN qmux_events AS e ON e.seq = c.seq_id + 1
  WHERE c.step_no < 14
)
SELECT step_no, ts_ms, kind, credit_kb
FROM wire_chain
ORDER BY step_no;`,

  window: `SELECT
  ts_ms,
  ROUND(metric, 2) AS temp_c,
  ROUND(LAG(metric, 1) OVER (ORDER BY ts_ms), 2) AS prev_c,
  ROUND(metric - LAG(metric, 1) OVER (ORDER BY ts_ms), 2) AS delta_c,
  is_fault
FROM telemetry
WHERE channel_id = 0
ORDER BY ts_ms DESC
LIMIT 14;`,
};

const els = {
  btnPlay: document.querySelector('#btn-play'),
  playLed: document.querySelector('#play-led'),
  playLabel: document.querySelector('#play-label'),
  btnStep: document.querySelector('#btn-step'),
  btnStep10: document.querySelector('#btn-step-10'),
  btnReset: document.querySelector('#btn-reset'),
  runtimeJs: document.querySelector('#runtime-js'),
  runtimeWasm: document.querySelector('#runtime-wasm-gc'),
  btnBench: document.querySelector('#btn-benchmark'),
  btnExportArrow: document.querySelector('#btn-export-arrow'),

  kpiTime: document.querySelector('#kpi-time'),
  kpiTicks: document.querySelector('#kpi-ticks'),
  kpiWire: document.querySelector('#kpi-wire'),
  kpiWireBytes: document.querySelector('#kpi-wire-bytes'),
  kpiBatches: document.querySelector('#kpi-batches'),
  kpiMtuSub: document.querySelector('#kpi-mtu-sub'),
  kpiRows: document.querySelector('#kpi-rows'),
  kpiResets: document.querySelector('#kpi-resets'),
  cellFlow: document.querySelector('#cell-flow'),
  kpiFlow: document.querySelector('#kpi-flow'),
  kpiCreditSub: document.querySelector('#kpi-credit-sub'),
  kpiRtt: document.querySelector('#kpi-rtt'),
  kpiPongSub: document.querySelector('#kpi-pong-sub'),

  chkAutoGrant: document.querySelector('#chk-auto-grant'),
  rngMtu: document.querySelector('#rng-mtu'),
  lblMtu: document.querySelector('#lbl-mtu'),
  btnStallDemo: document.querySelector('#btn-stall-demo'),
  btnGrantCredit: document.querySelector('#btn-grant-credit'),
  btnResetAt: document.querySelector('#btn-reset-at'),
  btnDropout: document.querySelector('#btn-dropout'),
  btnPing: document.querySelector('#btn-ping'),

  eventLog: document.querySelector('#event-log'),
  lblEventCount: document.querySelector('#lbl-event-count'),
  wireHex: document.querySelector('#wire-hex'),
  lblWireLen: document.querySelector('#lbl-wire-len'),

  plotsStage: document.querySelector('#plots-stage'),
  topCanvas: document.querySelector('#top-canvas'),
  bottomCanvas: document.querySelector('#bottom-canvas'),
  crosshairLine: document.querySelector('#crosshair-line'),
  zoomSelection: document.querySelector('#zoom-selection'),
  hoverReadout: document.querySelector('#hover-readout'),
  btnResetZoom: document.querySelector('#btn-reset-zoom'),

  benchPanel: document.querySelector('#bench-panel'),
  benchSummary: document.querySelector('#bench-summary'),
  benchJsMs: document.querySelector('#bench-js-ms'),
  benchJsRate: document.querySelector('#bench-js-rate'),
  benchJsBar: document.querySelector('#bench-js-bar'),
  benchWasmMs: document.querySelector('#bench-wasm-ms'),
  benchWasmRate: document.querySelector('#bench-wasm-rate'),
  benchWasmBar: document.querySelector('#bench-wasm-bar'),
  benchParity: document.querySelector('#bench-parity'),
  benchRatio: document.querySelector('#bench-ratio'),

  sqlInput: document.querySelector('#sql-input'),
  btnRunSql: document.querySelector('#btn-run-sql'),
  sqlErrorBox: document.querySelector('#sql-error-box'),
  sqlThead: document.querySelector('#sql-thead'),
  sqlTbody: document.querySelector('#sql-tbody'),
  sqlPlanBox: document.querySelector('#sql-plan-box'),
};

let runtime = null;
let currentTarget = 'js';
let playing = false;
let timerId = null;
let lastState = null;

const TOP_HEIGHT = 232;
const BOTTOM_HEIGHT = 184;

function getPlotDimensions() {
  const stageWidth = Math.max(340, Math.floor(els.plotsStage.clientWidth - 20));
  const dpr = Math.min(window.devicePixelRatio || 1, 2.5);
  return { width: stageWidth, topH: TOP_HEIGHT, botH: BOTTOM_HEIGHT, dpr };
}

function formatKiB(bytes) {
  return `${(bytes / 1024).toFixed(1)} KiB`;
}

function renderState(state) {
  if (!state) return;
  lastState = state;
  const sec = (state.now_ms / 1000).toFixed(1);
  els.kpiTime.textContent = `${sec} s`;
  els.kpiTicks.textContent = `${state.tick_count} ticks · ${currentTarget.toUpperCase()}`;

  els.kpiWire.textContent = `${state.total_wire_records} rec`;
  els.kpiWireBytes.textContent = `${formatKiB(state.total_wire_bytes)} · ${state.datagram_events} dgram`;

  els.kpiBatches.textContent = `${state.decoded_batches} batches`;
  els.kpiMtuSub.textContent = `MTU ${state.mtu} B · StreamReader`;

  els.kpiRows.textContent = `${state.ingested_rows} rows`;
  els.kpiResets.textContent = `${state.reset_at_events} partial resets (0x53)`;

  const isBlocked = state.queued_client_bytes > 0;
  els.cellFlow.classList.toggle('is-blocked', isBlocked);
  els.kpiFlow.textContent = isBlocked
    ? `BLOCKED (${formatKiB(state.queued_client_bytes)})`
    : 'NOMINAL';
  els.kpiCreditSub.textContent = `${formatKiB(state.rx_consumed_bytes)} / ${formatKiB(state.server_max_data)}`;

  els.kpiRtt.textContent = `${state.last_rtt_ms.toFixed(2)} ms`;
  els.kpiPongSub.textContent = `Pong #${state.last_pong_id} · ${state.blocked_events} stalls`;

  els.chkAutoGrant.checked = Boolean(state.auto_grant);
  els.rngMtu.value = String(state.mtu);
  els.lblMtu.textContent = `${state.mtu} B`;

  els.btnResetZoom.hidden = !state.zoom;

  // Wire events
  els.lblEventCount.textContent = `${state.events.length} recent`;
  els.eventLog.innerHTML = '';
  for (const ev of state.events) {
    const row = document.createElement('div');
    row.className = 'event-row';
    const ts = document.createElement('span');
    ts.className = 'event-ts';
    ts.textContent = `${(ev.ts_ms / 1000).toFixed(1)}s`;
    const badge = document.createElement('span');
    badge.className = `event-badge ${ev.kind}`;
    badge.textContent = ev.kind;
    const detail = document.createElement('span');
    detail.className = 'event-detail';
    detail.title = ev.detail;
    detail.textContent = ev.stream_id >= 0 ? `[s${ev.stream_id}] ${ev.detail}` : ev.detail;
    row.append(ts, badge, detail);
    els.eventLog.append(row);
  }

  els.lblWireLen.textContent = `${state.wire_sample_len} B`;
  els.wireHex.textContent = state.wire_hex || '(empty)';

  // SQL Output
  const sql = state.sql;
  if (!sql.ok) {
    els.sqlErrorBox.hidden = false;
    els.sqlErrorBox.textContent = sql.error;
  } else {
    els.sqlErrorBox.hidden = true;
    els.sqlThead.innerHTML = '';
    const trHead = document.createElement('tr');
    sql.columns.forEach((col, i) => {
      const th = document.createElement('th');
      th.textContent = col;
      const typeSpan = document.createElement('span');
      typeSpan.textContent = sql.types[i] || '';
      th.appendChild(typeSpan);
      trHead.appendChild(th);
    });
    els.sqlThead.appendChild(trHead);

    els.sqlTbody.innerHTML = '';
    for (const r of sql.rows) {
      const tr = document.createElement('tr');
      for (const cell of r) {
        const td = document.createElement('td');
        if (cell === 'NULL') td.className = 'null-cell';
        td.textContent = cell;
        tr.appendChild(td);
      }
      els.sqlTbody.appendChild(tr);
    }
  }

  els.sqlPlanBox.textContent =
    `-- Logical Plan (${sql.row_count} rows)\n${sql.logical_plan || '(none)'}\n\n` +
    `-- Physical Plan (Vectorized)\n${sql.physical_plan || '(none)'}`;
}

function paintAll(state) {
  renderState(state);
  const { width, topH, botH, dpr } = getPlotDimensions();
  runtime.paintCharts(els.topCanvas, els.bottomCanvas, width, topH, botH, dpr);
}

async function switchTarget(target) {
  const wasPlaying = playing;
  stopPlayback();
  currentTarget = target;
  els.runtimeJs.classList.toggle('active', target === 'js');
  els.runtimeWasm.classList.toggle('active', target === 'wasm-gc');

  const { width, topH, botH, dpr } = getPlotDimensions();
  runtime = await createQuackWireRuntime(target);
  let state = runtime.init(width, topH, botH, dpr, 24);
  if (els.sqlInput.value.trim()) {
    state = runtime.runSql(els.sqlInput.value);
  }
  paintAll(state);
  if (wasPlaying) startPlayback();
}

function startPlayback() {
  if (playing) return;
  playing = true;
  els.playLed.classList.add('live');
  els.playLabel.textContent = 'Pause Stream';
  timerId = window.setInterval(() => {
    if (!runtime) return;
    paintAll(runtime.tick(1));
  }, 160);
}

function stopPlayback() {
  playing = false;
  els.playLed.classList.remove('live');
  els.playLabel.textContent = 'Live Stream';
  if (timerId !== null) {
    clearInterval(timerId);
    timerId = null;
  }
}

// Transport & Runtime Event Listeners
els.btnPlay.addEventListener('click', () => {
  if (playing) stopPlayback();
  else startPlayback();
});

els.btnStep.addEventListener('click', () => {
  if (!runtime) return;
  paintAll(runtime.tick(1));
});

els.btnStep10.addEventListener('click', () => {
  if (!runtime) return;
  paintAll(runtime.tick(10));
});

els.btnReset.addEventListener('click', () => {
  if (!runtime) return;
  stopPlayback();
  let state = runtime.reset(16);
  state = runtime.runSql(els.sqlInput.value);
  paintAll(state);
});

els.runtimeJs.addEventListener('click', () => {
  if (currentTarget !== 'js') switchTarget('js');
});

els.runtimeWasm.addEventListener('click', () => {
  if (currentTarget !== 'wasm-gc') switchTarget('wasm-gc');
});

// QMux Flow & Fault Controls
els.chkAutoGrant.addEventListener('change', () => {
  if (!runtime) return;
  paintAll(runtime.setAutoGrant(els.chkAutoGrant.checked));
});

els.rngMtu.addEventListener('input', () => {
  const mtu = Number(els.rngMtu.value);
  els.lblMtu.textContent = `${mtu} B`;
  if (!runtime) return;
  renderState(runtime.setMtu(mtu));
});

els.btnStallDemo.addEventListener('click', () => {
  if (!runtime) return;
  runtime.setAutoGrant(false);
  paintAll(runtime.tick(20));
});

els.btnGrantCredit.addEventListener('click', () => {
  if (!runtime) return;
  paintAll(runtime.grantCredit(65536));
});

els.btnResetAt.addEventListener('click', () => {
  if (!runtime) return;
  paintAll(runtime.triggerResetAt());
});

els.btnDropout.addEventListener('click', () => {
  if (!runtime) return;
  runtime.injectDropout(3);
  paintAll(runtime.tick(3));
});

els.btnPing.addEventListener('click', () => {
  if (!runtime) return;
  paintAll(runtime.sendPing());
});

// SQL Presets & Execution
document.querySelectorAll('.preset-btn').forEach(btn => {
  btn.addEventListener('click', () => {
    document.querySelectorAll('.preset-btn').forEach(b => b.classList.remove('active'));
    btn.classList.add('active');
    const sql = SQL_PRESETS[btn.dataset.preset];
    els.sqlInput.value = sql;
    if (runtime) renderState(runtime.runSql(sql));
  });
});

els.btnRunSql.addEventListener('click', () => {
  if (!runtime) return;
  renderState(runtime.runSql(els.sqlInput.value));
});

els.sqlInput.addEventListener('keydown', ev => {
  if ((ev.ctrlKey || ev.metaKey) && ev.key === 'Enter') {
    ev.preventDefault();
    if (runtime) renderState(runtime.runSql(els.sqlInput.value));
  }
});

// Export .arrow File
els.btnExportArrow.addEventListener('click', () => {
  if (!runtime) return;
  const bytes = runtime.exportArrowBytes();
  const blob = new Blob([bytes], { type: 'application/vnd.apache.arrow.file' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = `quackwire-capture-${lastState?.tick_count ?? 0}.arrow`;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 2000);
});

// Head-to-Head JS vs Wasm-GC Benchmark
els.btnBench.addEventListener('click', async () => {
  els.benchPanel.classList.add('visible');
  els.benchSummary.textContent = 'Benchmarking JS & Wasm-GC (160 batches each)…';
  els.btnBench.disabled = true;
  try {
    const jsRt = await createQuackWireRuntime('js');
    const wasmRt = await createQuackWireRuntime('wasm-gc');
    // Warmup
    jsRt.bench(12);
    wasmRt.bench(12);

    const jsRes = jsRt.bench(160);
    const wasmRes = wasmRt.bench(160);

    // Restore current active runtime state cleanly
    const { width, topH, botH, dpr } = getPlotDimensions();
    let restored = runtime.init(width, topH, botH, dpr, Math.max(24, Number(lastState?.tick_count || 24)));
    restored = runtime.runSql(els.sqlInput.value);
    paintAll(restored);

    const maxMs = Math.max(jsRes.elapsedMs, wasmRes.elapsedMs, 0.1);
    const jsRowsSec = Math.round((jsRes.rows / jsRes.elapsedMs) * 1000);
    const wasmRowsSec = Math.round((wasmRes.rows / wasmRes.elapsedMs) * 1000);

    els.benchJsMs.textContent = `${jsRes.elapsedMs.toFixed(1)} ms`;
    els.benchJsRate.textContent = `${jsRowsSec.toLocaleString()} rows/s`;
    els.benchJsBar.style.width = `${Math.round((jsRes.elapsedMs / maxMs) * 100)}%`;

    els.benchWasmMs.textContent = `${wasmRes.elapsedMs.toFixed(1)} ms`;
    els.benchWasmRate.textContent = `${wasmRowsSec.toLocaleString()} rows/s`;
    els.benchWasmBar.style.width = `${Math.round((wasmRes.elapsedMs / maxMs) * 100)}%`;

    els.benchParity.textContent = jsRes.rows === wasmRes.rows ? `${jsRes.rows} rows OK` : 'MISMATCH';
    const faster = wasmRes.elapsedMs < jsRes.elapsedMs
      ? `Wasm-GC ${(jsRes.elapsedMs / wasmRes.elapsedMs).toFixed(2)}x faster`
      : `JS ${(wasmRes.elapsedMs / jsRes.elapsedMs).toFixed(2)}x faster`;
    els.benchRatio.textContent = faster;
    els.benchSummary.textContent = `Completed 160 Arrow-over-QMux batches + SQL + uPlot render`;
  } finally {
    els.btnBench.disabled = false;
  }
});

// Interactive Plot Hover (pos_to_val / val_to_pos) & Brush Zoom
let dragStartCssX = null;
let dragStartValT = null;
let lastHoverInfo = null;

function stageRelativeX(clientX) {
  const rect = els.topCanvas.getBoundingClientRect();
  return clientX - rect.left;
}

els.plotsStage.addEventListener('mousemove', ev => {
  if (!runtime) return;
  const cssX = stageRelativeX(ev.clientX);
  const info = runtime.hover(cssX);
  if (!info || !info.active) {
    els.crosshairLine.style.display = 'none';
    if (dragStartCssX === null) {
      els.hoverReadout.textContent = 'Hover plot to inspect coordinates';
    }
    return;
  }
  lastHoverInfo = info;
  els.crosshairLine.style.display = 'block';
  els.crosshairLine.style.left = `${10 + info.snapped_css_x}px`;

  const rawTxt = info.raw_temp === null ? 'NULL' : `${info.raw_temp.toFixed(2)}°C`;
  const sqlTxt = info.sql_smooth === null ? '—' : `${info.sql_smooth.toFixed(2)}°C`;
  const credTxt = info.credit_kib === null ? '—' : `${info.credit_kib.toFixed(1)} KiB`;
  els.hoverReadout.textContent =
    `t=${info.time_s.toFixed(1)}s · Raw ${rawTxt} · SQL ${sqlTxt} · Credit ${credTxt}`;

  if (dragStartCssX !== null) {
    const left = Math.min(dragStartCssX, cssX);
    const width = Math.abs(cssX - dragStartCssX);
    els.zoomSelection.style.display = 'block';
    els.zoomSelection.style.left = `${10 + left}px`;
    els.zoomSelection.style.width = `${width}px`;
  }
});

els.plotsStage.addEventListener('mouseleave', () => {
  els.crosshairLine.style.display = 'none';
  if (dragStartCssX === null) {
    els.hoverReadout.textContent = 'Hover plot to inspect coordinates';
  }
});

els.plotsStage.addEventListener('mousedown', ev => {
  if (!runtime || ev.button !== 0) return;
  const cssX = stageRelativeX(ev.clientX);
  const info = runtime.hover(cssX);
  if (!info || !info.active) return;
  dragStartCssX = cssX;
  dragStartValT = info.time_s;
});

window.addEventListener('mouseup', ev => {
  if (dragStartCssX === null || !runtime) return;
  const endCssX = stageRelativeX(ev.clientX);
  const dist = Math.abs(endCssX - dragStartCssX);
  els.zoomSelection.style.display = 'none';
  const startT = dragStartValT;
  dragStartCssX = null;
  dragStartValT = null;

  if (dist >= 14) {
    const endInfo = runtime.hover(endCssX) || lastHoverInfo;
    if (endInfo && endInfo.active && endInfo.time_s !== startT) {
      const min = Math.min(startT, endInfo.time_s);
      const max = Math.max(startT, endInfo.time_s);
      if (max - min > 0.05) {
        paintAll(runtime.setZoom({ min, max }));
      }
    }
  }
});

els.plotsStage.addEventListener('dblclick', () => {
  if (!runtime) return;
  paintAll(runtime.setZoom(null));
});

els.btnResetZoom.addEventListener('click', () => {
  if (!runtime) return;
  paintAll(runtime.setZoom(null));
});

let resizeTimer = null;
window.addEventListener('resize', () => {
  if (!runtime) return;
  clearTimeout(resizeTimer);
  resizeTimer = setTimeout(() => {
    const { width, topH, botH, dpr } = getPlotDimensions();
    runtime.configureCharts(width, topH, botH, dpr);
    runtime.paintCharts(els.topCanvas, els.bottomCanvas, width, topH, botH, dpr);
  }, 120);
});

// Boot initial view
els.sqlInput.value = SQL_PRESETS.summary;
await switchTarget('js');
