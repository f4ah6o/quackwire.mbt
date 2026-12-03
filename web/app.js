import { createQuackWireRuntime } from './runtime.js';
import { openTabTransport } from './tab-transport.js';

const I18N = {
  ja: {
    retention: (batches, rows, evicted) => `保持 ${batches} バッチ・${rows} 行 · 退役 ${evicted} 行`,
    backpressure: {
      stream_limit: 'セッションのストリーム上限 · 新規キャプチャに切り替えてください',
      send_queue_limit: '送信キューが満杯 · 受信枠を広げてから再開してください',
      stream_credit: 'ストリーム枠の応答待ち',
      stream_too_large: 'ストリームが受信サイズ上限を超えています',
    },
    tabRole: '接続モード',
    tabLocal: '単一タブ',
    tabClient: '二タブ · 送信側',
    tabServer: '二タブ · 受信側',
    tabSession: 'セッション ID',
    tabConnect: '接続',
    tabDisconnect: '切断',
    tabStatuses: {
      local: '単一タブ · 模擬 RTT', waiting: '相手タブを待機中',
      negotiating: 'QMux 接続を確立中', ready: '接続済み · 実測 RTT',
      closed: '切断済み', peerClosed: '相手タブが切断しました',
      timeout: '30 秒間応答なし · 再接続してください',
      error: '通信エラー',
    },
    brandSpec: 'QMux 多重化通信 · Arrow 列データ · Pure-MoonBit SQL · uPlot 描画',
    playIdle: 'ライブ配信',
    playLive: '一時停止',
    step1: '+1 コマ',
    step10: '+10 連続',
    reset: 'リセット',
    benchBtn: 'JS vs Wasm-GC 速度比較',
    exportBtn: '.arrow 出力',
    kpiClock: 'フライト時刻',
    kpiWire: 'QMux 通信パイプ',
    kpiArrow: 'Arrow IPC バッチ',
    kpiSqlRows: 'SQL 蓄積データ',
    kpiFlow: '受信枠（フロー制御）',
    kpiPing: 'QX_PING 往復遅延',
    rackTitle: 'QMux 流量制御 ＆ 障害実験',
    autoGrantTitle: '受信枠の自動拡張 (Auto MAX_DATA)',
    autoGrantHint: 'オフにすると受信枠が尽きて通信詰まり (DATA_BLOCKED) が起きます',
    mtuLabel: '1回に送る分割サイズ (MTU)',
    btnStall: '受信枠を枯渇させて詰まらせる (DATA_BLOCKED)',
    btnGrant: '受信枠を +64 KiB 広げて一気に流す',
    btnResetAt: '途中リセット実験',
    btnDropout: 'センサー瞬断 (NULL)',
    btnPing: '往復遅延プローブ送信 (QX_PING)',
    eventLogTitle: 'QMux プロトコル通信ログ',
    wireHexTitle: '直近ワイヤレコード (16進ダンプ)',
    plotPanelTitle: 'uPlot.mbt 上下同期オシロスコープ（MoonBit RGBA8 描画）',
    zoomHint: '横にドラッグで拡大 · ダブルクリックで全体表示',
    legRaw: '推進系温度 °C（直線・欠損で途切れる）',
    legSmooth: 'SQL 6点移動平均（欠損を補間）',
    legCredit: 'MAX_DATA 受信枠上限（階段線）',
    legLoad: '受信済み＋待機データ量（階段線）',
    hoverIdle: 'グラフにマウスを乗せると数値を表示',
    resetZoom: '拡大解除',
    benchTitle: '160バッチ通しベンチマーク（Arrow梱包 + QMux通信 + SQL集計 + uPlot描画）',
    benchRunning: 'JS と Wasm-GC で各160バッチを計測中…',
    benchDone: '160バッチ完走（Arrow IPC + QMux + SQL + uPlot 描画）',
    benchParityLabel: '計算結果の一致確認',
    sqlPanelTitle: 'Pure-MoonBit 列指向 SQL ワークベンチ (f4ah6o/duckdb/engine)',
    preset1: '1. 装置ごとの集計',
    preset2: '2. CREATE MACRO 異常度判定',
    preset3: '3. LIMIT 5% 高温スパイク抽出',
    preset4: '4. WITH RECURSIVE 通信連鎖追跡',
    preset5: '5. Window LAG 前回値との差',
    runSqlBtn: 'SQL 実行',
    nominal: 'NOMINAL (正常)',
    blockedFmt: kib => `BLOCKED (待機 ${kib})`,
    ticksFmt: (ticks, target) => `${ticks} コマ · ${target}`,
    batchesFmt: n => `${n} バッチ`,
    rowsFmt: n => `${n} 行`,
    resetsFmt: n => `部分リセット ${n} 回 (0x53)`,
    pongFmt: (pong, stalls) => `応答 #${pong} · 詰まり ${stalls} 回`,
    recentFmt: n => `直近 ${n} 件`,
    fasterWasm: x => `Wasm-GC が ${x}倍 高速`,
    fasterJs: x => `JS が ${x}倍 高速`,
    hoverFmt: (t, raw, sql, cred) => `時刻 ${t}s · 温度 ${raw} · 移動平均 ${sql} · 受信枠 ${cred}`,
    planHeader: (rows, lp, pp) =>
      `-- 論理プラン (${rows} 行)\n${lp || '(なし)'}\n\n-- 物理プラン (ベクトル化実行)\n${pp || '(なし)'}`,
  },
  en: {
    retention: (batches, rows, evicted) => `Retained: ${batches} batches, ${rows} rows · evicted: ${evicted} rows`,
    backpressure: {
      stream_limit: 'Session stream limit reached · start a new capture',
      send_queue_limit: 'Send queue full · resume after granting credit',
      stream_credit: 'Waiting for stream credit',
      stream_too_large: 'Stream exceeds the receive size limit',
    },
    tabRole: 'Connection mode',
    tabLocal: 'Single tab',
    tabClient: 'Two tabs · sender',
    tabServer: 'Two tabs · receiver',
    tabSession: 'Session ID',
    tabConnect: 'Connect',
    tabDisconnect: 'Disconnect',
    tabStatuses: {
      local: 'Single tab · simulated RTT', waiting: 'Waiting for peer tab',
      negotiating: 'Negotiating QMux', ready: 'Connected · measured RTT',
      closed: 'Disconnected', peerClosed: 'Peer tab disconnected',
      timeout: 'No response for 30 seconds · reconnect to continue',
      error: 'Transport error',
    },
    brandSpec: 'QMux draft-02 · Arrow IPC V5 · duckdb.mbt/engine · uPlot.mbt',
    playIdle: 'Live Stream',
    playLive: 'Pause Stream',
    step1: 'Step +1',
    step10: 'Burst +10',
    reset: 'Reset',
    benchBtn: 'JS vs Wasm-GC Bench',
    exportBtn: 'Export .arrow',
    kpiClock: 'Flight Clock',
    kpiWire: 'QMux Wire Pipe',
    kpiArrow: 'Arrow IPC V5',
    kpiSqlRows: 'SQL Columnar Rows',
    kpiFlow: 'Flow Credit Window',
    kpiPing: 'QX_PING Probe',
    rackTitle: 'QMux Flow & Fault Injection',
    autoGrantTitle: 'Auto MAX_DATA Sliding Window',
    autoGrantHint: 'Disable to starve receiver credit & trigger DATA_BLOCKED',
    mtuLabel: 'QMux Record Slice MTU',
    btnStall: 'Simulate Credit Exhaustion (DATA_BLOCKED)',
    btnGrant: 'Grant +64 KiB MAX_DATA Credit',
    btnResetAt: 'RESET_STREAM_AT',
    btnDropout: 'Inject NULL Gap',
    btnPing: 'Send QX_PING Latency Frame',
    eventLogTitle: 'QMux Protocol Event Log',
    wireHexTitle: 'Last Wire Record Hex',
    plotPanelTitle: 'Dual Synchronized uPlot.mbt Canvas (RGBA8 Pixel Pipeline)',
    zoomHint: 'Drag horizontally on plot to zoom · Double-click to reset',
    legRaw: 'Propulsion °C (Linear, NULL splits)',
    legSmooth: 'SQL 6-Tick Rolling Avg (span_gaps)',
    legCredit: 'MAX_DATA Credit Ceiling (StepAfter)',
    legLoad: 'Consumed + Queued Load (StepAfter)',
    hoverIdle: 'Hover plot to inspect coordinates',
    resetZoom: 'Reset Zoom',
    benchTitle: '160-Batch Full Pipeline Microbenchmark (Arrow IPC + QMux + SQL + uPlot RGBA8)',
    benchRunning: 'Benchmarking JS & Wasm-GC (160 batches each)…',
    benchDone: 'Completed 160 Arrow-over-QMux batches + SQL + uPlot render',
    benchParityLabel: 'Pipeline Parity',
    sqlPanelTitle: 'Pure-MoonBit Vectorized SQL Workbench (f4ah6o/duckdb/engine)',
    preset1: '1. Subsystem Summary',
    preset2: '2. CREATE MACRO Z-Score',
    preset3: '3. LIMIT 5% Thermal Spikes',
    preset4: '4. WITH RECURSIVE Wire Trace',
    preset5: '5. Window LAG & Fault Delta',
    runSqlBtn: 'Execute SQL',
    nominal: 'NOMINAL',
    blockedFmt: kib => `BLOCKED (${kib})`,
    ticksFmt: (ticks, target) => `${ticks} ticks · ${target}`,
    batchesFmt: n => `${n} batches`,
    rowsFmt: n => `${n} rows`,
    resetsFmt: n => `${n} partial resets (0x53)`,
    pongFmt: (pong, stalls) => `Pong #${pong} · ${stalls} stalls`,
    recentFmt: n => `${n} recent`,
    fasterWasm: x => `Wasm-GC ${x}x faster`,
    fasterJs: x => `JS ${x}x faster`,
    hoverFmt: (t, raw, sql, cred) => `t=${t}s · Raw ${raw} · SQL ${sql} · Credit ${cred}`,
    planHeader: (rows, lp, pp) =>
      `-- Logical Plan (${rows} rows)\n${lp || '(none)'}\n\n-- Physical Plan (Vectorized)\n${pp || '(none)'}`,
  },
};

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
  brandSpec: document.querySelector('#brand-spec'),
  langJa: document.querySelector('#lang-ja'),
  langEn: document.querySelector('#lang-en'),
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

const tabForm = document.querySelector('#tab-session-form');
const roleSelect = document.querySelector('#tab-role');
const sessionInput = document.querySelector('#tab-session-id');
const statusOutput = document.querySelector('#tab-status');
const captureStatus = document.querySelector('#capture-status');
const connectButton = document.querySelector('#tab-connect');
const disconnectButton = document.querySelector('#tab-disconnect');
let tabTransport = null;
let tabRole = 'loopback';
let tabStatus = 'local';
let tabError = '';
let loadGeneration = 0;

let runtime = null;
let currentTarget = 'js';
let currentLang = localStorage.getItem('qw_lang') || 'ja';
if (!I18N[currentLang]) currentLang = 'ja';
let playing = false;
let timerId = null;
let lastState = null;
let lastBenchResult = null;

const TOP_HEIGHT = 232;
const BOTTOM_HEIGHT = 184;

function t() {
  return I18N[currentLang];
}

function applyLanguage(lang) {
  currentLang = I18N[lang] ? lang : 'ja';
  localStorage.setItem('qw_lang', currentLang);
  document.documentElement.lang = currentLang;

  els.langJa.classList.toggle('active', currentLang === 'ja');
  els.langEn.classList.toggle('active', currentLang === 'en');

  const dict = t();
  els.brandSpec.textContent = dict.brandSpec;
  els.playLabel.textContent = playing ? dict.playLive : dict.playIdle;

  document.querySelectorAll('[data-i18n]').forEach(node => {
    const key = node.dataset.i18n;
    if (dict[key]) {
      node.textContent = dict[key];
    }
  });

  if (els.crosshairLine.style.display === 'none' || !els.crosshairLine.style.display) {
    els.hoverReadout.textContent = dict.hoverIdle;
  }

  if (lastBenchResult) {
    const { jsRes, wasmRes } = lastBenchResult;
    els.benchSummary.textContent = dict.benchDone;
    els.benchRatio.textContent = wasmRes.elapsedMs < jsRes.elapsedMs
      ? dict.fasterWasm((jsRes.elapsedMs / wasmRes.elapsedMs).toFixed(2))
      : dict.fasterJs((wasmRes.elapsedMs / jsRes.elapsedMs).toFixed(2));
  }

  if (lastState) renderState(lastState);
  updateTabControls();
}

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
  const dict = t();
  const capture = state.capture;
  captureStatus.textContent = dict.backpressure[state.send_status]
    || (tabRole !== 'client' ? dict.retention(capture.retained_batches, capture.retained_rows, capture.evicted_rows) : '');
  if (capture.min_ts_ms !== null) {
    captureStatus.title = `${capture.min_ts_ms}–${capture.max_ts_ms} ms · ${formatKiB(capture.retained_ipc_bytes)}`;
  } else {
    captureStatus.removeAttribute('title');
  }
  const sec = (state.now_ms / 1000).toFixed(1);
  els.kpiTime.textContent = `${sec} s`;
  els.kpiTicks.textContent = dict.ticksFmt(state.tick_count, currentTarget.toUpperCase());

  els.kpiWire.textContent = `${state.total_wire_records} rec`;
  els.kpiWireBytes.textContent = `${formatKiB(state.total_wire_bytes)} · ${state.datagram_events} dgram`;

  els.kpiBatches.textContent = dict.batchesFmt(state.decoded_batches);
  els.kpiMtuSub.textContent = `MTU ${state.mtu} B · StreamReader`;

  els.kpiRows.textContent = dict.rowsFmt(state.ingested_rows);
  els.kpiResets.textContent = dict.resetsFmt(state.reset_at_events);

  const isBlocked = state.queued_client_bytes > 0;
  els.cellFlow.classList.toggle('is-blocked', isBlocked);
  els.kpiFlow.textContent = isBlocked
    ? dict.blockedFmt(formatKiB(state.queued_client_bytes))
    : dict.nominal;
  els.kpiCreditSub.textContent = `${formatKiB(state.rx_consumed_bytes)} / ${formatKiB(state.server_max_data)}`;

  if (tabRole === 'client') {
    els.kpiCreditSub.textContent = formatKiB(state.queued_client_bytes);
  }
  els.kpiRtt.textContent = tabRole === 'loopback' || state.last_pong_id > 0
    ? `${state.last_rtt_ms.toFixed(2)} ms` : '—';
  els.kpiPongSub.textContent = dict.pongFmt(state.last_pong_id, state.blocked_events);

  els.chkAutoGrant.checked = Boolean(state.auto_grant);
  els.rngMtu.value = String(state.mtu);
  els.lblMtu.textContent = `${state.mtu} B`;

  els.btnResetZoom.hidden = !state.zoom;

  // Wire events
  els.lblEventCount.textContent = dict.recentFmt(state.events.length);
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

  els.sqlPlanBox.textContent = dict.planHeader(
    sql.row_count,
    sql.logical_plan,
    sql.physical_plan,
  );
}

function paintAll(state) {
  renderState(state);
  const { width, topH, botH, dpr } = getPlotDimensions();
  runtime.paintCharts(els.topCanvas, els.bottomCanvas, width, topH, botH, dpr);
}

function updateTabControls() {
  statusOutput.dataset.state = tabStatus;
  statusOutput.textContent = [t().tabStatuses[tabStatus], tabError].filter(Boolean).join(' · ');
  const loopback = tabRole === 'loopback';
  const ready = tabStatus === 'ready';
  for (const node of [els.btnPlay, els.btnStep, els.btnStep10, els.btnDropout,
    els.btnResetAt, els.btnPing]) {
    node.disabled = !(loopback || (ready && tabRole === 'client'));
  }
  for (const node of [els.chkAutoGrant, els.btnGrantCredit]) {
    node.disabled = !(loopback || (ready && tabRole === 'server'));
  }
  for (const node of [els.btnExportArrow, els.btnRunSql, els.sqlInput,
    ...document.querySelectorAll('.preset-btn')]) {
    node.disabled = tabRole === 'client';
  }
  els.btnStallDemo.disabled = !loopback;
  els.btnReset.disabled = !loopback;
  connectButton.disabled = !runtime;
  disconnectButton.disabled = !tabTransport;
}

function setTabStatus(status, detail = '') {
  tabStatus = status;
  tabError = detail;
  if (status !== 'ready' && status !== 'local') stopPlayback();
  updateTabControls();
}

function runTransportAction(action) {
  if (!runtime) return;
  if (tabRole === 'loopback') {
    const state = action();
    if (state.send_status) stopPlayback();
    paintAll(state);
    return;
  }
  if (tabStatus !== 'ready') return;
  try {
    const state = action();
    if (state.send_status) stopPlayback();
    tabTransport.send(runtime.wireRecords(performance.now()));
    paintAll(runtime.snapshot());
  } catch (error) {
    tabTransport?.close('error', error.message);
  }
}

function initializeMode(role, session) {
  tabTransport?.close();
  tabTransport = null;
  tabRole = role;
  const { width, topH, botH, dpr } = getPlotDimensions();
  let state = runtime.init(width, topH, botH, dpr, role === 'loopback' ? 24 : 0,
    role === 'client' ? 1 : role === 'server' ? 2 : 0);
  if (role !== 'client' && els.sqlInput.value.trim()) {
    state = runtime.runSql(els.sqlInput.value);
  }
  paintAll(state);
  if (role === 'loopback') {
    setTabStatus('local');
    return;
  }
  setTabStatus('waiting');
  try {
    tabTransport = openTabTransport({
      role, session,
      onStart() {
        setTabStatus('negotiating');
        tabTransport.send(runtime.wireRecords(performance.now()));
      },
      onRecords(records) {
        const elapsed = performance.now();
        runtime.receiveWire(records, elapsed);
        tabTransport.send(runtime.wireRecords(elapsed));
        if (!tabTransport) return;
        if (runtime.wireReady()) setTabStatus('ready');
        paintAll(runtime.snapshot());
      },
      onStatus(status, detail) {
        tabTransport = null;
        setTabStatus(status, detail);
      },
    });
    updateTabControls();
  } catch (error) {
    setTabStatus('error', error.message);
  }
}

async function switchTarget(target) {
  const generation = ++loadGeneration;
  const oldRole = tabRole;
  const wasPlaying = playing;
  stopPlayback();
  tabTransport?.close();
  runtime = null;
  updateTabControls();
  currentTarget = target;
  els.runtimeJs.classList.toggle('active', target === 'js');
  els.runtimeWasm.classList.toggle('active', target === 'wasm-gc');
  try {
    const next = await createQuackWireRuntime(target);
    if (generation !== loadGeneration) return;
    runtime = next;
    if (oldRole === 'loopback') {
      initializeMode('loopback', '');
      if (wasPlaying) startPlayback();
    } else {
      const { width, topH, botH, dpr } = getPlotDimensions();
      paintAll(runtime.init(width, topH, botH, dpr, 0, oldRole === 'client' ? 1 : 2));
      setTabStatus('closed');
    }
  } catch (error) {
    if (generation === loadGeneration) setTabStatus('error', error.message);
  }
}

tabForm.addEventListener('submit', event => {
  event.preventDefault();
  if (!runtime) return;
  stopPlayback();
  initializeMode(roleSelect.value, sessionInput.value);
});
disconnectButton.addEventListener('click', () => tabTransport?.close());
window.addEventListener('pagehide', () => tabTransport?.close());

function startPlayback() {
  if (playing) return;
  playing = true;
  els.playLed.classList.add('live');
  els.playLabel.textContent = t().playLive;
  timerId = window.setInterval(() => {
    if (!runtime) return;
    runTransportAction(() => runtime.tick(1));
  }, 160);
}

function stopPlayback() {
  playing = false;
  els.playLed.classList.remove('live');
  els.playLabel.textContent = t().playIdle;
  if (timerId !== null) {
    clearInterval(timerId);
    timerId = null;
  }
}

// Language Switchers
els.langJa.addEventListener('click', () => applyLanguage('ja'));
els.langEn.addEventListener('click', () => applyLanguage('en'));

// Transport & Runtime Event Listeners
els.btnPlay.addEventListener('click', () => {
  if (playing) stopPlayback();
  else startPlayback();
});

els.btnStep.addEventListener('click', () => {
  if (!runtime) return;
  runTransportAction(() => runtime.tick(1));
});

els.btnStep10.addEventListener('click', () => {
  if (!runtime) return;
  runTransportAction(() => runtime.tick(10));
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
  runTransportAction(() => runtime.setAutoGrant(els.chkAutoGrant.checked));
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
  runTransportAction(() => runtime.grantCredit(65536));
});

els.btnResetAt.addEventListener('click', () => {
  if (!runtime) return;
  runTransportAction(() => runtime.triggerResetAt());
});

els.btnDropout.addEventListener('click', () => {
  if (!runtime) return;
  runTransportAction(() => {
    runtime.injectDropout(3);
    return runtime.tick(3);
  });
});

els.btnPing.addEventListener('click', () => {
  if (!runtime) return;
  runTransportAction(() => tabRole === 'loopback' ? runtime.sendPing() : runtime.wirePing(performance.now()));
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
  const dict = t();
  els.benchPanel.classList.add('visible');
  els.benchSummary.textContent = dict.benchRunning;
  els.btnBench.disabled = true;
  try {
    const jsRt = await createQuackWireRuntime('js');
    const wasmRt = await createQuackWireRuntime('wasm-gc');
    jsRt.bench(12);
    wasmRt.bench(12);

    const jsRes = jsRt.bench(160);
    const wasmRes = wasmRt.bench(160);
    lastBenchResult = { jsRes, wasmRes };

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
      ? t().fasterWasm((jsRes.elapsedMs / wasmRes.elapsedMs).toFixed(2))
      : t().fasterJs((wasmRes.elapsedMs / jsRes.elapsedMs).toFixed(2));
    els.benchRatio.textContent = faster;
    els.benchSummary.textContent = t().benchDone;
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
      els.hoverReadout.textContent = t().hoverIdle;
    }
    return;
  }
  lastHoverInfo = info;
  els.crosshairLine.style.display = 'block';
  els.crosshairLine.style.left = `${10 + info.snapped_css_x}px`;

  const rawTxt = info.raw_temp === null ? 'NULL' : `${info.raw_temp.toFixed(2)}°C`;
  const sqlTxt = info.sql_smooth === null ? '—' : `${info.sql_smooth.toFixed(2)}°C`;
  const credTxt = info.credit_kib === null ? '—' : `${info.credit_kib.toFixed(1)} KiB`;
  els.hoverReadout.textContent = t().hoverFmt(
    info.time_s.toFixed(1),
    rawTxt,
    sqlTxt,
    credTxt,
  );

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
    els.hoverReadout.textContent = t().hoverIdle;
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
applyLanguage(currentLang);
await switchTarget('js');
