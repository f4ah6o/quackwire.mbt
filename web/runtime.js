const encoder = new TextEncoder();
const decoder = new TextDecoder();

let cachedFontBytes = null;
const loadedTargets = new Map();

export async function loadCousineFont() {
  if (cachedFontBytes) return cachedFontBytes;
  const res = await fetch('./Cousine-Regular.ttf');
  if (!res.ok) {
    throw new Error(`Failed to load Cousine-Regular.ttf (${res.status})`);
  }
  cachedFontBytes = new Uint8Array(await res.arrayBuffer());
  return cachedFontBytes;
}

async function instantiateTarget(target) {
  if (loadedTargets.has(target)) {
    return loadedTargets.get(target);
  }
  let raw;
  if (target === 'js') {
    raw = await import('./bridge.js');
  } else if (target === 'wasm-gc') {
    const imports = {
      spectest: {
        print_char: () => {},
      },
    };
    const res = await fetch('./bridge.wasm');
    if (!res.ok) {
      throw new Error(`Failed to fetch bridge.wasm (${res.status})`);
    }
    let instance;
    try {
      ({ instance } = await WebAssembly.instantiateStreaming(res.clone(), imports));
    } catch {
      ({ instance } = await WebAssembly.instantiate(await res.arrayBuffer(), imports));
    }
    raw = instance.exports;
  } else {
    throw new Error(`Unsupported target: ${target}`);
  }
  loadedTargets.set(target, raw);
  return raw;
}

export async function createQuackWireRuntime(target) {
  const font = await loadCousineFont();
  const api = await instantiateTarget(target);

  function writeInput(bytes) {
    api.qw_input_size(bytes.length);
    for (let i = 0; i < bytes.length; i++) {
      api.qw_input_byte(i, bytes[i]);
    }
  }

  function readOutputBytes(len) {
    const out = new Uint8Array(len);
    for (let i = 0; i < len; i++) {
      out[i] = api.qw_output_byte(i);
    }
    return out;
  }

  function readOutputJson(len) {
    if (len <= 0) return null;
    return JSON.parse(decoder.decode(readOutputBytes(len)));
  }

  function blitPixels(pixelByteLen, canvas, cssW, cssH, dpr) {
    if (pixelByteLen <= 0) return;
    const w = Math.round(cssW * dpr);
    const h = Math.round(cssH * dpr);
    if (canvas.width !== w || canvas.height !== h) {
      canvas.width = w;
      canvas.height = h;
      canvas.style.width = `${cssW}px`;
      canvas.style.height = `${cssH}px`;
    }
    const ctx = canvas.getContext('2d', { willReadFrequently: true });
    const img = ctx.createImageData(w, h);
    const view = new DataView(img.data.buffer);
    const total = Math.min(img.data.length, pixelByteLen);
    for (let offset = 0; offset < total; offset += 4) {
      view.setInt32(offset, api.qw_pixel_rgba(offset >>> 2), true);
    }
    ctx.putImageData(img, 0, 0);
  }

  writeInput(font);
  api.qw_load_font();

  return {
    target,
    init(width, topH, botH, dpr, warmupTicks = 24, role = 0) {
      return readOutputJson(api.qw_init(width, topH, botH, dpr, warmupTicks, role));
    },
    reset(warmupTicks = 16) {
      return readOutputJson(api.qw_reset(warmupTicks));
    },
    configureCharts(width, topH, botH, dpr) {
      api.qw_configure_charts(width, topH, botH, dpr);
    },
    tick(steps = 1) {
      return readOutputJson(api.qw_tick(steps));
    },
    setAutoGrant(enabled) {
      return readOutputJson(api.qw_set_auto_grant(enabled ? 1 : 0));
    },
    setMtu(mtu) {
      return readOutputJson(api.qw_set_mtu(mtu));
    },
    grantCredit(deltaBytes) {
      return readOutputJson(api.qw_grant_credit(deltaBytes));
    },
    injectDropout(ticks = 3) {
      return readOutputJson(api.qw_inject_dropout(ticks));
    },
    triggerResetAt() {
      return readOutputJson(api.qw_trigger_reset_at());
    },
    sendPing() {
      return readOutputJson(api.qw_send_ping());
    },
    wireRecords(elapsedMs) {
      const count = api.qw_wire_drain(elapsedMs);
      return Array.from({ length: count }, (_, index) => readOutputBytes(api.qw_wire_read(index)));
    },
    receiveWire(records, elapsedMs) {
      for (const record of records) {
        writeInput(record);
        const error = readOutputJson(api.qw_wire_receive(elapsedMs));
        if (error !== null) throw new Error(error);
      }
    },
    wireReady() {
      return Boolean(api.qw_wire_ready());
    },
    snapshot() {
      return readOutputJson(api.qw_state_snapshot());
    },
    wirePing(elapsedMs) {
      return readOutputJson(api.qw_wire_ping(elapsedMs));
    },
    runSql(sqlText) {
      writeInput(encoder.encode(sqlText));
      return readOutputJson(api.qw_run_sql());
    },
    hover(cssX) {
      return readOutputJson(api.qw_hover(cssX));
    },
    setZoom(rangeOrNull) {
      if (!rangeOrNull) {
        return readOutputJson(api.qw_set_zoom(0, 0, 0));
      }
      return readOutputJson(api.qw_set_zoom(1, rangeOrNull.min, rangeOrNull.max));
    },
    exportArrowBytes() {
      const len = api.qw_export_arrow();
      return readOutputBytes(len);
    },
    paintCharts(topCanvas, bottomCanvas, cssW, topH, botH, dpr) {
      const topLen = api.qw_render_top();
      blitPixels(topLen, topCanvas, cssW, topH, dpr);
      const botLen = api.qw_render_bottom();
      blitPixels(botLen, bottomCanvas, cssW, botH, dpr);
    },
    bench(batches = 160) {
      const t0 = performance.now();
      const rows = api.qw_bench(batches);
      const elapsedMs = performance.now() - t0;
      return { rows, elapsedMs };
    },
  };
}
