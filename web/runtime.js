const encoder = new TextEncoder();
const decoder = new TextDecoder();
const littleEndian = new Uint8Array(new Uint32Array([1]).buffer)[0] === 1;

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

export async function createQuackWireRuntime(target, {
  optimized = true, profile = null, onPixels = null,
} = {}) {
  const font = await loadCousineFont();
  const api = await instantiateTarget(target);
  const bulk = optimized && typeof api.qw_input_bulk === 'function';
  const packed = optimized && !bulk && typeof api.qw_input_word === 'function';
  const images = new WeakMap();

  function measure(stage, operation, bytes = 0, calls = 0) {
    if (!profile) return operation();
    const start = performance.now();
    const result = operation();
    profile(stage, performance.now() - start, bytes, calls);
    return result;
  }

  function transferCalls(length) {
    return bulk ? 1 : packed ? Math.floor(length / 4) + length % 4 : length;
  }

  function writeInput(bytes) {
    measure('inputTransfer', () => {
      if (bulk) {
        api.qw_input_bulk(bytes);
        return;
      }
      api.qw_input_size(bytes.length);
      let i = 0;
      if (packed) {
        const words = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
        for (; i + 4 <= bytes.length; i += 4) api.qw_input_word(i, words.getInt32(i, true));
      }
      for (; i < bytes.length; i++) api.qw_input_byte(i, bytes[i]);
    }, bytes.length, transferCalls(bytes.length) + (bulk ? 0 : 1));
  }

  function readOutputBytes(len, stage, owned = true) {
    return measure(stage, () => {
      if (bulk) {
        const bytes = api.qw_output_bulk();
        // JSON decoding is synchronous. Arrow output and wire records outlive the bridge call.
        return owned ? bytes.slice() : bytes;
      }
      const out = new Uint8Array(len);
      let i = 0;
      if (packed) {
        const words = new DataView(out.buffer);
        for (; i + 4 <= len; i += 4) words.setInt32(i, api.qw_output_word(i), true);
      }
      for (; i < len; i++) out[i] = api.qw_output_byte(i);
      return out;
    }, len, transferCalls(len));
  }

  function readOutputJson(len) {
    if (len <= 0) return null;
    const bytes = readOutputBytes(len, 'jsonTransfer', false);
    return measure('jsonDecode', () => JSON.parse(decoder.decode(bytes)), bytes.length);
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
    const buffer = measure('imageAllocation', () => {
      let cached = optimized ? images.get(canvas) : null;
      if (!cached || cached.img.width !== w || cached.img.height !== h) {
        const img = ctx.createImageData(w, h);
        const words = optimized && !bulk && littleEndian ? new Uint32Array(img.data.buffer) : null;
        cached = { img, words, view: bulk || words ? null : new DataView(img.data.buffer) };
        if (optimized) images.set(canvas, cached);
      }
      return cached;
    });
    const { img, words, view } = buffer;
    const total = Math.min(img.data.length, pixelByteLen);
    measure('pixelTransfer', () => {
      if (bulk) {
        img.data.set(api.qw_pixel_bulk().subarray(0, total));
      } else if (words) {
        for (let pixel = 0; pixel < total / 4; pixel++) words[pixel] = api.qw_pixel_rgba(pixel);
      } else {
        for (let offset = 0; offset < total; offset += 4) {
          view.setInt32(offset, api.qw_pixel_rgba(offset >>> 2), true);
        }
      }
      if (total < img.data.length) img.data.fill(0, total);
    }, total, bulk ? 1 : total / 4);
    if (onPixels) onPixels(img.data);
    measure('canvasUpload', () => ctx.putImageData(img, 0, 0), img.data.length);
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
      return Array.from({ length: count }, (_, index) => readOutputBytes(api.qw_wire_read(index), 'wireTransfer'));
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
      return readOutputJson(measure('snapshotJson', () => api.qw_state_snapshot(), 0, 1));
    },
    wirePing(elapsedMs) {
      return readOutputJson(api.qw_wire_ping(elapsedMs));
    },
    runSql(sqlText) {
      writeInput(measure('inputEncode', () => encoder.encode(sqlText)));
      return readOutputJson(measure('sqlAndJson', () => api.qw_run_sql(), 0, 1));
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
      const len = measure('arrowExport', () => api.qw_export_arrow(), 0, 1);
      return readOutputBytes(len, 'arrowTransfer');
    },
    paintCharts(topCanvas, bottomCanvas, cssW, topH, botH, dpr) {
      measure('frame', () => {
        const topLen = measure('rasterization', () => api.qw_render_top(), 0, 1);
        blitPixels(topLen, topCanvas, cssW, topH, dpr);
        const botLen = measure('rasterization', () => api.qw_render_bottom(), 0, 1);
        blitPixels(botLen, bottomCanvas, cssW, botH, dpr);
      });
    },
    bench(batches = 160) {
      const t0 = performance.now();
      const rows = api.qw_bench(batches);
      const elapsedMs = performance.now() - t0;
      return { rows, elapsedMs };
    },
  };
}
