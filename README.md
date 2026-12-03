# QuackWire Flight Recorder (`quackwire.mbt`)

**Live Demo:** https://f4ah6o.github.io/quackwire.mbt/

Browser-native flight telemetry bench and protocol laboratory built **100% in MoonBit**, combining four MoonBit libraries into a single end-to-end columnar wire & visualization pipeline compiled to **both JavaScript (ESM) and WebAssembly GC (`wasm-gc`)**:

1. **[`f4ah6o/arrow`](https://github.com/f4ah6o/arrow.mbt)** — Builds typed columnar `RecordBatch` frames with validity bitmaps (`NULL` sensor dropouts), encodes uncompressed **Apache Arrow IPC V5 Streams** (`write_stream`), decodes incoming wire streams (`StreamReader`), and exports downloadable `.arrow` capture files (`write_file`).
2. **[`f4ah6o/qmux`](https://github.com/f4ah6o/QMux.mbt)** — Multiplexes Arrow IPC streams, `DATAGRAM` heartbeats, and `QX_PING` latency probes over **IETF `draft-ietf-quic-qmux-02`**, with interactive `MAX_DATA` credit throttling (`DataBlocked` / `grant_data`), record MTU slicing, and `RESET_STREAM_AT` (`0x53`) reliable-prefix tail shedding.
3. **[`f4ah6o/duckdb/engine`](https://github.com/f4ah6o/duckdb.mbt)** — Ingests decoded Arrow batches directly into a **pure-MoonBit vectorized SQL engine** (zero FFI / external Wasm) supporting `CREATE MACRO`, `WITH RECURSIVE`, `LIMIT n%`, window functions (`AVG(...) OVER`, `LAG`), and `LogicalPlan` / `PhysicalPlan` inspection.
4. **[`f4ah6o/uplot.mbt`](https://github.com/f4ah6o/uPlot.mbt)** — Rasterizes synchronized `Linear` (`TickAware`, `span_gaps`) and `StepAfter` RGBA8 `<canvas>` charts with fractional-DPR `pos_to_val` / `val_to_pos` hover readouts and brush-zoom.

## Quickstart

Requires MoonBit `1.0.0-rc1+3c0520448` and Node.js 22+.

```bash
git clone --recurse-submodules https://github.com/f4ah6o/quackwire.mbt.git
cd quackwire.mbt
moon update
npm install
npm run dev
```

Open `http://127.0.0.1:4173/` in your browser.

## Verification

```bash
moon test --target js -p f4ah6o/quackwire
moon test --target wasm-gc -p f4ah6o/quackwire
moon test --target native -p f4ah6o/quackwire
npm run build
npm test
```
