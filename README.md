# QuackWire Flight Recorder (`quackwire.mbt`)

**Flight Recorder:** https://f4ah6o.github.io/quackwire.mbt/

**Quack SQL console:** https://f4ah6o.github.io/quackwire.mbt/quack/

The SQL console is built from a pinned [quack.mbt](https://github.com/f4ah6o/quack.mbt) revision by this repository’s Pages workflow. It uses Quack v3 messages and the same MoonBit SQL engine pin as the recorder. Use two tabs on the same origin to run a server and a client with independently selected JS or Wasm-GC targets.

[![Two tabs exchanging Quack SQL messages with Wasm-GC and JS](https://raw.githubusercontent.com/f4ah6o/quack.mbt/8b2901842facbec4139ad6200ecaefddae30dd5f/docs/quack-two-tabs.gif)](https://f4ah6o.github.io/quackwire.mbt/quack/)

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

### Two browser tabs

1. Open the static site twice at the same origin. Choose MoonBit JS or Wasm-GC
   independently in each tab.
2. Select **Two tabs · sender** in one tab and **Two tabs · receiver** in the
   other. Use the same session ID and click **Connect** in both.
3. Step or start the sender. Run SQL, view charts, and export Arrow from the
   receiver. Switch off Auto MAX_DATA there and advance the sender to exhaust
   credit. Grant more credit on the receiver to resume queued streams.

The receiver pairs with one sender. Discovery and transport acknowledgments
use BroadcastChannel messages. Telemetry and protocol responses travel as
ordered QMux record bytes. Flight time advances with the simulated samples.
The sender measures QX_PING round-trip time with its local monotonic clock.

Closing or reloading a tab closes the session. Either side times out after
30 seconds without peer activity, including when the browser suspends the peer
for that long. The transport also closes if more than 1 MiB of QMux records
would be awaiting acknowledgment. Reconnect both tabs to start a new connection
and capture. Export any retained capture before reconnecting.

### Semantic results

Run `npm ci` and `npm run test:semantics` with the project's pinned MoonBit
toolchain. Reports under `test-results/semantics/` contain the raw probe output
and the typed comparison for JS, Wasm-GC, and Native. CI publishes the same
reports. The workload preserves SQL order with ORDER BY, represents 64-bit
integers as decimal strings within typed columns, and verifies exactly
representable floating-point inputs and results with no tolerance. The
browser tests round the simulated trigonometric temperatures to 0.01 °C
before comparing them so library differences below the displayed precision
do not affect the check.

The SQL window fixture covers ROWS frames and EXCLUDE CURRENT ROW. The pinned
engine refuses EXCLUDE GROUP and EXCLUDE TIES, and those cases do not
contribute to the semantic results.

### Typed Arrow ingestion

The DuckDB submodule pins the typed append API from
[duckdb.mbt #321](https://github.com/f4ah6o/duckdb.mbt/pull/321).
The recorder validates each Arrow batch before append, converts the Arrow
buffers into engine columns, and retains SQL NULL validity and the QMux
stream ID. The engine copies the visible column window into table-owned
buffers. Its typed append API accepts BIGINT, VARCHAR, DOUBLE, and BOOLEAN.

Run `moon bench --release --target js src/sql_ingest_wbtest.mbt` for a
comparison against the old scalar path. A local JS run appending 12 batches
per operation measured 0.48 ms scalar vs 2.96 ms columnar at 4 rows per batch
and 293.18 ms scalar vs 79.44 ms columnar at 1024 rows per batch
(about 100k vs 16k and 42k vs 155k rows/s, respectively). Both timings
include database setup. Allocation and memory were not measured.

### Capture retention and backpressure

The default capture retains up to 512 Arrow batches, 4 MiB of retained IPC
stream payloads, 2,048 telemetry rows and 512 SQL event rows. It evicts
whole completed streams in arrival order, so the telemetry SQL table and
Arrow export cover the same retained streams. The Arrow footer records the
minimum and maximum retained sample timestamps. The chart separately keeps
240 points. The protocol inspector keeps 512 recent events and displays 28.

The sender admits at most 256 KiB of queued stream payloads, including the
sent prefix of any still-queued stream. The receiver's MAX_DATA window
limits incomplete Arrow payloads to 256 KiB. The application rejects new
sends before opening a stream if its queue is full and exposes the reason
and count. Advance receiver credit and resume playback to recover. The
lifetime limit is 4,096 QMux unidirectional streams per connection because
the pinned QMux implementation retains per-stream state. Reset the local
demo or reconnect both browser tabs to start another capture. Export any
needed data first.

`npm run build && npm run profile:retention` runs the browser memory and
latency profile. In one headless Chromium 158 run with 768 four-row batches,
logical IPC retention stayed at 663,552 bytes from batch 512 onward.
Post-GC renderer isolate heap from batch 512 to 768 rose from 9.60 to
9.73 MB for JS and 4.29 to 4.37 MB for Wasm-GC. Processing the last 128
batches took 2.62 ms/batch on JS and 0.47 ms/batch on Wasm-GC, including
periodic SQL refresh and state serialization. The CDP heap metric covers
the renderer isolate and is distinct from logical payload sizes and
process RSS. The profile measures capture traffic. Arbitrary user SQL can
allocate its own tables and query state outside these capture limits.

### Browser bridge transfer

JS uses typed-array transfers for input, JSON, Arrow, and RGBA. It copies
Arrow output and wire records before handing them to callers that retain
them. Wasm-GC transfers input and output in four-byte words with a
bytewise tail, keeps the existing per-pixel RGBA call, and reuses
ImageData with a native-endian word view where available. The bytewise
path remains available for parity and benchmarking.

Run `npm run build && npm run profile:bridge`. The reports in
`test-results/bridge/` record byte counts, boundary calls, median and p95
latency for 16 frames at widths 480 (DPR 1) and 960 (DPR 2). They
separate UTF-8 encoding, input, JSON transfer and decode, Arrow creation
and transfer, rasterization, image allocation, pixel transfer, and
Canvas upload. For the 960-wide DPR 2 case, one local headless Chromium
158 run produced these baseline and optimized values.

| Target | Arrow calls per 19,530-byte file | Mean pixel boundary calls per canvas | Median pixel transfer | Median two-canvas frame |
| --- | ---: | ---: | ---: | ---: |
| JS | 19,530 → 1 | 798,720 → 1 | 18.7 → 0.6 ms | 270.1 → 207.7 ms |
| Wasm-GC | 19,530 → 4,884 | 798,720 → 798,720 | 12.8 → 8.9 ms | 124.7 → 92.8 ms |

The timings describe this workload and run. At DPR 1, Wasm-GC's median
two-canvas time was 11.8 → 13.3 ms. The parity test compares raw RGBA
before upload, the Arrow file byte for byte, SQL JSON with non-ASCII
text, and zoom and hover results at both layouts.
