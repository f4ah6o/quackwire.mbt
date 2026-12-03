///|
test "end-to-end Arrow IPC over QMux, flow control, RESET_STREAM_AT, and SQL queries" {
  let rec = @quackwire.FlightRecorder::new()
  rec.step_ticks(10)
  assert_eq(rec.decoded_batches_count, 10L)
  assert_eq(rec.ingested_rows_count, 40L)
  assert_true(rec.link.datagram_events >= 1L)

  // Throttle QMux auto-grant and force DataBlocked backpressure
  rec.link.auto_grant = false
  rec.step_ticks(35)
  assert_true(rec.link.blocked_events >= 1L)
  assert_true(rec.link.queued_client_bytes() > 0L)

  // Grant +64 KiB credit and verify queued Arrow IPC streams drain cleanly
  rec.manual_grant_credit(65536L)
  assert_eq(rec.link.queued_client_bytes(), 0L)
  assert_eq(rec.decoded_batches_count, 45L)
  assert_eq(rec.ingested_rows_count, 180L)

  // Trigger RESET_STREAM_AT partial reset and verify reliable prefix decodes
  rec.trigger_reset_at_demo()
  assert_eq(rec.link.reset_at_events, 1L)
  assert_eq(rec.decoded_batches_count, 46L)
  assert_eq(rec.ingested_rows_count, 184L)

  // Send QX_PING and verify Pong ack
  rec.send_ping()
  assert_eq(rec.link.last_pong_id, 1L)

  // Inject NULL dropout and verify SQL NULL semantics + CREATE MACRO + LIMIT % + WITH RECURSIVE
  rec.next_dropout_ticks = 2
  rec.step_ticks(3)
  let macro_rep = rec.execute_user_sql(
    "SELECT subsystem, zscore(MAX(metric), AVG(metric), STDDEV_SAMP(metric)) AS peak_z FROM telemetry GROUP BY subsystem ORDER BY subsystem",
  )
  assert_true(macro_rep.ok)
  assert_eq(macro_rep.row_count, 4)

  let pct_rep = rec.execute_user_sql(
    "SELECT ts_ms, subsystem, ROUND(metric, 2) AS val FROM telemetry WHERE metric IS NOT NULL ORDER BY metric DESC LIMIT 5%",
  )
  assert_true(pct_rep.ok)
  assert_true(pct_rep.row_count >= 1)

  let rec_rep = rec.execute_user_sql(
    "WITH RECURSIVE hops(n, kind) AS (SELECT 1, kind FROM qmux_events WHERE seq = 1 UNION ALL SELECT h.n + 1, e.kind FROM hops AS h JOIN qmux_events AS e ON e.seq = h.n + 1 WHERE h.n < 6) SELECT n, kind FROM hops ORDER BY n",
  )
  assert_true(rec_rep.ok)
  assert_true(rec_rep.row_count >= 2)

  // Export Arrow IPC file and verify round-trip with FileReader
  let arrow_file = @quackwire.export_arrow_file(rec.recorded_batches)
  let file_reader = @ipc.FileReader::new(@arrow.Buffer::new(arrow_file).view())
  assert_eq(file_reader.num_batches().to_int64(), rec.decoded_batches_count)
  assert_eq(file_reader.get_batch(0).num_rows, 4L)
}
