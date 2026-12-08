///|
test "long capture retains matching SQL and Arrow windows and resets counters" {
  let limits = {
    ..CaptureLimits::default(),
    batches: 25,
    telemetry_rows: 100,
    event_rows: 30,
  }
  let recorder = FlightRecorder::new(limits~)
  recorder.step_ticks(600, refresh=false)
  assert_eq(recorder.ingested_rows_count, 2400L)
  assert_eq(recorder.retained_rows, 100)
  assert_eq(recorder.recorded_batches.length(), 25)
  assert_eq(recorder.evicted_rows, 2300L)
  assert_eq(recorder.evicted_batches, 575L)
  assert_eq(recorder.timeline_sec.length(), 240)
  assert_eq(recorder.link.events.length(), 512)
  assert_eq(recorder.event_seq, 701L)
  assert_eq(recorder.evicted_events, 671L)
  let sql = recorder.execute_user_sql(
    "SELECT COUNT(*), MIN(ts_ms), MAX(ts_ms) FROM telemetry",
  )
  assert_eq(sql.rows, [["100", "57600", "60000"]])
  let events = recorder.execute_user_sql(
    "SELECT COUNT(*), MIN(seq), MAX(seq) FROM qmux_events",
  )
  assert_eq(events.rows, [["30", "672", "701"]])
  let payload = export_arrow_file(recorder.recorded_batches)
  let file = @ipc.FileReader::new(@arrow.Buffer::new(payload).view())
  assert_eq(file.num_batches(), 25)
  let first = @arrow.PrimitiveArray::signed(file.get_batch(0).columns[0])
  let last = @arrow.PrimitiveArray::signed(file.get_batch(24).columns[0])
  assert_eq(first.get(0L), Some(57600L))
  assert_eq(last.get(3L), Some(60000L))
  assert_true(recorder.retained_bytes <= limits.ipc_bytes)
  recorder.reset()
  assert_eq(recorder.evicted_rows, 0L)
  assert_eq(recorder.retained_bytes, 0)
  assert_eq(recorder.recorded_batches.length(), 0)
  assert_eq(recorder.link.opened_streams, 0)
  assert_eq(recorder.link.buffered_receive_bytes, 0L)
  assert_eq(recorder.execute_user_sql("SELECT COUNT(*) FROM telemetry").rows, [
    ["0"],
  ])
}

///|
test "stalled receiver bounds live bytes and resumes accepted telemetry exactly once" {
  let recorder = FlightRecorder::new(limits={
    ..CaptureLimits::default(),
    link: { queued_bytes: 4096, receive_bytes: 4096, streams: 24, },
  })
  recorder.link.set_auto_grant(false)
  recorder.step_ticks(100, refresh=false)
  assert_eq(recorder.link.send_status, "send_queue_limit")
  assert_eq(recorder.link.rejected_sends, 1L)
  let admitted = recorder.tick_count
  assert_true(admitted < 24L)
  assert_true(recorder.decoded_batches_count < admitted)
  for _ in 0..<10 {
    assert_true(recorder.link.pending_bytes() <= 4096L)
    assert_true(recorder.link.buffered_receive_bytes <= 4096L)
    recorder.manual_grant_credit(65536L)
  }
  assert_eq(recorder.link.pending_bytes(), 0L)
  assert_eq(recorder.link.buffered_receive_bytes, 0L)
  assert_eq(recorder.decoded_batches_count, admitted)
  recorder.link.set_auto_grant(true)
  recorder.step_ticks(100, refresh=false)
  assert_eq(recorder.link.send_status, "stream_limit")
  assert_eq(recorder.link.rejected_sends, 2L)
  assert_eq(recorder.tick_count, 24L)
  assert_eq(recorder.decoded_batches_count, 24L)
  assert_eq(
    recorder.execute_user_sql(
      "SELECT COUNT(*), COUNT(DISTINCT ts_ms) FROM telemetry",
    ).rows,
    [["96", "24"]],
  )
}

///|
test "retained IPC byte budget evicts complete streams" {
  let recorder = FlightRecorder::new(limits={
    ..CaptureLimits::default(),
    ipc_bytes: 2500,
  })
  recorder.step_ticks(8, refresh=false)
  assert_true(recorder.recorded_batches.length() < 8)
  assert_true(recorder.retained_bytes <= 2500)
  assert_eq(recorder.retained_rows.to_int64() + recorder.evicted_rows, 32L)
}
