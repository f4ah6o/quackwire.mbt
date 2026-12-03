///|
pub(all) struct CaptureLimits {
  batches : Int32
  ipc_bytes : Int32
  telemetry_rows : Int32
  event_rows : Int32
  link : LinkLimits
}

///|
pub fn CaptureLimits::default() -> CaptureLimits {
  {
    batches: 512,
    ipc_bytes: 4194304,
    telemetry_rows: 2048,
    event_rows: 512,
    link: LinkLimits::default(),
  }
}

///|
pub(all) struct RetainedStream {
  stream_id : Int64
  bytes : Int32
  rows : Int32
  batches : Int32
  min_ts_ms : Int64?
  max_ts_ms : Int64?
}

///|
pub(all) struct FlightRecorder {
  mut link : LinkLab
  mut db : @engine.Database
  charts : ChartDeck
  mut tick_count : Int64
  mut now_ms : Int64
  mut event_seq : Int64
  mut next_dropout_ticks : Int32
  mut decoded_batches_count : Int64
  mut ingested_rows_count : Int64
  recorded_batches : Array[@arrow.RecordBatch]
  limits : CaptureLimits
  retained_streams : Array[RetainedStream]
  mut retained_bytes : Int32
  mut retained_rows : Int32
  mut evicted_batches : Int64
  mut evicted_rows : Int64
  mut evicted_events : Int64
  timeline_sec : Array[Double]
  series_raw_temp : Array[@uplot.Sample]
  series_sql_smooth : Array[@uplot.Sample]
  series_credit_kib : Array[@uplot.Sample]
  series_used_kib : Array[@uplot.Sample]
  timeline_ts_ms : Array[Int64]
  mut active_sql : String
  mut last_sql_report : SqlQueryReport
}

///|
pub fn default_sql_preset() -> String {
  let sql =
    #|SELECT
    #|  subsystem,
    #|  COUNT(*) AS samples,
    #|  COUNT(metric) AS non_null,
    #|  ROUND(AVG(metric), 2) AS mean_val,
    #|  ROUND(MAX(metric), 2) AS peak_val,
    #|  SUM(CASE WHEN is_fault THEN 1 ELSE 0 END) AS faults
    #|FROM telemetry
    #|GROUP BY subsystem
    #|ORDER BY subsystem;
  sql
}

///|
pub fn FlightRecorder::new(
  role~ : LinkRole = Loopback,
  limits~ : CaptureLimits = CaptureLimits::default(),
) -> FlightRecorder raise {
  let limits = {
    ..limits,
    batches: limits.batches.max(1),
    ipc_bytes: limits.ipc_bytes.max(1),
    telemetry_rows: limits.telemetry_rows.max(1),
    event_rows: limits.event_rows.max(1),
  }
  let link = LinkLab::new(initial_max_data=14336L, role~, limits=limits.link)
  let db = init_analytics_db()
  let charts = ChartDeck::new()
  let preset = default_sql_preset()
  let event_seq = ingest_qmux_events(
    db,
    0L,
    link.events,
    link.server_max_data,
    0L,
  )
  let rec : FlightRecorder = {
    link,
    db,
    charts,
    tick_count: 0L,
    now_ms: 0L,
    event_seq,
    next_dropout_ticks: 0,
    decoded_batches_count: 0L,
    ingested_rows_count: 0L,
    recorded_batches: [],
    limits,
    retained_streams: [],
    retained_bytes: 0,
    retained_rows: 0,
    evicted_batches: 0L,
    evicted_rows: 0L,
    evicted_events: 0L,
    timeline_sec: [],
    series_raw_temp: [],
    series_sql_smooth: [],
    series_credit_kib: [],
    series_used_kib: [],
    timeline_ts_ms: [],
    active_sql: preset,
    last_sql_report: run_sql_script(db, preset),
  }
  rec
}

///|
pub fn FlightRecorder::reset(self : FlightRecorder) -> Unit raise {
  let font = self.charts.font
  let w = self.charts.width
  let th = self.charts.top_height
  let bh = self.charts.bottom_height
  let dpr = self.charts.dpr
  self.link = LinkLab::new(
    initial_max_data=14336L,
    role=self.link.role,
    limits=self.limits.link,
  )
  self.db = init_analytics_db()
  self.tick_count = 0L
  self.now_ms = 0L
  self.next_dropout_ticks = 0
  self.decoded_batches_count = 0L
  self.ingested_rows_count = 0L
  self.recorded_batches.clear()
  self.retained_streams.clear()
  self.retained_bytes = 0
  self.retained_rows = 0
  self.evicted_batches = 0L
  self.evicted_rows = 0L
  self.evicted_events = 0L
  self.timeline_sec.clear()
  self.series_raw_temp.clear()
  self.series_sql_smooth.clear()
  self.series_credit_kib.clear()
  self.series_used_kib.clear()
  self.timeline_ts_ms.clear()
  self.charts.zoom_range = None
  self.event_seq = ingest_qmux_events(
    self.db,
    0L,
    self.link.events,
    self.link.server_max_data,
    0L,
  )
  if font.length() > 0 {
    self.charts.configure(w, th, bh, dpr, font)
  }
  self.last_sql_report = run_sql_script(self.db, self.active_sql)
}

///|
fn FlightRecorder::synthesize_samples(
  self : FlightRecorder,
  ts_ms : Int64,
  force_null : Bool,
) -> Array[TelemetrySample] {
  let t = ts_ms.to_double() / 1000.0
  let wave = @math.sin(t * 1.4) * 14.0 + @math.cos(t * 0.45) * 6.0
  let spike = if self.tick_count > 0L && self.tick_count % 17L == 0L {
    26.5
  } else {
    0.0
  }
  let base_temp = 78.0 + wave + spike
  let prop_metric : Double? = if force_null { None } else { Some(base_temp) }
  let bus_v = 28.2 + @math.cos(t * 2.1) * 0.85
  let nav_alt = 1120.0 + @math.sin(t * 0.3) * 85.0
  let io_lat = 4.2 + (@math.sin(t * 3.1) + 1.0) * 3.4 + spike * 0.4
  [
    {
      ts_ms,
      channel_id: 0L,
      subsystem: "propulsion",
      metric: prop_metric,
      aux: 142.0 + wave * 1.8,
      is_fault: force_null || spike > 20.0,
    },
    {
      ts_ms,
      channel_id: 1L,
      subsystem: "avionics_bus",
      metric: Some(bus_v),
      aux: 18.4,
      is_fault: bus_v < 27.5,
    },
    {
      ts_ms,
      channel_id: 2L,
      subsystem: "guidance_nav",
      metric: Some(nav_alt),
      aux: 2.1,
      is_fault: false,
    },
    {
      ts_ms,
      channel_id: 3L,
      subsystem: "telemetry_io",
      metric: Some(io_lat),
      aux: self.link.queued_client_bytes().to_double(),
      is_fault: spike > 20.0,
    },
  ]
}

///|
fn FlightRecorder::consume_completed_streams(
  self : FlightRecorder,
  completed : Array[(Int64, Bytes)],
) -> Unit raise {
  for pair in completed {
    let (stream_id, ipc_bytes) = pair
    let batches = decode_telemetry_stream(ipc_bytes)
    if batches.is_empty() {
      continue
    }
    let mut rows = 0L
    let mut min_ts_ms : Int64? = None
    let mut max_ts_ms : Int64? = None
    if batches.length() > self.limits.batches ||
      ipc_bytes.length() > self.limits.ipc_bytes {
      raise @arrow.ArrowError::LimitExceeded("capture_stream_limit")
    }
    for batch in batches {
      if batch.num_rows > self.limits.telemetry_rows.to_int64() - rows {
        raise @arrow.ArrowError::LimitExceeded("capture_row_limit")
      }
      validate_telemetry_batch(batch)
      rows += batch.num_rows
    }
    self.make_capture_room(batches.length(), rows.to_int(), ipc_bytes.length())
    for batch in batches {
      let appended = append_telemetry_batch(self.db, stream_id, batch)
      self.decoded_batches_count += 1L
      self.ingested_rows_count += appended.to_int64()
      self.recorded_batches.push(batch)
      let timestamps = @arrow.PrimitiveArray::signed(batch.columns[0])
      let channels = @arrow.PrimitiveArray::signed(batch.columns[1])
      let metrics = @arrow.PrimitiveArray::float64(batch.columns[3])
      for row in 0L..<batch.num_rows {
        if timestamps.get(row) is Some(ts) {
          min_ts_ms = Some(min_ts_ms.unwrap_or(ts).min(ts))
          max_ts_ms = Some(max_ts_ms.unwrap_or(ts).max(ts))
          if self.link.role == Receiver && channels.get(row) is Some(0L) {
            self.now_ms = ts
            self.tick_count += 1L
            self.append_point(ts, metrics.get(row))
          }
        }
      }
    }
    self.retained_streams.push({
      stream_id,
      bytes: ipc_bytes.length(),
      rows: rows.to_int(),
      batches: batches.length(),
      min_ts_ms,
      max_ts_ms,
    })
    self.retained_bytes += ipc_bytes.length()
    self.retained_rows += rows.to_int()
  }
}

///|
fn FlightRecorder::make_capture_room(
  self : FlightRecorder,
  batches : Int32,
  rows : Int32,
  bytes : Int32,
) -> Unit raise {
  while self.recorded_batches.length() > self.limits.batches - batches ||
        self.retained_rows > self.limits.telemetry_rows - rows ||
        self.retained_bytes > self.limits.ipc_bytes - bytes {
    let oldest = self.retained_streams[0]
    self.discard_prefix("telemetry", oldest.rows)
    ignore(self.retained_streams.remove(0))
    for _ in 0..<oldest.batches {
      ignore(self.recorded_batches.remove(0))
    }
    self.retained_bytes -= oldest.bytes
    self.retained_rows -= oldest.rows
    self.evicted_batches += oldest.batches.to_int64()
    self.evicted_rows += oldest.rows.to_int64()
  }
}

///|
fn FlightRecorder::discard_prefix(
  self : FlightRecorder,
  table : String,
  rows : Int32,
) -> Unit raise @arrow.ArrowError {
  match self.db.discard_table_prefix(table, rows) {
    Ok(_) => ()
    Err(detail) => raise Invalid(detail)
  }
}

///|
fn FlightRecorder::record_events(
  self : FlightRecorder,
  events : Array[WireLogEntry],
) -> Unit raise {
  if events.is_empty() {
    return
  }
  self.event_seq = ingest_qmux_events(
    self.db,
    self.event_seq,
    events,
    self.link.server_max_data,
    self.link.queued_client_bytes(),
  )
  let cutoff = self.event_seq - self.limits.event_rows.to_int64()
  if cutoff > self.evicted_events {
    self.discard_prefix("qmux_events", (cutoff - self.evicted_events).to_int())
    self.evicted_events = cutoff
  }
}

///|
fn FlightRecorder::rollback_tick(
  self : FlightRecorder,
  previous_time : Int64,
) -> Unit {
  self.tick_count -= 1L
  self.now_ms = previous_time
}

///|
fn FlightRecorder::refresh_visuals(self : FlightRecorder) -> Unit raise {
  let smooth_map = query_rolling_overlay(self.db)
  for i = 0; i < self.timeline_ts_ms.length(); i = i + 1 {
    let ts = self.timeline_ts_ms[i]
    self.series_sql_smooth[i] = match smooth_map.get(ts) {
      Some(v) => Value(v)
      None => Null
    }
  }
  self.charts.update_series(
    self.timeline_sec,
    self.series_raw_temp,
    self.series_sql_smooth,
    self.series_credit_kib,
    self.series_used_kib,
  )
  self.last_sql_report = run_sql_script(self.db, self.active_sql)
}

///|
pub fn FlightRecorder::step_ticks(
  self : FlightRecorder,
  steps : Int32,
  refresh~ : Bool = true,
) -> Unit raise {
  let count = if steps < 1 { 1 } else { steps }
  let mut step = 0
  while step < count {
    step += 1
    let previous_time = self.now_ms
    self.tick_count += 1L
    self.now_ms = self.tick_count * 100L
    let is_dropout = self.next_dropout_ticks > 0
    let samples = self.synthesize_samples(self.now_ms, is_dropout)
    let (ipc_bytes, _) = encode_telemetry_stream(samples)
    let (stream, completed, delta_events) = self.link.enqueue_ipc_stream(
      ipc_bytes,
      self.now_ms,
    )
    self.consume_completed_streams(completed)
    self.record_events(delta_events)
    if stream is None {
      self.rollback_tick(previous_time)
      break
    }
    if is_dropout {
      self.next_dropout_ticks -= 1
    }

    if self.tick_count % 6L == 0L {
      let queued = self.link.queued_client_bytes()
      self.record_events(
        self.link.send_heartbeat_datagram(
          "hb#" + self.tick_count.to_string() + " q=" + queued.to_string() + "B",
          self.now_ms,
        ),
      )
    }

    if self.link.role == Loopback {
      self.append_point(self.now_ms, samples[0].metric)
    }
  }
  if refresh && self.link.role != Sender {
    self.refresh_visuals()
  }
}

///|
pub fn FlightRecorder::manual_grant_credit(
  self : FlightRecorder,
  delta_bytes : Int64,
) -> Unit raise {
  let (completed, events) = self.link.grant_credit(delta_bytes, self.now_ms)
  self.consume_completed_streams(completed)
  let queued = self.link.queued_client_bytes()
  self.record_events(events)
  if !self.series_credit_kib.is_empty() {
    let last = self.series_credit_kib.length() - 1
    self.series_credit_kib[last] = Value(
      self.link.server_max_data.to_double() / 1024.0,
    )
    self.series_used_kib[last] = Value(
      (self.link.rx_consumed_bytes + queued).to_double() / 1024.0,
    )
  }
  self.refresh_visuals()
}

///|
pub fn FlightRecorder::trigger_reset_at_demo(
  self : FlightRecorder,
) -> Unit raise {
  let previous_time = self.now_ms
  self.tick_count = self.tick_count + 1L
  self.now_ms = self.tick_count * 100L
  let samples = self.synthesize_samples(self.now_ms, false)
  let (valid_ipc, _) = encode_telemetry_stream(samples)
  let (completed, events) = self.link.trigger_partial_reset_burst(
    valid_ipc,
    self.now_ms,
  )
  self.consume_completed_streams(completed)
  self.record_events(events)
  if self.link.send_status != "" {
    self.rollback_tick(previous_time)
  }
  if self.link.role == Loopback && self.link.send_status == "" {
    self.append_point(self.now_ms, samples[0].metric)
  }
  self.refresh_visuals()
}

///|
pub fn FlightRecorder::send_ping(self : FlightRecorder) -> Unit raise {
  self.now_ms = self.now_ms + 5L
  let events = self.link.send_ping_probe(self.now_ms)
  self.record_events(events)
  self.last_sql_report = run_sql_script(self.db, self.active_sql)
}

///|
pub fn FlightRecorder::execute_user_sql(
  self : FlightRecorder,
  sql : String,
) -> SqlQueryReport {
  self.active_sql = sql
  let report = run_sql_script(self.db, sql)
  self.last_sql_report = report
  report
}

///|
pub fn FlightRecorder::state_json(self : FlightRecorder) -> Json {
  let ev_items : Array[Json] = []
  let start = if self.link.events.length() > 28 {
    self.link.events.length() - 28
  } else {
    0
  }
  for i = self.link.events.length() - 1; i >= start; i = i - 1 {
    let e = self.link.events[i]
    ev_items.push(
      Json::object({
        "ts_ms": Json::number(e.ts_ms.to_double()),
        "stream_id": Json::number(e.stream_id.to_double()),
        "kind": Json::string(e.kind),
        "bytes": Json::number(e.bytes.to_double()),
        "detail": Json::string(e.detail),
      }),
    )
  }
  let sql = self.last_sql_report
  let sql_json = Json::object({
    "ok": Json::boolean(sql.ok),
    "error": Json::string(sql.error),
    "columns": Json::array(sql.columns.map(Json::string)),
    "types": Json::array(sql.types.map(Json::string)),
    "rows": Json::array(sql.rows.map(r => Json::array(r.map(Json::string)))),
    "row_count": Json::number(sql.row_count.to_double()),
    "logical_plan": Json::string(sql.logical_plan),
    "physical_plan": Json::string(sql.physical_plan),
  })
  let zoom_json : Json = match self.charts.zoom_range {
    Some(r) =>
      Json::object({ "min": Json::number(r.min), "max": Json::number(r.max) })
    None => Json::null()
  }
  Json::object({
    "tick_count": Json::number(self.tick_count.to_double()),
    "now_ms": Json::number(self.now_ms.to_double()),
    "mtu": Json::number(self.link.mtu.to_double()),
    "auto_grant": Json::boolean(self.link.auto_grant),
    "server_max_data": Json::number(self.link.server_max_data.to_double()),
    "rx_consumed_bytes": Json::number(self.link.rx_consumed_bytes.to_double()),
    "queued_client_bytes": Json::number(
      self.link.queued_client_bytes().to_double(),
    ),
    "total_wire_records": Json::number(self.link.total_wire_records.to_double()),
    "total_wire_bytes": Json::number(self.link.total_wire_bytes.to_double()),
    "blocked_events": Json::number(self.link.blocked_events.to_double()),
    "reset_at_events": Json::number(self.link.reset_at_events.to_double()),
    "datagram_events": Json::number(self.link.datagram_events.to_double()),
    "last_pong_id": Json::number(self.link.last_pong_id.to_double()),
    "last_rtt_ms": Json::number(self.link.last_rtt_ms),
    "capture": self.capture_json(),
    "send_status": Json::string(self.link.send_status),
    "decoded_batches": Json::number(self.decoded_batches_count.to_double()),
    "ingested_rows": Json::number(self.ingested_rows_count.to_double()),
    "wire_hex": Json::string(hex_preview(self.link.last_wire_sample, 96)),
    "wire_sample_len": Json::number(
      self.link.last_wire_sample.length().to_double(),
    ),
    "zoom": zoom_json,
    "events": Json::array(ev_items),
    "sql": sql_json,
  })
}

///|
pub fn run_headless_workload(
  batches_count : Int32,
  font : Bytes,
) -> Int32 raise {
  let rec = FlightRecorder::new()
  if font.length() > 0 {
    rec.charts.configure(640.0, 220.0, 170.0, 1.0, font)
  }
  rec.step_ticks(batches_count, refresh=true)
  if font.length() > 0 && rec.charts.top_chart is Some(top) {
    ignore(top.draw())
  }
  if font.length() > 0 && rec.charts.bottom_chart is Some(bot) {
    ignore(bot.draw())
  }
  rec.ingested_rows_count.to_int()
}

///|
fn FlightRecorder::append_point(
  self : FlightRecorder,
  ts_ms : Int64,
  metric : Double?,
) -> Unit {
  let sec = ts_ms.to_double() / 1000.0
  let raw_sample : @uplot.Sample = match metric {
    Some(v) => Value(v)
    None => Null
  }
  let credit_kib = self.link.server_max_data.to_double() / 1024.0
  let used_kib = (self.link.rx_consumed_bytes + self.link.queued_client_bytes()).to_double() /
    1024.0
  self.timeline_ts_ms.push(ts_ms)
  self.timeline_sec.push(sec)
  self.series_raw_temp.push(raw_sample)
  self.series_sql_smooth.push(Null)
  self.series_credit_kib.push(Value(credit_kib))
  self.series_used_kib.push(Value(used_kib))
  if self.timeline_sec.length() > 240 {
    ignore(self.timeline_ts_ms.remove(0))
    ignore(self.timeline_sec.remove(0))
    ignore(self.series_raw_temp.remove(0))
    ignore(self.series_sql_smooth.remove(0))
    ignore(self.series_credit_kib.remove(0))
    ignore(self.series_used_kib.remove(0))
  }
}

///|
pub fn FlightRecorder::receive_wire(
  self : FlightRecorder,
  record : Bytes,
  elapsed_ms : Int64,
) -> Unit raise {
  let (completed, events) = self.link.receive_record(
    record,
    elapsed_ms,
    self.now_ms,
  )
  self.consume_completed_streams(completed)
  self.record_events(events)
  if self.link.role == Receiver && (!completed.is_empty() || !events.is_empty()) {
    self.refresh_visuals()
  }
}

///|
pub fn FlightRecorder::send_wire_ping(
  self : FlightRecorder,
  elapsed_ms : Int64,
) -> Unit raise {
  ignore(self.link.send_ping_probe(elapsed_ms))
}

///|
fn FlightRecorder::capture_json(self : FlightRecorder) -> Json {
  let mut min_ts : Int64? = None
  let mut max_ts : Int64? = None
  for stream in self.retained_streams {
    if stream.min_ts_ms is Some(ts) {
      min_ts = Some(min_ts.unwrap_or(ts).min(ts))
    }
    if stream.max_ts_ms is Some(ts) {
      max_ts = Some(max_ts.unwrap_or(ts).max(ts))
    }
  }
  Json::object({
    "retained_rows": Json::number(self.retained_rows.to_double()),
    "retained_batches": Json::number(self.recorded_batches.length().to_double()),
    "retained_ipc_bytes": Json::number(self.retained_bytes.to_double()),
    "evicted_rows": Json::number(self.evicted_rows.to_double()),
    "evicted_batches": Json::number(self.evicted_batches.to_double()),
    "evicted_events": Json::number(self.evicted_events.to_double()),
    "wire_log_evicted": Json::number(
      (self.link.event_count - self.link.events.length().to_int64()).to_double(),
    ),
    "min_ts_ms": min_ts
    .map(ts => Json::number(ts.to_double()))
    .unwrap_or(Json::null()),
    "max_ts_ms": max_ts
    .map(ts => Json::number(ts.to_double()))
    .unwrap_or(Json::null()),
    "buffered_receive_bytes": Json::number(
      self.link.buffered_receive_bytes.to_double(),
    ),
    "pending_send_bytes": Json::number(self.link.pending_bytes().to_double()),
    "rejected_sends": Json::number(self.link.rejected_sends.to_double()),
    "opened_streams": Json::number(self.link.opened_streams.to_double()),
  })
}
