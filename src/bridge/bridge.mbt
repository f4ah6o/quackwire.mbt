///|
let font_buf : Ref[Bytes] = Ref(b"")

///|
let input_buf : Ref[FixedArray[Byte]] = Ref([])

///|
let output_buf : Ref[Bytes] = Ref(b"")

///|
let pixel_buf : Ref[FixedArray[Byte]] = Ref([])

///|
let session : Ref[@quackwire.FlightRecorder?] = Ref(None)

///|
fn rec() -> @quackwire.FlightRecorder {
  session.val.unwrap()
}

///|
fn store_json(j : Json) -> Int {
  output_buf.val = @utf8.encode(j.stringify())
  output_buf.val.length()
}

///|
#export_name("qw_input_size")
pub fn qw_input_size(size : Int) -> Unit {
  input_buf.val = FixedArray::make(size, b'\x00')
}

///|
#export_name("qw_input_byte")
pub fn qw_input_byte(index : Int, value : Int) -> Unit {
  input_buf.val[index] = value.to_byte()
}

///|
#export_name("qw_load_font")
pub fn qw_load_font() -> Unit {
  font_buf.val = Bytes::from_array(input_buf.val)
}

///|
#export_name("qw_init")
pub fn qw_init(
  width : Double,
  top_h : Double,
  bot_h : Double,
  dpr : Double,
  warmup_ticks : Int,
  role : Int,
) -> Int {
  let link_role : @quackwire.LinkRole = match role {
    1 => Sender
    2 => Receiver
    _ => Loopback
  }
  let r = try! @quackwire.FlightRecorder::new(role=link_role)
  if font_buf.val.length() > 0 {
    try! r.charts.configure(width, top_h, bot_h, dpr, font_buf.val)
  }
  if warmup_ticks > 0 {
    try! r.step_ticks(warmup_ticks, refresh=true)
  }
  session.val = Some(r)
  store_json(r.state_json())
}

///|
#export_name("qw_reset")
pub fn qw_reset(warmup_ticks : Int) -> Int {
  let r = rec()
  try! r.reset()
  if warmup_ticks > 0 {
    try! r.step_ticks(warmup_ticks, refresh=true)
  }
  store_json(r.state_json())
}

///|
#export_name("qw_configure_charts")
pub fn qw_configure_charts(
  width : Double,
  top_h : Double,
  bot_h : Double,
  dpr : Double,
) -> Unit {
  let r = rec()
  if font_buf.val.length() > 0 {
    try! r.charts.configure(width, top_h, bot_h, dpr, font_buf.val)
    try! r.charts.update_series(
      r.timeline_sec,
      r.series_raw_temp,
      r.series_sql_smooth,
      r.series_credit_kib,
      r.series_used_kib,
    )
  }
}

///|
#export_name("qw_tick")
pub fn qw_tick(steps : Int) -> Int {
  let r = rec()
  try! r.step_ticks(steps, refresh=true)
  store_json(r.state_json())
}

///|
#export_name("qw_set_auto_grant")
pub fn qw_set_auto_grant(enabled : Int) -> Int {
  let r = rec()
  r.link.set_auto_grant(enabled != 0)
  store_json(r.state_json())
}

///|
#export_name("qw_set_mtu")
pub fn qw_set_mtu(mtu : Int) -> Int {
  let r = rec()
  r.link.set_mtu(mtu)
  store_json(r.state_json())
}

///|
#export_name("qw_grant_credit")
pub fn qw_grant_credit(delta_bytes : Int) -> Int {
  let r = rec()
  try! r.manual_grant_credit(delta_bytes.to_int64())
  store_json(r.state_json())
}

///|
#export_name("qw_inject_dropout")
pub fn qw_inject_dropout(ticks : Int) -> Int {
  let r = rec()
  r.next_dropout_ticks = if ticks < 1 { 1 } else { ticks }
  try! r.step_ticks(1, refresh=true)
  store_json(r.state_json())
}

///|
#export_name("qw_trigger_reset_at")
pub fn qw_trigger_reset_at() -> Int {
  let r = rec()
  try! r.trigger_reset_at_demo()
  store_json(r.state_json())
}

///|
#export_name("qw_send_ping")
pub fn qw_send_ping() -> Int {
  let r = rec()
  try! r.send_ping()
  store_json(r.state_json())
}

///|
#export_name("qw_run_sql")
pub fn qw_run_sql() -> Int {
  let r = rec()
  let raw = Bytes::from_array(input_buf.val)
  let sql = @utf8.decode_lossy(raw[:])
  ignore(r.execute_user_sql(sql))
  store_json(r.state_json())
}

///|
#export_name("qw_state_snapshot")
pub fn qw_state_snapshot() -> Int {
  store_json(rec().state_json())
}

///|
#export_name("qw_hover")
pub fn qw_hover(css_x : Double) -> Int {
  let r = rec()
  let j = r.charts.hover_readout(
    css_x,
    r.timeline_sec,
    r.series_raw_temp,
    r.series_sql_smooth,
    r.series_credit_kib,
    r.series_used_kib,
  )
  store_json(j)
}

///|
#export_name("qw_set_zoom")
pub fn qw_set_zoom(has_zoom : Int, min_x : Double, max_x : Double) -> Int {
  let r = rec()
  if has_zoom == 0 {
    try! r.charts.set_zoom(None)
  } else if max_x > min_x {
    try! r.charts.set_zoom(Some({ min: min_x, max: max_x }))
  }
  store_json(r.state_json())
}

///|
#export_name("qw_export_arrow")
pub fn qw_export_arrow() -> Int {
  let r = rec()
  output_buf.val = try! @quackwire.export_arrow_file(r.recorded_batches)
  output_buf.val.length()
}

///|
#export_name("qw_output_byte")
pub fn qw_output_byte(index : Int) -> Int {
  output_buf.val[index].to_int()
}

///|
#export_name("qw_render_top")
pub fn qw_render_top() -> Int {
  let r = rec()
  match r.charts.top_chart {
    Some(chart) => {
      pixel_buf.val = chart.draw().pixels
      pixel_buf.val.length()
    }
    None => {
      pixel_buf.val = []
      0
    }
  }
}

///|
#export_name("qw_render_bottom")
pub fn qw_render_bottom() -> Int {
  let r = rec()
  match r.charts.bottom_chart {
    Some(chart) => {
      pixel_buf.val = chart.draw().pixels
      pixel_buf.val.length()
    }
    None => {
      pixel_buf.val = []
      0
    }
  }
}

///|
#export_name("qw_pixel_byte")
pub fn qw_pixel_byte(index : Int) -> Int {
  pixel_buf.val[index].to_int()
}

///|
#export_name("qw_pixel_rgba")
pub fn qw_pixel_rgba(index : Int) -> Int {
  let off = index * 4
  pixel_buf.val[off].to_int() |
  (pixel_buf.val[off + 1].to_int() << 8) |
  (pixel_buf.val[off + 2].to_int() << 16) |
  (pixel_buf.val[off + 3].to_int() << 24)
}

///|
#export_name("qw_bench")
pub fn qw_bench(batches : Int) -> Int {
  try! @quackwire.run_headless_workload(batches, font_buf.val)
}

///|
let wire_records : Ref[Array[Bytes]] = Ref([])

///|
#export_name("qw_wire_drain")
pub fn qw_wire_drain(elapsed_ms : Double) -> Int {
  wire_records.val = rec().link.take_records(elapsed_ms.to_int64())
  wire_records.val.length()
}

///|
#export_name("qw_wire_read")
pub fn qw_wire_read(index : Int) -> Int {
  output_buf.val = wire_records.val[index]
  output_buf.val.length()
}

///|
#export_name("qw_wire_receive")
pub fn qw_wire_receive(elapsed_ms : Double) -> Int {
  try {
    rec().receive_wire(Bytes::from_array(input_buf.val), elapsed_ms.to_int64())
  } catch {
    error => return store_json(Json::string(error.to_string()))
  }
  0
}

///|
#export_name("qw_wire_ready")
pub fn qw_wire_ready() -> Bool {
  rec().link.is_ready()
}

///|
#export_name("qw_wire_ping")
pub fn qw_wire_ping(elapsed_ms : Double) -> Int {
  try! rec().send_wire_ping(elapsed_ms.to_int64())
  store_json(rec().state_json())
}

///|
#export_name("qw_input_word")
pub fn qw_input_word(offset : Int, word : Int) -> Unit {
  let buffer = input_buf.val
  buffer[offset] = word.to_byte()
  buffer[offset + 1] = (word >> 8).to_byte()
  buffer[offset + 2] = (word >> 16).to_byte()
  buffer[offset + 3] = (word >> 24).to_byte()
}

///|
#export_name("qw_output_word")
pub fn qw_output_word(offset : Int) -> Int {
  let buffer = output_buf.val
  buffer[offset].to_int() |
  (buffer[offset + 1].to_int() << 8) |
  (buffer[offset + 2].to_int() << 16) |
  (buffer[offset + 3].to_int() << 24)
}
