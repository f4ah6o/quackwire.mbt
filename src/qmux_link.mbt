///|
pub(all) struct PendingSend {
  stream_id : Int64
  payload : Bytes
  mut offset : Int32
  fin : Bool
}

///|
pub(all) struct WireLogEntry {
  ts_ms : Int64
  stream_id : Int64
  kind : String
  bytes : Int64
  detail : String
}

///|
pub(all) struct LinkLab {
  client : @qmux.Connection
  server : @qmux.Connection
  mut mtu : Int32
  mut auto_grant : Bool
  mut server_max_data : Int64
  mut server_max_uni_streams : Int64
  mut rx_consumed_bytes : Int64
  mut total_wire_records : Int64
  mut total_wire_bytes : Int64
  mut blocked_events : Int64
  mut reset_at_events : Int64
  mut datagram_events : Int64
  mut last_ping_id : Int64
  mut last_pong_id : Int64
  mut last_rtt_ms : Double
  mut ping_sent_ms : Int64
  mut last_wire_sample : Bytes
  pending_sends : Array[PendingSend]
  rx_buffers : Map[Int64, @buffer.Buffer]
  events : Array[WireLogEntry]
}

///|
pub fn LinkLab::new(
  initial_max_data~ : Int64 = 12288L,
) -> LinkLab raise @qmux.QmuxError {
  let client_params : @qmux.Parameters = {
    ..@qmux.Parameters::default(),
    max_datagram_frame_size: 512L,
    reset_stream_at: true,
  }
  let server_max_uni = 64L
  let server_params : @qmux.Parameters = {
    ..@qmux.Parameters::default(),
    max_data: initial_max_data,
    uni: 65536L,
    streams_uni: server_max_uni,
    max_datagram_frame_size: 512L,
    reset_stream_at: true,
  }
  let client = @qmux.Connection::new(
    Client,
    parameters=client_params,
    now_ms=0L,
  )
  let server = @qmux.Connection::new(
    Server,
    parameters=server_params,
    now_ms=0L,
  )
  let lab : LinkLab = {
    client,
    server,
    mtu: 512,
    auto_grant: true,
    server_max_data: initial_max_data,
    server_max_uni_streams: server_max_uni,
    rx_consumed_bytes: 0L,
    total_wire_records: 0L,
    total_wire_bytes: 0L,
    blocked_events: 0L,
    reset_at_events: 0L,
    datagram_events: 0L,
    last_ping_id: 0L,
    last_pong_id: 0L,
    last_rtt_ms: 0.4,
    ping_sent_ms: 0L,
    last_wire_sample: b"",
    pending_sends: [],
    rx_buffers: Map([]),
    events: [],
  }
  ignore(lab.pump_wire(0L))
  lab
}

///|
pub fn LinkLab::set_mtu(self : LinkLab, mtu : Int32) -> Unit {
  self.mtu = if mtu < 64 { 64 } else { mtu }
}

///|
pub fn LinkLab::set_auto_grant(self : LinkLab, enabled : Bool) -> Unit {
  self.auto_grant = enabled
}

///|
fn LinkLab::push_event(
  self : LinkLab,
  ts_ms : Int64,
  stream_id : Int64,
  kind : String,
  bytes : Int64,
  detail : String,
) -> Unit {
  self.events.push({ ts_ms, stream_id, kind, bytes, detail, })
  if self.events.length() > 80 {
    ignore(self.events.remove(0))
  }
}

///|
pub fn LinkLab::queued_client_bytes(self : LinkLab) -> Int64 {
  let mut sum = 0L
  for item in self.pending_sends {
    let rem = item.payload.length() - item.offset
    if rem > 0 {
      sum = sum + rem.to_int64()
    }
  }
  sum
}

///|
pub fn LinkLab::enqueue_ipc_stream(
  self : LinkLab,
  payload : Bytes,
  now_ms : Int64,
) -> (Int64?, Array[(Int64, Bytes)], Array[WireLogEntry]) raise @qmux.QmuxError {
  let before_len = self.events.length()
  let opened = self.client.open_stream(Uni)
  match opened {
    Some(stream_id) => {
      self.pending_sends.push({ stream_id, payload, offset: 0, fin: true, })
      let completed = self.flush_and_pump(now_ms)
      let delta = self.events_since(before_len)
      (Some(stream_id), completed, delta)
    }
    None => {
      let completed = self.flush_and_pump(now_ms)
      let delta = self.events_since(before_len)
      (None, completed, delta)
    }
  }
}

///|
pub fn LinkLab::send_heartbeat_datagram(
  self : LinkLab,
  text : String,
  now_ms : Int64,
) -> Array[WireLogEntry] raise @qmux.QmuxError {
  let before_len = self.events.length()
  let raw = @utf8.encode(text)
  self.client.send_datagram(raw[:])
  ignore(self.pump_wire(now_ms))
  self.events_since(before_len)
}

///|
pub fn LinkLab::send_ping_probe(
  self : LinkLab,
  now_ms : Int64,
) -> Array[WireLogEntry] raise @qmux.QmuxError {
  let before_len = self.events.length()
  self.last_ping_id = self.last_ping_id + 1L
  self.ping_sent_ms = now_ms
  self.client.ping(self.last_ping_id)
  ignore(self.pump_wire(now_ms))
  self.events_since(before_len)
}

///|
pub fn LinkLab::grant_credit(
  self : LinkLab,
  delta_bytes : Int64,
  now_ms : Int64,
) -> (Array[(Int64, Bytes)], Array[WireLogEntry]) raise @qmux.QmuxError {
  let before_len = self.events.length()
  if delta_bytes > 0L {
    self.server_max_data = self.server_max_data + delta_bytes
    self.server.grant_data(self.server_max_data)
  }
  self.server_max_uni_streams = self.server_max_uni_streams + 32L
  self.server.grant_streams(Uni, self.server_max_uni_streams)
  self.push_event(
    now_ms,
    -1L,
    "MAX_DATA",
    self.server_max_data,
    "Granted +" + delta_bytes.to_string() + " B credit",
  )
  let initial = self.pump_wire(now_ms)
  let completed = self.flush_and_pump(now_ms)
  for pair in completed {
    initial.push(pair)
  }
  (initial, self.events_since(before_len))
}

///|
pub fn LinkLab::trigger_partial_reset_burst(
  self : LinkLab,
  valid_ipc : Bytes,
  now_ms : Int64,
) -> (Array[(Int64, Bytes)], Array[WireLogEntry]) raise @qmux.QmuxError {
  let before_len = self.events.length()
  if self.server.peer_opened(Uni) + 2L >= self.server_max_uni_streams {
    self.server_max_uni_streams = self.server_max_uni_streams + 16L
    self.server.grant_streams(Uni, self.server_max_uni_streams)
    ignore(self.pump_wire(now_ms))
  }
  let needed = self.rx_consumed_bytes + valid_ipc.length().to_int64() + 512L
  if needed > self.server_max_data {
    self.server_max_data = needed
    self.server.grant_data(self.server_max_data)
    ignore(self.pump_wire(now_ms))
  }
  guard self.client.open_stream(Uni) is Some(stream_id) else {
    return ([], self.events_since(before_len))
  }
  let combined = @buffer.Buffer()
  combined.write_bytesview(valid_ipc[:])
  let stale_tail = b"STALE_UNTERMINATED_BURST_TAIL_DROPPED_BY_RESET_STREAM_AT_0x53_PADDING_BYTES"
  combined.write_bytesview(stale_tail[:])
  let full = combined.to_bytes()
  let mut off = 0
  while off < full.length() {
    let n = self.client.write(stream_id, full[off:], fin=false)
    if n <= 0 {
      break
    }
    off = off + n
  }
  let reliable = valid_ipc.length().to_int64()
  self.client.reset_stream_at(stream_id, 0x53L, reliable)
  let completed = self.flush_and_pump(now_ms)
  (completed, self.events_since(before_len))
}

///|
fn LinkLab::events_since(self : LinkLab, start : Int32) -> Array[WireLogEntry] {
  let actual_start = if start < 0 {
    0
  } else if start > self.events.length() {
    self.events.length()
  } else {
    start
  }
  let out : Array[WireLogEntry] = []
  for i = actual_start; i < self.events.length(); i = i + 1 {
    out.push(self.events[i])
  }
  out
}

///|
fn LinkLab::flush_pending_writes(self : LinkLab) -> Bool raise @qmux.QmuxError {
  let mut progressed = false
  let mut i = 0
  while i < self.pending_sends.length() {
    let item = self.pending_sends[i]
    let rem = item.payload.length() - item.offset
    if rem <= 0 {
      ignore(self.pending_sends.remove(i))
      continue
    }
    let chunk_len = if rem < self.mtu { rem } else { self.mtu }
    let is_last = item.offset + chunk_len == item.payload.length()
    let slice = item.payload[item.offset:item.offset + chunk_len]
    let accepted = self.client.write(
      item.stream_id,
      slice,
      fin=item.fin && is_last,
    )
    if accepted > 0 {
      item.offset = item.offset + accepted
      progressed = true
      if item.offset >= item.payload.length() {
        ignore(self.pending_sends.remove(i))
        continue
      }
    }
    i = i + 1
  }
  progressed
}

///|
pub fn LinkLab::flush_and_pump(
  self : LinkLab,
  now_ms : Int64,
) -> Array[(Int64, Bytes)] raise @qmux.QmuxError {
  let completed : Array[(Int64, Bytes)] = []
  let mut guard_iters = 0
  while guard_iters < 64 {
    guard_iters = guard_iters + 1
    let wrote = self.flush_pending_writes()
    let before_wire = self.total_wire_records
    let batch_done = self.pump_wire(now_ms)
    let wire_moved = self.total_wire_records > before_wire
    for pair in batch_done {
      completed.push(pair)
    }
    if !wrote && !wire_moved && batch_done.is_empty() {
      break
    }
  }
  completed
}

///|
fn LinkLab::deliver_sliced(
  sender : @qmux.Connection,
  receiver : @qmux.Connection,
  mtu : Int32,
  now_ms : Int64,
  on_record : (Bytes) -> Unit,
  on_event : (@qmux.Event) -> Unit,
) -> Bool raise @qmux.QmuxError {
  let records = sender.take_output()
  if records.is_empty() {
    return false
  }
  let step = if mtu < 64 { 64 } else { mtu }
  for rec in records {
    on_record(rec)
    let mut off = 0
    while off < rec.length() {
      let take = if rec.length() - off < step {
        rec.length() - off
      } else {
        step
      }
      receiver.receive(rec[off:off + take], on_event, now_ms~)
      off = off + take
    }
    sender.record_sent(now_ms)
  }
  true
}

///|
fn LinkLab::pump_wire(
  self : LinkLab,
  now_ms : Int64,
) -> Array[(Int64, Bytes)] raise @qmux.QmuxError {
  let completed : Array[(Int64, Bytes)] = []
  let mut rounds = 0
  while rounds < 12 {
    rounds = rounds + 1
    let mut moved = false
    let server_events : Array[@qmux.Event] = []
    let c2s = LinkLab::deliver_sliced(
      self.client,
      self.server,
      self.mtu,
      now_ms,
      rec => {
        self.total_wire_records = self.total_wire_records + 1L
        self.total_wire_bytes = self.total_wire_bytes + rec.length().to_int64()
        self.last_wire_sample = rec
      },
      ev => server_events.push(ev),
    )
    if c2s {
      moved = true
    }
    for ev in server_events {
      match ev {
        Ready(_) =>
          self.push_event(
            now_ms, -1L, "READY", 0L, "Negotiated QX_TRANSPORT_PARAMETERS (draft-02)",
          )
        Data(id, chunk, fin) => {
          let buf = match self.rx_buffers.get(id) {
            Some(existing) => existing
            None => {
              let fresh = @buffer.Buffer()
              self.rx_buffers[id] = fresh
              fresh
            }
          }
          buf.write_bytesview(chunk[:])
          self.rx_consumed_bytes = self.rx_consumed_bytes +
            chunk.length().to_int64()
          if fin {
            let full = buf.to_bytes()
            self.rx_buffers.remove(id)
            completed.push((id, full))
            self.push_event(
              now_ms,
              id,
              "STREAM_FIN",
              full.length().to_int64(),
              "Arrow IPC stream complete (" + full.length().to_string() + " B)",
            )
          }
          if self.auto_grant {
            let headroom = self.server_max_data - self.rx_consumed_bytes
            if headroom < 6144L {
              self.server_max_data = self.rx_consumed_bytes + 12288L
              self.server.grant_data(self.server_max_data)
            }
            if self.server.peer_opened(Uni) + 8L >= self.server_max_uni_streams {
              self.server_max_uni_streams = self.server_max_uni_streams + 32L
              self.server.grant_streams(Uni, self.server_max_uni_streams)
            }
          }
        }
        ResetAt(id, code, final_size, reliable_size) => {
          self.reset_at_events = self.reset_at_events + 1L
          match self.rx_buffers.get(id) {
            Some(buf) => {
              let raw = buf.to_bytes()
              self.rx_buffers.remove(id)
              let prefix_len = reliable_size.to_int()
              if prefix_len > 0 && prefix_len <= raw.length() {
                let prefix_buf = @buffer.Buffer()
                prefix_buf.write_bytesview(raw[0:prefix_len])
                let prefix = prefix_buf.to_bytes()
                completed.push((id, prefix))
              }
            }
            None => ()
          }
          self.push_event(
            now_ms,
            id,
            "RESET_STREAM_AT",
            reliable_size,
            "code=" +
            code.to_string() +
            " reliable=" +
            reliable_size.to_string() +
            "/" +
            final_size.to_string() +
            " B",
          )
        }
        DataBlocked(limit) => {
          self.blocked_events = self.blocked_events + 1L
          self.push_event(
            now_ms,
            -1L,
            "DATA_BLOCKED",
            limit,
            "Connection credit ceiling hit at " + limit.to_string() + " B",
          )
        }
        StreamDataBlocked(id, limit) => {
          self.blocked_events = self.blocked_events + 1L
          self.push_event(
            now_ms,
            id,
            "STREAM_BLOCKED",
            limit,
            "Stream " +
            id.to_string() +
            " blocked at " +
            limit.to_string() +
            " B",
          )
        }
        StreamsBlocked(_, limit) => {
          self.blocked_events = self.blocked_events + 1L
          self.push_event(
            now_ms,
            -1L,
            "STREAMS_BLOCKED",
            limit,
            "Uni stream count ceiling at " + limit.to_string(),
          )
          self.server_max_uni_streams = self.server_max_uni_streams + 32L
          self.server.grant_streams(Uni, self.server_max_uni_streams)
        }
        Datagram(payload) => {
          self.datagram_events = self.datagram_events + 1L
          self.push_event(
            now_ms,
            -1L,
            "DATAGRAM",
            payload.length().to_int64(),
            @utf8.decode_lossy(payload[:]),
          )
        }
        _ => ()
      }
    }

    let client_events : Array[@qmux.Event] = []
    let s2c = LinkLab::deliver_sliced(
      self.server,
      self.client,
      self.mtu,
      now_ms,
      rec => {
        self.total_wire_records = self.total_wire_records + 1L
        self.total_wire_bytes = self.total_wire_bytes + rec.length().to_int64()
      },
      ev => client_events.push(ev),
    )
    if s2c {
      moved = true
    }
    for ev in client_events {
      match ev {
        Pong(id) => {
          self.last_pong_id = id
          let delta = (now_ms - self.ping_sent_ms).to_double()
          self.last_rtt_ms = if delta <= 0.0 { 0.35 } else { delta }
          self.push_event(
            now_ms,
            -1L,
            "QX_PONG",
            id,
            "QX_PING #" + id.to_string() + " acked",
          )
        }
        Credit => ()
        _ => ()
      }
    }
    if !moved {
      break
    }
  }
  completed
}
