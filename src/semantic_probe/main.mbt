///|
priv suberror ProbeError {
  ProbeError(String)
}

///|
fn scalar(value : @engine.Scalar) -> Json raise ProbeError {
  match value {
    Null => Json::null()
    Bool(value) => Json::boolean(value)
    Int(value) => Json::string(value.to_string())
    Double(value) => Json::number(value)
    String(value) => Json::string(value)
    _ => raise ProbeError("Unexpected SQL scalar: " + value.to_duckdb_string())
  }
}

///|
fn query(db : @engine.Database, sql : String) -> Json raise ProbeError {
  let result = match db.execute(sql) {
    Ok(result) => result
    Err(error) => raise ProbeError(error.message())
  }
  let rows : Array[Json] = []
  for chunk in result.chunks {
    for row = 0; row < chunk.row_count; row = row + 1 {
      let cells : Array[Json] = []
      for col = 0; col < chunk.columns.length(); col = col + 1 {
        cells.push(scalar(chunk.value_at(row, col)))
      }
      rows.push(Json::array(cells))
    }
  }
  Json::object({
    "columns": Json::array(result.names.map(Json::string)),
    "types": Json::array(result.types.map(t => Json::string(t.sql_name()))),
    "rows": Json::array(rows),
    "chunk_count": Json::number(result.chunks.length().to_double()),
  })
}

///|
fn sample(
  ts_ms : Int64,
  channel_id : Int64,
  subsystem : String,
  metric : Double?,
  aux : Double,
) -> @quackwire.TelemetrySample {
  { ts_ms, channel_id, subsystem, metric, aux, is_fault: metric is None }
}

///|
fn consume(
  db : @engine.Database,
  batches : Array[@arrow.RecordBatch],
  completed : Array[(Int64, Bytes)],
) -> Unit raise {
  for pair in completed {
    let (stream_id, payload) = pair
    for batch in @quackwire.decode_telemetry_stream(payload) {
      ignore(@quackwire.ingest_arrow_batch(db, stream_id, batch))
      batches.push(batch)
    }
  }
}

///|
fn run(mtu : Int, sizes : Array[Int], vector_size : Int) -> Json raise {
  let db = @quackwire.init_analytics_db(vector_size~)
  let batches : Array[@arrow.RecordBatch] = []
  let samples = [
    sample(0L, 0L, "NULL", None, 0.0),
    sample(1L, 0L, "NULL", Some(2.5), 1.0),
    sample(2L, 0L, "NULL", Some(2.5), 2.0),
    sample(3L, 0L, "NULL", Some(-1.25), 3.0),
    sample(4L, 1L, "航法", Some(0.0), 4.0),
    sample(5L, 1L, "航法", None, 5.0),
  ]
  let link = @quackwire.LinkLab::new(initial_max_data=128L)
  link.set_mtu(mtu)
  link.set_auto_grant(false)
  let mut offset = 0
  for size in sizes {
    let (ipc, _) = @quackwire.encode_telemetry_stream(
      samples[offset:offset + size].to_owned(),
    )
    let (_, completed, _) = link.enqueue_ipc_stream(ipc, 1L)
    consume(db, batches, completed)
    offset += size
  }
  let queued_before_grant = link.queued_client_bytes()
  let (complete, _) = link.grant_credit(65536L, 2L)
  consume(db, batches, complete)
  let (ipc, _) = @quackwire.encode_telemetry_stream(samples[offset:].to_owned())
  let (partial, _) = link.trigger_partial_reset_burst(ipc, 3L)
  consume(db, batches, partial)
  ignore(link.send_heartbeat_datagram("semantic-heartbeat", 4L))
  ignore(link.send_ping_probe(5L))
  guard queued_before_grant > 0L && link.queued_client_bytes() == 0L else {
    raise ProbeError("Expected flow credit exhaustion and recovery")
  }
  let frames_sql =
    #|SELECT ts_ms, RANK() OVER (PARTITION BY channel_id ORDER BY metric NULLS LAST) AS r,
    #|  SUM(metric) OVER (PARTITION BY channel_id ORDER BY ts_ms
    #|    ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) AS prev
    #|FROM telemetry ORDER BY ts_ms
  let arrow = @quackwire.export_arrow_file(batches)
  Json::object({
    "mtu": Json::number(mtu.to_double()),
    "sizes": Json::array(sizes.map(size => Json::number(size.to_double()))),
    "wire_records": Json::number(link.total_wire_records.to_double()),
    "events": Json::array(link.events.map(event => Json::object({
      "kind": Json::string(event.kind),
      "time_ms": Json::string(event.ts_ms.to_string()),
      "stream_id": Json::string(event.stream_id.to_string()),
      "bytes": Json::string(event.bytes.to_string()),
      "detail": Json::string(event.detail),
    }))),
    "telemetry": query(db, "SELECT ts_ms, stream_id, channel_id, subsystem, metric, aux, is_fault FROM telemetry ORDER BY ts_ms"),
    "frames": query(db, frames_sql),
    "vector_size": Json::number(vector_size.to_double()),
    "arrow": Json::string(@quackwire.hex_preview(arrow, arrow.length())),
  })
}

///|
fn main {
  let result = try! {
    Json::array([run(64, [1, 3], 2), run(512, [2, 2], 2048)])
  }
  println(result.stringify())
}
