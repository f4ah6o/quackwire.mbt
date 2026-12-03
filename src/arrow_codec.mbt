///|
pub(all) struct TelemetrySample {
  ts_ms : Int64
  channel_id : Int64
  subsystem : String
  metric : Double?
  aux : Double
  is_fault : Bool
}

///|
pub fn telemetry_schema() -> @arrow.Schema raise @arrow.ArrowError {
  let fields : ReadOnlyArray[@arrow.Field] = [
    @arrow.Field::new("ts_ms", Integer(Int64), nullable=false),
    @arrow.Field::new("channel_id", Integer(Int64), nullable=false),
    @arrow.Field::new("subsystem", Utf8, nullable=false),
    @arrow.Field::new("metric", FloatingPoint(Double), nullable=true, metadata=[
      { key: b"unit", value: Some(b"ms_or_celsius"), },
    ]),
    @arrow.Field::new("aux", FloatingPoint(Double), nullable=false),
    @arrow.Field::new("is_fault", Boolean, nullable=false),
  ]
  @arrow.Schema::new(fields, metadata=[
    { key: b"wire_protocol", value: Some(b"draft-ietf-quic-qmux-02"), },
    { key: b"recorder", value: Some(b"quackwire.mbt/0.1.0"), },
  ])
}

///|
pub fn encode_telemetry_stream(
  samples : Array[TelemetrySample],
) -> (Bytes, @arrow.RecordBatch) raise @arrow.ArrowError {
  let schema = telemetry_schema()
  let ts_b = @arrow.ArrayBuilder::new(Integer(Int64))
  let ch_b = @arrow.ArrayBuilder::new(Integer(Int64))
  let sub_b = @arrow.ArrayBuilder::new(Utf8)
  let met_b = @arrow.ArrayBuilder::new(FloatingPoint(Double))
  let aux_b = @arrow.ArrayBuilder::new(FloatingPoint(Double))
  let flt_b = @arrow.ArrayBuilder::new(Boolean)
  for s in samples {
    ts_b.append(Some(Signed(s.ts_ms)))
    ch_b.append(Some(Signed(s.channel_id)))
    sub_b.append(Some(Text(s.subsystem)))
    match s.metric {
      Some(v) => met_b.append(Some(Float64(v)))
      None => met_b.append(None)
    }
    aux_b.append(Some(Float64(s.aux)))
    flt_b.append(Some(Boolean(s.is_fault)))
  }
  let cols : ReadOnlyArray[@arrow.ArrayData] = [
    ts_b.finish(),
    ch_b.finish(),
    sub_b.finish(),
    met_b.finish(),
    aux_b.finish(),
    flt_b.finish(),
  ]
  let batch = @arrow.RecordBatch::new(schema, cols)
  let stream_bytes = @ipc.write_stream(schema, [batch])
  (stream_bytes, batch)
}

///|
pub fn decode_telemetry_stream(
  payload : Bytes,
) -> Array[@arrow.RecordBatch] raise @arrow.ArrowError {
  let reader = @ipc.StreamReader::new(@arrow.Buffer::new(payload).view())
  let out : Array[@arrow.RecordBatch] = []
  while true {
    match reader.next() {
      Some(batch) => out.push(batch)
      None => break
    }
  }
  out
}

///|
pub fn export_arrow_file(
  batches : Array[@arrow.RecordBatch],
) -> Bytes raise @arrow.ArrowError {
  let schema = telemetry_schema()
  let ro = ReadOnlyArray::from_array(batches)
  let metadata : Array[@arrow.KeyValue] = [
    { key: b"format", value: Some(b"quackwire-blackbox-capture"), },
    {
      key: b"batches",
      value: Some(@utf8.encode(batches.length().to_string())),
    },
  ]
  let mut min_ts : Int64? = None
  let mut max_ts : Int64? = None
  for batch in batches {
    let timestamps = @arrow.PrimitiveArray::signed(batch.columns[0])
    for i in 0L..<batch.num_rows {
      if timestamps.get(i) is Some(ts) {
        min_ts = Some(min_ts.unwrap_or(ts).min(ts))
        max_ts = Some(max_ts.unwrap_or(ts).max(ts))
      }
    }
  }
  if min_ts is Some(minimum) && max_ts is Some(maximum) {
    metadata.push({
      key: b"min_ts_ms",
      value: Some(@utf8.encode(minimum.to_string())),
    })
    metadata.push({
      key: b"max_ts_ms",
      value: Some(@utf8.encode(maximum.to_string())),
    })
  }
  @ipc.write_file(schema, ro, metadata=ReadOnlyArray::from_array(metadata))
}

///|
pub fn hex_preview(bytes : Bytes, max_bytes : Int32) -> String {
  let hex_chars = "0123456789abcdef"
  let limit = if bytes.length() < max_bytes {
    bytes.length()
  } else {
    max_bytes
  }
  let sb = StringBuilder()
  for i = 0; i < limit; i = i + 1 {
    if i > 0 {
      if i % 16 == 0 {
        sb.write_char('\n')
      } else if i % 8 == 0 {
        sb.write_string("  ")
      } else {
        sb.write_char(' ')
      }
    }
    let b = bytes[i].to_int()
    let hi = (b >> 4) & 0x0f
    let lo = b & 0x0f
    sb.write_char(hex_chars[hi].to_int().unsafe_to_char())
    sb.write_char(hex_chars[lo].to_int().unsafe_to_char())
  }
  if bytes.length() > limit {
    sb.write_string(
      "\n... (+" + (bytes.length() - limit).to_string() + " bytes)",
    )
  }
  sb.to_string()
}
