///|
fn ingest_arrow_batch_via_scalars(
  db : @engine.Database,
  stream_id : Int64,
  batch : @arrow.RecordBatch,
) -> Int32 raise @arrow.ArrowError {
  let ts_arr = @arrow.PrimitiveArray::signed(batch.columns[0])
  let ch_arr = @arrow.PrimitiveArray::signed(batch.columns[1])
  let sub_arr = @arrow.StringArray::new(batch.columns[2])
  let met_arr = @arrow.PrimitiveArray::float64(batch.columns[3])
  let aux_arr = @arrow.PrimitiveArray::float64(batch.columns[4])
  let flt_arr = @arrow.PrimitiveArray::boolean(batch.columns[5])
  let n = batch.num_rows.to_int()
  let ts_vals : Array[@engine.Scalar] = []
  let sid_vals : Array[@engine.Scalar] = []
  let ch_vals : Array[@engine.Scalar] = []
  let sub_vals : Array[@engine.Scalar] = []
  let met_vals : Array[@engine.Scalar] = []
  let aux_vals : Array[@engine.Scalar] = []
  let flt_vals : Array[@engine.Scalar] = []
  for i = 0; i < n; i = i + 1 {
    let idx = i.to_int64()
    ts_vals.push(
      match ts_arr.get(idx) {
        Some(v) => Int(v)
        None => Null
      },
    )
    sid_vals.push(Int(stream_id))
    ch_vals.push(
      match ch_arr.get(idx) {
        Some(v) => Int(v)
        None => Null
      },
    )
    sub_vals.push(
      match sub_arr.get(idx) {
        Some(v) => String(v)
        None => Null
      },
    )
    met_vals.push(
      match met_arr.get(idx) {
        Some(v) => Double(v)
        None => Null
      },
    )
    aux_vals.push(
      match aux_arr.get(idx) {
        Some(v) => Double(v)
        None => Null
      },
    )
    flt_vals.push(
      match flt_arr.get(idx) {
        Some(v) => Bool(v)
        None => Null
      },
    )
  }
  let types : Array[@engine.LogicalType] = [
    BigInt,
    BigInt,
    BigInt,
    Varchar,
    Double,
    Double,
    Boolean,
  ]
  let columns : Array[@engine.Column] = [
    @engine.Column::nulls(BigInt, 0).append(ts_vals),
    @engine.Column::nulls(BigInt, 0).append(sid_vals),
    @engine.Column::nulls(BigInt, 0).append(ch_vals),
    @engine.Column::nulls(Varchar, 0).append(sub_vals),
    @engine.Column::nulls(Double, 0).append(met_vals),
    @engine.Column::nulls(Double, 0).append(aux_vals),
    @engine.Column::nulls(Boolean, 0).append(flt_vals),
  ]
  let chunk : @engine.Chunk = { types, columns, row_count: n, }
  let names = [
    "ts_ms", "stream_id", "channel_id", "subsystem", "metric", "aux", "is_fault",
  ]
  match db.append_chunk("telemetry", names, chunk) {
    Ok(appended) => appended
    Err(_) => 0
  }
}

///|
fn batch_fixture(size : Int32) -> @arrow.RecordBatch raise @arrow.ArrowError {
  let samples : Array[TelemetrySample] = Array::makei(size, i => {
    ts_ms: i.to_int64(),
    channel_id: (i % 3).to_int64(),
    subsystem: if i % 2 == 0 {
      "NULL"
    } else {
      "航法"
    },
    metric: if i % 3 == 0 {
      None
    } else {
      Some(i.to_double() / 4.0)
    },
    aux: i.to_double() * 0.5,
    is_fault: i % 3 == 0,
  })
  encode_telemetry_stream(samples).1
}

///|
test "typed append agrees with SQL inserts including slices, empty batches, and row IDs" {
  let actual = init_analytics_db(vector_size=64)
  let reference = init_analytics_db(vector_size=64)
  for size in [0, 1, 64, 257] {
    let batch = batch_fixture(size + 1).slice(1L, size.to_int64())
    assert_eq(ingest_arrow_batch(actual, 7L, batch), size)
    // Generate expected rows from the fixture, independently of Arrow decoding
    // and append_chunk. The slice omits the fixture's row zero.
    if size > 0 {
      let values = Array::makei(size, offset => {
        let i = offset + 1
        let subsystem = if i % 2 == 0 { "'NULL'" } else { "'航法'" }
        let metric = if i % 3 == 0 {
          "NULL"
        } else {
          (i.to_double() / 4.0).to_string()
        }
        "(\{i}, 7, \{i % 3}, \{subsystem}, \{metric}, \{i.to_double() * 0.5}, \{i % 3 == 0})"
      })
      match
        reference.execute("INSERT INTO telemetry VALUES " + values.join(",")) {
        Ok(_) => ()
        Err(error) => fail(error.message())
      }
    }
  }
  let sql = "SELECT rowid, * FROM telemetry ORDER BY rowid"
  let read = fn(db : @engine.Database) raise {
    match db.execute(sql) {
      Ok(output) => output
      Err(error) => raise Failure(error.message())
    }
  }
  let left = read(actual)
  let right = read(reference)
  assert_eq(left.names, right.names)
  assert_eq(
    left.types.map(ty => ty.sql_name()),
    right.types.map(ty => ty.sql_name()),
  )
  assert_eq(left.chunks.length(), right.chunks.length())
  for i in 0..<left.chunks.length() {
    let lc = left.chunks[i]
    let rc = right.chunks[i]
    assert_eq(lc.row_count, rc.row_count)
    for row in 0..<lc.row_count {
      for col in 0..<lc.columns.length() {
        let lv = lc.value_at(row, col)
        let rv = rc.value_at(row, col)
        assert_eq(lv.is_null(), rv.is_null())
        assert_eq(lv.to_duckdb_string(), rv.to_duckdb_string())
      }
    }
  }
}

///|
test "recorder reports rejected event writes without advancing sequence or eviction" {
  let rec = FlightRecorder::new()
  let setup = run_sql_script(
    rec.db,
    "DROP TABLE qmux_events; CREATE TABLE qmux_events (seq BIGINT)",
  )
  assert_true(setup.ok)
  let seq = rec.event_seq
  let evicted = rec.evicted_events
  rec.record_events([])
  let entry : WireLogEntry = {
    ts_ms: 1L,
    stream_id: 1L,
    kind: "DATA",
    bytes: 8L,
    detail: "",
  }
  try rec.record_events([entry]) catch {
    @arrow.ArrowError::Invalid(detail) =>
      assert_true(detail.contains("qmux_events"))
    e => raise e
  } noraise {
    _ => fail("event schema mismatch was not reported")
  }
  assert_eq(rec.event_seq, seq)
  assert_eq(rec.evicted_events, evicted)
  assert_eq(run_sql_script(rec.db, "SELECT COUNT(*) FROM qmux_events").rows, [
    ["0"],
  ])
}

///|
test "invalid Arrow schema and changed target table leave rows and row IDs intact" {
  let db = init_analytics_db()
  let valid = batch_fixture(2)
  assert_eq(ingest_arrow_batch(db, 2L, valid), 2)

  let wrong_fields = valid.schema.fields.map(field => {
    if field.name == "metric" {
      try! @arrow.Field::new("renamed", field.data_type)
    } else {
      field
    }
  })
  let wrong = @arrow.RecordBatch::new(
    @arrow.Schema::new(wrong_fields),
    valid.columns,
  )
  try ingest_arrow_batch(db, 3L, wrong) catch {
    @arrow.ArrowError::Invalid(_) => ()
    error => raise error
  } noraise {
    _ => fail("invalid Arrow field was not rejected")
  }
  assert_eq(ingest_arrow_batch(db, 4L, valid), 2)
  let report = run_sql_script(
    db, "SELECT rowid, stream_id FROM telemetry ORDER BY rowid",
  )
  assert_true(report.ok)
  assert_eq(report.rows, [["0", "2"], ["1", "2"], ["2", "4"], ["3", "4"]])

  ignore(db.execute("DROP TABLE telemetry"))
  ignore(db.execute("CREATE TABLE telemetry (ts_ms BIGINT)"))
  try ingest_arrow_batch(db, 5L, valid) catch {
    @arrow.ArrowError::Invalid(_) => ()
    error => raise error
  } noraise {
    _ => fail("incompatible SQL schema was not rejected")
  }
  assert_eq(run_sql_script(db, "SELECT COUNT(*) FROM telemetry").rows, [["0"]])
}

///|
test "Arrow ingestion, scalar vs columnar, 4 and 1024 rows" (bench : @bench.T) {
  for rows in [4, 1024] {
    let batch = batch_fixture(rows)
    bench.bench(
      fn() {
        let db = init_analytics_db()
        for stream in 0L..<12L {
          ignore(try! ingest_arrow_batch_via_scalars(db, stream, batch))
        }
      },
      name="scalar rows_per_batch=\{rows} batches=12",
    )
    bench.bench(
      fn() {
        let db = init_analytics_db()
        for stream in 0L..<12L {
          ignore(try! ingest_arrow_batch(db, stream, batch))
        }
      },
      name="columnar rows_per_batch=\{rows} batches=12",
    )
  }
}
