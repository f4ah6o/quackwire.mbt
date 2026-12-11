///|
pub(all) struct SqlQueryReport {
  ok : Bool
  error : String
  columns : Array[String]
  types : Array[String]
  rows : Array[Array[String]]
  row_count : Int32
  logical_plan : String
  physical_plan : String
}

///|
pub fn init_analytics_db(
  vector_size~ : Int32 = @engine.engine_default_vector_size,
) -> @engine.Database {
  let db = @engine.Database::with_vector_size(vector_size)
  ignore(
    db.execute(
      "CREATE TABLE telemetry (ts_ms BIGINT, stream_id BIGINT, channel_id BIGINT, subsystem VARCHAR, metric DOUBLE, aux DOUBLE, is_fault BOOLEAN)",
    ),
  )
  ignore(
    db.execute(
      "CREATE TABLE qmux_events (seq BIGINT, ts_ms BIGINT, stream_id BIGINT, kind VARCHAR, bytes BIGINT, credit_limit BIGINT, queued_bytes BIGINT)",
    ),
  )
  ignore(
    db.execute(
      "CREATE OR REPLACE MACRO zscore(x, mu, sd) AS ROUND((x - mu) / NULLIF(sd, 0.0), 2)",
    ),
  )
  ignore(
    db.execute(
      "CREATE OR REPLACE MACRO kb(bytes_val) AS ROUND(CAST(bytes_val AS DOUBLE) / 1024.0, 2)",
    ),
  )
  db
}

///|
pub fn ingest_arrow_batch(
  db : @engine.Database,
  stream_id : Int64,
  batch : @arrow.RecordBatch,
) -> Int32 raise @arrow.ArrowError {
  validate_telemetry_batch(batch)
  append_telemetry_batch(db, stream_id, batch)
}

///|
fn validate_telemetry_batch(
  batch : @arrow.RecordBatch,
) -> Unit raise @arrow.ArrowError {
  let expected = telemetry_schema()
  if batch.schema.fields.length() != expected.fields.length() ||
    batch.columns.length() != expected.fields.length() {
    raise Invalid("unexpected telemetry column count")
  }
  for i in 0..<expected.fields.length() {
    let field = batch.schema.fields[i]
    let target = expected.fields[i]
    if field.name != target.name ||
      field.data_type != target.data_type ||
      field.nullable != target.nullable ||
      batch.columns[i].length != batch.num_rows {
      raise Invalid("unexpected telemetry field " + target.name)
    }
  }
  if batch.num_rows > 2147483584L {
    raise LimitExceeded("telemetry batch exceeds engine row limit")
  }
  batch.validate_full()
}

///|
fn append_telemetry_batch(
  db : @engine.Database,
  stream_id : Int64,
  batch : @arrow.RecordBatch,
) -> Int32 raise @arrow.ArrowError {
  let rows = batch.num_rows.to_int()
  let timestamps = @arrow.PrimitiveArray::signed(batch.columns[0])
  let channels = @arrow.PrimitiveArray::signed(batch.columns[1])
  let subsystems = @arrow.StringArray::new(batch.columns[2])
  let metrics = @arrow.PrimitiveArray::float64(batch.columns[3])
  let aux = @arrow.PrimitiveArray::float64(batch.columns[4])
  let faults = @arrow.PrimitiveArray::boolean(batch.columns[5])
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
    primitive_column(
      timestamps,
      BigInt,
      0L,
      values => @engine.ColumnData::Int64(values),
      rows,
    ),
    @engine.Column::from_data(BigInt, Int64(FixedArray::make(rows, stream_id))),
    primitive_column(
      channels,
      BigInt,
      0L,
      values => @engine.ColumnData::Int64(values),
      rows,
    ),
    @engine.Column::from_data(
      Varchar,
      Varchar(Array::makei(rows, i => subsystems.get(i.to_int64()).unwrap())),
    ),
    primitive_column(
      metrics,
      Double,
      0.0,
      values => @engine.ColumnData::Double(values),
      rows,
    ),
    primitive_column(
      aux,
      Double,
      0.0,
      values => @engine.ColumnData::Double(values),
      rows,
    ),
    primitive_column(
      faults,
      Boolean,
      false,
      values => @engine.ColumnData::Bool(values),
      rows,
    ),
  ]
  let chunk : @engine.Chunk = { types, columns, row_count: rows, }
  let names = [
    "ts_ms", "stream_id", "channel_id", "subsystem", "metric", "aux", "is_fault",
  ]
  match db.append_chunk("telemetry", names, chunk) {
    Ok(appended) => appended
    Err(detail) => raise Invalid(detail)
  }
}

///|
fn[T] primitive_column(
  source : @arrow.PrimitiveArray[T],
  ty : @engine.LogicalType,
  empty : T,
  wrap : (FixedArray[T]) -> @engine.ColumnData,
  rows : Int32,
) -> @engine.Column raise @arrow.ArrowError {
  let values = FixedArray::make(rows, empty)
  let validity = @engine.ValidityBitmap::all_valid(rows)
  for i in 0..<rows {
    match source.get(i.to_int64()) {
      Some(value) => values[i] = value
      None => validity.set(i, false)
    }
  }
  @engine.Column::from_data_with_validity(ty, wrap(values), validity)
}

///|
pub fn ingest_qmux_events(
  db : @engine.Database,
  seq_base : Int64,
  entries : Array[WireLogEntry],
  credit_limit : Int64,
  queued_bytes : Int64,
) -> Int64 raise @arrow.ArrowError {
  let rows = entries.length()
  if rows == 0 {
    return seq_base
  }
  let seqs = FixedArray::makei(rows, i => seq_base + (i + 1).to_int64())
  let ts_ms = FixedArray::makei(rows, i => entries[i].ts_ms)
  let stream_ids = FixedArray::makei(rows, i => entries[i].stream_id)
  let kinds = Array::makei(rows, i => entries[i].kind)
  let bytes = FixedArray::makei(rows, i => entries[i].bytes)
  let credits = FixedArray::make(rows, credit_limit)
  let queued = FixedArray::make(rows, queued_bytes)
  let types : Array[@engine.LogicalType] = [
    BigInt,
    BigInt,
    BigInt,
    Varchar,
    BigInt,
    BigInt,
    BigInt,
  ]
  let columns : Array[@engine.Column] = [
    @engine.Column::from_data(BigInt, @engine.ColumnData::Int64(seqs)),
    @engine.Column::from_data(BigInt, @engine.ColumnData::Int64(ts_ms)),
    @engine.Column::from_data(BigInt, @engine.ColumnData::Int64(stream_ids)),
    @engine.Column::from_data(Varchar, @engine.ColumnData::Varchar(kinds)),
    @engine.Column::from_data(BigInt, @engine.ColumnData::Int64(bytes)),
    @engine.Column::from_data(BigInt, @engine.ColumnData::Int64(credits)),
    @engine.Column::from_data(BigInt, @engine.ColumnData::Int64(queued)),
  ]
  let chunk : @engine.Chunk = { types, columns, row_count: rows, }
  let names = [
    "seq", "ts_ms", "stream_id", "kind", "bytes", "credit_limit", "queued_bytes",
  ]
  match db.append_chunk("qmux_events", names, chunk) {
    Ok(appended) => seq_base + appended.to_int64()
    Err(detail) => raise Invalid(detail)
  }
}

///|
fn split_sql_statements(script : String) -> Array[String] {
  let parts : Array[String] = []
  let mut cur = StringBuilder()
  let mut in_quote = false
  for ch in script {
    if ch == '\'' {
      in_quote = !in_quote
      cur.write_char(ch)
    } else if ch == ';' && !in_quote {
      let s = cur.to_string().trim().to_owned()
      if s != "" {
        parts.push(s)
      }
      cur = StringBuilder()
    } else {
      cur.write_char(ch)
    }
  }
  let tail = cur.to_string().trim().to_owned()
  if tail != "" {
    parts.push(tail)
  }
  parts
}

///|
fn describe_plans(db : @engine.Database, sql : String) -> (String, String) {
  db.describe_plans(sql)
}

///|
pub fn run_sql_script(db : @engine.Database, script : String) -> SqlQueryReport {
  let stmts = split_sql_statements(script)
  if stmts.is_empty() {
    return {
      ok: false,
      error: "SQL statement is empty.",
      columns: [],
      types: [],
      rows: [],
      row_count: 0,
      logical_plan: "",
      physical_plan: "",
    }
  }
  let mut last_out = @engine.QueryOutput::empty()
  let mut last_logical = ""
  let mut last_physical = ""
  for sql in stmts {
    let (lp, pp) = describe_plans(db, sql)
    match db.execute(sql) {
      Ok(output) => {
        last_out = output
        last_logical = lp
        last_physical = pp
      }
      Err(err) =>
        return {
          ok: false,
          error: "[" + err.category().name() + "] " + err.message(),
          columns: [],
          types: [],
          rows: [],
          row_count: 0,
          logical_plan: lp,
          physical_plan: pp,
        }
    }
  }
  let rows : Array[Array[String]] = []
  let mut total_rows = 0
  for chunk in last_out.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      total_rows = total_rows + 1
      if rows.length() < 200 {
        let cells : Array[String] = []
        for c = 0; c < chunk.columns.length(); c = c + 1 {
          let v = chunk.value_at(r, c)
          cells.push(if v.is_null() { "NULL" } else { v.to_duckdb_string() })
        }
        rows.push(cells)
      }
    }
  }
  let type_names = last_out.types.map(t => t.sql_name())
  {
    ok: true,
    error: "",
    columns: last_out.names,
    types: type_names,
    rows,
    row_count: total_rows,
    logical_plan: last_logical,
    physical_plan: last_physical,
  }
}

///|
pub fn query_rolling_overlay(db : @engine.Database) -> Map[Int64, Double] {
  let out : Map[Int64, Double] = Map([])
  let sql =
    #|SELECT ts_ms,
    #|       AVG(metric) OVER (ORDER BY ts_ms ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS smooth
    #|FROM telemetry
    #|WHERE channel_id = 0
    #|ORDER BY ts_ms
  match db.execute(sql) {
    Ok(res) =>
      for chunk in res.chunks {
        for r = 0; r < chunk.row_count; r = r + 1 {
          match (chunk.value_at(r, 0), chunk.value_at(r, 1)) {
            (Int(ts), Double(val)) => out[ts] = val
            _ => ()
          }
        }
      }
    Err(_) => ()
  }
  out
}
