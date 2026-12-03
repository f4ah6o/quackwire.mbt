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
  guard db.find_table("telemetry") is Some(table) else { return 0 }
  let ts_arr = @arrow.PrimitiveArray::signed(batch.columns[0])
  let ch_arr = @arrow.PrimitiveArray::signed(batch.columns[1])
  let sub_arr = @arrow.StringArray::new(batch.columns[2])
  let met_arr = @arrow.PrimitiveArray::float64(batch.columns[3])
  let aux_arr = @arrow.PrimitiveArray::float64(batch.columns[4])
  let flt_arr = @arrow.PrimitiveArray::boolean(batch.columns[5])
  let n = batch.num_rows.to_int()
  for i = 0; i < n; i = i + 1 {
    let idx = i.to_int64()
    let ts_v : @engine.Scalar = match ts_arr.get(idx) {
      Some(v) => Int(v)
      None => Null
    }
    let ch_v : @engine.Scalar = match ch_arr.get(idx) {
      Some(v) => Int(v)
      None => Null
    }
    let sub_v : @engine.Scalar = match sub_arr.get(idx) {
      Some(v) => String(v)
      None => Null
    }
    let met_v : @engine.Scalar = match met_arr.get(idx) {
      Some(v) => Double(v)
      None => Null
    }
    let aux_v : @engine.Scalar = match aux_arr.get(idx) {
      Some(v) => Double(v)
      None => Null
    }
    let flt_v : @engine.Scalar = match flt_arr.get(idx) {
      Some(v) => Bool(v)
      None => Null
    }
    let row : Array[@engine.Scalar] = [
      ts_v,
      Int(stream_id),
      ch_v,
      sub_v,
      met_v,
      aux_v,
      flt_v,
    ]
    table.pending.push(row)
    table.pending_rowids.push(table.next_rowid)
    table.next_rowid = table.next_rowid + 1L
    table.typed_dirty = true
  }
  table.flush()
  n
}

///|
pub fn ingest_qmux_events(
  db : @engine.Database,
  seq_base : Int64,
  entries : Array[WireLogEntry],
  credit_limit : Int64,
  queued_bytes : Int64,
) -> Int64 {
  guard db.find_table("qmux_events") is Some(table) else { return seq_base }
  let mut seq = seq_base
  for e in entries {
    seq = seq + 1L
    let row : Array[@engine.Scalar] = [
      Int(seq),
      Int(e.ts_ms),
      Int(e.stream_id),
      String(e.kind),
      Int(e.bytes),
      Int(credit_limit),
      Int(queued_bytes),
    ]
    table.pending.push(row)
    table.pending_rowids.push(table.next_rowid)
    table.next_rowid = table.next_rowid + 1L
    table.typed_dirty = true
  }
  table.flush()
  seq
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
  match @engine.parse_sql(sql) {
    Ok(Select(stmt)) =>
      try {
        let logical = @engine.plan_select(db, stmt)
        let physical = @engine.optimize_physical(
          @engine.compile_physical(logical),
        )
        (logical.describe(), physical.describe())
      } catch {
        _ =>
          (
            "SelectStmt (evaluated via CTE / macro expansion path)", "Vectorized chunk pipeline (macro / recursive CTE lowered at execution)",
          )
      }
    Ok(CreateMacro(name~, params~, body~, ..)) =>
      (
        "CreateMacro(" + name + "(" + params.join(", ") + "))",
        "Catalog::register_macro -> " + body,
      )
    Ok(_) => ("DDL / Session Statement", "Catalog mutation")
    Err(err) => ("Parse error: " + err.message(), "")
  }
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
