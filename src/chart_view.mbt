///|
pub(all) struct ChartDeck {
  mut width : Double
  mut top_height : Double
  mut bottom_height : Double
  mut dpr : Double
  mut font : Bytes
  mut top_chart : @uplot.Chart?
  mut bottom_chart : @uplot.Chart?
  mut zoom_range : @uplot.Range?
}

///|
pub fn ChartDeck::new() -> ChartDeck {
  {
    width: 760.0,
    top_height: 240.0,
    bottom_height: 190.0,
    dpr: 1.0,
    font: b"",
    top_chart: None,
    bottom_chart: None,
    zoom_range: None,
  }
}

///|
pub fn ChartDeck::configure(
  self : ChartDeck,
  width : Double,
  top_height : Double,
  bottom_height : Double,
  dpr : Double,
  font : Bytes,
) -> Unit raise @uplot.ChartError {
  self.width = if width < 320.0 { 320.0 } else { width }
  self.top_height = if top_height < 160.0 { 160.0 } else { top_height }
  self.bottom_height = if bottom_height < 140.0 { 140.0 } else { bottom_height }
  self.dpr = if dpr <= 0.0 { 1.0 } else { dpr }
  self.font = font
  if font.length() == 0 {
    return
  }
  let top_x = @uplot.Axis::new("Flight Time (s)", 28.0, 64.0)
  let top_y = @uplot.Axis::new("Propulsion Temp (degC)", 58.0, 36.0)
  let top_series : Array[@uplot.Series] = [
    { color: try! @canvas.Color::parse("#005adc"), width: 2.0, },
    { color: try! @canvas.Color::parse("#d94e1f"), width: 2.0, },
  ]
  let top = @uplot.Chart::new_with_options(
    self.width,
    self.top_height,
    self.dpr,
    top_x,
    top_y,
    top_series,
    font,
    y_auto_range=TickAware,
    span_gaps=[false, true],
    path_styles=[Linear, Linear],
  )

  let bot_x = @uplot.Axis::new("Flight Time (s)", 28.0, 64.0)
  let bot_y = @uplot.Axis::new("QMux Flow (KiB)", 58.0, 34.0)
  let bot_series : Array[@uplot.Series] = [
    { color: try! @canvas.Color::parse("#0f7b55"), width: 2.0, },
    { color: try! @canvas.Color::parse("#16191f"), width: 2.0, },
  ]
  let bot = @uplot.Chart::new_with_options(
    self.width,
    self.bottom_height,
    self.dpr,
    bot_x,
    bot_y,
    bot_series,
    font,
    y_auto_range=Padded,
    span_gaps=[true, true],
    path_styles=[StepAfter, StepAfter],
  )
  self.top_chart = Some(top)
  self.bottom_chart = Some(bot)
}

///|
pub fn ChartDeck::update_series(
  self : ChartDeck,
  xs_sec : Array[Double],
  raw_temp : Array[@uplot.Sample],
  sql_smooth : Array[@uplot.Sample],
  credit_kib : Array[@uplot.Sample],
  used_plus_queued_kib : Array[@uplot.Sample],
) -> Unit raise @uplot.ChartError {
  if xs_sec.length() < 2 {
    return
  }
  if self.top_chart is Some(top) {
    top.set_data(xs_sec, [raw_temp, sql_smooth])
    if self.zoom_range is Some(r) {
      top.set_view(Explicit(r), Auto)
    }
  }
  if self.bottom_chart is Some(bot) {
    bot.set_data(xs_sec, [credit_kib, used_plus_queued_kib])
    if self.zoom_range is Some(r) {
      bot.set_view(Explicit(r), Auto)
    }
  }
}

///|
pub fn ChartDeck::set_zoom(
  self : ChartDeck,
  range : @uplot.Range?,
) -> Unit raise @uplot.ChartError {
  self.zoom_range = range
  let domain : @uplot.Domain = match range {
    Some(r) => Explicit(r)
    None => Auto
  }
  if self.top_chart is Some(top) {
    top.set_view(domain, Auto)
  }
  if self.bottom_chart is Some(bot) {
    bot.set_view(domain, Auto)
  }
}

///|
pub fn ChartDeck::hover_readout(
  self : ChartDeck,
  canvas_css_x : Double,
  xs_sec : Array[Double],
  raw_temp : Array[@uplot.Sample],
  sql_smooth : Array[@uplot.Sample],
  credit_kib : Array[@uplot.Sample],
  used_kib : Array[@uplot.Sample],
) -> Json {
  guard self.top_chart is Some(top) && self.bottom_chart is Some(bot) else {
    return Json::null()
  }
  let top_layout = top.layout()
  let bot_layout = bot.layout()
  let plot_left_css = top_layout.plot.left / self.dpr
  let plot_width_css = top_layout.plot.width / self.dpr
  let local_x = canvas_css_x - plot_left_css
  if local_x < 0.0 || local_x > plot_width_css || xs_sec.is_empty() {
    return Json::null()
  }
  let target_t = top.pos_to_val(local_x, X, canvas=false)
  let mut best_idx = 0
  let mut best_dist = (xs_sec[0] - target_t).abs()
  for i = 1; i < xs_sec.length(); i = i + 1 {
    let d = (xs_sec[i] - target_t).abs()
    if d < best_dist {
      best_dist = d
      best_idx = i
    }
  }
  let snapped_t = xs_sec[best_idx]
  let snapped_css_x = plot_left_css + top.val_to_pos(snapped_t, X, canvas=false)
  let sample_json = (s : @uplot.Sample) => {
    match s {
      Value(v) => Json::number(v)
      Null | Undefined => Json::null()
    }
  }
  let top_y_css = match raw_temp[best_idx] {
    Value(v) =>
      Json::number(
        top_layout.plot.top / self.dpr + top.val_to_pos(v, Y, canvas=false),
      )
    _ => Json::null()
  }
  let bot_y_css = match credit_kib[best_idx] {
    Value(v) =>
      Json::number(
        bot_layout.plot.top / self.dpr + bot.val_to_pos(v, Y, canvas=false),
      )
    _ => Json::null()
  }
  Json::object({
    "active": Json::boolean(true),
    "index": Json::number(best_idx.to_double()),
    "time_s": Json::number(snapped_t),
    "snapped_css_x": Json::number(snapped_css_x),
    "plot_left_css": Json::number(plot_left_css),
    "plot_width_css": Json::number(plot_width_css),
    "top_plot_top_css": Json::number(top_layout.plot.top / self.dpr),
    "top_plot_height_css": Json::number(top_layout.plot.height / self.dpr),
    "bot_plot_top_css": Json::number(bot_layout.plot.top / self.dpr),
    "bot_plot_height_css": Json::number(bot_layout.plot.height / self.dpr),
    "top_y_css": top_y_css,
    "bot_y_css": bot_y_css,
    "raw_temp": sample_json(raw_temp[best_idx]),
    "sql_smooth": sample_json(sql_smooth[best_idx]),
    "credit_kib": sample_json(credit_kib[best_idx]),
    "used_kib": sample_json(used_kib[best_idx]),
  })
}
