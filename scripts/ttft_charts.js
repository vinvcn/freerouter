// Dual-axis dashboard charts. TPS uses the left axis; TTFT uses the right.
// A TTFT point is [timestamp, milliseconds, sample_count]. Missing samples are
// omitted, never converted to zero. Callers may pass one point list or several
// named series; both forms are normalized here.
function drawTtftEmpty(canvas) {
  hideChartTooltip(canvas);
  canvas._chartHover = null;
  const {ctx, w, h} = prepare(canvas);
  ctx.fillStyle = "#8b949e"; ctx.font = "10px sans-serif";
  ctx.textAlign = "center"; ctx.textBaseline = "middle";
  ctx.fillText("无数据", w / 2, h / 2);
  ctx.textBaseline = "alphabetic";
}

function drawTtftCombo(canvas, tpsSeries, ttftSeries, opts = {}) {
  const tps = (tpsSeries || []).map(series => ({
    ...series, values: (series.values || []).filter(point => point[1] != null),
  })).filter(series => series.values.length);
  const ttftInput = Array.isArray(ttftSeries) && ttftSeries.length &&
    Array.isArray(ttftSeries[0])
    ? [{name: "TTFT", values: ttftSeries, color: "#d2a8ff"}]
    : (ttftSeries || []);
  const ttft = ttftInput.map(series => ({
    color: "#d2a8ff", dash: [], ...series,
    values: (series.values || []).filter(point => point[1] != null && point[2] > 0),
  })).filter(series => series.values.length);
  canvas.setAttribute("data-right-axis", "TTFT ms / s");
  canvas.setAttribute("data-ttft-points", String(ttft.reduce((sum, s) => sum + s.values.length, 0)));
  canvas.setAttribute("data-tps-nonzero", String(tps.reduce((sum, s) =>
    sum + s.values.filter(point => point[1] > 0).length, 0)));
  canvas.setAttribute("data-tps-bars", "0");
  hideChartTooltip(canvas);
  canvas.onmousemove = null;
  canvas.onmouseleave = null;
  if (!ttft.length && (!tps.length || canvas.dataset.tpsNonzero === "0")) {
    drawTtftEmpty(canvas);
    return;
  }
  const {ctx, w, h} = prepare(canvas);
  const compact = w < 300;
  const left = compact ? 34 : 48, right = compact ? 42 : 64, top = 18, bottom = 28;
  const plotW = Math.max(20, w - left - right), plotH = Math.max(20, h - top - bottom);
  const t0 = opts.windowStart ?? Math.min(...[...tps, ...ttft].map(s => s.values[0][0]));
  const t1 = opts.windowEnd ?? Math.max(...[...tps, ...ttft].map(s => s.values.at(-1)[0]));
  const tpsMax = Math.max(1, ...tps.flatMap(s => s.values.map(p => p[1])));
  const ttftMax = Math.max(1, ...ttft.flatMap(s => s.values.map(p => p[1])));
  const ttftUnit = ttftMax >= 1000 ? "s" : "ms";
  const x = ts => t0 === t1 ? left + plotW / 2 : left + (ts - t0) / (t1 - t0) * plotW;
  const yTps = value => top + plotH - value / tpsMax * plotH;
  const yTtft = value => top + plotH - value / ttftMax * plotH;
  const tickFont = compact ? "9px sans-serif" : "11px sans-serif";
  ctx.font = tickFont; ctx.lineWidth = 1; ctx.strokeStyle = "#21262d";
  for (let i = 0; i <= 4; i++) {
    const yy = top + plotH * i / 4;
    ctx.beginPath(); ctx.moveTo(left, yy); ctx.lineTo(w - right, yy); ctx.stroke();
    if (compact && i % 2) continue;
    ctx.fillStyle = "#8b949e"; ctx.textAlign = "left";
    ctx.fillText(Number((tpsMax * (4 - i) / 4).toFixed(1)), 4, yy + 4);
    ctx.fillStyle = "#d2a8ff"; ctx.textAlign = "right";
    const ttftValue = ttftMax * (4 - i) / 4;
    ctx.fillText(ttftUnit === "s" ? fmtTtftMs(ttftValue).replace(/ s$/, "")
      : String(Math.round(ttftValue)), w - 4, yy + 4);
  }
  ctx.font = compact ? "9px sans-serif" : "10px sans-serif";
  ctx.fillStyle = "#8b949e"; ctx.textAlign = "left";
  ctx.fillText(compact ? "TPS · t/s" : "TPS · tokens/s", 4, 10);
  ctx.fillStyle = "#d2a8ff"; ctx.textAlign = "right";
  ctx.fillText(`TTFT · ${ttftUnit}`, w - right, 10);
  ctx.font = tickFont; ctx.fillStyle = "#8b949e"; ctx.textAlign = "center";
  for (let i = 0; i <= (compact ? 1 : 3); i++) {
    const ts = t0 + (t1 - t0) * i / (compact ? 1 : 3);
    const label = t1 - t0 > 43200 ? shortDateTime(ts) : shortTime(ts, t1 - t0 <= 180);
    const labelX = Math.min(w - right - ctx.measureText(label).width / 2,
      Math.max(left + ctx.measureText(label).width / 2, x(ts)));
    ctx.fillText(label, labelX, h - 7);
  }
  const timestamps = [...new Set(tps.flatMap(s => s.values.map(p => p[0])))].sort((a, b) => a - b);
  const bucketS = ((typeof DATA !== "undefined" && DATA && DATA.window) || {}).bucket_s || 1;
  const availableW = t1 > t0 ? Math.abs(x(t0 + bucketS) - x(t0)) : plotW;
  const barW = Math.min(28, Math.max(1, Math.floor(availableW * 0.72 / Math.max(1, tps.length))));
  for (const ts of timestamps) {
    tps.forEach((series, index) => {
      const point = series.values.find(p => p[0] === ts);
      if (!point) return;
      const offset = (index - (tps.length - 1) / 2) * barW;
      ctx.globalAlpha = tps.length > 1 && index > 0 ? 0.58 : 0.76;
      ctx.fillStyle = series.color || BLUE;
      ctx.fillRect(x(ts) + offset - barW / 2, yTps(point[1]), barW, top + plotH - yTps(point[1]));
      ctx.globalAlpha = 1;
    });
  }
  for (const series of ttft) {
    ctx.strokeStyle = series.color; ctx.lineWidth = 2;
    ctx.setLineDash(series.dash || []); ctx.beginPath();
    series.values.forEach((point, index) => {
      if (index) ctx.lineTo(x(point[0]), yTtft(point[1]));
      else ctx.moveTo(x(point[0]), yTtft(point[1]));
    });
    ctx.stroke(); ctx.setLineDash([]);
    for (const point of series.values) {
      ctx.fillStyle = series.color;
      ctx.fillRect(x(point[0]) - 2, yTtft(point[1]) - 2, 4, 4);
    }
  }
  canvas.setAttribute("data-tps-bars", String(timestamps.filter(ts =>
    tps.some(series => series.values.some(point => point[0] === ts && point[1] > 0))
  ).length));
  if (canvas.dataset.tpsNonzero === "0") {
    ctx.fillStyle = "#8b949e"; ctx.font = tickFont; ctx.textAlign = "center";
    ctx.fillText(compact ? "TPS 0" : "TPS 0 · 窗口内无输出 tokens", left + plotW / 2, top + plotH - 5);
  }
  // Compatibility for standalone chart consumers and minimal test harnesses.
  // The full dashboard replaces this with its synchronized overlay handlers.
  canvas.onmousemove = event => {
    const pos = chartPoint(canvas, event);
    let nearest = null;
    for (const series of [...tps, ...ttft]) {
      for (const point of series.values) {
        const isTtft = point.length >= 3;
        const pointY = isTtft ? yTtft(point[1]) : yTps(point[1]);
        const d = Math.hypot(x(point[0]) - pos.x, pointY - pos.y);
        if (!nearest || d < nearest.d) nearest = {d, point, name: series.name};
      }
    }
    if (!nearest) return;
    const isTtft = nearest.point.length >= 3;
    const value = isTtft ? `${fmtTtftMs(nearest.point[1])} · ${nearest.point[2]} 条样本`
      : `${Number(nearest.point[1]).toFixed(2)} tokens/s`;
    showChartTooltip(canvas, event,
      `${shortDateTime(nearest.point[0])} · ${nearest.name || "TPS"} · ${value}`);
  };
  canvas.onmouseleave = () => hideChartTooltip(canvas);
  canvas._chartHover = {
    t0, t1, left, right, top, bottom, label: "窗口吞吐 / TTFT",
    values: timestamp => [...tps, ...ttft].map(series => {
      const point = series.values.reduce((nearest, item) =>
        Math.abs(item[0] - timestamp) < Math.abs(nearest[0] - timestamp) ? item : nearest, series.values[0]);
      const value = point.length >= 3
        ? `${fmtTtftMs(point[1])} · ${point[2]} 条样本`
        : `${Number(point[1]).toFixed(2)} tokens/s`;
      return `${series.name || "TPS"} ${value}`;
    }),
  };
}

function drawTtftSpark(canvas, tpsPoints, ttftPoints, metrics) {
  canvas.width = canvas.clientWidth || 190;
  canvas.height = canvas.clientHeight || 48;
  drawTtftCombo(canvas, [{name: "TPS", values: tpsPoints || [], color: BLUE}],
    [{name: "TTFT", values: ttftPoints || [], color: "#d2a8ff"}]);
  if (canvas.onmousemove) return;
  canvas.title = !metrics || metrics.ttft_ms == null ? "TTFT：无样本"
    : `TTFT 窗口均值 ${fmtTtftMs(metrics.ttft_ms)} · ${metrics.ttft_samples} 条成功流式`;
}
