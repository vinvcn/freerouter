/* Additive request metric cards. Backend supplies raw-backed bucket summaries. */
(() => {
  const esc = value => String(value ?? "").replace(/[&<>"']/g, char => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  })[char]);
  const fmt = (value, digits = 2) => value == null || !Number.isFinite(Number(value))
    ? "–" : Number(value).toFixed(digits);
  const seconds = ms => ms == null ? "–" : `${fmt(ms / 1000, ms >= 10000 ? 1 : 2)}s`;
  const time = ts => new Date(ts * 1000).toLocaleTimeString("zh-CN", {
    hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false,
  });
  const axisTime = ts => new Date(ts * 1000).toLocaleTimeString("zh-CN", {
    hour: "2-digit", minute: "2-digit", hour12: false,
  });
  const color = {gtps: "#3fb950", tps: "#79c0ff", ttft: "#d2a8ff"};
  const ttftLayers = {mean: true, sigma: true, p30: true, p90: true, samples: true};
  try { Object.assign(ttftLayers, JSON.parse(localStorage.getItem("nim.ttftLayers") || "{}")); }
  catch { /* Defaults remain usable when storage is unavailable. */ }
  let tooltip = null;
  let expandedCard = null;

  function hideTooltip() { if (tooltip) tooltip.hidden = true; }
  function showTooltip(event, lines) {
    if (!tooltip) {
      tooltip = document.createElement("div");
      tooltip.className = "request-metric-tooltip";
      tooltip.setAttribute("role", "tooltip");
      document.body.append(tooltip);
    }
    tooltip.innerHTML = lines.map(line => `<span>${esc(line)}</span>`).join("");
    tooltip.hidden = false;
    tooltip.style.left = `${Math.max(8, Math.min(innerWidth - tooltip.offsetWidth - 8, event.clientX + 14))}px`;
    tooltip.style.top = `${Math.max(8, Math.min(innerHeight - tooltip.offsetHeight - 8, event.clientY + 14))}px`;
  }

  function bucketLines(bucket, kind) {
    const m = bucket;
    if (kind === "gtps") return [
      `${m.gtps_tokens} tokens · 书写合计 ${fmt(m.generation_s_total)}s（每条至少 1s）· ${m.gtps_samples} 条`,
      `整体 = ${m.gtps_tokens} ÷ ${fmt(m.generation_s_total)} = ${fmt(m.gtps)}`,
      `每条平均 = 各条 GTPS 之和 ÷ ${m.gtps_samples} = ${fmt(m.gtps_avg)}`,
    ];
    if (kind === "tps") return [
      `${m.tokens} tokens · 总耗时合计 ${fmt(m.duration_s_total)}s · ${m.tps_samples} 条`,
      `整体 = ${m.tokens} ÷ ${fmt(m.duration_s_total)} = ${fmt(m.tps)}`,
      `每条平均 = 各条 TPS 之和 ÷ ${m.tps_samples} = ${fmt(m.tps_avg)}`,
    ];
    return [
      `总等待 = ${fmt(m.ttft_total_ms / 1000)}s · ${m.ttft_samples} 条`,
      `平均 = ${fmt(m.ttft_total_ms / 1000)} ÷ ${m.ttft_samples} = ${seconds(m.ttft_mean_ms)}`,
      m.ttft_stddev_ms == null ? "σ 区间：样本不足 2 条，不绘制" :
        `σ = √[Σ(TTFT − 平均)² ÷ ${m.ttft_samples}] = ${seconds(m.ttft_stddev_ms)}`,
      m.ttft_stddev_ms == null ? "" :
        `平均 ± σ 区间 = ${seconds(Math.max(0, m.ttft_mean_ms - m.ttft_stddev_ms))}–${seconds(m.ttft_mean_ms + m.ttft_stddev_ms)}`,
      m.ttft_p30_ms == null ? "P30：当前来源无逐条 TTFT，无法精确计算，留空" :
        `P30 = 排序后 30% 位置（线性插值）= ${seconds(m.ttft_p30_ms)}`,
      m.ttft_p90_ms == null ? "P90：当前来源无逐条 TTFT，无法精确计算，留空" :
        `P90 = 排序后 90% 位置（线性插值）= ${seconds(m.ttft_p90_ms)}`,
    ].filter(Boolean);
  }

  function drawCrosshair(canvas, state, point) {
    const ctx = canvas.getContext("2d");
    ctx.putImageData(state.image, 0, 0);
    const x = point.center;
    const cursorY = state.hoverY == null ? state.margin.top + state.innerH / 2 : state.hoverY;
    ctx.save(); ctx.strokeStyle = "#e6edf3"; ctx.lineWidth = 1;
    ctx.setLineDash([4, 4]); ctx.globalAlpha = .8;
    ctx.beginPath(); ctx.moveTo(x, state.margin.top); ctx.lineTo(x, state.margin.top + state.innerH);
    ctx.moveTo(state.margin.left, cursorY); ctx.lineTo(state.width - state.margin.right, cursorY);
    ctx.stroke(); ctx.restore();
    canvas.dataset.crosshairTime = String(point.bucket.ts);
  }

  function clearCrosshairs(panel, source = null) {
    const canvases = panel ? [...panel.querySelectorAll("canvas")] :
      source ? [source] : [];
    canvases.forEach(canvas => {
      if (canvas._drawState) canvas.getContext("2d").putImageData(canvas._drawState.image, 0, 0);
      delete canvas.dataset.crosshairTime;
    });
    hideTooltip();
  }

  // Standalone fallback only. The full dashboard owns all crosshairs and
  // supplies one independently positioned tooltip per chart.
  function standaloneHover(canvas, timestamp, event) {
    const state = canvas._drawState;
    const point = state.points.find(item =>
      timestamp >= item.bucket.ts && timestamp < item.bucket.end_ts) ||
      state.points.reduce((nearest, item) =>
        Math.abs(item.bucket.ts - timestamp) < Math.abs(nearest.bucket.ts - timestamp)
          ? item : nearest, state.points[0]);
    if (!point) return;
    drawCrosshair(canvas, state, point);
    showTooltip(event, [
      `${canvas.closest(".request-metric-card").dataset.metricKind.toUpperCase()} · ${time(point.bucket.ts)}–${time(point.bucket.end_ts)}`,
      ...bucketLines(point.bucket, canvas.closest(".request-metric-card").dataset.metricKind),
      "按请求完成时间进桶。",
    ]);
  }

  function chartWindow(buckets) {
    const rows = Array.isArray(buckets) ? buckets : [];
    const first = rows[0] || {};
    const last = rows.at(-1) || first;
    const fallbackBucket = Number(last.end_ts) - Number(last.ts);
    const configured = typeof DATA !== "undefined" && DATA &&
      typeof windowSeconds === "function" ? {
        now: Number(DATA.now), windowS: Number(windowSeconds()),
        bucketS: Number((DATA.window || {}).bucket_s),
      } : null;
    const windowS = configured?.windowS > 0 ? configured.windowS :
      Number(last.end_ts) - Number(first.ts) || 300;
    const bucketS = (fallbackBucket > 0 ? fallbackBucket :
      configured?.bucketS > 0 ? configured.bucketS :
      Math.max(1, Math.ceil(windowS / 96)));
    const now = configured && Number.isFinite(configured.now) ? configured.now : Number(last.end_ts);
    const start = configured ? Math.floor((now - windowS) / bucketS) * bucketS :
      Number(first.ts) || 0;
    // DATA and the DOM series can come from different refresh snapshots. Keep
    // the configured grid-aligned left edge, but cover every real finite bucket
    // without allowing an invalid range to create an infinite x scale.
    const bucketEnd = rows.reduce((latest, bucket) => {
      const ts = Number(bucket?.ts), end = Number(bucket?.end_ts);
      return Number.isFinite(ts) && Number.isFinite(end) && end > ts
        ? Math.max(latest, end) : latest;
    }, -Infinity);
    const end = configured ? Math.max(start + windowS, now, bucketEnd) :
      Number.isFinite(bucketEnd) ? bucketEnd : Number(last.end_ts);
    return {t0: start, t1: end > start ? end : start + windowS, bucketS};
  }

  function bucketLabel(bucketS) {
    if (bucketS >= 60 && bucketS % 3600 === 0) return `${bucketS / 3600} 小时桶`;
    if (bucketS >= 60 && bucketS % 60 === 0) return `${bucketS / 60} 分钟桶`;
    return `${bucketS} 秒桶`;
  }

  // Time ticks are independent of data density: empty buckets still occupy
  // their slots, and the labels always span the selected window.
  function axisTicks(t0, t1, innerW, bucketS) {
    const target = Math.max(2, Math.min(5, Math.floor(innerW / 85) + 1));
    const roughStep = (t1 - t0) / Math.max(1, target - 1);
    const steps = [1, 2, 5, 10, 15, 20, 30, 60, 120, 300, 600, 900, 1800,
      3600, 7200, 10800, 21600, 43200, 86400];
    const step = steps.find(value => value >= roughStep) ||
      Math.ceil(roughStep / 86400) * 86400;
    const count = Math.max(1, Math.ceil((t1 - t0) / step));
    const ticks = [];
    // Use bucket indexes so 4-second legacy windows also align to 30/60s.
    const firstIndex = Math.ceil(t0 / bucketS);
    for (let index = 0; index <= count; index++) {
      const ts = Math.min(t1, t0 + index * step);
      ticks.push({ts, bucketIndex: Math.max(firstIndex,
        Math.min(firstIndex + Math.ceil((t1 - t0) / bucketS) - 1,
          Math.round((ts - t0) / bucketS)))});
    }
    return ticks;
  }

  function draw(canvas, buckets, kind) {
    if (!canvas || typeof canvas.getContext !== "function") return;
    hideTooltip();
    const rect = canvas.getBoundingClientRect();
    // Never impose a desktop minimum on the intrinsic width: a narrow mobile
    // card must remain exactly as wide as its CSS layout box.
    const width = Math.max(1, Math.round(rect.width || 300));
    const height = Math.max(135, Math.round(rect.height || 150));
    canvas.width = width; canvas.height = height;
    const ctx = canvas.getContext("2d");
    ctx.clearRect(0, 0, width, height); ctx.font = "10px sans-serif";
    const all = Array.isArray(buckets) ? buckets : [];
    const {t0: start, t1: end, bucketS} = chartWindow(all);
    const present = all.filter(bucket =>
      Number.isFinite(Number(bucket.ts)) && Number.isFinite(Number(bucket.end_ts)) &&
      bucket.end_ts > bucket.ts &&
      (kind === "ttft" ? bucket.ttft_samples : bucket[`${kind}_samples`]));
    if (!present.length) {
      ctx.fillStyle = "#8b949e"; ctx.textAlign = "center";
      ctx.fillText("暂无有效样本，不补零", width / 2, height / 2);
      canvas.classList.add("is-empty"); canvas.onmousemove = null;
      canvas.onmouseleave = null;
      delete canvas.dataset.axisTicks;
      delete canvas.dataset.sampleLabels;
      delete canvas.dataset.crosshairTime;
      canvas._drawState = null;
      return;
    }
    const margin = {left: Math.min(38, width / 4), right: Math.min(12, width / 8),
      top: 28, bottom: 43};
    const innerW = Math.max(1, width - margin.left - margin.right);
    const innerH = Math.max(1, height - margin.top - margin.bottom);
    const barValue = b => kind === "ttft"
      ? ttftLayers.mean ? b.ttft_mean_ms / 1000 : null : b[kind];
    const lineValue = b => kind === "ttft"
      ? !ttftLayers.p90 || b.ttft_p90_ms == null ? null : b.ttft_p90_ms / 1000 : b[`${kind}_avg`];
    const p30Value = b => kind === "ttft" && ttftLayers.p30 && b.ttft_p30_ms != null ? b.ttft_p30_ms / 1000 : null;
    const bounds = b => kind === "ttft" && ttftLayers.sigma && b.ttft_stddev_ms != null
      ? [Math.max(0, b.ttft_mean_ms - b.ttft_stddev_ms) / 1000,
        (b.ttft_mean_ms + b.ttft_stddev_ms) / 1000] : null;
    const max = Math.max(1, ...present.flatMap(b =>
      [barValue(b), lineValue(b), p30Value(b), ...(bounds(b) || [])].filter(v => v != null))) * 1.15;
    const y = value => margin.top + innerH - value / max * innerH;
    const x = ts => margin.left + (ts - start) / (end - start) * innerW;
    const ticks = axisTicks(start, end, innerW, bucketS);
    const sampleLabelEvery = Math.max(1, Math.ceil(present.length / Math.max(2, Math.floor(innerW / 65))));
    ctx.textBaseline = "middle"; ctx.textAlign = "right";
    for (let index = 0; index <= 3; index++) {
      const raw = max * index / 3, py = y(raw);
      ctx.strokeStyle = "#21262d"; ctx.lineWidth = 1;
      ctx.beginPath(); ctx.moveTo(margin.left, py); ctx.lineTo(width - margin.right, py); ctx.stroke();
      ctx.fillStyle = "#8b949e"; ctx.fillText(fmt(raw, max >= 20 ? 0 : 1), margin.left - 6, py);
    }
    ctx.fillStyle = color[kind]; ctx.textAlign = "left";
    ctx.fillText(kind === "ttft" ? "柱：平均 TTFT（秒）" : `柱：整体 ${kind.toUpperCase()}`, margin.left, 9);
    ctx.fillStyle = kind === "ttft" ? "#f0d17a" : "#c9d1d9"; ctx.textAlign = "right";
    const ttftLegend = [
      ttftLayers.p90 ? "◆ P90" : "", ttftLayers.p30 ? "┄ P30" : "",
      ttftLayers.sigma ? "│ 平均 ± σ" : "",
    ].filter(Boolean).join(" · ");
    ctx.fillText(kind === "ttft" ? ttftLegend : "线：每条平均", width - margin.right, 9);
    const points = present.map(bucket => {
      const left = x(bucket.ts), right = x(bucket.end_ts);
      const center = (left + right) / 2;
      const barW = Math.max(3, Math.min(26, (right - left) * .65));
      const interval = bounds(bucket);
      if (interval) {
        const upper = y(interval[1]), lower = y(interval[0]);
        ctx.fillStyle = "rgba(210,168,255,.13)";
        ctx.fillRect(center - Math.max(7, barW * .58), upper, Math.max(14, barW * 1.16), Math.max(1, lower - upper));
        ctx.strokeStyle = "#d2a8ff"; ctx.lineWidth = 1.4;
        ctx.beginPath(); ctx.moveTo(center, upper); ctx.lineTo(center, lower); ctx.stroke();
        for (const cap of [upper, lower]) {
          ctx.beginPath(); ctx.moveTo(center - 6, cap); ctx.lineTo(center + 6, cap); ctx.stroke();
        }
      }
      ctx.globalAlpha = .72; ctx.fillStyle = color[kind];
      if (barValue(bucket) != null) {
        ctx.fillRect(center - barW / 2, y(barValue(bucket)), barW, margin.top + innerH - y(barValue(bucket)));
      }
      ctx.globalAlpha = 1;
      return {bucket, center, left, right,
        lineY: lineValue(bucket) == null ? null : y(lineValue(bucket)),
        p30Y: p30Value(bucket) == null ? null : y(p30Value(bucket))};
    });
    ctx.strokeStyle = kind === "ttft" ? "#f0d17a" : "#c9d1d9";
    ctx.lineWidth = 1.8; ctx.setLineDash(kind === "ttft" ? [] : [4, 3]); ctx.beginPath();
    let started = false;
    for (const point of points) {
      if (point.lineY == null) continue;
      if (!started) ctx.moveTo(point.center, point.lineY);
      else ctx.lineTo(point.center, point.lineY);
      started = true;
    }
    ctx.stroke(); ctx.setLineDash([]);
    if (kind === "ttft") {
      ctx.strokeStyle = "#56d4dd"; ctx.lineWidth = 1.4; ctx.setLineDash([3, 3]); ctx.beginPath();
      started = false;
      for (const point of points) {
        if (point.p30Y == null) continue;
        if (!started) ctx.moveTo(point.center, point.p30Y);
        else ctx.lineTo(point.center, point.p30Y);
        started = true;
      }
      ctx.stroke(); ctx.setLineDash([]);
    }
    points.forEach((point, index) => {
      if (kind === "ttft" && point.p30Y != null) {
        ctx.fillStyle = "#56d4dd"; ctx.beginPath();
        ctx.arc(point.center, point.p30Y, 2.5, 0, Math.PI * 2); ctx.fill();
      }
      if (point.lineY != null) {
        ctx.fillStyle = kind === "ttft" ? "#f0d17a" : "#c9d1d9";
        if (kind === "ttft") {
          ctx.save(); ctx.translate(point.center, point.lineY); ctx.rotate(Math.PI / 4);
          ctx.fillRect(-3.5, -3.5, 7, 7); ctx.restore();
        } else {
          ctx.beginPath(); ctx.arc(point.center, point.lineY, 2.5, 0, Math.PI * 2); ctx.fill();
        }
      }
      if (kind === "ttft" && ttftLayers.samples && index % sampleLabelEvery === 0) {
        ctx.fillStyle = "#8b949e"; ctx.textAlign = "center"; ctx.textBaseline = "top";
        ctx.fillText(`n=${point.bucket.ttft_samples}`, point.center, margin.top + innerH + 3);
      }
    });
    ctx.fillStyle = "#8b949e"; ctx.textBaseline = "top";
    for (const [index, tick] of ticks.entries()) {
      const tickX = x(tick.ts);
      ctx.textAlign = index === 0 ? "left" : index === ticks.length - 1 ? "right" : "center";
      ctx.fillText(axisTime(tick.ts), tickX, margin.top + innerH + 22);
      ctx.strokeStyle = "#30363d"; ctx.beginPath();
      ctx.moveTo(tickX, margin.top + innerH); ctx.lineTo(tickX, margin.top + innerH + 4); ctx.stroke();
    }
    canvas.dataset.axisTicks = String(ticks.length);
    canvas.dataset.axisTimes = ticks.map(tick => axisTime(tick.ts)).join(",");
    delete canvas.dataset.crosshairTime;
    canvas.dataset.sampleLabels = String(Math.ceil(points.length / sampleLabelEvery));
    canvas.classList.remove("is-empty");
    canvas.setAttribute("aria-label", kind === "ttft"
      ? `TTFT ${bucketLabel(bucketS)}：柱为平均，区间为平均 ± σ，青色虚线圆点为 P30，黄色菱形为 P90；单样本不画 σ 区间`
      : `${kind.toUpperCase()} ${bucketLabel(bucketS)}：柱为整体，线为每条平均`);
    canvas._drawState = {points, ticks, t0: start, t1: end, bucketS, width, height,
      margin, innerW, innerH, image: ctx.getImageData(0, 0, width, height), hoverY: null};
    canvas.onmousemove = event => {
      const rect = canvas.getBoundingClientRect();
      const px = (event.clientX - rect.left) * width / rect.width;
      const py = (event.clientY - rect.top) * height / rect.height;
      const point = px < margin.left || px > width - margin.right ? null :
        points.find(item => px >= item.left && px < item.right) ||
        (px === width - margin.right ? points.at(-1) : null);
      if (!point) { clearCrosshairs(canvas.closest(".request-metric-grid"), canvas); return; }
      canvas._drawState.hoverY = Math.max(margin.top, Math.min(margin.top + innerH, py));
      const timestamp = point.bucket.ts + Math.max(0, Math.min(1,
        (px - point.left) / Math.max(1, point.right - point.left))) *
        (point.bucket.end_ts - point.bucket.ts);
      standaloneHover(canvas, timestamp, event);
    };
    canvas.onmouseleave = () => clearCrosshairs(canvas.closest(".request-metric-grid"), canvas);
  }

  function formula(kind, m) {
    const single = kind === "gtps" ? "GTPS = tokens ÷ max(1s, 书写时间（不含 TTFT）)；因 1 秒下限，GTPS 可能低于 TPS"
      : kind === "tps" ? "TPS = tokens ÷ 每条总耗时（含 TTFT，不含请求间空闲）"
      : "TTFT = 收到请求 → 首个有效 token";
    const bucket = kind === "ttft" ? "柱 = 平均；区间 = 平均 ± σ；青色虚线圆点 = P30；黄色菱形 = P90；n < 2 不画 σ 区间"
      : `桶整体 = 桶内总 tokens ÷ ${kind === "gtps" ? "总书写时间（每条至少 1s）" : "各条总耗时之和"}；线 = 每条平均`;
    const overall = kind === "ttft"
      ? `平均 = ${fmt(m.ttft_total_ms / 1000)}s 总等待 ÷ ${m.ttft_samples} = ${seconds(m.ttft_mean_ms)}；σ = ${seconds(m.ttft_stddev_ms)}；P30 = ${seconds(m.ttft_p30_ms)}；P90 = ${seconds(m.ttft_p90_ms)}`
      : `整体（大字）= ${kind === "gtps" ? m.gtps_tokens : m.tokens} ÷ ${fmt(kind === "gtps" ? m.generation_s_total : m.duration_s_total)} = ${fmt(m[kind])}；每条平均（小字）= ${fmt(m[`${kind}_avg`])}`;
    return `<details class="request-metric-formula"><summary>这张图怎么算？</summary>
      <p><b>每条：</b><code>${single}</code></p><p><b>分桶：</b><code>${bucket}</code></p>
      <p>${overall}</p><p class="sub">按请求完成时间进桶；跨桶 / 节点 / Provider 先合计原始量再算，不平均平均值。P30 / P90 须由原始样本计算；无法取得时留空。空桶不补零。</p></details>`;
  }

  window.toggleTtftLayer = function(layer) {
    ttftLayers[layer] = !ttftLayers[layer];
    try { localStorage.setItem("nim.ttftLayers", JSON.stringify(ttftLayers)); }
    catch { /* The current page still honors the toggle without storage. */ }
    document.querySelectorAll(".request-metric-card.ttft").forEach(card => {
      draw(card.querySelector("canvas"), card._requestBuckets || [], "ttft");
      updateLayerControls(card);
    });
    if (typeof redrawUnifiedHover === "function") redrawUnifiedHover();
  };

  function updateLayerControls(card) {
    card.querySelectorAll("[data-ttft-layer]").forEach(button => {
      const enabled = ttftLayers[button.dataset.ttftLayer];
      button.setAttribute("aria-pressed", String(enabled));
      button.classList.toggle("is-off", !enabled);
    });
  }

  function updateExpandButton(card) {
    const button = card.querySelector(".request-metric-expand");
    if (!button) return;
    // DOM refresh replaces the card, not the user's intent. Keep both signals
    // in sync; the class is authoritative because the dashboard restores it.
    const expanded = card.classList.contains("is-expanded") || expandedCard === card;
    card.classList.toggle("is-expanded", expanded);
    button.textContent = expanded ? "×" : "⛶";
    button.title = expanded ? "还原图表（Esc）" : "全屏放大图表";
    button.setAttribute("aria-label", button.title);
    button.setAttribute("aria-expanded", String(expanded));
  }

  function syncExpandedCard() {
    const current = document.querySelector(".request-metric-card.is-expanded");
    expandedCard = current || (expandedCard?.isConnected ? expandedCard : null);
    document.body.classList.toggle("request-metric-modal-open", Boolean(expandedCard));
    return expandedCard;
  }

  window.toggleRequestMetricFullscreen = function(card) {
    if (!card) return;
    if (expandedCard && expandedCard !== card) {
      expandedCard.classList.remove("is-expanded");
      updateExpandButton(expandedCard);
    }
    expandedCard = card.classList.toggle("is-expanded") ? card : null;
    document.body.classList.toggle("request-metric-modal-open", Boolean(expandedCard));
    updateExpandButton(card);
    requestAnimationFrame(() => {
      document.querySelectorAll(".request-metric-card").forEach(item =>
        draw(item.querySelector("canvas"), item._requestBuckets || [], item.dataset.metricKind));
      if (expandedCard) expandedCard.querySelector("canvas")?.focus();
      if (typeof redrawUnifiedHover === "function") redrawUnifiedHover();
    });
  };
  document.addEventListener("keydown", event => {
    if (event.key !== "Escape") return;
    // Never use a disconnected pre-refresh card as the Escape target.
    const current = document.querySelector(".request-metric-card.is-expanded") ||
      (expandedCard?.isConnected ? expandedCard : null);
    if (current) window.toggleRequestMetricFullscreen(current);
  });
  window.addEventListener("resize", () => {
    document.querySelectorAll(".request-metric-card").forEach(card => {
      draw(card.querySelector("canvas"), card._requestBuckets || [], card.dataset.metricKind);
      updateExpandButton(card);
    });
    syncExpandedCard();
    // The unified overlay reads canvas layout after these intrinsic redraws.
    // Reconcile stale overlays too, including when no hover is active.
    document.querySelectorAll(".unified-chart-overlay").forEach(overlay => {
      const chart = overlay._chart;
      if (!chart) return;
      const chartRect = chart.getBoundingClientRect();
      overlay.width = chart.width; overlay.height = chart.height;
      overlay.style.width = `${chartRect.width}px`;
      overlay.style.height = `${chartRect.height}px`;
      overlay.style.left = `${chart.offsetLeft}px`;
      overlay.style.top = `${chart.offsetTop}px`;
    });
    if (typeof redrawUnifiedHover === "function") redrawUnifiedHover();
  });

  window.requestMetricCell = function(kind, metrics, buckets, level = "全局") {
    const title = kind === "gtps" ? "GTPS · 书写速度" : kind === "tps" ? "TPS · 含 TTFT" : "TTFT · 平均 ± σ";
    const value = kind === "ttft" ? `${seconds(metrics.ttft_mean_ms)} ± ${seconds(metrics.ttft_stddev_ms)}` : fmt(metrics[kind]);
    const sub = kind === "ttft" ? `总等待 ${seconds(metrics.ttft_total_ms)} · ${metrics.ttft_samples} 条 · P30 ${seconds(metrics.ttft_p30_ms)} · P90 ${seconds(metrics.ttft_p90_ms)}`
      : `每条平均 ${fmt(metrics[`${kind}_avg`])} · ${metrics[`${kind}_samples`]} 条`;
    const controls = kind === "ttft" ? `<div class="ttft-layer-controls" role="group" aria-label="TTFT 图层显示开关">
      ${[["mean", "平均"], ["sigma", "平均±σ"], ["p30", "P30"], ["p90", "P90"], ["samples", "样本数"]].map(([layer, label]) =>
        `<button type="button" data-ttft-layer="${layer}" aria-pressed="${ttftLayers[layer]}" class="${ttftLayers[layer] ? "" : "is-off"}" onclick="toggleTtftLayer('${layer}')">${label}</button>`).join("")}
    </div>` : "";
    return `<div class="request-metric-card ${kind}" data-metric-kind="${kind}">
      <button class="request-metric-expand" type="button" title="全屏放大图表" aria-label="全屏放大图表" aria-expanded="false" onclick="toggleRequestMetricFullscreen(this.closest('.request-metric-card'))">⛶</button>
      <span class="label">${level} ${title} · ${windowLabel()}</span>
      <strong>${value}</strong><span class="sub">${sub}</span>${controls}<canvas class="trend" tabindex="0"></canvas>
      <span class="chart-label">${bucketLabel(chartWindow(buckets).bucketS)} · ${kind === "ttft" ? "柱 = 平均 · 竖区间 = 平均 ± σ · 青色虚线 = P30 · 黄色菱形 = P90" : "柱 = 整体 · 线 = 每条平均 · 空桶不补零"}</span>${formula(kind, metrics)}</div>`;
  };

  window.drawRequestMetricCell = function(item, kind, buckets) {
    const canvas = item && item.querySelector("canvas");
    if (canvas) {
      item._requestBuckets = buckets;
      draw(canvas, buckets, kind);
      if (kind === "ttft") updateLayerControls(item);
      updateExpandButton(item);
      syncExpandedCard();
    }
  };
  window.requestMetricBucketLines = bucketLines;
})();
