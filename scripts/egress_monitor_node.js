
const nodeUI = {
  name: new URLSearchParams(location.search).get("name") || "",
  hours: 1,
  tps: "generation",
  data: null,
  request: null,
  serial: 0,
};
const nodeElement = id => document.getElementById(id);
const esc = value => String(value).replace(/[&<>"']/g, char => ({
  "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
})[char]);
const nodeText = (value, digits = 2) => value == null || !Number.isFinite(Number(value))
  ? "–" : Number(value).toFixed(digits);
const nodeSeconds = value => value == null ? "–" : `${nodeText(value)} s`;
const nodeRate = value => value == null ? "–" : nodeText(value, 1);
const nodeAge = value => value == null ? "无成功"
  : value < 60 ? "刚刚" : value < 3600 ? `${Math.floor(value / 60)} 分钟前`
  : `${nodeText(value / 3600, 1)} 小时前`;
const nodeTime = value => value == null ? "–" : new Date(Number(value) * 1000)
  .toLocaleTimeString("zh-CN", {hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false});
const nodeDate = value => value == null ? "–" : new Date(Number(value) * 1000)
  .toLocaleString("zh-CN", {hour12: false});

function nodeError(message) {
  const box = nodeElement("monitor-error");
  box.textContent = message;
  box.hidden = false;
}

function buildNodeChart(kind, title, fields) {
  const buckets = (nodeUI.data || {}).buckets || [];
  const values = buckets.flatMap(bucket => fields.map(field => bucket[field]).filter(value => value != null).map(Number));
  const maximum = values.length ? Math.max(...values) : null;
  const plot = buckets.length ? buckets.map((bucket, index) => {
    const successes = bucket.successes || 0, requests = bucket.requests || 0;
    const avg = bucket[fields[0]], p90 = bucket[fields[1]];
    const description = `${nodeTime(bucket.start_ts)} – ${nodeTime(bucket.end_ts)}\n成功 / 总请求：${successes} / ${requests}\n平均：${avg == null ? "无数据" : nodeText(avg)}\np90：${p90 == null ? "无数据" : nodeText(p90)}`;
    return `<div class="bucket" title="${esc(description)}" aria-label="${esc(description.replaceAll("\n", "，"))}"><div class="bars">${[avg, p90].map((value, barIndex) => `<span class="bar-slot">${value != null && maximum > 0 ? `<span class="bar${barIndex ? " p90" : ""}" style="height:${Math.max(1.5, 100 * Number(value) / maximum)}%"></span>` : ""}</span>`).join("")}</div><span class="bucket-count">${successes}/${requests}</span><span class="bucket-time">${index % 2 === 0 || buckets.length <= 12 ? nodeTime(bucket.start_ts).slice(0, 5) : ""}</span></div>`;
  }).join("") : "";
  return `<section class="chart ${kind}"><div class="chart-head"><h4>${esc(title)}</h4><span class="scale">${maximum === null ? "无成功样本" : `独立轴 0 – ${nodeText(maximum)} ${kind === "ttft" ? "s" : "TPS"}`}</span></div><div class="legend"><span>平均</span><span class="p90">p90</span></div>${plot ? `<div class="plot" role="group" aria-label="${esc(title)}分桶柱状图">${plot}</div>` : '<p class="empty">此窗口没有分桶数据。</p>'}<p class="chart-note">${buckets.some(bucket => bucket.requests > 0) ? "悬停查看时间范围、均值、p90 与请求数。" : "此窗口尚无测量记录；空白不是零。"}</p></section>`;
}

function recoverySummary(record) {
  return (record.recoveries || []).length
    ? record.recoveries.map(item => `${item.type || "恢复"}/${item.status || "fallback"} ${nodeText(item.elapsed_s, 1)}s`).join("；") : "无";
}

function nodeAttemptTable(title, records, showResult) {
  const headings = ["时间", ...(showResult ? ["结果"] : []), "阶段", "错误码 / 异常", "等待 / 耗时", "通道", "NVIDIA 请求", "恢复", "错误"];
  return `<section class="history"><h4>${esc(title)}</h4>${records.length ? `<div class="table-wrap"><table><thead><tr>${headings.map(heading => `<th>${heading}</th>`).join("")}</tr></thead><tbody>${records.map(record => `<tr><td>${nodeTime(record.started_ts)}</td>${showResult ? `<td class="${record.success === true ? "good" : "bad"}">${record.success === true ? "成功" : "失败"}</td>` : ""}<td>${esc(record.error_phase || record.phase || "–")}</td><td>${esc(record.error_code || record.error_type || "–")}${record.exception_type ? ` · ${esc(record.exception_type)}` : ""}</td><td>${record.wait_s != null ? `${nodeText(record.wait_s, 1)} s` : record.elapsed_s != null ? `${nodeText(record.elapsed_s, 1)} s` : "–"}</td><td>${record.worker != null ? `lane ${record.worker}` : "–"}</td><td>${record.request_sent === true ? "已发出" : record.request_sent === false ? "未发出" : "历史未知"}</td><td title="${esc(recoverySummary(record))}">${esc(recoverySummary(record))}</td><td title="${esc(record.error || "")}">${esc(record.error || "–")}</td></tr>`).join("")}</tbody></table></div>` : `<p class="empty">${showResult ? "尚无尝试记录。" : "暂无错误记录。"}</p>`}</section>`;
}

function renderNodeDetail(data) {
  nodeUI.data = data;
  const node = data.node || {}, metrics = data.metrics || {};
  const tpsLabel = nodeUI.tps === "generation" ? "生成 TPS" : "端到端 TPS";
  nodeElement("detail-title").textContent = node.name || nodeUI.name;
  nodeElement("detail-subtitle").textContent = `${node.region_zh || node.region || "地区未知"} · 最近成功 ${nodeDate(node.latest_success_ts)}（${nodeAge(node.data_age_s)}） · 最近尝试 ${nodeDate(node.latest_attempt_ts)}`;
  document.title = `${node.name || nodeUI.name} · 节点测量详情`;
  const ledger = [
    ["窗口成功 / 请求", `${metrics.successes ?? "–"} / ${metrics.requests ?? "–"}`],
    ["TTFT 平均", nodeSeconds(metrics.ttft_avg_s)], ["TTFT p90", nodeSeconds(metrics.ttft_p90_s)],
    [`${tpsLabel} 平均`, nodeRate(metrics.tps_avg)], [`${tpsLabel} p90`, nodeRate(metrics.tps_p90)],
  ];
  nodeElement("detail-content").innerHTML = `<div class="metric-ledger">${ledger.map(([label, value]) => `<span>${esc(label)}<strong>${esc(value)}</strong></span>`).join("")}</div><div class="charts">${buildNodeChart("ttft", "左 · TTFT（秒）", ["ttft_avg_s", "ttft_p90_s"])}${buildNodeChart("tps", `右 · ${tpsLabel}（tokens/s）`, ["tps_avg", "tps_p90"])}</div><div class="history-grid">${nodeAttemptTable("最近 20 次尝试", data.attempts || [], true)}${nodeAttemptTable("最近 20 个错误", data.errors || [], false)}</div>`;
}

async function loadNodeDetail() {
  if (!nodeUI.name) {
    nodeError("缺少节点名称，请从完整诊断页选择节点。");
    nodeElement("detail-content").textContent = "未选择节点。";
    return;
  }
  if (nodeUI.request) nodeUI.request.abort();
  nodeUI.serial += 1;
  const controller = new AbortController();
  nodeUI.request = controller;
  const serial = ++nodeUI.serial;
  nodeElement("detail-controls").hidden = false;
  document.querySelectorAll("[data-hours]").forEach(button => button.setAttribute("aria-pressed", String(Number(button.dataset.hours) === nodeUI.hours)));
  nodeElement("detail-tps").value = nodeUI.tps;
  nodeElement("monitor-error").hidden = true;
  nodeElement("detail-content").innerHTML = `<p class="muted">正在读取 ${esc(nodeUI.name)} 的 ${nodeUI.hours} 小时测量…</p>`;
  try {
    const query = new URLSearchParams({name: nodeUI.name, hours: String(nodeUI.hours), tps: nodeUI.tps});
    const response = await fetch(`/api/egress-monitor/node?${query}`, {cache: "no-store", signal: controller.signal});
    let data;
    try { data = await response.json(); } catch { throw new Error(`看板代理返回 HTTP ${response.status}`); }
    if (!response.ok) throw new Error(data.error || `看板代理返回 HTTP ${response.status}`);
    if (serial === nodeUI.serial) renderNodeDetail(data);
  } catch (error) {
    if (error.name !== "AbortError" && serial === nodeUI.serial) nodeError(`详情读取失败：${error.message}。主看板与生产路由不受影响。`);
  } finally {
    if (serial === nodeUI.serial) nodeUI.request = null;
  }
}

for (const button of document.querySelectorAll("[data-hours]")) {
  button.addEventListener("click", () => {
    nodeUI.hours = Number(button.dataset.hours);
    loadNodeDetail();
  });
}
nodeElement("detail-tps").addEventListener("change", event => {
  nodeUI.tps = event.target.value;
  loadNodeDetail();
});
loadNodeDetail();
