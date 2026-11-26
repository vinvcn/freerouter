
const diagnosticState = {data: null, request: null, sort: "ttft"};

function diagnosticNodeLink(node) {
  return `<a class="node-link" href="/egress-monitor/node?name=${encodeURIComponent(node.name)}">${esc(node.name)}</a>`;
}

function renderDiagnosticNodes() {
  const nodes = [...((diagnosticState.data || {}).nodes || [])];
  const config = {
    ttft: ["ttft_s", false], generation_tps: ["generation_tps", true],
    end_to_end_tps: ["end_to_end_tps", true], latest: ["latest_attempt_ts", true],
    error_rate: ["hour_success_rate", false],
  }[diagnosticState.sort];
  nodes.sort((a, b) => {
    const av = a[config[0]], bv = b[config[0]];
    const aMissing = av == null || !Number.isFinite(Number(av));
    const bMissing = bv == null || !Number.isFinite(Number(bv));
    if (aMissing || bMissing) return aMissing === bMissing
      ? String(a.name || "").localeCompare(String(b.name || ""), "zh-CN") : (aMissing ? 1 : -1);
    return (config[1] ? Number(bv) - Number(av) : Number(av) - Number(bv))
      || String(a.name || "").localeCompare(String(b.name || ""), "zh-CN");
  });
  monitorElement("nodes").innerHTML = nodes.length ? nodes.map(node => `<tr>
    <td>${diagnosticNodeLink(node)}<br><span class="node-meta">${esc(node.region_zh || node.region || "")} · 最近成功 ${monitorTime(node.latest_success_ts)}</span></td>
    <td class="num">${monitorText(node.ttft_s)} s</td><td class="num">${monitorText(node.generation_tps)}</td>
    <td class="num">${monitorText(node.end_to_end_tps)}</td><td class="num">${node.completion_tokens ?? "–"}</td>
    <td>${monitorTime(node.latest_attempt_ts)}<br><span class="node-meta">${monitorDate(node.latest_attempt_ts)}</span></td>
    <td><span class="monitor-error-text" title="${esc(node.latest_error || "")}">${esc(node.latest_error_code || node.latest_error_type || "–")}</span></td>
    <td class="num">${monitorPercent(node.hour_success_rate)}<br><span class="node-meta">${node.hour_attempts || 0} 次</span></td></tr>`
  ).join("") : '<tr><td colspan="8">暂无节点配置或测量数据。</td></tr>';
}

function renderDiagnosticWorkers(data) {
  const workers = data.workers || [], events = data.events || [];
  monitorElement("lane-summary").textContent = `（${workers.length} 个活动通道，${events.length} 条事件）`;
  monitorElement("lanes").innerHTML = workers.length ? workers.map(worker =>
    `<li><strong>通道 ${worker.worker ?? "–"} · ${worker.reserve ? "备用" : "基础"}</strong> · ${esc(worker.node || "等待节点")} · ${esc(worker.phase || "未知阶段")} · 已运行 ${monitorText(worker.elapsed_s, 1)} s</li>`
  ).join("") : '<li>当前没有活动通道；备用通道只在追赶逾期槽位时启动。</li>';
  const labels = {worker_start: "通道启动", reserve_stop: "备用通道停止", worker_error: "通道错误", cycle_start: "周期开始"};
  monitorElement("events").innerHTML = events.length ? events.slice(-30).reverse().map(event =>
    `<li>${monitorTime(event.ts)} · ${esc(labels[event.kind] || event.kind || "事件")} · ${event.worker != null ? `通道 ${event.worker}` : esc(event.cycle_id || "")} ${event.reason ? `<span class="event-reason">原因：${esc(event.reason)}</span>` : ""} ${event.error ? `<span class="event-reason">错误：${esc(event.error)}</span>` : ""}</li>`
  ).join("") : '<li>暂无通道启动、停止或周期事件。</li>';
}

function renderDiagnosticState(data) {
  diagnosticState.data = data;
  const counts = data.cycle_counts || {};
  const status = !data.running ? "服务未运行" : data.paused ? "已暂停" : data.status === "waiting_next_cycle" ? "等待下一周期" : "采样中";
  monitorElement("monitor-status").dataset.state = !data.running ? "stopped" : data.paused ? "paused" : "running";
  monitorElement("monitor-status").innerHTML = `<span><strong>${esc(status)}</strong> · 更新 ${monitorDate(data.updated_ts)}</span>`;
  monitorElement("cycle-id").textContent = data.cycle_id || "尚未开始周期";
  monitorElement("cycle-time").textContent = `${monitorDate(data.cycle_start_ts)} 至 ${monitorTime(data.cycle_end_ts)}${data.partial ? " · 部分周期" : ""}`;
  for (const key of ["success", "failed", "running", "pending"]) monitorElement(`count-${key}`).textContent = counts[key] ?? "–";
  monitorElement("node-coverage").textContent = `${(data.nodes || []).length} / ${data.planned_node_count || "–"}`;
  renderDiagnosticNodes();
  renderDiagnosticWorkers(data);
  if (data.last_error) monitorError(`最近服务错误：${data.last_error}`);
}

async function refreshDiagnosticState() {
  if (diagnosticState.request) return;
  diagnosticState.request = (async () => {
    try {
      renderDiagnosticState(await monitorFetch("/api/egress-monitor/state"));
    } catch (error) {
      monitorElement("monitor-status").dataset.state = "stopped";
      monitorError(`状态读取失败：${error.message}。主看板与生产路由不受影响；可稍候重试。`);
    } finally { diagnosticState.request = null; }
  })();
  await diagnosticState.request;
}

monitorElement("node-sort").addEventListener("change", event => {
  diagnosticState.sort = event.target.value;
  renderDiagnosticNodes();
});
refreshDiagnosticState();
setInterval(refreshDiagnosticState, 5000);
