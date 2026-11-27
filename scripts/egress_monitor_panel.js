
// -- isolated geographic egress monitor: read-only integration ------------
const monitorUI = {
  state: null,
  best: null,
  stateRequest: null,
  bestRequest: null,
  selectedWorker: 0,
};
const monitorElement = id => document.getElementById(id);
const monitorText = (value, digits = 2) => value == null || !Number.isFinite(Number(value))
  ? "–" : Number(value).toFixed(digits);
const monitorPercent = value => value == null ? "–" : `${(Number(value) * 100).toFixed(1)}%`;
const monitorAge = value => value == null ? "无成功"
  : value < 60 ? "刚刚" : value < 3600 ? `${Math.floor(value / 60)} 分钟前`
  : `${monitorText(value / 3600, 1)} 小时前`;
const monitorTime = value => value == null ? "–" : new Date(Number(value) * 1000)
  .toLocaleTimeString("zh-CN", {hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false});
const monitorDate = value => value == null ? "–" : new Date(Number(value) * 1000)
  .toLocaleString("zh-CN", {hour12: false});

function monitorError(message) {
  const box = monitorElement("monitor-error");
  box.textContent = message;
  box.hidden = false;
}

async function monitorFetch(path) {
  const response = await fetch(path, {cache: "no-store"});
  let data;
  try { data = await response.json(); }
  catch { throw new Error(`看板代理返回 HTTP ${response.status}`); }
  if (!response.ok) throw new Error(data.error || `看板代理返回 HTTP ${response.status}`);
  return data;
}

function monitorCandidateRow(node) {
  const recent = node.recent || {};
  const success = recent.statistics_source === "completed_cycles"
    ? `近6周期 ${monitorPercent(recent.cycle_success_rate ?? recent.success_rate)}`
    : `滚动3h ${monitorPercent(recent.success_rate)}`;
  return `<tr><td><span class="monitor-role ${node.rank === 1 ? "primary" : ""}">${node.rank === 1 ? "主" : "备"}</span>${esc(node.name)}</td>
    <td class="num">${success}</td><td class="num">${monitorText(recent.ttft_median_s)} / ${monitorText(recent.ttft_p90_s)} s</td>
    <td class="num">${monitorText(recent.generation_tps_median, 1)}</td><td class="num">${monitorText(recent.end_to_end_tps_median, 1)}</td>
    <td>${monitorAge(node.freshness_seconds)}</td><td>${node.confidence === "high" ? "高" : "中"}</td></tr>`;
}

function renderMonitorBest(data) {
  monitorUI.best = data;
  const selected = data.nodes || [];
  const high = selected.filter(node => node.confidence === "high").length;
  const source = (data.selection || {}).statistics_source === "completed_cycles" ? "近6个完成周期" : "近3小时滚动窗口";
  monitorElement("monitor-candidates").innerHTML = `<div class="monitor-candidates">
    <div class="monitor-primary"><span class="sub">主线路候选</span><strong>${esc(data.primary || "暂无合格节点")}</strong><span class="sub">${source} · 只读，不自动切换</span></div>
    <div class="monitor-backups"><span class="sub">备用线路</span><p>${esc((data.backups || []).join("、") || "无")}</p></div>
    <div class="monitor-confidence"><span class="sub">样本置信度</span><strong>${high} 高 / ${selected.length - high} 中</strong><span class="sub">共 ${selected.length} 个候选</span></div>
  </div>
  <div class="table-wrap"><table class="monitor-table"><thead><tr><th>主备 / 节点</th><th class="num">统计成功率</th><th class="num">TTFT 中位数 / p90</th><th class="num">生成 TPS</th><th class="num">端到端 TPS</th><th>最近成功</th><th>置信度</th></tr></thead>
    <tbody>${selected.length ? selected.map(monitorCandidateRow).join("") : '<tr><td colspan="7">没有节点满足当前质量门槛，请查看排除原因。</td></tr>'}</tbody></table></div>`;
  const watch = data.watchlist || [];
  monitorElement("monitor-watchlist").innerHTML = watch.length
    ? `<p class="sub">合格但因候选数量限制未入选</p><table class="monitor-table"><tbody>${watch.map(monitorCandidateRow).join("")}</tbody></table>`
    : '<p class="sub">没有额外观察节点。</p>';
  const excluded = data.excluded || [];
  monitorElement("monitor-excluded").innerHTML = excluded.length
    ? `<p class="sub">不合格节点 · ${excluded.length}</p><div class="table-wrap"><table class="monitor-table"><thead><tr><th>节点</th><th>排除原因</th><th class="num">近3h成功率</th><th>最近错误码</th></tr></thead><tbody>${excluded.map(node =>
      `<tr><td>${esc(node.name)}</td><td class="monitor-excluded">${esc(node.exclusion_reason_zh || "不合格")}<br><span class="sub">${esc(node.exclusion_reason || "")}</span></td><td class="num">${monitorPercent((node.recent || {}).success_rate)}</td><td>${esc(node.latest_error_code || "–")}</td></tr>`
    ).join("")}</tbody></table></div>`
    : '<p class="sub">没有排除节点。</p>';
}

const monitorWorkerStates = {
  starting: {label: "启动中", kind: "starting"},
  probing: {label: "采样中", kind: "running"},
  paused: {label: "已暂停", kind: "starting"},
  idle: {label: "空闲", kind: "idle"},
  error: {label: "异常", kind: "bad"},
};
const monitorNebulaStates = {
  ok: {label: "Nebula 已暂停", kind: "ok"},
  unverified: {label: "Nebula 未确认", kind: "warn"},
  missing: {label: "Nebula 失效 · 控制器丢失", kind: "bad"},
  unknown_chunk: {label: "Nebula 失效 · 未知 chunk", kind: "bad"},
  resumed: {label: "Nebula 失效 · 意外恢复", kind: "bad"},
  callbacks: {label: "Nebula 失效 · 回调非零", kind: "bad"},
  disabled: {label: "Nebula 暂停未启用", kind: "idle"},
  not_running: {label: "未运行", kind: "idle"},
};

function monitorWorkerLanes(workers) {
  const byLane = new Map((workers || []).map(worker => [Number(worker.worker), worker]));
  return [0, 1, 2].map(lane => byLane.get(lane) || {
    worker: lane, reserve: lane > 0, status: "idle",
    node: null, phase: null, elapsed_s: null,
    nebula: {status: "not_running", reason: "通道未启动，无 Playground 页面"},
  });
}

function monitorNebulaBadge(nebula) {
  const meta = monitorNebulaStates[(nebula || {}).status] || monitorNebulaStates.unverified;
  return `<span class="monitor-nebula-badge ${meta.kind}"><i class="worker-dot ${meta.kind}"></i>${esc(meta.label)}</span>`;
}

function monitorWorkerState(worker) {
  return monitorWorkerStates[worker.status] || monitorWorkerStates.idle;
}

function monitorWorkerRow(worker, selected) {
  const state = monitorWorkerState(worker);
  const nebula = worker.nebula || {};
  return `<tr class="monitor-worker-row" tabindex="0" role="button"
      aria-selected="${selected}" data-worker="${worker.worker}">
    <td><span class="monitor-worker-lane"><strong>L${worker.worker}</strong>
      <span class="monitor-worker-role ${worker.reserve ? "" : "base"}">${worker.reserve ? "备用" : "基础"}</span></span></td>
    <td><span class="monitor-worker-state ${state.kind}"><i class="worker-dot ${state.kind}"></i>${state.label}</span></td>
    <td>${worker.node ? `<span class="monitor-worker-node">${esc(worker.node)}</span>
      <span class="monitor-worker-phase">${esc(worker.phase || "—")}</span>` : '<span class="sub">—</span>'}</td>
    <td class="monitor-worker-elapsed">${worker.elapsed_s == null ? "—" : `${monitorText(worker.elapsed_s, 1)}s`}</td>
    <td>${monitorNebulaBadge(nebula)}</td>
    <td class="monitor-worker-select">${selected ? "已选中" : "查看"}</td>
  </tr>`;
}

function monitorWorkerDetail(worker) {
  const state = monitorWorkerState(worker);
  const nebula = worker.nebula || {};
  const cell = (label, value, mono = false, wide = false) =>
    `<div class="monitor-worker-detail-cell${wide ? " wide" : ""}"><dt>${label}</dt>
      <dd class="${mono ? "mono" : ""}">${value}</dd></div>`;
  const body = nebula.status === "not_running"
    ? `${cell("Nebula 状态", monitorNebulaBadge(nebula), false, true)}
       ${cell("判断依据", esc(nebula.reason || "通道未启动，无 Playground 页面"), false, true)}`
    : `${cell("Nebula 状态", monitorNebulaBadge(nebula), false, true)}
       ${cell("判断依据", esc(nebula.reason || "等待只读检测"), false, true)}
       ${cell("Chunk", esc(nebula.chunk || "—"), true)}
       ${cell("本轮检测", monitorTime(nebula.checked_ts), true)}
       ${cell("最后有效验证", monitorTime(nebula.verified_ts), true)}
       ${cell("控制器", nebula.installed ? "installed = true" : "installed = false", true)}
       ${cell("暂停状态", nebula.paused ? "paused = true" : "paused = false", true)}
       ${cell("Nebula 请求 / 回调", `${monitorText(nebula.requests, 0)} / ${monitorText(nebula.callbacks, 0)}`, true, true)}`;
  return `<aside class="monitor-worker-detail" aria-live="polite">
    <div class="monitor-worker-detail-head"><h4>L${worker.worker} · ${worker.reserve ? "备用" : "基础"}</h4>
      <span>${worker.node ? esc(worker.node) : "未启动"}</span></div>
    <p>${worker.node
      ? `当前 ${state.label}，阶段 ${esc(worker.phase || "—")}，已运行 ${monitorText(worker.elapsed_s, 1)} 秒。`
      : "该通道当前没有活动任务；备用通道只在追赶逾期槽位时启动。"}</p>
    <div class="monitor-worker-detail-grid">${body}</div>
    <p class="monitor-worker-note">状态来自页面只读 CDP 检测；这里不安装、不恢复、也不唤醒页面。</p>
  </aside>`;
}

function renderMonitorWorkers() {
  const workers = monitorWorkerLanes((monitorUI.state || {}).workers);
  if (!workers.some(worker => worker.worker === monitorUI.selectedWorker)) {
    monitorUI.selectedWorker = (workers.find(worker => worker.status !== "idle") || workers[0]).worker;
  }
  const selected = workers.find(worker => worker.worker === monitorUI.selectedWorker) || workers[0];
  const active = workers.filter(worker => worker.status !== "idle").length;
  monitorElement("monitor-lanes").innerHTML = `<p class="sub">${active} 个活动通道；点击通道查看只读检测明细。</p>
    <div class="monitor-worker-layout">
      <div class="monitor-worker-table-wrap"><table class="monitor-worker-table">
        <thead><tr><th>通道</th><th>Worker 状态</th><th>节点 / 阶段</th><th>运行时长</th><th>Nebula</th><th></th></tr></thead>
        <tbody>${workers.map(worker => monitorWorkerRow(worker, worker.worker === selected.worker)).join("")}</tbody>
      </table></div>
      ${monitorWorkerDetail(selected)}
    </div>`;
}

function renderMonitorState(data) {
  monitorUI.state = data;
  const counts = data.cycle_counts || {};
  const status = data.paused ? "已暂停" : data.status === "waiting_next_cycle" ? "等待下一周期" : "采样中";
  monitorElement("monitor-status").dataset.state = !data.running ? "stopped" : data.paused ? "paused" : "running";
  monitorElement("monitor-status").innerHTML = `<span><strong>${esc(status)}</strong> · ${(data.nodes || []).length} / ${data.planned_node_count || "–"} 节点</span>
    <span>本周期 <strong>${counts.success || 0}</strong> 成功 / <strong>${counts.failed || 0}</strong> 失败 / <strong>${counts.running || 0}</strong> 运行 / <strong>${counts.pending || 0}</strong> 待测</span>
    <span class="monitor-cycle">${esc(data.cycle_id || "尚未开始")} · 更新 ${monitorTime(data.updated_ts)}</span>`;
  const nodes = data.nodes || [];
  monitorElement("monitor-nodes").innerHTML = nodes.length ? nodes.map(node => `<tr>
    <td>${esc(node.name)}<br><span class="sub">${esc(node.region_zh || node.region || "")}</span></td>
    <td class="num">${monitorText(node.ttft_s)} s</td><td class="num">${monitorText(node.generation_tps, 1)}</td><td class="num">${monitorText(node.end_to_end_tps, 1)}</td>
    <td class="num">${monitorPercent(node.hour_success_rate)}<br><span class="sub">${node.hour_attempts || 0} 次</span></td>
    <td>${monitorAge(node.data_age_s)}<br><span class="sub">${monitorTime(node.latest_success_ts)}</span></td>
    <td><span class="monitor-error-text" title="${esc(node.latest_error || "")}">${esc(node.latest_error_code || node.latest_error_type || "–")}</span></td></tr>`
  ).join("") : '<tr><td colspan="7">暂无节点测量数据。</td></tr>';
  renderMonitorWorkers();
}

async function refreshMonitorState() {
  if (monitorUI.stateRequest) return;
  monitorUI.stateRequest = (async () => {
    try {
      renderMonitorState(await monitorFetch("/api/egress-monitor/state"));
    } catch (error) {
      monitorElement("monitor-status").dataset.state = "stopped";
      monitorError(`状态读取失败：${error.message}。主看板与生产路由不受影响；可稍候重试或打开独立诊断页。`);
    } finally { monitorUI.stateRequest = null; }
  })();
  await monitorUI.stateRequest;
}

async function refreshMonitorBest() {
  if (monitorUI.bestRequest) return;
  const button = monitorElement("monitor-refresh");
  button.disabled = true;
  monitorElement("monitor-error").hidden = true;
  monitorUI.bestRequest = (async () => {
    try {
      const query = new URLSearchParams({
        count: monitorElement("monitor-count").value,
        profile: monitorElement("monitor-profile").value,
      });
      renderMonitorBest(await monitorFetch(`/api/egress-monitor/best?${query}`));
    } catch (error) {
      monitorError(`候选读取失败：${error.message}。已保留节点状态，不会修改任何路由。`);
    } finally {
      monitorUI.bestRequest = null;
      button.disabled = false;
    }
  })();
  await monitorUI.bestRequest;
}

monitorElement("monitor-lanes").addEventListener("click", event => {
  const row = event.target.closest("[data-worker]");
  if (!row) return;
  monitorUI.selectedWorker = Number(row.dataset.worker);
  renderMonitorWorkers();
});
monitorElement("monitor-lanes").addEventListener("keydown", event => {
  if (event.key !== "Enter" && event.key !== " ") return;
  const row = event.target.closest("[data-worker]");
  if (!row) return;
  event.preventDefault();
  monitorUI.selectedWorker = Number(row.dataset.worker);
  renderMonitorWorkers();
});
monitorElement("monitor-refresh").addEventListener("click", refreshMonitorBest);
monitorElement("monitor-profile").addEventListener("change", refreshMonitorBest);
monitorElement("monitor-count").addEventListener("change", refreshMonitorBest);
refreshMonitorState();
refreshMonitorBest();
setInterval(refreshMonitorState, 5000);
