
// -- isolated geographic egress monitor: read-only integration ------------
const monitorUI = {
  state: null,
  best: null,
  stateRequest: null,
  bestRequest: null,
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
  const workers = data.workers || [];
  monitorElement("monitor-lanes").innerHTML = workers.length ? `<ul>${workers.map(worker =>
    `<li>通道 ${worker.worker} · ${worker.reserve ? "备用" : "基础"} · ${esc(worker.node || "等待节点")} · ${esc(worker.phase || "未知阶段")} · ${monitorText(worker.elapsed_s, 1)}s</li>`
  ).join("")}</ul>` : '<p>当前没有活动通道；备用通道只在追赶逾期槽位时启动。</p>';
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

monitorElement("monitor-refresh").addEventListener("click", refreshMonitorBest);
monitorElement("monitor-profile").addEventListener("change", refreshMonitorBest);
monitorElement("monitor-count").addEventListener("change", refreshMonitorBest);
refreshMonitorState();
refreshMonitorBest();
setInterval(refreshMonitorState, 5000);
