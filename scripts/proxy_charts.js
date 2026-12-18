// Proxied is a logical view of existing traffic. Never append it to DATA.providers.
let proxyWindow = null;
let proxyRequest = null;
const proxyFactor = n => n == null ? "–" : n.toFixed(2) + "×";
const proxySeconds = n => n == null ? "–" : fmtTtftMs(n * 1000);
const proxyTokens = m => {
  const {input, output} = m.tokens_window;
  return input == null || output == null ? "–" : fmtTokens(input + output);
};

function proxyAggregate() {
  if (!document.getElementById("section-proxied") || state.openTrends) return;
  const rows = document.getElementById("aggregate-rows");
  let row = rows.querySelector("#proxy-aggregate");
  if (!row) {
    row = rows.insertRow();
    row.id = "proxy-aggregate";
  }
  const m = proxyWindow?.seconds === windowSeconds() ? proxyWindow.metrics : null;
  row.innerHTML = `<td><a class="name" href="#section-proxied">Proxied ↘</a><br>
    <span class="sub">代理流量已计入底层，不重复加总</span></td>
    <td class="num"><strong>${fmt(m?.tps_window)}</strong></td>
    <td class="num">${fmtInt(m?.inflight)}<br><span class="sub">客户端请求</span></td>
    <td class="num">${fmtPct(m?.cache_rate)}</td>
    <td class="num">–</td>
    <td class="num"><strong>${m ? proxyTokens(m) : "–"}</strong><br>
      <span class="sub">${fmtTokens(m?.tokens_window.input)} / ${fmtTokens(m?.tokens_window.output)}</span></td>
    <td class="num">${fmtInt(m?.requests_window)} / ${fmtInt(m?.errors_window)}</td>`;
}

function proxyCells(m, target, parent) {
  const s = m.series;
  const base = {liveBucket:true,bucketS:m.bucket_s,asOf:m.as_of,allowSingle:true, chartLabel:`最近 ${windowLabel()} · 每桶 ${m.bucket_s}s`};
  function chart(label, value, sub, lines, type = "line", max) {
    return {...base,label,value,sub,chartType:type,fixedMax:max,
      lines:lines.map(([name, color, key]) => ({name,color,values:s[key] || []})),
      legend:legendHTML(lines.map(([name,color]) => [color,name]))};
  }
  const cards = [
    {...base,label:"窗口吞吐 / 首 Token 延迟",value:fmt(m.tps_window)+" / "+fmtTtftMs(m.ttft_ms),
      sub:target ? "单次尝试 · 从派发到首个有效内容" : "包含排队、重试与切换等待",
      points:s.tps,ttftPoints:s.ttft,color:BLUE,chartType:"ttftCombo",
      legend:legendHTML([[BLUE,"TPS · 左轴"],["#d2a8ff","TTFT · 右轴"]])},
    chart("正在处理 · 实时",fmtInt(m.inflight),"趋势为各时间段末的并发数",
      [[target?"目标调用":"客户端请求",BLUE,"active"]]),
    chart("缓存命中率",fmtPct(m.cache_rate),"仅统计已报告缓存量的输入 Token",
      [["缓存输入占比 %",CACHE_COLOR,"cache"]],"line",100),
    {...base,label:"Tokens · 输入 / 输出",value:fmtTokens(m.tokens_window.input)+" / "+fmtTokens(m.tokens_window.output),
      sub:"输出按生成区间回填",lines:tokenLines(m),currentFmt:fmtTokens,
      legend:legendHTML([[INPUT_COLOR,"输入"],[OUTPUT_COLOR,"输出"]])},
    {...base,label:(target?"尝试":"请求")+" / 错误",value:m.requests_window+" / "+m.errors_window,
      sub:"成功 "+m.successes+" · 取消 "+m.cancelled+" · 成功率不含取消",
      lines:[{name:"成功",color:SUCCESS_COLOR,values:(s.requests_hourly||[]).map(r=>[r[0],r[1]])},
             {name:"错误",color:ERR_COLOR,values:errPoints(m)}],
      currentFmt:fmtInt,legend:legendHTML([[SUCCESS_COLOR,"成功"],[ERR_COLOR,"错误"]])},
    chart("成功率",fmtPct(m.success_rate),"成功 /（成功 + 错误）",
      [["成功率 %",SUCCESS_COLOR,"success_rate"]],"line",100),
    chart("重试 / 切换 / 熔断",[m.retries,m.switches,m.trips].join(" / "),
      target?"切换按转入当前目标计数":"单个请求可发生多次调度",
      [["重试",BLUE,"retries"],["切换",OVERFLOW_COLOR,"switches"],["熔断",ERR_COLOR,"trips"]],"bar"),
    chart("重试 / 切换成功率",fmtPct(m.retry_rate)+" / "+fmtPct(m.switch_rate),
      target?"重试组成功率 / 切入后成功率":"重试后在原目标成功 / 切换后最终成功",
      [["重试 %",BLUE,"retry_rate"],["切换 %",OVERFLOW_COLOR,"switch_rate"]],"line",100),
    chart("平均恢复耗时",proxySeconds(m.recovery_s),"从首次熔断到试探成功，含再次冷却",
      [["恢复耗时 · 秒",SUCCESS_COLOR,"recovery_s"]]),
  ];
  if (!target) {
    cards.push(chart("主目标 / 备用命中率",fmtPct(m.primary_rate)+" / "+fmtPct(m.backup_rate),
      "按成功完成的客户端请求计算",
      [["主目标 %",BLUE,"primary_rate"],["备用 %",OVERFLOW_COLOR,"backup_rate"]],"line",100),
      chart("尝试放大倍数",proxyFactor(m.amplification),m.attempts+" 次内部尝试 / "+m.requests_window+" 个已结束请求",
      [["尝试 / 请求",OUTPUT_COLOR,"amplification"]]));
  }
  if (target && parent) {
    const hits = new Map((s.requests_hourly||[]).map(([ts,ok])=>[ts,ok]));
    const share = parent.successes ? m.successes / parent.successes : null;
    const values = (parent.series.requests_hourly||[]).filter(r=>r[1]>0)
      .map(([ts,ok])=>[ts,100*(hits.get(ts)||0)/ok]);
    cards.push({...base,label:"目标命中占比",value:fmtPct(share),fixedMax:100,
      sub:"当前目标成功次数 / 代理模型成功请求数",
      lines:[{name:"命中 %",color:BLUE,values}],legend:legendHTML([[BLUE,"命中 %"]])});
  }
  return cards;
}

function proxySummary(m, target) {
  const pairs = [
    [target?"尝试 / 错误":"请求 / 错误",m.requests_window+" / "+m.errors_window],
    ["成功率",fmtPct(m.success_rate)],["TPS",fmt(m.tps_window)],["首 Token",fmtTtftMs(m.ttft_ms)],
    ["并发",fmtInt(m.inflight)],["重试 / 切换 / 熔断",[m.retries,m.switches,m.trips].join(" / ")],
  ];
  if (!target) pairs.push(["主目标命中",fmtPct(m.primary_rate)],["切换成功",fmtPct(m.switch_rate)],["尝试放大",proxyFactor(m.amplification)]);
  return pairs.map(([k,v])=>`<span>${k}<strong>${v}</strong></span>`).join("");
}

function proxyDetails(label, key, target=false) {
  const el = document.createElement("details");
  el.className = "proxy-detail";
  el.dataset.key = key;
  el.innerHTML = '<summary><span class="proxy-title"></span><span class="provider-summary"></span></summary><div class="metrics"></div>';
  el.querySelector(".proxy-title").textContent = label;
  el.redraw = () => {
    const panel = el.querySelector(":scope > .metrics");
    if (el.open && el.metric && panel.clientWidth) drawCells(panel,proxyCells(el.metric,target,el.parentElement.metric));
  };
  el.ontoggle = () => {
    el.redraw();
    el.querySelectorAll("details[open]").forEach(n=>n.redraw());
  };
  return el;
}

function renderProxyWindow(value) {
  const root = document.getElementById("proxy-rows");
  const summary = document.getElementById("proxy-summary");
  const {items,metrics} = value;
  const counts = new Map();
  const signature = JSON.stringify(items.map(i=>[i.config.id,i.config.targets.map(t=>t.model)]));
  if (root.dataset.signature !== signature) {
    const expanded = new Set([...root.querySelectorAll("details[open]")].map(d=>d.dataset.key));
    root.replaceChildren(proxyDetails("全部代理指标","provider"));
    for (const {config} of items) {
      const card = document.createElement("article");
      card.className = "model-card proxy-model";
      const link = document.createElement("a");
      link.href = "/model-proxy.html?model=" + encodeURIComponent(config.id);
      link.textContent = config.id;
      const head = document.createElement("div");
      head.className = "proxy-head";
      head.append(link,document.createElement("span"));
      const detail = proxyDetails("模型指标与目标",config.id);
      config.targets.forEach((t,i)=>{
        const child = proxyDetails((i+1)+" · "+t.model,JSON.stringify([config.id,t.model]),true);
        detail.append(child);
      });
      card.append(head,detail);
      root.append(card);
    }
    root.dataset.signature=signature;
    root.querySelectorAll("details").forEach(d=>{ d.open=expanded.has(d.dataset.key); });
  }
  function set(el,m) {
    el.metric=m;
    el.querySelector(".provider-summary").innerHTML = proxySummary(m,!!el.parentElement.closest("details"));
    el.redraw();
  }
  set(root.firstElementChild,metrics);
  items.forEach(({config,rows,status,metrics:m},i)=>{
    counts.set(status,(counts.get(status)||0)+1);
    const card=root.children[i+1];
    const info=card.querySelector(".proxy-head span");
    info.textContent=status+" · 主目标 "+(config.targets.find(t=>t.enabled)?.model||"–");
    info.style.color=({"正常":"#56d364","降级":"#e3b341","不可用":"#ff8585"})[status]||"#a0afc0";
    const detail=card.querySelector("details");
    set(detail,m);
    detail.querySelectorAll("details").forEach((child,j)=>{
      const row=rows[j],t=config.targets[j];
      const share=m.successes ? row.metrics.successes/m.successes : null;
      child.querySelector(".proxy-title").textContent=(j+1)+" · "+t.model+" · "+row.status+" · 命中 "+fmtPct(share)+" · 连续失败 "+row.failures+"/"+t.failure_threshold;
      if (row.remaining) child.querySelector(".proxy-title").textContent += " · 冷却 "+row.remaining+"s";
      if (row.stats.error) child.querySelector(".proxy-title").textContent += " · 最近失败 "+row.stats.error;
      set(child,row.metrics);
    });
  });
  summary.textContent=[windowLabel(),items.length+" 个模型",...Array.from(counts,([s,n])=>s+" "+n)].join(" · ");
  root.hidden=!items.length && !metrics.requests_window;
}

async function refreshProxySummary(data) {
  const summary=document.getElementById("proxy-summary");
  if (!summary) return;
  const seconds=data.window.seconds;
  if (proxyRequest?.seconds===seconds) return;
  proxyRequest?.controller.abort();
  const controller=new AbortController();
  proxyRequest={seconds,controller};
  const timer=setTimeout(()=>controller.abort(),10000);
  const root=document.getElementById("proxy-rows");
  if (proxyWindow?.seconds!==seconds) {
    root.hidden=true;
    summary.textContent="正在读取代理状态…";
  }
  try {
    const response=await fetch("/api/model-proxy?window="+seconds,{signal:controller.signal});
    if(!response.ok) throw Error();
    const value=await response.json();
    if(value.seconds!==seconds || !value.metrics) throw Error();
    if(seconds!==selectedWindow || proxyRequest?.controller!==controller)return;
    proxyWindow=value;
    root.hidden=false;
    renderProxyWindow(value);
  } catch {
    if(proxyRequest?.controller!==controller)return;
    proxyWindow=null;
    root.hidden=true;
    summary.textContent="代理窗口统计暂时不可用";
  } finally {
    clearTimeout(timer);
    if(proxyRequest?.controller===controller)proxyRequest=null;
  }
  proxyAggregate();
}
