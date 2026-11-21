# TTFT dashboard prototype

独立静态原型，位于 worktree `ttft-metrics`。不修改或请求生产 8010 页面，
也不启动、停止或重新配置生产 wrapper、router、Chrome 或 systemd 服务。

## 预览

```bash
python3 -m http.server 21030 --bind 127.0.0.1 \
  --directory reports/ttft-prototype
```

打开 <http://127.0.0.1:21030/>。该端口来自 worktree 的 `21030–21059`
端口段。页面也可直接通过 `file://` 打开；无 fetch、定时轮询或外部依赖。

## 演示内容

- 以 2026-11-21 当前 8010 页面为布局基线。
- TPS 保持柱状图，使用左侧 `tokens/s` 坐标轴。
- 紫色 TTFT 折线叠加在同一图表，使用右侧 `ms` 坐标轴。
- 全局 / provider / model / leaf 四层按样本数加权聚合。
- 空样本不画线、不补零；悬浮提示显示 TTFT 均值和样本数。
- 无独立 TTFT 卡片或实测表格列，节点/账号表格恢复为 11 列。
- 蓝色“TTFT 检测”：单次自动路由探针，保持独立。
- 切换统计窗口、展开聚合指标、展开账号详情。
- 桌面和 390px 移动端布局；宽表格局部横向滚动。
- 页面底部的拟采用数据口径说明。

**所有 TPS 与 TTFT 趋势均为模拟值。** 其他数值来自
`dashboard-reference.json` 快照，不代表当前实时状态。
原始快照中的探针值也替换为固定模拟值，使演示完全可复现。
未实现真实采集、p50/p95 或生产 API；时间序列也是模拟数据。

## 真实采集验证

生产实现已在同一工作树完成：wrapper 和 NIM router 记录正常完成流式
请求的首 token 延迟；dashboard 轮询累计值并按样本数加权。隔离验收使用
`21031` dashboard、`21032` router 和 `21033` mock 上游，不连接生产
`8010`/`8011`。真实 SSE 测得约 `502 ms` TTFT；非流式请求未增加样本；
TPS 柱和 TTFT 右轴折线同时显示。详见 `acceptance.md`。

## 复现

```bash
python3 scripts/build_ttft_prototype.py \
  --capture reports/ttft-prototype/dashboard-reference.html \
  --stats reports/ttft-prototype/dashboard-reference.json
python3 -m pytest -q tests/test_ttft_prototype.py
ruff check scripts/build_ttft_prototype.py tests/test_ttft_prototype.py
```

`dashboard-reference.html` 与 `dashboard-reference.json` 是只读输入，
测试不访问生产 8010。`index.html` 是生成的独立页面。

## 浏览器验收

使用 `wt browser up/run` 的 worktree 专属 Chrome lane，端口 21059。
通过 DOM 验证了：

- 3 行聚合，无独立 TTFT 卡片或实测列，节点/账号表格为 11 列；
- 13 张列表组合图均有右轴标识和 TPS 柱，TTFT 点数与样本相符；
- account-1 为 `518 ms · 3 条`，account-3 / account-6 无 TTFT 点；
- 第三个 Playground 节点无 TTFT 点，不补零；
- 探针 `448` 仍在第 6 列，请求列仍正确；
- 模型和全局展开均为 6 张卡片，TPS 图带 TTFT 右轴和图例；
- NIM 模拟 TPS 柱与 TTFT 折线同时可见，窗口 TPS 与序列均值一致；
- 零样本账号的 TPS/TTFT 均为空，非零柱数与序列一致；
- 390px 页面无整体横向溢出，窗口切换后组合图仍正确。

浏览器 harness 截图 IPC 出现 60 秒超时；截图改为连接本 worktree
专属 Chrome 的 CDP 端口获取，没有连接用户浏览器或生产 CDP。
