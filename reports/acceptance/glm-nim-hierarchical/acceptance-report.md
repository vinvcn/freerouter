# GLM NIM 分层看板 验收报告

- **日期**: 2026-11-17
- **验收范围**: NIM API 路由（7 个 API-key 账号）+ 分层看板（全局 → 提供者 → 模型 → API 账号/区域节点）+ 本轮趋势图与刷新修复
- **被验代码**: `main` `d4d4c22` + 当前未提交修复（`scripts/nim_dashboard.py`、`tests/test_dashboard.py`、`tests/test_router.py`）
- **运行环境**: 本机 systemd user units — `nim-router`(:8011)、`nim-dashboard`(:8010)，最终复验均 active
- **方法**: 数据接口断言 + 受控浏览器数据 + 真实页面点击/刷新 + 截图目检 + 全量质量门
- **结论**: **PASS**（本轮 6 项判据全部通过；保留内存统计窗口和上游流式 usage 两项行为说明）

## 本轮判据

| # | 判据 | 结果 | 证据 |
|---|------|------|------|
| 1 | 全局展开只显示图表，收起恢复聚合表 | **PASS** | `after-fix-aggregate-charts-only.png`；`aggregateHidden=true`，收起后 `tableVisible=true / trendsHidden=true` |
| 2 | Kimi/GLM 曲线正确绑定；聚合多系列的曲线、颜色、图例、hover 一致 | **PASS** | `after-fix-kimi-trends.png`、`after-fix-glm-trends.png`；hover 实测含 `全局 · 6.30` |
| 3 | 24h 桶边界、3 分钟窗口与 60 秒缓存滑窗口径正确 | **PASS** | `tests/test_dashboard.py` 窗口边界回归；91/91 tests |
| 4 | 空态不拉伸，单小时点居中，坐标刻度无重复/裁切 | **PASS** | `after-fix-controlled-charts.png`；空态 bitmap=CSS 高度 64px；零值和非零单桶均显示 |
| 5 | 行内刷新不重建行/单元格/canvas，不破坏焦点和文本选择 | **PASS** | 跨 3 秒轮询实测五项均为 true |
| 6 | 固定账号失败不转移、TTL 内复用与过期重路由有回归证据 | **PASS** | `tests/test_router.py` 新增测试；路由产品代码无净改动 |
| 质量门 | ruff、全量 pytest、diff whitespace、服务状态 | **PASS** | ruff 全绿；91/91 passed；`git diff --check` 通过；两个服务 active |

## ① 全局聚合与模型曲线

- 全局展开后 `.aggregate-panel > .table-wrap` 的计算样式为 `display:none`，只保留六张趋势图；收起后表格恢复，重新展开仍正确。
- 模型卡合并 `model.metrics` 的数值和顶层 `model.series` 的曲线，Kimi 不再因只读取嵌套对象而丢图。
- 聚合 TPS、并发、缓存、24h Tokens/请求一次绘制全局、NIM API、Playground 三条命名系列，不再由后续单线绘制覆盖。
- 实时复验：Kimi 六张卡均非空；GLM TPS、并发和 24h 图正常显示。GLM 缓存为 `–`，满载转移为“不适用”，不伪造数据。
- 最终桌面复验的聚合图为 `628×190`，模型图为 `402×140`；GLM 两项无数据图为 `402×64`，canvas 位图和 CSS 尺寸完全一致。

## ② 空态、单桶与坐标轴

受控数据分别覆盖完全无样本、零值单小时桶、非零单小时桶和 3 分钟多系列：

- 完全无样本才显示 64px 紧凑空态，`drawEmpty()` 同步初始化 canvas 位图，不再出现默认 `300×150` 被 CSS 拉伸的问题。
- 单个小时桶有独立方形点并位于绘图区中心；零值桶同样显示，不与“无样本”混淆。
- 3 分钟图的 x 轴包含秒，例如 `18:00:41 / 18:01:41 / 18:02:40 / 18:03:40`，不再多个刻度都显示同一分钟。
- 单桶使用居中日期时间；24h 多桶使用日期时间；边缘标签按文本宽度向内收，最右时间不再被裁切。
- 小整数刻度按实际值域分配：24h 请求为 3 时显示 `0 / 1 / 2 / 3`，不再四舍五入出重复刻度。
- hover 使用当前系列名称，多系列下不会读取不存在的颜色对象标签。

截图：

- `after-fix-aggregate-charts-only.png` — 全局只显示图表。
- `after-fix-kimi-trends.png` — Kimi 六指标与节点列表。
- `after-fix-glm-trends.png` — GLM 模型图、账号行内详情与空态。
- `after-fix-controlled-charts.png` — 无样本空态 + 零值/非零单桶对照。

## ③ 统计窗口与缓存曲线

- 24h 小时桶覆盖 `[hour, hour+1h)`，直到桶结束离开滑窗才剔除，不再按桶开始时间提前少计。
- 3 分钟 TPS/并发系列过滤早于 `HISTORY_LEN=180` 秒的陈旧样本。
- 缓存曲线采用与卡片一致的 60 秒滑窗累计输入/缓存增量；分母为 0 时不制造 0% 样本。
- 看板桶数据仍为内存态，重启后重新累积；图中数值下降不代表路由请求或 token 丢失。

## ④ 刷新稳定性

对真实账号行选择文本、聚焦行，等待多个 1 秒轮询后逐项比较节点身份：

```text
rowSame=true
cellSame=true
sparkSame=true
focus=true
selectionPreserved=true
errors=[]
```

账号/节点行按单元格更新；已有行、单元格、spark canvas、焦点和文本选择均保留。账号详情仍紧随对应账号行。

## ⑤ 路由契约与凭据检查

- `/v1/models` 最终实测包含 Kimi 默认模型与 4 个节点、`z-ai/glm-5.3-flash` 和 `@account-1..7`，无 DeepSeek。
- 固定 `@account-2` 的上游 500 原样返回，仅调用一次 account-2，不尝试 account-1。
- TTL 内复用原账号；超过 TTL 后重新执行最少占用选择。无负载时允许选回同账号，不强制换号。
- `nim_openai/nim_pool.py` 本轮无净修改，仅新增契约回归测试。
- 最终 `live-api-stats.json` / `live-page-source.html` 扫描 `sk-…`、`nvapi-…`、`Bearer …`、`api_key=…`，均零命中。
- 原真实路由证据见 `api-verification.json`；带 usage 的流式证据见 `stream-with-usage.json`。

## ⑥ 质量门

```text
ruff check .             All checks passed
pytest tests/ -q         91 passed
focused dashboard/router 34 passed
git diff --check         PASS
nim-dashboard.service    active
nim-router.service       active
```

## 行为说明（非本轮缺陷）

1. 上游 NIM 仅在显式携带 `stream_options.include_usage:true` 时返回流式 usage；路由保持如实转发，不自动注入/剥离。
2. 24h 统计为当前看板进程的内存滑窗，不是持久账单；重启后从零重新累积是已知口径。
3. NIM API 不上报缓存命中率，满载转移也不适用于账号间路由，因此对应卡片显示 `–` / “不适用”而非伪造曲线。

## 清单

- 当前修复：`scripts/nim_dashboard.py`、`tests/test_dashboard.py`、`tests/test_router.py`，**保持未提交**。
- 更新证据：本报告、`after-fix-*.png`、`live-api-stats.json`。
- 保持 untracked：`reports/router/hierarchical-dashboard-preview-*.png` 等过程稿。
- 未执行 git commit/push；运行中服务保持 active。
