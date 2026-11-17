# GLM NIM 分层看板 验收报告

- **日期**: 2026-11-17
- **验收范围**: NIM API 路由（`.env` API-key 账号池）+ 分层看板（全局 → 提供者 → 模型 → API 账号/区域节点）+ 看板美化
- **被验代码**: `main` `2a2dcf7` + 本次美化改动（`scripts/nim_dashboard.py`、`tests/test_dashboard.py`）
- **运行环境**: 本机 systemd user units — `nim-router`(:8011)、`nim-dashboard`(:8010)，均 active
- **方法**: ui-acceptance + verify-and-stop，只验证、不改产品代码（美化是用户点名的需求项，单独走代码提交）
- **结论**: **PASS**（5/5 判据通过，附 1 条上游行为说明与 1 条不阻断小瑕疵）

## 判据

| # | 判据 | 结果 | 证据 |
|---|------|------|------|
| 1 | 路由契约 | **PASS** | `api-verification.json` |
| 2 | 指标真实、密钥不泄漏、DeepSeek 不出现 | **PASS** | `live-page-source.html` / `live-api-stats.json` / `api-verification.json` |
| 3 | 看板层级与口径一致 | **PASS** | `after-beautify-*.png` / `live-page-source.html` |
| 4 | 交互可点击保持、零 JS 错误 | **PASS** | browser-use 现场记录（见下） |
| 5 | `scripts/check.sh` 全过 | **PASS** | ruff 全绿 + 88/88 tests（当日复跑 ≥3 次全绿，无 flake） |

### ① 路由契约（`api-verification.json`）

- `/v1/models` 恰好返回 `z-ai/glm-5.3-flash` + `z-ai/glm-5.3-flash@account-1..7`，无 DeepSeek。
- `glm_auto`：自动路由 200，`content=验收成功`，usage 115 tokens（其中 reasoning 95 — GLM 是推理模型，符合预期）。
- 最少占用优先：首轮后 `account-1` delta `requests+1, routes+1`，其余账号 0。
- 同会话粘连：第二次同会话请求 `account-1` delta `sticky+1`（`routes` 不再 +1）。
- 固定路由不转移：`@account-2` 请求 200 且仅 `account-2` delta `requests+1`，其它账号 0。
- 未知模型：404 `model_not_found`（`The model z-ai/not-a-real-model does not exist`）。
- `stream`：默认流式请求 200、31 个 SSE 事件正常返回 —— `api-verification.json` 里 `checks.stream=false` 仅因该请求未带 `stream_options.include_usage`，不构成缺陷（见「流式 usage 上游行为」）。

### ② 指标真实、密钥不泄漏、DeepSeek 不出现

- 看板数据源 `/api/stats` 顶层的 `providers`（nim/playground）与页面渲染口径一致；`health.nim` 显示 `configured=true, accounts=7, models=[z-ai/glm-5.3-flash], last_error=null`。
- **密钥不泄漏**：对 `live-page-source.html` 与 `live-api-stats.json` 全文扫描 `sk-…`、`nvapi-…`、`Bearer …`、`api_key=…` 模式，**零命中**。看板只展示计数/token/错误，不回显凭据。
- **DeepSeek 不出现**：models 列表无、请求 `deepseek-ai/deepseek-v4.1-flash` 返回 404 `model_not_found`（上游 2026-11-16 EOL 已移除，`NIM_MODELS` 是唯一加模型入口）。

### ③ 看板层级与口径一致

- 层级：页首聚合表（全局 / NIM API / Playground）→ NIM API 提供者卡 → 模型卡（GLM 5.3 Flash）→ 账号表 account-1..7，行点击展开六指标详情（TPS 1s/10s/60s、正在处理、60s 请求/错误、24h Tokens、24h 趋势、最近错误），与已确认样张口径一致。
- 美化后布局：聚合趋势 2 列 × 190px、模型/账号详情 3 列 × 140px；图表带 y 轴刻度 / x 轴时间 / 网格线 / hover 标题；无数据图表收紧为 64px 空态条。
- 详情行紧跟对应账号行（本次修复：原先统一追加在表尾）。

### ④ 交互与 JS（browser-use 现场记录）

- 页面加载与所有点击操作期间 `window error` 事件 **0 次**。
- 展开聚合：6 张 canvas，尺寸集合 `{635×190, 635×64}` —— 3 张有数据 190px、3 张空态 64px，`is-empty` 类生效。
- 模型/账号详情图：407×140。
- 原位更新不闪动：跨多个 1s tick，模型卡 `<strong>` 节点身份不变（`modelStrongSame=true`）、账号行 `<tr>` 节点身份不变（`accountRowSame=true`），仅文本与曲线原位刷新。
- 点击 account-1 行：`detail-nim_z-ai_glm-5_3-flash_account-1` 展开，表体行序 `["account-row","account-detail","account-row","account-row",…]` —— 详情紧随其账号行。
- 截图：`after-beautify-aggregate.png`（聚合展开）、`after-beautify-account-detail.png`（账号详情）、`after-beautify-mobile.png`（390px 移动端）。

### ⑤ check.sh

- `ruff check .` 全绿；`pytest tests/ -q` **88/88 passed**。当日累计复跑 ≥3 次全绿，无 flake。

## 流式 usage 上游行为（说明，非缺陷）

实测上游 NIM 端点：**仅在请求显式带 `stream_options.include_usage: true` 时才在流末尾回 usage 块**；未携带时流式请求全程无 usage（非流式请求总有 usage）。因此未带该选项的流式调用不会计入 token 统计 —— 这是上游行为，路由侧如实转发。

- 佐证：`stream-with-usage.json` —— 带 `include_usage` 的流式请求 200、38 事件、`has_done=true`、usage 113 tokens（reasoning 94），`account-1` 计数 +1，计费口径闭合。
- 建议（未实现，可作后续优化）：路由侧对未带该选项的流式请求自动注入并从最终流中剥离 usage 块，可让流式请求也进入 token 统计。

## 已知限制（记录，不阻断）

1. 看板 24h 分桶为内存态：`nim-dashboard` 重启后从零累积；24h 图需 ≥2 个小时点才显示，否则 64px 空态。
2. `nim-router` 重启后请求计数器由 diff clamp 到 0，24h 累计口径以进程生命周期为准。
3. 移动端 390px：账号表按设计走 overflow-x 横滚（可视列 账号/状态/正在处理/TPS 1s）；`自动 / 固定路由（@account-N）` 副文案在窄列折成 3 行，属横滚表内换行的小瑕疵，桌面端无此问题。

## 清单

- 本次入库：`scripts/nim_dashboard.py`（美化）、`tests/test_dashboard.py`（断言同步）、`reports/acceptance/glm-nim-hierarchical/`（本报告 + 证据）。
- 保持 untracked：`reports/router/hierarchical-dashboard-preview-*.png` 等样张过程稿（非验收证据）。
- 运行中服务：`nim-router`、`nim-dashboard` 保持 active（生产态）。
