# Playground 赛马机制长测报告（5W1H）

> 状态：**COMPLETE_WITH_ERRORS**  
> 范围：Playground 自动、未 pin 流式请求的模型级赛马机制  
> 证据日期：2026-12-06（UTC）  
> 完整数据：同目录 `analysis.json`、`REPORT.md`、`requests.jsonl`、`costs.jsonl`、`snapshots.jsonl`、`events.jsonl`、`checkpoint.json` 与 `SHA256SUMS`

## 摘要

本次完成全部 **272 个计划单元、1,256 个客户端请求**，没有缩减并发、赛道数或样本量。独立审查后，延迟统计修正为仅使用协议成功流；同一原始数据的配对 TTFT 与总耗时比值区间在 N=2–5 均低于 1。失败仍完整保留在可靠性与成本统计中。

结果**不是无错误验收**：38 个上游错误被保留在统计中。赛马会增加上游请求、token minting 和取消成本；稳定性阶段 832 个赛马客户端请求产生 3,055 次 attempts。共享生产 wrapper 和上游容量使结果只能作为观测性估计，不构成随机因果结论、专用容量测试或生产 SLA。

## 1. What——做了什么，得到什么结果

### 1.1 交付与验证对象

验证模型级 Router 对自动、未 pin 的 Playground 流式请求并行发起 N=2–5 条独立上游流，首个正文、reasoning 或 tool token 到达者获胜；客户端只接收获胜流，其余流取消。

Disabled 与 pinned 请求保持原单路行为。Router 负责赛马，wrapper 仍独立负责 token minting 与 egress。审查后默认 admission=`degraded`：健康节点不足 N 时降为可用赛道；长测启用显式 `strict`，保持原实验语义。

功能实现位于 PR [#42](https://github.com/vinvcn/freerouter/pull/42)。本次另交付可恢复采集器、离线统计、恢复/统计回归测试及完整长测证据。

### 1.2 核心结论

| 结论维度 | 实测结果 | 判定 |
|---|---|---|
| 样本完整性 | 72/72 收益单元、200/200 稳定性单元、1,256/1,256 请求 | 完整 |
| TTFT | N=2–5 的配对几何均值比值均低于 1，95% CI 均未跨 1 | 本轮观测支持改善 |
| 总耗时 | 成功流口径下，N=2–5 的区间均低于 1 | 本轮观测支持改善，仍有共享上游混杂 |
| 稳定性 | 1,024/1,040 成功，16 个 upstream-capacity 503 | 有容量失败 |
| 收益阶段可靠性 | 194/216 成功，21 个 upstream-capacity 503、1 个 upstream-timeout 504 | 有上游失败 |
| 资源成本 | 稳定性阶段 3,055 attempts、830 winners、2,078 cancellations、8 queue waits | 成本明确且不可忽略 |
| 最终验收 | 全部矩阵完成，但共 38 个上游错误 | **COMPLETE_WITH_ERRORS** |

### 1.3 配对收益

固定客户端并发 3，每个 block 执行 `disabled → N=2 → N=3 → N=4 → N=5 → disabled`，共 12 blocks。两个 disabled 基线按 block 合并后取中位数，不作为两个独立 bootstrap 样本。

比值为 `enabled / disabled`；小于 1 有利于赛马。TTFT 与总耗时仅统计协议成功流；失败不进入延迟中位数，但仍进入可靠性、错误和成本统计。

| N | TTFT 几何均值比值 | TTFT 95% CI | 有效 TTFT 对数 | 总耗时几何均值比值 | 总耗时 95% CI | 有效总耗时对数 |
|---:|---:|---:|---:|---:|---:|---:|
| 2 | 0.619 | [0.457, 0.833] | 11 | 0.762 | [0.614, 0.944] | 11 |
| 3 | 0.689 | [0.550, 0.855] | 11 | 0.717 | [0.621, 0.831] | 11 |
| 4 | 0.645 | [0.479, 0.918] | 12 | 0.736 | [0.597, 0.934] | 12 |
| 5 | 0.510 | [0.392, 0.644] | 12 | 0.661 | [0.550, 0.784] | 12 |

不同指标的可用配对数可以不同；缺失配对不填补虚构值。CI 为固定 seed 的 2,000 次 cluster bootstrap，仅反映已观测 block 的重采样波动。

### 1.4 高并发稳定性切片

下表只展示并发 10 的切片；全部 25 个 `(concurrency, lanes)` 组合见 `REPORT.md`。

| N | 成功/请求 | TTFT p50/p95（秒） | 总耗时 p50/p95（秒） | Attempts/请求 | 成功吞吐/s |
|---:|---:|---:|---:|---:|---:|
| 1 | 71/80 | 53.27 / 106.75 | 68.78 / 122.27 | 0.000 | 0.0738 |
| 2 | 78/80 | 35.61 / 82.12 | 52.16 / 114.54 | 2.338 | 0.0845 |
| 3 | 80/80 | 21.14 / 62.69 | 36.62 / 81.81 | 3.150 | 0.1138 |
| 4 | 80/80 | 21.13 / 54.94 | 38.31 / 75.70 | 4.163 | 0.1446 |
| 5 | 80/80 | 22.23 / 44.84 | 37.47 / 68.58 | 5.000 | 0.1444 |

这些单元按 lane-major 顺序执行。上游健康和节点状态随时间变化，不能把不同 N 的直接差异解释为因果收益。

## 2. Why——为什么做这项验证

### 2.1 要回答的问题

1. 首 token 赛马能否降低 TTFT，而不破坏 OpenAI SSE 流式语义？
2. 改善是否延伸到总耗时和不同并发下的尾延迟？
3. 赛马是否引入额外失败、排队、容量 failover 或资源浪费？
4. 中断后能否从持久化检查点恢复，同时避免半波污染、重复计数和配置漂移？
5. 结果是否足以支持生产推广？

### 2.2 为什么需要长测

单个成功请求只能证明某次调用成功，不能量化 TTFT 分布、尾延迟、并发可靠性、容量重试和资源成本。早期 N=2–5 的小样本结果也不能替代完整矩阵。

最终实验保留了失败样本和共享上游干扰记录，避免只挑成功请求得出偏差结论。由于本轮仍有 38 个上游错误，报告不支持“全面无错误验收”或直接生产推广的结论。

## 3. Who——谁参与，谁受影响

| 角色 | 责任或影响 |
|---|---|
| Router | 读取每次请求的不可变赛马配置，按 admission 预留实际赛道槽位，仲裁首 token，replay winner prefix，取消 losers 并释放槽位 |
| Wrapper 节点 | 继续执行单请求 token minting 与上游 egress，不在节点内部复制请求 |
| 客户端 | 只接收 winner 的 OpenAI SSE 流；失败响应、TTFT、usage 和 `[DONE]` 均被记录 |
| 生产服务 | `127.0.0.1:8011` 与持久化设置只读；共享 wrapper 和上游容量提供干扰背景 |
| 隔离 Router | 仅 `127.0.0.1:18011` 的赛马配置可修改；完成后 disabled 并停止 |
| 评审与运维人员 | 依据原始数据、错误分类、成本和限制决定是否复验或推广，而非仅看单个 TTFT 数字 |

本次未合并 PR、未部署生产、未修改生产赛马配置。

## 4. When——何时执行，过程如何

| 时间（UTC） | 事件 |
|---|---|
| 2026-12-06 12:46:46 | 长测启动，配置写入 `run-config.json` |
| 2026-12-06 14:02:17 | 72/72 配对收益单元完成 |
| 原监督进程中断时 | 已持久化 72 个收益单元和 17 个稳定性单元；exit=143 |
| 2026-12-06 14:51:39 | 从 durable checkpoint 恢复，保持原矩阵与配置 |
| 2026-12-06 18:49:48 | 最后一个稳定性单元提交，`benchmark_finished` 记录 272 completed cells，`stopped=false` |
| 完成后 | 确认 disabled、所有 isolated inflight=0、queued=0，停止 18011 |

收益阶段先于稳定性阶段。稳定性按 `disabled → N=2 → N=3 → N=4 → N=5` 的 lane-major 顺序，每个 lane 内按并发 `1 → 3 → 5 → 7 → 10`，每格 8 波。

恢复没有重放已提交单元，也没有把中断半波混入统计。历史 `resumed_cells` 字段曾被普通单元误标，不能作为真实恢复次数证据；恢复正确性由同 attempt 恢复、重复 cost 拒绝、半波过滤和导出完整性测试验证。

## 5. Where——在哪里验证，边界是什么

### 5.1 环境与固定请求

- 独立 worktree：`/home/pc/projects/intercept_nvidia_nim_web-race`。
- 功能分支：`feat/router-playground-race`。
- 隔离 Router：`127.0.0.1:18011`。
- 生产指标：`127.0.0.1:8011`，只读。
- 既有 wrapper：与生产共享，非专用容量。
- 模型：`playground/moonshotai/kimi-k3.1-pro`。
- 固定 prompt、`stream=true`、`stream_options.include_usage=true`、`max_tokens=300`、`temperature=0`、`seed=0`。
- 客户端超时 600 秒；指标每 5 秒采样一次。

### 5.2 安全边界

每波发射前要求生产 inflight ≤10 且 queued=0，否则等待；guard timeout=3,600 秒。实验没有为了赶进度而降低并发、赛道数或样本量。

### 5.3 解释边界

- 结果是非随机化、共享上游条件下的观测性估计。
- 不能把失败简单归因于赛马实现；原始 `error_body` 将 37 个 503 分类为 `upstream_capacity`，另 1 个 504 为 `upstream_timeout`。
- 也不能反过来声称赛马一定提高了可靠性；时序、上游健康和节点状态构成混杂因素。
- 生产容量、其他模型和不同 prompt 的表现需要另行验证。

## 6. How——如何实施、计量与复现

### 6.1 实验与统计方法

1. 收益实验固定并发 3，共 12 blocks、72 waves、216 requests。
2. 稳定性实验覆盖 25 个组合，每格 8 waves，共 200 waves、1,040 requests。
3. 原始请求、波次成本、周期 metrics 和事件分别写入 JSONL；cost 先于 checkpoint 持久化。
4. 只有 committed cell 进入分析；中断残留仅用于诊断。
5. TTFT 从增量 SSE 解析得到；role-only、usage、finish chunk 不算 token。
6. 仅协议成功流进入 TTFT/total；每格先取成功请求时间中位数，再计算 block 内 enabled/disabled 对数比值。
7. 吞吐按各 cell 的活动墙钟时长求和计算，排除波次间隔、安全门等待和恢复间隔。
8. 原始全局计数差分只归属到波次，不伪造单请求全局计数。

### 6.2 成本与可靠性

| 指标 | 收益阶段 | 稳定性阶段 |
|---|---:|---:|
| 客户端请求 | 216 | 1,040 |
| 成功请求 | 194 | 1,024 |
| 非 200 | 22 | 16 |
| Attempts | 571 | 3,055 |
| Winners | 132 | 830 |
| Cancelled losers | 332 | 2,078 |
| Queue waits | 0 | 8 |
| Winner usage 样本 | 194 | 1,024 |
| Winner completion tokens | 58,200 | 307,200 |
| Loser completion tokens | 不可观测 | 不可观测 |

Disabled 单元不使用赛马 attempts 计数，因此其 attempts=0 不表示没有普通单路上游请求。容量 failover 可能使 attempts 大于 `客户端请求数 × N`；节点级 `headers_errors_total` 单独保留，稳定性阶段合计 149。

Winner usage 可精确统计返回流；cancelled loser 的 token 无法单独观测，保持 null。取消不等于上游零 token 消耗，wrapper/production 聚合差分包含无关流量，不能与 winner usage 相加或当作精确 lane token 成本。

### 6.3 恢复与报告防线

最终采集器和统计脚本修复并测试了以下边界：

- 按 `(cell_id, attempt_id)` 恢复；候选歧义、配置不一致、重复/缺失/越界 sequence 明确拒绝。
- commit 与独立 export 均要求唯一 cost 和完整 `0..concurrency-1` 请求集，不只检查“至少一条请求”。
- 无请求记录的裸 cost 不得恢复为完成单元；重复 cost 明确拒绝。
- 半截 JSONL 尾部隔离保存，后续追加不再被污染。
- 导出仅包含 checkpoint 指定的 attempt，废弃尝试不进入失败分类。
- 分析与 checkpoint 代次不一致时显示 `STALE_ANALYSIS`，禁止最终判定。
- HTTP 200 之外还要求 `[DONE]`、有效 TTFT，且无 transport/SSE 错误，才计为成功。
- 完整 SSE event 的畸形 JSON 记入 `sse_errors`；TTFT/total 分布与配对比值仅使用协议成功流。
- SIGTERM 路径取消活动波次并尝试恢复 disabled；清理失败必须留证。

### 6.4 验证证据

- 修复后最终门禁：`./scripts/check.sh` **903 passed in 99.54s**，Ruff 与 systemd 校验通过；历史修复前全量结果为 **877 passed**。
- 独立审查后聚焦测试：`tests/test_playground_race.py` **39 passed**；`tests/test_race_benchmark.py tests/test_sse.py` **35 passed**，覆盖降级/严格 admission、成功响应 close 异常、精确恢复、完整 sequence、歧义拒绝、畸形 SSE 与成功流延迟过滤。
- 最终产物审计：272 个唯一 committed cells、1,256 请求、272 costs；无重复 cell cost、无不完整 HTTP 200、无未提交请求或 cost 混入。
- PR #42 CI：Ruff、pytest、systemd checks 全部通过。
- 证据提交：`4e98db8 test(router): add resumable race soak evidence`、`edead2d docs(router): add race soak evidence summary`。

### 6.5 复现命令

从独立 worktree 根目录执行；第一条命令会访问隔离服务，后两条仅处理离线数据。

```bash
python3 -m scripts.race_benchmark \
  --output reports/acceptance/playground-race-soak-20261206 \
  --benefit-concurrency 3 --benefit-blocks 12 --stability-reps 8 \
  --external-limit 10 --queue-limit 0 \
  --request-timeout 600 --guard-timeout 3600

python3 -m scripts.race_benchmark_report \
  reports/acceptance/playground-race-soak-20261206 \
  --bootstrap-samples 2000 --seed 20261206

python3 -m scripts.race_benchmark_render \
  reports/acceptance/playground-race-soak-20261206
```

同一输出目录只用于相同配置的断点续跑；改变实验配置必须使用新目录。

## 最终建议

修正后的成功流统计表明：本轮赛马降低了观测 TTFT 与总耗时。报告也量化了高并发尾延迟、吞吐及 attempts 成本，但不能证明专用容量下的可靠性或 SLA。

建议保留默认 disabled，由评审依据具体模型的延迟收益和上游成本选择 N。推广前应针对仍出现的 upstream-capacity/timeout 做独立复验，并持续监控 attempts、queue waits、all-failed races、节点错误和真实 token 成本。当前结论为：**矩阵完成、证据可复现，但不构成无错误验收或生产上线批准。**
