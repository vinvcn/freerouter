# Playground attempt ledger：Phase 1 实施与验证

- 日期：2026-12-04
- Worktree：`egress-concurrency-research`
- 行为边界：**只观测，不改变 semaphore、wrapper 重试、router failover、响应状态或现有业务 Metrics 语义。**
- 部署状态：未部署、未重启生产服务、未发真实 LLM 压测请求。

## 1. 为什么需要两套计数

一个用户请求不等于一次 NVIDIA 请求。wrapper 在流开始前的 capacity/token 错误路径上可多次 mint 并调用上游；router 的 capacity failover 又可能把 wrapper-level 请求转到另一个节点。

本阶段分别暴露：

- `attempts`：Playground wrapper 进程内的真实 NVIDIA 上游 attempt 与 wrapper-level 请求终态。
- `routing.playground_wrapper_dispatches_*`：router 向 wrapper 发起的 HTTP 操作数。**它不是 NVIDIA attempt 数。**
- `routing.playground_capacity_failovers_total`：实际选定另一个节点并继续 capacity failover 的次数。
- `routing.monitor_probe_dispatches_total`：实际创建的 wrapper monitor probe 流数，与业务 dispatch 分账。

NIM、OpenCode Go 和 router 本身不暴露 wrapper 的 `attempts` 区块。

## 2. `/metrics.attempts` 口径

### 2.1 Raw attempt

每次进入真实 `UpstreamClient.open_stream` 异步上下文后记录一次：

| outcome | 含义 |
|---|---|
| `accepted` | 收到上游 HTTP 200 响应头 |
| `http_error` | 收到非 200 HTTP 响应；保存状态码和安全错误类别，不保存 body |
| `transport` | 上游 transport/protocol/timeout 错误，无 HTTP 状态 |
| `cancelled` | 等待响应头期间本地取消，与 transport error 分开 |

`accepted_semantics = http_200_headers_not_stream_completion` 是显式契约：**200 响应头不是最终成功。**

### 2.2 Wrapper-level 请求终态

| outcome | 含义 |
|---|---|
| `completed` | 收到上游 `[DONE]` 后 SSE 正常耗尽，才计最终成功 |
| `failed` | 打开流失败、流中异常，或无 `[DONE]` 的提前 EOF |
| `cancelled` | 本地取消、客户端提前断开、未消费即关闭 |

为兼容既有上游/测试中的宽容 EOF 行为，缺少 `[DONE]` 不会额外改变返回给客户端的内容或抛出新的业务异常；它只会在账本中记为 `failed`，不得计入 goodput。

正常 StreamHandle 生命周期内终态只记一次，重复 close 不会重复计数；账本另保留有界的近期 terminal tombstones，极端迟到且 tombstone 已轮转的重复外部回调不承诺全局幂等。已开始消费时，看到上游 `[DONE]` 后发生并发 close 仍属于 wrapper-level completed；若尚未看到 `[DONE]` 就关闭，则记 cancelled，即使 iterator 之后不再推进也不会漏账。这里的 completed 是**上游流完成**，不证明客户端已经收到尾部；客户端 delivery 由 server 现有 Metrics/断开路径另行观察。probe 与 business 按 `raw_attempts_by_source` 分开；signed non-stream probe 也会传递分类，不会误记 business。

### 2.3 成本分母

`window.attempts_per_finished_request`：

```text
本窗口结束的 wrapper-level 请求的 attempt 总数 / 本窗口结束的请求数
```

`window.attempts_per_completed_request`：

```text
本窗口结束的 wrapper-level 请求的 attempt 总数 / 其中正常完成的请求数
```

第二项把同窗口失败请求的消耗也计入成功成本；它仍受窗口边界和 wrapper 进程边界限制，不是全局逻辑请求的精确归因。只有 `window.cost_window_complete=true` 时才给出这两个比率；发生关联溢出或事件容量截断时为 `null`，不把未知成本摊给其他请求。溢出请求不进入窗口完成队列，仅保留 raw 与 lifetime 终态计数；`correlation_overflow_excluded` 和截断标记用于阻止 shadow adviser 误信残缺窗口。溢出开始/结束时间按窗口清理，旧溢出不会永久污染之后的正常窗口。

### 2.4 Mint 与 backoff

- `mint_acquire_total`：调用 broker acquire 的次数。
- `mint_succeeded_total / mint_failed_total / mint_cancelled_total`：mint 结果分账。
- mint 失败不是 raw upstream attempt。
- `retry_backoff_total`：实际进入 capacity backoff 的次数，不改变原 full-jitter 行为。

### 2.5 有界与隐私

attempt、完成摘要和 active request map 均有界；窗口事件按时间清理，lifetime counter 不回退。长期 active stream 不会仅因超过指标窗口被当成 stale 删除。完成请求不保留 ID 队列，因此一个长期 active stream 不会卡住后续 ID 的清理。

异常多的并发活动请求超过关联 map 容量时，最老请求的逐请求成本关联被放弃，内存仍有严格上界；raw attempt 与终态计数继续保留，`correlation_overflow_requests_total`（lifetime）与 `correlation_overflow_active`（gauge）明确标记降级。受影响窗口的成本比率为 unknown，而不是错误结算另一个仍在途请求的成本。attempt/completion 事件容量截断也通过 `dropped_*_events_total` 和窗口 `truncated` 标记显式暴露。

不记录 prompt、token 值、API key、异常文本、响应 body 或响应 headers。公开 `/metrics` 只暴露聚合，不暴露逐 attempt 事件。

## 3. 修改文件

- `nim_openai/attempts.py`：有界账本、计数、窗口快照与终态成本。
- `nim_openai/backend.py`：mint、真实上游发送、HTTP/transport/cancel、SSE 终态插桩。
- `nim_openai/server.py`：non-stream probe 分类传递；可选的 `/metrics.attempts` 暴露。
- `nim_openai/router.py`：wrapper dispatch、capacity failover 和 monitor probe 的只观测计数。
- `tests/test_attempts.py`：账本窗口、成本、终态、有界和隐私契约。
- `tests/test_backend.py`：真实 backend 路径的 fake upstream 回放。
- `tests/test_server.py`：`/metrics` additive schema 与 signed non-stream probe 的真实 backend 测试。
- `tests/test_router.py`：dispatch/failover/probe 分账、metrics 外露与 transport 边界测试。

## 4. 已验证场景

离线 fake upstream 覆盖：

1. 两次 capacity 后成功：3 次真实调用、3 次 mint、2 次 backoff，fresh token 和原重试时序不变。
2. 三次 capacity 耗尽：3 次 HTTP 错误、无 accepted、失败终态，slot 释放。
3. token 400 重试：400/200 分账，无 capacity backoff，原重试边界不变。
4. transport error：只计一次 transport，不重试，异常类型保留。
5. business 与 streaming monitor probe：raw attempt source 分账，timings keys 不变。
6. signed non-stream monitor probe：走真实 `PlaygroundBackend.complete()`，probe 不进入业务 Metrics。
7. mint 失败：mint failure 计数，无 raw upstream attempt。
8. 等待响应头时取消：记 cancelled，不冒充 transport，slot 释放。
9. 慢 200 正常完成：accepted 与 completed 分别计数。
10. 200 后流中失败：raw accepted=1，但最终 completed=0、failed=1。
11. 未消费即关闭：记 cancelled，重复 close 不重复计数。
12. 窗口过期、事件容量、请求摘要有界与公开快照无敏感信息。
13. Router 全部既有 queue、probe、capacity failover 契约保持不变。
14. Router 自动 failover、双节点失败、pinned、普通 400、monitor probe、真正 streaming 同步创建失败和 `__aenter__` timeout 的计数边界。
15. 缺 `[DONE]` 的 EOF 不计完成；从未迭代的 handle close 与并发 close 的终态契约。
16. 一个长流后连续完成请求无 ID 队列泄漏；活动关联溢出保留 raw/lifetime 终态，但明确从窗口成本排除，且 1,000 个活动请求下内部结构仍有界。

验证命令：

```bash
./scripts/check.sh
```

最终结果（合入当时最新 `origin/main` 并完成双轴审核修复后）：**861 passed**；Ruff、shell 语法和 systemd 校验通过。账本/Router/Server/SSE 相关回归为 **207 passed**。

## 5. 尚未完成 / 不得误读

- 各 wrapper 的账本尚未由 router 主动采集并聚合成全局 raw attempt；当前 router dispatch 不能替代它。
- wrapper-local ID 不是跨 wrapper 的逻辑请求 ID；跨节点总 attempt 的精确关联仍需后续私有诊断关联或采集关联。
- 本阶段没有 shadow adviser、动态 lease、全局 retry budget 或任何生产流量控制。
- `attempts_per_completed_request` 是窗口指标，不是永久全局平均值；跨窗口和跨 wrapper 汇总需使用相同结束队列口径。
- 未做真实生产验收，也没有声称这些改动提高成功率或容量。

下一步建议：在只读采集层聚合各 wrapper 的 raw ledger，并建立 Router 逻辑请求与 wrapper dispatch 的有界私有关联；仍保持 observe-only，之后才进入 shadow adviser。
