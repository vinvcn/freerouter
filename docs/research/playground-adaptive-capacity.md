# Playground provider：动态调整与自适应容量控制调研

- **日期**：2026-12-04
- **Worktree**：`egress-concurrency-research`
- **范围**：Playground text provider；只读主仓、生产运行状态与本机实验数据。
- **结论等级**：本文是**一手机制 + 本地代码/实验证据 + 待验证设计**，不是上线方案验收，也没有测得生产最佳参数。本次未修改生产配置、未重启服务、未发真实 LLM 压测请求。

## 摘要

1. **不要把 raw 成功率当作唯一控制目标。** 应以每模型的最终有效 goodput 为效用，以 `raw upstream attempts / 最终成功数`、`attempts/s`、TTFT/排队 SLO 为成本约束。单纯追成功率会把并发压到 1、掩盖慢成功和重试成本；单纯追许可并发则会把 503 与重试放大。
2. **优先补全 raw-attempt 观测，再做受限闭环。** 当前 `/metrics` 主要是逻辑请求级计数，无法回答“一次最终 200 消耗了几次 NVIDIA 调用、几次 mint、多少等待”。Phase 1 应只记录和计算影子限额，不改变 admission。
3. **第一层控制应是 router 的统一 lease 与 retry/attempt budget，而非直接套 Vegas。** 原始 200/503、queue wait、TTFT 已足以实现谨慎 AIMD/成功率节流；Vegas/gradient 需要稳定、可比较的 no-load RTT，当前 TTFT 混合上游排队、prefill、页面 wake 和请求异质性，直接搬公式风险高。
4. **多 wrapper 是故障隔离与 token 供给，不是独立上游容量。** 多 profile/IP 对照未提高成功率；跨地域 DNS 也没发现第二地域入口。全局 503 同步时应减少跨节点重试，而不是把所有 wrapper 逐一打一遍。
5. **推荐“router 软协调 + wrapper 硬保护”的可选控制面。** router 对自动业务发 lease、统一计重试/failover/probe；wrapper 保持本地 semaphore 和独立工作能力。controller 缺席、状态过期或证据不足时回退当前配置，不建立新的单点硬依赖。

## 0. 证据标签与阅读约定

- **【一手】**：原论文、标准/官方文档或官方实现直接支持的事实。
- **【代码】**：当前仓库逐行核对的事实；行号以 2026-12-04 文件为准。
- **【观察】**：本机已有实验；只描述对应模型、出口和时间窗。
- **【提案】**：本文设计推断，尚未闭环验证。
- **【未知】**：现有客户端数据无法确定，或样本不足。

外部机制参考编号为 `[1]`–`[13]`，完整标题、机构、URL 与查阅日期见第 12 节。`C1`–`C21` 是 durable research archive 中的 claim 编号；该归档保留原文快照、精确 locator、适用范围和反证边界，但不随本文放入仓库。claim 后的 `sources/originals/…` 链接只在归档版 `report.md` 内解析，工作树版保留同一相对地址供对照；本文保留了原始路径和行号，而不把旧报告摘要当作替代证据。

## 1. 一手机制：能借什么，不能借什么

### 1.1 TCP Vegas 与 Netflix `VegasLimit`

**【一手】原论文。** Vegas 在未拥塞时取历史最小 RTT 为 `BaseRTT`：

```text
Expected = WindowSize / BaseRTT
Actual   = 本 RTT 样本内发送字节数 / sampleRTT
Diff     = Expected - Actual
```

`Diff < α` 时线性增窗，`Diff > β` 时线性减窗，中间不变，目标是在瓶颈保留少量而非大量排队。论文线性阶段使用 `α=1`、`β=3` 个 buffer，并用二者之间相差 2 个 buffer 的不变区抑制小幅变化造成的振荡。[C1]（[原论文 §3.2，pp. 6–9](https://www.cs.princeton.edu/courses/archive/fall06/cos561/papers/vegas.pdf)）

**【一手】Netflix 实现。** `VegasLimit` 把上述思想改写为（下式中的 `queue_use` 是源码 `queueSize` 的语义名）：

```text
queue_use = limit × (1 − RTTnoLoad / RTTactual)
```

- 输入：完成 RTT、采样时 `inflight`、`didDrop`、历史最小 `RTTnoLoad`。
- 方向：`didDrop` 降限；否则 `queue_use <= threshold` 快增；`< alpha` 增；`> beta` 降；中间保持。后续比较是否发生由下面的低流量保护先行决定。
- 低流量保护：`inflight * 2 < limit` 时不增长，避免应用本身没打满还向上漂移。
- 回退/边界：按完成更新次数与当前 limit 触发基线重探；新样本直接替换 `RTTnoLoad` 且本次不调 limit，不是定期降限探空载。调整最终夹在 `[1, maxLimit]`；默认 `smoothing=1`。[C2]（[官方源码快照，commit `78a74b9`](https://github.com/Netflix/concurrency-limits/blob/78a74b9878d38c4c048b0304ce12a162ab7b7222/README.md)，`VegasLimit.java` 的 `updateEstimatedLimit`、Builder 和 `_update`）

**【提案】适配判断。** 可以借“估计排队 + 滞回 + 低负载不增”的思想，但不能直接把生产 TTFT 当 `RTTactual`。本地 TTFT 包含不可拆分的 `网络 + 网关/后端排队 + prefill + 首个 delta 传输`，且长 reasoning 并不等于排队；冻结页 wake 也应单列。若未来做 Vegas 影子算法，只使用**同模型、相近 prompt/输出档、已唤醒且已 mint 的成功 pre-stream 样本**，并把基线置信度和 idle 状态作为输入。`α/β`、基线重置周期均为**未知**，不采用 TCP 数值作为生产默认。

### 1.2 Gradient / Gradient2 与 AIMD

**【一手】GradientLimit / Gradient2Limit。** 核心更新可改写为（变量名按语义统一）：

```text
gradient = clamp(rttTolerance × RTTnoLoad / sampleRTT, 0.5, 1.0)
newLimit = estimatedLimit × gradient + queueSize
```

发生 drop 时乘 `backoffRatio`；`inflight < estimatedLimit/2` 时不增长；降限有 smoothing，定期重置 no-load RTT 时会先降低 limit 再重探。[C3]（[官方源码快照，commit `78a74b9`](https://github.com/Netflix/concurrency-limits/blob/78a74b9878d38c4c048b0304ce12a162ab7b7222/README.md)，`GradientLimit.java`）

**【一手】Gradient2Limit（同属 C3）。** 用本次采样窗口的短期 RTT 与长期指数平均 RTT 代替历史最小值：

```text
gradient = clamp(tolerance × longRTT / shortRTT, 0.5, 1.0)
newLimit = gradient × currentLimit + queueSize
newLimit = smoothing × newLimit + (1−smoothing) × currentLimit
```

`longRTT/shortRTT > 2` 时将长期基线乘 `0.95`，帮助从长期高延迟恢复；同样 app-limited 不增长。另一个与 GradientLimit 不同的边界是：此版本 `_update` 不读取 `didDrop`，不要把前者的 drop backoff 套到 Gradient2。[C3]（[官方源码快照，commit `78a74b9`](https://github.com/Netflix/concurrency-limits/blob/78a74b9878d38c4c048b0304ce12a162ab7b7222/README.md)，`Gradient2Limit.java` 类注释及 `_update`）

**【一手】AIMDLimit。** `didDrop || rtt > timeout` 时 `limit=floor(limit×backoffRatio)`；否则仅当 `inflight*2>=limit` 才 `limit+=1`，最后夹在 min/max。库默认 `0.9`、5 秒和 `min=20` 是**库配置默认，不是本仓库推荐值**。[C4]（[官方源码快照，commit `78a74b9`](https://github.com/Netflix/concurrency-limits/blob/78a74b9878d38c4c048b0304ce12a162ab7b7222/README.md)，`AIMDLimit.java`）

**【提案】适配判断。**

- **AIMD 可在 Phase 2 早期做影子/受限实验**：客户端已有 pre-stream 200/503 和 in-flight，无需假设 no-load RTT。503 是否作为 drop 必须只限 `capacity marker` 正确的 pre-stream 错误，不能把 browser/CDP、400、已开始的流混入。
- **Gradient2 比 min-RTT Gradient 更适合异质 RPC 的设想值得影子比较**，但它仍需要可比较的短/长期 RTT。当前这个实现版本没有独立的 `didDrop` backoff，503 需另设保护层。现在样本稀疏、模型时间窗齐上齐下，可能把全局外生拥塞当作本地窗口反馈，形成错误收敛。
- 所有延迟控制器都要设置 `min/max/cooldown/hold-down` 和证据不足状态；不能让控制器在 idle 时自行降到 0 或升到 10。

### 1.3 CoDel：本地“等待多久”而非远端“有多少容量”

**【一手】RFC 8289 / Linux。** CoDel 跟踪本地队列中 packet sojourn time 的滑动最小值；只有持续超过 `TARGET` 达 `INTERVAL` 才进入 drop state。控制律为：

```text
next_drop_time = t + INTERVAL / sqrt(count)
```

持续超目标时逐渐提高丢弃频率，低于 target 即退出；间歇短 burst 不应被误判。[C5]（[RFC 8289，§§3.1–3.3、4–5.6](https://www.rfc-editor.org/rfc/rfc8289)；[Linux 官方实现](https://github.com/torvalds/linux/blob/007722b8211f7b34fdf21b1e6a9c32497633ea29/net/sched/sch_codel.c)）

**【一手】Linux 实现（同属 C5）。** `include/net/codel_impl.h` 默认 `target=5ms`、`interval=100ms`，`backlog<=MTU` 或空队列不丢；持续超时才允许 drop，并实现近期 control state 恢复。`net/sched/sch_codel.c` 的 enqueue 只负责打时间戳和总长度上限，实际 CoDel 在 dequeue 侧运行。[C5]（[RFC 8289](https://www.rfc-editor.org/rfc/rfc8289)；[Linux `sch_codel.c` 与 `codel_impl.h:54–268`，commit `007722b`](https://github.com/torvalds/linux/blob/007722b8211f7b34fdf21b1e6a9c32497633ea29/net/sched/sch_codel.c)）

**【提案】适配判断。** 可借鉴的不是“在 router 随机丢请求”，而是：

1. 用**本地排队实际等待**而不是 queue length 判断持续堆积；
2. 保留短时 burst 容忍区间；
3. 在真正 mint/发送前检查等待者是否已超 deadline 或 token 预算，避免做无效工作。

**不能把 CoDel 用于推测 NVIDIA 远端队列。** 我们看不到远端 sojourn time；5ms/100ms 也不能套到默认 300 秒的 router queue 或 60–120 秒的 token 年龄边界。长 reasoning/长流不在 admission queue 内，不能拿其总时长当 CoDel 输入。

### 1.4 成功率节流与 retry budget

**【一手】Google SRE。** client-side adaptive throttling 统计最近两分钟的应用 `requests` 和后端 `accepts`，当 `requests > K × accepts` 后以概率在本地拒绝。K 越小，越早本地拒绝、节流越激进；文中也指出零星客户端因可见性不足效果较差。重试部分给出每请求最多三次 attempt、每客户端约 10% retry ratio 的实例，并区别小局部过载与大面积过载：后者不应继续重试。[C6]（[Google SRE，Client-Side Throttling；Handling Overload Errors；Deciding to Retry](https://sre.google/sre-book/handling-overload/)）

**【一手】Amazon。** 多层重试会相乘，过载时重试会延长故障；推荐 capped exponential backoff、有限次数和 jitter，并可用 retry token bucket 限制重试。full jitter 分散同步峰值，但不会改变根本工作量，也不等于全局预算。[C7]（[Amazon Builders’ Library](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/)；[AWS Architecture Blog，Adding Backoff/Adding Jitter](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/)）

**【一手】gRPC A6。** retry throttling 每 server name 维护 `token_count`：相关失败减 1，成功加 `tokenRatio`，`token_count <= maxTokens/2` 后停止 retry/hedge；原始 RPC 仍可发。`maxAttempts` 包含原始请求，deadline 覆盖全链；收到 response headers 后进入 committed，不再普通重试。[C8]（[gRFC A6](https://github.com/grpc/proposal/blob/80f4562cb5f659ab4c7c4ba07e83d9d29b495009/A6-client-retries.md)；[官方 gRPC Retry 指南](https://grpc.io/docs/guides/retry/)）

**【提案】适配判断。** 本架构应分别设置：

- 每逻辑请求的**硬 attempt 上限**（当前最多 wrapper 3 次 + 第二节点再次进入 wrapper 的可能成本，见第 2 节）；
- 每模型滚动窗口的**额外 attempt 比率上限**；
- 全局容量事件下的**重试/跨节点 failover 抑制**；
- probe 的独立小预算和绝对速率上限。

Google 的 10%、两分钟、K 值和 gRPC 的 `maxTokens/tokenRatio` 都是候选先验，不是已验证生产默认。

### 1.5 Envoy 能做什么、为何不能直接解决本题

**【一手】** Envoy circuit breaking 可限制 cluster 的连接、pending、outstanding requests 和 active retries；worker 共享限额但跨 Envoy 实例不是全局协调。Outlier detection 可按 host 连续错误或成功率异常弹出，并区分 local/external error；retry router 有 retry budget、attempt 计数、总 route timeout 和 full-jitter backoff。[C9]（[Circuit breaking](https://www.envoyproxy.io/docs/envoy/latest/intro/arch_overview/upstream/circuit_breaking)；[Outlier detection](https://www.envoyproxy.io/docs/envoy/latest/intro/arch_overview/upstream/outlier)；[HTTP Router filter](https://www.envoyproxy.io/docs/envoy/latest/configuration/http/http_filters/router_filter)）

**【提案】适配判断。** 不建议为获得“自适应容量”而在本链路新增 Envoy：

- 它不会理解 hCaptcha 单次 token、TokenBroker 或浏览器冻结；
- 默认泛化 5xx/outlier ejection 容易把全局 capacity 当成 wrapper 节点坏，冲突于现有隔离契约；
- 它仍不能提供 NVIDIA 内部容量或跨所有 wrapper 的统一预算。

可以复用其概念：local/external error 分账、总 timeout 包含 retry、retry overflow 指标、有限 active retry；但 admission 和分类仍应留在现有 Python router/wrapper。

## 2. 本地代码事实与当前缺口

### 2.1 Wrapper：slot、mint、重试、timings

**【代码】**

- `PlaygroundBackend` 以 `max(1,cfg.max_concurrency)` 创建 semaphore；显式记录 `in_use/free/queued/waits`。slot 从 wake 后 acquire 一直持有到 stream handle 关闭，失败路径也释放；取消等待者有契约测试。[`nim_openai/backend.py:113–202, 227–305`；`tests/test_backend.py:157–278`]
- capacity 循环 `for attempt in range(4)`，但 `attempt==2` 即抛出，因此**通常最多三次上游 capacity attempt**。每次都调用 `broker.acquire()`；退避为 `random.uniform(0,(2,6,15)[attempt])`。首次 token invalid 还可额外换一次 token。[C10]（[`backend.py` 原始快照](sources/originals/1f5d589c50e5ed78d613-aa2665971bc5.py)，`250–299`；[`errors.py` 原始快照](sources/originals/a5be187ae6a610a3e730-b99ee5742988.py)，`98–117`）
- `UpstreamClient` 在收到非 200 时读取 body 并抛 `UpstreamHTTPError`，只有 200 才交出 stream；timeout/transport 另分类。[`upstream.py:73–97`]
- `timings` 目前记录 `wake_ms`、本地 `queue_ms`、**重试累计的** `captcha_ms`、成功时最后一次 `upstream_headers_ms`；失败 probe 可暂存在 `/metrics.probe_timings`。没有逐 attempt 状态、延迟、退避、原始状态码直方图。[`backend.py:227–305`；`server.py:239–303, 547–579`]
- 现有 `Metrics` 以逻辑请求 start/end、错误、tokens、active request/stream 和成功 TTFT 为主；失败没有 TTFT，不能用这些均值推 raw-attempt 延迟或原始成功率。[C14]（[`metrics.py` 原始快照](sources/originals/61200d60423243e01ebf-e021d5c5f56a.py)，`19–225`；[`server.py` 原始快照](sources/originals/cc43eb795d38c5eedcc9-903b098b8ed0.py)；[`router.py` 原始快照](sources/originals/16ab65ccb7610f120eec-4fea6ad65819.py)，probe/routing metrics）

**【代码】重试边界。** wrapper 将 `429/500/502/503/504/529` 视为 capacity；router/lifecycle 进一步要求 body marker（`upstream_capacity`、`Pool#acquire`、529 等），避免把任意本地 503 当上游过载。[C12]（[`upstream.py`](sources/originals/8ac5686b9dec34b78b4d-255cfe7416b6.py)；[`errors.py`](sources/originals/a5be187ae6a610a3e730-b99ee5742988.py)；[`failures.py`](sources/originals/8fe9f3915b64a26d7ffd-4491a67f0e01.py)；[`lifecycle.py`](sources/originals/4132b6b315ca7d84a690-35990d628566.py)，`690–753, 861–909`）

### 2.2 Router：发现、admission、FIFO、failover 与 probe

**【代码】**

- `/health` 每 5 秒缓存成功结果；`_capacity()` 读取 `queue.max_concurrency`，旧 wrapper 缺省为 2。[`router.py:811–865`]
- `_load = _inflight + _probe_inflight`。业务选 free node 时 probe 占容量但不参与业务负载排序；自动业务满时按模型进入 FIFO，释放后唤醒最老 waiter。[`router.py:848–906, 931–1151, 1789–1801`]
- probe/pinned 不在 router 等队列；满载时 probe 仍可能进入 wrapper 内队列。直接 wrapper client 和 pin 也走本地 semaphore，因此 router reservation **不是跨进程硬保证**。[`router.py:951–955, 1015–1037`；`README.md:789–820`]
- pre-stream capacity 自动路由最多跨节点 failover 一次，清除该 model 与已失败节点的 sticky affinity，第二次选择不排 FIFO；无空位返回原始错误。pinned 不 failover。[C11]（[`router.py` 原始快照](sources/originals/16ab65ccb7610f120eec-4fea6ad65819.py)，`1626–1722, 1803–1858`；[`test_router.py` 原始快照](sources/originals/64ceba61c0dfcf4751fc-158cf453f583.py)，`414–541, 2247–2391, 2857–2936`）
- 测试已覆盖一次 failover 上限、无队列 failover、probe 与 business 共享 slot、FIFO 释放、wrapper 上报容量。[C11]（[`router.py` 原始快照](sources/originals/16ab65ccb7610f120eec-4fea6ad65819.py)；[`test_router.py` 原始快照](sources/originals/64ceba61c0dfcf4751fc-158cf453f583.py)，`414–541, 2247–2391, 2857–2936`；[根 `README.md` 快照](sources/originals/4e86bec5cc766418bfe8-126e8ed90c84.md)，`789–820`；[`test_backend.py` 原始快照](sources/originals/0192182f2321f033a626-461838ebe624.py)，`157–278`）

**【代码】关键成本缺口。** 第一次 wrapper 内部三次 capacity attempt 都失败后，router 可把同一逻辑请求交给第二 wrapper，第二 wrapper 又可进行自己的 pre-stream 尝试。因此“wrapper 上限 3 + router failover 1”**不能解读为逻辑请求最多 3 次 NVIDIA 调用**。目前没有跨 wrapper 传递的 attempt ledger/remaining budget，也无法从业务 metrics 得到确切最坏成本；设计时必须显式决定，而不是默认各层预算相加。

### 2.3 Mint、冻结页与生命周期隔离

**【代码】** `TokenBroker.acquire()` 用每实例 `asyncio.Lock` 串行执行 `hcaptcha.execute`，每 attempt 都 mint。新模型页由 `ph_chrome.py` 在独立 browser context 创建，并等待 hcaptcha object/widget。[C13]（[`tokens.py` 原始快照](sources/originals/0d1a25d125abc9aade71-a9d1db7f63c0.py)，`40–147`；[`ph_chrome.py` 原始快照](sources/originals/ce7301a22b7c08aea2c5-78f6b998e0cc.py)，`287–364`；[`idle.py` 原始快照](sources/originals/827d5a4956de37110e4c-ab39fa138158.py)，`174–198`）

**【代码】** idle freezer 在 `open_stream` 开头 wake，mint 前 `begin_request()`，以 `inflight` 跟踪请求；不能用“页面 frozen”直接推断上游空闲。[C13]（[`tokens.py` 原始快照](sources/originals/0d1a25d125abc9aade71-a9d1db7f63c0.py)；[`ph_chrome.py` 原始快照](sources/originals/ce7301a22b7c08aea2c5-78f6b998e0cc.py)；[`idle.py` 原始快照](sources/originals/827d5a4956de37110e4c-ab39fa138158.py)，`174–198`）

**【代码】** lifecycle 遇到 capacity 保留 tab、按短延迟重试、不增加 repair attempt，也不因 ready node 的 capacity 连续失败而降级；browser/tab/CDP 故障走独立分类。[C12]（[`upstream.py`](sources/originals/8ac5686b9dec34b78b4d-255cfe7416b6.py)；[`errors.py`](sources/originals/a5be187ae6a610a3e730-b99ee5742988.py)；[`failures.py`](sources/originals/8fe9f3915b64a26d7ffd-4491a67f0e01.py)；[`lifecycle.py`](sources/originals/4132b6b315ca7d84a690-35990d628566.py)，`690–753, 776–853, 861–909`）

这条隔离应保留：容量控制器只能调整 admission/budget，不应借 capacity 信号重启 Chrome 或摘节点。

## 3. 本机实验观察

### 3.1 并发与时间窗

**【观察】** 2026-12-03 两轮 162 次完整路径主测试出现 93 次 503 和 1 次 token 400。随机交叉复测中，N=4 可在不同轮次 0/4 与 4/4，N=1 也仅 2/4；N=2 点估计较高，但合并 N=2 vs N=10 的两比例检验未达显著，且 Wilson 区间重叠。[C15]（[`REPORT.md` 原始快照](sources/originals/0c346b11071c5a13ae5b-cc5eb904965c.md)，`114–186`；[`retest.jsonl` 原始记录](sources/originals/1cb0b242d314de9d92a6-9606268e1d8d.jsonl)，仅取 `mode=full` 的 68 次上游请求；同文件 `mode=retest` 的 16 次 mint-only 记录不混入）

因此：

- 不宣称 2 是全局最优，也不宣称 10 能线性扩容；
- 可以确认“本地许可并发”与“上游可用容量”不是同一变量；
- 控制器必须把时间窗和样本置信度作为一等状态，而不是将短期 503 全归因于自己的上一次调参。

### 3.2 多 profile/IP 与两类 503

**【观察】** `matrix.jsonl` 的 120 次无重试原始请求：

| 方案 | 200 / 总数 | 结论边界 |
|---|---:|---|
| `single10` | 12/40 | 单 profile 基准 |
| `sameip_split` | 8/40 | 多 profile 未提高成功率 |
| `dualip_split` | 8/40 | 多 IP 未提高成功率 |

每方案 40 个样本且轮次波动大，只能写“未证明独立队列存在”，不能证明其绝对不存在。[C16]（[`matrix.jsonl` 原始记录](sources/originals/c85cf4258b5f7a28e332-912d112f4f4c.jsonl)；[瓶颈报告 `README.md` 原始快照](sources/originals/dde095209e4e9115bda0-470c1befd43e.md)，`252–288`；[从原始 JSONL 派生的计数](sources/originals/39f2a9e791090e3dfe89-60aa9dd612ff.txt)）

92 个 503 中，48 个 `<2s`、40 个在 15–17 秒；快速样本的原始行可见约 1.2 秒聚簇，如 `matrix.jsonl:61–63, 116–118`。[C16]（[`matrix.jsonl` 原始记录](sources/originals/c85cf4258b5f7a28e332-912d112f4f4c.jsonl)；[瓶颈报告 `README.md` 原始快照](sources/originals/dde095209e4e9115bda0-470c1befd43e.md)；[派生计数](sources/originals/39f2a9e791090e3dfe89-60aa9dd612ff.txt)） 更早 T5/T8 的 56 个 503 中 43 个在 15–17 秒，15–17 秒组中位数约 16.114 秒。[`REPORT.md:217–234`；`README.md:290–313`]

**【未知】** 两种延迟可能代表不同容量路径/超时器，但客户端不能证明具体内部阶段。控制上可把它们作为**拒绝成本特征**：快拒绝与等待 16 秒后拒绝不应以相同“占用成本”记账；但 Phase 1 不应先发明两个猜测性的超时器名称。

### 3.3 TTL、后端耗时与 DNS

**【观察】** `ttl.jsonl:1–6` 每个年龄只有一个样本：0/5/15 秒为 503，30/60 秒为 200，120 秒为 `400 Token is invalid`。因此只支持该窗口中过期边界位于 60–120 秒、fresh token 也会 503；不能拟合固定 TTL。[C17]（[`ttl.jsonl` 原始记录](sources/originals/92c1b5d5c7d198173170-57eba88f6e3f.jsonl)；[瓶颈报告 `README.md` 原始快照](sources/originals/dde095209e4e9115bda0-470c1befd43e.md)，`240–250`）

**【观察】** 成功响应有 `x-envoy-upstream-service-time`，可辅助确认后端占用，但没有 `server_queue_ms` 或 `prefill_ms`，不能严格分解。[`README.md:315–356`；`matrix.jsonl:1`]

**【观察】** geo-lab 的多地域 DoH 成功结果分别返回同一组 BuildAPI/NVCF/Integrate IP；日本一次 Cloudflare 查询失败，但 Google 与其他地域一致。结论是**客户端未发现可选择的第二地域端点**，不是“NVIDIA 全球只有一机房”。[C18]（[`dns_results.json` 原始记录](sources/originals/d0a32275169984eb1d56-5c749b0ef6b8.json)，`1–511`；[瓶颈报告 `README.md` 原始快照](sources/originals/dde095209e4e9115bda0-470c1befd43e.md)，`358–405`）

## 4. 设计问题 1：控制目标、有效吞吐与成本

### 4.1 推荐目标函数

**【提案】** 以每模型为主控制域，以所有 Playground 模型的共享压力为上层安全约束。[C19]（这是设计提案，尚未通过 replay、shadow 或实时 A/B 验证。证据基础：[router 原始快照](sources/originals/16ab65ccb7610f120eec-4fea6ad65819.py)、[backend 原始快照](sources/originals/1f5d589c50e5ed78d613-aa2665971bc5.py)、[Google SRE](https://sre.google/sre-book/handling-overload/)、[并发实验 `REPORT.md` 原始记录](sources/originals/0c346b11071c5a13ae5b-cc5eb904965c.md)）

```text
最终有效 goodput G(T) = 在窗口 T 内满足正确性与完整性条件的逻辑请求数 / T
raw attempt 成功率 Praw = 原始 pre-stream 200 数 / 实际发往 NVIDIA 的 attempt 数
每成功上游成本 Creq = 实际发往 NVIDIA 的 attempt 数 / 最终有效请求数
重试放大倍数 A = 实际 attempt 数 / 有至少一次上游发送的逻辑请求数
```

“有效”至少要求 HTTP 200、完整 `[DONE]`/合法结束、usage 合法且未被取消；产品若只追求首 token，可另报 `accepted stream rate`，但不能与完整 goodput 混为一谈。不同 prompt/output 的推理成本不同，故另按 token 报告：

```text
有效输出 token goodput = 有效请求 completion_tokens / T
单位输出 token attempt 成本 = attempts / completion_tokens
```

**控制目标不是最大化某一个比值，而是带约束的优化：**

1. 首要：最终有效 goodput 不显著下降；
2. 约束：`Creq`、raw attempt rate、成功 TTFT P50/P95、queue wait 和取消率不越界；
3. 保护：全局 capacity 事件时减少无收益 attempt，而不是继续追最终成功率；
4. 不把“controller 主动少发”伪记成上游健康改善。

Google SRE 对 QPS 作为统一容量单位的警告也适用于此：不同请求成本不同。[5，The Pitfalls of “Queries per Second”]

本地并发瓶颈报告也建议区分 raw 成功率与最终成功率、记录每成功 attempt 成本和全局 business/probe/retry 在途；这是本机实验作者的设计启示，不是已验证控制器。[C21]（[瓶颈报告 `README.md` 原始快照](sources/originals/dde095209e4e9115bda0-470c1befd43e.md)，`407–428`）

### 4.2 需要的新指标

**【提案】** 每条 attempt 采用不含 prompt/token 值的结构化事件，至少含：

| 维度 | 字段 |
|---|---|
| 关联 | `request_id`（随机）、`attempt_seq`、`parent_request_id`、`model`、`wrapper`、`probe/business/pinned` |
| 来源 | `initial | wrapper_retry | router_failover | client_retry | monitor_probe` |
| 阶段 | `router_queue_ms`、`wake_ms`、`local_queue_ms`、`mint_wait_ms`、`mint_execute_ms`、`backoff_ms`、`upstream_ms` |
| 结果 | `upstream_status`、`failure_category`、`headers_200`、`first_delta`、`completed`、`cancelled_stage` |
| 预算 | `attempt_budget_remaining`、`retry_budget_remaining`、`lease_limit_shadow/actual`、`decision_reason` |
| 上游响应 | `x-envoy-upstream-service-time`（如存在）、成功 TTFT、generation TPS、usage tokens |

新增聚合：`raw_attempts_total/status`、`raw_success_rate`、`attempts_per_logical_request`、`attempts_per_success`、`router_failovers_total/suppressed`、`retry_suppressed_total`、`probe_attempts_total`、`capacity_node_sync_ratio`、`capacity_reject_latency_bucket`、`controller_confidence/sample_coverage`、`stale_or_frozen_state`。Prometheus/JSON 的具体命名可在实现阶段定，但 numerator/denominator 必须先固定。

现有 business/probe 分账和 slot 共享语义应保留，不要为了控制把 probe 重新计入业务 TPS。

## 5. 设计问题 2：闭环信号与低流量误判

### 5.1 三类故障的可观测区分

**【提案】** 不使用单一 503 率做全局判定，采用分域信号：

| 故障域 | 支持信号 | 反证/限制 | 动作 |
|---|---|---|---|
| 局部 Chrome/mint | CDP error、widget missing、mint timeout、captcha challenge、wake 异常、单节点 mint P95 独立上升 | 没有真正上游 attempt；不能计入 raw 503 | 交 lifecycle 局部修复，不降全局上游 lease |
| 单节点出口/网络 | 单节点 connect/TLS/timeout/reset 异常；其他节点同窗正常；health miss | 跨地域共享入口，不能把普通 503 当地域空闲度 | 暂时降低该节点 admission，保留探测与恢复；不摘全局容量 |
| 共享上游 capacity | 多独立节点在相近绝对时间窗出现带 marker 的 pre-stream 503/500/529；成功 TTFT/后端 time 同窗升高 | 节点请求数过少、同一 client 重试集中、请求模型不同会伪相关 | 降低额外 attempt/failover/probe，谨慎收缩 lease，保留原始业务通路 |

定义同步率时使用**发生 capacity 的有效节点数 / 同窗有足够原始 attempt 的节点数**，不是简单除以 10。每节点要有最小样本和新鲜度；不足就标 `unknown`，不填 0 或 1。

### 5.2 信号组合，而非阈值魔法

- `Praw`：直接描述已发原始 attempt 的接受情况，但受时间窗和重试选择偏差影响，不能替代最终 goodput；按 absolute time、model、原始/重试分层。
- `capacity_node_sync_ratio`：帮助区分共享事件，但不能证明 NVIDIA 内部全局状态。
- 503 latency 分箱：用于成本和保护，不单独判断“严重度”；快拒绝未必更轻，16 秒拒绝也未必更接近恢复。
- 成功 TTFT / `x-envoy-upstream-service-time`：辅助判断排队，只限成功样本，必须同时显示成功率，避免幸存者偏差。
- retry budget exhaustion、failover success yield：衡量“额外 attempt 是否仍带来最终成功”；若 failover 基本无收益，应先减 failover 而非继续加节点。
- mint 指标：只描述本地供给；mint 健康不等于上游健康。

### 5.3 低流量与健康状态机

**【提案】** 控制器输出带保护态的四态状态机，而非布尔健康：

```text
unknown（样本不足/状态过期）→ probing（小预算探索）→ controlling（证据充分）
                         ↘ protected（共享 capacity 事件）↗
```

- 窗口采用“最小时间 + 最小有效 attempt + 最少独立节点覆盖”，低流量时自然停留在 `unknown`。
- `unknown` 不自动增容；保持最近安全值或静态回退值。
- probe 只能提供有限探索证据，不能用高频 probe 人为制造“健康”。
- 每次控制决策记录 `evidence_window` 和 `sample_count`，让监控能区分“没有失败”与“没有样本”。

## 6. 设计问题 3：算法选型

| 算法 | 本架构可用输入 | 调整方向与恢复 | 主要风险 | 建议 |
|---|---|---|---|---|
| 谨慎 AIMD | raw 200/capacity、router lease in-flight | 稳定且打满时小步加；有效 capacity 事件乘性减；冷却/连续良好窗口后恢复 | 外生时间窗导致误降；逐请求加减振荡；floor 后长期卡 1 | **Phase 2 影子优先候选**；按窗口而非每请求更新，min/max 限制 |
| Vegas / `VegasLimit` | 同类成功 pre-stream RTT、no-load 基线、inflight | 估 queue_use，小则增、大则减，中间保持；定期重探基线 | 基线被长 reasoning/prefill/上游共享排队污染；idle 后基线陈旧 | Phase 1 只算影子；没有可靠基线前不闭环 |
| Gradient / Gradient2 | 短/长期同类 RTT、inflight | RTT 相对基线升高则缩，恢复时梯度回升；有 smoothing | 长/短窗可能同时跟踪外生变化，方向不稳定；低样本敏感 | 可与 Vegas 做离线对照，**不是首选直接上线** |
| CoDel 启发 | router/wrapper 本地实际 queue wait | 持续等待超预算才 shed/取消；恢复后退出 | 把远端 TTFT 错当本地 sojourn；破坏 FIFO/长任务 | 仅用于本地 queue 超时与过期工作清理，不做远端容量判定 |
| attempt-rate token bucket | 每 attempt 时间戳、business/probe/source | 速率超上限则延迟或拒绝额外 attempt；按时间 refill | 固定速率可能过保守/过激；QPS 不反映成本差异 | **必需安全层**；将原始与额外 attempt 分账，可慢速自适应上限 |
| 成功率/adaptive throttling | requests、accepts、节点覆盖、retry yield | accepts 相对 requests 下降时本地减额外流量；恢复需持续接受样本 | 低流量不可见；只追比例会牺牲吞吐；分子分母选错 | 用于 retry/failover/probe 抑制，不单独决定业务 lease |
| 纯 outlier/circuit breaker | 节点错误分类 | 节点异常弹出，时间后恢复 | 把共享 capacity 当节点坏，全部摘除 | 只用于 browser/network 等节点故障；capacity 禁止走此路径 |

**【提案】** 最小组合不是四选一并发调参，而是分层：**固定/慢变 lease + 硬 attempt 上限 + retry token budget + capacity 时退避/抑制；AIMD 仅作为一个可替换的 lease adviser**。这能降低多控制器同时调节产生的耦合振荡。

## 7. 设计问题 4：wrapper 与 router 如何分层

### 7.1 推荐所有权

```text
可选 controller / adviser（可停止）
  - 汇总 raw attempt、时间窗、节点同步率
  - 输出带 generation/TTL 的 model lease 与 retry/probe budget
            │ 软建议；不是存活依赖
            ▼
router（自动业务唯一协调点）
  - lease + 节点选择 + FIFO + 跨节点 failover
  - 每逻辑请求 remaining attempt/retry budget
  - controller 过期/缺席 → 静态回退配置
            ▼
wrapper（最后硬保护，独立可工作）
  - 本地 semaphore ≤ 配置硬上限
  - pre-stream retry、fresh token、local timing
  - direct/pinned 客户端仍受本地限制
```

**【提案】**

- 不让 wrapper 和 router 各自跑一套独立 AIMD/Vegas，否则二者会根据不同 RTT/负载反向调参。
- 动态 lease 应是 `min(wrapper 配置硬上限, router 当前软上限)` 的协调结果；wrapper 不能自行超过配置。
- router 进程内的 lease/budget 足够覆盖当前自动业务，但不是跨多个 router 或 direct client 的全局强一致锁。若未来存在多 router，需独立协调存储或静态分片；当前不应假装已有强全局保证。
- 现有“自动业务优先在 router 排队、pin/direct 在 wrapper 排队”保持不变；新 controller 只调整许可与预算，不重写 FIFO。

以上分层属于 C19 的设计提案，尚未闭环验证；其代码/实验证据见第 4.1 节绑定原文。多 router 和 direct client 的强全局约束仍未知，见第 13 节 C20。

### 7.2 Fail-safe

controller lease 带 `generation`、`issued_at`、`expires_at`、`min/max`；router 只接受新鲜且单调的 generation。controller 不可用、时钟异常、事件 schema 不兼容或指标长期缺样本时：

1. 停止动态变化；
2. 回退到当前已评审的静态 `max_concurrency` 与 retry 配置；
3. 保留 wrapper 本地 semaphore、错误分类和现有 failover；
4. 记录 `controller_fallback_total/reason`，而非静默失败；
5. 不触发 Chrome/节点修复。

静态回退是否精确等于 2、现有重试次数和一次 failover，需要在实施评审时固定；本报告不把它改称“最佳值”。

## 8. 设计问题 5：统一计费与防重试风暴

### 8.1 一本账，不重复计数也不漏算

**【提案】** 每个逻辑请求创建 ledger，并跨 router→wrapper 传递经本地 HMAC 认证、不暴露于普通客户端的私有 header（复用现有私有 probe header 的信任边界）：

```text
request_id
attempt_seq / previous_attempts
remaining_total_attempts
remaining_retry_attempts
remaining_failovers
deadline（绝对时间）
source = business | monitor_probe
```

wrapper 每真正进入 `UpstreamClient.open_stream` 前消费一格；router failover 前也检查同一 ledger。返回 response header/私有 diagnostics 中携带已消耗次数，供 router 汇总。这些内部字段不转发给外部调用方，也不接受外部传入的预算。direct client 没有 ledger 时采用本地保守默认，并标 `untracked_external_client`，不能伪造全局账本。

**计费规则：**

- 原始业务发送：计 1 个 total attempt，不计 retry；
- wrapper 每次 capacity retry：total +1、retry +1、mint +1；
- router failover 后第二 wrapper 的任何发送：继续同一 total，**不能重置 wrapper 的 3 次机会**；
- monitor probe：计独立 probe budget，同时计全局原始 attempt rate 和共享 slot；
- 客户端自身重试：若客户端不传链路上下文，只能作为新逻辑请求观测；至少按 client/session 聚合计速率，不能声称端到端完全去重。

### 8.2 预算维度

- **每模型**：lease、raw attempt rate、retry ratio 的主维度，因为不同模型后端容量不同。
- **每出口/wrapper**：用于局部故障和 mint 供给，不根据 raw 503 排名选择“空闲地域”。
- **全局 Playground**：设置最后安全天花板，防止多个模型同时形成共享压力；但不能据此证明 NVIDIA 内部只有一个池。
- **probe**：独立、较小且可完全禁用的预算；拥塞时先停 probe，不为测量加重故障。恢复 probe 仍受速率上限，不绕过全局容量事件保护。

初始形态建议优先限制**额外 attempt**（wrapper retry + failover + 可选 probe），让原始业务在静态 lease 内仍可前进；如果原始 attempt rate 本身也失控，再启用全局速率天花板。不要同时让多个控制器独立修改同一 budget。

## 9. 设计问题 6：低流量、冻结页、长流与取消

### 9.1 Warmup 与 idle

**【提案】**

- 把 `wake_ms`、页面 frozen 时长、距上次成功/请求的 idle 时长写入样本；idle 后首批默认标 `warmup`，不用于降低 lease。
- warmup 只恢复页面/hCaptcha 与测量基线，**不默认发送额外 NVIDIA warmup**；若确需上游探索，必须占 probe budget。
- 基线设置 TTL；超过后进入 `unknown`，而不是把历史最快 TTFT 永当 no-load RTT。
- idle 期间 lease 不自动增长。恢复后沿用静态/最近安全 lease，等足够新样本再逐步探索。

### 9.2 长 reasoning、长流与取消

- admission lease 管“请求持有 slot 的在途”，不是只算 pre-stream；不能因为 pre-stream 成功就提前释放。
- delay-based 控制只用定义清晰的 pre-stream/TTFT 阶段，不用整个 generation time；长 decode 不直接等同上游排队。
- deadline 至少分：`router_queue_deadline`、`pre_stream_deadline`、`read_gap_timeout`、`overall_client_deadline`。现有 300 秒 read timeout 是 read gap 而非总生成截止，不能混淆。[`DESIGN.md:217–224`]
- 取消请求必须释放 router/wrapper slot，并尽快停止后续 retry/backoff/mint；已发出的上游 attempt 已计入成本，不能从账本抹去。
- 队列中已超 client deadline、取消或 token 保守年龄上限的任务，在 mint/上游发送前丢弃；参考 CoDel“别为已无价值工作继续排队”的思想，而不是机械照搬 drop probability。
- token 年龄使用保守安全边界并标未知。现有六个点不足以制定精确 60/90/120 秒硬 TTL；Phase 1 先记录年龄与结果，再验证阈值。

## 10. 设计问题 7：分阶段落地

以下均为**提案中的最小变更顺序**，本次没有实施。

### Phase 1：只观测 + 影子模式（先做）

**修改范围**

- `nim_openai/backend.py`：逐 attempt 记录真实发送、状态、mint/backoff/upstream timing；保持现有重试行为不变。
- `nim_openai/upstream.py` / `errors.py` / `failures.py`：传递原始 status/category 和可用的 Envoy header，不改变重试边界。
- `nim_openai/router.py`：关联 wrapper retry/failover/probe 的 ledger；只计算 shadow lease/budget，不参与 admission。
- `nim_openai/metrics.py` / `server.py`：暴露 raw-attempt 聚合、样本数、时间窗、fallback/shadow decision。
- 可新增独立 `nim_openai/capacity.py` 承载纯函数信号/影子算法，避免把控制公式散入 router；第一阶段不需新服务。
- `tests/test_backend.py`、`tests/test_router.py`、`tests/test_metrics.py`：补事件契约与兼容测试。

**测试/验收**

1. 三次 wrapper attempt + 一次 failover 的每个真实发送只计一次，且不会重置 total；
2. probe 不占业务计数但占 raw-attempt、共享 slot 与 probe budget；
3. 取消等待/backoff/stream 后无 slot/ledger 泄漏；
4. 无样本、单节点样本、多节点同步 capacity、局部 mint/CDP 故障的状态分类；
5. shadow 开关不改变任何路由、顺序、重试、状态码和现有 metrics 语义；
6. 现有 `./scripts/check.sh` 全绿；用 fake upstream 回放快 503、16 秒 503、200 慢 TTFT、token 400、timeout，不发真实请求。

**回退条件**：事件记录导致明显锁竞争/内存增长、现有 metrics 漂移、路由行为变化或敏感信息泄露；关闭 instrumentation/影子开关即回退。原始事件必须有界，且不记录 token、prompt、API key。

### Phase 2：受限闭环（影子证据通过后）

**修改范围**

- `router.py`：只对自动业务启用一个 lease adviser 和统一 retry budget；pinned/direct 保持现有本地语义。
- `backend.py`：接受 router 下发的剩余 attempt budget，禁止第二 wrapper 重置预算；没有 header 时保持回退行为。
- `capacity.py`：实现窗口化 AIMD 或成功率 retry throttle 之一，**一次只启用一个动态控制器**；固定 attempt-rate 安全上限独立存在。
- `server.py/metrics.py`：暴露每次控制方向、理由、样本、上限、回退与抑制计数。
- 配置/测试文件：显式 feature flag，默认 shadow/off。

**测试/验收**

- fake clock + fake upstream 的多窗口闭环，验证不会在低流量增长、不会因单个 503 立即降底、不会在 capacity 时跨所有节点重试；
- 第二 wrapper 尊重同一总预算；retry budget 空时 fail fast 并保留原始错误；
- controller 删除/过期/乱序 generation/异常值时回退静态配置；
- probe 拥塞先停，恢复有冷却；
- 影子期预注册的判据：最终 goodput 不劣于静态基线超过允许误差，`attempts/success`、raw attempt rate、TTFT/queue 和取消率无不可接受回归。

**回退条件**：振荡、持续卡 min、最终 goodput 下降、raw 放大上升、queue/取消率恶化或任何 capacity→节点修复耦合。关闭 flag 后必须无需 wrapper 重启即可回到现有 router/wrapper 行为（具体动态 reload 能力在实施时验证）。

### Phase 3：更完整控制（仅在 Phase 2 证明收益后）

**可选范围**

- 在同类请求分层后比较 Vegas/Gradient2 影子 adviser；
- 每模型 lease + 全局 attempt-rate ceiling + probe 独立调度；
- 对 direct client 提供同样的可选 budget 协议；
- 只有确需多个 router 时才设计共享 lease store/静态分片，不提前引入分布式控制面。

**验收**：跨日、多负载档、长/短请求、idle-freezer 与取消混合 replay；随后才由人决定是否做经批准的实时小流量 A/B。任何论文参数仍需本地证据。

## 11. 设计问题 8：初始参数范围与验证方法

以下是**待验证起点，不是推荐生产最佳值**。

| 参数 | 待验证初始区间/方式 | 当前证据与禁止误读 |
|---|---|---|
| 单 wrapper lease | shadow 比较 `{1,2,3,4}`；闭环先以当前 2 为中心、小步 ±1，硬上限不变 | N=2 点估计较好但不显著；N=1 也失败；不能直接升 10 |
| AIMD 增步 | 每个充分证据窗口 `+1 lease`；降因子候选 `{0.5,0.75}`，设置 cooldown | Netflix 的 0.9 是库默认，不必照搬；候选需 replay |
| 控制窗口 | 以“覆盖至少若干独立节点 + 最小原始 attempt”为准；时间候选 30–120 秒做 shadow 比较 | 原始 503 有时需约 16 秒，窗口不能短到混淆在途；Google 两分钟仅是参考 |
| 最小样本 | 每决策窗原始 attempt 数、独立节点数都设门限；具体数值未知 | 现有小样本不足以给统一 n；先测置信区间和振荡率 |
| retry ratio | 影子比较 5%–20% 的额外 attempt / 原始业务 attempt | Google 10% 是参考，不是本服务测量结果 |
| probe 速率 | 拥塞时 0；正常时不高于当前周期且设硬 ceiling | 当前 probe 每模型 300 秒；不能为控制器额外制造压力 |
| backoff | 保留现有 full jitter 作基线，再 A/B 退避上限与全局事件时更长冷却 | 16 秒拒绝使频繁重试成本高；不能把 jitter 当限额 |
| token 年龄 | 先观测，保守拒绝“临近已见 60–120 秒边界”的待发任务；具体 cutoff 未知 | 每年龄一个样本，不能宣称固定 TTL |
| TTFT 基线 | 同模型/同类 payload、wake 与 pre-stream 分离；idle TTL 后 unknown | 真实 no-load RTT 未知，长 reasoning 与上游排队不可直接拆开 |

### 验证方法

1. **离线 replay**：保留 absolute timestamp，把 raw 200/503、延迟、mint、TTFT 输入候选控制器；比较其决策与静态基线的 counterfactual，但不假装重放能证明当时若少发就一定成功。
2. **多窗口 shadow**：新代码只输出“本会如何调”，实际流量不变；看方向稳定性、样本覆盖、预算命中、与下一次真实结果的滞后关系。
3. **离线故障注入**：fake upstream 精确控制快/慢 503、局部 mint、单出口 connect、长流和取消，验证状态机及 fail-safe。
4. **经批准的实时 A/B**：以后若需要，采用随机交叉、同窗静态/动态 arms，限制 attempt 总量，预注册 goodput/cost/TTFT/queue/取消判据；不在全局 503 风暴中做扩量实验。
5. **统计口径**：按 burst/时间窗聚类，不按独立二项样本夸大置信度；报告 Wilson/聚类不确定性与原始样本数，不只看点估计。

## 12. 参考链接

以下均于 **2026-12-04** 实际打开并核对关键章节；代码类以文中 commit 为准。

1. **TCP Vegas: End to End Congestion Avoidance on a Global Internet** — Lawrence S. Brakmo、Larry L. Peterson，1994。§3.2。
   <https://www.cs.princeton.edu/courses/archive/fall06/cos561/papers/vegas.pdf>
2. **Netflix/concurrency-limits（官方 GitHub）** — Netflix。`README.md`、`GradientLimit.java`、`Gradient2Limit.java`、`VegasLimit.java`、`AIMDLimit.java`，commit `78a74b9878d38c4c048b0304ce12a162ab7b7222`。
   <https://github.com/Netflix/concurrency-limits/tree/78a74b9878d38c4c048b0304ce12a162ab7b7222>
3. **RFC 8289: Controlled Delay Active Queue Management** — Kathleen Nichols、Van Jacobson；Andrew McGregor、Janardhan Iyengar 编，IETF，2018-01。§§3–5；Experimental，不是 Internet Standards Track。
   <https://www.rfc-editor.org/rfc/rfc8289>
4. **Linux CoDel qdisc 与通用实现** — Linux kernel / Kathleen Nichols、Van Jacobson、Dave Taht、Eric Dumazet 等，commit `007722b8211f7b34fdf21b1e6a9c32497633ea29`。
   <https://github.com/torvalds/linux/blob/007722b8211f7b34fdf21b1e6a9c32497633ea29/net/sched/sch_codel.c>
   <https://github.com/torvalds/linux/blob/007722b8211f7b34fdf21b1e6a9c32497633ea29/include/net/codel_impl.h>
5. **Site Reliability Engineering, Chapter 21: Handling Overload** — Alejandro Forero Cuervo / Google，2017。Client-Side Throttling、Deciding to Retry。
   <https://sre.google/sre-book/handling-overload/>
6. **Site Reliability Engineering, Chapter 22: Addressing Cascading Failures** — Mike Ulrich / Google，2017。Queue Management、Retries、Latency and Deadlines、Slow Startup。
   <https://sre.google/sre-book/addressing-cascading-failures/>
7. **Timeouts, retries, and backoff with jitter** — Marc Brooker / Amazon Builders’ Library，2019-12-05。
   <https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/>
8. **Exponential Backoff and Jitter** — Marc Brooker / AWS Architecture Blog，2015-03-04（页面含 2023 更新说明）。
   <https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/>
9. **gRFC A6: gRPC Retry Design** — Noah Eisen、Eric Gribkoff / gRPC，implemented；文档标注 2024-08-23 更新。
   <https://github.com/grpc/proposal/blob/80f4562cb5f659ab4c7c4ba07e83d9d29b495009/A6-client-retries.md>
10. **Retry（官方 gRPC 指南）** — gRPC Authors，页面标注 2025-11-26 修改。
    <https://grpc.io/docs/guides/retry/>
11. **Circuit breaking** — Envoy Project Authors。
    <https://www.envoyproxy.io/docs/envoy/latest/intro/arch_overview/upstream/circuit_breaking>
12. **Outlier detection** — Envoy Project Authors。
    <https://www.envoyproxy.io/docs/envoy/latest/intro/arch_overview/upstream/outlier>
13. **HTTP Router filter** — Envoy Project Authors。retry/backoff/attempt count/stats 章节。
    <https://www.envoyproxy.io/docs/envoy/latest/configuration/http/http_filters/router_filter>

本报告未将博客转述、搜索摘要或第三方 Vegas/CoDel 评价作为承重证据。

## 13. 未解决问题清单

以下未知汇总为 C20。这些记录只能暴露未知，不能确定 NVIDIA 内部机制或生产最佳参数；来源链接见紧随其后的 claim 绑定。[并发实验 `REPORT.md`](sources/originals/0c346b11071c5a13ae5b-cc5eb904965c.md)、[瓶颈报告 `README.md`](sources/originals/dde095209e4e9115bda0-470c1befd43e.md) 和 [`ttl.jsonl`](sources/originals/92c1b5d5c7d198173170-57eba88f6e3f.jsonl)。这些记录只能暴露未知，不能确定 NVIDIA 内部机制或生产最佳参数。

[C20]（[并发实验 `REPORT.md`](sources/originals/0c346b11071c5a13ae5b-cc5eb904965c.md)、[瓶颈报告 `README.md`](sources/originals/dde095209e4e9115bda0-470c1befd43e.md)、[`ttl.jsonl`](sources/originals/92c1b5d5c7d198173170-57eba88f6e3f.jsonl)）：

1. NVIDIA 内部 503 的准确产生阶段、两类延迟是否对应两个固定超时器、队列/副本/配额均不可见。
2. 原始 503 对我们自己的 offer load 的因果弹性未知；离线 replay 不能证明“少发后原本会成功”。
3. 稳定的 no-load TTFT、不同 prompt/output 的可比 RTT 分层、Vegas/Gradient 基线重置周期未知。
4. 最适 lease、窗口、最小样本、retry ratio、全局 attempt ceiling、恢复冷却均待 shadow/A-B 验证。
5. 第二 wrapper 的预算继承会改变现有最大尝试成本，需在 Phase 2 单独评审其最终成功率/延迟影响。
6. direct client、多 router 和调用方自身重试不能由当前单进程账本完全统一，需显式保留这一观测边界。
7. token TTL、长 reasoning/长流的容量占用与取消后上游是否立即停止工作均不能从现有小样本确定。

**最终建议**：先实现完整、可关联的 attempt ledger 和 shadow 控制，不先改生产并发；在证据表明 retry/failover 的边际收益为正之前，容量事件下优先抑制额外 attempt，而不是增加 wrapper、出口或重试层数。
