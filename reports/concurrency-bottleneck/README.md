# 单出口 Chrome 并发瓶颈与上游调度实验记录

- 实验日期：2026-12-03 至 2026-12-04（UTC+08）
- 工作区：独立 worktree `egress-concurrency-research`
- 实验运行目录：`~/.local/share/nim-openai-lab/concurrency-lab`
- 目标模型：`playground/moonshotai/kimi-k3.1-pro`
- 实验性质：隔离 lab 的真实上游探测，**未修改生产代码、配置或服务**
- 早期两轮的详细报告：[`REPORT.md`](REPORT.md)、[`REPORT.html`](REPORT.html)
- 原始数据：[`raw/`](raw/)；地域 DNS 原始结果：[`raw/dns_results.json`](raw/dns_results.json)

## 1. 要回答的问题

初始问题是：当前生产 wrapper 默认单实例 2 路，能否提高到 10 路，瓶颈首先出现在 token mint、Chrome、本地连接池，还是 NVIDIA 上游？

随后进一步检验四个具体猜想：

1. 10 个 token 串行铸造，前面的 token 是否在齐射前已经过期？
2. 大量 503 集中在约 16 秒，是否是上游固定容量等待超时？
3. 上游是否为每个 Chrome profile 或出口 IP 建立独立调度队列？
4. 不同国家/地域是否进入不同数据中心，能否利用时差选择空闲端点？

## 2. 总结论

**单 Chrome 的 token 串行锁只造成秒级等待，不是本轮主要瓶颈；主要失败和延迟来自 NVIDIA 上游共享容量。**

具体结论：

- token 有效期在 60–120 秒之间，10 路 mint 齐射不会让前面的 token 过期。
- 上游确实存在约 16 秒的容量等待拒绝模式，但也存在约 1.2 秒的快速拒绝，不能概括为“所有请求固定等 16 秒”。
- 两 profile 同 IP、两 profile 不同 IP，都没有比单 profile 获得更高成功率，未证明存在 per-profile 或 per-IP 独立队列。
- 16 个地域解析三个 NVIDIA 域名均得到相同的美国 IP，未验证多地域端点，因此不能用“换国家、利用时差”选择空闲数据中心。
- 对生产而言，多节点的主要价值是 token 供给和故障域隔离，不是线性增加上游容量。

## 3. 生产请求路径与实验口径

### 3.1 浏览器与 httpx 的关系

生产路径为：

```text
Chrome Playground 页面
  → invisible hCaptcha widget
  → Python 通过 CDP 调用 hcaptcha.execute()
  → 取得新鲜、单次使用的 token
  → Python httpx 直接请求 BuildAPI
  → BuildAPI 转发到 NVCF invocation 后端
  → SSE 返回模型输出
```

浏览器不发送 LLM prompt，也不接收模型流。它是 token factory，不是模型流量代理。

Chrome 启动使用 `--proxy-server=$NIM_PH_PROXY`；wrapper 启动使用 `--proxy "$NIM_PH_PROXY"`，httpx 在显式代理下设置 `trust_env=False`。因此生产同一实例的浏览器和上游请求设计为共享同一出口监听器。例如 HK01 当前 env 为 `NIM_PH_PROXY=http://127.0.0.1:17901`。

证据：

- `scripts/ph_chrome.py:230-252`
- `nim_openai/backend.py:410-426`
- `nim_openai/upstream.py:25-47`
- `systemd/nim-playground@.service:13`

### 3.2 实验为何绕过生产 wrapper/router

为观察单次原始上游尝试，实验脚本直接复用生产同类 `TokenBroker`、`CDPClient` 和 `UpstreamClient`，但：

- 不走生产 wrapper 的 semaphore；
- 不做 pre-stream 自动重试；
- 不做跨节点 failover；
- 每个请求独立记录成功或失败。

因此本文成功率是**原始 attempt 成功率**，不是生产重试后的最终成功率，也不是严格单位时间吞吐。

## 4. 隔离环境

| 项目 | 配置 |
|---|---|
| Lab 根目录 | `~/.local/share/nim-openai-lab/concurrency-lab` |
| Display | 独立 Xvfb `:98` |
| 主 Chrome A | CDP `127.0.0.1:22048`，独立 profile |
| 主代理 | `127.0.0.1:22045` |
| Profile B | CDP `22049`，独立 profile，与 A 共用主代理 |
| Profile C | CDP `22050`，独立 profile，使用第二代理 `22055` |
| 地域实验 listener | 独立 mihomo，端口 `22200–22215` |
| 生产隔离 | 生产仅只读 `/metrics`；未重启、未注册 lab wrapper、未改生产 Clash |

### 4.1 主要出口

| 实验角色 | 节点 | 出口 IP |
|---|---|---|
| A/B 共用出口 | `🇸🇬 Singapore丨01` | `188.253.121.25` |
| C 独立出口 | `🇸🇬 Singapore丨02` | `188.253.121.26` |

所有出口均通过对应本地代理请求 `https://api.ipify.org` 实测，不仅依据节点名称推断。

## 5. T2b/T4：mint 层独立测量

### 5.1 同一 TokenBroker 的并发 mint

N 个任务同时调用同一个 `TokenBroker.acquire()`，但不发送 LLM 请求。锁使实际铸造串行执行。

| N | 样本 | 成功 | 平均 mint_ms | 最大 mint_ms | 相邻排位斜率 |
|---:|---:|---:|---:|---:|---:|
| 1 | 5 | 5/5 | 428 | 512 | — |
| 2 | 6 | 6/6 | 616 | 919 | 431 ms/index |
| 4 | 12 | 12/12 | 959 | 1,594 | 375 ms/index |
| 6 | 18 | 18/18 | 1,270 | 2,239 | 351 ms/index |
| 8 | 24 | 24/24 | 1,618 | 2,960 | 340 ms/index |
| 10 | 30 | 30/30 | 2,066 | 3,835 | 368 ms/index |

95/95 次 mint 成功。单 token 基础铸速约 0.35–0.40 秒；10 路最后一路平均约 3.7 秒，最大 3.835 秒。

### 5.2 单 broker 与多独立页面

- 单 broker 串行 20 次：20/20 成功，平均 354 ms。
- 单 broker 并发 10 次：前四次在 0.366–1.382 秒完成；第五次遇到一次 30 秒 CDP `Runtime.evaluate` 超时，刷新 widget 后全部成功，长尾 31.8–33.4 秒。
- 独立 browser context/page 并行 mint：N=1/2/4/6 全部成功；N=8 为 5/8；N=10 为 6/10。

多页面计时包含页面创建和加载，不能与已预热页面的 `mint_ms` 直接比较。它只说明：少量独立页面可并行 mint，但 N≥8 时初始化自身不稳定。

原始数据：`raw/mint_only.jsonl`、`raw/mint_serial.jsonl`、`raw/mint_concurrent.jsonl`、`raw/mint_parallel_*.json`。

## 6. T5：首轮阶梯并发

每个 burst 先通过同一个 TokenBroker 串行取得 N 个 token，再用 `asyncio.gather` 同时发出 N 个上游请求。固定 `Reply exactly OK.`、90 prompt tokens、`max_tokens=64`、`reasoning_effort=low`、SSE。

首轮按 2→4→6→8→10 顺序执行，每档 2–3 轮，轮间等待 15 秒。

| N | 成功/总数 | 成功率 | 主要失败 |
|---:|---:|---:|---|
| 2 | 4/6 | 66.7% | 2 × 503 |
| 4 | 1/12 | 8.3% | 11 × 503 |
| 6 | 7/12 | 58.3% | 5 × 503 |
| 8 | 6/16 | 37.5% | 10 × 503 |
| 10 | 11/20 | 55.0% | 9 × 503 |

所有 mint 均成功。N=4 三轮分别为 0/4、1/4、0/4，N=6 第二轮为 6/6 成功，说明成功率不是 N 的单调函数。

成功请求仍有明显上游排队，例如 N=6 一轮 TTFT 达 16.7–53.7 秒。因此“成功”不等于“低延迟”。

原始数据：`raw/burst_n{2,4,6,8,10}.jsonl`。

## 7. T8：独立 httpx clients 对照

T5 使用共享 `UpstreamClient`。T8 保持 mint 和齐射方式相同，但每个上游请求使用独立 `UpstreamClient`/httpx client。

| N | T5 共享 client | T8 独立 clients |
|---:|---:|---:|
| 4 | 1/12（8.3%） | 5/12（41.7%） |
| 8 | 6/16（37.5%） | 4/16（25.0%） |

T8 共 28 次请求仍有 19 次 503。两种客户端拓扑都出现同类失败，且无一方向一致改善，因此不能把共享连接池视为 503 主因。

原始数据：`raw/upstream_n4.jsonl`、`raw/upstream_n8.jsonl`。

## 8. T10：随机交叉复测

为消除固定顺序带来的时间窗口偏差，复测 N=1/2/4/10，共四轮，每轮用 seed=42 随机排列档位，burst 间隔 20 秒：

```text
round 0: 4 → 2 → 10 → 1
round 1: 10 → 4 → 1 → 2
round 2: 2 → 10 → 4 → 1
round 3: 2 → 4 → 1 → 10
```

| N | 成功/总数 | 成功率 | Wilson 95% 区间 |
|---:|---:|---:|---|
| 1 | 2/4 | 50.0% | 15.0%–85.0% |
| 2 | 6/8 | 75.0% | 40.9%–92.9% |
| 4 | 7/16 | 43.8% | 23.1%–66.8% |
| 10 | 15/40 | 37.5% | 24.2%–53.0% |

错误：37 次 503、1 次 `400 Token is invalid`，无 429/529。

### 8.1 首轮与复测对比

| N | 首轮 | 复测 |
|---:|---:|---:|
| 1 | 100%（canary 单次） | 50.0% |
| 2 | 66.7% | 75.0% |
| 4 | 8.3% | 43.8% |
| 10 | 55.0% | 37.5% |

首轮 N=4 的 8.3% 在复测回到 43.8%，而 N=1 也降至 50%。这削弱了“档间差异完全由并发数决定”的解释，支持上游容量随时间波动是主要混杂因素。

### 8.2 burst 内位置

N=10 按请求在 burst 内的位置统计成功率：

```text
idx 0  1  2  3  4  5  6  7  8  9
 % 50 25 75  0 25 25 50 25 50 50
```

不是稳定的“前几路成功、后几路失败”。本次窗口内更像每一路独立面对上游容量调度。

### 8.3 统计限制

两轮合并：

- N=2：10/14 = 71.4%，Wilson 95% 为 45.4%–88.3%；
- N=4：8/28 = 28.6%，15.3%–47.1%；
- N=10：26/60 = 43.3%，31.6%–55.9%。

N=2 与 N=10 两比例检验 z=1.89，未达到 |z|>1.96 的 p<0.05 阈值，且区间重叠。2 路是当前证据下较稳妥的保守起点，不是已证明的长期最优值。

原始数据：`raw/retest.jsonl`。

## 9. T13：生产同期对照

读取生产 10 个 Playground wrapper 的 `/metrics`。所有节点保持生产默认 2 路，累计错误率如下：

| 节点 | 地域 | 请求总数 | 错误总数 | 错误率 |
|---|---|---:|---:|---:|
| ph01 | Philippines | 3,667 | 668 | 18.2% |
| vietnam01 | Vietnam | 2,052 | 435 | 21.2% |
| malaysia01 | Malaysia | 4,024 | 689 | 17.1% |
| thailand01 | Thailand | 3,373 | 594 | 17.6% |
| hk01 | Hong Kong | 356 | 80 | 22.5% |
| hk02 | Hong Kong | 481 | 97 | 20.2% |
| hk03 | Hong Kong | 471 | 112 | 23.8% |
| hk04 | Hong Kong | 481 | 96 | 20.0% |
| hk05 | Hong Kong | 436 | 122 | 28.0% |
| jp01 | Japan | 222 | 42 | 18.9% |

各节点 `last_error` 与 lab 中的上游 503 一致。Router 将相关失败分类为 capacity，且当时 `queue_timeouts_total=0`、`queued_now=0`。

这些计数是进程启动以来累计值，不是严格同窗样本，但 10 个跨六地域节点一致出现同类上游错误，说明 lab 的高失败率不是单纯由实验并发配置造成。

## 10. T14：token TTL 实验

每次只 mint 一个 token，等待指定时间后发送一次请求，不重试。

| 等待时间 | 结果 |
|---:|---|
| 0 s | 503，total 16.385 s |
| 5 s | 503，total 16.065 s |
| 15 s | 503，total 8.993 s |
| 30 s | 200，TTFT 12.606 s |
| 60 s | 200，TTFT 23.465 s |
| 120 s | `400 Token is invalid`，total 0.938 s |

判定：

- token 过期确实存在，但本次边界在 60–120 秒之间；
- 10 路 mint 最后一路约 3.7 秒，不可能因为排队而在齐射前过期；
- 新鲜 token 同样会收到 503，旧 token 也可能成功，所以 503 不能用 token 年龄解释。

该实验每个年龄只有一次样本，只用于验证“3.7 秒是否过期”这一具体猜想，不用于精确拟合 TTL 分布。

原始数据：`raw/ttl.jsonl`。

## 11. T16：per-profile/per-IP 调度矩阵

### 11.1 三种方案

| 方案 | 配置 | 总并发 | 检验目的 |
|---|---|---:|---|
| `single10` | A 单独 mint 10、发 10 | 10 | 单 profile 基准 |
| `sameip_split` | A+B 各 mint 5、发 5，共用 Singapore 01 | 10 | 若 per-profile 队列存在，应优于 single10 |
| `dualip_split` | A+C 各 mint 5、发 5，分别 Singapore 01/02 | 10 | 若 per-IP 队列存在，应优于 single10/sameip |

三种方案共四轮，每轮随机排列方案，方案间隔 25 秒。每个请求使用独立 httpx client，无重试、无 failover。总计 120 次请求。

### 11.2 结果

| 方案 | 成功/总数 | 成功率 | 成功 TTFT 中位 |
|---|---:|---:|---:|
| single10 | 12/40 | 30.0% | 15.646 s |
| sameip_split | 8/40 | 20.0% | 17.222 s |
| dualip_split | 8/40 | 20.0% | 17.695 s |

逐轮：

| 方案 | round 0 | round 1 | round 2 | round 3 |
|---|---:|---:|---:|---:|
| single10 | 5/10 | 7/10 | 0/10 | 0/10 |
| sameip_split | 3/10 | 3/10 | 0/10 | 2/10 |
| dualip_split | 2/10 | 4/10 | 2/10 | 0/10 |

判定：

- 增加 profile 没提高成功率，未支持 per-profile 独立队列；
- 增加出口 IP 也没提高成功率，未支持 per-IP 独立队列；
- round 间差异大于方案间差异，时间相关的共享容量仍是主导因素。

需要注意：每种方案只有 40 个样本，且成功率低、时间波动大。本实验是**未证明独立队列存在**，不是从 NVIDIA 内部实现上证明其绝对不存在。

原始数据：`raw/matrix.jsonl`。

## 12. 503 的延迟模式

首轮 T5/T8 共 56 个 503：

| 延迟 | 数量 |
|---|---:|
| <5 s | 6 |
| 5–15 s | 6 |
| 15–17 s | 43 |
| ≥17 s | 1 |

T16 matrix 的 92 个失败：

| 延迟 | 数量 |
|---|---:|
| <2 s | 48 |
| 2–5 s | 1 |
| 5–15 s | 1 |
| 15–17 s | 40 |
| >17 s | 2 |

约 16 秒模式在共享和独立 httpx client 中都复现，且客户端 read timeout 为 300 秒，因此更像服务端容量等待/获取超时，而不是客户端主动掐断。

但 matrix 也有大量约 1.2 秒快速拒绝，故不能解释为“队列里所有请求都固定等待 16 秒”。

## 13. TTFT、TPS 与后端耗时可观测性

### 13.1 客户端可以测到

| 阶段 | 口径 |
|---|---|
| mint | TokenBroker acquire 开始到 token 返回，包含同锁等待 |
| headers | 上游发送开始到收到响应头 |
| first_any | 上游发送开始到首个 content/reasoning delta |
| generation | `total_ms - first_any_ms` |
| decode TPS | `completion_tokens × 1000 / generation_ms` |

T16 成功样本：

| 方案 | envoy 后端耗时中位 | decode TPS 中位 |
|---|---:|---:|
| single10 | 14.627 s | 35.5 |
| sameip_split | 16.284 s | 52.7 |
| dualip_split | 16.679 s | 29.6 |

样本量小，TPS 不能用于方案排名，只证明可以按请求采集。

### 13.2 `x-envoy-upstream-service-time` 的意义

历史 `capture/limits/burst_results.json` 中：

- 快请求首 token 约 0.98–1.23 秒，envoy 为 261–515 ms；
- 慢请求首 token 约 21.2–21.9 秒，envoy 为 20.5–21.1 秒。

envoy 与首 token 慢组几乎一致，说明主要时间消耗在 NVIDIA 后端，而非浏览器或普通网络传输。

T16 已保存成功响应的 headers 和每个 SSE chunk 的到达时间，可进一步做后端耗时和 chunk 间隔分析。其中 `set-cookie`（AWSALB 负载均衡 cookie）在归档前已脱敏为匿名指纹，仅保留用于判断请求是否落到同一后端的可能线索，不保存凭证本体。

### 13.3 客户端无法严格拆开的部分

上游当前未返回可直接使用的 `server_queue_ms`、`prefill_ms`、`decode_ms`。因此：

```text
客户端 TTFT = 网络 + 网关/后端排队 + prefill + 首个 delta 传输
```

envoy 头有助于确认总后端占用，但不能继续严格区分其中的 queue 与 prefill。成功 SSE 的 `usage` 提供 prompt/completion/cached/reasoning token 数，不提供逐阶段耗时。

## 14. T19/T20：16 个地域的 DNS 与端点验证

### 14.1 方法

从生产 Clash YAML 只读提取 16 个地域各一个节点，在 lab 中为每个地域创建独立 mihomo listener。通过各代理分别请求 Cloudflare DoH 和 Google DoH，避免把本机 DNS 结果误认为远端地域结果。

测试域名：

- `buildapi.ngc.nvidia.com`
- 实际 NVCF invocation 主机 `b79234a1-64e1-479e-87e7-1c8e3af74262.invocation.api.nvcf.nvidia.com`
- `integrate.api.nvidia.com`

### 14.2 出口与解析结果

| 地域 | 出口 IP | BuildAPI A 记录 | NVCF A 记录 | Integrate A 记录 |
|---|---|---|---|---|
| Canada | 38.180.127.20 | 34.209.168.230, 54.213.221.29 | 52.223.3.77, 76.223.62.115 | 75.2.113.119, 99.83.136.103 |
| France | 185.87.150.122 | 同上 | 同上 | 同上 |
| Germany | 45.77.55.181 | 同上 | 同上 | 同上 |
| Great Britain | 5.61.62.56 | 同上 | 同上 | 同上 |
| Hong Kong | 188.253.115.13 | 同上 | 同上 | 同上 |
| Japan | 185.220.239.50 | 同上 | 同上 | 同上 |
| Malaysia | 163.61.102.163 | 同上 | 同上 | 同上 |
| Netherlands | 38.180.120.23 | 同上 | 同上 | 同上 |
| Philippines | 61.245.11.7 | 同上 | 同上 | 同上 |
| Singapore | 188.253.121.25 | 同上 | 同上 | 同上 |
| South Korea | 15.165.50.182 | 同上 | 同上 | 同上 |
| Taiwan | 185.220.236.2 | 同上 | 同上 | 同上 |
| Thailand | 103.40.119.250 | 同上 | 同上 | 同上 |
| Turkey | 38.180.104.65 | 同上 | 同上 | 同上 |
| United States | 5.34.216.210 | 同上 | 同上 | 同上 |
| Vietnam | 103.77.215.99 | 同上 | 同上 | 同上 |

日本出口的一次 Cloudflare DoH 查询失败，但其 Google DoH 与其他地域一致，不改变共同结果。

IP 归属：

- BuildAPI 两个 IP：Boardman, Oregon, US，AWS AS16509；
- NVCF 两个 IP：Ashburn, Virginia, US，AWS AS16509；
- Integrate 两个 IP：Ashburn, Virginia, US，AWS AS16509。

### 14.3 判定与边界

本次未观察到基于出口地域的 DNS 就近分流，三个域名都呈现单地域入口。由此不能利用“另一个国家/时区的数据中心”获得空闲端点。

但 DNS 只能证明入口解析，不足以证明 GPU 的物理部署位置；AWS 同地域多可用区仍可能跨多个园区。结论应限定为：**客户端未发现可选择的第二地域端点**，而不是声称 NVIDIA 全球只有一台服务器或一个机房。

原始结果：`raw/dns_results.json`。

## 15. 对 Playground provider 的启示

1. **多节点是韧性和 token 供给，不是线性容量。** 增加 Chrome/profile/出口可隔离浏览器、CDP、hCaptcha 和出口网络故障，但没有创建独立上游容量。
2. **不要一次性把所有 wrapper 的 `--max-concurrency 2` 改成 10。** 应关注全系统原始在途、重试和 probe 的总压力，而非只看每个 wrapper 的空闲 slot。
3. **capacity failover 必须有全局预算。** 多节点同时 503 时应识别为共享容量事件，限制同步重试和全节点轮询；现有 lifecycle 将 capacity 与节点故障分开是正确基础。
4. **优化 mint 只能省秒级等待。** 多页面可能减少 mint 排队，但 matrix 表明不能提高上游成功率，且多页面初始化自身有可靠性成本。
5. **换国家主要改变路径，不切换推理数据中心。** 跨地域仍可用于网络故障隔离，但不能作为“选择空闲后端”的策略。
6. **错峰应针对上游整体负载时段。** 可在长期观测后把可延迟任务放到实测宽裕时段，而不是把并发平均撒向所有国家。
7. **严格容量需求应评估正式 NIM API/API key。** 它改变认证和配额契约，不缩短地理距离；Playground preview 容量不能视为生产 SLA。

## 16. 建议补充的生产指标

- 原始上游 attempt 成功率与最终请求成功率分开统计；
- 每个最终成功请求消耗的 attempt 数、token 数和总等待；
- 全局业务 + probe + 重试的在途请求数；
- 各节点同时发生 capacity 错误的比例；
- 成功 TTFT P50/P95 与 decode TPS；
- `x-envoy-upstream-service-time` 和 SSE chunk 到达时间；
- mint 队列 P50/P95/P99、CDP 超时、widget 刷新次数；
- 按绝对时间窗统计上游容量，避免跨日直接比较不同并发档。

一个最终 200 如果经过四次 attempt，其上游成本不能按一个请求计算。

## 17. 局限性

- 主要为单模型、小 prompt、`max_tokens=64`，不能外推到长上下文和长生成。
- 每档样本有限且上游时间波动大，档间差异多未达到统计显著。
- 多轮实验横跨不同时间，不能简单合并为长期容量曲线。
- T13 生产指标是进程累计计数，不是严格同窗对照。
- Chrome PSS/RSS/FD 采集因 `/proc` 权限失败，未完成本机资源层面的排除。
- DNS 结果不能证明 GPU 物理位置。
- 所有结论描述观测窗口内的行为，不是 NVIDIA 的配置承诺或长期 SLA。

## 18. 实验脚本与原始数据

新增脚本均只在独立 worktree：

- `scripts/concurrency_burst.py`：任意 N 的 mint/full/upstream/mint_only burst；
- `scripts/randomized_retest.py`：随机交叉复测；
- `scripts/mint_serial_bench.py`：单 broker 串行/并发 mint；
- `scripts/token_ttl.py`：token 持有时间实验；
- `scripts/profile_matrix.py`：三 profile、双出口调度矩阵；
- `scripts/resource_sampler.py`：资源采样；
- `scripts/probe_playground.py`：补齐非 smoke 的 N=1 mint-only 路径。

`raw/` 中保留 23 份原始 JSON/JSONL，包括所有主实验、mint 对照、TTL、matrix、资源采样和 16 地域 DNS 结果。

本记录及脚本尚未合入 main；按仓库流程，任何后续合入需独立 PR、`./scripts/check.sh` 全绿及审查通过。生产配置未因本实验改变。
