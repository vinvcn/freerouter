# 审查缺陷修复验收 — 2026-11-27

范围：worktree `nvidia-image-provider` 的隔离 Images Provider 与看板。未提交、未部署生产，未修改生产路由、生产 Chrome、生产代理或 systemd 服务。

## 判定

**PASS：审查提出的实质问题已修复并有回归证明；独立页 Cookie 登录后的真实生成和双 worker 真并行复验均通过。** 原有能力边界不变：Qwen 后端仍明确不可用，任意本地图片编辑仍明确不支持。

| 审查问题 | 修复与回归证据 |
| --- | --- |
| 独立页登录后生成/编辑仍要求 Bearer | 所有 Images 数据接口统一接受现有 HttpOnly 会话或 Bearer；真实独立 UI 登录后 FLUX.2 生成 200，见 `standalone-generation.json/.png` |
| 图片 URL 无需鉴权 | 未认证 GET 返回 401；Bearer 下载返回 200 且与后端文件逐字节一致，见 `image-auth-and-hash.json` |
| NVIDIA 拒绝 token 时不重试 | 页面重新验证与新 token 的一次性恢复覆盖 mint 和上游 token 拒绝；连续拒绝最多两次尝试，见 `tests/test_image_browser.py` |
| 单 worker 无队列上限、等待超时不生效 | 队列准入和完整请求截止时间统一到公开生成入口；单 worker 饱和与等待超时测试通过 |
| 分布式超时/取消后锁提前释放 | 已获取 worker 的转发任务在后台排空，客户端可超时返回，但 worker 锁与 running/active 指标保持到真实结束；`client_timeouts_total` 单独记录客户端超时 |
| 等待取消污染指标 | 等待中的取消只撤销 active/waiting，不虚减 running、不伪造执行成功/失败；分布式与本地回归均通过 |
| 跨 worker 控制部分应用 | 读取每个 worker 操作前状态；失败时反向恢复已修改 worker，覆盖原来启用和停用两种状态；恢复失败返回明确 inconsistent 错误 |
| worker 指标恢复/隔离 | 前端显式继承旧汇总，worker 仅读取各自 `node_label` 文件；完整 stop/start 后前端 18、worker 7/3 正确恢复，见 `metrics-after-restart.json` |
| 模型时延无限增长 | 每模型仅保留最近 200 条，250 次完成回归通过 |
| 探针可能关闭/接管未归属页面 | 遇到已有同 URL 页面即 fail-closed；仅创建并清理探针自己的 browser context，复用和 `--fresh` 关闭旧页面逻辑已移除 |
| 不可达任意上传分支 | 删除未支持的 ImageJob 上传字段/上游分支，输入仍明确返回 `capability_unsupported` |
| 控制与生成准入竞争 | 控制开始时阻止新生成，返回 409 `model_busy`；本地浏览器获取锁后再次检查 disabled 状态，不唤醒已停用页面 |
| 模糊控制失败未回滚 | POST 发出前即登记操作前状态；断连、JSON 错误、非 200 都触发该 worker 的反向恢复 |
| 异常 worker JSON 被计为成功 | 非对象响应返回协议错误并计为失败；不会增加成功数或图片数 |
| 合法 JSON 但错误形状的指标导致启动失败 | 指标整体校验后替换，列表/null/错误 models 或 history 元素均回退空指标 |
| 突发请求在任务调度前穿过队列准入 | 公开生成入口在锁内同步预留 active/waiting；20 个突发请求在 `max_queue=1` 下仅准入 2 个 |
| 重复 start 误停已有栈 | 先检查已有归属进程，专用 already-running 异常不进入启动回滚 |
| 前端继承旧指标后覆盖单 worker 文件 | 旧汇总只用于读取，后续写独立 `frontend-provider-metrics.json` |
| 代理截断响应杀死轮询 | `IncompleteRead`/HTTPException 统一转为 503，被动轮询继续运行 |
| 会话 token 无服务端过期 | 24 小时服务端过期、最多 128 个会话，Cookie 与 Provider 使用同一 TTL |

## 独立页真实生成

- 从 `http://127.0.0.1:21480/` 输入本地密钥，登录接口返回 200，密钥输入清空，HttpOnly Cookie 不能由 JS 读取。
- 在同一 Cookie 会话中选择 FLUX.2，通过真实表单生成绿色玻璃卵石；生成接口 HTTP 200，严格 1 张。
- 图片 URL 为 `/v1/images/files/20261127-121938-e724053f8a.jpg`，浏览器图片请求 HTTP 200，1024×1024，102,682 bytes。
- SHA-256：`9a36a77a20e12cf14a313d6fd4e34e670ca2134b00149037e80edf0aedfc0f7f`；代理/后端文件哈希一致。
- 目视：绿色玻璃卵石位于浅色亚麻布上，符合提示词；页面只有两个 FLUX、无 Qwen、无布局横向溢出。

## 修复后双 worker 复验

- 4 个同步 HTTP 请求同时提交，**4/4 成功**；峰值 `running=2`、`waiting=2`，两个 worker 同时 busy。
- 总墙钟时间 **14.330 秒**；完成顺序：红苹果 → 蓝色杯子 → 黄铜指南针 → 白兰花。
- 四张图哈希不同且已目视检查；最终健康检查 200，active/running/waiting 均为 0。
- 完整报告与采样：`parallel-after-remediation.json`；四图对比：`parallel-contact-sheet.jpg`。
- 此结果与此前 23.640 秒运行使用不同上游条件，不用于宣称加速比。`../parallel-2/report.json` 是同次脚本最新输出；本目录保存独立副本避免后续运行覆盖。

| 图片 | 模型 | 提交至返回 | HTTP | 证据 |
| --- | --- | ---: | ---: | --- |
| 红苹果 | FLUX.2 | 4.715 s | 200 | `20261127-122511-291f18829a.jpg` |
| 蓝色杯子 | FLUX 3 | 10.526 s | 200 | `20261127-122517-02dc982b8e.jpg` |
| 黄铜指南针 | FLUX.2 | 10.969 s | 200 | `20261127-122518-aa80675047.jpg` |
| 白兰花 | FLUX 3 | 14.328 s | 200 | `20261127-122521-0525a994f9.jpg` |

## 最终验证

- `python3 -m pytest -q`：**366 passed**。
- `ruff check .`：通过。
- 最终前端指标：24 请求、20 成功、4 个早期 hCaptcha 失败；worker 指标分别 11/5 请求，未相互覆盖。最后 1 次成功来自控制探针在 Enable 完成后才被准入的额外真实生成；它不作为控制 409 证据。
- `client_timeouts_total=0` 是本轮真实验收未人为触发长超时，不表示没有超时回归测试；超时与取消使用受控 fake worker 覆盖。
- 最终健康检查 HTTP 200，四个 FLUX 页面且全部启用，active/running/waiting 均归零（`final-state-after-final-review.json`）。控制互斥由确定性并发回归证明；定时 50ms 的 live 探针没有形成有效 409 证据，未计为 PASS 条件。
- 重复 `image_node.py start` 实测返回 already-running，原栈健康仍为 200，未进入回滚停止。
- Cookie 登录、会话指标/图片读取、未认证图片 401 和 HttpOnly 24 小时 TTL 均在最新重载服务上复验通过。
- 隔离栈、全局预览和 worktree 浏览器 lane 保留运行；未执行 Git 写操作、生产接入或凭据删除。
