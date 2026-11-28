# 双 worker 真正并行验收 — 2026-11-27

Worktree：`nvidia-image-provider`  
范围：独立 Images Provider `http://127.0.0.1:21480`；未修改生产路由、生产 Chrome、生产代理或 systemd 服务。  
含义：4 个不同提示词的真实文生图；**不是任意本地图片编辑**。

## 本轮判定

**PASS：本轮 4 / 4 成功，两个独立 worker 确实同时执行，另两个请求进入等待队列。** 后续审查修复复验也达到 4/4，见 [`../review-remediation/`](../review-remediation/README.md)。

- 4 个同步 HTTP 请求同时提交；不是分两组串行提交。
- 峰值 `running_requests=2`、`waiting_requests=2`，并观测到两个 worker 同时 `busy=true`。
- 每个 worker 拥有自己的 Chrome、CDP、Hongkong 2 出口和单任务锁；前端并行度为 2，等待队列上限为 16。
- 完成顺序：红苹果 → 黄铜指南针 → 蓝色杯子 → 白兰花。
- 四张图均为 1024×1024，文件 ID 与 SHA-256 各不相同；已重新读取文件并校验哈希，且已目视检查。
- 最终健康检查 HTTP 200，活动任务和等待任务均归零。

| 图片 | 模型 | 提交至返回 | HTTP | 验证 |
| --- | --- | ---: | ---: | --- |
| 红苹果 | FLUX.2 Klein 4B | 6.077 s | 200 | 文件与 SHA-256 通过 |
| 蓝色杯子 | FLUX 3 Image Klein | 12.944 s | 200 | 文件与 SHA-256 通过 |
| 黄铜指南针 | FLUX.2 Klein 4B | 10.905 s | 200 | 文件与 SHA-256 通过 |
| 白兰花 | FLUX 3 Image Klein | 23.638 s | 200 | 文件与 SHA-256 通过 |

- 总墙钟时间：**23.640 秒**（报告四舍五入值为 23.64）。
- 单请求客户端耗时平均值：**13.391 秒**。
- 本次指标增量：请求 `+4`、成功 `+4`、错误 `+0`、图片 `+4`、累计排队 `+2`。

## 首次失败与修复

首次同样的四请求测试只有 **2 / 4 成功**。两个失败均发生在 hCaptcha token 获取阶段，尚未进入 NVIDIA 生成 API：

- `could not mint hCaptcha: -32000: Inspected target navigated or closed`
- `could not mint hCaptcha: Uncaught (in promise)`

后续排队任务在同两个 worker 上成功，证明并行执行路径已经工作，但不能据此宣称四请求稳定通过。修复限定在浏览器适配器：瞬时 token 获取失败后，在同一 worker 锁内重新验证页面并获取**新 token**，最多重试一次；第二次失败仍原样报错。没有复用旧 token、自动换模型、绕过 hCaptcha 或无限重复生成。

修复后的回归测试先按真实错误变红，再转绿。本轮四请求结果已保存为 `initial-success-report.json`；后续复跑会更新 `report.json`。首次失败摘要见 `initial-failure-summary.json`。首次详细 `report.json` 已被复跑覆盖，因此摘要只记录实际观察到的数据，不重建未保存的完整时间线。

## 与旧基线的关系

`../concurrency-4/` 是升级前单 worker 的**历史串行基线**：4/4 成功、21.465 秒，但当时采用“两两提交、完成一组再提交下一组”的方式，提示词与上游状态也不同。因此不能将 21.465 秒与本次 23.640 秒直接计算为加速比或回退。它们用于证明执行模型从全局串行变为两个独立 worker 真并行，而不是受控性能基准。

## 证据

- [四图对比](contact-sheet.jpg)
- [本轮完整请求、响应、哈希及 0.2 秒指标采样](initial-success-report.json)
- [后续审查修复复验](../review-remediation/README.md)
- [首次失败摘要](initial-failure-summary.json)
- [红苹果原图](20261127-002246-57c64085fb.jpg)
- [黄铜指南针原图](20261127-002251-2508dd445e.jpg)
- [蓝色杯子原图](20261127-002253-5853f573a2.jpg)
- [白兰花原图](20261127-002304-811897b129.jpg)

目录中另外两个较早图片文件来自首次 2/4 运行，保留为原始证据，不计入最终 4/4 的文件清单。隔离栈保留运行供检查。
