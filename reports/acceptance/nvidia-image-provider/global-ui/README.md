# 全局 Images UI 验收 — 2026-11-27

## 判定：PASS（5 / 5）

环境：worktree `nvidia-image-provider` 的隔离本地栈。全局预览为
`http://127.0.0.1:21481/images`，独立 Images 页面为
`http://127.0.0.1:21480/`。未重启或接入生产 `8010`，未修改生产路由、生产
Chrome、生产代理或 systemd 服务。

| # | 判据 | 结果 | 证据 |
| --- | --- | --- | --- |
| 1 | 从全局 `/images` 的真实表单提交 FLUX.2 文生图，HTTP 200，严格 1 张 | PASS | `ui-generation.json`：提交事件、200 响应正文、1024×1024 输出；后端 `final-state.json` |
| 2 | `images` 与 `data` URL 重写为 `/images/v1/images/files/...`，代理图片实际加载 | PASS | `ui-generation.json`、`image-response.json`、最终原图；代理图片与后端文件逐字节一致，SHA-256 `fb81dffe…961e4e` |
| 3 | 只显示两个 FLUX、双 worker、无 Qwen；独立页真实登录可用 | PASS | `standalone-ui.json`、`standalone.png`、`standalone-login.png`；登录 200，后续状态接口 200，密钥输入清空，HttpOnly Cookie 不可由 JS 读取 |
| 4 | 桌面与 390px 移动视口无页面横向溢出，表单、预览和导航可用 | PASS | `desktop.png`、`mobile.png`、`mobile-nav.png`、`dom-desktop-final.json`、`dom-mobile.json` |
| 5 | DOM、Network 与后端文件/状态多源互证，结束后无活动任务 | PASS | `ui-generation.json`、`image-response.json`、`final-state.json`；健康 200，`running=0`、`waiting=0` |

## 最终 UI 真实生成

- 模型：`playground-image/black-forest-labs/flux.2-klein-4b`
- 提示词：浅亚麻布上的绿色玻璃镇纸，柔和窗光，无文字。
- 请求：全局同源 `POST /images/v1/images/generations`，HTTP 200，约 7.110 秒。
- 响应：`images` 与 `data` 均只有一项，URL 为
  `/images/v1/images/files/20261127-010627-606fc4e5e2.jpg`。
- 图片：1024×1024 JPEG，119,255 bytes；代理下载与后端文件哈希一致。
- 目视：绿色玻璃镇纸位于浅色布面，符合提示词；桌面和移动预览均正常。

`ui-generation.json` 保存这次真实表单提交的 DOM/Network 记录与完整响应。
`desktop.png` / `mobile.png` 是在**最终响应式修复之后**重新展示同一已成功图片的
截图；它们不是额外生成，也不是另一次 API 请求的凭据。截图所展示图片的哈希与
`image-response.json` 相同。

## 页面调用示例

“调用方法”面板提供 cURL、Python 和 OpenAI SDK 三个可切换、可复制的文生图示例。
全局页面自动使用 `/images/v1` 和服务端鉴权；独立页面自动使用 `/v1` 和
`NIM_IMAGE_API_KEY`。内置参考图编辑会显示对应的 `/images/edits` 地址与
`reference` 字段说明，不提供任意本地图片上传示例。

证据：`api-guide.png`、`api-guide-dom.json`、`api-guide-standalone-dom.json`。
桌面与 390px 移动视口均无页面横向溢出，长代码在代码块内部滚动。

## 验收中发现并修复的产品问题

1. 独立首页原样返回共享模板，未替换 `__IMAGE_API_PREFIX__` 和
   `__IMAGE_EMBEDDED__`。服务端现在显式渲染空前缀与 `EMBEDDED=false`，并有回归断言。
2. 内部网格轨道与两列表单会被长内容撑宽。现在列轨道使用 `minmax(0,1fr)`，面板和
   表单子项允许收缩，长表格仍在自身容器内滚动。
3. 输出 SHA-256 是连续长字符串，导致移动端根内容宽 438px。给预览元信息添加
   `overflow-wrap:anywhere` 后，390px 视口下根内容宽恢复为 375px；输出元信息
   `clientWidth=scrollWidth=311`。
4. 模型卡锚点统一为 `model-flux3` / `model-flux2`，不再重复。

坐标点击在后台预览 Chrome 中未可靠派发，最终真实生成使用按钮自身的 DOM `click()`
触发同一个表单 `submit` 处理器；保存的 submit 事件与 Network 响应证明没有经过直接
后端脚本代替 UI。移动导航的展开/收起也通过真实按钮处理器验证。

## 清理与保留

- 保留隔离 Images 栈、`21481` 全局预览和 worktree 浏览器 lane，供用户检查。
- 未停止生产服务，未删除 `.tmp`，未释放 worktree 端口，未提交或部署。
- 验收产生的图片与截图有意保留。`mobile-overflow.png`、`mobile-output-overflow.png`
  是修复前失败证据，不属于最终 PASS 截图。
- 最终全量回归：367 passed；`ruff check .` 通过；独立/嵌入模板 JS 均通过
  `node --check`，无未替换占位符。
