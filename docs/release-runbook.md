# FreeRouter 统一 Release 与生产迁移 Runbook

> 状态：待 C1/C2 集成与离线演练验证后生效。
> 本文定义唯一生产部署标准。所有命令默认 dry-run；只有 `--apply` 才产生副作用。

## 1. 生产基线（定稿）

| 项 | 值 |
| --- | --- |
| 根目录 | `/home/pc/services/freerouter`（`pc:pc`，`0700`） |
| 代码 | 仅不可变 Release，`current/{text,images,monitor}` 独立指针 |
| 运行环境 | systemd **user** manager（`Linger=yes`），unit 位于 `~/.config/systemd/user` |
| Python | Release 内 `.venv`，禁止引用 pyenv 全局解释器 |
| 端口 | 仅 `8000–8999`；禁止 worktree 池 `21000–23999` |
| 配置来源 | `config/deployment.json`（生产实例，从 `deployment.example.json` 派生） |
| 密钥 | 仅存 `config/`（`0600`），永不进入 Release、日志或 Git |
| 数据 | `runtime/`、`state/` 原地保留，回滚不触碰 |

### 端口矩阵（定稿）

| 组件 | 端口 |
| --- | --- |
| Dashboard / Router / Lifecycle | `8010` / `8011` / `8012` |
| Kimi wrappers | `8000–8003` |
| Playground CDP | `8100`（ph01）、`8102`（vietnam01）、`8103`（malaysia01）、`8104`（thailand01） |
| Playground 代理 | `8110–8113` |
| Step（保留，禁用） | `8201–8204` |
| Inkling（保留，禁用） | `8211–8214` |
| Image | base `8300`：前端 `8300`、worker `8304/8305`、代理 `8302/8306`、代理控制 `8303/8307`、CDP `8329/8327` |
| Monitor（保持 disabled） | 面板 `8400`、API `8401`、代理 `8402–8404`、CDP `8405–8407` |

带外已占用、禁止分配：`8020 8021 8080 8088 8090 8101 8200 8501 8766 8787 8848`。

外部依赖：`kimaki.service` 持有 `172.25.0.1:8012 → 127.0.0.1:8011` 转发，**不归本系统管理**，任何发布不得停止或改配。

## 2. 日常发布

```bash
R=/home/pc/services/freerouter
$R/bin/freerouter-release build --ref <commit>
$R/bin/freerouter-release status
$R/bin/freerouter-release deploy <release-id> --components text,images --dry-run
$R/bin/freerouter-release deploy <release-id> --components text,images --apply
$R/bin/freerouter-release verify <release-id>
```

- 三通道独立；Monitor 默认不发布、不启用。
- 失败仅回滚本次已变更组件；旧指针、unit、启停状态存于 `state/transactions/`。
- 回滚：`rollback --to <release-id> --components <...> --apply`，不删除任何数据。

## 3. 首次生产迁移（一次性维护窗口）

前置（离线完成，C1/C2 验收）：

1. 从干净 commit 构建候选 Release，记录 `release.json` 与 SHA256。
2. 全量 ruff＋pytest、systemd 严格校验通过。
3. 隔离 runtime 完成 render/dry-run/rollback 演练。
4. 数据复制：`~/.local/share/nim-openai` → `runtime/text`＋`state/text`；`/home/pc/services/nim-images/runtime` → `runtime/images`；Monitor 数据 → `runtime/monitor`。哈希与权限校验通过，旧目录保留。

维护窗口执行顺序：

1. 冻结构建与配置；确认无新任务进入。
2. 等待 Router `active_requests=0`、队列空、Image `active_requests=0`；无法排空则中止。
3. 共享 Clash：四个 listener `17897–17900 → 8110–8113`，同步 profile 与运行配置并 reload（短暂影响共享代理连接）。
4. Playground：逐节点停 wrapper → 重启 Chrome 至新 CDP（`8100/8102/8103/8104`）→ 新 Release wrapper → 签名探针验证 → 恢复路由。
5. Image：停 `nim-image-frontend.service`（依赖链整体停止）→ 切换 `current/images`、unit、`mihomo.yaml`（base 8300）→ 启动 → 被动探针验证（2 worker/4 页/资源完整）。
6. Dashboard：指向 `NIM_IMAGE_URL=http://127.0.0.1:8300`，切换 `current/text`。
7. Router/Lifecycle：切换 `current/text`，Lifecycle `repo_root` 指向 `current/text`。
8. Monitor：仅迁移代码与配置，保持 `disabled/inactive`。
9. 验证：监听清单不含生产占用的 `21000–23999`；四文本节点 ready；Image 健康；定时器正常；`kimaki` 转发未受影响。
10. 记录迁移事务，保留旧目录与上一 Release 作为回滚点。

中止/回退：任一验证失败，停止扩张，按事务记录恢复旧指针与 unit；代理与 CDP 端口同样回退；数据目录不动。

## 4. 上线 Go/No-Go 清单（D0）

- [ ] 三通道 dry-run 全绿，回滚演练通过。
- [ ] 进程 Release ID 可查；无“路径即版本”。
- [ ] 端口矩阵与本文件一致；`8101` 等带外端口未被使用。
- [ ] 生产监听不再占用 `21000–23999`。
- [ ] Image `8300` 全链路（前端/worker/代理/CDP/Dashboard/监控）一致。
- [ ] Monitor 保持 disabled；Image 清理 `--execute`（24h）与 30s 监控保留。
- [ ] Kimaki 转发未改动。
- [ ] 密钥/浏览器档案/输出未进入 Release；权限 `0600/0700` 正确。
- [ ] 维护窗口已确认，排水方案已演练。

## 5. 运维边界

- 禁止宽泛通配符重启全部 `nim-*`；按组件与 unit 精确操作。
- 健康 Playground Chrome 不随 Python wrapper 重启。
- Image worker 故障不牵连 peer；Xvfb/mihomo 失联走既有 `BindsTo` 链。
- 外部告警未配置前，Image 监控仅写 journal，不承诺 pager。
- 旧 Release 由显式清理命令处理，默认保留最近 2 个。
