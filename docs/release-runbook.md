# FreeRouter 统一 Release 与生产迁移 Runbook

> 状态：仓库实现与离线验收中；全局 OpenCode 插件和 OS 权限边界尚未启用。
> 本文定义唯一生产部署标准。所有命令默认 dry-run；只有 `--apply` 才产生副作用。
> `--live-systemd` 只是工具内部防误操作联锁，不是人工授权证明；生产变更必须由人在
> 独立会话中执行，agent 不得通过弹窗、环境变量或授权文件自行批准上线。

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

默认情况下（不带 `--live-systemd`），`deploy`/`rollback` 处于 **sandbox 模式**：
unit 文件会正常渲染并安装到 `--install-units` 指定的安装目录，但**不会执行任何
`systemctl` 命令**（不 daemon-reload、不 enable/disable、不 stop/restart），
事务记录里 `unit_actions` 为 `skipped-sandbox`。这是为 e2e 演练和 CI 准备的
硬隔离——systemd 没有"隔离目录"这种说法，唯一安全的隔离就是不调用。

要操作真实的用户级 systemd，必须**显式**加 `--live-systemd`，否则工具拒绝执行
任何 systemctl。旧环境变量 `FREEROUTER_LIVE_SYSTEMD` 可由 agent 伪造，已不再是
启用 live 的通道。即使带此联锁，生产命令也只能由人在独立会话中亲手执行：

```bash
R=/home/pc/services/freerouter
$R/bin/freerouter-release build --ref <commit>
$R/bin/freerouter-release status
$R/bin/freerouter-release deploy <release-id> --components text,images --dry-run
$R/bin/freerouter-release deploy <release-id> --components text,images --apply --install-units --live-systemd
$R/bin/freerouter-release verify <release-id>
```

- sandbox 模式且安装目录解析到真实 unit 目录（`~/.config/systemd/user`）时，
  `--apply --install-units` 会直接报错退出：拒绝在未授权时覆盖 live unit 文件。
- 生产 root（`/home/pc/services/freerouter`、旧 Image root）下的 build/deploy/
  rollback 写入也有独立联锁；不带 live 时，即使不传 `--install-units` 也不会改
  `current/*`、创建 Release 或写事务。临时 `--root` 的 sandbox 不受影响。
- live 模式下 `install_units` 行为不变：按各 unit 之前的 enabled/active 状态
  恢复（operations units 先 stop 后恢复、monitor 永远不 enable）。实际 text
  wrapper/Chrome 实例从受管 `runtime/text/instances/*/env` 派生，使用 systemd
  转义名纳入同一事务；不根据宽泛 `nim-*` 通配符推断或重启无关服务。
- 切换到不同 Release 前会检查目标端口占用；有占用时在写 Release 文件、指针或
  unit 前失败。重复应用当前 Release 可重启其自身监听。部署后的预期监听属于
  成功条件，不再记为端口冲突。
- 三通道独立；Monitor 默认不发布、不启用。
- 失败仅回滚本次已变更组件；旧指针、unit、启停状态存于 `state/transactions/`
  （含 `unit_actions`：`live` / `skipped-sandbox` / `not-requested`）。文件恢复
  成功不代表 live systemd 必然恢复成功；任何恢复异常都记录为 `recovery_failed`，
  必须停止扩张并由人工按事务逐项核验，不能宣称事务具有无条件回滚保证。
- 回滚：`rollback --to <release-id> --components <...> --apply --install-units --live-systemd`，不删除任何数据。

## 3. 首次生产迁移（一次性维护窗口）

前置（离线完成，C1/C2 验收）：

1. 从干净 commit 构建候选 Release，记录 `release.json` 与 SHA256。
2. 全量 ruff＋pytest、systemd 严格校验通过。
3. 隔离 runtime 完成 render/dry-run/rollback 演练。
4. 数据复制：`~/.local/share/nim-openai` → `runtime/text`＋`state/text`；`/home/pc/services/nim-images/runtime` → `runtime/images`；Monitor 数据 → `runtime/monitor`。`router.env`、NIM/OpenCode Go provider settings 与 Image key 另复制到私有 `config/`（`0600`），保留时间戳备份。哈希与权限校验通过，旧目录保留。`scripts/migrate-production-data.sh` 没有内置文件系统目标：必须显式设置 `FREEROUTER_ROOT`、全部三个 legacy 来源和 `FREEROUTER_RELEASE` 的绝对路径，缺少任何一项即退出。迁移会从冻结 Release 生成并校验私有 `config/deployment.json`，优先迁移 legacy `lifecycle.json`（没有才使用冻结 example），统一改写新布局路径并校验端口矩阵；已有目标不覆盖。默认 dry-run，真实 root 的 `--apply` 仍带防误操作联锁；它不属于人工上线授权。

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
- [ ] `current/*` 解析到预期 Release ID，`release.json` 与事务记录一致；运行进程路径通过 `current` 定位（尚无异步进程内版本查询接口）。
- [ ] 端口矩阵与本文件一致；`8101` 等带外端口未被使用。
- [ ] 生产监听不再占用 `21000–23999`。
- [ ] Image `8300` 全链路（前端/worker/代理/CDP/Dashboard/监控）一致。
- [ ] Monitor 保持 disabled；Image 清理 `--execute`（24h）与 30s 监控保留。
- [ ] Kimaki 转发未改动。
- [ ] 密钥/浏览器档案/输出未进入 Release；权限 `0600/0700` 正确。
- [ ] 维护窗口已确认，排水方案已演练。

## 5. 防线边界与人工上线

仓库测试通过只说明代码路径符合预期，不代表 OpenCode 全局插件已经安装，也不代表
agent 与生产之间已有 OS 安全边界。三层不能互相替代：

1. `e2e-run` 是唯一支持的自动化演练入口；生产 `deploy`/`rollback` 不属于 e2e。
2. OpenCode 插件只防止已接入工具入口的误操作，命令扫描不是完整安全边界。
3. 要抵抗同 UID 下的 D-Bus、绝对路径、sudo/Docker 等绕过，必须使用独立 Linux
   用户或经过单独验收的 OS 沙箱。该主机改造不在仓库测试中自动生效。

上线前，agent 只交付 Release、dry-run、测试与隔离证据。人检查命令全文后，在独立
终端执行；agent 随后只能做只读核验。Monitor 始终保持 disabled，Kimaki 转发不动。

### 离线验收命令

```bash
# 在候选 commit 上运行；HEAD 不包含未提交修改。
bin/freerouter-release e2e-run --ref <commit> \
  --output /tmp/opencode/freerouter-e2e-report.json

# 本地密钥扫描已包含在 scripts/check.sh 内，也可独立运行。
python3 scripts/check_secret_artifacts.py --git-root "$PWD"

# 在演练前后分别只读采集，然后比较；输出路径仅限本地证据目录。
python3 scripts/prove_isolation.py snapshot --output /tmp/opencode/before.json
# 此处运行 sandbox 命令，不运行生产 deploy。
python3 scripts/prove_isolation.py snapshot --output /tmp/opencode/after.json
python3 scripts/prove_isolation.py compare \
  --before /tmp/opencode/before.json --after /tmp/opencode/after.json \
  --output /tmp/opencode/comparison.json

# 插件只跑离线 mock 合约，未安装到 OpenCode。
node --test plugins/freerouter-production-guard/test/*.test.js
node plugins/freerouter-production-guard/cli.js --self-check

# 本地 git hook 默认 dry-run；真实安装是独立的人工动作，不自动执行。
bash scripts/install-guardrail-hooks.sh --dry-run
```

`e2e-run` 只验证文件级 build/render/deploy/rollback，以及一次“切指针后复制 unit
失败”的故障恢复，使用缩减的沙箱拓扑和 `21720–21749` 配置端口，不启动
Chrome/mihomo/Xvfb、不监听端口、不验证真实服务。`--ref HEAD` 只归档 commit；验收
未提交修复时必须先形成候选 commit 并记录其哈希。开发中的 rehearsal 可显式覆盖
renderer 脚本；最终验收必须在干净工作树上运行，使这些脚本与候选 commit 完全一致。

`SHA256SUMS` 覆盖 Release 源文件与 `requirements.lock`。生成 venv 不是逐文件不可变
源码：宿主解释器 symlink 属于平台；`release.json` 另记录 lock 哈希与安装包的
`*.dist-info/METADATA` 哈希，部署前检查包元数据漂移，不能据此宣称覆盖 venv 内全部
可执行内容。密钥扫描检查 UTF-8 文本与 PNG 文本元数据；其他二进制、非 UTF-8 或不可读
内容会列为未审查并使闸门失败，不会以 skipped 继续 PASS。

隔离快照/journal 比较仅是有限窗口佐证：无法发现“修改后恢复”，记录缺失也不等于
绝对零副作用。它不替代独立 Linux 用户、OS 沙箱或真实环境验收。

### 尚未由仓库自动完成

- 插件真实加载到 OpenCode 后的主会话、子代理、Code Mode、Kimaki 组合验收；
- 独立 Linux 用户或 OS 沙箱，以及 sudo/Docker/D-Bus/生产目录的权限拒绝证据；
- 人工安装 git hook；
- 真实生产部署与维护窗口。

## 6. 运维边界

- 禁止宽泛通配符重启全部 `nim-*`；按组件与 unit 精确操作。
- 健康 Playground Chrome 不随 Python wrapper 重启。
- Image worker 故障不牵连 peer；Xvfb/mihomo 失联走既有 `BindsTo` 链。
- 外部告警未配置前，Image 监控仅写 journal，不承诺 pager。
- 旧 Release 由显式清理命令处理，默认保留最近 2 个。
- `systemd/nim-openai.service` 与 `systemd/nim-ph-chrome.service` 是 legacy 手工入口，
  仍引用 `17897/9333`；统一渲染器不使用这两个模板。它们不属于统一生产 8xxx 路径，
  不得以本 Runbook 的发布命令启用；旧接口的独立迁移不在本次范围内。
