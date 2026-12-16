# Context7 文档缓存代理

本地 MCP server 支持 **Streamable HTTP（推荐）** 和 **stdio（兼容）** 两种接入方式：
MCP 客户端 → `context7_mcp` → Context7 Streamable HTTP。
HTTP 模式固定提供无状态的 `http://127.0.0.1:8081/mcp`；stdio 模式不监听端口。
只代理 `resolve-library-id` 和 `query-docs`，成功文档响应持久化到 SQLite。
Context7 API key 只保存在代理服务端，URL 和客户端配置都不携带上游密钥。

## 安装

```bash
python3 -m venv .venv-context7
.venv-context7/bin/pip install -r requirements-context7-mcp.txt
```

MCP SDK 固定为 `mcp==2.0.0`；代理核心测试不访问 Context7。

## 启动与客户端接入

不要把 API key 作为命令行参数。以下命令从权限为 `0600` 的密钥文件读取上游凭据：

```bash
export CONTEXT7_API_KEY_FILE=~/.secrets/context7-api-key
export CONTEXT7_CACHE_TTL_S=86400
```

### Streamable HTTP（推荐）

在仓库根目录启动：

```bash
CONTEXT7_MCP_TRANSPORT=streamable-http \
.venv-context7/bin/python -m context7_mcp
```

客户端连接固定 endpoint：`http://127.0.0.1:8081/mcp`。HTTP 服务无状态，默认绑定
`127.0.0.1:8081`；可用 `CONTEXT7_MCP_HOST` 和 `CONTEXT7_MCP_PORT` 调整监听地址，
但 `/mcp` 路径不变。

**安全边界：默认 loopback 仅供本机客户端使用，不要把裸 8081 端口暴露到局域网或公网。**
跨机器接入时，应在受控 HTTPS 网关后提供访问，配置 TLS、认证、授权和访问控制，并由网关转发到
仅监听 loopback 的服务；不要仅通过改成 `0.0.0.0` 来开放服务。客户端 URL 不需要、也不应包含
Context7 上游 API key；网关凭据与上游 Context7 凭据是不同边界。

SDK 默认校验 Host 和 Origin。在 systemd unit 或 drop-in 中按实际域名配置精确白名单；
生产环境不要使用通配符，多个值用逗号分隔。自定义值会追加到默认 loopback 白名单，不会替换它：

```bash
Environment=CONTEXT7_MCP_ALLOWED_HOSTS=mcp.example.com,127.0.0.1:8081,localhost:8081
Environment=CONTEXT7_MCP_ALLOWED_ORIGINS=https://mcp.example.com
```

#### mcporter

完整示例见 [`config/mcporter.context7.example.json`](../config/mcporter.context7.example.json)：

```json
{
  "mcpServers": {
    "context7": {
      "baseUrl": "http://127.0.0.1:8081/mcp"
    }
  }
}
```

也可以用命令注册或直接检查：

```bash
mcporter config add context7 http://127.0.0.1:8081/mcp --transport http
mcporter list --http-url http://127.0.0.1:8081/mcp --allow-http
```

`--allow-http` 只用于明确的 loopback 地址；远程接入应使用受控 HTTPS URL。

#### OMP

```bash
o2ctl mcp mount context7 --replace --url http://127.0.0.1:8081/mcp --transport http
```

#### 通用 HTTP MCP 配置

部分客户端采用 `url` 和 `type` 字段，而非 mcporter 的 `baseUrl`：

```json
{
  "mcpServers": {
    "context7": {
      "type": "http",
      "url": "http://127.0.0.1:8081/mcp"
    }
  }
}
```

字段形状以所用客户端当前文档为准。接入前备份配置，并**移除或替换客户端已有的同名
`context7` 连接**，不要同时保留原远程连接和本地代理，避免重复注册同名工具。OMP 命令中的
`--replace` 用于替换已有 mount。

### stdio（兼容）

保留默认 stdio 模式供只支持本地子进程的客户端使用：

```bash
.venv-context7/bin/python -m context7_mcp
```

也可显式设置 `CONTEXT7_MCP_TRANSPORT=stdio`。stdio 不监听端口；密钥通过服务端环境传入，
不写入客户端配置。旧版 OpenCode legacy 配置仍见
[`config/opencode.context7.example.jsonc`](../config/opencode.context7.example.jsonc)，其中路径需按实际环境修改。

## systemd 独立部署与回退

只安装并启动 Context7 MCP HTTP 服务：

```bash
scripts/nim-systemd.sh --context7-mcp
```

该独立入口安装并启动 `context7-mcp.service`，服务监听 `127.0.0.1:8081`，endpoint 为
`http://127.0.0.1:8081/mcp`。它不会安装、启动或修改模型服务与路由。上游密钥仍在服务端配置，
不会写入客户端 URL。

**普通 `scripts/nim-systemd.sh` 安装流程只安装 unit，不启动该服务。** 需要 HTTP 接入时，
使用上述独立入口显式启动。

回退时停用并停止服务：

```bash
systemctl --user disable --now context7-mcp.service
```

## 缓存语义

- 相同工具、原始参数和凭据主体才共享缓存。
- 默认 TTL 24 小时；未过期命中不访问上游。
- 只有请求到达且缓存不存在或已过期时才刷新。
- 没有定时任务、启动预热或后台同步。
- 跨进程使用 SQLite 租约合并刷新；租约过期可接管，迟到旧响应不能覆盖新结果。
- 刷新失败且有旧成功结果时返回 stale 警告，旧成功元数据不变。
- 空结果、索引未完成、任务结果和 `isError:true` 不进入正常文档缓存。
- 成功获取后比较内容哈希：`INITIAL`、`CHANGED` 或 `UNCHANGED`。
- `content_changed_at` 是本地发现变化的时间，不是上游发布时间。

### 四个时间字段

| 字段 | 含义 |
|---|---|
| `first_fetched_at` | 相同请求第一次成功进入缓存的时间 |
| `last_fetched_at` | 最近一次成功获取的时间，无论内容是否变化 |
| `content_changed_at` | 最近一次发现内容哈希变化的时间 |
| `last_verified_at` | 最近一次确认内容哈希未变化的时间 |

### 存储与清理

默认位置：

```text
~/.local/share/context7-mcp/cache.sqlite3
~/.local/share/context7-mcp/hmac-secret
```

数据库文件权限为 `0600`。不保存原始 API key、query 正文或 OpenCode session ID。`libraryId`、语言、版本、内容哈希、完整可重放 tool result 和获取历史会保存在本地；不要共享包含私有文档的缓存目录。

启动时执行本地保留期清理：

- 90 天未访问的条目。
- 180 天以上的获取历史和请求事件。

清理不会访问 Context7，也不会删除正在刷新的条目。SQLite 与 `hmac-secret` 应一起备份；丢失 secret 会使旧缓存无法命中。

## 只读检查

```bash
.venv-context7/bin/python -m context7_mcp.inspect_cache
.venv-context7/bin/python -m context7_mcp.inspect_cache --history CACHE_KEY
.venv-context7/bin/python -m context7_mcp.inspect_cache --entry CACHE_KEY
```

这些命令不访问 Context7。默认摘要只显示当前 API key 对应凭据的缓存。

## 8010 看板

NIM dashboard 提供：

```text
/context7-cache.html
/api/context7-cache/summary
/api/context7-cache/entries
/api/context7-cache/entries/{cache_key}
/api/context7-cache/events
```

API 只返回元数据和历史，不返回文档正文、原始 query 或 API key。直接打开 `context7_mcp/dashboard.html` 或访问 `?demo=1` 可使用静态模拟数据。

看板服务需要能读取同一个 `CONTEXT7_CACHE_PATH`；如果服务由 systemd 启动，应在 unit 环境中配置相同路径。

## 环境变量

| 变量 | 默认值 | 用途 |
|---|---|---|
| `CONTEXT7_API_KEY` | 无 | 上游 Bearer token；优先于密钥文件 |
| `CONTEXT7_API_KEY_FILE` | 无 | 从权限为 0600 的文件读取 API key |
| `CONTEXT7_MCP_URL` | `https://mcp.context7.com/mcp` | 上游 MCP endpoint，不是本地监听 URL |
| `CONTEXT7_MCP_TRANSPORT` | `stdio` | 本地接入模式；HTTP 使用 `streamable-http` |
| `CONTEXT7_MCP_HOST` | `127.0.0.1` | HTTP 监听地址；保持 loopback |
| `CONTEXT7_MCP_PORT` | `8081` | HTTP 监听端口；路径固定为 `/mcp` |
| `CONTEXT7_MCP_ALLOWED_HOSTS` | loopback | 逗号分隔的 Host 精确白名单；网关域名需含端口（若非默认端口） |
| `CONTEXT7_MCP_ALLOWED_ORIGINS` | loopback | 逗号分隔的 Origin 精确白名单；非浏览器调用通常无 Origin |
| `CONTEXT7_CACHE_PATH` | `~/.local/share/context7-mcp/cache.sqlite3` | SQLite 路径 |
| `CONTEXT7_CACHE_SECRET_PATH` | 缓存目录下的 `hmac-secret` | HMAC secret 文件 |
| `CONTEXT7_CACHE_HMAC_KEY_FILE` | 无 | `SECRET_PATH` 的兼容别名 |
| `CONTEXT7_CACHE_TTL_S` | `86400` | 惰性 TTL 秒数，必须为正数 |
| `CONTEXT7_REFRESH_LEASE_S` | `180` | 跨进程刷新租约秒数 |
| `CONTEXT7_CACHE_UNUSED_DAYS` | `90` | 未访问条目保留天数 |
| `CONTEXT7_HISTORY_RETENTION_DAYS` | `180` | 历史与请求事件保留天数 |
| `CONTEXT7_CONNECT_TIMEOUT_S` | `30` | 上游连接超时 |
| `CONTEXT7_READ_TIMEOUT_S` | `90` | 上游读取超时 |
| `CONTEXT7_LOG_LEVEL` | `INFO` | 日志级别；只记录工具和结果类别 |

更换 API key 会创建新的缓存命名空间。OAuth 不在第一版支持范围内；远程 server 当前使用 API key Bearer 认证。

## 测试

```bash
python3 -m pytest -q tests/test_context7_mcp_*.py
ruff check context7_mcp tests/test_context7_mcp_*.py
```

集成测试使用本地模拟 MCP HTTP server 覆盖真实 stdio 与 Streamable HTTP 接入，不调用外部 Context7，也不消耗配额。

## 当前边界

- 第一版只读代理两个稳定工具，不代理实验工具。
- 只保留每条缓存的最新成功正文，历史表只记录元数据。
- 看板为只读，不提供删除缓存、强制刷新或在线修改 TTL。
