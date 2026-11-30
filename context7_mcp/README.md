# Context7 文档缓存代理

本地 MCP stdio server：OpenCode → `context7_mcp` → Context7 Streamable HTTP。
只代理 `resolve-library-id` 和 `query-docs`，成功文档响应持久化到 SQLite。

## 安装

在项目根目录运行：

```bash
python3 -m venv .venv-context7
.venv-context7/bin/pip install -r requirements-context7-mcp.txt
# 然后把下面命令中的 python3 换成 .venv-context7/bin/python，
# 或将该虚拟环境加入 PATH。
```

MCP SDK 固定为 `mcp==2.0.0`；代理核心测试不访问 Context7。

## 启动

```bash
export CONTEXT7_API_KEY="你的 Context7 API Key"
export CONTEXT7_CACHE_TTL_S=86400
.venv-context7/bin/python -m context7_mcp
```

`python -m context7_mcp` 是 stdio server，不监听端口。不要在 OpenCode 的 `command` 中把 API key 作为参数。

OpenCode 配置示例见 [`config/opencode.context7.example.jsonc`](../../config/opencode.context7.example.jsonc)。使用不同 server 名称前，先移除原来的 `context7`，避免重复注册同名工具。

## 缓存语义

- 相同工具、原始参数和凭据主体才共享缓存。
- 默认 TTL 24 小时；未过期命中不访问上游。
- 只有请求到达且缓存不存在或已过期时才刷新。
- 没有定时任务、启动预热或后台同步。
- 同一进程内，相同缓存键的并发刷新合并为一次。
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

### 存储

默认位置：

```text
.tmp/context7-mcp/cache.sqlite3
.tmp/context7-mcp/hmac-secret
```

数据库文件权限为 `0600`。不保存原始 API key、query 正文或 OpenCode session ID。`libraryId`、语言、版本、内容哈希、完整可重放 tool result 和获取历史会保存在本地；不要共享包含私有文档的缓存目录。

## 只读检查

```bash
export CONTEXT7_CACHE_PATH=".tmp/context7-mcp/cache.sqlite3"
.venv-context7/bin/python -m context7_mcp.inspect_cache
.venv-context7/bin/python -m context7_mcp.inspect_cache --history CACHE_KEY
.venv-context7/bin/python -m context7_mcp.inspect_cache --entry CACHE_KEY
```

这些命令不访问 Context7。默认摘要只显示当前 API key 对应凭据的缓存。

## 环境变量

| 变量 | 默认值 | 用途 |
|---|---|---|
| `CONTEXT7_API_KEY` | 无 | 上游 Bearer token；不写进配置文件 |
| `CONTEXT7_MCP_URL` | `https://mcp.context7.com/mcp` | 上游 MCP endpoint |
| `CONTEXT7_CACHE_PATH` | `.tmp/context7-mcp/cache.sqlite3` | SQLite 路径 |
| `CONTEXT7_CACHE_SECRET_PATH` | 缓存目录下的 `hmac-secret` | HMAC secret 文件 |
| `CONTEXT7_CACHE_HMAC_KEY_FILE` | 无 | `SECRET_PATH` 的兼容别名 |
| `CONTEXT7_CACHE_TTL_S` | `86400` | 惰性 TTL 秒数，必须为正数 |
| `CONTEXT7_CONNECT_TIMEOUT_S` | `30` | 上游连接超时 |
| `CONTEXT7_READ_TIMEOUT_S` | `90` | 上游读取超时 |
| `CONTEXT7_LOG_LEVEL` | `INFO` | 日志级别；只记录工具和结果类别 |

更换 API key 会创建新的缓存命名空间。OAuth 不在第一版支持范围内；远程 server 当前使用 API key Bearer 认证。

## 测试

```bash
python3 -m pytest -q tests/test_context7_mcp_*.py
ruff check context7_mcp tests/test_context7_mcp_*.py
```

集成测试启动本地模拟 MCP HTTP server 和真实 stdio 子进程，不调用外部 Context7，也不消耗配额。

## 当前边界

- 第一版只读代理两个稳定工具，不代理实验工具。
- single-flight 限单个代理进程；多个独立进程仍可能同时刷新同一 key。
- 只保留每条缓存的最新成功正文，历史表只记录元数据。
- 8010 看板通过只读 API 展示缓存摘要、条目、刷新状态和请求事件；不提供再次请求动作，也不展示 query 正文或缓存正文。
