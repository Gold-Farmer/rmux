# RemoteTmux (`rtd`)

架在 **`tmux server` Control Mode (`tmux -C`)** 之上的超轻量远程网关：启动后**自动发现本机所有存活的 tmux server 并挂载监听**，专注做 **信息筛选、过滤、直接处理与实时转发**，专为同时运行几十个 Coding Agent 的跨网络工作流设计。

## 架构特点（基于 tmux Control Mode）

- **启动即自动搜索与监听**：直接运行 `./rtd` 即可自动扫描 `$TMUX_TMPDIR/tmux-<uid>/`（默认 `/tmp/tmux-<uid>/`）下所有存活的 tmux server socket（用原生 Unix Socket 探测自动跳过残留死 socket），新启动或退出的 tmux server 也会自动挂载与清理；也支持可选 `-L` / `-S` 固定监听单个 server。

- **零 PTY、零定时轮询**：不拉起 `tmux attach` PTY，也不每秒 `fork/exec` 轮询 `capture-pane`；通过 `tmux -C attach-session -f ignore-size` 与 tmux server 保持轻量长连接，由 tmux server 实时推送 `%output` 与窗口/会话拓扑事件，静默时 CPU 接近 0%。
- **不干扰窗口尺寸**：使用 `-f ignore-size`，Web / iPad / macOS 多端同时查看同一个 session 时不会互相挤压尺寸。
- **筛选 → 过滤 → 直接处理 → 转发**：
  - **筛选**：`%output` 停顿防抖后自动检测 Agent 授权/确认/报错/提问，可选异步调用 OpenAI 兼容 LLM 精判（按内容 Hash 缓存）。
  - **过滤**：支持 `--ignore-sessions <regex>` 忽略噪音会话，或通过规则 API 配置 `action: "ignore"` 屏蔽指定模式。
  - **直接处理**：支持自定义规则 `action: "reply"` 对受信任的固定提示自动回复（带 Hash 去重防循环）。
  - **转发**：原始 `%output` 字节流直接转发给 `/ws/terminal`，客户端按键通过 `send-keys -H` 直传 tmux server；状态告警实时推送 `/ws/events`。
- **多主机聚合**：Web / iPad PWA 客户端支持同时接入多台远程机器的 `rtmuxd`，在一个面板中聚合管理几十个 remote session 并把「需干预」置顶。
- **极简依赖**：唯一第三方依赖仅 `gorilla/websocket`，单二进制部署。

## 快速开始

```bash
go build -o rtd ./cmd/rtd

# 零配置启动：自动发现并监听本机所有 tmux server
./rtd

# 方式 1（最省事，跨网段/Tailscale/NetBird 推荐）：子机主动注册到中心 Hub
# 中心机（无需配任何 --peers）：
./rtd --token "shared-secret"
# 任意其他机器（启动即自动向中心注册并保活）：
./rtd --token "shared-secret" --hub "http://<中心IP>:7681"

# 方式 2（同局域网零配置）：开启 UDP 自动发现（HMAC 验签，不传明文 Token）
# 局域网内所有机器跑同一条命令，连中心 IP 都不用写：
./rtd --token "shared-secret" --discover

# 方式 3（手工指定或持久化列表）：
./rtd \
  --listen 0.0.0.0:7681 \
  --token "hub-secret" \
  --peers "gpu1=http://100.64.0.2:7681?token=tok1,dev2=http://100.64.0.3:7681?token=tok2" \
  --peers-file ./peers.json \
  --ignore-sessions "^(logs|monitor)-" \
  --rules ./rules.json
```

> **Hub 多机汇总说明**：中心节点通过 `--hub` 自动注册、`--discover` 局域网 UDP 发现、`--peers` 或网页端 ⚙️（`/api/peers`）汇总所有远端 `rtd`；客户端（Web / iPad / macOS）只需连接中心节点这一台机器，即可统一查看所有机器的 tmux 状态、接收「需干预」提醒并透明转发终端交互（远程 Pane ID 自动带 `@<node>:` 前缀）。

### 自定义过滤 / 直接处理规则示例 (`rules.json`)

```json
[
  {
    "id": "ignore-dev-server",
    "name": "忽略本地日志窗口",
    "enabled": true,
    "command_regex": "^(tail|vite|webpack)$",
    "pattern": ".*",
    "action": "ignore"
  },
  {
    "id": "auto-continue-pager",
    "name": "自动跳过分页提示",
    "enabled": true,
    "pattern": "--More--|Press any key to continue",
    "action": "reply",
    "reply_key": "Space"
  }
]
```

## HTTP / WebSocket API

所有 `/api/*`（除 `/api/health`）和 `/ws/*` 均需 `Authorization: Bearer <token>` 或 `?token=<token>`。

| 端点 | 说明 |
| --- | --- |
| `GET /api/health` | 健康检查（返回 `mode: "tmux-control-mode"`） |
| `GET /api/panes` | 获取所有 tmux pane 及筛选状态（按紧急程度排序） |
| `POST /api/sessions` | 新建 tmux 会话 `{name, dir, command}` |
| `DELETE /api/sessions/{name}` | 结束 tmux 会话 |
| `POST /api/panes/{id}/send` | 向指定 pane 发送快捷文本或按键 `{text, enter, key}` |
| `POST /api/panes/{id}/analyze` | 触发 LLM 立即精判当前 pane |
| `GET /api/panes/{id}/capture?lines=100` | 通过 Control Mode 捕获 pane 纯文本 |
| `GET / POST / DELETE /api/rules` | 动态查询、添加/更新、删除过滤与自动处理规则 |
| `GET / POST / DELETE /api/peers` | Hub 模式：动态查询、添加、移除需要汇总的远端 `rtd` 机器 |
| `GET /ws/events` | 实时推送状态快照（`snapshot`）、需干预告警（`attention`）与自动处理日志（`auto_handled`） |
| `GET /ws/terminal?target=%<pane_id>` | 纯 Control Mode `%output` 转发与 `send-keys -H` 字节转发 |
