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

## 安装

### 方式 A：一键脚本（Linux / macOS，自动下载校验并配置开机自启）

```bash
curl -fsSL https://raw.githubusercontent.com/Gold-Farmer/rmux/main/scripts/install.sh | sh
```

脚本会自动完成：
1. 识别系统（Linux / macOS）与架构（`amd64` / `arm64`），从 GitHub Releases 下载并校验 SHA-256，安装 `rtd` 到 `/usr/local/bin/rtd`；
2. 生成配置文件 `~/.config/rtd/env`（支持在安装时直接传入 `RTMUX_TOKEN`、`RTMUX_HUB`、`RTMUX_LISTEN`、`RTMUX_DISCOVER`）：
   ```bash
   curl -fsSL https://raw.githubusercontent.com/Gold-Farmer/rmux/main/scripts/install.sh | \
     RTMUX_TOKEN="shared-secret" RTMUX_HUB="http://<中心IP>:7681" sh
   ```
3. 自动配置并启动开机自启服务：
   - **Linux**：安装并启用用户级 systemd 服务 `~/.config/systemd/user/rtd.service`（同时尝试开启 `loginctl enable-linger`，无需登录即可开机自启；root 无 user session 时自动回落 `/etc/systemd/system/rtd.service`）；
   - **macOS**：安装并加载 LaunchAgent `~/Library/LaunchAgents/com.goldfarmer.rtd.plist`（登录后自动常驻并在异常退出时自动拉起）。
4. 可选参数：
   - 仅安装二进制、不配置自启：`curl -fsSL https://raw.githubusercontent.com/Gold-Farmer/rmux/main/scripts/install.sh | sh -s -- --no-autostart`
   - 一键卸载并移除自启：`curl -fsSL https://raw.githubusercontent.com/Gold-Farmer/rmux/main/scripts/install.sh | sh -s -- --uninstall`

### 方式 B：从 GitHub Releases 下载安装包

前往 [Releases](https://github.com/Gold-Farmer/rmux/releases) 下载对应平台安装包：

- **Debian / Ubuntu (`.deb`)**：
  ```bash
  sudo dpkg -i rtd_<version>_linux_amd64.deb   # 或 arm64.deb
  # 可选：启用用户级 systemd 自启（环境变量可放在 ~/.config/rtd/env）
  systemctl --user enable --now rtd
  ```
- **Fedora / RHEL / Rocky (`.rpm`)**：
  ```bash
  sudo rpm -Uvh rtd_<version>_linux_amd64.rpm  # 或 arm64.rpm
  ```
- **macOS (`.pkg`，Apple Silicon + Intel 通用)**：
  - 下载 `rtd_<version>_darwin_universal.pkg` 安装到 `/usr/local/bin/rtd`（同时附带 LaunchAgent 模板 `/usr/local/share/rtd/com.goldfarmer.rtd.plist`）。
- **通用压缩包 (`.tar.gz`)**：支持 `linux/amd64`、`linux/arm64`、`darwin/amd64`、`darwin/arm64`，所有制品均附带 `checksums.txt`。

> **发布新版本**：推送 `v*` 标签（例如 `git tag v0.1.0 && git push origin v0.1.0`）或在 GitHub Actions 中手动触发 `Release` workflow，即会自动构建并发布 Linux `.deb`/`.rpm`/`.tar.gz` 与 macOS Universal `.pkg`/`.tar.gz`。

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

> **Hub 多机汇总说明**：中心节点通过 `--hub` 自动注册、`--discover` 局域网 UDP 发现、`--peers` 或网页端 ⚙️（`/api/peers`）汇总所有远端 `rtd`；客户端（Web / iPad / macOS）只需连接中心节点这一台机器，即可统一查看所有机器的 tmux 状态、接收「需干预」提醒并透明转发终端交互（远程 Pane ID 自动带 `@<node>/` 前缀）。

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

## 传输安全（防窃听与防中间人）

终端流量可能包含密码、API Key 与代码，**切勿在公网或不受信网络直接裸跑明文 HTTP**：

1. **开启内置 TLS 1.3（HTTPS / WSS）**：
   ```bash
   # 方式 A：一键自动生成并持久化 ECDSA P-256 证书（打印 SHA-256 指纹）
   ./rtd --tls-auto --token "your-secret"

   # 方式 B：使用自有证书（如 Let's Encrypt / Tailscale cert）
   ./rtd --tls-cert /path/to/fullchain.pem --tls-key /path/to/privkey.pem --token "your-secret"
   ```
2. **跨机 Hub ↔ Peer 双向证书信任（防 MITM）**：
   - **单台子机（1:1 双向指纹钉扎）**：`--tls-auto` 会在每台机器上各自生成独立自签证书并打印 `TLS SHA-256 Pin: <fp>`；**中心 Hub 与子机双方**都需通过 `--tls-pin` 钉扎对方指纹，否则注册虽能成功，但 Hub 回连子机时会被 TLS 校验拒绝：
     ```bash
     # 中心 Hub（钉扎子机指纹）：
     ./rtd --tls-auto --token "shared-secret" \
       --tls-pin "<子机的SHA-256指纹>"

     # 子机 Worker（钉扎中心 Hub 指纹）：
     ./rtd --tls-auto --token "shared-secret" \
       --hub "https://<中心IP>:7681" \
       --tls-pin "<中心机的SHA-256指纹>"
     ```
   - **多台子机（推荐共享私有 CA）**：`--tls-pin` 仅支持单个指纹；接入多台子机时，请用同一私有 CA 签发各节点证书（覆盖对应 IP/DNS SAN），并在 Hub 与所有子机上配置 `--tls-cert`、`--tls-key` 与 `--tls-ca /path/to/ca.pem`（或使用受系统信任的证书，如 Let's Encrypt / Tailscale cert）。
3. **无 URL Token 泄露 + 防 CSWSH**：
   - Web 客户端登录时调用 `POST /api/auth/login` 签发 `HttpOnly; SameSite=Strict; Secure` Cookie，WebSocket 连接不再把 `?token=` 放进 URL；
   - 默认仅允许同源 WebSocket（`CheckOrigin`），并附带 `Cache-Control: no-store`、`Referrer-Policy: no-referrer`、`X-Frame-Options: DENY`；
   - 配合 Tailscale / WireGuard / NetBird / SSH 隧道可实现双层加密。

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
| `GET /api/alerts?unread=1&limit=50` | **独立提醒 API**：查询提醒列表与未读数（支持 `new_text` / `needs_attention` / `error` / `auto_handled`） |
| `POST /api/alerts/{id}/ack` / `ack-all` | 标记单条或全部（或指定 `pane_id`）提醒已读 |
| `GET / PUT /api/alerts/config` | 实时读写提醒策略（`notify_on_new_text`、`cooldown_seconds`、`min_new_chars`、会话正则） |
| `GET /api/alerts/stream` | **SSE 实时提醒流**（`text/event-stream`，适合脚本/移动端/浏览器直接订阅） |
| `GET /ws/alerts` | **独立 WebSocket 提醒通道**（与终端流解耦，推送 `init` / `alert` / `ack` / `config`） |
| `GET /ws/events` | 实时推送终端状态快照（`snapshot`） |
| `GET /ws/terminal?target=%<pane_id>` | 纯 Control Mode `%output` 转发与 `send-keys -H` 字节转发 |
