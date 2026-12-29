# RemoteTmux (`rmuxd`)

An ultra-lightweight remote gateway built directly on **`tmux` Control Mode (`tmux -C`)**. On startup, `rmuxd` automatically discovers every live local `tmux` server, screens and filters agent output, handles routine prompts automatically, and streams terminal I/O and alerts to a built-in Web / iPad PWA client—purpose-built for managing dozens of coding agents across multiple Linux and macOS machines.

## Quick Install (Linux & macOS)

```bash
curl -fsSL https://raw.githubusercontent.com/Gold-Farmer/rmux/main/scripts/install.sh | sh
```

Or download packages (`.deb`, `.rpm`, `.pkg`, `.tar.gz`) directly from [GitHub Releases](https://github.com/Gold-Farmer/rmux/releases/latest).

## Key Features

- **Zero-Config Auto-Discovery**: Running `rmuxd` automatically scans `$TMUX_TMPDIR/tmux-<uid>/` (default `/tmp/tmux-<uid>/`) for live `tmux` server sockets (probing via Unix sockets to skip stale files), attaches to new servers as they appear, and cleans up exited ones. Optional `-L` / `-S` flags pin a specific server.
- **No PTY, No Polling**: Uses `tmux -C attach-session -f ignore-size` to receive real-time `%output` and topology events directly from the `tmux` server with near-zero CPU use when idle.
- **Terminal sizing** preserves the tmux `window-size` policy during Web auto-resize. When the last browser that resized a window disconnects, rmuxd restores its previous dimensions unless another client changed them. If an older version left a window in `manual` mode, close the old Web terminals and run `tmux set-window-option -u window-size` inside that window to inherit the global policy.
- **Screen → Filter → Auto-Handle → Forward**:
  - **Screen**: Debounces `%output` pauses to detect permission requests (Codex, Claude Code, Antigravity, generic prompts), errors, and questions, with optional OpenAI-compatible LLM classification.
  - **Filter**: Ignore noisy sessions via `--ignore-sessions <regex>` or dynamic rules (`action: "ignore"`).
  - **Auto-Handle**: Automatically reply to trusted prompts via custom rules (`action: "reply"` with deduplication).
  - **Forward**: Streams raw `%output` bytes over `/ws/terminal` and forwards keystrokes via `send-keys -H`; pushes real-time status & alerts over `/ws/events`, `/ws/alerts`, and `/api/alerts/stream` (SSE).
- **Stateless On-Demand Standby Hub**: Every `rmuxd` node starts in lightweight Standby Hub mode by default (zero extra flags). When a user opens the Web UI or hits a Hub API on any node, it automatically wakes up to aggregate peer sessions and host metrics, and returns to standby after 5 minutes of inactivity.
- **Multi-Host Monitoring & Weak-Network Resilience**: Built-in Hub ↔ Peer WebSocket heartbeat & offline alerts, host CPU/memory/disk resource exhaustion alerts, terminal output coalescing, quick-reply history, and client-side session pinning.
- **Side-by-side terminals** — In the terminal view, click **左右分屏** and choose another session for the right side. Click either terminal to direct keyboard input and quick replies there. Drag the divider to adjust the widths or double-click to reset. The **×** button closes only that view and keeps the tmux session running.
- **Single Static Binary**: Only one third-party Go dependency (`gorilla/websocket`), with the Web UI embedded directly into the `rmuxd` binary.

---

## Installation

### Option 1: One-Line Install Script (Linux & macOS, with Auto-Start on Boot)

```bash
curl -fsSL https://raw.githubusercontent.com/Gold-Farmer/rmux/main/scripts/install.sh | sh
```

The script automatically:
1. Detects your OS (`linux` / `darwin`) and architecture (`amd64` / `arm64`), downloads the latest GitHub Release archive, verifies its SHA-256 checksum against `checksums.txt`, and installs `rmuxd` to `/usr/local/bin/rmuxd` (falling back to `~/.local/bin/rmuxd` if non-root without `sudo`).
2. Creates `~/.config/rmuxd/env` (`0600`) if it does not already exist. You can pre-populate configuration during installation:
   ```bash
   curl -fsSL https://raw.githubusercontent.com/Gold-Farmer/rmux/main/scripts/install.sh | \
     RTMUX_TOKEN="shared-secret" RTMUX_HUB="http://<hub-ip>:7681" sh
   ```
3. Configures and starts automatic boot-time startup:
   - **Linux**: Installs and enables `~/.config/systemd/user/rmuxd.service`, restarts it on upgrades, and enables `loginctl enable-linger` so it starts on boot without login (falls back to `/etc/systemd/system/rmuxd.service` when run as `root` without a user systemd session).
   - **macOS**: Installs and loads `~/Library/LaunchAgents/com.goldfarmer.rmuxd.plist` (`RunAtLoad` + `KeepAlive`), safely loading `~/.config/rmuxd/env` on launch.

**Installer options**:
- Install binary only (skip auto-start):
  ```bash
  curl -fsSL https://raw.githubusercontent.com/Gold-Farmer/rmux/main/scripts/install.sh | sh -s -- --no-autostart
  ```
- Install a specific release version:
  ```bash
  curl -fsSL https://raw.githubusercontent.com/Gold-Farmer/rmux/main/scripts/install.sh | RMUXD_VERSION=v0.1.1 sh
  ```
- Uninstall binary and remove auto-start service:
  ```bash
  curl -fsSL https://raw.githubusercontent.com/Gold-Farmer/rmux/main/scripts/install.sh | sh -s -- --uninstall
  ```

### Option 2: Download Packages from GitHub Releases

Download prebuilt packages from [GitHub Releases](https://github.com/Gold-Farmer/rmux/releases):

- **Debian / Ubuntu (`.deb`)**:
  ```bash
  sudo dpkg -i rmuxd_<version>_linux_amd64.deb   # or arm64.deb
  # Optional: enable user-level systemd service (reads ~/.config/rmuxd/env)
  systemctl --user enable --now rmuxd
  ```
- **Fedora / RHEL / Rocky (`.rpm`)**:
  ```bash
  sudo rpm -Uvh rmuxd_<version>_linux_amd64.rpm  # or arm64.rpm
  ```
- **macOS Universal Installer (`.pkg`, Apple Silicon + Intel)**:
  - Download and open `rmuxd_<version>_darwin_universal.pkg` to install `/usr/local/bin/rmuxd` and the LaunchAgent template `/usr/local/share/rmuxd/com.goldfarmer.rmuxd.plist`.
  - Or install from the terminal:
    ```bash
    sudo installer -pkg rmuxd_<version>_darwin_universal.pkg -target /
    ```
- **Universal Tarballs (`.tar.gz`)**: Available for `linux/amd64`, `linux/arm64`, `darwin/amd64`, and `darwin/arm64`, verified with `checksums.txt`.

### Option 3: Build from Source

Requires Go 1.24+ and `tmux`:

```bash
go build -o rmuxd ./cmd/rmuxd
./rmuxd --version
```

---

## Usage

### 1. Single-Machine Quick Start

Start `rmuxd` with zero flags:

```bash
rmuxd
```

`rmuxd` listens on `0.0.0.0:7681` with **no auth token by default** (ideal inside a private NetBird / Tailscale / WireGuard network). Open `http://<host>:7681` in your browser or iPad and you will immediately see all active `tmux` sessions—no login required.

To enable authentication, pass `--token <secret>` (or set `RTMUX_TOKEN`). When two `rmuxd` nodes connect:
- **Neither has a token** → connects directly with no token.
- **One has a token, the other does not** → connects and **automatically syncs the token** to the tokenless node.
- **Both have tokens** → tokens **must match** (mismatched tokens are rejected with `401`).

### 2. Multi-Machine Cluster (Hub + Worker Nodes)

Run `rmuxd` on every machine you want to monitor, then connect them using any of the three methods below. Once connected, you only need to open the Web UI on your Hub node to view all remote sessions (prefixed with `@<node>/`), monitor CPU/memory/disk metrics, and receive attention alerts:

- **Method A — Worker Auto-Registration (recommended for NetBird / Tailscale / WireGuard)**:
  ```bash
  # Hub node (no flags required; add --token "shared-secret" to protect the cluster):
  rmuxd

  # Any worker node (Linux or macOS; auto-syncs token if Hub has one):
  rmuxd --hub "http://<hub-ip>:7681"
  ```
- **Method B — Zero-Config LAN Auto-Discovery (enabled by default)**:
  ```bash
  # Enabled by default on UDP :7682 (disable with --discover=false or RTMUX_DISCOVER=0):
  rmuxd
  ```
  To split machines into multiple clusters, set a different cluster token per group via `--token`, Web UI, or HTTP API (`PUT /api/auth/token`, persisted to `~/.config/rmuxd/token` with `0600` permissions):
  ```bash
  curl -X PUT http://<host>:7681/api/auth/token \
    -H "Content-Type: application/json" \
    -d '{"token":"cluster-a-secret"}'
  ```
- **Method C — Explicit Peer List**:
  ```bash
  rmuxd \
    --listen 0.0.0.0:7681 \
    --token "hub-secret" \
    --peers "gpu1=http://100.64.0.2:7681?token=tok1,mac1=http://100.64.0.3:7681?token=tok2" \
    --peers-file ./peers.json \
    --ignore-sessions "^(logs|monitor)-" \
    --rules ./rules.json
  ```

### 3. Managing the Auto-Start Service

Edit `~/.config/rmuxd/env` to configure `RTMUX_TOKEN`, `RTMUX_HUB`, `RTMUX_LISTEN`, or `RTMUX_DISCOVER`, then restart the service:

- **Linux (`systemd --user`)**:
  ```bash
  systemctl --user status rmuxd
  systemctl --user restart rmuxd
  journalctl --user -u rmuxd -f
  ```
- **macOS (`LaunchAgent`)**:
  ```bash
  launchctl kickstart -k gui/$(id -u)/com.goldfarmer.rmuxd
  tail -f ~/Library/Logs/rmuxd/rmuxd.stderr.log
  ```

### 4. Custom Filter & Auto-Reply Rules (`rules.json`)

```json
[
  {
    "id": "ignore-dev-server",
    "name": "Ignore local log tailers",
    "enabled": true,
    "command_regex": "^(tail|vite|webpack)$",
    "pattern": ".*",
    "action": "ignore"
  },
  {
    "id": "auto-continue-pager",
    "name": "Auto-advance pagers",
    "enabled": true,
    "pattern": "--More--|Press any key to continue",
    "action": "reply",
    "reply_key": "Space"
  }
]
```

---

### 5. AI account usage (optional)

Set `RTMUX_AI_ACCOUNTS=auto` on each participating daemon to query the installed Codex, Claude Code and Antigravity CLIs as the daemon user. Make sure the binaries are on its PATH. Open **节点** to see the result. Sampling runs in the background on account requests, at most once every five minutes. The first response may arrive before sampling finishes.

To set account labels and expiry dates, point `RTMUX_AI_ACCOUNTS` at an absolute JSON file path on each node. Configure the login used by each AI service on that node.

```json
[
  {"provider":"codex","label":"Work","home":"/home/me/.codex-work","expires_on":"2027-03-01"},
  {"provider":"claude","status_file":"/home/me/.config/rmuxd/claude-week.json"},
  {"provider":"agy","label":"Office"}
]
```

- Optional `home` sets CODEX_HOME, CLAUDE_CONFIG_DIR or HOME for the respective CLI. Codex reads the seven-day window from the app server. Claude uses `auth status` for identity. For Claude usage, have the [Claude Code status line](https://code.claude.com/docs/en/statusline) save only `.rate_limits.seven_day` as JSON to the profile's status file. Use a separate file per account.
- The dashboard groups online nodes by AI service and hashed account identity. Each account lists its nodes and shows the most recent valid weekly reading once. Antigravity uses `agy login --status` for identity and `agy usage --json` for quotas. If the CLI cannot identify a login but returns usage, set a shared `account_ref` on nodes using that login. Display labels do not affect identity.
- Reset times use the browser's timezone. Subscription expiry is optional and manually supplied via `expires_on`. Missing values appear as unknown.
- The feature defaults to off. The CLIs may contact their services. Anyone with access to `/api/ai/accounts` can see labels, stable hashed identifiers, plans, quotas and dates. Keep labels non-sensitive.

## Transport Security (TLS 1.3 & MITM Protection)

Terminal traffic can carry credentials, API keys, and source code. **Never expose plaintext HTTP on untrusted networks**—run inside a VPN (NetBird / Tailscale / WireGuard) or enable built-in TLS 1.3:

1. **Enable Built-In TLS 1.3 (HTTPS / WSS)**:
   ```bash
   # Auto-generate and persist an ECDSA P-256 certificate (prints SHA-256 pin):
   rmuxd --tls-auto --token "your-secret"

   # Or use your own certificate (Let's Encrypt / Tailscale cert):
   rmuxd --tls-cert /path/to/fullchain.pem --tls-key /path/to/privkey.pem --token "your-secret"
   ```
2. **Mutual Hub ↔ Peer Certificate Trust**:
   - **1:1 Fingerprint Pinning**: When using `--tls-auto`, pin each side's printed `TLS SHA-256 Pin` on the other side via `--tls-pin "<sha256-hex>"`.
   - **Multi-Node Cluster (Shared Private CA)**: Sign each node's certificate (with matching IP/DNS SANs) using a shared private CA, and pass `--tls-cert`, `--tls-key`, and `--tls-ca /path/to/ca.pem` on all nodes.
3. **Browser & WebSocket Hardening**:
   - Web login (`POST /api/auth/login`) issues an `HttpOnly; SameSite=Strict; Secure` cookie so tokens never appear in WebSocket URLs.
   - Same-origin `CheckOrigin` enforcement plus `Cache-Control: no-store`, `Referrer-Policy: no-referrer`, and `X-Frame-Options: DENY`.

---

## HTTP / WebSocket API

All `/api/*` endpoints (except `/api/health`) and `/ws/*` endpoints require `Authorization: Bearer <token>`, a login session cookie, or `?token=<token>`.

| Endpoint | Description |
| --- | --- |
| `GET /api/health` | Health check (`service: "rtd"`, `mode: "tmux-control-mode"`, `hub_mode`, `auth_required`) |
| `PUT /api/auth/token` | Update and persist the node's cluster auth token (`~/.config/rmuxd/token`, `0600`) |
| `GET /api/ai/accounts` | [AI accounts and weekly limits](AI_ACCOUNTS_API.md) across the Hub and peers. Optional `scope=local` and `provider` filters (`codex`, `claude`, `agy`) |
| `GET /api/nodes` | List Hub and peer nodes with session counts and CPU/memory/disk/network metrics |
| `GET /api/panes` | List all aggregated `tmux` panes sorted by urgency |
| `GET /api/sessions` | [Sessions, nodes, AI providers and accounts](AI_ACCOUNTS_API.md#session-attribution). Filter by `node`, `provider`, `account_id` or `scope`. |
| `POST /api/sessions` | Create a `tmux` session on the local or a target node `{node, name, dir, command}` |
| `POST /api/sessions/rename` | Rename the focused session with the **改名** toolbar button or send `{"old_name":"dev","name":"work"}`. Optional `node` and `socket` select the tmux server. Use the exact current name and a different new name. Success returns `{"ok":true,"name":"work"}`. |
| `DELETE /api/sessions/{name}` | Kill a `tmux` session |
| `POST /api/panes/{id}/send` | Send text or keys to a pane `{text, enter, key}` |
| `POST /api/panes/{id}/analyze` | Trigger immediate LLM classification for a pane |
| `GET /api/panes/{id}/capture?lines=100` | Capture plain-text pane history via Control Mode |
| `GET / POST / DELETE /api/rules` | Manage filter and auto-reply rules |
| `GET / POST / DELETE /api/peers` | Manage remote peer nodes aggregated by the Hub |
| `GET /api/alerts?unread=1&limit=50` | Query alerts (`needs_attention`, `error`, `new_text`, `auto_handled`) and unread count |
| `POST /api/alerts/{id}/ack` / `ack-all` | Acknowledge one, all, or per-pane alerts |
| `GET / PUT /api/alerts/config` | Read/update notification policy (`notify_on_new_text`, `cooldown_seconds`, `min_new_chars`) |
| `GET /api/alerts/stream` | Server-Sent Events (SSE) alert stream |
| `GET /ws/alerts` | Standalone WebSocket alert channel (`init` / `alert` / `ack` / `config`) |
| `GET /ws/events` | Real-time aggregated pane snapshot & event stream |
| `GET /ws/terminal?target=%<pane_id>` | Real-time Control Mode `%output` and `send-keys -H` terminal stream |

---

## Publishing a Release

Push a `v*` tag (or trigger the **Release** workflow manually in GitHub Actions):

```bash
git tag -a v0.1.0 -m "Release v0.1.0"
git push origin v0.1.0
```

GitHub Actions automatically runs `go vet` and `go test -race`, builds Linux (`.deb`, `.rpm`, `.tar.gz`) and macOS (Universal `.pkg`, `.tar.gz`) packages, attaches `install.sh` and `checksums.txt`, and publishes the GitHub Release.
