#!/bin/sh
set -eu

REPO="Gold-Farmer/rmux"
BIN_NAME="rmuxd"
SERVICE_LABEL="com.goldfarmer.rmuxd"

need_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "Error: required command '$1' not found." >&2
    exit 1
  fi
}

UNINSTALL="${RMUXD_UNINSTALL:-${RTD_UNINSTALL:-0}}"
NO_AUTOSTART="${RMUXD_NO_AUTOSTART:-${RTD_NO_AUTOSTART:-0}}"
for arg in "$@"; do
  case "$arg" in
    --uninstall) UNINSTALL=1 ;;
    --no-autostart) NO_AUTOSTART=1 ;;
  esac
done

OS=$(uname -s | tr '[:upper:]' '[:lower:]')
case "$OS" in
  linux|darwin) ;;
  *)
    echo "Error: unsupported OS '$OS' (only linux and darwin are supported)." >&2
    exit 1
    ;;
esac

RAW_ARCH=$(uname -m)
case "$RAW_ARCH" in
  x86_64|amd64) ARCH="amd64" ;;
  aarch64|arm64) ARCH="arm64" ;;
  *)
    echo "Error: unsupported architecture '$RAW_ARCH' (only amd64 and arm64 are supported)." >&2
    exit 1
    ;;
esac

remove_autostart() {
  if [ "$OS" = "linux" ]; then
    if command -v systemctl >/dev/null 2>&1; then
      systemctl --user disable --now rmuxd.service 2>/dev/null || true
      rm -f "${HOME}/.config/systemd/user/rmuxd.service"
      systemctl --user daemon-reload 2>/dev/null || true
      if [ "$(id -u)" -eq 0 ] && [ -f /etc/systemd/system/rmuxd.service ]; then
        systemctl disable --now rmuxd.service 2>/dev/null || true
        rm -f /etc/systemd/system/rmuxd.service
        systemctl daemon-reload 2>/dev/null || true
      fi
    fi
  elif [ "$OS" = "darwin" ]; then
    PLIST="${HOME}/Library/LaunchAgents/${SERVICE_LABEL}.plist"
    if [ -f "$PLIST" ]; then
      UID_NUM=$(id -u)
      launchctl bootout "gui/${UID_NUM}/${SERVICE_LABEL}" 2>/dev/null \
        || launchctl unload -w "$PLIST" 2>/dev/null || true
      rm -f "$PLIST"
    fi
  fi
}

if [ "$UNINSTALL" = "1" ]; then
  remove_autostart
  for p in "${INSTALL_DIR:-/usr/local/bin}/${BIN_NAME}" "/usr/local/bin/${BIN_NAME}" "${HOME}/.local/bin/${BIN_NAME}"; do
    if [ -f "$p" ]; then
      if [ -w "$(dirname "$p")" ]; then
        rm -f "$p"
      elif command -v sudo >/dev/null 2>&1; then
        sudo rm -f "$p"
      fi
      echo "Removed $p"
    fi
  done
  echo "Uninstalled ${BIN_NAME} and disabled auto-start."
  exit 0
fi

need_cmd curl
need_cmd tar

if [ -n "${RMUXD_VERSION:-${RTD_VERSION:-}}" ]; then
  TAG="${RMUXD_VERSION:-${RTD_VERSION}}"
else
  TAG=$(curl -fsSL "https://api.github.com/repos/${REPO}/releases/latest" \
    | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' \
    | head -n 1)
  if [ -z "$TAG" ]; then
    echo "Error: failed to determine latest release tag from GitHub." >&2
    exit 1
  fi
fi

VER="${TAG#v}"
ARCHIVE="${BIN_NAME}_${VER}_${OS}_${ARCH}.tar.gz"
BASE_URL="https://github.com/${REPO}/releases/download/${TAG}"

TMPDIR=$(mktemp -d)
trap 'rm -rf "$TMPDIR"' EXIT

echo "Downloading ${ARCHIVE} (${TAG})..."
curl -fsSL "${BASE_URL}/${ARCHIVE}" -o "${TMPDIR}/${ARCHIVE}"
curl -fsSL "${BASE_URL}/checksums.txt" -o "${TMPDIR}/checksums.txt"

EXPECTED=$(grep "  ${ARCHIVE}\$" "${TMPDIR}/checksums.txt" | awk '{print $1}')
if [ -z "$EXPECTED" ]; then
  echo "Error: checksum entry for ${ARCHIVE} not found in checksums.txt." >&2
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  ACTUAL=$(sha256sum "${TMPDIR}/${ARCHIVE}" | awk '{print $1}')
elif command -v shasum >/dev/null 2>&1; then
  ACTUAL=$(shasum -a 256 "${TMPDIR}/${ARCHIVE}" | awk '{print $1}')
else
  echo "Error: neither sha256sum nor shasum found to verify checksum." >&2
  exit 1
fi

if [ "$EXPECTED" != "$ACTUAL" ]; then
  echo "Error: checksum mismatch for ${ARCHIVE} (expected ${EXPECTED}, got ${ACTUAL})." >&2
  exit 1
fi

tar -xzf "${TMPDIR}/${ARCHIVE}" -C "${TMPDIR}"

INSTALL_DIR="${INSTALL_DIR:-/usr/local/bin}"
if [ -w "$INSTALL_DIR" ] || { [ ! -e "$INSTALL_DIR" ] && [ -w "$(dirname "$INSTALL_DIR")" ]; }; then
  mkdir -p "$INSTALL_DIR"
  install -m 0755 "${TMPDIR}/${BIN_NAME}" "${INSTALL_DIR}/${BIN_NAME}"
elif command -v sudo >/dev/null 2>&1; then
  sudo mkdir -p "$INSTALL_DIR"
  sudo install -m 0755 "${TMPDIR}/${BIN_NAME}" "${INSTALL_DIR}/${BIN_NAME}"
else
  INSTALL_DIR="${HOME}/.local/bin"
  mkdir -p "$INSTALL_DIR"
  install -m 0755 "${TMPDIR}/${BIN_NAME}" "${INSTALL_DIR}/${BIN_NAME}"
  echo "Note: installed to ${INSTALL_DIR}; make sure it is in your PATH."
fi

BIN_PATH="${INSTALL_DIR}/${BIN_NAME}"
echo "Installed ${BIN_NAME} to ${BIN_PATH}"
"${BIN_PATH}" --version || true

ensure_env_file() {
  ENV_DIR="$1"
  ENV_FILE="$2"
  mkdir -p "$ENV_DIR"
  if [ ! -f "$ENV_FILE" ]; then
    umask 077
    {
      echo "# RemoteTmux (rmuxd) environment configuration"
      echo "# Uncomment or edit variables below, then restart the rmuxd service."
      if [ -n "${RTMUX_TOKEN:-}" ]; then
        printf 'RTMUX_TOKEN=%s\n' "$RTMUX_TOKEN"
      else
        echo "# RTMUX_TOKEN=your-shared-secret"
      fi
      if [ -n "${RTMUX_HUB:-}" ]; then
        printf 'RTMUX_HUB=%s\n' "$RTMUX_HUB"
      else
        echo "# RTMUX_HUB=http://hub-host:7681"
      fi
      if [ -n "${RTMUX_LISTEN:-}" ]; then
        printf 'RTMUX_LISTEN=%s\n' "$RTMUX_LISTEN"
      else
        echo "# RTMUX_LISTEN=0.0.0.0:7681"
      fi
      if [ -n "${RTMUX_DISCOVER:-}" ]; then
        printf 'RTMUX_DISCOVER=%s\n' "$RTMUX_DISCOVER"
      else
        echo "# RTMUX_DISCOVER=1 (enabled by default; set to 0 to disable)"
      fi
    } > "$ENV_FILE"
    chmod 600 "$ENV_FILE"
    echo "Created config file: ${ENV_FILE}"
  fi
}

setup_autostart_linux() {
  if ! command -v systemctl >/dev/null 2>&1; then
    echo "Note: systemctl not found; skipping Linux auto-start setup."
    return
  fi

  if systemctl --user show-environment >/dev/null 2>&1; then
    ENV_DIR="${HOME}/.config/rmuxd"
    ENV_FILE="${ENV_DIR}/env"
    ensure_env_file "$ENV_DIR" "$ENV_FILE"

    UNIT_DIR="${HOME}/.config/systemd/user"
    UNIT_FILE="${UNIT_DIR}/rmuxd.service"
    mkdir -p "$UNIT_DIR"
    cat > "$UNIT_FILE" <<EOF
[Unit]
Description=RemoteTmux Daemon (rmuxd) - Lightweight tmux Control Mode Gateway
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
EnvironmentFile=-%h/.config/rmuxd/env
ExecStart=${BIN_PATH}
Restart=on-failure
RestartSec=3

[Install]
WantedBy=default.target
EOF
    systemctl --user daemon-reload
    systemctl --user enable rmuxd.service
    systemctl --user restart rmuxd.service
    if command -v loginctl >/dev/null 2>&1 && [ -n "${USER:-}" ]; then
      loginctl enable-linger "$USER" 2>/dev/null || true
    fi
    echo "Auto-start enabled via systemd user service: ${UNIT_FILE}"
    echo "Manage with: systemctl --user status|restart|stop rmuxd"
  elif [ "$(id -u)" -eq 0 ]; then
    ENV_DIR="/etc/rmuxd"
    ENV_FILE="${ENV_DIR}/env"
    ensure_env_file "$ENV_DIR" "$ENV_FILE"

    UNIT_FILE="/etc/systemd/system/rmuxd.service"
    cat > "$UNIT_FILE" <<EOF
[Unit]
Description=RemoteTmux Daemon (rmuxd) - Lightweight tmux Control Mode Gateway
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
EnvironmentFile=-/etc/rmuxd/env
ExecStart=${BIN_PATH}
Restart=on-failure
RestartSec=3

[Install]
WantedBy=multi-user.target
EOF
    systemctl daemon-reload
    systemctl enable rmuxd.service
    systemctl restart rmuxd.service
    echo "Auto-start enabled via systemd system service: ${UNIT_FILE}"
    echo "Manage with: systemctl status|restart|stop rmuxd"
  else
    echo "Note: systemd user session is not active; skipping auto-start setup."
    echo "You can start manually or enable later with: systemctl --user enable rmuxd"
  fi
}

setup_autostart_macos() {
  ENV_DIR="${HOME}/.config/rmuxd"
  ENV_FILE="${ENV_DIR}/env"
  ensure_env_file "$ENV_DIR" "$ENV_FILE"

  AGENT_DIR="${HOME}/Library/LaunchAgents"
  PLIST="${AGENT_DIR}/${SERVICE_LABEL}.plist"
  LOG_DIR="${HOME}/Library/Logs/rmuxd"
  mkdir -p "$AGENT_DIR" "$LOG_DIR"

  cat > "$PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>${SERVICE_LABEL}</string>
  <key>ProgramArguments</key>
  <array>
    <string>/bin/sh</string>
    <string>-c</string>
    <string>if [ -f "\$HOME/.config/rmuxd/env" ]; then while IFS= read -r line || [ -n "\$line" ]; do case "\$line" in ""|\#*) continue ;; *=*) ;; *) continue ;; esac; k=\${line%%=*}; v=\${line#*=}; case "\$k" in ""|[0-9]*|*[!A-Za-z0-9_]*) continue ;; esac; case "\$v" in \'*\') v=\${v#\'}; v=\${v%\'} ;; \"*\") v=\${v#\"}; v=\${v%\"}; v=\$(printf '%s' "\$v" | sed 's/\\\\\"/"/g; s/\\\\\\\\/\\\\/g') ;; esac; export "\$k=\$v"; done &lt; "\$HOME/.config/rmuxd/env"; fi; exec "${BIN_PATH}"</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key>
    <string>/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin</string>
  </dict>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>StandardOutPath</key>
  <string>${LOG_DIR}/rmuxd.stdout.log</string>
  <key>StandardErrorPath</key>
  <string>${LOG_DIR}/rmuxd.stderr.log</string>
</dict>
</plist>
EOF

  UID_NUM=$(id -u)
  launchctl bootout "gui/${UID_NUM}/${SERVICE_LABEL}" 2>/dev/null \
    || launchctl unload -w "$PLIST" 2>/dev/null || true
  if launchctl bootstrap "gui/${UID_NUM}" "$PLIST" 2>/dev/null; then
    launchctl kickstart -k "gui/${UID_NUM}/${SERVICE_LABEL}" 2>/dev/null || true
  else
    launchctl load -w "$PLIST" 2>/dev/null || true
  fi
  echo "Auto-start enabled via macOS LaunchAgent: ${PLIST}"
  echo "Logs: ${LOG_DIR}/rmuxd.stdout.log"
}

if [ "$NO_AUTOSTART" != "1" ]; then
  if [ "$OS" = "linux" ]; then
    setup_autostart_linux
  elif [ "$OS" = "darwin" ]; then
    setup_autostart_macos
  fi
fi
