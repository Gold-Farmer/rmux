(() => {
  const state = {
    nodes: [],
    filter: "all",
    search: "",
    viewMode: localStorage.getItem("rtd_view") || "terminal", // "terminal" | "grid" | "nodes"
    selectedKey: null,
    newSessionHubNode: null,
    focusedNodeName: null,
    nodesMetricsTimer: null,
    hubNodesCache: {},
    requestedPaneID: null,
    fontSize: parseInt(localStorage.getItem("rtmux_font") || "14", 10),
    notifyEnabled: localStorage.getItem("rtmux_notify") === "1",
    humanOnlyAlerts: localStorage.getItem("rtd_alerts_human_only") !== "0",
    permissionQueue: [],
    dismissedPermissionIDs: new Set(),
    termWS: null,
    termReconnectTimer: null,
    termGen: 0,
    term: null,
    fitAddon: null,
    resizeObserver: null,
    autoResize: localStorage.getItem("rtd_auto_resize") !== "0",
    lastSentTermSize: null,
    lastTermResizeEligibility: null,
    lastReportedTermSize: null,
    lastObservedTermViewport: null,
    pendingTermResize: null,
    termRepaintTimer: null,
    termRepaintContext: null,
    termSupportsRepaint: false,
    termExpectedRepaintSnapshot: null,
    termDeferredRepaint: null,
    termBoundIdentity: null,
    termPassiveBinding: null,
    termHydrationReady: true,
    termHydrationFrames: [],
    cmdkIdx: 0,
    cmdkItems: [],
  };

  const termResizeDebouncer = TerminalGeometry.createResizeDebouncer(
    setTimeout, clearTimeout, 180,
    ({ ws, gen, paneID, dimensions }) => sendTerminalResizeNow(ws, gen, paneID, dimensions),
  );

  const els = {
    appShell: document.getElementById("app"),
    sidebar: document.getElementById("sidebar"),
    connDot: document.getElementById("conn-dot"),
    hostLabel: document.getElementById("host-label"),
    paneList: document.getElementById("pane-list"),
    searchInput: document.getElementById("search-input"),
    attentionSummary: document.getElementById("attention-summary"),
    attentionCountText: document.getElementById("attention-count-text"),
    cntAll: document.getElementById("cnt-all"),
    cntAtt: document.getElementById("cnt-att"),
    cntWait: document.getElementById("cnt-wait"),
    cntRun: document.getElementById("cnt-run"),
    cntIdle: document.getElementById("cnt-idle"),
    btnViewTerm: document.getElementById("btn-view-term"),
    btnViewGrid: document.getElementById("btn-view-grid"),
    btnViewNodes: document.getElementById("btn-view-nodes"),
    gridView: document.getElementById("grid-view"),
    gridContainer: document.getElementById("grid-container"),
    nodesView: document.getElementById("nodes-view"),
    nodesViewSummary: document.getElementById("nodes-view-summary"),
    nodesGridContainer: document.getElementById("nodes-grid-container"),
    btnRefreshNodes: document.getElementById("btn-refresh-nodes"),
    termView: document.getElementById("term-view"),
    btnActiveNode: document.getElementById("btn-active-node"),
    activeTarget: document.getElementById("active-target"),
    activeStatusBadge: document.getElementById("active-status-badge"),
    activeReason: document.getElementById("active-reason"),
    termEmpty: document.getElementById("terminal-empty"),
    termContainer: document.getElementById("terminal-container"),
    touchKeybar: document.getElementById("touch-keybar"),
    toastContainer: document.getElementById("toast-container"),
    btnCmdk: document.getElementById("btn-cmdk"),
    btnRules: document.getElementById("btn-rules"),
    btnNotify: document.getElementById("btn-notify"),
    alertBadge: document.getElementById("alert-badge"),
    alertsModal: document.getElementById("alerts-modal"),
    alertsFilterSummary: document.getElementById("alerts-filter-summary"),
    alertsList: document.getElementById("alerts-list"),
    btnBrowserNotify: document.getElementById("btn-browser-notify"),
    btnAckAll: document.getElementById("btn-ack-all"),
    btnClearAlerts: document.getElementById("btn-clear-alerts"),
    btnCloseAlerts: document.getElementById("btn-close-alerts"),
    cfgHumanOnly: document.getElementById("cfg-human-only"),
    cfgNewText: document.getElementById("cfg-new-text"),
    cfgAttention: document.getElementById("cfg-attention"),
    cfgCooldown: document.getElementById("cfg-cooldown"),
    btnSaveAlertCfg: document.getElementById("btn-save-alert-cfg"),
    permissionModal: document.getElementById("permission-modal"),
    permAgentBadge: document.getElementById("perm-agent-badge"),
    permTitle: document.getElementById("perm-title"),
    permQueueBadge: document.getElementById("perm-queue-badge"),
    permMeta: document.getElementById("perm-meta"),
    permBody: document.getElementById("perm-body"),
    permActions: document.getElementById("perm-actions"),
    btnPermLater: document.getElementById("btn-perm-later"),
    btnPermJump: document.getElementById("btn-perm-jump"),
    btnNewSession: document.getElementById("btn-new-session"),
    btnSettings: document.getElementById("btn-settings"),
    btnToggleSidebar: document.getElementById("btn-toggle-sidebar"),
    btnPinSession: document.getElementById("btn-pin-session"),
    btnAnalyze: document.getElementById("btn-analyze"),
    btnAutoResize: document.getElementById("btn-auto-resize"),
    btnFontDec: document.getElementById("btn-font-dec"),
    btnFontInc: document.getElementById("btn-font-inc"),
    btnToggleTouchbar: document.getElementById("btn-toggle-touchbar"),
    btnKillSession: document.getElementById("btn-kill-session"),
    quickReplyForm: document.getElementById("quick-reply-form"),
    quickReplyInput: document.getElementById("quick-reply-input"),
    quickReplyHistory: document.getElementById("quick-reply-history"),
    authModal: document.getElementById("auth-modal"),
    hubPeersList: document.getElementById("hub-peers-list"),
    hubPeerForm: document.getElementById("hub-peer-form"),
    clusterTokenForm: document.getElementById("cluster-token-form"),
    clusterTokenInput: document.getElementById("cluster-token-input"),
    peerNameInput: document.getElementById("peer-name-input"),
    peerUrlInput: document.getElementById("peer-url-input"),
    peerTokenInput: document.getElementById("peer-token-input"),
    nodesList: document.getElementById("nodes-list"),
    authForm: document.getElementById("auth-form"),
    nodeUrlInput: document.getElementById("node-url-input"),
    tokenInput: document.getElementById("token-input"),
    btnCloseAuth: document.getElementById("btn-close-auth"),
    rulesModal: document.getElementById("rules-modal"),
    rulesHostLabel: document.getElementById("rules-host-label"),
    rulesList: document.getElementById("rules-list"),
    ruleForm: document.getElementById("rule-form"),
    ruleName: document.getElementById("rule-name"),
    ruleAction: document.getElementById("rule-action"),
    rulePattern: document.getElementById("rule-pattern"),
    ruleSession: document.getElementById("rule-session"),
    ruleReplyFields: document.getElementById("rule-reply-fields"),
    ruleReplyText: document.getElementById("rule-reply-text"),
    ruleReplyKey: document.getElementById("rule-reply-key"),
    btnCloseRules: document.getElementById("btn-close-rules"),
    cmdkModal: document.getElementById("cmdk-modal"),
    cmdkInput: document.getElementById("cmdk-input"),
    cmdkResults: document.getElementById("cmdk-results"),
    newSessionModal: document.getElementById("new-session-modal"),
    newSessionForm: document.getElementById("new-session-form"),
    newSessNode: document.getElementById("new-sess-node"),
    newSessName: document.getElementById("new-sess-name"),
    newSessDir: document.getElementById("new-sess-dir"),
    newSessDirList: document.getElementById("new-sess-dir-list"),
    newSessDirChips: document.getElementById("new-sess-dir-chips"),
    newSessCmd: document.getElementById("new-sess-cmd"),
    btnCancelNew: document.getElementById("btn-cancel-new"),
  };

  function statusPriority(s) {
    if (s === "needs_attention") return 0;
    if (s === "error") return 1;
    if (s === "waiting_input") return 2;
    if (s === "running") return 3;
    return 4;
  }

  function statusLabel(s) {
    switch (s) {
      case "needs_attention": return "需干预";
      case "error": return "异常";
      case "waiting_input": return "等待输入";
      case "running": return "运行中";
      default: return "空闲";
    }
  }

  function formatUptime(sec) {
    const n = Number(sec || 0);
    if (!Number.isFinite(n) || n <= 0) return "";
    const d = Math.floor(n / 86400);
    const h = Math.floor((n % 86400) / 3600);
    const m = Math.floor((n % 3600) / 60);
    if (d > 0) return `${d}d ${h}h`;
    if (h > 0) return `${h}h ${m}m`;
    if (m > 0) return `${m}m`;
    return `${Math.floor(n)}s`;
  }

  function formatIdle(sec) {
    if (sec < 5) return "刚刚";
    if (sec < 60) return `${sec}s`;
    if (sec < 3600) return `${Math.floor(sec / 60)}m`;
    return `${Math.floor(sec / 3600)}h`;
  }

  function normalizeBaseURL(url) {
    const u = (url || "").trim().replace(/\/+$/, "");
    return u || location.origin;
  }

  function nodeWSURL(node, path) {
    const base = normalizeBaseURL(node.baseURL);
    const wsBase = base.replace(/^https:/, "wss:").replace(/^http:/, "ws:");
    return `${wsBase}${path}`;
  }

  function isSameOrigin(node) {
    return normalizeBaseURL(node.baseURL) === location.origin;
  }

  async function nodeAPI(node, path, opts = {}) {
    const { skipAuthModal = false, timeoutMs = 0, signal: externalSignal, ...fetchOpts } = opts;
    const base = normalizeBaseURL(node.baseURL);
    const headers = Object.assign({}, fetchOpts.headers || {});
    if (node.token) {
      headers.Authorization = `Bearer ${node.token}`;
    }
    if (fetchOpts.body && typeof fetchOpts.body !== "string") {
      headers["Content-Type"] = "application/json";
      fetchOpts.body = JSON.stringify(fetchOpts.body);
    }

    let controller = null;
    let timeoutTimer = null;
    let timedOut = false;
    let onExternalAbort = null;
    let signal = externalSignal;
    if ((timeoutMs > 0 || externalSignal) && typeof AbortController === "function") {
      controller = new AbortController();
      signal = controller.signal;
      if (externalSignal) {
        if (externalSignal.aborted) {
          controller.abort(externalSignal.reason);
        } else {
          onExternalAbort = () => controller.abort(externalSignal.reason);
          externalSignal.addEventListener("abort", onExternalAbort, { once: true });
        }
      }
      if (timeoutMs > 0) {
        timeoutTimer = setTimeout(() => {
          timedOut = true;
          controller.abort();
        }, timeoutMs);
      }
    }

    try {
      const reqOpts = Object.assign({ credentials: "same-origin" }, fetchOpts, { headers });
      if (signal) reqOpts.signal = signal;
      const res = await fetch(`${base}${path}`, reqOpts);
      if (res.status === 401) {
        node.connected = false;
        updateConnectionHeader();
        if (!skipAuthModal) showAuthModal();
        const err = new Error("unauthorized");
        err.status = 401;
        throw err;
      }
      const data = await res.json().catch((jsonErr) => {
        if (timedOut || (signal && signal.aborted)) throw jsonErr;
        return {};
      });
      if (!res.ok) {
        const err = new Error(data.error || `HTTP ${res.status}`);
        err.status = res.status;
        throw err;
      }
      return data;
    } catch (err) {
      if (timedOut) {
        const timeoutErr = new Error(`request timed out after ${timeoutMs}ms`);
        timeoutErr.name = "TimeoutError";
        throw timeoutErr;
      }
      throw err;
    } finally {
      if (timeoutTimer) clearTimeout(timeoutTimer);
      if (externalSignal && onExternalAbort) {
        externalSignal.removeEventListener("abort", onExternalAbort);
      }
    }
  }

  function showToast(title, body, kind = "info", onClick = null) {
    const t = document.createElement("div");
    t.className = `toast ${kind}`;
    t.innerHTML = `<div class="toast-title">${escapeHTML(title)}</div><div class="toast-body">${escapeHTML(body)}</div>`;
    if (onClick) {
      t.onclick = () => {
        onClick();
        t.remove();
      };
    }
    els.toastContainer.appendChild(t);
    setTimeout(() => t.remove(), 6000);
  }

  function saveNodesConfig() {
    const compact = state.nodes.map((n) => ({
      id: n.id,
      baseURL: n.baseURL,
      token: n.token,
    }));
    localStorage.setItem("rtmux_nodes", JSON.stringify(compact));
  }

  function createNodeState({ id, baseURL, token }) {
    const normalized = normalizeBaseURL(baseURL);
    return {
      id,
      baseURL: normalized,
      token: token || "",
      hostname: new URL(normalized).host,
      sockets: [],
      llmEnabled: false,
      connected: false,
      panes: [],
      ws: null,
      wsRetryTimer: null,
      retryTimer: null,
      retryAttempts: 0,
      connectGen: 0,
      alertsWS: null,
      alertsReconnectTimer: null,
      alertsInitialized: false,
      knownAlertIDs: new Set(),
      alerts: [],
      unreadAlerts: 0,
      alertConfig: null,
      removed: false,
    };
  }

  function isNodeActive(node) {
    return !!node && !node.removed && state.nodes.includes(node);
  }

  function disconnectNode(node) {
    node.removed = true;
    node.connected = false;
    node.connectGen = (node.connectGen || 0) + 1;
    clearNodeRetry(node);
    closeNodeWS(node);
    if (node.alertsReconnectTimer) {
      clearTimeout(node.alertsReconnectTimer);
      node.alertsReconnectTimer = null;
    }
    if (node.alertsWS) {
      const ws = node.alertsWS;
      node.alertsWS = null;
      if (ws._hb) ws._hb.stop();
      ws.onopen = null;
      ws.onmessage = null;
      ws.onerror = null;
      ws.onclose = null;
      try { ws.close(); } catch (_) {}
    }
    node.alertsInitialized = false;
    node.knownAlertIDs = new Set();
    node.alerts = [];
    node.unreadAlerts = 0;
    node.alertConfig = null;
    prunePermissionQueue((item) => item.node === node);
    delete hubNodesLastError[node.id];
    if (state.newSessionHubNode === node) {
      closeNewSessionModal();
    }
  }

  function loadNodesConfig() {
    const params = new URLSearchParams(location.search);
    const urlToken = params.get("token");
    const urlPane = params.get("pane");

    if (urlPane) {
      state.requestedPaneID = urlPane;
      params.delete("pane");
    }

    let saved = [];
    try {
      saved = JSON.parse(localStorage.getItem("rtmux_nodes") || "[]");
    } catch (_) {}

    if (saved.length === 0) {
      const legacy = localStorage.getItem("rtmux_token");
      if (legacy) {
        saved = [{ id: "local", baseURL: location.origin, token: legacy }];
      }
    }

    if (urlToken) {
      const existing = saved.find((n) => normalizeBaseURL(n.baseURL) === location.origin);
      if (existing) {
        existing.token = urlToken;
      } else {
        saved.unshift({ id: "local", baseURL: location.origin, token: urlToken });
      }
      params.delete("token");
    }

    if (urlToken || urlPane) {
      const clean = params.toString() ? `?${params.toString()}` : location.pathname;
      history.replaceState({}, "", clean);
    }

    state.nodes = saved.map((n, idx) => createNodeState({
      id: n.id || `node-${idx}-${Date.now()}`,
      baseURL: n.baseURL,
      token: n.token,
    }));
    saveNodesConfig();
  }

  const PINS_STORAGE_KEY = "rtmux_pinned_sessions_v1";

  function loadClientPins(fallback = []) {
    try {
      const rawItem = localStorage.getItem(PINS_STORAGE_KEY);
      if (rawItem === null) return [];
      const raw = JSON.parse(rawItem);
      if (!Array.isArray(raw)) return fallback;
      return raw.filter((p) => p && typeof p.session === "string" && p.session.trim() !== "").map((p) => ({
        hub: typeof p.hub === "string" ? p.hub : "",
        node: typeof p.node === "string" ? p.node : "",
        socket: typeof p.socket === "string" && p.socket ? p.socket : "default",
        session: p.session,
      }));
    } catch (_) {
      return fallback;
    }
  }

  let clientPins = loadClientPins();

  function saveClientPins() {
    try {
      localStorage.setItem(PINS_STORAGE_KEY, JSON.stringify(clientPins));
    } catch (_) {}
  }

  function pinMatchesEntry(p, hubURL, targetNode, targetSocket, targetSession) {
    return (
      (!p.hub || p.hub === hubURL) &&
      p.session === targetSession &&
      (!p.node || !targetNode || p.node === targetNode) &&
      ((p.socket || "default") === targetSocket)
    );
  }

  function isPanePinned(node, pane) {
    if (!node || !pane || clientPins.length === 0) return false;
    const hubURL = node.baseURL || "";
    const targetNode = pane.node || node.hostname || "";
    const targetSocket = pane.socket_name || "default";
    const targetSession = pane.session_name || "";
    if (!targetSession) return false;
    return clientPins.some((p) => pinMatchesEntry(p, hubURL, targetNode, targetSocket, targetSession));
  }

  function socketFromPaneID(paneID) {
    if (!paneID) return "";
    let id = String(paneID);
    if (!id.trim()) return "";
    const slash = id.indexOf("/");
    if (id.startsWith("@") && slash > 1 && slash + 1 < id.length) {
      id = id.slice(slash + 1);
    }
    const colon = id.lastIndexOf(":");
    if (colon > 0) return id.slice(0, colon);
    return "default";
  }

  function isAlertPinned(node, alert) {
    if (!node || !alert || clientPins.length === 0) return false;
    const sess = alert.session_name || "";
    if (!sess) return false;
    const hubURL = node.baseURL || "";
    const alertNode = alert.node || node.hostname || "";
    const matchedPane = alert.pane_id && Array.isArray(node.panes)
      ? node.panes.find((p) => p.pane_id === alert.pane_id)
      : null;
    const alertSocket = (matchedPane && matchedPane.socket_name) || socketFromPaneID(alert.pane_id) || "default";
    return clientPins.some((p) => pinMatchesEntry(p, hubURL, alertNode, alertSocket, sess));
  }

  function togglePinPane(pane) {
    if (!pane || !pane._node || !pane.session_name) return;
    const node = pane._node;
    const hubURL = node.baseURL || "";
    const targetNode = pane.node || node.hostname || "";
    const targetSocket = pane.socket_name || "default";
    const targetSession = pane.session_name;

    // Compute whether pane is currently pinned before reloading latest storage state
    const pinned = isPanePinned(node, pane);

    // Reload latest persisted state to prevent overwriting updates from other tabs, preserving in-memory pins on storage error
    clientPins = loadClientPins(clientPins);

    if (pinned) {
      clientPins = clientPins.filter((p) => !pinMatchesEntry(p, hubURL, targetNode, targetSocket, targetSession));
    } else {
      if (!clientPins.some((p) => pinMatchesEntry(p, hubURL, targetNode, targetSocket, targetSession))) {
        clientPins.push({
          hub: hubURL,
          node: targetNode,
          socket: targetSocket,
          session: targetSession,
        });
      }
    }

    // Deduplicate pins to maintain clean list
    const seen = new Set();
    clientPins = clientPins.filter((p) => {
      if (!p || typeof p.session !== "string" || p.session.trim() === "") return false;
      const key = `${p.hub || ""}::${p.node || ""}::${p.socket || "default"}::${p.session}`;
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    });

    saveClientPins();
    resortPermissionQueue();
    renderAll();
    renderAlertsList();
    updateActiveHeader();
  }

  function paneSortBucket(p) {
    const pinned = !!p._pinned;
    const urgent = p.status === "needs_attention" || p.status === "error";
    if (pinned && urgent) return 0;
    if (urgent) return 1;
    if (pinned) return 2;
    if (p.status === "running") return 3;
    return 4;
  }

  function allPanes() {
    const list = [];
    for (const n of state.nodes) {
      for (const p of n.panes) {
        list.push(Object.assign({}, p, {
          _node: n,
          _key: `${n.id}::${p.pane_id}`,
          _host: p.node || n.hostname || n.baseURL,
          _pinned: isPanePinned(n, p),
        }));
      }
    }
    list.sort((a, b) => {
      const ba = paneSortBucket(a);
      const bb = paneSortBucket(b);
      if (ba !== bb) return ba - bb;
      if (ba <= 1) {
        const ta = paneFirstUnreadTime(a._node, a.pane_id);
        const tb = paneFirstUnreadTime(b._node, b.pane_id);
        if (ta !== tb) return ta - tb;
      }
      if (a._host !== b._host) return a._host.localeCompare(b._host);
      if (a.session_name !== b.session_name) return a.session_name.localeCompare(b.session_name);
      if (a.window_index !== b.window_index) return a.window_index - b.window_index;
      return a.pane_index - b.pane_index;
    });
    return list;
  }

  function filteredPanes() {
    const q = state.search.toLowerCase();
    return allPanes().filter((p) => {
      if (state.filter === "attention" && !(p.status === "needs_attention" || p.status === "error" || p.status === "waiting_input")) return false;
      if (state.filter === "waiting_input" && p.status !== "waiting_input") return false;
      if (state.filter === "running" && p.status !== "running") return false;
      if (state.filter === "idle" && p.status !== "idle") return false;
      if (q) {
        const hay = `${p._host} ${p.socket_name || ""} ${p.session_name} ${p.window_name} ${p.current_command} ${p.reason}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
  }

  function findSelectedPane() {
    if (!state.selectedKey) return null;
    return allPanes().find((p) => p._key === state.selectedKey) || null;
  }

  function applyRequestedPane() {
    if (!state.requestedPaneID) return false;
    const panes = allPanes();
    const match = panes.find((p) => p._node.baseURL === location.origin && p.pane_id === state.requestedPaneID)
      || panes.find((p) => p.pane_id === state.requestedPaneID);
    if (!match) return false;
    state.requestedPaneID = null;
    if (state.viewMode !== "terminal") setViewMode("terminal");
    if (state.selectedKey !== match._key) {
      selectPane(match);
    } else if (!state.termWS || state.termWS.readyState >= WebSocket.CLOSING) {
      openTerminalWS(match, { resetOnOpen: true });
    }
    return true;
  }

  function requestPaneSelection(paneID) {
    if (!paneID) {
      state.requestedPaneID = null;
      return;
    }
    state.requestedPaneID = String(paneID);
    applyRequestedPane();
  }
  window.__rtdSelectPane = requestPaneSelection;

  function activeNode() {
    const p = findSelectedPane();
    return (p && p._node) || state.nodes[0] || null;
  }

  function stopNodesRefreshTimer() {
    if (state.nodesMetricsTimer) {
      clearInterval(state.nodesMetricsTimer);
      state.nodesMetricsTimer = null;
    }
  }

  function setViewMode(mode) {
    state.viewMode = mode;
    localStorage.setItem("rtd_view", mode);
    stopNodesRefreshTimer();
    els.btnViewTerm.classList.toggle("active", mode === "terminal");
    els.btnViewGrid.classList.toggle("active", mode === "grid");
    if (els.btnViewNodes) els.btnViewNodes.classList.toggle("active", mode === "nodes");
    els.termView.classList.toggle("hidden", mode !== "terminal");
    els.gridView.classList.toggle("hidden", mode !== "grid");
    if (els.nodesView) els.nodesView.classList.toggle("hidden", mode !== "nodes");

    if (mode === "grid") {
      closeTerminalWS();
      renderGridView();
    } else if (mode === "nodes") {
      closeTerminalWS();
      refreshNodesView();
      state.nodesMetricsTimer = setInterval(() => {
        if (state.viewMode === "nodes") refreshNodesView();
      }, 5000);
    } else {
      if (state.term) setTimeout(() => syncTerminalGeometry(findSelectedPane()), 30);
    }
  }

  function openNodeView(nodeName) {
    state.focusedNodeName = nodeName || null;
    setViewMode("nodes");
  }

  function formatBytes(bytes) {
    const n = Number(bytes) || 0;
    if (n <= 0) return "0 B";
    const units = ["B", "KB", "MB", "GB", "TB"];
    let v = n;
    let i = 0;
    while (v >= 1024 && i < units.length - 1) {
      v /= 1024;
      i++;
    }
    return `${v >= 100 ? v.toFixed(0) : v.toFixed(1)} ${units[i]}`;
  }

  function formatRate(bps) {
    return `${formatBytes(bps)}/s`;
  }

  function metricBarClass(pct) {
    if (pct >= 90) return "danger";
    if (pct >= 75) return "warn";
    return "";
  }

  let nodesRefreshGen = 0;
  const hubNodesLastError = Object.create(null);

  async function refreshNodesView() {
    if (!els.nodesGridContainer) return;
    const gen = ++nodesRefreshGen;
    const hubs = state.nodes.filter((n) => n.baseURL);
    if (hubs.length === 0) {
      els.nodesViewSummary.textContent = "尚未配置 Hub 节点";
      els.nodesGridContainer.innerHTML = `<div class="empty-state">请先连接 Hub 节点。</div>`;
      return;
    }

    const results = hubs.map((hubNode) => {
      const cached = Array.isArray(state.hubNodesCache[hubNode.id])
        ? state.hubNodesCache[hubNode.id]
        : [];
      const prevErr = hubNodesLastError[hubNode.id] || "";
      if (prevErr) {
        return {
          hubNode,
          nodes: cached.map((info) => Object.assign({}, info, {
            connected: false,
            stale: true,
            last_error: prevErr,
          })),
          stale: true,
          error: prevErr,
        };
      }
      return { hubNode, nodes: cached, stale: false, error: "" };
    });

    await Promise.all(
      hubs.map(async (hubNode, idx) => {
        try {
          const data = await nodeAPI(hubNode, "/api/nodes", { skipAuthModal: true, timeoutMs: 4000 });
          if (gen !== nodesRefreshGen) return;
          const list = Array.isArray(data.nodes) ? data.nodes : [];
          state.hubNodesCache[hubNode.id] = list;
          delete hubNodesLastError[hubNode.id];
          results[idx] = { hubNode, nodes: list, stale: false, error: "" };
        } catch (err) {
          if (gen !== nodesRefreshGen) return;
          const cached = Array.isArray(state.hubNodesCache[hubNode.id])
            ? state.hubNodesCache[hubNode.id]
            : [];
          const msg = err && err.message ? String(err.message) : "Hub 不可达";
          hubNodesLastError[hubNode.id] = msg;
          const staleNodes = cached.map((info) => Object.assign({}, info, {
            connected: false,
            stale: true,
            last_error: msg,
          }));
          results[idx] = { hubNode, nodes: staleNodes, stale: true, error: msg };
        }
        renderNodesView(results);
      })
    );
  }

  function renderNodesView(hubResults) {
    if (!els.nodesGridContainer) return;
    const flat = [];
    const failedHubs = [];
    for (const r of hubResults) {
      const isStale = !!(r.stale || r.error);
      const hubError = r.error ? String(r.error) : "";
      if (isStale) {
        failedHubs.push({ hubNode: r.hubNode, error: hubError });
      }
      for (const rawInfo of Array.isArray(r.nodes) ? r.nodes : []) {
        const info = isStale
          ? Object.assign({}, rawInfo, {
              connected: false,
              stale: true,
              last_error: hubError || rawInfo.last_error || "Hub 不可达",
            })
          : rawInfo;
        flat.push({ hubNode: r.hubNode, info, stale: isStale });
      }
    }
    const onlineCount = flat.filter((x) => x.info.connected && !x.stale).length;
    const totalSessions = flat.reduce((s, x) => s + (x.info.session_count || 0), 0);
    const totalPanes = flat.reduce((s, x) => s + (x.info.pane_count || 0), 0);
    const staleSummary = failedHubs.length > 0 ? ` · ${failedHubs.length} 个 Hub 数据已过期` : "";
    els.nodesViewSummary.textContent = `${onlineCount}/${flat.length} 个节点在线 · 共 ${totalSessions} 个会话 · ${totalPanes} 个窗格${staleSummary}`;

    if (flat.length === 0) {
      if (failedHubs.length > 0) {
        const errText = failedHubs
          .map((f) => `${f.hubNode ? (f.hubNode.hostname || f.hubNode.baseURL || "Hub") : "Hub"}: ${f.error || "不可达"}`)
          .join("；");
        els.nodesGridContainer.innerHTML = `<div class="empty-state">无法获取节点信息（${escapeHTML(errText)}）。</div>`;
      } else {
        els.nodesGridContainer.innerHTML = `<div class="empty-state">暂无节点信息。</div>`;
      }
      return;
    }

    els.nodesGridContainer.innerHTML = "";
    let focusedCard = null;
    for (const { hubNode, info, stale } of flat) {
      const isStale = !!(stale || info.stale);
      const isConnected = !!info.connected && !isStale;
      const isMetricsStale = !isStale && !!(info.metrics_stale || info.metrics_error);
      const metricsErr = info.metrics_error ? String(info.metrics_error) : "";
      const card = document.createElement("div");
      const isFocused = state.focusedNodeName && info.name === state.focusedNodeName;
      card.className = "node-metric-card" + (isFocused ? " highlighted" : "") + ((isStale || isMetricsStale) ? " stale" : "");
      if (isFocused) focusedCard = card;

      const m = info.metrics || null;
      const cpuPct = m ? (m.cpu_percent || 0) : 0;
      const memPct = m ? (m.mem_percent || 0) : 0;
      const diskPct = m ? (m.disk_percent || 0) : 0;
      const osTag = m && m.os ? `${m.os}/${m.arch || ""}` : "";

      let disksHTML = "";
      if (m) {
        const diskList = Array.isArray(m.disks) && m.disks.length > 0
          ? m.disks
          : (m.disk_total_bytes ? [{
              mount_point: m.disk_path || "/",
              total_bytes: m.disk_total_bytes,
              used_bytes: m.disk_used_bytes,
              percent: diskPct,
            }] : []);
        if (diskList.length > 0) {
          disksHTML = diskList.map((d) => {
            const pct = Number(d.percent) || 0;
            return `
          <div class="metric-row">
            <div class="metric-row-top">
              <span>磁盘 <code>${escapeHTML(d.mount_point || "/")}</code></span>
              <strong>${formatBytes(d.used_bytes)} / ${formatBytes(d.total_bytes)} (${pct.toFixed(1)}%)</strong>
            </div>
            <div class="metric-bar-track"><div class="metric-bar-fill ${metricBarClass(pct)}" style="width:${Math.min(100, pct)}%"></div></div>
          </div>`;
          }).join("");
        } else {
          disksHTML = `
          <div class="metric-row">
            <div class="metric-row-top"><span>磁盘</span><strong>N/A</strong></div>
            <div class="metric-bar-track"><div class="metric-bar-fill" style="width:0%"></div></div>
          </div>`;
        }
      }

      const staleNoteHTML = isStale
        ? `<div class="node-stale-note">缓存数据 · Hub 不可达${info.last_error ? `（${escapeHTML(info.last_error)}）` : ""}</div>`
        : (isMetricsStale
          ? `<div class="node-stale-note">缓存指标 · 采集失败${metricsErr ? `（${escapeHTML(metricsErr)}）` : ""}</div>`
          : "");
      const metricsHTML = m ? `
        <div class="metric-bars">
          ${staleNoteHTML}
          <div class="metric-row">
            <div class="metric-row-top">
              <span>CPU (${m.cpu_cores || "-"} 核${m.load_avg_1m ? ` · load ${m.load_avg_1m}` : ""})</span>
              <strong>${cpuPct.toFixed(1)}%</strong>
            </div>
            <div class="metric-bar-track"><div class="metric-bar-fill ${metricBarClass(cpuPct)}" style="width:${Math.min(100, cpuPct)}%"></div></div>
          </div>
          <div class="metric-row">
            <div class="metric-row-top">
              <span>内存</span>
              <strong>${m.mem_total_bytes ? `${formatBytes(m.mem_used_bytes)} / ${formatBytes(m.mem_total_bytes)} (${memPct.toFixed(1)}%)` : "N/A"}</strong>
            </div>
            <div class="metric-bar-track"><div class="metric-bar-fill ${metricBarClass(memPct)}" style="width:${Math.min(100, memPct)}%"></div></div>
          </div>
          ${disksHTML}
          <div class="node-net-row">
            <span>网络吞吐</span>
            <span class="node-net-val">↓ ${formatRate(m.net_rx_bytes_per_sec)} · ↑ ${formatRate(m.net_tx_bytes_per_sec)}</span>
          </div>
          ${(m.host_uptime_sec > 0 || m.daemon_uptime_sec > 0) ? `
          <div class="node-net-row">
            <span>运行时间</span>
            <span class="node-net-val">${m.host_uptime_sec > 0 ? `主机 ${formatUptime(m.host_uptime_sec)}` : ""}${m.host_uptime_sec > 0 && m.daemon_uptime_sec > 0 ? " · " : ""}${m.daemon_uptime_sec > 0 ? `rmuxd ${formatUptime(m.daemon_uptime_sec)}` : ""}</span>
          </div>` : ""}
        </div>
      ` : `<div class="empty-state" style="padding:10px">${isConnected ? (isMetricsStale ? `指标采集失败${metricsErr ? `: ${escapeHTML(metricsErr)}` : ""}` : "暂未采集到指标") : `节点离线${info.last_error ? `: ${escapeHTML(info.last_error)}` : ""}`}</div>`;

      const daemonVer = m && m.version ? String(m.version) : "";
      card.innerHTML = `
        <div class="node-metric-head">
          <div class="node-metric-title">
            <span class="conn-dot ${isConnected ? "online" : "offline"}"></span>
            <span>${escapeHTML(info.name)}</span>
            <span class="node-role-tag ${info.role === "peer" ? "peer" : ""}">${info.role === "hub" ? "Hub" : "Peer"}</span>
            ${daemonVer ? `<span class="node-stat-pill" title="rmuxd 版本">${escapeHTML(daemonVer)}</span>` : ""}
          </div>
          <span style="font-size:11px;color:var(--text-muted)">${escapeHTML(osTag || info.base_url || "")}</span>
        </div>
        <div class="node-stats-pills">
          <span class="node-stat-pill"><strong>${info.session_count || 0}</strong> 个会话</span>
          <span class="node-stat-pill"><strong>${info.pane_count || 0}</strong> 个窗格</span>
          ${info.attention_count > 0 ? `<span class="node-stat-pill att">${info.attention_count} 需干预</span>` : ""}
          ${info.llm_enabled ? `<span class="node-stat-pill">✨ AI</span>` : ""}
          ${isStale ? `<span class="node-stat-pill att">数据已过期</span>` : (isMetricsStale ? `<span class="node-stat-pill att">指标已过期</span>` : "")}
        </div>
        ${metricsHTML}
        <div class="node-sessions-box"></div>
        <div class="node-card-actions"></div>
      `;

      const sessBox = card.querySelector(".node-sessions-box");
      const hasSessionDetails = Array.isArray(info.session_details);
      const sessionEntries = hasSessionDetails
        ? info.session_details
        : (Array.isArray(info.sessions) ? info.sessions.map((name) => ({ name })) : []);
      if (sessionEntries.length === 0) {
        sessBox.innerHTML = `<span style="font-size:11px;color:var(--text-muted)">当前无运行中的 tmux 会话</span>`;
      } else {
        for (const sess of sessionEntries) {
          const sessName = sess && typeof sess === "object" ? String(sess.name || "") : String(sess || "");
          if (!sessName) continue;
          const sessSocket = hasSessionDetails && sess && typeof sess === "object"
            ? String(sess.socket || "")
            : "";
          const displayLabel = sessSocket && sessSocket !== "default"
            ? `${sessSocket}/${sessName}`
            : sessName;
          const chip = document.createElement("button");
          chip.type = "button";
          chip.className = "node-session-chip";
          chip.textContent = displayLabel;
          chip.title = `跳转到 ${info.name} 的会话 ${displayLabel}`;
          chip.onclick = () => {
            const match = allPanes().find((p) => {
              if (p._node !== hubNode || p._host !== info.name || p.session_name !== sessName) return false;
              if (!hasSessionDetails) return true;
              return (p.socket_name || "default") === (sessSocket || "default");
            });
            if (match) {
              setViewMode("terminal");
              selectPane(match);
            }
          };
          sessBox.appendChild(chip);
        }
      }

      const actions = card.querySelector(".node-card-actions");
      const btnNew = document.createElement("button");
      btnNew.type = "button";
      btnNew.className = "small-btn";
      btnNew.textContent = "＋ 在此节点新建会话";
      btnNew.onclick = () => {
        openNewSessionModalForNode(hubNode, info.role === "peer" ? info.name : "");
      };
      actions.appendChild(btnNew);

      const btnFilter = document.createElement("button");
      btnFilter.type = "button";
      btnFilter.className = "small-btn";
      btnFilter.textContent = "筛选该节点会话";
      btnFilter.onclick = () => {
        state.search = info.name;
        els.searchInput.value = info.name;
        renderAll();
      };
      actions.appendChild(btnFilter);

      els.nodesGridContainer.appendChild(card);
    }

    if (focusedCard) {
      focusedCard.scrollIntoView({ behavior: "smooth", block: "nearest" });
    }
  }

  function updateConnectionHeader() {
    const online = state.nodes.filter((n) => n.connected);
    els.connDot.className = "conn-dot " + (online.length > 0 ? "online" : "offline");
    if (state.nodes.length === 0) {
      els.hostLabel.textContent = "未配置节点";
    } else if (state.nodes.length === 1) {
      const n = state.nodes[0];
      const sockText = n.sockets && n.sockets.length > 0 ? ` · ${n.sockets.length} server` : "";
      els.hostLabel.textContent = `${n.hostname}${sockText}${n.llmEnabled ? " · AI" : ""}`;
    } else {
      els.hostLabel.textContent = `${online.length}/${state.nodes.length} 台远程主机在线`;
    }
  }

  function clearNodeRetry(node) {
    if (node.retryTimer) {
      clearTimeout(node.retryTimer);
      node.retryTimer = null;
    }
  }

  function scheduleNodeRetry(node, gen) {
    clearNodeRetry(node);
    if (!state.nodes.includes(node) || !node.baseURL || node.connectGen !== gen) return;
    const attempt = node.retryAttempts || 0;
    const delay = Math.min(3000 * Math.pow(2, attempt), 30000);
    node.retryAttempts = attempt + 1;
    node.retryTimer = setTimeout(() => {
      node.retryTimer = null;
      if (!state.nodes.includes(node) || !node.baseURL || node.connectGen !== gen) return;
      connectNode(node, true);
    }, delay);
  }

  async function connectNode(node, isRetry = false) {
    clearNodeRetry(node);
    clearNodeWSRetry(node);
    const gen = (node.connectGen || 0) + 1;
    node.connectGen = gen;
    if (!isRetry) node.retryAttempts = 0;
    if (!node.baseURL || !state.nodes.includes(node)) return;
    try {
      // Exchange token for an HttpOnly; SameSite=Strict cookie on same-origin Hub
      // so WebSockets never need ?token= in URL query strings.
      if (isSameOrigin(node) && node.token) {
        const loginRes = await fetch("/api/auth/login", {
          method: "POST",
          credentials: "same-origin",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ token: node.token }),
        });
        if (!state.nodes.includes(node) || node.connectGen !== gen) return;
        if (loginRes.status === 401) {
          node.connected = false;
          updateConnectionHeader();
          showAuthModal();
          return;
        }
        if (!isNodeActive(node)) return;
      }
      const data = await nodeAPI(node, "/api/panes");
      if (!isNodeActive(node) || node.connectGen !== gen) return;
      clearNodeRetry(node);
      node.retryAttempts = 0;
      node.hostname = data.hostname || node.hostname;
      node.sockets = data.sockets || [];
      node.llmEnabled = !!data.llm_enabled;
      node.panes = data.panes || [];
      reconcilePermissionQueue(node);
      node.connected = true;
      updateConnectionHeader();
      renderAll();
      syncTerminalSessionBinding();
      connectNodeWS(node);
      connectNodeAlertsWS(node);

      if (state.requestedPaneID) {
        applyRequestedPane();
      } else if (!state.selectedKey && state.viewMode === "terminal") {
        const first = allPanes()[0];
        if (first) selectPane(first);
      }
    } catch (err) {
      if (!state.nodes.includes(node) || node.connectGen !== gen) return;
      node.connected = false;
      updateConnectionHeader();
      console.error("connectNode error:", node.baseURL, err);
      if (err && (err.status === 401 || err.status === 403)) {
        clearNodeRetry(node);
        return;
      }
      scheduleNodeRetry(node, gen);
    }
  }

  function reconnectDelayMs(attempt, baseMs = 500, maxMs = 4000) {
    const exp = Math.min(maxMs, baseMs * Math.pow(2, Math.max(0, attempt)));
    const jitter = Math.floor(Math.random() * Math.min(250, exp * 0.25));
    return exp + jitter;
  }

  function attachWSHeartbeat(ws, { pingMs = 15000, timeoutMs = 5000, onTimeout = null } = {}) {
    let pingTimer = null;
    let pongTimer = null;
    let stopped = false;

    function clearPong() {
      if (pongTimer) {
        clearTimeout(pongTimer);
        pongTimer = null;
      }
    }

    function stop() {
      stopped = true;
      if (pingTimer) {
        clearInterval(pingTimer);
        pingTimer = null;
      }
      clearPong();
    }

    function probe(overrideTimeoutMs) {
      if (stopped || ws.readyState !== WebSocket.OPEN) return;
      if (pongTimer) return; // probe already in flight
      try {
        ws.send(JSON.stringify({ type: "ping", ts: Date.now() }));
      } catch (_) {
        stop();
        if (typeof onTimeout === "function") {
          onTimeout();
        } else {
          try { ws.close(); } catch (_) {}
        }
        return;
      }
      const wait = typeof overrideTimeoutMs === "number" ? overrideTimeoutMs : timeoutMs;
      pongTimer = setTimeout(() => {
        pongTimer = null;
        if (stopped) return;
        stop();
        if (typeof onTimeout === "function") {
          onTimeout();
        } else {
          try { ws.close(); } catch (_) {}
        }
      }, wait);
    }

    function start() {
      if (stopped || pingTimer) return;
      pingTimer = setInterval(() => probe(), pingMs);
    }

    function markAlive() {
      clearPong();
    }

    ws._hb = { start, stop, probe, markAlive };
    return ws._hb;
  }

  function clearNodeWSRetry(node) {
    if (node.wsRetryTimer) {
      clearTimeout(node.wsRetryTimer);
      node.wsRetryTimer = null;
    }
  }

  function closeNodeWS(node) {
    clearNodeWSRetry(node);
    if (node.ws) {
      const prev = node.ws;
      node.ws = null;
      if (prev._hb) prev._hb.stop();
      prev.onopen = null;
      prev.onmessage = null;
      prev.onerror = null;
      prev.onclose = null;
      try { prev.close(); } catch (_) {}
    }
  }

  function connectNodeWS(node) {
    closeNodeWS(node);
    if (!isNodeActive(node)) return;
    const wsPath = (isSameOrigin(node) || !node.token)
      ? "/ws/events"
      : `/ws/events?token=${encodeURIComponent(node.token)}`;
    const ws = new WebSocket(nodeWSURL(node, wsPath));
    const hb = attachWSHeartbeat(ws, {
      onTimeout: () => {
        if (node.ws !== ws || !isNodeActive(node)) return;
        hb.stop();
        ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null;
        node.ws = null;
        node.connected = false;
        try { ws.close(); } catch (_) {}
        updateConnectionHeader();
        clearNodeWSRetry(node);
        connectNodeWS(node);
      }
    });
    node.ws = ws;

    ws.onopen = () => {
      if (node.ws !== ws || !isNodeActive(node)) return;
      clearNodeWSRetry(node);
      node.wsRetryAttempts = 0;
      node.connected = true;
      hb.start();
      updateConnectionHeader();
      if (state.viewMode === "terminal") {
        const active = findSelectedPane();
        if (active && active._node === node &&
            (!state.termWS || state.termWS.readyState >= WebSocket.CLOSING)) {
          openTerminalWS(active, { resetOnOpen: true });
        }
      }
      const alertsReady = node.alertsWS && (node.alertsWS.readyState === WebSocket.OPEN || node.alertsWS.readyState === WebSocket.CONNECTING);
      if (!alertsReady) {
        connectNodeAlertsWS(node);
      }
    };
    ws.onerror = () => {
      hb.stop();
      if (node.ws !== ws || !state.nodes.includes(node)) return;
      try { ws.close(); } catch (_) {}
    };
    ws.onclose = () => {
      hb.stop();
      if (node.ws !== ws || !isNodeActive(node)) return;
      node.ws = null;
      node.connected = false;
      updateConnectionHeader();
      clearNodeWSRetry(node);
      const delay = reconnectDelayMs(node.wsRetryAttempts || 0);
      node.wsRetryAttempts = (node.wsRetryAttempts || 0) + 1;
      node.wsRetryTimer = setTimeout(() => {
        node.wsRetryTimer = null;
        if (!isNodeActive(node) || node.ws) return;
        connectNodeWS(node);
      }, delay);
    };
    ws.onmessage = (e) => {
      hb.markAlive();
      if (node.ws !== ws || !isNodeActive(node)) return;
      try {
        const ev = JSON.parse(e.data);
        if (ev.type === "pong") return;
        if (ev.type === "snapshot" && Array.isArray(ev.panes)) {
          node.panes = ev.panes;
          reconcilePermissionQueue(node);
          renderAll();
          syncTerminalSessionBinding();
          if (state.requestedPaneID) {
            applyRequestedPane();
          }
          updateActiveHeader();
        }
      } catch (err) {
        console.error("event parse error:", err);
      }
    };
  }

  function scheduleAlertsReconnect(node) {
    if (!isNodeActive(node) || node.alertsReconnectTimer) return;
    const delay = reconnectDelayMs(node.alertsRetryAttempts || 0);
    node.alertsRetryAttempts = (node.alertsRetryAttempts || 0) + 1;
    node.alertsReconnectTimer = setTimeout(() => {
      node.alertsReconnectTimer = null;
      if (!isNodeActive(node)) return;
      if (node.alertsWS && (node.alertsWS.readyState === WebSocket.OPEN || node.alertsWS.readyState === WebSocket.CONNECTING)) {
        return;
      }
      connectNodeAlertsWS(node);
    }, delay);
  }

  function connectNodeAlertsWS(node) {
    if (!isNodeActive(node)) return;
    if (node.alertsReconnectTimer) {
      clearTimeout(node.alertsReconnectTimer);
      node.alertsReconnectTimer = null;
    }
    if (node.alertsWS) {
      const prev = node.alertsWS;
      node.alertsWS = null;
      if (prev._hb) prev._hb.stop();
      prev.onopen = null;
      prev.onmessage = null;
      prev.onerror = null;
      prev.onclose = null;
      try { prev.close(); } catch (_) {}
    }
    const wsPath = (isSameOrigin(node) || !node.token)
      ? "/ws/alerts"
      : `/ws/alerts?token=${encodeURIComponent(node.token)}`;
    const ws = new WebSocket(nodeWSURL(node, wsPath));
    const hb = attachWSHeartbeat(ws, {
      onTimeout: () => {
        if (!isNodeActive(node) || node.alertsWS !== ws) return;
        hb.stop();
        ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null;
        node.alertsWS = null;
        try { ws.close(); } catch (_) {}
        connectNodeAlertsWS(node);
      }
    });
    node.alertsWS = ws;

    ws.onopen = () => {
      if (!isNodeActive(node) || node.alertsWS !== ws) return;
      node.alertsRetryAttempts = 0;
      hb.start();
    };
    ws.onerror = () => {
      hb.stop();
      if (!isNodeActive(node) || node.alertsWS !== ws) return;
      try { ws.close(); } catch (_) {}
    };
    ws.onclose = () => {
      hb.stop();
      if (!isNodeActive(node) || node.alertsWS !== ws) return;
      node.alertsWS = null;
      scheduleAlertsReconnect(node);
    };
    ws.onmessage = (e) => {
      hb.markAlive();
      if (!isNodeActive(node) || node.alertsWS !== ws) return;
      try {
        const ev = JSON.parse(e.data);
        if (ev.type === "pong") return;
        if (typeof ev.unread_count === "number") {
          node.unreadAlerts = ev.unread_count;
          updateAlertBadge();
        }
        if (ev.config) {
          node.alertConfig = ev.config;
          if (activeNode() === node) syncAlertConfigUI();
        }
        if (ev.type === "init") {
          const wasInitialized = !!node.alertsInitialized;
          if (!(node.knownAlertIDs instanceof Set)) {
            node.knownAlertIDs = new Set();
          }
          node.alertsInitialized = true;
          node.alerts = Array.isArray(ev.alerts) ? ev.alerts.slice() : [];
          const newlyAdded = wasInitialized
            ? node.alerts.filter((a) => a && !a.acked && a.id && !node.knownAlertIDs.has(a.id))
            : [];
          for (const a of node.alerts) {
            if (a && a.id) rememberAlertID(node, a.id);
          }
          updateAlertBadge();
          renderAlertsList();
          renderAll();
          updateActiveHeader();
          // Reconcile queue against refreshed history and current pane state in Pinned-first + FIFO order
          reconcilePermissionQueue(node, { fromInit: true });
          resortPermissionQueue();
          if (wasInitialized) {
            for (let i = newlyAdded.length - 1; i >= 0; i--) {
              onLiveAlert(node, newlyAdded[i]);
            }
          }
        } else if (ev.type === "alert" && ev.alert) {
          if (ev.alert.id) rememberAlertID(node, ev.alert.id);
          if (!ev.alert.id || !node.alerts.some((a) => a.id === ev.alert.id)) {
            node.alerts.unshift(ev.alert);
            if (node.alerts.length > 200) node.alerts.pop();
            updateAlertBadge();
            renderAlertsList();
            renderAll();
            onLiveAlert(node, ev.alert);
          }
        } else if (ev.type === "ack" && ev.alert_id) {
          const item = node.alerts.find((a) => a.id === ev.alert_id);
          if (item) item.acked = true;
          const ackedKey = `${node.id}::id::${ev.alert_id}`;
          let changed = false;
          for (const q of state.permissionQueue) {
            if (q.node !== node) continue;
            const hadId = q.alertIds.includes(ev.alert_id);
            const hadKey = q.keys.includes(ackedKey);
            if (!hadId && !hadKey) continue;
            q.alertIds = q.alertIds.filter((id) => id !== ev.alert_id);
            q.keys = q.keys.filter((k) => k !== ackedKey);
            changed = true;
            if (q.alert && q.alert.id === ev.alert_id && q.alertIds.length > 0) {
              const nextAlert = node.alerts.find((a) => a.id === q.alertIds[q.alertIds.length - 1]);
              if (nextAlert) {
                const merged = mergePermissionAlert(q.alert, q.perm, nextAlert);
                q.alert = merged.alert;
                q.perm = merged.perm;
              }
            }
          }
          const before = state.permissionQueue.length;
          state.permissionQueue = state.permissionQueue.filter((q) => {
            if (q.node !== node) return true;
            return q.alertIds.length > 0 || q.keys.length > 0;
          });
          if (changed || state.permissionQueue.length !== before) {
            renderPermissionModal();
          }
          updateAlertBadge();
          renderAlertsList();
          renderAll();
        } else if (ev.type === "ack_all") {
          node.alerts.forEach((a) => {
            if (!ev.pane_id || a.pane_id === ev.pane_id) a.acked = true;
          });
          prunePermissionQueue((q) => q.node === node && (!ev.pane_id || q.alert.pane_id === ev.pane_id));
          updateAlertBadge();
          renderAlertsList();
          renderAll();
        } else if (ev.type === "cleared") {
          node.alerts = [];
          prunePermissionQueue((q) => q.node === node);
          updateAlertBadge();
          renderAlertsList();
          renderAll();
        }
      } catch (err) {
        console.error("alerts ws parse error:", err);
      }
    };
  }

  const SPINNER_NOISE_RE = /([⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏◐◓◑◒⣾⣽⣻⢿⡿⣟⣯⣷]|esc to interrupt|ctrl\+c to interrupt|thinking\.{2,3}|working\.{2,3}|generating\.{2,3}|running tool|executing\.{2,3})/i;
  const PERMISSION_REQUEST_RE = new RegExp([
    // Chinese permission / approval prompts
    "(请求操作授权|权限申请|需要授权|请求授权|是否允许|允许本次|始终允许|批准执行|同意执行)",
    // Claude Code prompts
    "(do you want to (proceed|run|allow|edit|create|delete|execute|make|write)|allow once|allow always|always allow|allow for this session|yes,\\s*allow|yes,\\s*and don't ask again|tell claude what to do|claude wants to)",
    // Codex CLI prompts
    "(would you like to (run|execute|apply|allow)|approve (this|once|and run|for this session)|yes,\\s*proceed|don't ask again for commands|apply patch\\?|requesting approval|allow codex to|press enter to confirm)",
    // Antigravity (agy) & generic agent permission prompts
    "(allow for this workspace|allow this command|tool permission|permission (required|request)|waiting for approval|requires approval|needs your approval|confirm tool|run this command\\?|run command\\?|execute command\\?|approve\\s*/\\s*reject|allow\\s*/\\s*deny)"
  ].join("|"), "i");

  function detectAgentName(alert) {
    const cmd = String(alert.current_command || "");
    const sess = String(alert.session_name || "");
    const title = String(alert.title || "");
    const body = String(alert.body || "");
    const combined = `${cmd} ${sess} ${title} ${body}`;
    if (/\b(claude|claudecode|claude-code)\b/i.test(cmd) || /\b(claude|claudecode|claude-code)\b/i.test(sess) || /(claude wants to|tell claude what to do|\bclaude code\b)/i.test(combined)) {
      return { id: "claudecode", label: "Claude Code" };
    }
    if (/\bcodex\b/i.test(cmd) || /\bcodex\b/i.test(sess) || /(allow codex to|would you like to run the following command|\bcodex\b)/i.test(combined)) {
      return { id: "codex", label: "Codex" };
    }
    if (/\b(agy|antigravity)\b/i.test(cmd) || /\b(agy|antigravity)\b/i.test(sess) || /(allow for this workspace|\bagy\b|\bantigravity\b)/i.test(combined)) {
      return { id: "agy", label: "AGY" };
    }
    return { id: "agent", label: "权限申请" };
  }

  function detectPermissionRequest(alert) {
    if (!alert) return { isPermission: false, agent: { id: "agent", label: "权限申请" } };
    if (alert.kind === "auto_handled") return { isPermission: false, agent: { id: "agent", label: "权限申请" } };
    const text = `${alert.reason || ""}\n${alert.title || ""}\n${alert.body || ""}`;
    if (alert.kind === "new_text" && SPINNER_NOISE_RE.test(text) && !PERMISSION_REQUEST_RE.test(text)) {
      return { isPermission: false, agent: { id: "agent", label: "权限申请" } };
    }
    const isPermission = PERMISSION_REQUEST_RE.test(text);
    return {
      isPermission,
      agent: detectAgentName(alert),
    };
  }

  function needsHumanAttention(alert) {
    if (!alert) return false;
    if (alert.kind === "auto_handled") return false;
    if (detectPermissionRequest(alert).isPermission) return true;
    return alert.kind === "needs_attention" || alert.kind === "error";
  }

  function alertTimestamp(a) {
    const t = a && a.created_at ? Date.parse(a.created_at) : 0;
    return isNaN(t) ? 0 : t;
  }

  function sortAlerts(list) {
    return list.slice().sort((a, b) => {
      const ackA = !!a.acked;
      const ackB = !!b.acked;
      if (ackA !== ackB) return ackA ? 1 : -1;
      if (!ackA) {
        // Within unread alerts: Pinned sessions FIRST, then oldest unattended first (FIFO)
        const pinA = !!a._pinned;
        const pinB = !!b._pinned;
        if (pinA !== pinB) return pinA ? -1 : 1;
        const ta = alertTimestamp(a);
        const tb = alertTimestamp(b);
        if (ta !== tb) return ta - tb;
      } else {
        // Read alerts: newest first
        const ta = alertTimestamp(a);
        const tb = alertTimestamp(b);
        if (ta !== tb) return tb - ta;
      }
      return String(a.id || "").localeCompare(String(b.id || ""));
    });
  }

  function paneFirstUnreadTime(node, paneID) {
    if (!node || !Array.isArray(node.alerts)) return Number.MAX_SAFE_INTEGER;
    let earliest = Number.MAX_SAFE_INTEGER;
    for (const a of node.alerts) {
      if (a.acked || a.pane_id !== paneID) continue;
      if (!needsHumanAttention(a)) continue;
      const t = alertTimestamp(a);
      if (t > 0 && t < earliest) earliest = t;
    }
    return earliest;
  }

  function allAlerts({ humanOnly = state.humanOnlyAlerts } = {}) {
    const list = [];
    for (const n of state.nodes) {
      for (const a of n.alerts || []) {
        if (humanOnly && !needsHumanAttention(a)) continue;
        list.push(Object.assign({}, a, {
          _node: n,
          _host: a.node || n.hostname || n.baseURL,
          _perm: detectPermissionRequest(a),
          _pinned: isAlertPinned(n, a),
        }));
      }
    }
    return sortAlerts(list);
  }

  function totalRawAlertsCount() {
    return state.nodes.reduce((sum, n) => sum + (Array.isArray(n.alerts) ? n.alerts.length : 0), 0);
  }

  function totalUnreadAlerts() {
    if (!state.humanOnlyAlerts) {
      return state.nodes.reduce((sum, n) => sum + (n.unreadAlerts || 0), 0);
    }
    let total = 0;
    for (const n of state.nodes) {
      if (n.alertsInitialized && Array.isArray(n.alerts)) {
        for (const a of n.alerts) {
          if (!a.acked && needsHumanAttention(a)) total++;
        }
      } else {
        total += n.unreadAlerts || 0;
      }
    }
    return total;
  }

  function updateAlertBadge() {
    const total = totalUnreadAlerts();
    if (total > 0) {
      els.alertBadge.textContent = total > 99 ? "99+" : String(total);
      els.alertBadge.classList.remove("hidden");
    } else {
      els.alertBadge.classList.add("hidden");
    }
  }

  function isPermissionAlertStillActive(node, alert) {
    if (!isNodeActive(node) || !alert || !alert.pane_id) return false;
    const panes = Array.isArray(node.panes) ? node.panes : [];
    const pane = panes.find((p) => p && p.pane_id === alert.pane_id);
    if (!pane) return false;
    if (pane.status !== "needs_attention") return false;
    const preview = String(pane.preview || "").trim();
    const reason = String(pane.reason || "");
    if (preview && !PERMISSION_REQUEST_RE.test(preview) && !PERMISSION_REQUEST_RE.test(reason)) {
      return false;
    }
    return true;
  }

  const MAX_DISMISSED_PERMISSIONS = 1000;

  function markPermissionDismissed(key) {
    if (!key) return;
    state.dismissedPermissionIDs.delete(key);
    state.dismissedPermissionIDs.add(key);
    while (state.dismissedPermissionIDs.size > MAX_DISMISSED_PERMISSIONS) {
      const oldest = state.dismissedPermissionIDs.values().next().value;
      state.dismissedPermissionIDs.delete(oldest);
    }
  }

  function permissionQueueKey(node, alert) {
    if (alert && alert.pane_id) return `${node.id}::pane::${alert.pane_id}`;
    return permissionItemKey(node, alert);
  }

  function markSiblingPermissionAlertsDismissed(node, paneId, { ack = false, ackIDs = null } = {}) {
    if (!paneId || !Array.isArray(node.alerts)) return;
    for (const a of node.alerts) {
      if (!a || a.acked || a.pane_id !== paneId || !detectPermissionRequest(a).isPermission) continue;
      const key = permissionItemKey(node, a);
      if (state.dismissedPermissionIDs.has(key)) continue;
      markPermissionDismissed(key);
      if (ack && a.id && ackIDs) ackIDs.add(a.id);
    }
  }

  function mergePermissionAlert(prevAlert, prevPerm, nextAlert) {
    const nextPerm = detectPermissionRequest(nextAlert);
    const merged = Object.assign({}, nextAlert);
    if ((!Array.isArray(merged.suggested_actions) || merged.suggested_actions.length === 0) &&
        prevAlert && Array.isArray(prevAlert.suggested_actions) && prevAlert.suggested_actions.length > 0) {
      merged.suggested_actions = prevAlert.suggested_actions;
    }
    if (merged.kind === "new_text" && prevAlert && prevAlert.kind !== "new_text" && prevAlert.reason) {
      merged.reason = prevAlert.reason;
    }
    const perm = (merged.kind === "new_text" && prevAlert && prevAlert.kind !== "new_text" &&
      prevPerm && prevPerm.agent && prevPerm.agent.id !== "agent" && nextPerm.agent.id === "agent")
      ? prevPerm
      : nextPerm;
    return { alert: merged, perm };
  }

  function retirePermissionEntry(entry, { ack = false, prune = true, keys = null, alertIds = null } = {}) {
    if (!entry) return;
    const { node, alert } = entry;
    const isStillQueued = state.permissionQueue.includes(entry);
    const targetKeys = Array.isArray(keys) ? keys : (entry.keys || []);
    const targetAlertIds = Array.isArray(alertIds) ? alertIds : (entry.alertIds || []);
    const ackIDs = new Set();
    for (const k of targetKeys) {
      markPermissionDismissed(k);
    }
    if (ack) {
      for (const id of targetAlertIds) {
        if (id) ackIDs.add(id);
      }
    }
    if (isStillQueued && alert && alert.pane_id) {
      markSiblingPermissionAlertsDismissed(node, alert.pane_id, { ack, ackIDs });
    }
    if (ack && isNodeActive(node)) {
      for (const id of ackIDs) {
        const rec = Array.isArray(node.alerts) ? node.alerts.find((a) => a && a.id === id) : null;
        if (!rec || !rec.acked) {
          nodeAPI(node, `/api/alerts/${encodeURIComponent(id)}/ack`, { method: "POST" }).catch(() => {});
        }
      }
    }
    if (prune) {
      prunePermissionQueue((item) => item === entry);
    }
  }

  function reconcilePermissionQueue(node, { fromInit = false } = {}) {
    if (!isNodeActive(node)) return;
    const panes = Array.isArray(node.panes) ? node.panes : [];
    const alerts = Array.isArray(node.alerts) ? node.alerts : [];
    let alertsById = null;
    let unackedKeys = null;
    if (fromInit) {
      alertsById = new Map();
      unackedKeys = new Set();
      for (const a of alerts) {
        if (!a) continue;
        if (a.id) alertsById.set(a.id, a);
        if (!a.acked) unackedKeys.add(permissionItemKey(node, a));
      }
    }

    let entryUpdated = false;
    const before = state.permissionQueue.length;
    state.permissionQueue = state.permissionQueue.filter((item) => {
      if (item.node !== node) return true;
      if (fromInit) {
        if (item.alertIds.length > 0) {
          const remainingIds = item.alertIds.filter((id) => {
            const rec = alertsById.get(id);
            return !!(rec && !rec.acked);
          });
          if (remainingIds.length !== item.alertIds.length) {
            entryUpdated = true;
            const remainingKeySet = new Set(remainingIds.map((id) => `${node.id}::id::${id}`));
            item.alertIds = remainingIds;
            item.keys = item.keys.filter((k) => remainingKeySet.has(k) || (!k.includes("::id::") && unackedKeys.has(k)));
          }
          if (remainingIds.length === 0 && item.keys.length === 0) {
            return false;
          }
          if (item.alert && item.alert.id && !remainingIds.includes(item.alert.id) && remainingIds.length > 0) {
            const nextAlert = alertsById.get(remainingIds[remainingIds.length - 1]);
            if (nextAlert) {
              const merged = mergePermissionAlert(item.alert, item.perm, nextAlert);
              item.alert = merged.alert;
              item.perm = merged.perm;
              entryUpdated = true;
            }
          }
        } else {
          const remainingKeys = item.keys.filter((k) => unackedKeys.has(k));
          if (remainingKeys.length !== item.keys.length) {
            entryUpdated = true;
            item.keys = remainingKeys;
          }
          if (remainingKeys.length === 0) {
            return false;
          }
        }
      }
      if (isPermissionAlertStillActive(node, item.alert)) {
        item.seenActive = true;
        return true;
      }
      const panePresent = !!(item.alert && item.alert.pane_id && panes.some((p) => p && p.pane_id === item.alert.pane_id));
      if (panePresent && item.seenActive) {
        retirePermissionEntry(item, { ack: false, prune: false });
      }
      return false;
    });
    if (entryUpdated || state.permissionQueue.length !== before) {
      renderPermissionModal();
    }

    if (alerts.length === 0) return;
    const eligible = sortAlerts(
      alerts
        .filter((a) => (
          a &&
          !a.acked &&
          detectPermissionRequest(a).isPermission &&
          !state.dismissedPermissionIDs.has(permissionItemKey(node, a)) &&
          isPermissionAlertStillActive(node, a)
        ))
        .map((a) => Object.assign({}, a, { _pinned: isAlertPinned(node, a) }))
    );
    for (const a of eligible) {
      enqueuePermissionAlert(node, a);
    }
  }

  function permissionItemKey(node, alert) {
    if (alert.id) return `${node.id}::id::${alert.id}`;
    return `${node.id}::pane::${alert.pane_id || ""}::${(alert.body || "").slice(0, 120)}`;
  }

  function enqueuePermissionAlert(node, alert, { force = false } = {}) {
    if (!isNodeActive(node) || !alert) return;
    const perm = detectPermissionRequest(alert);
    if (!force && (!perm.isPermission || alert.acked)) return;
    const alertKey = permissionItemKey(node, alert);
    if (!force && state.dismissedPermissionIDs.has(alertKey)) return;
    const queueKey = permissionQueueKey(node, alert);
    const existingIdx = state.permissionQueue.findIndex((item) => item.key === queueKey);
    if (existingIdx !== -1) {
      const existing = state.permissionQueue[existingIdx];
      let updated = false;
      if (!existing.keys.includes(alertKey)) {
        existing.keys.push(alertKey);
        updated = true;
      }
      if (alert.id && !existing.alertIds.includes(alert.id)) {
        existing.alertIds.push(alert.id);
        updated = true;
      }
      if (isPermissionAlertStillActive(node, alert)) {
        existing.seenActive = true;
      }
      if (force) {
        for (const k of existing.keys) {
          state.dismissedPermissionIDs.delete(k);
        }
      }
      if (updated && alertTimestamp(alert) >= alertTimestamp(existing.alert)) {
        const merged = mergePermissionAlert(existing.alert, existing.perm, alert);
        existing.alert = merged.alert;
        existing.perm = merged.perm;
      }
      if (force && existingIdx > 0) {
        const [picked] = state.permissionQueue.splice(existingIdx, 1);
        state.permissionQueue.unshift(picked);
        updated = true;
      }
      if (updated || force) {
        renderPermissionModal();
      }
      return;
    }
    const entry = {
      key: queueKey,
      node,
      alert,
      perm,
      firstTimestamp: alertTimestamp(alert),
      alertIds: alert.id ? [alert.id] : [],
      keys: [alertKey],
      seenActive: isPermissionAlertStillActive(node, alert),
    };
    if (force) {
      state.dismissedPermissionIDs.delete(alertKey);
      state.permissionQueue.unshift(entry);
    } else {
      state.permissionQueue.push(entry);
      resortPermissionQueue();
      return;
    }
    renderPermissionModal();
  }

  function resortPermissionQueue() {
    state.permissionQueue.sort((a, b) => {
      const pinA = isAlertPinned(a.node, a.alert);
      const pinB = isAlertPinned(b.node, b.alert);
      if (pinA !== pinB) return pinA ? -1 : 1;
      return (a.firstTimestamp || alertTimestamp(a.alert)) - (b.firstTimestamp || alertTimestamp(b.alert));
    });
    renderPermissionModal();
  }

  function prunePermissionQueue(predicate) {
    const before = state.permissionQueue.length;
    state.permissionQueue = state.permissionQueue.filter((item) => !predicate(item));
    if (state.permissionQueue.length !== before) {
      renderPermissionModal();
    }
  }

  function defaultPermissionActions(agentId) {
    if (agentId === "codex") {
      return [
        { label: "允许执行 (Enter)", key: "Enter", style: "perm-allow" },
        { label: "允许 (1)", text: "1", enter: true, style: "perm-allow" },
        { label: "拒绝 / 取消 (Esc)", key: "Escape", style: "perm-deny" },
      ];
    }
    if (agentId === "claudecode") {
      return [
        { label: "允许 (Enter)", key: "Enter", style: "perm-allow" },
        { label: "允许本次 (1)", text: "1", enter: true, style: "perm-allow" },
        { label: "允许 (y)", text: "y", enter: true, style: "perm-allow" },
        { label: "拒绝 (Esc)", key: "Escape", style: "perm-deny" },
      ];
    }
    return [
      { label: "允许 / 确认 (Enter)", key: "Enter", style: "perm-allow" },
      { label: "允许 (1)", text: "1", enter: true, style: "perm-allow" },
      { label: "允许 (y)", text: "y", enter: true, style: "perm-allow" },
      { label: "拒绝 / 取消 (Esc)", key: "Escape", style: "perm-deny" },
    ];
  }

  let prevFocusBeforePermModal = null;
  let prevTermFocusedBeforePermModal = false;
  let suppressPermFocusRestore = false;

  function isPermissionModalOpen() {
    return !!(els.permissionModal && !els.permissionModal.classList.contains("hidden"));
  }

  function renderPermissionModal() {
    if (!els.permissionModal) return;
    if (state.permissionQueue.length === 0) {
      const wasOpen = isPermissionModalOpen();
      if (els.btnPermJump) els.btnPermJump.disabled = false;
      els.permissionModal.classList.add("hidden");
      if (wasOpen) {
        const restoreEl = prevFocusBeforePermModal;
        const restoreTerm = prevTermFocusedBeforePermModal;
        const skipRestore = suppressPermFocusRestore;
        prevFocusBeforePermModal = null;
        prevTermFocusedBeforePermModal = false;
        suppressPermFocusRestore = false;
        if (!skipRestore) {
          if (restoreTerm && state.term && typeof state.term.focus === "function" && state.viewMode === "terminal") {
            state.term.focus();
          } else if (restoreEl && restoreEl !== els.permissionModal && restoreEl.isConnected !== false && typeof restoreEl.focus === "function") {
            try { restoreEl.focus(); } catch (_) {}
          }
        }
      }
      return;
    }
    const wasHidden = !isPermissionModalOpen();
    const current = state.permissionQueue[0];
    const { node, alert, perm } = current;
    const isInFlight = !!current.inFlight;
    if (els.btnPermJump) els.btnPermJump.disabled = isInFlight;
    const host = alert.node || node.hostname || node.baseURL;
    const createdStr = alert.created_at ? new Date(alert.created_at).toLocaleTimeString() : "";

    els.permAgentBadge.textContent = `🔐 ${perm.agent.label}`;
    els.permAgentBadge.className = `agent-badge agent-${perm.agent.id}`;
    els.permTitle.textContent = alert.reason || "请求操作授权";

    if (state.permissionQueue.length > 1) {
      els.permQueueBadge.textContent = `待处理 1 / ${state.permissionQueue.length}`;
      els.permQueueBadge.classList.remove("hidden");
    } else {
      els.permQueueBadge.classList.add("hidden");
    }

    const metaParts = [];
    if (host) metaParts.push(`<span class="host-tag">${escapeHTML(host)}</span>`);
    if (alert.target) metaParts.push(`<code>${escapeHTML(alert.target)}</code>`);
    if (alert.current_command) metaParts.push(`<span class="cmd-tag">${escapeHTML(alert.current_command)}</span>`);
    if (createdStr) metaParts.push(`<span>${escapeHTML(createdStr)}</span>`);
    els.permMeta.innerHTML = metaParts.join(" ");

    els.permBody.textContent = alert.body || alert.title || "(无详细输出)";

    els.permActions.innerHTML = "";
    const actions = (Array.isArray(alert.suggested_actions) && alert.suggested_actions.length > 0)
      ? alert.suggested_actions
      : defaultPermissionActions(perm.agent.id);

    const actionButtons = [];
    for (const act of actions) {
      const btn = document.createElement("button");
      const labelLower = String(act.label || "").toLowerCase();
      const cls = act.style || (/取消|拒绝|esc|ctrl\+c|\bno\b|\(n\)/i.test(labelLower) ? "perm-deny" : "perm-allow");
      btn.className = `quick-act-btn ${cls}`;
      btn.textContent = act.label;
      btn.disabled = isInFlight;
      actionButtons.push(btn);
      btn.onclick = async () => {
        if (current.inFlight) return;
        if (!isNodeActive(node)) {
          prunePermissionQueue((item) => item === current);
          return;
        }
        if (!alert.pane_id || !isPermissionAlertStillActive(node, alert)) {
          retirePermissionEntry(current, { ack: false });
          showToast("权限请求已失效", "该终端已不再等待此授权，可能已在终端中处理", "info");
          return;
        }
        const syncDisabledIfCurrent = (disabled) => {
          if (state.permissionQueue[0] !== current) return;
          actionButtons.forEach((b) => { b.disabled = disabled; });
          if (els.permActions) {
            els.permActions.querySelectorAll("button").forEach((b) => { b.disabled = disabled; });
          }
          if (els.btnPermJump) els.btnPermJump.disabled = disabled;
        };
        const snapshotKeys = current.keys.slice();
        const snapshotAlertIds = current.alertIds.slice();
        current.inFlight = true;
        syncDisabledIfCurrent(true);
        const ok = await sendToPane(node, alert.pane_id, {
          text: act.text,
          key: act.key,
          enter: act.enter,
        });
        current.inFlight = false;
        if (!ok) {
          syncDisabledIfCurrent(false);
          if (state.permissionQueue.includes(current)) {
            showToast("发送授权响应失败", "请检查终端连接后重试，该权限请求仍保留待处理", "attention");
          }
          return;
        }
        if (state.permissionQueue.includes(current)) {
          retirePermissionEntry(current, { ack: true });
        } else {
          retirePermissionEntry(current, { ack: true, prune: false, keys: snapshotKeys, alertIds: snapshotAlertIds });
        }
      };
      els.permActions.appendChild(btn);
    }

    if (wasHidden) {
      const active = document.activeElement;
      prevFocusBeforePermModal = active && typeof active.focus === "function" ? active : null;
      prevTermFocusedBeforePermModal = !!(
        active &&
        els.termContainer &&
        typeof els.termContainer.contains === "function" &&
        els.termContainer.contains(active)
      );
      if (active && typeof active.blur === "function") {
        try { active.blur(); } catch (_) {}
      }
      if (state.term && typeof state.term.blur === "function") {
        try { state.term.blur(); } catch (_) {}
      }
    }

    els.permissionModal.classList.remove("hidden");

    if (wasHidden && typeof els.permissionModal.focus === "function") {
      try {
        els.permissionModal.focus({ preventScroll: true });
      } catch (_) {
        try { els.permissionModal.focus(); } catch (_) {}
      }
    }
  }

  window.__rtdAlertHelpers = {
    detectAgentName,
    detectPermissionRequest,
    needsHumanAttention,
    socketFromPaneID,
    isAlertPinned,
    sortAlerts,
    isPermissionAlertStillActive,
  };

  function syncAlertConfigUI() {
    if (els.cfgHumanOnly) {
      els.cfgHumanOnly.checked = !!state.humanOnlyAlerts;
    }
    const node = activeNode();
    const cfg = node ? node.alertConfig : null;
    els.cfgNewText.disabled = !cfg;
    els.cfgAttention.disabled = !cfg;
    els.cfgCooldown.disabled = !cfg;
    els.btnSaveAlertCfg.disabled = !cfg;
    els.btnSaveAlertCfg.title = node ? `保存到 ${node.hostname}` : "";
    if (!cfg) return;
    els.cfgNewText.checked = !!cfg.notify_on_new_text;
    els.cfgAttention.checked = !!cfg.notify_on_attention;
    els.cfgCooldown.value = String(cfg.cooldown_seconds ?? 5);
  }

  function alertKindLabel(kind) {
    switch (kind) {
      case "new_text": return "新文本";
      case "needs_attention": return "需干预";
      case "error": return "异常";
      case "auto_handled": return "自动处理";
      default: return kind;
    }
  }

  function rememberAlertID(node, id) {
    if (!id) return;
    if (!(node.knownAlertIDs instanceof Set)) {
      node.knownAlertIDs = new Set();
    }
    if (node.knownAlertIDs.has(id)) {
      node.knownAlertIDs.delete(id);
    }
    node.knownAlertIDs.add(id);
    while (node.knownAlertIDs.size > 2000) {
      const oldest = node.knownAlertIDs.values().next().value;
      node.knownAlertIDs.delete(oldest);
    }
  }

  function onLiveAlert(node, alert) {
    if (!isNodeActive(node)) return;
    const perm = detectPermissionRequest(alert);
    if (state.humanOnlyAlerts && !needsHumanAttention(alert)) {
      return;
    }
    const pinned = isAlertPinned(node, alert);
    const pinPrefix = pinned ? "📌 " : "";
    const baseTitle = perm.isPermission
      ? `${pinPrefix}[${perm.agent.label} 权限申请] ${alert.target || alert.session_name || ""}`.trim()
      : `${pinPrefix}${alert.title || alertKindLabel(alert.kind)}`;
    const title = (state.nodes.length > 1 || (alert.node && alert.node !== node.hostname))
      ? `[${alert.node || node.hostname}] ${baseTitle}`
      : baseTitle;

    if (perm.isPermission && !alert.acked) {
      enqueuePermissionAlert(node, alert);
    } else {
      const toastKind = (pinned || alert.kind === "needs_attention" || alert.kind === "error") ? "attention" : "auto";
      showToast(title, (alert.body || "").slice(0, 120), toastKind, () => {
        jumpToAlert(node, alert);
      });
    }

    if (state.notifyEnabled && "Notification" in window && Notification.permission === "granted") {
      const n = new Notification(title || "RemoteTmux 提醒", {
        body: alert.body || alert.reason || "",
        tag: `${node.id}:${alert.pane_id || alert.id}`,
      });
      n.onclick = () => {
        window.focus();
        jumpToAlert(node, alert);
      };
    }
  }

  async function jumpToAlert(node, alert, { skipAck = false } = {}) {
    els.alertsModal.classList.add("hidden");
    if (!isNodeActive(node)) return;
    if (!skipAck && alert.id && !alert.acked) {
      nodeAPI(node, `/api/alerts/${encodeURIComponent(alert.id)}/ack`, { method: "POST" }).catch(() => {});
    }
    if (alert.pane_id) {
      const found = allPanes().find((p) => p._node === node && p.pane_id === alert.pane_id);
      if (found) {
        setViewMode("terminal");
        selectPane(found);
      }
    }
  }

  function renderAlertsList() {
    const rawTotal = totalRawAlertsCount();
    const alerts = allAlerts({ humanOnly: state.humanOnlyAlerts });
    const filteredOut = Math.max(0, rawTotal - alerts.length);
    if (els.alertsFilterSummary) {
      if (state.humanOnlyAlerts) {
        els.alertsFilterSummary.textContent = filteredOut > 0
          ? `已自动过滤 ${filteredOut} 条无需人类关注的消息 · 未读提醒按先后顺序排列`
          : "仅显示需人类关注的消息 · 未读提醒按先后顺序排列";
      } else {
        els.alertsFilterSummary.textContent = `显示全部 ${alerts.length} 条消息 · 未读提醒按先后顺序排列`;
      }
    }
    if (alerts.length === 0) {
      els.alertsList.innerHTML = `<div class="empty-state" style="padding:16px">${state.humanOnlyAlerts && filteredOut > 0 ? `暂无需要人类关注的提醒（已过滤 ${filteredOut} 条普通输出/自动处理消息）。` : "暂无提醒记录。当终端出现需要人类关注的事件或权限申请时会实时显示在这里。"}</div>`;
      return;
    }
    const multiHost = state.nodes.length > 1;
    els.alertsList.innerHTML = "";
    let unreadOrder = 0;
    for (const a of alerts) {
      const owner = a._node;
      const perm = a._perm || detectPermissionRequest(a);
      const row = document.createElement("div");
      row.className = `alert-item kind-${a.kind}` + (a.acked ? " acked" : "") + (perm.isPermission ? " is-permission" : "");
      const t = a.created_at ? new Date(a.created_at).toLocaleTimeString() : "";
      const hostPrefix = (multiHost || (a.node && owner && a.node !== owner.hostname))
        ? `<span class="host-tag">${escapeHTML(a._host)}</span>`
        : "";
      const orderTag = !a.acked ? `<span class="queue-order-tag">#${++unreadOrder}</span>` : "";
      const pinTag = a._pinned ? `<span class="pin-tag">📌 Pin</span>` : "";
      const permTag = perm.isPermission
        ? `<span class="agent-badge agent-${perm.agent.id}" style="margin-right:4px">🔐 ${escapeHTML(perm.agent.label)}</span>`
        : "";
      row.innerHTML = `
        <div class="alert-item-head">
          <span>${orderTag}${pinTag}${hostPrefix}${permTag}<b>[${alertKindLabel(a.kind)}]</b> ${escapeHTML(a.title || a.target || "")} <span style="color:var(--text-muted)">${t}</span></span>
          <span class="alert-row-btns"></span>
        </div>
        <div class="alert-item-body">${escapeHTML(a.body || "")}</div>
      `;
      const btns = row.querySelector(".alert-row-btns");
      if (perm.isPermission && !a.acked && owner) {
        const pop = document.createElement("button");
        pop.className = "small-btn";
        pop.textContent = "处理权限";
        pop.onclick = () => {
          if (!isPermissionAlertStillActive(owner, a)) {
            showToast("权限请求已失效", "该终端已不再等待此授权，可能已在终端中处理", "info");
            return;
          }
          els.alertsModal.classList.add("hidden");
          enqueuePermissionAlert(owner, a, { force: true });
        };
        btns.appendChild(pop);
      }
      if (a.pane_id && owner) {
        const go = document.createElement("button");
        go.className = "small-btn";
        if (btns.childNodes.length > 0) go.style.marginLeft = "4px";
        go.textContent = "查看";
        go.onclick = () => jumpToAlert(owner, a);
        btns.appendChild(go);
      }
      if (!a.acked && owner) {
        const ack = document.createElement("button");
        ack.className = "small-btn";
        ack.style.marginLeft = "4px";
        ack.textContent = "已读";
        ack.onclick = () => nodeAPI(owner, `/api/alerts/${encodeURIComponent(a.id)}/ack`, { method: "POST" }).catch(() => {});
        btns.appendChild(ack);
      }
      els.alertsList.appendChild(row);
    }
  }

  function handleAttentionEvent(node, pane) {
    showToast(
      `需干预: ${pane.target}`,
      `${pane.reason || "等待操作"}`,
      "attention",
      () => {
        const found = allPanes().find((p) => p._key === `${node.id}::${pane.pane_id}`);
        if (found) {
          setViewMode("terminal");
          selectPane(found);
        }
      }
    );

    if (!state.notifyEnabled) return;
    if ("Notification" in window && Notification.permission === "granted") {
      const n = new Notification(`[${node.hostname}] 需干预: ${pane.target}`, {
        body: `${pane.reason || "等待操作"}\n${pane.preview || ""}`,
        tag: `${node.id}:${pane.pane_id}`,
      });
      n.onclick = () => {
        window.focus();
        const found = allPanes().find((p) => p._key === `${node.id}::${pane.pane_id}`);
        if (found) {
          setViewMode("terminal");
          selectPane(found);
        }
      };
    }
  }

  function renderAll() {
    renderPaneList();
    if (state.viewMode === "grid") {
      renderGridView();
    }
  }

  function paneTitleHTML(p, multiHost) {
    const hostPrefix = `<span class="host-tag clickable" data-node-link="${escapeHTML(p._host)}" title="查看节点 ${escapeHTML(p._host)} 的资源与会话">${escapeHTML(p._host)}</span>`;
    const sockPrefix = p.socket_name && p.socket_name !== "default"
      ? `<span class="sock-tag">${escapeHTML(p.socket_name)}</span>`
      : "";
    return `${hostPrefix}${sockPrefix}${escapeHTML(p.session_name)}:${p.window_index}.${p.pane_index} <span style="color:var(--text-muted);font-weight:400">${escapeHTML(p.window_name)}</span>`;
  }

  function buildActionsRow(p) {
    if (!Array.isArray(p.suggested_actions) || p.suggested_actions.length === 0) return null;
    const actRow = document.createElement("div");
    actRow.className = "pane-actions";
    for (const act of p.suggested_actions) {
      const btn = document.createElement("button");
      btn.className = "quick-act-btn";
      btn.textContent = act.label;
      btn.onclick = async (ev) => {
        ev.stopPropagation();
        await sendToPane(p._node, p.pane_id, act);
      };
      actRow.appendChild(btn);
    }
    return actRow;
  }

  function renderPaneList() {
    const panes = allPanes();
    let attCount = 0, waitCount = 0, runCount = 0, idleCount = 0;
    for (const p of panes) {
      if (p.status === "needs_attention" || p.status === "error") {
        attCount++;
      } else if (p.status === "waiting_input") {
        attCount++;
        waitCount++;
      } else if (p.status === "running") {
        runCount++;
      } else {
        idleCount++;
      }
    }

    els.cntAll.textContent = panes.length;
    els.cntAtt.textContent = attCount;
    if (els.cntWait) els.cntWait.textContent = waitCount;
    els.cntRun.textContent = runCount;
    els.cntIdle.textContent = idleCount;

    if (attCount > 0) {
      els.attentionSummary.classList.remove("hidden");
      els.attentionCountText.textContent = `${attCount} 个终端需要你干预`;
      document.title = `(${attCount}) rmuxd · RemoteTmux`;
    } else {
      els.attentionSummary.classList.add("hidden");
      document.title = "rmuxd — RemoteTmux Agent Console";
    }

    const filtered = filteredPanes();
    if (filtered.length === 0) {
      els.paneList.innerHTML = `<div class="empty-state">${panes.length === 0 ? "当前没有运行中的 tmux 会话，点击右上角 ＋ 创建。" : "没有匹配的终端。"}</div>`;
      return;
    }

    const multiHost = state.nodes.length > 1;
    els.paneList.innerHTML = "";
    for (const p of filtered) {
      const card = document.createElement("div");
      card.className = `pane-card status-${p.status}` + (p._pinned ? " is-pinned" : "") + (p._key === state.selectedKey ? " selected" : "");
      card.onclick = () => {
        setViewMode("terminal");
        selectPane(p);
        els.sidebar.classList.remove("open");
      };

      const sourceTag = p.source === "llm" ? " · AI" : p.source === "auto" ? " · 自动" : p.source === "filter" ? " · 过滤" : "";
      const previewText = p.preview ? p.preview.split("\n").slice(-2).join("\n") : "(empty)";

      card.innerHTML = `
        <div class="pane-top">
          <div class="pane-title">${paneTitleHTML(p, multiHost)}</div>
          <div style="display:flex;align-items:center;gap:4px">
            <button type="button" class="pin-btn ${p._pinned ? "pinned" : ""}" title="${p._pinned ? "取消置顶" : "置顶并优先提醒此会话"}">📌</button>
            <span class="cmd-tag">${escapeHTML(p.current_command || "sh")}</span>
          </div>
        </div>
        <div class="pane-status-row">
          <span class="status-badge ${p.status}">${statusLabel(p.status)}${sourceTag}</span>
          <span class="pane-reason">${escapeHTML(p.reason || "")}</span>
          <span style="color:var(--text-muted);font-size:11px">${formatIdle(p.idle_seconds || 0)}</span>
        </div>
        <div class="pane-preview">${escapeHTML(previewText)}</div>
      `;
      const pinBtn = card.querySelector(".pin-btn");
      if (pinBtn) {
        pinBtn.onclick = (ev) => {
          ev.stopPropagation();
          togglePinPane(p);
        };
      }
      const nodeLink = card.querySelector("[data-node-link]");
      if (nodeLink) {
        nodeLink.onclick = (ev) => {
          ev.stopPropagation();
          openNodeView(p._host);
          els.sidebar.classList.remove("open");
        };
      }

      const actRow = buildActionsRow(p);
      if (actRow) card.appendChild(actRow);
      els.paneList.appendChild(card);
    }
  }

  function renderGridView() {
    const filtered = filteredPanes();
    if (filtered.length === 0) {
      els.gridContainer.innerHTML = `<div class="empty-state">暂无可展示的 tmux 会话。</div>`;
      return;
    }

    const multiHost = state.nodes.length > 1;
    els.gridContainer.innerHTML = "";
    for (const p of filtered) {
      const card = document.createElement("div");
      card.className = `grid-card status-${p.status}` + (p._pinned ? " is-pinned" : "");
      card.onclick = () => {
        setViewMode("terminal");
        selectPane(p);
      };

      const sourceTag = p.source === "llm" ? " · AI" : p.source === "auto" ? " · 自动" : "";
      card.innerHTML = `
        <div class="pane-top">
          <div class="pane-title">${paneTitleHTML(p, multiHost)}</div>
          <div style="display:flex;align-items:center;gap:4px">
            <button type="button" class="pin-btn ${p._pinned ? "pinned" : ""}" title="${p._pinned ? "取消置顶" : "置顶并优先提醒此会话"}">📌</button>
            <span class="cmd-tag">${escapeHTML(p.current_command || "sh")}</span>
          </div>
        </div>
        <div class="pane-status-row">
          <span class="status-badge ${p.status}">${statusLabel(p.status)}${sourceTag}</span>
          <span class="pane-reason">${escapeHTML(p.reason || "")}</span>
          <span style="color:var(--text-muted);font-size:11px">${formatIdle(p.idle_seconds || 0)}</span>
        </div>
        <div class="grid-preview">${escapeHTML(p.preview || "(empty)")}</div>
      `;
      const pinBtn = card.querySelector(".pin-btn");
      if (pinBtn) {
        pinBtn.onclick = (ev) => {
          ev.stopPropagation();
          togglePinPane(p);
        };
      }
      const nodeLink = card.querySelector("[data-node-link]");
      if (nodeLink) {
        nodeLink.onclick = (ev) => {
          ev.stopPropagation();
          openNodeView(p._host);
          els.sidebar.classList.remove("open");
        };
      }
      const actRow = buildActionsRow(p);
      if (actRow) card.appendChild(actRow);
      els.gridContainer.appendChild(card);
    }
  }

  function updateActiveHeader() {
    const p = findSelectedPane();
    if (!p) {
      if (els.btnActiveNode) els.btnActiveNode.classList.add("hidden");
      els.activeTarget.textContent = "未选择终端";
      els.activeStatusBadge.classList.add("hidden");
      els.activeReason.textContent = "";
      els.btnKillSession.classList.add("hidden");
      els.btnAnalyze.classList.add("hidden");
      if (els.btnPinSession) els.btnPinSession.classList.add("hidden");
      return;
    }
    if (els.btnActiveNode) {
      els.btnActiveNode.textContent = `🖥 ${p._host}`;
      els.btnActiveNode.classList.remove("hidden");
    }
    els.activeTarget.textContent = `${p.target} (${p.current_command})`;
    els.activeStatusBadge.textContent = statusLabel(p.status);
    els.activeStatusBadge.className = `status-badge ${p.status}`;
    els.activeReason.textContent = p.reason || "";
    els.btnKillSession.classList.remove("hidden");
    if (els.btnPinSession) {
      els.btnPinSession.classList.remove("hidden");
      els.btnPinSession.classList.toggle("pinned", !!p._pinned);
      els.btnPinSession.textContent = p._pinned ? "📌 已置顶" : "📌 Pin";
    }
    const paneLLMEnabled = p.llm_enabled !== undefined ? !!p.llm_enabled : !!(p._node && p._node.llmEnabled);
    if (paneLLMEnabled) {
      els.btnAnalyze.classList.remove("hidden");
    } else {
      els.btnAnalyze.classList.add("hidden");
    }
    syncTerminalGeometry(p);
  }

  function syncTerminalSessionBinding() {
    if (state.viewMode !== "terminal") return;
    const pane = findSelectedPane();
    if (!pane || !state.termBoundIdentity) return;
    const identity = `${pane._key}\u0000${pane.session_name || ""}`;
    if (state.termBoundIdentity === identity) return;
    state.termPassiveBinding = identity;
    openTerminalWS(pane, { resetOnOpen: true, allowResizeIntent: false });
  }

  function cancelTerminalResize() {
    termResizeDebouncer.cancel();
    state.lastSentTermSize = null;
    state.pendingTermResize = null;
  }

  function paneFillsWindow(pane) {
    return TerminalGeometry.paneFillsWindow(pane);
  }

  function sendTerminalResizeNow(ws, gen, paneID, dimensions) {
    const pane = findSelectedPane();
    if (!TerminalGeometry.canSendResize(
      { ws, gen, paneID },
      {
        autoResize: state.autoResize,
        hasTerminal: !!state.term,
        ws: state.termWS,
        gen: state.termGen,
        open: !!ws && ws.readyState === WebSocket.OPEN,
        paneID: pane && pane.pane_id,
        eligible: paneFillsWindow(pane),
      },
    )) return;
    const cols = dimensions && dimensions.cols;
    const rows = dimensions && dimensions.rows;
    if (!Number.isInteger(cols) || cols < 20 || cols > 500 || !Number.isInteger(rows) || rows < 5 || rows > 200) return;
    const key = `${cols}x${rows}`;
    if (state.lastSentTermSize === key) return;
    state.lastSentTermSize = key;
    try {
      state.termWS.send(JSON.stringify({ type: "resize", cols, rows }));
      if (state.pendingTermResize && state.pendingTermResize.paneID === paneID &&
          state.pendingTermResize.dimensions.cols === cols && state.pendingTermResize.dimensions.rows === rows) {
        state.pendingTermResize = null;
      }
    } catch (_) {}
  }

  function requestTerminalResize({ immediate = false } = {}) {
    const pane = findSelectedPane();
    const ws = state.termWS;
    const gen = state.termGen;
    const paneID = pane && pane.pane_id;
    let dimensions;
    try { dimensions = TerminalGeometry.localResizeProposal(pane, state.autoResize, state.fitAddon); } catch (_) {}
    if (!TerminalGeometry.reportedDimensions(pane) && state.fitAddon) {
      try { state.fitAddon.fit(); } catch (_) {}
    }
    if (!dimensions) {
      if (state.autoResize && paneFillsWindow(pane)) cancelTerminalResize();
      return;
    }
    if (!paneID) return;
    if (!ws || ws.readyState !== WebSocket.OPEN) return;
    const context = { ws, gen, paneID, selectedKey: state.selectedKey, dimensions };
    const scheduled = TerminalGeometry.scheduleResizeIntent(
      termResizeDebouncer,
      context,
      state.lastSentTermSize,
      immediate,
    );
    state.pendingTermResize = scheduled && !immediate ? context : null;
  }

  function syncTerminalGeometry(pane) {
    if (!state.term) return;
    const eligible = state.autoResize && paneFillsWindow(pane);
    if (state.lastTermResizeEligibility !== eligible) {
      cancelTerminalResize();
      state.lastTermResizeEligibility = eligible;
    }
    const reported = TerminalGeometry.reportedDimensions(pane);
    const currentReport = reported && {
      selectedKey: state.selectedKey,
      paneID: pane.pane_id,
      cols: reported.cols,
      rows: reported.rows,
      gen: state.termGen,
      ws: state.termWS,
    };
    const geometryChanged = TerminalGeometry.shouldRefreshGeometry(state.lastReportedTermSize, currentReport);
    if (geometryChanged && state.termWS && state.termWS.readyState === WebSocket.OPEN) {
      scheduleTerminalRepaint(currentReport);
    }
    if (currentReport) {
      state.lastReportedTermSize = currentReport;
      if (geometryChanged && state.lastSentTermSize && state.lastSentTermSize !== `${reported.cols}x${reported.rows}`) {
        state.lastSentTermSize = null;
      }
    } else {
      state.lastReportedTermSize = null;
    }
    if (reported) {
      TerminalGeometry.applyReportedGeometry(state.term, pane);
      return;
    }
    try { TerminalGeometry.applyReportedGeometry(state.term, pane, state.fitAddon); } catch (_) {}
  }

  function scheduleTerminalRepaint(context) {
    state.termRepaintContext = context;
    if (state.termRepaintTimer) clearTimeout(state.termRepaintTimer);
    state.termRepaintTimer = setTimeout(() => {
      state.termRepaintTimer = null;
      if (state.termGen !== context.gen || state.termWS !== context.ws ||
          state.viewMode !== "terminal" || state.selectedKey !== context.selectedKey ||
          !context.ws || context.ws.readyState !== WebSocket.OPEN) {
        if (state.termRepaintContext === context) state.termRepaintContext = null;
        return;
      }
      const pane = findSelectedPane();
      if (!pane || pane.pane_id !== context.paneID) {
        if (state.termRepaintContext === context) state.termRepaintContext = null;
        return;
      }
      if (state.termSupportsRepaint) sendTerminalRepaint(context);
    }, 100);
  }

  function sendTerminalRepaint(context) {
    const ws = state.termWS;
    const pane = findSelectedPane();
    if (!context || !state.termSupportsRepaint || !ws || ws.readyState !== WebSocket.OPEN ||
        context.gen !== state.termGen || context.ws !== ws || !pane ||
        pane._key !== context.selectedKey || pane.pane_id !== context.paneID) return false;
    if (!terminalParserAtBoundary(state.term)) {
      deferTerminalRepaint(context);
      return false;
    }
    try {
      ws.send(JSON.stringify({ type: "repaint" }));
      if (state.termRepaintContext === context) state.termRepaintContext = null;
      return true;
    } catch (_) {
      return false;
    }
  }

  function ensureTerminal() {
    if (state.term) return;
    const term = new Terminal({
      fontSize: state.fontSize,
      fontFamily: 'ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace',
      cursorBlink: true,
      scrollback: 5000,
      theme: {
        background: "#090c10",
        foreground: "#e6edf3",
        cursor: "#58a6ff",
      },
    });
    const fitAddon = new FitAddon.FitAddon();
    term.loadAddon(fitAddon);
    term.open(els.termContainer);

    term.onData((data) => {
      if (isPermissionModalOpen()) return;
      if (state.termWS && state.termWS.readyState === WebSocket.OPEN) {
        state.termWS.send(data);
      }
    });

    const ro = new ResizeObserver((entries) => {
      const entry = entries && entries[0];
      const rect = entry && entry.contentRect;
      if (!rect) return;
      const viewportKey = `${Math.round(rect.width)}x${Math.round(rect.height)}`;
      if (viewportKey === state.lastObservedTermViewport) return;
      state.lastObservedTermViewport = viewportKey;
      requestTerminalResize();
    });
    ro.observe(els.termContainer);

    state.term = term;
    state.fitAddon = fitAddon;
    state.resizeObserver = ro;
  }

  function clearTermReconnect() {
    if (state.termReconnectTimer) {
      clearTimeout(state.termReconnectTimer);
      state.termReconnectTimer = null;
    }
  }

  function closeTerminalWS() {
    cancelTerminalResize();
    if (state.termRepaintTimer) clearTimeout(state.termRepaintTimer);
    state.termRepaintTimer = null;
    state.termRepaintContext = null;
    state.termHydrationReady = true;
    state.termHydrationFrames = [];
    state.termExpectedRepaintSnapshot = null;
    state.termDeferredRepaint = null;
    state.termBoundIdentity = null;
    state.termGen++;
    clearTermReconnect();
    if (state.termWS) {
      const prev = state.termWS;
      state.termWS = null;
      if (prev._hb) prev._hb.stop();
      prev.onopen = null;
      prev.onmessage = null;
      prev.onerror = null;
      prev.onclose = null;
      try { prev.close(); } catch (_) {}
    }
  }

  function deferTerminalRepaint(context) {
    const pane = findSelectedPane();
    if (!pane || context.gen !== state.termGen || context.ws !== state.termWS ||
        pane._key !== context.selectedKey || pane.pane_id !== context.paneID) return;
    if (state.termRepaintTimer) clearTimeout(state.termRepaintTimer);
    state.termRepaintTimer = null;
    state.termRepaintContext = null;
    if (!state.termDeferredRepaint || state.termDeferredRepaint.gen !== context.gen || state.termDeferredRepaint.ws !== context.ws) {
      state.termDeferredRepaint = {
        gen: context.gen,
        ws: context.ws,
        selectedKey: context.selectedKey,
        paneID: context.paneID,
      };
    }
    state.term.write("", maybeRequestDeferredRepaint);
  }

  function scheduleTermReconnect(paneKey, gen, openOptions) {
    clearTermReconnect();
    const retryOptions = TerminalGeometry.retryOpenOptions(openOptions);
    const delay = reconnectDelayMs(state.termRetryAttempts || 0);
    state.termRetryAttempts = (state.termRetryAttempts || 0) + 1;
    state.termReconnectTimer = setTimeout(() => {
      state.termReconnectTimer = null;
      if (gen !== state.termGen) return;
      if (state.viewMode !== "terminal" || state.selectedKey !== paneKey) return;
      const current = findSelectedPane();
      if (!current || !state.nodes.includes(current._node)) return;
      openTerminalWS(current, retryOptions);
    }, delay);
  }

  function openTerminalWS(pane, options = {}) {
    const identity = `${pane._key}\u0000${pane.session_name || ""}`;
    if (state.termPassiveBinding === identity) {
      options = { ...options, resetOnOpen: true, allowResizeIntent: false };
    }
    const {
      resetOnOpen = false,
      hydrateLines = null,
      allowResizeIntent = true,
    } = options;
    closeTerminalWS();
    state.termHydrationReady = !resetOnOpen;
    state.termHydrationFrames = [];
    state.termExpectedRepaintSnapshot = null;
    state.termDeferredRepaint = null;
    state.termBoundIdentity = identity;
    state.termSupportsRepaint = false;
    const gen = state.termGen;
    const paneKey = pane._key;
    const lines = hydrateLines === null ? (resetOnOpen ? 60 : null) : hydrateLines;
    const linesParam = lines === null ? "" : `&lines=${lines}`;
    const repaintParams = pane.session_name
      ? `&repaint=1&hydrate_state=1&session=${encodeURIComponent(pane.session_name)}`
      : "";
    const termPath = (isSameOrigin(pane._node) || !pane._node.token)
      ? `/ws/terminal?target=${encodeURIComponent(pane.pane_id)}${linesParam}${repaintParams}`
      : `/ws/terminal?target=${encodeURIComponent(pane.pane_id)}${linesParam}${repaintParams}&token=${encodeURIComponent(pane._node.token)}`;
    const url = nodeWSURL(pane._node, termPath);
    const ws = new WebSocket(url);
    ws.binaryType = "arraybuffer";
    const retryOptions = TerminalGeometry.retryOpenOptions({ resetOnOpen, hydrateLines, allowResizeIntent });
    const hb = attachWSHeartbeat(ws, {
      onTimeout: () => {
        if (gen !== state.termGen || state.termWS !== ws) return;
        hb.stop();
        ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null;
        state.termWS = null;
        try { ws.close(); } catch (_) {}
        if (state.viewMode === "terminal" && state.selectedKey === paneKey) {
          const current = findSelectedPane();
          if (current && isNodeActive(current._node)) {
            state.termRetryAttempts = 0;
            openTerminalWS(current, retryOptions);
          }
        }
      }
    });
    state.termWS = ws;

    ws.onopen = () => {
      if (gen !== state.termGen || state.termWS !== ws) return;
      if (state.termPassiveBinding === identity) {
        state.termPassiveBinding = null;
      }
      clearTermReconnect();
      state.termRetryAttempts = 0;
      state.lastSentTermSize = null;
      hb.start();
      if (resetOnOpen && state.term) {
        state.termHydrationReady = false;
        state.term.write("", () => {
          if (gen !== state.termGen || state.termWS !== ws || !state.term) return;
          state.term.reset();
          state.termHydrationReady = true;
          drainTerminalHydrationFrames();
        });
      } else {
        state.termHydrationReady = true;
      }
      syncTerminalGeometry(findSelectedPane() || pane);
      if (allowResizeIntent) {
        requestTerminalResize({ immediate: true });
      }
      if (state.term && !isPermissionModalOpen()) state.term.focus();
    };
    ws.onmessage = (ev) => {
      hb.markAlive();
      if (gen !== state.termGen || state.termWS !== ws || !state.term) return;
      if (!state.termHydrationReady) {
        state.termHydrationFrames = state.termHydrationFrames || [];
        state.termHydrationFrames.push(ev.data);
        return;
      }
      writeTerminalFrame(ev.data);
    };
    ws.onerror = () => {
      hb.stop();
      if (gen !== state.termGen || state.termWS !== ws) return;
      try { ws.close(); } catch (_) {}
    };
    ws.onclose = () => {
      hb.stop();
      if (gen !== state.termGen || state.termWS !== ws) return;
      state.termWS = null;
      if (state.viewMode !== "terminal" || state.selectedKey !== paneKey) return;
      if (!state.nodes.includes(pane._node)) return;
      scheduleTermReconnect(paneKey, gen, retryOptions);
    };
  }

  function writeTerminalFrame(data) {
    if (!state.term) return;
    if (!state.termHydrationReady) {
      state.termHydrationFrames = state.termHydrationFrames || [];
      state.termHydrationFrames.push(data);
      return;
    }
    const expectedSnapshot = state.termExpectedRepaintSnapshot;
    if (expectedSnapshot && expectedSnapshot.gen === state.termGen && expectedSnapshot.ws === state.termWS &&
        data instanceof ArrayBuffer) {
      state.termExpectedRepaintSnapshot = null;
      if (expectedSnapshot.skip) return;
      state.termHydrationReady = false;
      const softWrapState = captureSoftWrapState(state.term);
      writeRepaintSnapshot(state.term, new Uint8Array(data), expectedSnapshot, () => {
        restorePendingLineWrap(state.term, expectedSnapshot.cursorX, expectedSnapshot.paneWidth);
        restoreSoftWrapState(state.term, softWrapState);
        state.termHydrationReady = true;
        drainTerminalHydrationFrames();
      });
      return;
    }
    if (data instanceof ArrayBuffer) {
      if (expectedSnapshot) state.termExpectedRepaintSnapshot = null;
      writeLiveTerminalFrame(new Uint8Array(data));
    } else {
      if (typeof data === "string" && data.startsWith("{")) {
        try {
          const ctrl = JSON.parse(data);
          if (ctrl && ctrl.type === "pong") return;
          if (ctrl && ctrl.type === "terminal_capabilities") {
            state.termSupportsRepaint = ctrl.repaint === true;
            if (state.termSupportsRepaint) maybeRequestDeferredRepaint();
            if (state.termSupportsRepaint && state.termRepaintContext && state.termRepaintTimer === null) {
              sendTerminalRepaint(state.termRepaintContext);
            }
            return;
          }
          if (ctrl && ctrl.type === "repaint_begin") {
            const gen = state.termGen;
            const ws = state.termWS;
            state.termExpectedRepaintSnapshot = ctrl.has_snapshot === true
              ? { gen, ws, cursorX: ctrl.cursor_x, paneWidth: ctrl.pane_width }
              : null;
            state.termHydrationReady = false;
            state.term.write("", () => {
              if (gen !== state.termGen || state.termWS !== ws || !state.term) return;
              if (!terminalParserAtBoundary(state.term)) {
                deferTerminalRepaint({ gen, ws, selectedKey: state.selectedKey, paneID: findSelectedPane()?.pane_id });
                if (ctrl.has_snapshot === true) {
                  state.termExpectedRepaintSnapshot = { gen, ws, skip: true };
                }
                state.termHydrationReady = true;
                drainTerminalHydrationFrames();
                return;
              }
              state.term.write("\u0018");
              if (typeof ctrl.alternate_on === "boolean") {
                TerminalGeometry.applyHydrationState(state.term, ctrl.alternate_on);
              }
              const releaseFrames = () => {
                if (gen !== state.termGen || state.termWS !== ws || !state.term) return;
                state.termHydrationReady = true;
                drainTerminalHydrationFrames();
              };
              if (ctrl.has_snapshot === true) state.term.write("", releaseFrames);
              else releaseFrames();
            });
            return;
          }
          if (ctrl && ctrl.type === "hydrate_state") {
            TerminalGeometry.applyHydrationState(state.term, ctrl.alternate_on);
            return;
          }
        } catch (_) {}
      }
      writeLiveTerminalFrame(data);
    }
  }

  function writeLiveTerminalFrame(data) {
    const deferred = state.termDeferredRepaint;
    if (!deferred || deferred.gen !== state.termGen || deferred.ws !== state.termWS) {
      state.term.write(data);
      return;
    }
    state.termHydrationReady = false;
    state.term.write(data, () => {
      if (deferred.gen !== state.termGen || deferred.ws !== state.termWS || !state.term) return;
      state.termHydrationReady = true;
      maybeRequestDeferredRepaint();
      drainTerminalHydrationFrames();
    });
  }

  function terminalParserAtBoundary(term) {
    const input = term && term._core && term._core._inputHandler;
    const parser = input && input._parser;
    const interim = input && input._utf8Decoder && input._utf8Decoder.interim;
    if (!parser || parser.currentState !== 0 || !interim || typeof interim.length !== "number") return false;
    for (let index = 0; index < interim.length; index++) {
      if (interim[index] !== 0) return false;
    }
    return true;
  }

  function maybeRequestDeferredRepaint() {
    const deferred = state.termDeferredRepaint;
    if (!deferred) return false;
    const pane = findSelectedPane();
    if (deferred.gen !== state.termGen || deferred.ws !== state.termWS ||
        deferred.selectedKey !== state.selectedKey || !pane || pane.pane_id !== deferred.paneID ||
        state.termBoundIdentity !== `${pane._key}\u0000${pane.session_name || ""}`) {
      state.termDeferredRepaint = null;
      return false;
    }
    if (!state.termSupportsRepaint || !terminalParserAtBoundary(state.term)) return false;
    state.termDeferredRepaint = null;
    try {
      deferred.ws.send(JSON.stringify({ type: "repaint" }));
      return true;
    } catch (_) {
      return false;
    }
  }

  function writeRepaintSnapshot(term, data, context, drained) {
    // Only clear xterm's active charset projection while painting ordinary snapshot text;
    // keep G0-G3 designations and the saved cursor intact for the following live stream.
    const core = term && term._core;
    const charsetService = core && core._charsetService;
    const canProjectDefaultCharset = !!charsetService &&
      Object.prototype.hasOwnProperty.call(charsetService, "charset");
    const activeCharset = canProjectDefaultCharset ? charsetService.charset : undefined;
    const activeGLevel = charsetService && charsetService.glevel;
    const activeCharsets = charsetService && Array.isArray(charsetService._charsets)
      ? charsetService._charsets.slice(0, 4)
      : null;
    const inputHandler = core && core._inputHandler;
    const activeAttributes = inputHandler && inputHandler._curAttrData;
    let savedActiveAttributes;
    let projectedAttributes;
    if (activeAttributes && typeof activeAttributes.clone === "function" && typeof activeAttributes.constructor === "function") {
      try {
        // clone() also copies extended underline/color and OSC 8 hyperlink state.
        savedActiveAttributes = activeAttributes.clone();
        projectedAttributes = new activeAttributes.constructor();
      } catch (_) {
        savedActiveAttributes = undefined;
        projectedAttributes = undefined;
      }
    }
    let restored = false;
    const restoreSnapshotState = () => {
      if (restored) return;
      restored = true;
      if (canProjectDefaultCharset && core._charsetService === charsetService) {
        const current = context.gen === state.termGen && context.ws === state.termWS && state.term === term;
        const sameDesignations = activeCharsets && charsetService.glevel === activeGLevel &&
          activeCharsets.every((charset, index) => charsetService._charsets[index] === charset);
        if (current || sameDesignations) charsetService.charset = activeCharset;
      }
      if (savedActiveAttributes && projectedAttributes && core._inputHandler === inputHandler &&
          inputHandler._curAttrData === projectedAttributes) {
        inputHandler._curAttrData = savedActiveAttributes;
      }
    };
    let completed = false;
    const finish = () => {
      restoreSnapshotState();
      if (completed) return;
      completed = true;
      if (context.gen === state.termGen && context.ws === state.termWS && state.term === term) drained();
    };
    if (canProjectDefaultCharset) charsetService.charset = undefined;
    if (savedActiveAttributes && projectedAttributes) inputHandler._curAttrData = projectedAttributes;
    try {
      term.write(data, finish);
    } catch (_) {
      finish();
    }
  }

  function restorePendingLineWrap(term, cursorX, paneWidth) {
    if (!term || !Number.isInteger(cursorX) || !Number.isInteger(paneWidth) || paneWidth <= 0 ||
        cursorX !== paneWidth || paneWidth !== term.cols) return false;
    const buffer = term && term._core && term._core._bufferService && term._core._bufferService.buffer;
    if (!buffer || typeof buffer.x !== "number") return false;
    buffer.x = term.cols;
    return true;
  }

  function captureSoftWrapState(term) {
    const core = term && term._core;
    const activeBuffer = core && core._bufferService && core._bufferService.buffer;
    const publicBuffer = term && term.buffer && term.buffer.active;
    if (!activeBuffer || !publicBuffer || typeof publicBuffer.getLine !== "function") return null;
    const width = term.cols;
    const firstVisible = publicBuffer.baseY;
    const lastVisible = Math.min(publicBuffer.length - 1, firstVisible + term.rows - 1);
    const captureLine = (index) => {
      const line = publicBuffer.getLine(index);
      if (!line || typeof line.getCell !== "function") return null;
      const cells = [];
      for (let column = 0; column < width; column++) {
        const cell = line.getCell(column);
        if (!cell) return null;
        cells.push([cell.getChars(), cell.getWidth()]);
      }
      return { text: line.translateToString(true), cells };
    };
    const wrappedRows = [];
    for (let index = firstVisible; index <= lastVisible; index++) {
      const line = publicBuffer.getLine(index);
      if (!line || !line.isWrapped || index === 0) continue;
      const row = captureLine(index);
      const previous = captureLine(index - 1);
      if (row && previous) wrappedRows.push({ index, row, previous });
    }
    return {
      buffer: activeBuffer,
      width,
      baseY: publicBuffer.baseY,
      wrappedRows,
    };
  }

  function restoreSoftWrapState(term, captured) {
    if (!term || !captured || term.cols !== captured.width) return 0;
    const core = term._core;
    const activeBuffer = core && core._bufferService && core._bufferService.buffer;
    const publicBuffer = term.buffer && term.buffer.active;
    if (activeBuffer !== captured.buffer || !publicBuffer || publicBuffer.baseY !== captured.baseY) return 0;
    const matches = (index, expected) => {
      const line = publicBuffer.getLine(index);
      if (!line || line.translateToString(true) !== expected.text) return false;
      for (let column = 0; column < captured.width; column++) {
        const cell = line.getCell(column);
        const before = expected.cells[column];
        if (!cell || cell.getChars() !== before[0] || cell.getWidth() !== before[1]) return false;
      }
      return true;
    };
    let restored = 0;
    for (const wrapped of captured.wrappedRows) {
      if (!matches(wrapped.index, wrapped.row) || !matches(wrapped.index - 1, wrapped.previous)) continue;
      const line = activeBuffer.lines && activeBuffer.lines.get(wrapped.index);
      if (!line) continue;
      line.isWrapped = true;
      restored++;
    }
    return restored;
  }

  function drainTerminalHydrationFrames() {
    const frames = state.termHydrationFrames || [];
    state.termHydrationFrames = [];
    for (let index = 0; index < frames.length; index++) {
      if (!state.termHydrationReady) {
        state.termHydrationFrames.push(...frames.slice(index));
        return;
      }
      writeTerminalFrame(frames[index]);
      if (!state.termHydrationReady && index + 1 < frames.length) {
        state.termHydrationFrames.push(...frames.slice(index + 1));
        return;
      }
    }
  }

  function recoverAllConnections() {
    for (const node of state.nodes) {
      if (!isNodeActive(node)) continue;
      if (node.ws && node.ws.readyState === WebSocket.OPEN) {
        if (node.ws._hb) node.ws._hb.probe(3500);
      } else if (!node.ws || node.ws.readyState >= WebSocket.CLOSING) {
        node.wsRetryAttempts = 0;
        clearNodeWSRetry(node);
        connectNodeWS(node);
      }
      if (node.alertsWS && node.alertsWS.readyState === WebSocket.OPEN) {
        if (node.alertsWS._hb) node.alertsWS._hb.probe(3500);
      } else if (!node.alertsWS || node.alertsWS.readyState >= WebSocket.CLOSING) {
        node.alertsRetryAttempts = 0;
        connectNodeAlertsWS(node);
      }
    }
    if (state.termWS && state.termWS.readyState === WebSocket.OPEN) {
      if (state.termWS._hb) state.termWS._hb.probe(3500);
    } else if (state.viewMode === "terminal") {
      const current = findSelectedPane();
      if (current && isNodeActive(current._node) &&
          (!state.termWS || state.termWS.readyState >= WebSocket.CLOSING)) {
        state.termRetryAttempts = 0;
        openTerminalWS(current, { resetOnOpen: true });
      }
    }
  }

  function selectPane(pane) {
    state.selectedKey = pane._key;
    state.termPassiveBinding = null;
    renderPaneList();
    updateActiveHeader();
    syncAlertConfigUI();

    els.termEmpty.classList.add("hidden");
    els.termContainer.classList.remove("hidden");
    ensureTerminal();

    if (state.term) {
      state.term.reset();
      syncTerminalGeometry(pane);
    }

    openTerminalWS(pane, { resetOnOpen: false });
  }

  async function sendToPane(node, paneId, payload) {
    if (!node || !paneId) return false;
    try {
      await nodeAPI(node, `/api/panes/${encodeURIComponent(paneId)}/send`, {
        method: "POST",
        body: payload,
      });
      return true;
    } catch (err) {
      console.error("sendToPane error:", err);
      return false;
    }
  }

  // Rules Manager
  async function openRulesModal() {
    const node = activeNode();
    if (!node) return showAuthModal();
    els.rulesHostLabel.textContent = node.hostname;
    els.rulesModal.classList.remove("hidden");
    await refreshRulesList(node);
  }

  async function refreshRulesList(node) {
    try {
      const data = await nodeAPI(node, "/api/rules");
      const list = data.rules || [];
      if (list.length === 0) {
        els.rulesList.innerHTML = `<div class="empty-state" style="padding:12px">暂无自定义规则，可在下方添加。</div>`;
        return;
      }
      els.rulesList.innerHTML = "";
      for (const r of list) {
        const row = document.createElement("div");
        row.className = "rule-row";
        const extra = r.action === "reply" ? ` → ${r.reply_key || r.reply_text}` : "";
        row.innerHTML = `<span><b>${escapeHTML(r.name)}</b> <code>[${escapeHTML(r.action)}${escapeHTML(extra)}]</code> /${escapeHTML(r.pattern)}/</span>`;
        const del = document.createElement("button");
        del.textContent = "删除";
        del.onclick = async () => {
          await nodeAPI(node, `/api/rules/${encodeURIComponent(r.id)}`, { method: "DELETE" });
          await refreshRulesList(node);
        };
        row.appendChild(del);
        els.rulesList.appendChild(row);
      }
    } catch (err) {
      els.rulesList.innerHTML = `<div class="empty-state">加载规则失败: ${escapeHTML(err.message)}</div>`;
    }
  }

  // Cmd/Ctrl + K Quick Switcher
  function openCmdK() {
    els.cmdkInput.value = "";
    state.cmdkIdx = 0;
    renderCmdK();
    els.cmdkModal.classList.remove("hidden");
    setTimeout(() => els.cmdkInput.focus(), 30);
  }

  function closeCmdK() {
    els.cmdkModal.classList.add("hidden");
  }

  function renderCmdK() {
    const q = els.cmdkInput.value.trim().toLowerCase();
    const items = allPanes().filter((p) => {
      if (!q) return true;
      return `${p._host} ${p.socket_name || ""} ${p.target} ${p.window_name} ${p.current_command} ${p.reason}`.toLowerCase().includes(q);
    });
    state.cmdkItems = items;
    if (state.cmdkIdx >= items.length) state.cmdkIdx = Math.max(0, items.length - 1);

    els.cmdkResults.innerHTML = "";
    if (items.length === 0) {
      els.cmdkResults.innerHTML = `<div class="empty-state" style="padding:14px">无匹配会话</div>`;
      return;
    }
    items.forEach((p, idx) => {
      const row = document.createElement("div");
      row.className = "cmdk-item" + (idx === state.cmdkIdx ? " active" : "");
      row.innerHTML = `
        <span><b>${escapeHTML(p.target)}</b> <span style="color:var(--text-muted)">${escapeHTML(p.current_command)} · ${escapeHTML(p._host)}</span></span>
        <span class="status-badge ${p.status}">${statusLabel(p.status)}</span>
      `;
      row.onclick = () => {
        closeCmdK();
        setViewMode("terminal");
        selectPane(p);
      };
      els.cmdkResults.appendChild(row);
    });
  }

  // Multi-Host Modal
  function renderNodesList() {
    els.nodesList.innerHTML = "";
    for (const n of state.nodes) {
      const row = document.createElement("div");
      row.className = "node-row";
      row.innerHTML = `<span>${n.connected ? "🟢" : "🔴"} <b>${escapeHTML(n.hostname)}</b> (${escapeHTML(n.baseURL)})</span>`;
      const delBtn = document.createElement("button");
      delBtn.textContent = "移除";
      delBtn.onclick = () => {
        const removedSelected = state.selectedKey && state.selectedKey.startsWith(`${n.id}::`);
        state.nodes = state.nodes.filter((x) => x !== n);
        disconnectNode(n);
        if (removedSelected) {
          state.selectedKey = null;
          closeTerminalWS();
          els.termContainer.classList.add("hidden");
          els.termEmpty.classList.remove("hidden");
        }
        saveNodesConfig();
        renderNodesList();
        renderAll();
        updateConnectionHeader();
        updateActiveHeader();
        updateAlertBadge();
        renderAlertsList();
        syncAlertConfigUI();
      };
      row.appendChild(delBtn);
      els.nodesList.appendChild(row);
    }
  }

  async function refreshHubPeersList() {
    const node = activeNode();
    if (!node || !node.connected) {
      els.hubPeersList.innerHTML = `<div class="empty-state" style="padding:8px">连接 Hub 后可管理远端汇总机器</div>`;
      return;
    }
    try {
      const data = await nodeAPI(node, "/api/peers", { skipAuthModal: true });
      const peers = data.peers || [];
      if (peers.length === 0) {
        els.hubPeersList.innerHTML = `<div class="empty-state" style="padding:8px">当前仅监控本机，可在下方添加远端 rmuxd 机器汇总。</div>`;
        return;
      }
      els.hubPeersList.innerHTML = "";
      for (const p of peers) {
        const row = document.createElement("div");
        row.className = "node-row";
        row.innerHTML = `<span>${p.connected ? "🟢" : "🔴"} <b>${escapeHTML(p.name)}</b> (${escapeHTML(p.base_url)}) · ${p.pane_count} panes</span>`;
        const del = document.createElement("button");
        del.textContent = "移除";
        del.onclick = async () => {
          await nodeAPI(node, `/api/peers/${encodeURIComponent(p.name)}`, { method: "DELETE" });
          await refreshHubPeersList();
        };
        row.appendChild(del);
        els.hubPeersList.appendChild(row);
      }
    } catch (err) {
      els.hubPeersList.innerHTML = `<div class="empty-state" style="padding:8px">加载失败: ${escapeHTML(err.message)}</div>`;
    }
  }

  function showAuthModal() {
    const wasHidden = els.authModal.classList.contains("hidden");
    renderNodesList();
    refreshHubPeersList();
    if (wasHidden) {
      els.nodeUrlInput.value = "";
      els.tokenInput.value = "";
      els.authModal.classList.remove("hidden");
      setTimeout(() => els.tokenInput.focus(), 50);
    }
  }

  function hideAuthModal() {
    els.authModal.classList.add("hidden");
  }

  function escapeHTML(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  // Event Bindings
  els.btnViewTerm.onclick = () => {
    setViewMode("terminal");
    const current = findSelectedPane();
    if (current && (!state.termWS || state.termWS.readyState >= WebSocket.CLOSING)) {
      openTerminalWS(current, { resetOnOpen: true });
    }
  };
  els.btnViewGrid.onclick = () => setViewMode("grid");
  if (els.btnViewNodes) {
    els.btnViewNodes.onclick = () => {
      state.focusedNodeName = null;
      setViewMode("nodes");
    };
  }
  if (els.btnRefreshNodes) {
    els.btnRefreshNodes.onclick = () => refreshNodesView();
  }
  if (els.btnActiveNode) {
    els.btnActiveNode.onclick = () => {
      const p = findSelectedPane();
      if (p) openNodeView(p._host);
    };
  }

  els.searchInput.oninput = () => {
    state.search = els.searchInput.value.trim();
    renderAll();
  };

  document.querySelectorAll(".filter-pill").forEach((btn) => {
    btn.onclick = () => {
      document.querySelectorAll(".filter-pill").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      state.filter = btn.dataset.filter;
      renderAll();
    };
  });

  function applySidebarCollapsed(collapsed, save = true) {
    if (!els.appShell) return;
    els.appShell.classList.toggle("sidebar-collapsed", !!collapsed);
    if (save) {
      try { localStorage.setItem("rtd_sidebar_collapsed", collapsed ? "1" : "0"); } catch (_) {}
    }
    setTimeout(() => {
      syncTerminalGeometry(findSelectedPane());
    }, 220);
  }

  if (localStorage.getItem("rtd_sidebar_collapsed") === "1") {
    applySidebarCollapsed(true, false);
  }

  function toggleSidebar() {
    if (window.innerWidth <= 820) {
      els.sidebar.classList.toggle("open");
    } else {
      const next = !els.appShell.classList.contains("sidebar-collapsed");
      applySidebarCollapsed(next, true);
    }
  }

  els.btnToggleSidebar.onclick = () => toggleSidebar();
  window.addEventListener("keydown", (e) => {
    if ((e.metaKey || e.ctrlKey) && !e.shiftKey && !e.altKey && e.key.toLowerCase() === "b") {
      e.preventDefault();
      toggleSidebar();
    }
  });
  els.btnSettings.onclick = () => showAuthModal();
  els.btnCloseAuth.onclick = () => hideAuthModal();
  els.btnCmdk.onclick = () => openCmdK();
  els.btnRules.onclick = () => openRulesModal();
  els.btnCloseRules.onclick = () => els.rulesModal.classList.add("hidden");

  els.ruleAction.onchange = () => {
    els.ruleReplyFields.classList.toggle("hidden", els.ruleAction.value !== "reply");
  };

  els.ruleForm.onsubmit = async (e) => {
    e.preventDefault();
    const node = activeNode();
    if (!node) return;
    try {
      await nodeAPI(node, "/api/rules", {
        method: "POST",
        body: {
          id: "rule-" + Date.now(),
          name: els.ruleName.value.trim(),
          enabled: true,
          action: els.ruleAction.value,
          pattern: els.rulePattern.value.trim(),
          session_regex: els.ruleSession.value.trim(),
          reply_text: els.ruleReplyText.value,
          reply_key: els.ruleReplyKey.value.trim(),
          reply_enter: els.ruleReplyKey.value.trim() === "",
        },
      });
      els.ruleName.value = "";
      els.rulePattern.value = "";
      els.ruleSession.value = "";
      els.ruleReplyText.value = "";
      els.ruleReplyKey.value = "";
      await refreshRulesList(node);
      showToast("规则已保存", "新规则立即生效", "auto");
    } catch (err) {
      alert("保存规则失败: " + err.message);
    }
  };

  els.cmdkInput.oninput = () => {
    state.cmdkIdx = 0;
    renderCmdK();
  };
  els.cmdkInput.onkeydown = (e) => {
    if (e.key === "Escape") {
      closeCmdK();
    } else if (e.key === "ArrowDown") {
      e.preventDefault();
      state.cmdkIdx = Math.min(state.cmdkItems.length - 1, state.cmdkIdx + 1);
      renderCmdK();
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      state.cmdkIdx = Math.max(0, state.cmdkIdx - 1);
      renderCmdK();
    } else if (e.key === "Enter" && state.cmdkItems[state.cmdkIdx]) {
      e.preventDefault();
      const chosen = state.cmdkItems[state.cmdkIdx];
      closeCmdK();
      setViewMode("terminal");
      selectPane(chosen);
    }
  };
  els.cmdkModal.onclick = (e) => {
    if (e.target === els.cmdkModal) closeCmdK();
  };

  window.addEventListener("keydown", (e) => {
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
      e.preventDefault();
      if (els.cmdkModal.classList.contains("hidden")) openCmdK();
      else closeCmdK();
    }
  });

  els.hubPeerForm.onsubmit = async (e) => {
    e.preventDefault();
    const node = activeNode();
    if (!node) return;
    try {
      await nodeAPI(node, "/api/peers", {
        method: "POST",
        body: {
          name: els.peerNameInput.value.trim(),
          base_url: els.peerUrlInput.value.trim(),
          token: els.peerTokenInput.value.trim(),
        },
      });
      els.peerNameInput.value = "";
      els.peerUrlInput.value = "";
      els.peerTokenInput.value = "";
      await refreshHubPeersList();
      showToast("已添加远程节点", "Hub 正在连接并汇总其 tmux 会话", "auto");
    } catch (err) {
      alert("添加远端节点失败: " + err.message);
    }
  };

  if (els.clusterTokenForm) {
    els.clusterTokenForm.onsubmit = async (e) => {
      e.preventDefault();
      const node = activeNode();
      if (!node) return;
      const newToken = els.clusterTokenInput.value.trim();
      try {
        const res = await nodeAPI(node, "/api/auth/token", {
          method: "PUT",
          body: { token: newToken },
        });
        node.token = newToken;
        node.openMode = !newToken;
        saveNodesConfig();
        els.clusterTokenInput.value = "";
        let msg = newToken
          ? `已保存到 ${res.token_file || "~/.config/rmuxd/token"}，并按新 Cluster 重连`
          : "已清空 Token，切回无 Token 开放模式";
        if (res.env_override_warning) {
          msg += "（注意：当前进程由 RTMUX_TOKEN/--token 启动，重启前请同步更新 env 配置）";
        }
        showToast("集群 Token 已更新", msg, "auto");
        connectNode(node);
      } catch (err) {
        alert("更新集群 Token 失败: " + err.message);
      }
    };
  }

  els.authForm.onsubmit = (e) => {
    e.preventDefault();
    const baseURL = normalizeBaseURL(els.nodeUrlInput.value);
    const token = els.tokenInput.value.trim();

    let node = state.nodes.find((n) => normalizeBaseURL(n.baseURL) === baseURL);
    if (node) {
      node.token = token;
    } else {
      node = createNodeState({
        id: `node-${Date.now()}`,
        baseURL,
        token,
      });
      state.nodes.push(node);
    }
    saveNodesConfig();
    hideAuthModal();
    connectNode(node);
  };

  let newSessionModalGen = 0;
  let newSessionNodeTouched = false;

  function loadRecentDirsMap() {
    try {
      const raw = JSON.parse(localStorage.getItem("rtd_recent_dirs") || "{}");
      return raw && typeof raw === "object" ? raw : {};
    } catch (_) {
      return {};
    }
  }

  function recentDirKey(hubNode, peerName) {
    const machine = peerName || (hubNode && hubNode.hostname) || "local";
    return `${(hubNode && hubNode.id) || "default"}::${machine}`;
  }

  function recordRecentDir(hubNode, peerName, dir) {
    const clean = (dir || "").trim();
    if (!clean || !hubNode) return;
    const map = loadRecentDirsMap();
    const key = recentDirKey(hubNode, peerName);
    const prev = Array.isArray(map[key]) ? map[key] : [];
    map[key] = [clean, ...prev.filter((d) => d !== clean)].slice(0, 8);
    try {
      localStorage.setItem("rtd_recent_dirs", JSON.stringify(map));
    } catch (_) {}
  }

  function dirSuggestionsForMachine(hubNode, peerName) {
    if (!hubNode) return [];
    const items = [];
    const seen = new Set();
    const targetMachine = peerName || hubNode.hostname;

    // 1. Prioritize currently selected pane's path if it belongs to this machine
    const sel = findSelectedPane();
    if (sel && sel._node === hubNode && sel.current_path) {
      const selMachine = sel.node || hubNode.hostname;
      if (selMachine === targetMachine && !seen.has(sel.current_path)) {
        seen.add(sel.current_path);
        items.push({ path: sel.current_path, source: "pane" });
      }
    }

    // 2. All active tmux panes' current_path on the target machine
    for (const p of hubNode.panes || []) {
      const pMachine = p.node || hubNode.hostname;
      if (pMachine !== targetMachine) continue;
      const cp = (p.current_path || "").trim();
      if (!cp || seen.has(cp)) continue;
      seen.add(cp);
      items.push({ path: cp, source: "pane" });
    }

    // 3. Recently used directories on this machine (localStorage)
    const map = loadRecentDirsMap();
    const recent = map[recentDirKey(hubNode, peerName)] || [];
    for (const d of recent) {
      const clean = String(d || "").trim();
      if (!clean || seen.has(clean)) continue;
      seen.add(clean);
      items.push({ path: clean, source: "recent" });
    }
    return items;
  }

  function shortDirLabel(fullPath) {
    const parts = String(fullPath || "").split("/").filter(Boolean);
    if (parts.length <= 2) return fullPath;
    return `…/${parts.slice(-2).join("/")}`;
  }

  function renderNewSessionDirSuggestions(hubNode, peerName) {
    if (!els.newSessDirChips || !els.newSessDirList) return;
    const suggestions = dirSuggestionsForMachine(hubNode, peerName);
    els.newSessDirList.innerHTML = "";
    els.newSessDirChips.innerHTML = "";

    const currentVal = (els.newSessDir.value || "").trim();
    for (const item of suggestions) {
      const opt = document.createElement("option");
      opt.value = item.path;
      els.newSessDirList.appendChild(opt);

      const chip = document.createElement("button");
      chip.type = "button";
      chip.className = "dir-chip" + (currentVal === item.path ? " active" : "");
      chip.title = item.path;
      chip.innerHTML = `<span class="dir-chip-path">${escapeHTML(shortDirLabel(item.path))}</span><span class="dir-chip-tag ${item.source === "recent" ? "recent" : ""}">${item.source === "recent" ? "最近" : "会话"}</span>`;
      chip.onclick = () => {
        els.newSessDir.value = item.path;
        renderNewSessionDirSuggestions(hubNode, peerName);
      };
      els.newSessDirChips.appendChild(chip);
    }
  }

  function renderNewSessionNodeOptions(hubNode, peers, defaultPeerName, { preserveSelection = false } = {}) {
    if (!els.newSessNode || !hubNode) return;
    const prevVal = els.newSessNode.value;
    els.newSessNode.innerHTML = "";

    const localOpt = document.createElement("option");
    localOpt.value = "";
    localOpt.textContent = `${hubNode.hostname || "local"} (Hub 本机)`;
    els.newSessNode.appendChild(localOpt);

    const seen = new Set([hubNode.hostname]);
    for (const p of peers) {
      if (!p || !p.name || seen.has(p.name)) continue;
      seen.add(p.name);
      const opt = document.createElement("option");
      opt.value = p.name;
      opt.textContent = `${p.connected ? "🟢" : "🔴"} ${p.name}${p.connected ? "" : " (离线)"}`;
      els.newSessNode.appendChild(opt);
    }

    const canKeepPrev = preserveSelection && (
      newSessionNodeTouched
        ? (prevVal === "" || seen.has(prevVal))
        : (prevVal && seen.has(prevVal))
    );
    if (canKeepPrev) {
      els.newSessNode.value = prevVal;
    } else if (defaultPeerName && seen.has(defaultPeerName) && defaultPeerName !== hubNode.hostname) {
      els.newSessNode.value = defaultPeerName;
    } else {
      els.newSessNode.value = "";
    }
    renderNewSessionDirSuggestions(hubNode, els.newSessNode.value);
  }

  if (els.newSessNode) {
    els.newSessNode.onchange = () => {
      newSessionNodeTouched = true;
      const hubNode = state.newSessionHubNode || activeNode();
      if (!hubNode) return;
      renderNewSessionDirSuggestions(hubNode, els.newSessNode.value);
    };
  }
  if (els.newSessDir) {
    els.newSessDir.oninput = () => {
      const hubNode = state.newSessionHubNode || activeNode();
      if (!hubNode || !els.newSessNode) return;
      const cur = els.newSessDir.value.trim();
      els.newSessDirChips.querySelectorAll(".dir-chip").forEach((c) => {
        c.classList.toggle("active", c.title === cur);
      });
    };
  }

  function closeNewSessionModal() {
    newSessionModalGen++;
    newSessionNodeTouched = false;
    state.newSessionHubNode = null;
    if (els.newSessNode) {
      els.newSessNode.value = "";
    }
    if (els.newSessionModal) {
      els.newSessionModal.classList.add("hidden");
    }
  }

  async function openNewSessionModalForNode(hubNode, defaultPeer) {
    if (!isNodeActive(hubNode)) return showAuthModal();
    state.newSessionHubNode = hubNode;
    const gen = ++newSessionModalGen;
    newSessionNodeTouched = false;

    // Immediately populate from panes we already know, and ensure the clicked
    // peer is present even when it has no active panes.
    const knownPeers = [];
    for (const p of hubNode.panes || []) {
      if (p.node && p.node !== hubNode.hostname) {
        knownPeers.push({ name: p.node, connected: true });
      }
    }
    const cachedNodes = state.hubNodesCache && Array.isArray(state.hubNodesCache[hubNode.id])
      ? state.hubNodesCache[hubNode.id]
      : [];
    const defaultPeerInfo = cachedNodes.find((n) => n && n.name === defaultPeer);
    if (defaultPeer && defaultPeer !== hubNode.hostname && !knownPeers.some((p) => p.name === defaultPeer)) {
      knownPeers.push({
        name: defaultPeer,
        connected: defaultPeerInfo ? !!defaultPeerInfo.connected : true,
      });
    }
    if (els.newSessNode) els.newSessNode.value = "";
    renderNewSessionNodeOptions(hubNode, knownPeers, defaultPeer, { preserveSelection: false });
    els.newSessionModal.classList.remove("hidden");
    setTimeout(() => els.newSessName.focus(), 50);

    // Refresh authoritative peer list from Hub (/api/peers)
    try {
      const data = await nodeAPI(hubNode, "/api/peers", { skipAuthModal: true });
      if (gen !== newSessionModalGen || els.newSessionModal.classList.contains("hidden") || !isNodeActive(hubNode)) return;
      const refreshedPeers = Array.isArray(data.peers) ? data.peers.slice() : [];
      if (defaultPeer && defaultPeer !== hubNode.hostname && !newSessionNodeTouched && !refreshedPeers.some((p) => p && p.name === defaultPeer)) {
        refreshedPeers.push({
          name: defaultPeer,
          connected: defaultPeerInfo ? !!defaultPeerInfo.connected : true,
        });
      }
      renderNewSessionNodeOptions(hubNode, refreshedPeers, defaultPeer, { preserveSelection: true });
    } catch (_) {}
  }

  els.btnNewSession.onclick = () => {
    const hubNode = activeNode();
    if (!hubNode) return showAuthModal();
    const selectedPane = findSelectedPane();
    const defaultPeer = selectedPane && selectedPane._node === hubNode ? (selectedPane.node || "") : "";
    openNewSessionModalForNode(hubNode, defaultPeer);
  };
  els.btnCancelNew.onclick = () => closeNewSessionModal();

  els.newSessionForm.onsubmit = async (e) => {
    e.preventDefault();
    const targetNode = state.newSessionHubNode || activeNode();
    if (!targetNode || !isNodeActive(targetNode)) {
      closeNewSessionModal();
      return;
    }
    const gen = newSessionModalGen;
    const peerName = els.newSessNode ? els.newSessNode.value.trim() : "";
    const body = {
      name: els.newSessName.value.trim(),
      dir: els.newSessDir.value.trim(),
      command: els.newSessCmd.value.trim(),
    };
    if (peerName) {
      body.node = peerName;
    }
    try {
      await nodeAPI(targetNode, "/api/sessions", {
        method: "POST",
        body,
      });
      if (body.dir) {
        recordRecentDir(targetNode, peerName, body.dir);
      }
      const hostName = peerName || targetNode.hostname;
      showToast("会话已创建", `[${hostName}] ${body.name}`, "auto");
      if (gen === newSessionModalGen) {
        els.newSessName.value = "";
        els.newSessDir.value = "";
        els.newSessCmd.value = "";
        closeNewSessionModal();
      }
    } catch (err) {
      alert("创建失败: " + err.message);
    }
  };

  els.btnKillSession.onclick = async () => {
    const p = findSelectedPane();
    if (!p) return;
    if (!confirm(`确定要结束 [${p._host}] 的 tmux 会话 "${p.session_name}" 吗？`)) return;
    try {
      const params = new URLSearchParams();
      if (p.node) params.set("node", p.node);
      if (p.socket_name) params.set("socket", p.socket_name);
      const q = params.toString() ? `?${params.toString()}` : "";
      await nodeAPI(p._node, `/api/sessions/${encodeURIComponent(p.session_name)}${q}`, { method: "DELETE" });
      state.selectedKey = null;
      closeTerminalWS();
      els.termContainer.classList.add("hidden");
      els.termEmpty.classList.remove("hidden");
      updateActiveHeader();
    } catch (err) {
      alert("结束失败: " + err.message);
    }
  };

  if (els.btnPinSession) {
    els.btnPinSession.onclick = () => {
      const p = findSelectedPane();
      if (p) togglePinPane(p);
    };
  }

  els.btnAnalyze.onclick = async () => {
    const p = findSelectedPane();
    if (!p) return;
    els.btnAnalyze.textContent = "⏳ 分析中...";
    try {
      await nodeAPI(p._node, `/api/panes/${encodeURIComponent(p.pane_id)}/analyze`, { method: "POST" });
    } catch (err) {
      alert("AI 分析失败: " + err.message);
    } finally {
      els.btnAnalyze.textContent = "✨ AI精判";
    }
  };

  function updateAutoResizeButton() {
    if (!els.btnAutoResize) return;
    els.btnAutoResize.classList.toggle("active", state.autoResize);
    els.btnAutoResize.textContent = state.autoResize ? "⤢ 自适应" : "⤢ 固定尺寸";
  }
  updateAutoResizeButton();
  if (els.btnAutoResize) {
    els.btnAutoResize.onclick = () => {
      state.autoResize = !state.autoResize;
      try { localStorage.setItem("rtd_auto_resize", state.autoResize ? "1" : "0"); } catch (_) {}
      state.lastSentTermSize = null;
      updateAutoResizeButton();
      syncTerminalGeometry(findSelectedPane());
      if (state.autoResize) requestTerminalResize({ immediate: true });
    };
  }

  els.btnFontDec.onclick = () => {
    state.fontSize = Math.max(10, state.fontSize - 1);
    localStorage.setItem("rtmux_font", String(state.fontSize));
    if (state.term) {
      state.term.options.fontSize = state.fontSize;
      requestTerminalResize();
    }
  };

  els.btnFontInc.onclick = () => {
    state.fontSize = Math.min(24, state.fontSize + 1);
    localStorage.setItem("rtmux_font", String(state.fontSize));
    if (state.term) {
      state.term.options.fontSize = state.fontSize;
      requestTerminalResize();
    }
  };

  els.btnToggleTouchbar.onclick = () => {
    els.touchKeybar.classList.toggle("hidden");
    if (state.term) setTimeout(() => requestTerminalResize(), 50);
  };

  function updateBrowserNotifyBtn() {
    els.btnBrowserNotify.textContent = "桌面推送: " + (state.notifyEnabled ? "开" : "关");
  }
  updateBrowserNotifyBtn();

  els.btnNotify.onclick = () => {
    syncAlertConfigUI();
    renderAlertsList();
    els.alertsModal.classList.remove("hidden");
  };
  els.btnCloseAlerts.onclick = () => els.alertsModal.classList.add("hidden");

  if (els.cfgHumanOnly) {
    els.cfgHumanOnly.checked = !!state.humanOnlyAlerts;
    els.cfgHumanOnly.onchange = () => {
      state.humanOnlyAlerts = !!els.cfgHumanOnly.checked;
      localStorage.setItem("rtd_alerts_human_only", state.humanOnlyAlerts ? "1" : "0");
      updateAlertBadge();
      renderAlertsList();
    };
  }

  if (els.btnPermLater) {
    els.btnPermLater.onclick = () => {
      if (state.permissionQueue.length === 0) {
        els.permissionModal.classList.add("hidden");
        return;
      }
      const current = state.permissionQueue[0];
      retirePermissionEntry(current, { ack: false });
    };
  }

  if (els.btnPermJump) {
    els.btnPermJump.onclick = async () => {
      if (state.permissionQueue.length === 0) {
        els.permissionModal.classList.add("hidden");
        return;
      }
      const current = state.permissionQueue[0];
      if (current.inFlight) return;
      suppressPermFocusRestore = state.permissionQueue.length === 1;
      try {
        retirePermissionEntry(current, { ack: true });
      } finally {
        suppressPermFocusRestore = false;
      }
      await jumpToAlert(current.node, current.alert, { skipAck: true });
    };
  }

  els.btnBrowserNotify.onclick = async () => {
    if (!("Notification" in window)) {
      alert("当前浏览器不支持桌面通知");
      return;
    }
    if (Notification.permission === "default") {
      await Notification.requestPermission();
    }
    state.notifyEnabled = !state.notifyEnabled && Notification.permission === "granted";
    localStorage.setItem("rtmux_notify", state.notifyEnabled ? "1" : "0");
    updateBrowserNotifyBtn();
  };

  els.btnAckAll.onclick = async () => {
    await Promise.all(
      state.nodes.slice().map((node) =>
        nodeAPI(node, "/api/alerts/ack-all", { method: "POST", body: {} }).catch(() => {})
      )
    );
  };

  els.btnClearAlerts.onclick = async () => {
    await Promise.all(
      state.nodes.slice().map((node) =>
        nodeAPI(node, "/api/alerts", { method: "DELETE" }).catch(() => {})
      )
    );
  };

  els.btnSaveAlertCfg.onclick = async () => {
    const node = activeNode();
    if (!isNodeActive(node) || !node.alertConfig) return;
    const base = node.alertConfig;
    const nextCfg = Object.assign({}, base, {
      notify_on_new_text: els.cfgNewText.checked,
      notify_on_attention: els.cfgAttention.checked,
      cooldown_seconds: Math.max(0, parseInt(els.cfgCooldown.value || "5", 10)),
    });
    try {
      await nodeAPI(node, "/api/alerts/config", { method: "PUT", body: nextCfg });
      showToast("提醒规则已更新", nextCfg.notify_on_new_text ? "已开启「有新文本即提醒」" : "已关闭新文本提醒", "auto");
    } catch (err) {
      alert("保存提醒规则失败: " + err.message);
    }
  };

  function loadRecentReplies() {
    try {
      const arr = JSON.parse(localStorage.getItem("rtd_recent_replies") || "[]");
      return Array.isArray(arr) ? arr.filter((s) => typeof s === "string" && s.trim() !== "") : [];
    } catch (_) {
      return [];
    }
  }

  function recordRecentReply(text) {
    const clean = String(text || "").trim();
    if (!clean) return;
    const prev = loadRecentReplies();
    const next = [clean, ...prev.filter((s) => s !== clean)].slice(0, 8);
    try {
      localStorage.setItem("rtd_recent_replies", JSON.stringify(next));
    } catch (_) {}
  }

  let replyHistoryIdx = -1;
  let replyHistoryMatches = [];
  let replyHistoryQuery = "";

  function hideQuickReplyHistory() {
    replyHistoryIdx = -1;
    replyHistoryMatches = [];
    replyHistoryQuery = "";
    if (els.quickReplyHistory) els.quickReplyHistory.classList.add("hidden");
  }

  function renderQuickReplyHistory() {
    if (!els.quickReplyHistory) return;
    const all = loadRecentReplies();
    const q = replyHistoryQuery.trim().toLowerCase();
    const matches = q ? all.filter((s) => s.toLowerCase().includes(q)) : all;
    replyHistoryMatches = matches;
    if (matches.length === 0) {
      els.quickReplyHistory.classList.add("hidden");
      return;
    }
    if (replyHistoryIdx >= matches.length) replyHistoryIdx = matches.length - 1;

    els.quickReplyHistory.innerHTML = "";
    const head = document.createElement("div");
    head.className = "quick-reply-history-head";
    head.innerHTML = `<span>最近回复（点击填入，或点右侧直接发送）</span>`;
    const clearBtn = document.createElement("button");
    clearBtn.type = "button";
    clearBtn.className = "quick-reply-clear-btn";
    clearBtn.textContent = "清空";
    clearBtn.onmousedown = (ev) => ev.preventDefault();
    clearBtn.onclick = () => {
      try { localStorage.removeItem("rtd_recent_replies"); } catch (_) {}
      hideQuickReplyHistory();
    };
    head.appendChild(clearBtn);
    els.quickReplyHistory.appendChild(head);

    matches.forEach((item, idx) => {
      const row = document.createElement("div");
      row.className = "quick-reply-hist-item" + (idx === replyHistoryIdx ? " active" : "");
      row.onmousedown = (ev) => ev.preventDefault();
      row.onclick = () => {
        els.quickReplyInput.value = item;
        els.quickReplyInput.focus();
        hideQuickReplyHistory();
      };

      const txt = document.createElement("span");
      txt.className = "quick-reply-hist-text";
      txt.textContent = item;
      txt.title = item;
      row.appendChild(txt);

      const sendNow = document.createElement("button");
      sendNow.type = "button";
      sendNow.className = "quick-reply-hist-send";
      sendNow.textContent = "发送 ↵";
      sendNow.onmousedown = (ev) => ev.preventDefault();
      sendNow.onclick = async (ev) => {
        ev.stopPropagation();
        const p = findSelectedPane();
        if (!p) return;
        recordRecentReply(item);
        els.quickReplyInput.value = "";
        hideQuickReplyHistory();
        await sendToPane(p._node, p.pane_id, { text: item, enter: true });
      };
      row.appendChild(sendNow);
      els.quickReplyHistory.appendChild(row);
    });

    els.quickReplyHistory.classList.remove("hidden");
  }

  if (els.quickReplyInput) {
    els.quickReplyInput.onfocus = () => {
      replyHistoryIdx = -1;
      replyHistoryQuery = els.quickReplyInput.value || "";
      renderQuickReplyHistory();
    };
    els.quickReplyInput.oninput = () => {
      replyHistoryIdx = -1;
      replyHistoryQuery = els.quickReplyInput.value || "";
      renderQuickReplyHistory();
    };
    els.quickReplyInput.onblur = () => {
      setTimeout(() => hideQuickReplyHistory(), 120);
    };
    els.quickReplyInput.onkeydown = (e) => {
      if (e.isComposing || e.keyCode === 229) return;
      if (!replyHistoryMatches.length) return;
      if (e.key === "Escape") {
        hideQuickReplyHistory();
      } else if (e.key === "ArrowUp") {
        e.preventDefault();
        replyHistoryIdx = replyHistoryIdx <= 0 ? replyHistoryMatches.length - 1 : replyHistoryIdx - 1;
        els.quickReplyInput.value = replyHistoryMatches[replyHistoryIdx];
        renderQuickReplyHistory();
      } else if (e.key === "ArrowDown") {
        e.preventDefault();
        replyHistoryIdx = (replyHistoryIdx + 1) % replyHistoryMatches.length;
        els.quickReplyInput.value = replyHistoryMatches[replyHistoryIdx];
        renderQuickReplyHistory();
      }
    };
  }

  els.quickReplyForm.onsubmit = async (e) => {
    e.preventDefault();
    const p = findSelectedPane();
    if (!p) return;
    const text = els.quickReplyInput.value;
    if (text.trim()) {
      recordRecentReply(text);
    }
    els.quickReplyInput.value = "";
    hideQuickReplyHistory();
    await sendToPane(p._node, p.pane_id, { text, enter: true });
  };

  els.touchKeybar.querySelectorAll("button").forEach((btn) => {
    btn.onclick = async () => {
      const p = findSelectedPane();
      if (!p) return;
      if (btn.dataset.key) {
        await sendToPane(p._node, p.pane_id, { key: btn.dataset.key });
      } else if (btn.dataset.text !== undefined) {
        await sendToPane(p._node, p.pane_id, {
          text: btn.dataset.text,
          enter: btn.dataset.enter === "true",
        });
      }
    };
  });

  window.addEventListener("storage", (e) => {
    if (e.key === PINS_STORAGE_KEY || e.key === null) {
      clientPins = loadClientPins();
      if (typeof resortPermissionQueue === "function") resortPermissionQueue();
      if (typeof renderAll === "function") renderAll();
      if (typeof renderAlertsList === "function") renderAlertsList();
      if (typeof updateActiveHeader === "function") updateActiveHeader();
    }
  });

  window.addEventListener("online", recoverAllConnections);
  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible") {
      recoverAllConnections();
    }
  });

  setViewMode(state.viewMode);
  loadNodesConfig();
  if (state.nodes.length === 0) {
    (async () => {
      try {
        const res = await fetch(`${location.origin}/api/health`);
        if (res.ok) {
          const info = await res.json();
          if (info && info.auth_required === false) {
            const localNode = createNodeState({
              id: "local",
              baseURL: location.origin,
              token: "",
            });
            state.nodes.push(localNode);
            saveNodesConfig();
            connectNode(localNode);
            return;
          }
        }
      } catch (_) {}
      showAuthModal();
    })();
  } else {
    state.nodes.forEach(connectNode);
  }
})();
