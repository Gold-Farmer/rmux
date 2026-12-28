// Each visible terminal owns its socket, emulator and all asynchronous callbacks.
function createTerminalSession({
  container, app, findSelectedPane, isActive, isPermissionModalOpen,
  nodeWSURL, isSameOrigin, attachWSHeartbeat, isNodeActive, reconnectDelayMs,
}) {
  const state = {
    selectedKey: null,
    get nodes() { return app.nodes; },
    get viewMode() { return app.viewMode; },
    get fontSize() { return app.fontSize; },
    get autoResize() { return app.autoResize; },
    termWS: null,
    termReconnectTimer: null,
    termGen: 0,
    term: null,
    fitAddon: null,
    resizeObserver: null,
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
  };

  const termResizeDebouncer = TerminalGeometry.createResizeDebouncer(
    setTimeout, clearTimeout, 180,
    ({ ws, gen, paneID, dimensions }) => sendTerminalResizeNow(ws, gen, paneID, dimensions),
  );

  function syncTerminalSessionBinding(pane = findSelectedPane()) {
    if (state.viewMode !== "terminal") return;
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
    term.open(container);

    term.onData((data) => {
      if (state.term !== term || isPermissionModalOpen()) return;
      if (state.termWS && state.termWS.readyState === WebSocket.OPEN) {
        state.termWS.send(data);
      }
    });

    const ro = new ResizeObserver((entries) => {
      const entry = entries && entries[0];
      const rect = entry && entry.contentRect;
      if (state.term !== term || !rect || !rect.width || !rect.height) return;
      const viewportKey = `${Math.round(rect.width)}x${Math.round(rect.height)}`;
      if (viewportKey === state.lastObservedTermViewport) return;
      state.lastObservedTermViewport = viewportKey;
      requestTerminalResize();
    });
    ro.observe(container);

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
      if (isActive() && state.term && !isPermissionModalOpen()) state.term.focus();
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

  function dispose() {
    closeTerminalWS();
    state.resizeObserver?.disconnect();
    state.term?.dispose();
    state.term = null;
    state.fitAddon = null;
    state.resizeObserver = null;
    state.selectedKey = null;
    state.termPassiveBinding = null;
    state.lastReportedTermSize = null;
    state.lastTermResizeEligibility = null;
    state.lastObservedTermViewport = null;
    state.termRetryAttempts = 0;
  }

  return {
    state, ensureTerminal, openTerminalWS, closeTerminalWS, dispose,
    syncTerminalGeometry, syncTerminalSessionBinding, requestTerminalResize,
  };
}
