(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.TerminalGeometry = factory();
})(typeof globalThis === "undefined" ? this : globalThis, function () {
  function paneFillsWindow(pane) {
    const width = Number(pane && pane.width);
    const height = Number(pane && pane.height);
    const windowWidth = Number(pane && pane.window_width);
    const windowHeight = Number(pane && pane.window_height);
    return Number.isInteger(width) && width > 0 && Number.isInteger(height) && height > 0 &&
      Number.isInteger(windowWidth) && windowWidth > 0 && Number.isInteger(windowHeight) && windowHeight > 0 &&
      width === windowWidth && height === windowHeight;
  }

  function clampDimensions(dimensions) {
    if (!dimensions || !Number.isFinite(dimensions.cols) || !Number.isFinite(dimensions.rows) ||
        dimensions.cols <= 0 || dimensions.rows <= 0) return null;
    return {
      cols: Math.max(20, Math.min(500, Math.floor(dimensions.cols))),
      rows: Math.max(5, Math.min(200, Math.floor(dimensions.rows))),
    };
  }

  function reportedDimensions(pane) {
    const cols = Number(pane && pane.width);
    const rows = Number(pane && pane.height);
    return Number.isInteger(cols) && cols > 0 && Number.isInteger(rows) && rows > 0
      ? { cols, rows }
      : null;
  }

  function applyReportedGeometry(term, pane, fitAddon) {
    const dimensions = reportedDimensions(pane);
    if (dimensions) {
      if (term.cols !== dimensions.cols || term.rows !== dimensions.rows) term.resize(dimensions.cols, dimensions.rows);
      return dimensions;
    }
    if (fitAddon && typeof fitAddon.fit === "function") fitAddon.fit();
    return null;
  }

  function applyHydrationState(term, alternateOn) {
    if (typeof alternateOn !== "boolean") return false;
    const activeAlt = term.buffer.active.type === "alternate";
    if (alternateOn === activeAlt) return false;
    term.write(alternateOn ? "\u001b[?1049h" : "\u001b[?1049l");
    return true;
  }

  function localResizeProposal(pane, autoResize, fitAddon) {
    if (!autoResize || !paneFillsWindow(pane) || !fitAddon || typeof fitAddon.proposeDimensions !== "function") return null;
    return clampDimensions(fitAddon.proposeDimensions());
  }

  function canSendResize(context, current) {
    return !!current.autoResize && !!current.hasTerminal && !!current.open &&
      context.ws === current.ws && context.gen === current.gen && !!current.eligible &&
      context.paneID === current.paneID;
  }

  function scheduleResizeIntent(debouncer, context, lastSentSize, immediate = false) {
    const key = `${context.dimensions.cols}x${context.dimensions.rows}`;
    if (!immediate && lastSentSize === key) {
      debouncer.cancel();
      return false;
    }
    debouncer.schedule(context, immediate);
    return true;
  }

  function shouldRefreshGeometry(previous, current) {
    return !!previous && !!current && previous.cols > 0 && previous.rows > 0 &&
      current.cols > 0 && current.rows > 0 && previous.selectedKey === current.selectedKey &&
      previous.paneID === current.paneID && previous.gen === current.gen &&
      previous.ws === current.ws &&
      (previous.cols !== current.cols || previous.rows !== current.rows);
  }

  function retryOpenOptions(options) {
    return { ...options, resetOnOpen: true };
  }

  function createResizeDebouncer(setTimer, clearTimer, delay, send) {
    let timer = null;
    let generation = 0;
    return {
      cancel() {
        generation++;
        if (timer !== null) clearTimer(timer);
        timer = null;
      },
      schedule(context, immediate = false) {
        this.cancel();
        const scheduledGeneration = generation;
        if (immediate) {
          send(context);
          return;
        }
        timer = setTimer(() => {
          if (scheduledGeneration !== generation) return;
          timer = null;
          send(context);
        }, delay);
      },
    };
  }

  return { paneFillsWindow, clampDimensions, reportedDimensions, applyReportedGeometry, applyHydrationState, localResizeProposal, canSendResize, scheduleResizeIntent, shouldRefreshGeometry, retryOpenOptions, createResizeDebouncer };
});
