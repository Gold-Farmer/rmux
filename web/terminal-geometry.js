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

  function canSendResize(context, current) {
    return !!current.autoResize && !!current.hasTerminal && !!current.open &&
      context.ws === current.ws && context.gen === current.gen && !!current.eligible &&
      context.paneID === current.paneID;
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

  return { paneFillsWindow, clampDimensions, canSendResize, createResizeDebouncer };
});
