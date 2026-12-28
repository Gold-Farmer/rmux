const test = require("node:test");
const assert = require("node:assert/strict");
const { paneFillsWindow, clampDimensions, reportedDimensions, applyReportedGeometry, localResizeProposal, canSendResize, scheduleResizeIntent, shouldRefreshGeometry, retryOpenOptions, createResizeDebouncer } = require("./terminal-geometry.js");

test("pane eligibility requires positive matching pane and window dimensions", () => {
  assert.equal(paneFillsWindow({ width: 100, height: 30, window_width: 100, window_height: 30 }), true);
  assert.equal(paneFillsWindow({ width: 50, height: 30, window_width: 100, window_height: 30 }), false);
  assert.equal(paneFillsWindow({ width: 100, height: 15, window_width: 100, window_height: 30 }), false);
  assert.equal(paneFillsWindow({ width: 100, height: 30 }), false);
  assert.equal(paneFillsWindow({ width: 0, height: 30, window_width: 0, window_height: 30 }), false);
});

test("proposed terminal dimensions are clamped once to server bounds", () => {
  assert.deepEqual(clampDimensions({ cols: 10, rows: 3 }), { cols: 20, rows: 5 });
  assert.deepEqual(clampDimensions({ cols: 600, rows: 250 }), { cols: 500, rows: 200 });
  assert.deepEqual(clampDimensions({ cols: 100.9, rows: 40.8 }), { cols: 100, rows: 40 });
  assert.equal(clampDimensions(null), null);
  assert.equal(clampDimensions({ cols: 0, rows: 40 }), null);
});

test("resize send validates current websocket generation, selected pane, and metadata", () => {
  const context = { ws: "socket-2", gen: 2, paneID: "%2" };
  const current = { autoResize: true, hasTerminal: true, ws: "socket-2", gen: 2, open: true, paneID: "%2", eligible: true };
  assert.equal(canSendResize(context, current), true);
  assert.equal(canSendResize(context, { ...current, gen: 3 }), false);
  assert.equal(canSendResize(context, { ...current, ws: "socket-1" }), false);
  assert.equal(canSendResize(context, { ...current, paneID: "%1" }), false);
  assert.equal(canSendResize(context, { ...current, eligible: false }), false);
});

test("metadata from another client reconciles rendering without sending a resize", () => {
  const resized = [];
  let fitCalls = 0;
  const term = { cols: 100, rows: 30, resize(cols, rows) { resized.push([cols, rows]); this.cols = cols; this.rows = rows; } };
  const fitAddon = { fit() { fitCalls++; } };
  const paneA = { pane_id: "%1", width: 100, height: 30, window_width: 100, window_height: 30 };
  const paneB = { ...paneA, width: 80, height: 24, window_width: 80, window_height: 24 };
  applyReportedGeometry(term, paneA, fitAddon);
  applyReportedGeometry(term, paneB, fitAddon);
  assert.deepEqual(resized, [[80, 24]]);
  assert.equal(fitCalls, 0);
  assert.deepEqual(reportedDimensions(paneB), { cols: 80, rows: 24 });
});

test("local proposals are independent of current emulator size and require eligible auto resize", () => {
  const pane = { width: 100, height: 30, window_width: 100, window_height: 30 };
  const fitAddon = { proposeDimensions: () => ({ cols: 600, rows: 250 }) };
  assert.deepEqual(localResizeProposal(pane, true, fitAddon), { cols: 500, rows: 200 });
  assert.equal(localResizeProposal({ ...pane, height: 15 }, true, fitAddon), null);
  assert.equal(localResizeProposal(pane, false, fitAddon), null);
});

test("debounce replaces pending resize and drops canceled websocket generation", () => {
  let nextID = 0;
  const timers = new Map();
  const sent = [];
  const debouncer = createResizeDebouncer(
    (callback) => { const id = ++nextID; timers.set(id, callback); return id; },
    (id) => timers.delete(id),
    180,
    (context) => sent.push(context),
  );
  const oldContext = { ws: "old", gen: 1, paneID: "%1", dimensions: { cols: 100, rows: 30 } };
  const currentContext = { ws: "current", gen: 2, paneID: "%2", dimensions: { cols: 80, rows: 24 } };
  debouncer.schedule(oldContext);
  debouncer.schedule(currentContext);
  for (const callback of timers.values()) callback();
  assert.deepEqual(sent, [currentContext]);
  debouncer.schedule(oldContext);
  debouncer.cancel();
  for (const callback of timers.values()) callback();
  assert.deepEqual(sent, [currentContext]);
});

test("returning to the last sent size cancels a different pending resize", () => {
  let nextID = 0;
  const timers = new Map();
  const sent = [];
  const debouncer = createResizeDebouncer(
    (callback) => { const id = ++nextID; timers.set(id, callback); return id; },
    (id) => timers.delete(id),
    180,
    (context) => sent.push(context),
  );
  const contextB = { ws: "socket", gen: 2, paneID: "%1", dimensions: { cols: 80, rows: 24 } };
  const contextA = { ...contextB, dimensions: { cols: 100, rows: 30 } };
  scheduleResizeIntent(debouncer, contextB, "100x30");
  assert.equal(timers.size, 1);
  assert.equal(scheduleResizeIntent(debouncer, contextA, "100x30"), false);
  assert.equal(timers.size, 0);
  for (const callback of timers.values()) callback();
  assert.deepEqual(sent, []);
});

test("geometry refresh is limited to changed dimensions on the same pane and stream", () => {
  const ws = {};
  const previous = { selectedKey: "node|%1", paneID: "%1", gen: 4, ws, cols: 80, rows: 24 };
  assert.equal(shouldRefreshGeometry(previous, { ...previous, cols: 100, rows: 30 }), true);
  assert.equal(shouldRefreshGeometry(previous, { ...previous }), false);
  assert.equal(shouldRefreshGeometry(previous, { ...previous, selectedKey: "node|%2", paneID: "%2" }), false);
  assert.equal(shouldRefreshGeometry(previous, { ...previous, gen: 5 }), false);
  assert.equal(shouldRefreshGeometry(previous, { ...previous, ws: {}, rows: 30 }), false);
});

test("geometry refresh retries retain no-resize intent and hydration size", () => {
  const retry = retryOpenOptions({ resetOnOpen: true, hydrateLines: 500, allowResizeIntent: false, geometryRefresh: true });
  assert.equal(retry.resetOnOpen, true);
  assert.equal(retry.hydrateLines, 500);
  assert.equal(retry.allowResizeIntent, false);
  assert.equal(retry.geometryRefresh, true);
});

test("hydration restores new rows and cursor after resize-time redraw clipped at old height", async () => {
  global.self = globalThis;
  const { Terminal } = require("./vendor/xterm.min.js");
  const term = new Terminal({ cols: 80, rows: 24, scrollback: 500 });
  const write = (data) => new Promise((resolve) => term.write(data, resolve));
  await write("\u001b[24;1HOLD SCREEN BOTTOM\u001b[30;1HRESIZE REDRAW ROW 30");
  applyReportedGeometry(term, { width: 80, height: 30 });
  term.reset();
  await write("\u001b[30;1HRESTORED ROW 30\u001b[30;7H");
  assert.equal(term.rows, 30);
  assert.match(term.buffer.active.getLine(29).translateToString(true), /RESTORED ROW 30/);
  assert.equal(term.buffer.active.cursorY, 29);
  assert.equal(term.buffer.active.cursorX, 6);
  term.dispose();
});
