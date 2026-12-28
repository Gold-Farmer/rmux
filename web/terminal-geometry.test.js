const test = require("node:test");
const assert = require("node:assert/strict");
const { paneFillsWindow, clampDimensions, canSendResize, createResizeDebouncer } = require("./terminal-geometry.js");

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
  const oldContext = { ws: "old", gen: 1, paneID: "%1" };
  const currentContext = { ws: "current", gen: 2, paneID: "%2" };
  debouncer.schedule(oldContext);
  debouncer.schedule(currentContext);
  for (const callback of timers.values()) callback();
  assert.deepEqual(sent, [currentContext]);
  debouncer.schedule(oldContext);
  debouncer.cancel();
  for (const callback of timers.values()) callback();
  assert.deepEqual(sent, [currentContext]);
});
