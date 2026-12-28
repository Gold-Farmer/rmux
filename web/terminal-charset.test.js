"use strict";

global.self = globalThis;
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const { test } = require("node:test");
const { Terminal } = require("./vendor/xterm.min.js");
const TerminalGeometry = require("./terminal-geometry.js");
const appSource = fs.readFileSync(require.resolve("./app.js"), "utf8");
const terminalCode = appSource.slice(
  appSource.indexOf("  const termResizeDebouncer"),
  appSource.indexOf("  const els ="),
) + appSource.slice(
  appSource.indexOf("  function syncTerminalSessionBinding"),
  appSource.indexOf("  function recoverAllConnections"),
);

function makeHarness() {
  const term = new Terminal({ cols: 80, rows: 24 });
  term.focus = () => {};
  const pane = {
    session_name: "test",
    pane_id: "%0",
    _key: "pane",
    _node: {},
    width: 80,
    height: 24,
    window_width: 80,
    window_height: 24,
  };
  const sockets = [];
  class WebSocketMock {
    static OPEN = 1;
    constructor(url) { this.url = url; this.sent = []; this.readyState = 0; sockets.push(this); }
    send(data) { this.sent.push(data); }
    close() { this.readyState = 3; }
    open() { this.readyState = 1; this.onopen(); }
  }
  const state = {
    term,
    termGen: 0,
    selectedKey: pane._key,
    nodes: [pane._node],
    viewMode: "terminal",
    autoResize: true,
    fitAddon: { proposeDimensions: () => ({ cols: 100, rows: 30 }) },
  };
  const context = vm.createContext({
    ArrayBuffer,
    Uint8Array,
    state,
    WebSocket: WebSocketMock,
    TerminalGeometry,
    setTimeout,
    clearTimeout,
    findSelectedPane: () => pane,
    isSameOrigin: () => true,
    nodeWSURL: (_node, url) => url,
    attachWSHeartbeat: () => ({ start() {}, stop() {}, markAlive() {} }),
    isPermissionModalOpen: () => false,
    reconnectDelayMs: () => 5,
  });
  vm.runInContext(terminalCode, context);
  context.openTerminalWS(pane);
  const ws = sockets[0];
  ws.open();
  ws.onmessage({ data: JSON.stringify({ type: "terminal_capabilities", repaint: true }) });
  return { context, pane, sockets, state, term, ws };
}

function text(ws, value) {
  ws.onmessage({ data: new TextEncoder().encode(value).buffer });
}

function bytes(ws, value) {
  ws.onmessage({ data: Uint8Array.from(value).buffer });
}

function repaint(ws, alternateOn, hasSnapshot, snapshot) {
  ws.onmessage({ data: JSON.stringify({ type: "repaint_begin", alternate_on: alternateOn, has_snapshot: hasSnapshot }) });
  if (hasSnapshot) text(ws, snapshot);
}

function drain(term) {
  return new Promise((resolve) => term.write("", resolve));
}

test("repaint snapshots use default charset across consecutive markers and preserve saved cursor", async () => {
  const { term, ws } = makeHarness();
  text(ws, "\x1b(0\x1b[5;5H\x1b7");
  const snapshot = "\x1b[?6l\x1b[r\x1b[2J\x1b[Hquery text\x1b[2;1H";
  repaint(ws, false, true, snapshot);
  repaint(ws, false, true, snapshot);
  text(ws, "\x1b8q");
  await drain(term);

  assert.equal(term.buffer.active.getLine(0).translateToString(true), "query text");
  assert.equal(term.buffer.active.getLine(4).getCell(4).getChars(), "─");
  assert.equal(term.buffer.active.cursorY, 4);
  assert.equal(term.buffer.active.cursorX, 5);
});

test("SO-selected G1 DEC charset survives repaint and maps subsequent live output", async () => {
  const { term, ws } = makeHarness();
  text(ws, "\x1b)0\x0e");
  repaint(ws, false, true, "\x1b[?6l\x1b[r\x1b[2J\x1b[Hquery text\x1b[2;1H");
  text(ws, "q");
  await drain(term);

  assert.equal(term.buffer.active.getLine(0).translateToString(true), "query text");
  assert.equal(term.buffer.active.getLine(1).getCell(0).getChars(), "─");
  assert.equal(term._core._charsetService.glevel, 1);
});

test("marker without a snapshot does not consume following raw output", async () => {
  const { term, ws } = makeHarness();
  text(ws, "\x1b(0\x1b[2;1H");
  repaint(ws, false, false);
  text(ws, "q");
  await drain(term);
  assert.equal(term.buffer.active.getLine(1).getCell(0).getChars(), "─");
});

test("alternate exit barrier restores DEC charset before snapshot and live output", async () => {
  const { term, ws } = makeHarness();
  text(ws, "\x1b(0\x1b[?1049h\x1b(B");
  repaint(ws, false, true, "\x1b[?6l\x1b[r\x1b[2J\x1b[Hquery text\x1b[2;1H");
  text(ws, "q");
  await drain(term);
  assert.equal(term.buffer.active.type, "normal");
  assert.equal(term.buffer.active.getLine(0).translateToString(true), "query text");
  assert.equal(term.buffer.active.getLine(1).getCell(0).getChars(), "─");
});

test("split CSI, OSC, and UTF-8 continuations survive a repaint and trigger one fresh capture", async () => {
  const cases = [
    { before: "HELLO\x1b[31", after: "mRED", expected: "HELLORED" },
    { before: "HELLO\x1b]0;title", after: "\x07RED", expected: "HELLORED" },
  ];
  for (const item of cases) {
    const { term, ws } = makeHarness();
    text(ws, item.before);
    repaint(ws, false, true, "\x1b[2J\x1b[Hstale snapshot");
    text(ws, item.after);
    await drain(term);
    assert.equal(term.buffer.active.getLine(0).translateToString(true), item.expected);
    assert.equal(ws.sent.filter((frame) => {
      try { return JSON.parse(frame).type === "repaint"; } catch (_) { return false; }
    }).length, 1);
  }

  const { term, ws } = makeHarness();
  text(ws, "HELLO");
  bytes(ws, [0xc3]);
  repaint(ws, false, true, "\x1b[2J\x1b[Hstale snapshot");
  bytes(ws, [0xa9, ...new TextEncoder().encode("RED")]);
  await drain(term);
  assert.equal(term.buffer.active.getLine(0).translateToString(true), "HELLOéRED");
  assert.equal(ws.sent.filter((frame) => {
    try { return JSON.parse(frame).type === "repaint"; } catch (_) { return false; }
  }).length, 1);

  const noSnapshot = makeHarness();
  text(noSnapshot.ws, "HELLO\x1b[31");
  repaint(noSnapshot.ws, false, false);
  text(noSnapshot.ws, "mRED");
  await drain(noSnapshot.term);
  assert.equal(noSnapshot.term.buffer.active.getLine(0).translateToString(true), "HELLORED");
  assert.equal(noSnapshot.ws.sent.filter((frame) => {
    try { return JSON.parse(frame).type === "repaint"; } catch (_) { return false; }
  }).length, 1);
});

test("stale snapshot callback does not overwrite a new generation's charset", async () => {
  const { context, pane, sockets, term, ws } = makeHarness();
  text(ws, "\x1b(0");
  let staleCallback;
  const originalWrite = term.write.bind(term);
  term.write = (data, callback) => {
    if (callback && data instanceof Uint8Array && !staleCallback) {
      originalWrite(data);
      staleCallback = callback;
      return;
    }
    return originalWrite(data, callback);
  };
  repaint(ws, false, true, "\x1b[?6l\x1b[r\x1b[2J\x1b[HOLD\x1b[2;1H");
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.equal(typeof staleCallback, "function");

  context.openTerminalWS(pane, { resetOnOpen: true });
  const nextWS = sockets[1];
  nextWS.open();
  await drain(term);
  text(nextWS, "\x1b(B\x1b[2;1HNEW");
  await drain(term);
  staleCallback();
  text(nextWS, "q");
  await drain(term);

  assert.equal(term.buffer.active.getLine(1).translateToString(true), "NEWq");
});

test("session metadata change rebinds once without resize, including a pending disconnect retry", () => {
  const { context, pane, sockets, ws } = makeHarness();
  ws.onclose();
  pane.session_name = "destination";
  context.syncTerminalSessionBinding();
  assert.equal(sockets.length, 2);
  assert.equal(sockets[1].url.includes("session=destination"), true);

  context.openTerminalWS(pane, { resetOnOpen: true });
  assert.equal(sockets.length, 3);
  sockets[2].open();
  assert.equal(sockets[2].sent.filter((frame) => {
    try { return JSON.parse(frame).type === "resize"; } catch (_) { return false; }
  }).length, 0);
  assert.equal(context.state.termPassiveBinding, null);
});
