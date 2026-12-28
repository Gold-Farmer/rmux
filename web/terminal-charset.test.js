"use strict";

global.self = globalThis;
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const { test } = require("node:test");
const { Terminal } = require("./vendor/xterm.min.js");
const TerminalGeometry = require("./terminal-geometry.js");
const terminalCode = fs.readFileSync(require.resolve("./terminal-session.js"), "utf8");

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
  const session = context.createTerminalSession({ ...context, app: state, isActive: () => true });
  session.state.term = term;
  session.state.fitAddon = state.fitAddon;
  session.state.selectedKey = pane._key;
  Object.assign(context, session);
  context.openTerminalWS(pane);
  const ws = sockets[0];
  ws.open();
  ws.onmessage({ data: JSON.stringify({ type: "terminal_capabilities", repaint: true }) });
  return { context, pane, sockets, state: session.state, term, ws };
}

function text(ws, value) {
  ws.onmessage({ data: new TextEncoder().encode(value).buffer });
}

function bytes(ws, value) {
  ws.onmessage({ data: Uint8Array.from(value).buffer });
}

function repaint(ws, alternateOn, hasSnapshot, snapshot, cursorX, paneWidth) {
  ws.onmessage({ data: JSON.stringify({
    type: "repaint_begin",
    alternate_on: alternateOn,
    has_snapshot: hasSnapshot,
    cursor_x: cursorX,
    pane_width: paneWidth,
  }) });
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

test("stale snapshot callback does not overwrite a new generation's charset or attributes", async () => {
  const { context, pane, sockets, term, ws } = makeHarness();
  text(ws, "\x1b(0\x1b[31;1m");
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
  repaint(ws, false, true, "\x1b[?6l\x1b[r\x1b[2J\x1b[H\x1b[32mOLD\x1b[2;1H");
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.equal(typeof staleCallback, "function");

  context.openTerminalWS(pane, { resetOnOpen: true });
  const nextWS = sockets[1];
  nextWS.open();
  await drain(term);
  text(nextWS, "\x1b(B\x1b[2;1H\x1b[34;1mNEW");
  await drain(term);
  staleCallback();
  text(nextWS, "q");
  await drain(term);

  assert.equal(term.buffer.active.getLine(1).translateToString(true), "NEWq");
  assert.equal(term.buffer.active.getLine(1).getCell(3).getFgColor(), 4);
});

test("snapshot attributes do not replace live RGB, underline, and hyperlink attributes", async () => {
  const { term, ws } = makeHarness();
  text(ws, "\x1b]8;id=live;https://live.example\x1b\\\x1b[31;1;4;58:2::9:8:7mA");
  await drain(term);
  const activeURL = term._core._inputHandler._curAttrData.extended._urlId;
  const snapshot = "\x1b[?6l\x1b[r\x1b[2J\x1b[H\x1b]8;id=snapshot;https://snapshot.example\x1b\\\x1b[32;0;58:2::1:2:3mA\x1b]8;;\x1b\\\x1b[1;2H";
  repaint(ws, false, true, snapshot, 1, 80);
  text(ws, "B");
  await drain(term);

  const cell = term.buffer.active.getLine(0).getCell(1);
  assert.equal(cell.getChars(), "B");
  assert.equal(cell.getFgColor(), 1);
  assert.ok(cell.isBold());
  assert.ok(cell.isUnderline());
  assert.equal(cell.getUnderlineColor(), 0x090807);
  assert.equal(cell.extended._urlId, activeURL);
});

test("repaint restores pending wrap only when cursor and captured width still match", async () => {
  const { term, ws } = makeHarness();
  text(ws, "\x1b[32m" + "A".repeat(80) + "\x1b[31;1m");
  repaint(ws, false, true, "\x1b[?6l\x1b[r\x1b[2J\x1b[H" + "A".repeat(80) + "\x1b[1;81H", 80, 80);
  text(ws, "B");
  await drain(term);
  assert.equal(term.buffer.active.getLine(0).getCell(79).getChars(), "A");
  assert.equal(term.buffer.active.getLine(1).getCell(0).getChars(), "B");

  const noWrap = makeHarness();
  text(noWrap.ws, "\x1b[32m" + "A".repeat(80));
  repaint(noWrap.ws, false, true, "\x1b[?6l\x1b[r\x1b[2J\x1b[H" + "A".repeat(80) + "\x1b[1;81H", 79, 80);
  text(noWrap.ws, "B");
  await drain(noWrap.term);
  assert.equal(noWrap.term.buffer.active.getLine(0).getCell(79).getChars(), "B");

  const resized = makeHarness();
  text(resized.ws, "\x1b[32m" + "A".repeat(80));
  resized.ws.onmessage({ data: JSON.stringify({
    type: "repaint_begin", alternate_on: false, has_snapshot: true, cursor_x: 80, pane_width: 80,
  }) });
  text(resized.ws, "\x1b[?6l\x1b[r\x1b[2J\x1b[H" + "A".repeat(80) + "\x1b[1;81H");
  resized.term.resize(81, 24);
  text(resized.ws, "B");
  await drain(resized.term);
  assert.equal(resized.term.buffer.active.getLine(0).getCell(80).getChars(), "B");
  assert.equal(resized.term.buffer.active.getLine(1).getCell(0).getChars(), "");
});

test("repaint restores visible soft-wrap metadata across width growth, including history predecessor", async () => {
  const { term, ws } = makeHarness();
  term.resize(20, 3);
  const textValue = "abcdefghijklmnopqrstuvwxy";
  text(ws, "old1\r\nold2\r\nold3\r\n" + textValue + "\r\nline2\r\nline3");
  await drain(term);
  term.scrollToTop();
  term.scrollToLine(0);
  term._core._bufferService.buffer.ydisp = 0;
  const before = term.buffer.active;
  const top = before.baseY;
  assert.ok(top > 0);
  assert.notEqual(before.viewportY, before.baseY);
  assert.equal(before.getLine(top).isWrapped, true);
  assert.equal(before.getLine(top - 1).translateToString(true), textValue.slice(0, 20));
  const visible = Array.from({ length: term.rows }, (_, index) => before.getLine(top + index).translateToString(true));
  repaint(ws, false, true, "\x1b[?6l\x1b[r\x1b[2J\x1b[H" + visible.join("\r\n") + "\x1b[3;6H", 5, 20);
  await new Promise((resolve) => setTimeout(resolve, 25));
  await drain(term);
  assert.equal(term.buffer.active.getLine(top).isWrapped, true);

  term.resize(25, 3);
  await drain(term);
  const lines = Array.from({ length: term.buffer.active.length }, (_, index) => term.buffer.active.getLine(index).translateToString(true));
  assert.ok(lines.includes(textValue), `soft-wrapped history line was not rejoined: ${lines.join("|")}`);
});

test("soft-wrap restore skips changed predecessor or current row", async () => {
  async function setup() {
    const harness = makeHarness();
    harness.term.resize(20, 3);
    const value = "abcdefghijklmnopqrstuvwxy";
    text(harness.ws, value + "\r\nline2\r\nline3");
    await drain(harness.term);
    const screenStart = harness.term.buffer.active.baseY;
    const visible = Array.from({ length: harness.term.rows }, (_, index) => harness.term.buffer.active.getLine(screenStart + index).translateToString(true));
    return { ...harness, viewport: screenStart, value, snapshot: "\x1b[?6l\x1b[r\x1b[2J\x1b[H" + visible.join("\r\n") + "\x1b[3;6H" };
  }

  const predecessor = await setup();
  const predecessorWrite = predecessor.term.write.bind(predecessor.term);
  let changedPredecessor = false;
  predecessor.term.write = (data, callback) => {
    if (callback && data instanceof Uint8Array && !changedPredecessor) {
      const line = predecessor.term._core._bufferService.buffer.lines.get(predecessor.viewport - 1);
      line.setCellFromCodepoint(0, "Z".codePointAt(0), 1, predecessor.term._core._inputHandler._curAttrData);
      changedPredecessor = true;
    }
    return predecessorWrite(data, callback);
  };
  repaint(predecessor.ws, false, true, predecessor.snapshot, 5, 20);
  await new Promise((resolve) => setTimeout(resolve, 25));
  await drain(predecessor.term);
  assert.equal(predecessor.term.buffer.active.getLine(predecessor.viewport).isWrapped, false);

  const current = await setup();
  const currentWrite = current.term.write.bind(current.term);
  let changedCurrent = false;
  current.term.write = (data, callback) => {
    if (callback && data instanceof Uint8Array && !changedCurrent) {
      const changed = new TextDecoder().decode(data).replace("uvwxy", "Xvwxy");
      changedCurrent = true;
      return currentWrite(new TextEncoder().encode(changed), callback);
    }
    return currentWrite(data, callback);
  };
  repaint(current.ws, false, true, current.snapshot, 5, 20);
  await new Promise((resolve) => setTimeout(resolve, 25));
  await drain(current.term);
  assert.equal(current.term.buffer.active.getLine(current.viewport).isWrapped, false);
});

test("alternate-buffer soft wraps restore only while the same buffer is active", async () => {
  const { term, ws } = makeHarness();
  term.resize(20, 3);
  const textValue = "abcdefghijklmnopqrstuvwxy";
  text(ws, "\x1b[?1049h" + textValue);
  await drain(term);
  assert.equal(term.buffer.active.type, "alternate");
  assert.equal(term.buffer.active.getLine(1).isWrapped, true);
  repaint(ws, true, true, "\x1b[?6l\x1b[r\x1b[2J\x1b[H" + textValue.slice(0, 20) + "\r\n" + textValue.slice(20) + "\x1b[2;6H", 5, 20);
  await new Promise((resolve) => setTimeout(resolve, 25));
  await drain(term);
  assert.equal(term.buffer.active.type, "alternate");
  assert.equal(term.buffer.active.getLine(1).isWrapped, true);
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
