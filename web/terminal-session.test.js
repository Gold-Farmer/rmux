"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");
const fs = require("node:fs");
const vm = require("node:vm");
const TerminalGeometry = require("./terminal-geometry.js");

test("split terminals isolate input, output, focus, sizing and teardown", () => {
  const sockets = [];
  class Socket {
    static OPEN = 1;
    constructor(url) {
      this.url = url;
      this.sent = [];
      sockets.push(this);
    }
    open() { this.readyState = Socket.OPEN; this.onopen(); }
    send(data) { this.sent.push(data); }
    close() { this.readyState = 3; }
  }
  class Emulator {
    open(container) { this.container = container; }
    loadAddon(addon) { addon.term = this; }
    onData(fn) { this.type = fn; }
    resize(cols, rows) { Object.assign(this, { cols, rows }); }
    write(data) { this.output = data; }
    focus() { this.focused = true; }
    dispose() { this.disposed = true; }
  }
  class Fit {
    proposeDimensions() { return this.term.container; }
  }
  class Observer {
    observe() {}
    disconnect() { this.disconnected = true; }
  }

  const context = vm.createContext({
    WebSocket: Socket, Terminal: Emulator, FitAddon: { FitAddon: Fit }, ResizeObserver: Observer,
    TerminalGeometry, setTimeout, clearTimeout,
  });
  vm.runInContext(fs.readFileSync(require.resolve("./terminal-session.js"), "utf8"), context);
  const app = { viewMode: "terminal", autoResize: true, nodes: [] };
  const open = (name, cols, active) => {
    // Two hosts can both have a pane named %0.
    const pane = {
      _key: name + "::%0", _node: { name }, pane_id: "%0", session_name: name,
      width: 80, height: 24, window_width: 80, window_height: 24,
    };
    app.nodes.push(pane._node);
    const session = context.createTerminalSession({
      app, container: { cols, rows: 25 }, findSelectedPane: () => pane,
      isActive: () => active, isPermissionModalOpen: () => false, isSameOrigin: () => true,
      nodeWSURL: (node, path) => node.name + path, attachWSHeartbeat: () => ({
        start() {}, stop() {}, markAlive() {},
      }),
    });
    session.state.selectedKey = pane._key;
    session.ensureTerminal();
    session.openTerminalWS(pane);
    return session;
  };
  const left = open("left", 55, false);
  const right = open("right", 90, true);
  const [a, b] = sockets;
  b.open();
  a.open();
  const lt = left.state.term;
  const rt = right.state.term;
  assert.equal(rt.focused, true);
  assert.ok(!lt.focused);
  assert.equal(JSON.parse(a.sent[0]).cols, 55);
  assert.equal(JSON.parse(b.sent[0]).cols, 90);
  lt.type("left input");
  rt.type("right input");
  assert.deepEqual(a.sent.slice(1), ["left input"]);
  assert.deepEqual(b.sent.slice(1), ["right input"]);
  a.onmessage({ data: "alpha" });
  b.onmessage({ data: "beta" });
  assert.equal(lt.output, "alpha");
  assert.equal(rt.output, "beta");
  const observer = left.state.resizeObserver;
  const stale = a.onmessage;
  left.dispose();
  stale({ data: "late" });
  assert.equal(lt.output, "alpha");
  assert.ok(lt.disposed && observer.disconnected);
  assert.equal(a.readyState, 3);
  assert.equal(b.readyState, Socket.OPEN);
  rt.type("still here");
  assert.equal(b.sent.at(-1), "still here");
  right.dispose();
});
