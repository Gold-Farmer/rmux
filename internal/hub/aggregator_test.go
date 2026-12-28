package hub

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/tmux"
	"github.com/gorilla/websocket"
)

func TestParsePeersFlag(t *testing.T) {
	peers, err := ParsePeersFlag("gpu1=http://100.64.0.2:7681?token=tok1, https://dev2.example.com:8443?token=tok2")
	if err != nil {
		t.Fatalf("ParsePeersFlag error: %v", err)
	}
	if len(peers) != 2 {
		t.Fatalf("got %d peers, want 2", len(peers))
	}
	if peers[0].Name != "gpu1" || peers[0].BaseURL != "http://100.64.0.2:7681" || peers[0].Token != "tok1" {
		t.Fatalf("unexpected peer[0]: %+v", peers[0])
	}
	if peers[1].Name != "dev2.example.com" || peers[1].BaseURL != "https://dev2.example.com:8443" || peers[1].Token != "tok2" {
		t.Fatalf("unexpected peer[1]: %+v", peers[1])
	}
}

func TestSplitNodePaneID(t *testing.T) {
	peer, raw, ok := SplitNodePaneID("@gpu1/%3")
	if !ok || peer != "gpu1" || raw != "%3" {
		t.Fatalf("got (%q, %q, %v)", peer, raw, ok)
	}
	peer2, raw2, ok2 := SplitNodePaneID("@gpu1/work:%0")
	if !ok2 || peer2 != "gpu1" || raw2 != "work:%0" {
		t.Fatalf("got (%q, %q, %v)", peer2, raw2, ok2)
	}
	peer3, raw3, ok3 := SplitNodePaneID("@gpu1/@work:%0")
	if !ok3 || peer3 != "gpu1" || raw3 != "@work:%0" {
		t.Fatalf("got (%q, %q, %v)", peer3, raw3, ok3)
	}
	_, raw4, ok4 := SplitNodePaneID("%3")
	if ok4 || raw4 != "%3" {
		t.Fatalf("local pane should not be remote: (%q, %v)", raw4, ok4)
	}
	_, raw5, ok5 := SplitNodePaneID("@work:%0")
	if ok5 || raw5 != "@work:%0" {
		t.Fatalf("local @-prefixed socket pane should not be remote: (%q, %v)", raw5, ok5)
	}
	_, raw6, ok6 := SplitNodePaneID("@gpu1/")
	if ok6 || raw6 != "@gpu1/" {
		t.Fatalf("incomplete remote pane should not be remote: (%q, %v)", raw6, ok6)
	}
	if got := sanitizePeerName("a/b:c@d e"); got != "a-b-cd-e" {
		t.Fatalf("sanitizePeerName = %q, want %q", got, "a-b-cd-e")
	}
}

func TestBeaconSignAndVerify(t *testing.T) {
	now := time.Now()
	b := udpBeacon{
		Service: "rtd",
		Scheme:  "https",
		Name:    "gpu1",
		Port:    7681,
		TS:      now.Unix(),
		Sig:     signBeacon("shared-secret", "https", "gpu1", 7681, now.Unix()),
	}
	if !verifyBeacon("shared-secret", b, now) {
		t.Fatalf("expected valid beacon")
	}
	if verifyBeacon("wrong-secret", b, now) {
		t.Fatalf("expected wrong secret to fail")
	}
	bOld := b
	bOld.TS = now.Unix() - 120
	bOld.Sig = signBeacon("shared-secret", "https", "gpu1", 7681, bOld.TS)
	if verifyBeacon("shared-secret", bOld, now) {
		t.Fatalf("expected expired beacon to fail")
	}
}

func TestResolveRemotePeerURL(t *testing.T) {
	u, err := ResolveRemotePeerURL(RegisterRequest{Name: "gpu1", Port: 7681}, "100.74.23.10:51234")
	if err != nil || u != "http://100.74.23.10:7681" {
		t.Fatalf("got (%q, %v)", u, err)
	}
	u2, err := ResolveRemotePeerURL(RegisterRequest{Name: "gpu1", BaseURL: "https://gpu1.ts.net/"}, "10.0.0.1:1234")
	if err != nil || u2 != "https://gpu1.ts.net" {
		t.Fatalf("got (%q, %v)", u2, err)
	}
}

type fakeLocalWatcher struct {
	mu    sync.RWMutex
	panes []detector.PaneState
	subs  map[chan detector.Event]struct{}
}

func newFakeLocalWatcher(panes ...detector.PaneState) *fakeLocalWatcher {
	return &fakeLocalWatcher{
		panes: panes,
		subs:  make(map[chan detector.Event]struct{}),
	}
}

func (f *fakeLocalWatcher) Snapshot() []detector.PaneState {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make([]detector.PaneState, len(f.panes))
	copy(out, f.panes)
	return out
}

func (f *fakeLocalWatcher) Subscribe() (chan detector.Event, func()) {
	ch := make(chan detector.Event, 16)
	f.mu.Lock()
	f.subs[ch] = struct{}{}
	f.mu.Unlock()
	return ch, func() {
		f.mu.Lock()
		delete(f.subs, ch)
		f.mu.Unlock()
	}
}

func (f *fakeLocalWatcher) Emit(ev detector.Event) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	for ch := range f.subs {
		ch <- ev
	}
}

func newTestPeerServer(t *testing.T, agg *Aggregator, hostname string) *httptest.Server {
	t.Helper()
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/health", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"hostname": hostname})
	})
	mux.HandleFunc("GET /ws/events", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		var (
			ch     chan HubEvent
			cancel func()
			panes  []AggregatedPane
		)
		if r.URL.Query().Get("scope") == "local" {
			ch, cancel = agg.SubscribeLocal()
			panes = agg.LocalSnapshot()
		} else {
			ch, cancel = agg.Subscribe()
			panes = agg.Snapshot()
		}
		defer cancel()

		if err := conn.WriteJSON(HubEvent{
			Type:      "snapshot",
			Timestamp: time.Now(),
			Panes:     panes,
		}); err != nil {
			return
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}()
		for {
			select {
			case <-done:
				return
			case ev := <-ch:
				if err := conn.WriteJSON(ev); err != nil {
					return
				}
			}
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestBidirectionalPeeringNoFeedbackLoop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wA := newFakeLocalWatcher(detector.PaneState{
		Pane:   tmux.Pane{PaneID: "%0", SessionName: "dev", Target: "dev:0.0"},
		Status: detector.StatusIdle,
	})
	wB := newFakeLocalWatcher(detector.PaneState{
		Pane:   tmux.Pane{PaneID: "%1", SessionName: "work", Target: "work:0.0"},
		Status: detector.StatusRunning,
	})

	aggA := NewAggregator("node-a", nil, "", nil)
	aggA.watcher = wA
	aggB := NewAggregator("node-b", nil, "", nil)
	aggB.watcher = wB

	if err := aggA.Start(ctx, nil); err != nil {
		t.Fatalf("aggA.Start: %v", err)
	}
	if err := aggB.Start(ctx, nil); err != nil {
		t.Fatalf("aggB.Start: %v", err)
	}

	srvA := newTestPeerServer(t, aggA, "node-a")
	srvB := newTestPeerServer(t, aggB, "node-b")

	subA, cancelSubA := aggA.Subscribe()
	defer cancelSubA()
	localSubA, cancelLocalSubA := aggA.SubscribeLocal()
	defer cancelLocalSubA()
	subB, cancelSubB := aggB.Subscribe()
	defer cancelSubB()

	if err := aggA.UpsertPeer(PeerConfig{Name: "node-b", BaseURL: srvB.URL}, false); err != nil {
		t.Fatalf("aggA.UpsertPeer: %v", err)
	}
	if err := aggB.UpsertPeer(PeerConfig{Name: "node-a", BaseURL: srvA.URL}, false); err != nil {
		t.Fatalf("aggB.UpsertPeer: %v", err)
	}

	waitForFullSnapshot := func(name string, ch chan HubEvent) {
		t.Helper()
		deadline := time.After(3 * time.Second)
		for {
			select {
			case ev := <-ch:
				if ev.Type == "snapshot" && len(ev.Panes) == 2 {
					return
				}
			case <-deadline:
				t.Fatalf("timed out waiting for initial 2-pane snapshot on %s", name)
			}
		}
	}

	waitForFullSnapshot("node-a", subA)
	waitForFullSnapshot("node-b", subB)

	// Drain any remaining buffered events from initial handshake.
	drain := func(ch chan HubEvent) {
		for {
			select {
			case <-ch:
			default:
				return
			}
		}
	}
	drain(subA)
	drain(localSubA)
	drain(subB)

	// Emit one local snapshot, one attention, and one auto_handled event on node-a.
	p0 := wA.Snapshot()[0]
	wA.Emit(detector.Event{Type: "snapshot", Timestamp: time.Now(), Panes: []detector.PaneState{p0}})
	wA.Emit(detector.Event{Type: "attention", Timestamp: time.Now(), Pane: &p0})
	wA.Emit(detector.Event{Type: "auto_handled", Timestamp: time.Now(), Message: "approved"})

	// Wait briefly to confirm events propagate once and do not amplify in a cycle.
	time.Sleep(200 * time.Millisecond)

	assertTwoPanes := func(name string, panes []AggregatedPane, wantLocal, wantRemote string) {
		t.Helper()
		if len(panes) != 2 {
			t.Fatalf("%s snapshot has %d panes, want 2: %+v", name, len(panes), panes)
		}
		ids := map[string]bool{}
		for _, p := range panes {
			if strings.Count(p.PaneID, "@") > 1 {
				t.Fatalf("%s has cyclically prefixed pane ID %q", name, p.PaneID)
			}
			ids[p.PaneID] = true
		}
		if !ids[wantLocal] || !ids[wantRemote] {
			t.Fatalf("%s pane IDs = %v, want {%q, %q}", name, ids, wantLocal, wantRemote)
		}
	}

	assertTwoPanes("node-a", aggA.Snapshot(), "%0", "@node-b/%1")
	assertTwoPanes("node-b", aggB.Snapshot(), "%1", "@node-a/%0")

	countEvents := func(ch chan HubEvent) map[string]int {
		counts := map[string]int{}
		for {
			select {
			case ev := <-ch:
				counts[ev.Type]++
			default:
				return counts
			}
		}
	}

	countsLocalA := countEvents(localSubA)
	countsA := countEvents(subA)
	countsB := countEvents(subB)

	if countsLocalA["snapshot"] != 1 || countsLocalA["attention"] != 1 || countsLocalA["auto_handled"] != 1 {
		t.Fatalf("unexpected localSubA counts: %v", countsLocalA)
	}
	if countsA["snapshot"] != 1 || countsA["attention"] != 1 || countsA["auto_handled"] != 1 {
		t.Fatalf("unexpected subA counts: %v", countsA)
	}
	if countsB["snapshot"] != 1 || countsB["attention"] != 1 || countsB["auto_handled"] != 1 {
		t.Fatalf("unexpected subB counts: %v", countsB)
	}
}

func TestPeerSkipsAlreadyRemotePanes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	scopeCh := make(chan string, 1)
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]string{"hostname": "node-b"})
		case "/ws/events":
			select {
			case scopeCh <- r.URL.Query().Get("scope"):
			default:
			}
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()

			// Simulate a legacy/misbehaving peer that ignores scope=local and echoes a remote pane,
			// alongside its own local socket named "@work" (pane ID "@work:%0").
			_ = conn.WriteJSON(HubEvent{
				Type:      "snapshot",
				Timestamp: time.Now(),
				Panes: []AggregatedPane{
					{PaneState: detector.PaneState{Pane: tmux.Pane{PaneID: "@work:%0", SessionName: "work", Target: "work:0.0"}}, Node: "node-b"},
					{PaneState: detector.PaneState{Pane: tmux.Pane{PaneID: "@node-a/%0", SessionName: "dev", Target: "node-a/dev:0.0"}}, Node: "node-a"},
					{PaneState: detector.PaneState{Pane: tmux.Pane{PaneID: "@node-a/@work:%2", SessionName: "dup", Target: "node-a/dup:0.0"}}, Node: "node-a"},
				},
			})
			_ = conn.WriteJSON(HubEvent{
				Type:      "attention",
				Timestamp: time.Now(),
				Pane: &AggregatedPane{
					PaneState: detector.PaneState{Pane: tmux.Pane{PaneID: "@node-a/%0", SessionName: "dev", Target: "node-a/dev:0.0"}},
					Node:      "node-a",
				},
			})
			_ = conn.WriteJSON(HubEvent{
				Type:      "attention",
				Timestamp: time.Now(),
				Pane: &AggregatedPane{
					PaneState: detector.PaneState{Pane: tmux.Pane{PaneID: "@work:%0", SessionName: "work", Target: "work:0.0"}},
					Node:      "node-b",
				},
			})
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	defer srv.Close()

	agg := NewAggregator("node-a", nil, "", nil)
	agg.watcher = newFakeLocalWatcher()
	if err := agg.Start(ctx, nil); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}
	sub, cancelSub := agg.Subscribe()
	defer cancelSub()

	if err := agg.UpsertPeer(PeerConfig{Name: "node-b", BaseURL: srv.URL}, false); err != nil {
		t.Fatalf("UpsertPeer: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	var attentions []string
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			if ev.Type == "attention" && ev.Pane != nil {
				attentions = append(attentions, ev.Pane.PaneID)
			}
		default:
			if len(agg.Snapshot()) == 1 && len(attentions) == 1 {
				goto done
			}
			time.Sleep(15 * time.Millisecond)
		}
	}
done:
	select {
	case gotScope := <-scopeCh:
		if gotScope != "local" {
			t.Fatalf("peer subscribed with scope=%q, want \"local\"", gotScope)
		}
	default:
		t.Fatalf("peer did not connect to /ws/events")
	}
	panes := agg.Snapshot()
	if len(panes) != 1 || panes[0].PaneID != "@node-b/@work:%0" {
		t.Fatalf("unexpected panes: %+v", panes)
	}
	if len(attentions) != 1 || attentions[0] != "@node-b/@work:%0" {
		t.Fatalf("unexpected attentions: %v", attentions)
	}
}

func TestAutoHandledPreservesPaneMetadata(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"hostname":"node-b"}`))
		case "/ws/events":
			up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
			conn, err := up.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.WriteJSON(HubEvent{
				Type:      "auto_handled",
				Timestamp: time.Now(),
				Message:   "rule fired remote",
				Pane: &AggregatedPane{
					PaneState: detector.PaneState{Pane: tmux.Pane{PaneID: "%5", SessionName: "agent-b", WindowName: "win", Target: "agent-b:0.0"}},
					Node:      "node-b",
				},
			})
			_ = conn.WriteJSON(HubEvent{
				Type:      "auto_handled",
				Timestamp: time.Now(),
				Message:   "should skip looped remote",
				Pane: &AggregatedPane{
					PaneState: detector.PaneState{Pane: tmux.Pane{PaneID: "@node-a/%0", SessionName: "agent-a", Target: "node-a/agent-a:0.0"}},
					Node:      "node-a",
				},
			})
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	defer srv.Close()

	fw := newFakeLocalWatcher()
	agg := NewAggregator("node-a", nil, "", nil)
	agg.watcher = fw
	if err := agg.Start(ctx, nil); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}
	sub, cancelSub := agg.Subscribe()
	defer cancelSub()
	localSub, cancelLocal := agg.SubscribeLocal()
	defer cancelLocal()

	// Wait for forwardLocalEvents goroutine to register its watcher subscription.
	waitSubDeadline := time.Now().Add(time.Second)
	for time.Now().Before(waitSubDeadline) {
		fw.mu.RLock()
		n := len(fw.subs)
		fw.mu.RUnlock()
		if n > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Local auto_handled preserves pane metadata in both full and local subscriptions.
	fw.Emit(detector.Event{
		Type:      "auto_handled",
		Timestamp: time.Now(),
		Message:   "rule fired local",
		Pane:      &detector.PaneState{Pane: tmux.Pane{PaneID: "%2", SessionName: "agent-local", WindowName: "main", Target: "agent-local:0.0"}},
	})
	if err := agg.UpsertPeer(PeerConfig{Name: "node-b", BaseURL: srv.URL}, false); err != nil {
		t.Fatalf("UpsertPeer: %v", err)
	}

	var gotLocal, gotRemote *AggregatedPane
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && (gotLocal == nil || gotRemote == nil) {
		select {
		case ev := <-sub:
			if ev.Type != "auto_handled" || ev.Pane == nil {
				continue
			}
			if ev.Pane.PaneID == "%2" {
				cp := *ev.Pane
				gotLocal = &cp
			} else if ev.Pane.PaneID == "@node-b/%5" {
				cp := *ev.Pane
				gotRemote = &cp
			} else {
				t.Fatalf("unexpected auto_handled pane: %+v", ev.Pane)
			}
		default:
			time.Sleep(15 * time.Millisecond)
		}
	}
	if gotLocal == nil || gotLocal.SessionName != "agent-local" || gotLocal.WindowName != "main" {
		t.Fatalf("local auto_handled metadata lost: %+v", gotLocal)
	}
	if gotRemote == nil || gotRemote.SessionName != "agent-b" || gotRemote.Node != "node-b" {
		t.Fatalf("remote auto_handled metadata lost: %+v", gotRemote)
	}

	select {
	case ev := <-localSub:
		if ev.Type != "auto_handled" || ev.Pane == nil || ev.Pane.SessionName != "agent-local" {
			t.Fatalf("unexpected localSub auto_handled event: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for localSub auto_handled event")
	}
}

func TestHubEventMarshalJSON(t *testing.T) {
	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	snapEmpty, err := json.Marshal(HubEvent{Type: "snapshot", Timestamp: ts, Panes: []AggregatedPane{}})
	if err != nil {
		t.Fatalf("marshal empty snapshot: %v", err)
	}
	var snapEmptyObj map[string]json.RawMessage
	if err := json.Unmarshal(snapEmpty, &snapEmptyObj); err != nil {
		t.Fatalf("unmarshal empty snapshot: %v", err)
	}
	if string(snapEmptyObj["panes"]) != "[]" {
		t.Fatalf("empty snapshot panes = %q, want [] (full: %s)", string(snapEmptyObj["panes"]), string(snapEmpty))
	}

	snapNil, err := json.Marshal(HubEvent{Type: "snapshot", Timestamp: ts})
	if err != nil {
		t.Fatalf("marshal nil snapshot: %v", err)
	}
	var snapNilObj map[string]json.RawMessage
	if err := json.Unmarshal(snapNil, &snapNilObj); err != nil {
		t.Fatalf("unmarshal nil snapshot: %v", err)
	}
	if string(snapNilObj["panes"]) != "[]" {
		t.Fatalf("nil snapshot panes = %q, want [] (full: %s)", string(snapNilObj["panes"]), string(snapNil))
	}

	nonSnap, err := json.Marshal(HubEvent{Type: "auto_handled", Timestamp: ts, Message: "ok"})
	if err != nil {
		t.Fatalf("marshal non-snapshot: %v", err)
	}
	var nonSnapObj map[string]json.RawMessage
	if err := json.Unmarshal(nonSnap, &nonSnapObj); err != nil {
		t.Fatalf("unmarshal non-snapshot: %v", err)
	}
	if _, exists := nonSnapObj["panes"]; exists {
		t.Fatalf("non-snapshot should omit panes, got: %s", string(nonSnap))
	}
}

func TestConnectPeerOnceNoGoroutineLeak(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]string{"hostname": "node-b"})
		case "/ws/events":
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			_ = conn.WriteJSON(HubEvent{Type: "snapshot", Timestamp: time.Now()})
			_ = conn.Close()
		}
	}))
	defer srv.Close()

	agg := NewAggregator("node-a", nil, "", nil)
	agg.watcher = newFakeLocalWatcher()
	rt := &peerRuntime{cfg: PeerConfig{Name: "node-b", BaseURL: srv.URL}}

	// Warm up transport/server goroutines once before snapshotting baseline.
	_ = agg.connectPeerOnce(ctx, rt)
	time.Sleep(50 * time.Millisecond)
	before := runtime.NumGoroutine()

	const iterations = 15
	for i := 0; i < iterations; i++ {
		_ = agg.connectPeerOnce(ctx, rt)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before+2 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("goroutine leak across %d reconnects: before=%d after=%d", iterations, before, runtime.NumGoroutine())
}

type trackingContext struct {
	context.Context
	doneCalls atomic.Int64
}

func (c *trackingContext) Done() <-chan struct{} {
	c.doneCalls.Add(1)
	return c.Context.Done()
}

func TestUpsertPeerUnchangedDoesNotLeakContext(t *testing.T) {
	baseCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tc := &trackingContext{Context: baseCtx}

	agg := NewAggregator("node-a", nil, "", nil)
	agg.watcher = newFakeLocalWatcher()
	agg.ctx = tc

	cfg := PeerConfig{Name: "node-b", BaseURL: "http://127.0.0.1:7681", Token: "tok"}
	origCtx, origCancel := context.WithCancel(baseCtx)
	defer origCancel()
	origRT := &peerRuntime{
		cfg:       cfg,
		cancel:    origCancel,
		connected: true,
	}
	agg.peers[cfg.Name] = origRT

	beforeDone := tc.doneCalls.Load()
	for i := 0; i < 10; i++ {
		if err := agg.UpsertPeer(cfg, false); err != nil {
			t.Fatalf("UpsertPeer[%d]: %v", i, err)
		}
	}

	if gotDone := tc.doneCalls.Load(); gotDone != beforeDone {
		t.Fatalf("unchanged UpsertPeer allocated child contexts: doneCalls before=%d after=%d", beforeDone, gotDone)
	}
	if agg.peers[cfg.Name] != origRT {
		t.Fatalf("unchanged UpsertPeer replaced existing peerRuntime")
	}
	if origCtx.Err() != nil {
		t.Fatalf("unchanged UpsertPeer canceled existing peer context: %v", origCtx.Err())
	}
}

func TestUpsertPeerUnchangedPersistsWhenRequested(t *testing.T) {
	baseCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tc := &trackingContext{Context: baseCtx}

	peersFile := filepath.Join(t.TempDir(), "peers.json")
	agg := NewAggregator("node-a", nil, peersFile, nil)
	agg.watcher = newFakeLocalWatcher()
	agg.ctx = tc

	cfg := PeerConfig{Name: "node-b", BaseURL: "http://127.0.0.1:7681", Token: "tok"}
	origCtx, origCancel := context.WithCancel(baseCtx)
	defer origCancel()
	origRT := &peerRuntime{
		cfg:       cfg,
		cancel:    origCancel,
		connected: true,
	}
	agg.peers[cfg.Name] = origRT

	beforeDone := tc.doneCalls.Load()
	if err := agg.UpsertPeer(cfg, false); err != nil {
		t.Fatalf("UpsertPeer(persist=false): %v", err)
	}
	if _, err := os.Stat(peersFile); !os.IsNotExist(err) {
		t.Fatalf("expected peers file not to be written when persist=false, got err=%v", err)
	}

	if err := agg.UpsertPeer(cfg, true); err != nil {
		t.Fatalf("UpsertPeer(persist=true): %v", err)
	}

	data, err := os.ReadFile(peersFile)
	if err != nil {
		t.Fatalf("read peers file: %v", err)
	}
	var saved []PeerConfig
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatalf("unmarshal peers file: %v", err)
	}
	if len(saved) != 1 || saved[0] != cfg {
		t.Fatalf("saved peers = %+v, want [%+v]", saved, cfg)
	}
	if gotDone := tc.doneCalls.Load(); gotDone != beforeDone {
		t.Fatalf("unchanged UpsertPeer(persist=true) allocated child contexts: doneCalls before=%d after=%d", beforeDone, gotDone)
	}
	if agg.peers[cfg.Name] != origRT {
		t.Fatalf("unchanged UpsertPeer(persist=true) replaced existing peerRuntime")
	}
	if origCtx.Err() != nil {
		t.Fatalf("unchanged UpsertPeer(persist=true) canceled existing peer context: %v", origCtx.Err())
	}
}

func TestAggregatedPanesPreservePeerLLMCapability(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]any{"hostname": "worker-llm", "llm_enabled": true})
		case "/ws/events":
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.WriteJSON(map[string]any{
				"type":      "snapshot",
				"timestamp": time.Now(),
				"panes": []map[string]any{
					{"pane_id": "%2", "session_name": "agent", "target": "agent:0.0"},
				},
			})
			_ = conn.WriteJSON(map[string]any{
				"type":      "attention",
				"timestamp": time.Now(),
				"pane":      map[string]any{"pane_id": "%2", "session_name": "agent", "target": "agent:0.0"},
			})
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	defer peerSrv.Close()

	wLocal := newFakeLocalWatcher(detector.PaneState{
		Pane:   tmux.Pane{PaneID: "%0", SessionName: "local", Target: "local:0.0"},
		Status: detector.StatusIdle,
	})
	agg := NewAggregator("hub", nil, "", nil)
	agg.watcher = wLocal
	agg.SetLocalLLMEnabled(false)
	if err := agg.Start(ctx, nil); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}
	sub, cancelSub := agg.Subscribe()
	defer cancelSub()

	if err := agg.UpsertPeer(PeerConfig{Name: "gpu1", BaseURL: peerSrv.URL}, false); err != nil {
		t.Fatalf("UpsertPeer: %v", err)
	}

	deadline := time.After(3 * time.Second)
	var gotAttention *AggregatedPane
	for gotAttention == nil || len(agg.Snapshot()) < 2 {
		select {
		case ev := <-sub:
			if ev.Type == "attention" && ev.Pane != nil {
				cp := *ev.Pane
				gotAttention = &cp
			}
		case <-deadline:
			t.Fatalf("timed out waiting for peer snapshot and attention")
		}
	}

	peers := agg.ListPeers()
	if len(peers) != 1 || !peers[0].LLMEnabled {
		t.Fatalf("ListPeers = %+v, want llm_enabled=true", peers)
	}

	snap := agg.Snapshot()
	byID := map[string]AggregatedPane{}
	for _, p := range snap {
		byID[p.PaneID] = p
	}
	if byID["%0"].LLMEnabled {
		t.Fatalf("local pane should have llm_enabled=false, got %+v", byID["%0"])
	}
	if !byID["@gpu1/%2"].LLMEnabled {
		t.Fatalf("remote peer pane should have llm_enabled=true, got %+v", byID["@gpu1/%2"])
	}
	if !gotAttention.LLMEnabled || gotAttention.PaneID != "@gpu1/%2" {
		t.Fatalf("remote attention pane = %+v, want @gpu1/%%2 with llm_enabled=true", gotAttention)
	}
}

func TestForwardHTTPAnalyzeTimeoutAndCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(60 * time.Millisecond):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	agg := NewAggregator("hub", nil, "", nil)
	agg.httpClient.Timeout = 20 * time.Millisecond
	agg.peers["gpu1"] = &peerRuntime{
		cfg: PeerConfig{Name: "gpu1", BaseURL: srv.URL},
	}

	// Forwarded /analyze outlives httpClient.Timeout (20ms) and succeeds after 60ms.
	status, body, err := agg.ForwardHTTP(context.Background(), "gpu1", http.MethodPost, "/api/panes/%251/analyze", nil)
	if err != nil {
		t.Fatalf("forwarded /analyze failed prematurely: status=%d err=%v", status, err)
	}
	if status != http.StatusOK || !strings.Contains(string(body), `"ok":true`) {
		t.Fatalf("unexpected /analyze response: status=%d body=%s", status, string(body))
	}

	// Forwarded /analyze still honors caller context cancellation/deadline.
	cancelCtx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()
	status, _, err = agg.ForwardHTTP(cancelCtx, "gpu1", http.MethodPost, "/api/panes/%251/analyze", nil)
	if err == nil || status != http.StatusBadGateway {
		t.Fatalf("expected context deadline error (502), got status=%d err=%v", status, err)
	}

	// Non-analyze control requests keep using httpClient.Timeout.
	status, _, err = agg.ForwardHTTP(context.Background(), "gpu1", http.MethodGet, "/api/panes/%251/capture", nil)
	if err == nil || status != http.StatusBadGateway {
		t.Fatalf("expected non-analyze request to time out via httpClient (502), got status=%d err=%v", status, err)
	}
}

func TestProxyTerminalWSSendsClientPing(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	workerQuery := make(chan url.Values, 1)

	// Idle worker terminal that echoes any data back but emits no unsolicited output or pings.
	workerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		workerQuery <- r.URL.Query()
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			mt, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if err := conn.WriteMessage(mt, data); err != nil {
				return
			}
		}
	}))
	defer workerSrv.Close()

	agg := NewAggregator("hub", nil, "", nil)
	agg.terminalPingInterval = 25 * time.Millisecond
	agg.peers["gpu1"] = &peerRuntime{
		cfg: PeerConfig{Name: "gpu1", BaseURL: workerSrv.URL},
	}

	proxyDone := make(chan struct{})
	hubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(proxyDone)
		agg.ProxyTerminalWS(w, r, upgrader, "gpu1", "%1")
	}))
	defer hubSrv.Close()

	wsURL := "ws" + strings.TrimPrefix(hubSrv.URL, "http") + "/ws/terminal?target=%40gpu1%3A%251&lines=0&hydrate_state=1&repaint=1&session=work"
	clientConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial proxy terminal: %v", err)
	}
	select {
	case query := <-workerQuery:
		if query.Get("lines") != "0" || query.Get("hydrate_state") != "1" || query.Get("repaint") != "1" || query.Get("session") != "work" {
			t.Fatalf("proxy query = %v, want lines=0, hydrate_state=1, repaint=1, session=work", query)
		}
	case <-time.After(time.Second):
		t.Fatalf("worker did not receive forwarded terminal hydration query")
	}

	pingCh := make(chan struct{}, 8)
	dataCh := make(chan string, 4)
	defaultPing := clientConn.PingHandler()
	clientConn.SetPingHandler(func(appData string) error {
		select {
		case pingCh <- struct{}{}:
		default:
		}
		return defaultPing(appData)
	})

	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			_, data, err := clientConn.ReadMessage()
			if err != nil {
				return
			}
			dataCh <- string(data)
		}
	}()

	// Verify at least 2 browser-facing ping frames arrive while idle.
	deadline := time.After(1 * time.Second)
	for i := 0; i < 2; i++ {
		select {
		case <-pingCh:
		case <-deadline:
			_ = clientConn.Close()
			t.Fatalf("timed out waiting for ping %d from ProxyTerminalWS", i+1)
		}
	}

	// Verify bidirectional data still works concurrently with ping heartbeats.
	if err := clientConn.WriteMessage(websocket.BinaryMessage, []byte("hi")); err != nil {
		_ = clientConn.Close()
		t.Fatalf("write to proxy terminal: %v", err)
	}
	select {
	case got := <-dataCh:
		if got != "hi" {
			_ = clientConn.Close()
			t.Fatalf("echoed payload = %q, want %q", got, "hi")
		}
	case <-time.After(1 * time.Second):
		_ = clientConn.Close()
		t.Fatalf("timed out waiting for echoed payload")
	}

	_ = clientConn.Close()
	select {
	case <-proxyDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("ProxyTerminalWS did not shut down cleanly after client close")
	}
	<-readerDone
}

func TestListNodesMarksPeerMetricsStaleOnFailure(t *testing.T) {
	var failMetrics bool
	var mu sync.Mutex
	var cpuVal float64 = 42.5

	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/metrics" {
			http.NotFound(w, r)
			return
		}
		mu.Lock()
		fail := failMetrics
		cpu := cpuVal
		mu.Unlock()
		if fail {
			http.Error(w, "metrics unavailable", http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"cpu_percent": cpu,
			"cpu_cores":   8,
		})
	}))
	defer peerSrv.Close()

	agg := NewAggregator("hub", nil, "", nil)
	agg.peers["gpu1"] = &peerRuntime{
		cfg:       PeerConfig{Name: "gpu1", BaseURL: peerSrv.URL},
		connected: true,
	}

	// 1. Initial successful sample is fresh.
	nodes := agg.ListNodes(context.Background())
	if len(nodes) != 2 {
		t.Fatalf("len(nodes) = %d, want 2", len(nodes))
	}
	peer := nodes[1]
	if !peer.Connected || peer.Metrics == nil || peer.Metrics.CPUPercent != 42.5 || peer.MetricsStale || peer.MetricsError != "" {
		t.Fatalf("unexpected fresh peer node: %+v", peer)
	}

	// 2. Subsequent metrics failure marks cached sample stale while keeping peer connected.
	mu.Lock()
	failMetrics = true
	mu.Unlock()
	agg.mu.Lock()
	agg.peers["gpu1"].metricsAt = time.Now().Add(-5 * time.Second)
	agg.mu.Unlock()

	nodes = agg.ListNodes(context.Background())
	peer = nodes[1]
	if !peer.Connected {
		t.Fatalf("peer should remain connected when only /api/metrics fails: %+v", peer)
	}
	if peer.Metrics == nil || peer.Metrics.CPUPercent != 42.5 {
		t.Fatalf("expected cached metrics to be retained for stale display, got %+v", peer.Metrics)
	}
	if !peer.MetricsStale || !strings.Contains(peer.MetricsError, "503") {
		t.Fatalf("expected metrics_stale=true with 503 error, got stale=%v err=%q", peer.MetricsStale, peer.MetricsError)
	}

	// 3. Recovery clears stale state and updates metrics.
	mu.Lock()
	failMetrics = false
	cpuVal = 71.0
	mu.Unlock()

	nodes = agg.ListNodes(context.Background())
	peer = nodes[1]
	if peer.Metrics == nil || peer.Metrics.CPUPercent != 71.0 || peer.MetricsStale || peer.MetricsError != "" {
		t.Fatalf("unexpected recovered peer node: %+v", peer)
	}
}
