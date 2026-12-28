package hub

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/tmux"
	"github.com/gorilla/websocket"
)

func TestStandbyHubEnsureActiveAndSyncWithUnreachablePeer(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"hostname":    "worker-1",
				"instance_id": "inst-worker-1",
			})
		case "/ws/events":
			c, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer c.Close()
			_ = c.WriteJSON(HubEvent{
				Type:      "snapshot",
				Timestamp: time.Now(),
				Panes: []AggregatedPane{{
					PaneState: detector.PaneState{
						Pane:   tmux.Pane{PaneID: "%1", SessionName: "train", Target: "train:0.0"},
						Status: detector.StatusRunning,
					},
					Node: "worker-1",
				}},
			})
			for {
				if _, _, err := c.ReadMessage(); err != nil {
					return
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer peerSrv.Close()

	// Create a closed server to simulate an unreachable peer (ECONNREFUSED)
	deadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := deadSrv.URL
	deadSrv.Close()

	agg := NewAggregator("node-standby", nil, "", nil)
	agg.SetResourceMonitorConfig(ResourceMonitorConfig{CheckInterval: 0})
	agg.SetStandbyMode(true, 1*time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := agg.Start(ctx, []PeerConfig{
		{Name: "worker-1", BaseURL: peerSrv.URL, Token: "tok"},
		{Name: "worker-dead", BaseURL: deadURL, Token: "tok"},
	}); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// First call to EnsureActiveAndSync should complete promptly (well under 1.5s) even though worker-dead fails to connect
	start := time.Now()
	agg.EnsureActiveAndSync(ctx, 2*time.Second)
	dur := time.Since(start)
	if dur > 1500*time.Millisecond {
		t.Fatalf("EnsureActiveAndSync took too long with unreachable peer: %s", dur)
	}

	// Verify healthy peer's pane is present
	snaps := agg.Snapshot()
	found := false
	for _, p := range snaps {
		if p.Pane.PaneID == "@worker-1/%1" && p.Node == "worker-1" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected remote pane @worker-1/%%1 in snapshot, got %+v", snaps)
	}

	// Release client / let it return to standby or call EnsureActiveAndSync again
	// Test second call to EnsureActiveAndSync returns almost immediately (< 200ms)
	start2 := time.Now()
	agg.EnsureActiveAndSync(ctx, 2*time.Second)
	dur2 := time.Since(start2)
	if dur2 > 200*time.Millisecond {
		t.Fatalf("second EnsureActiveAndSync took too long: %s", dur2)
	}
}

func TestStandbyHubEnsureActiveAndSyncRegression(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"hostname":    "worker-1",
				"instance_id": "inst-worker-1",
			})
		case "/ws/events":
			c, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer c.Close()
			// Immediately send snapshot upon connecting
			_ = c.WriteJSON(HubEvent{
				Type:      "snapshot",
				Timestamp: time.Now(),
				Panes: []AggregatedPane{{
					PaneState: detector.PaneState{
						Pane:   tmux.Pane{PaneID: "%99", SessionName: "train", Target: "train:0.0"},
						Status: detector.StatusRunning,
					},
					Node: "worker-1",
				}},
			})
			for {
				if _, _, err := c.ReadMessage(); err != nil {
					return
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer peerSrv.Close()

	agg := NewAggregator("node-standby", nil, "", nil)
	agg.SetResourceMonitorConfig(ResourceMonitorConfig{CheckInterval: 0})
	agg.SetStandbyMode(true, 1*time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := agg.Start(ctx, []PeerConfig{{Name: "worker-1", BaseURL: peerSrv.URL, Token: "tok"}}); err != nil {
		t.Fatalf("Start: %v", err)
	}

	if agg.HubMode() != "standby" {
		t.Fatalf("expected standby mode, got %q", agg.HubMode())
	}

	// Call EnsureActiveAndSync which wakes up standby hub, establishes WS, receives snapshot, and waits for syncDone.
	start := time.Now()
	agg.EnsureActiveAndSync(ctx, 2*time.Second)
	dur := time.Since(start)
	if dur > 1500*time.Millisecond {
		t.Fatalf("EnsureActiveAndSync took too long or hung: %s", dur)
	}

	// Verify Snapshot immediately includes remote peer pane
	snaps := agg.Snapshot()
	found := false
	for _, p := range snaps {
		if p.Pane.PaneID == "@worker-1/%99" && p.Node == "worker-1" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected remote pane @worker-1/%%99 in snapshot, got %+v", snaps)
	}

	// Verify subsequent Snapshot and HubMode calls do not block
	if mode := agg.HubMode(); mode != "active" {
		t.Fatalf("expected active mode, got %q", mode)
	}
	if len(agg.Snapshot()) == 0 {
		t.Fatalf("expected non-empty snapshot")
	}
}

func TestStandbyHubLifecycleActivateAndSleep(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	var wsDials atomic.Int32
	var activePeerConns atomic.Int32

	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"hostname":    "worker-1",
				"instance_id": "inst-worker-1",
			})
		case "/ws/events":
			c, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			wsDials.Add(1)
			activePeerConns.Add(1)
			defer func() {
				activePeerConns.Add(-1)
				c.Close()
			}()
			_ = c.WriteJSON(HubEvent{
				Type:      "snapshot",
				Timestamp: time.Now(),
				Panes: []AggregatedPane{{
					PaneState: detector.PaneState{
						Pane:   tmux.Pane{PaneID: "%1", SessionName: "train", Target: "train:0.0"},
						Status: detector.StatusRunning,
					},
					Node: "worker-1",
				}},
			})
			for {
				if _, _, err := c.ReadMessage(); err != nil {
					return
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer peerSrv.Close()

	agg := NewAggregator("node-standby", nil, "", nil)
	agg.SetResourceMonitorConfig(ResourceMonitorConfig{CheckInterval: 0})
	agg.SetStandbyMode(true, 150*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := agg.Start(ctx, []PeerConfig{{Name: "worker-1", BaseURL: peerSrv.URL, Token: "tok"}}); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// 1. Must stay in standby with 0 outgoing peer WS connections
	time.Sleep(120 * time.Millisecond)
	if agg.HubMode() != "standby" || agg.IsHubActive() {
		t.Fatalf("expected standby mode, got mode=%q active=%v", agg.HubMode(), agg.IsHubActive())
	}
	if wsDials.Load() != 0 {
		t.Fatalf("expected 0 peer WS dials while in standby, got %d", wsDials.Load())
	}
	if peers := agg.ListPeers(); len(peers) != 1 || peers[0].Connected {
		t.Fatalf("expected 1 known disconnected peer in standby, got %+v", peers)
	}

	// 2. Acquiring a user client immediately activates Hub and connects to peer
	release := agg.AcquireClient()
	if agg.HubMode() != "active" || !agg.IsHubActive() {
		t.Fatalf("expected active mode after AcquireClient, got mode=%q", agg.HubMode())
	}

	waitFor := func(desc string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if cond() {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %s", desc)
	}

	waitFor("peer connection and pane snapshot", func() bool {
		return activePeerConns.Load() == 1 && len(agg.Snapshot()) == 1
	})

	// 3. While client is still connected, Hub must NOT sleep even past standbyIdle
	time.Sleep(250 * time.Millisecond)
	if agg.HubMode() != "active" || activePeerConns.Load() != 1 {
		t.Fatalf("hub slept while user client was still connected: mode=%q conns=%d", agg.HubMode(), activePeerConns.Load())
	}

	// 4. Releasing client allows Hub to return to standby after standbyIdle and close peer WS
	release()
	waitFor("return to standby and close peer WS", func() bool {
		return agg.HubMode() == "standby" && activePeerConns.Load() == 0
	})

	// 5. TouchActivity wakes it up again cleanly
	agg.TouchActivity()
	waitFor("re-activation via TouchActivity", func() bool {
		return agg.HubMode() == "active" && activePeerConns.Load() == 1 && wsDials.Load() >= 2
	})
}
