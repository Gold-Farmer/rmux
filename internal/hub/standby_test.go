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
