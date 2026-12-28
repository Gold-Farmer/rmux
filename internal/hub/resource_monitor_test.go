package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/sysinfo"
	"github.com/gorilla/websocket"
)

func TestPeerHeartbeatDetectsSilentDeadNodeAndAlertsOnce(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	var connCount atomic.Int32
	unblock := make(chan struct{})
	defer close(unblock)

	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"hostname":    "gpu-dead",
				"instance_id": "inst-dead-1",
				"llm_enabled": false,
			})
		case "/ws/events":
			c, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer c.Close()
			if connCount.Add(1) > 1 {
				// Simulate dead peer refusing subsequent reconnects
				return
			}
			// Send initial snapshot, then go completely silent (do NOT read/reply to Pings)
			_ = c.WriteJSON(HubEvent{
				Type:      "snapshot",
				Timestamp: time.Now(),
				Panes:     []AggregatedPane{},
			})
			<-unblock
		default:
			http.NotFound(w, r)
		}
	}))
	defer peerSrv.Close()

	agg := NewAggregator("hub-main", nil, "", nil)
	agg.peerPingInterval = 40 * time.Millisecond
	agg.peerPongWait = 120 * time.Millisecond
	agg.SetResourceMonitorConfig(ResourceMonitorConfig{CheckInterval: 0})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch, unsub := agg.Subscribe()
	defer unsub()

	if err := agg.Start(ctx, []PeerConfig{{Name: "gpu1", BaseURL: peerSrv.URL, Token: "tok"}}); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Wait for offline node_alert triggered by heartbeat timeout
	deadline := time.After(3 * time.Second)
	var offlineAlert *HubEvent
	for offlineAlert == nil {
		select {
		case ev := <-ch:
			if ev.Type == "node_alert" && ev.Node == "gpu1" {
				cp := ev
				offlineAlert = &cp
			}
		case <-deadline:
			t.Fatalf("timed out waiting for heartbeat offline node_alert")
		}
	}

	if !strings.Contains(offlineAlert.Title, "节点离线") {
		t.Fatalf("unexpected offline alert title: %q", offlineAlert.Title)
	}
	peers := agg.ListPeers()
	if len(peers) != 1 || peers[0].Connected {
		t.Fatalf("expected peer gpu1 disconnected, got %+v", peers)
	}
}

func TestPeerHeartbeatKeepsHealthyIdlePeerAlive(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	var pongsSent atomic.Int32
	done := make(chan struct{})
	defer close(done)

	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"hostname":    "gpu-ok",
				"instance_id": "inst-ok-1",
			})
		case "/ws/events":
			c, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer c.Close()
			c.SetPingHandler(func(appData string) error {
				pongsSent.Add(1)
				return c.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(time.Second))
			})
			_ = c.WriteJSON(HubEvent{Type: "snapshot", Timestamp: time.Now(), Panes: []AggregatedPane{}})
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

	agg := NewAggregator("hub-main", nil, "", nil)
	agg.peerPingInterval = 40 * time.Millisecond
	agg.peerPongWait = 150 * time.Millisecond
	agg.SetResourceMonitorConfig(ResourceMonitorConfig{CheckInterval: 0})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch, unsub := agg.Subscribe()
	defer unsub()

	if err := agg.Start(ctx, []PeerConfig{{Name: "gpu-ok", BaseURL: peerSrv.URL, Token: "tok"}}); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Wait longer than peerPongWait; peer must stay connected via Ping/Pong
	timer := time.NewTimer(320 * time.Millisecond)
	defer timer.Stop()
	for {
		select {
		case ev := <-ch:
			if ev.Type == "node_alert" {
				t.Fatalf("healthy idle peer should not trigger node_alert: %+v", ev)
			}
		case <-timer.C:
			if pongsSent.Load() < 2 {
				t.Fatalf("expected >= 2 pings answered by healthy peer, got %d", pongsSent.Load())
			}
			peers := agg.ListPeers()
			if len(peers) != 1 || !peers[0].Connected {
				t.Fatalf("expected healthy peer to remain connected, got %+v", peers)
			}
			return
		}
	}
}

func TestResourceExhaustionAlertsCooldownHysteresisAndMultiDisk(t *testing.T) {
	agg := NewAggregator("hub-main", nil, "", nil)
	cfg := ResourceMonitorConfig{
		CheckInterval:  30 * time.Second,
		Cooldown:       10 * time.Minute,
		MemPercent:     90,
		DiskPercent:    90,
		CPUPercent:     95,
		CPUConsecutive: 2,
		Hysteresis:     5,
	}
	t0 := time.Date(2026, 12, 28, 1, 0, 0, 0, time.UTC)

	// 1. Memory 92%, / at 40%, /data at 94%, CPU 97% (1st spike -> CPU should NOT alert yet)
	m1 := sysinfo.Metrics{
		CPUPercent:    97,
		CPUCores:      16,
		LoadAvg1m:     15.8,
		MemTotalBytes: 64 << 30,
		MemUsedBytes:  59 << 30,
		MemPercent:    92.2,
		Disks: []sysinfo.DiskMetric{
			{MountPoint: "/", TotalBytes: 500 << 30, UsedBytes: 200 << 30, Percent: 40},
			{MountPoint: "/data", TotalBytes: 2000 << 30, UsedBytes: 1880 << 30, Percent: 94},
		},
	}
	evs := agg.evaluateNodeMetrics("gpu1", m1, cfg, t0)
	if len(evs) != 2 {
		t.Fatalf("expected 2 alerts (mem + /data disk), got %d: %+v", len(evs), evs)
	}
	if !strings.Contains(evs[0].Title, "内存") || !strings.Contains(evs[1].Title, "/data") {
		t.Fatalf("unexpected alert titles: %q, %q", evs[0].Title, evs[1].Title)
	}

	// 2. 30s later: still high -> mem & disk suppressed by cooldown, CPU 2nd consecutive spike alerts!
	evs = agg.evaluateNodeMetrics("gpu1", m1, cfg, t0.Add(30*time.Second))
	if len(evs) != 1 || !strings.Contains(evs[0].Title, "CPU") {
		t.Fatalf("expected 1 sustained CPU alert, got %+v", evs)
	}

	// 3. 1m later: mem dips to 87% (still above recoverAt=85%) then back to 91% -> stays suppressed by hysteresis
	mDip := m1
	mDip.MemPercent = 87
	mDip.CPUPercent = 50
	if got := agg.evaluateNodeMetrics("gpu1", mDip, cfg, t0.Add(1*time.Minute)); len(got) != 0 {
		t.Fatalf("expected 0 alerts during hysteresis band, got %+v", got)
	}
	mReHigh := mDip
	mReHigh.MemPercent = 91
	if got := agg.evaluateNodeMetrics("gpu1", mReHigh, cfg, t0.Add(2*time.Minute)); len(got) != 0 {
		t.Fatalf("expected mem still suppressed within cooldown+hysteresis, got %+v", got)
	}

	// 4. Mem drops below 85% (recovers), then spikes to 93% -> alerts immediately even before cooldown!
	mRec := mDip
	mRec.MemPercent = 80
	_ = agg.evaluateNodeMetrics("gpu1", mRec, cfg, t0.Add(3*time.Minute))
	mSpike := mRec
	mSpike.MemPercent = 93
	evs = agg.evaluateNodeMetrics("gpu1", mSpike, cfg, t0.Add(4*time.Minute))
	if len(evs) != 1 || !strings.Contains(evs[0].Title, "内存") {
		t.Fatalf("expected immediate re-alert after hysteresis recovery, got %+v", evs)
	}

	// 5. After cooldown expires (t0 + 11m), /data still at 94% re-alerts
	evs = agg.evaluateNodeMetrics("gpu1", mRec, cfg, t0.Add(11*time.Minute))
	if len(evs) != 1 || !strings.Contains(evs[0].Title, "/data") {
		t.Fatalf("expected /data re-alert after cooldown, got %+v", evs)
	}

	// 6. Prune removes state for disconnected/removed nodes
	agg.pruneResourceStates(map[string]struct{}{"hub-main": {}})
	agg.mu.RLock()
	remaining := len(agg.resourceStates)
	agg.mu.RUnlock()
	if remaining != 0 {
		t.Fatalf("expected gpu1 resource states pruned, remaining=%d", remaining)
	}
}

func TestCheckAllNodeResourcesConcurrentPeers(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

	// 3 peers each delaying 300ms on /api/metrics
	var peerURLs []string
	for i := 0; i < 3; i++ {
		hostname := fmt.Sprintf("peer-host-%d", i)
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/health":
				_ = json.NewEncoder(w).Encode(map[string]any{"hostname": hostname, "instance_id": "i-" + hostname})
			case "/api/metrics":
				time.Sleep(300 * time.Millisecond)
				_ = json.NewEncoder(w).Encode(sysinfo.Metrics{MemTotalBytes: 100, MemUsedBytes: 10, MemPercent: 10})
			case "/ws/events":
				c, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer c.Close()
				for {
					if _, _, err := c.ReadMessage(); err != nil {
						return
					}
				}
			default:
				http.NotFound(w, r)
			}
		}))
		defer s.Close()
		peerURLs = append(peerURLs, s.URL)
	}

	agg := NewAggregator("hub-local", nil, "", nil)
	agg.SetResourceMonitorConfig(ResourceMonitorConfig{
		CheckInterval: 0,
		MemPercent:    90,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_, unsub := agg.Subscribe()
	defer unsub()

	var peers []PeerConfig
	for i, u := range peerURLs {
		peers = append(peers, PeerConfig{Name: fmt.Sprintf("peer-%d", i), BaseURL: u, Token: "tok"})
	}

	if err := agg.Start(ctx, peers); err != nil {
		t.Fatalf("Start: %v", err)
	}

	deadline := time.After(2 * time.Second)
	for {
		if len(agg.ListPeers()) == 3 {
			connected := true
			for _, p := range agg.ListPeers() {
				if !p.Connected {
					connected = false
				}
			}
			if connected {
				break
			}
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for peers to connect")
		case <-time.After(20 * time.Millisecond):
		}
	}

	tStart := time.Now()
	agg.checkAllNodeResources(ctx, tStart)
	tElapsed := time.Since(tStart)
	if tElapsed >= 600*time.Millisecond {
		t.Fatalf("checkAllNodeResources took %v, expected concurrent execution < 600ms", tElapsed)
	}
}
