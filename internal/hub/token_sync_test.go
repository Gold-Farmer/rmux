package hub

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestApplySyncedTokenPushesToConnectedOpenPeer(t *testing.T) {
	syncedCh := make(chan string, 1)
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/auth/sync" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		var req struct {
			Token string `json:"token"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		select {
		case syncedCh <- req.Token:
		default:
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "token": req.Token})
	}))
	defer peerSrv.Close()

	agg := NewAggregator("hub-open", nil, "", nil)
	agg.SetResourceMonitorConfig(ResourceMonitorConfig{CheckInterval: 0})

	var mu sync.Mutex
	curTok := ""
	agg.SetTokenSync(
		func() string {
			mu.Lock()
			defer mu.Unlock()
			return curTok
		},
		func(tok string) bool {
			mu.Lock()
			defer mu.Unlock()
			if curTok == "" {
				curTok = tok
				return true
			}
			return curTok == tok
		},
	)

	// Simulate an already-connected open peer tracked by the aggregator.
	rt := &peerRuntime{
		cfg: PeerConfig{
			Name:    "open-peer",
			BaseURL: peerSrv.URL,
			Token:   "",
		},
		connected: true,
	}
	agg.mu.Lock()
	agg.ctx = context.Background()
	agg.peers["open-peer"] = rt
	agg.mu.Unlock()

	// Hub adopts a new cluster token and calls ApplySyncedToken.
	mu.Lock()
	curTok = "cluster-secret"
	mu.Unlock()
	agg.ApplySyncedToken("cluster-secret")

	select {
	case got := <-syncedCh:
		if got != "cluster-secret" {
			t.Fatalf("expected peer to receive cluster-secret, got %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for /api/auth/sync push to already-connected open peer")
	}

	agg.mu.RLock()
	rtTok := rt.cfg.Token
	agg.mu.RUnlock()
	if rtTok != "cluster-secret" {
		t.Fatalf("expected rt.cfg.Token to be cluster-secret, got %q", rtTok)
	}
}

func TestApplySyncedTokenPushesToInProgressOpenPeer(t *testing.T) {
	syncedCh := make(chan string, 1)
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/auth/sync" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		var req struct {
			Token string `json:"token"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		select {
		case syncedCh <- req.Token:
		default:
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "token": req.Token})
	}))
	defer peerSrv.Close()

	agg := NewAggregator("hub-open", nil, "", nil)
	agg.SetResourceMonitorConfig(ResourceMonitorConfig{CheckInterval: 0})

	var mu sync.Mutex
	curTok := ""
	agg.SetTokenSync(
		func() string {
			mu.Lock()
			defer mu.Unlock()
			return curTok
		},
		func(tok string) bool {
			mu.Lock()
			defer mu.Unlock()
			if curTok == "" {
				curTok = tok
				return true
			}
			return curTok == tok
		},
	)

	// Simulate an in-progress open peer (connected == false, cancel != nil).
	peerCtx, peerCancel := context.WithCancel(context.Background())
	defer peerCancel()
	_ = peerCtx
	rt := &peerRuntime{
		cfg: PeerConfig{
			Name:    "connecting-open-peer",
			BaseURL: peerSrv.URL,
			Token:   "",
		},
		connected: false,
		cancel:    peerCancel,
	}
	agg.mu.Lock()
	agg.ctx = context.Background()
	agg.peers["connecting-open-peer"] = rt
	agg.mu.Unlock()

	mu.Lock()
	curTok = "cluster-secret"
	mu.Unlock()
	agg.ApplySyncedToken("cluster-secret")

	select {
	case got := <-syncedCh:
		if got != "cluster-secret" {
			t.Fatalf("expected in-progress peer to receive cluster-secret, got %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for /api/auth/sync push to in-progress open peer")
	}

	agg.mu.RLock()
	rtTok := rt.cfg.Token
	agg.mu.RUnlock()
	if rtTok != "cluster-secret" {
		t.Fatalf("expected rt.cfg.Token to be cluster-secret, got %q", rtTok)
	}
}

func TestSyncPeerTokenRejectsConcurrentMismatchWithoutOverwritingToken(t *testing.T) {
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/auth/sync" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "token": "secret-B"})
	}))
	defer peerSrv.Close()

	agg := NewAggregator("hub-race", nil, "", nil)
	agg.SetResourceMonitorConfig(ResourceMonitorConfig{CheckInterval: 0})

	// Simulate the race: getToken initially returns "" when syncPeerToken starts,
	// but by the time adoptToken("secret-B") runs, another peer already adopted "secret-A",
	// so adoptToken returns false.
	agg.SetTokenSync(
		func() string { return "" },
		func(tok string) bool { return tok == "secret-A" },
	)

	rt := &peerRuntime{
		cfg: PeerConfig{
			Name:    "peer-b",
			BaseURL: peerSrv.URL,
			Token:   "",
		},
	}

	err := agg.syncPeerToken(context.Background(), rt)
	if err == nil {
		t.Fatal("expected error when adoptToken returns false on concurrent mismatch, got nil")
	}

	agg.mu.RLock()
	rtTok := rt.cfg.Token
	agg.mu.RUnlock()
	if rtTok != "" {
		t.Fatalf("expected rt.cfg.Token to remain empty on mismatch, got %q", rtTok)
	}
}
