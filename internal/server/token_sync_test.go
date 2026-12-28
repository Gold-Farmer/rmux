package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Gold-Farmer/rmux/internal/config"
	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/hub"
	"github.com/Gold-Farmer/rmux/internal/notify"
)

func newTokenTestServer(t *testing.T, name, tok string) (*Server, *httptest.Server, *config.Config) {
	t.Helper()
	cfg := &config.Config{NodeName: name, Token: tok}
	rules, err := detector.NewRuleStore("")
	if err != nil {
		t.Fatalf("NewRuleStore: %v", err)
	}
	notifier, err := notify.NewManager(20, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	agg := hub.NewAggregator(name, nil, "", nil)
	agg.SetResourceMonitorConfig(hub.ResourceMonitorConfig{CheckInterval: 0})
	agg.SetTokenSync(cfg.GetToken, func(tok string) bool {
		adopted, matched := cfg.AdoptToken(tok)
		if adopted {
			agg.ApplySyncedToken(tok)
		}
		return matched
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := agg.Start(ctx, nil); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}
	srv := New(cfg, nil, nil, agg, rules, notifier)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return srv, ts, cfg
}

func TestNoTokenDefaultAllowsUnauthenticatedAccess(t *testing.T) {
	_, ts, _ := newTokenTestServer(t, "open-node", "")

	// /api/health reports auth_required: false
	resp, err := http.Get(ts.URL + "/api/health")
	if err != nil {
		t.Fatalf("GET /api/health: %v", err)
	}
	defer resp.Body.Close()
	var health map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&health); err != nil {
		t.Fatalf("decode health: %v", err)
	}
	if health["auth_required"] != false {
		t.Fatalf("expected auth_required=false, got %v", health["auth_required"])
	}

	// /api/panes works with no token
	resp2, err := http.Get(ts.URL + "/api/panes")
	if err != nil {
		t.Fatalf("GET /api/panes: %v", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 without token, got %d", resp2.StatusCode)
	}
}

func TestTokenSyncMatrix(t *testing.T) {
	t.Run("both no token", func(t *testing.T) {
		_, hubTS, hubCfg := newTokenTestServer(t, "hub-open", "")
		body, _ := json.Marshal(hub.RegisterRequest{Name: "w1", BaseURL: "http://127.0.0.1:9991"})
		resp, err := http.Post(hubTS.URL+"/api/peers/register", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("register: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200, got %d", resp.StatusCode)
		}
		var out hub.RegisterResponse
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if out.Token != "" || hubCfg.GetToken() != "" {
			t.Fatalf("expected empty token, got resp=%q hub=%q", out.Token, hubCfg.GetToken())
		}
	})

	t.Run("hub has token, worker has none -> returns hub token to sync", func(t *testing.T) {
		_, hubTS, hubCfg := newTokenTestServer(t, "hub-sec", "secret-A")
		body, _ := json.Marshal(hub.RegisterRequest{Name: "w1", BaseURL: "http://127.0.0.1:9992"})
		resp, err := http.Post(hubTS.URL+"/api/peers/register", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("register: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200, got %d", resp.StatusCode)
		}
		var out hub.RegisterResponse
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if out.Token != "secret-A" || hubCfg.GetToken() != "secret-A" {
			t.Fatalf("expected synced token secret-A, got resp=%q hub=%q", out.Token, hubCfg.GetToken())
		}
	})

	t.Run("hub has no token, worker has token -> hub adopts worker token", func(t *testing.T) {
		_, hubTS, hubCfg := newTokenTestServer(t, "hub-open", "")
		body, _ := json.Marshal(hub.RegisterRequest{Name: "w1", BaseURL: "http://127.0.0.1:9993", Token: "secret-B"})
		resp, err := http.Post(hubTS.URL+"/api/peers/register", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("register: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200, got %d", resp.StatusCode)
		}
		if hubCfg.GetToken() != "secret-B" {
			t.Fatalf("expected hub to adopt secret-B, got %q", hubCfg.GetToken())
		}
		// Now hub requires secret-B
		unauthResp, err := http.Get(hubTS.URL + "/api/panes")
		if err != nil {
			t.Fatalf("GET /api/panes: %v", err)
		}
		unauthResp.Body.Close()
		if unauthResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected 401 after hub adopted token, got %d", unauthResp.StatusCode)
		}
	})

	t.Run("both have different tokens -> rejected with 401", func(t *testing.T) {
		_, hubTS, hubCfg := newTokenTestServer(t, "hub-sec", "secret-A")
		body, _ := json.Marshal(hub.RegisterRequest{Name: "w1", BaseURL: "http://127.0.0.1:9994", Token: "secret-WRONG"})
		resp, err := http.Post(hubTS.URL+"/api/peers/register", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("register: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected 401 on token mismatch, got %d", resp.StatusCode)
		}
		if hubCfg.GetToken() != "secret-A" {
			t.Fatalf("hub token should remain secret-A, got %q", hubCfg.GetToken())
		}
	})

	t.Run("both have matching tokens -> allowed", func(t *testing.T) {
		_, hubTS, _ := newTokenTestServer(t, "hub-sec", "secret-A")
		body, _ := json.Marshal(hub.RegisterRequest{Name: "w1", BaseURL: "http://127.0.0.1:9995", Token: "secret-A"})
		resp, err := http.Post(hubTS.URL+"/api/peers/register", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("register: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 on matching tokens, got %d", resp.StatusCode)
		}
	})

	t.Run("auth/sync adopts token on open peer and rejects mismatch", func(t *testing.T) {
		_, peerTS, peerCfg := newTokenTestServer(t, "peer-open", "")

		// Hub pushes secret-C to open peer
		syncReq, _ := json.Marshal(map[string]string{"token": "secret-C"})
		resp, err := http.Post(peerTS.URL+"/api/auth/sync", "application/json", bytes.NewReader(syncReq))
		if err != nil {
			t.Fatalf("auth/sync: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || peerCfg.GetToken() != "secret-C" {
			t.Fatalf("expected peer to adopt secret-C, status=%d tok=%q", resp.StatusCode, peerCfg.GetToken())
		}

		// Mismatched token is rejected
		badReq, _ := json.Marshal(map[string]string{"token": "secret-BAD"})
		resp2, err := http.Post(peerTS.URL+"/api/auth/sync", "application/json", bytes.NewReader(badReq))
		if err != nil {
			t.Fatalf("auth/sync mismatch: %v", err)
		}
		resp2.Body.Close()
		if resp2.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected 401 on mismatch, got %d", resp2.StatusCode)
		}
	})
}
