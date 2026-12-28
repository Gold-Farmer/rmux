package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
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

func TestTokenSyncRequiresTrustedPrivateNetwork(t *testing.T) {
	t.Run("public IP blocked from disclosing token via auth/sync and peers/register", func(t *testing.T) {
		srv, _, cfg := newTokenTestServer(t, "hub-sec", "secret-A")
		h := srv.Handler()

		// POST /api/auth/sync without token from public IP -> 401, no token disclosed
		req := httptest.NewRequest(http.MethodPost, "/api/auth/sync", bytes.NewReader([]byte(`{}`)))
		req.RemoteAddr = "203.0.113.10:54321"
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Forwarded-For", "127.0.0.1") // must be ignored
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 on public auth/sync disclosure, got %d body=%s", rec.Code, rec.Body.String())
		}
		if bytes.Contains(rec.Body.Bytes(), []byte("secret-A")) {
			t.Fatalf("response leaked token: %s", rec.Body.String())
		}

		// POST /api/peers/register without token from public IP -> 401, no token disclosed
		body, _ := json.Marshal(hub.RegisterRequest{Name: "attacker", BaseURL: "http://203.0.113.10:7681"})
		req2 := httptest.NewRequest(http.MethodPost, "/api/peers/register", bytes.NewReader(body))
		req2.RemoteAddr = "203.0.113.10:54321"
		req2.Header.Set("Content-Type", "application/json")
		req2.Header.Set("X-Forwarded-For", "10.0.0.1") // must be ignored
		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 on public peers/register disclosure, got %d body=%s", rec2.Code, rec2.Body.String())
		}
		if bytes.Contains(rec2.Body.Bytes(), []byte("secret-A")) {
			t.Fatalf("response leaked token: %s", rec2.Body.String())
		}
		if cfg.GetToken() != "secret-A" {
			t.Fatalf("token unexpectedly changed: %q", cfg.GetToken())
		}
	})

	t.Run("public IP blocked from injecting token into open node", func(t *testing.T) {
		srv, _, cfg := newTokenTestServer(t, "open-node", "")
		h := srv.Handler()

		// POST /api/auth/sync with token from public IP -> 401, token not adopted
		req := httptest.NewRequest(http.MethodPost, "/api/auth/sync", bytes.NewReader([]byte(`{"token":"attacker-tok"}`)))
		req.RemoteAddr = "203.0.113.10:54321"
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 on public auth/sync injection, got %d body=%s", rec.Code, rec.Body.String())
		}
		if cfg.GetToken() != "" {
			t.Fatalf("open node unexpectedly adopted token %q", cfg.GetToken())
		}

		// POST /api/peers/register with token from public IP -> 401, token not adopted
		body, _ := json.Marshal(hub.RegisterRequest{Name: "attacker", BaseURL: "http://203.0.113.10:7681", Token: "attacker-tok"})
		req2 := httptest.NewRequest(http.MethodPost, "/api/peers/register", bytes.NewReader(body))
		req2.RemoteAddr = "203.0.113.10:54321"
		req2.Header.Set("Content-Type", "application/json")
		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 on public peers/register injection, got %d body=%s", rec2.Code, rec2.Body.String())
		}
		if cfg.GetToken() != "" {
			t.Fatalf("open node unexpectedly adopted token %q", cfg.GetToken())
		}
	})

	t.Run("CGNAT/Tailscale and loopback IPs succeed for token sync", func(t *testing.T) {
		for _, remoteAddr := range []string{"100.64.1.5:54321", "127.0.0.1:54321"} {
			t.Run("disclose_"+remoteAddr, func(t *testing.T) {
				srv, _, _ := newTokenTestServer(t, "hub-sec", "secret-A")
				h := srv.Handler()

				req := httptest.NewRequest(http.MethodPost, "/api/auth/sync", bytes.NewReader([]byte(`{}`)))
				req.RemoteAddr = remoteAddr
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Fatalf("expected 200 for %s, got %d body=%s", remoteAddr, rec.Code, rec.Body.String())
				}
				var out map[string]any
				if err := json.NewDecoder(rec.Body).Decode(&out); err != nil {
					t.Fatalf("decode: %v", err)
				}
				if out["token"] != "secret-A" {
					t.Fatalf("expected secret-A, got %v", out["token"])
				}
			})

			t.Run("adopt_"+remoteAddr, func(t *testing.T) {
				srv, _, cfg := newTokenTestServer(t, "open-node", "")
				h := srv.Handler()

				body, _ := json.Marshal(hub.RegisterRequest{Name: "w1", BaseURL: "http://127.0.0.1:9996", Token: "secret-T"})
				req := httptest.NewRequest(http.MethodPost, "/api/peers/register", bytes.NewReader(body))
				req.RemoteAddr = remoteAddr
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Fatalf("expected 200 for %s, got %d body=%s", remoteAddr, rec.Code, rec.Body.String())
				}
				if cfg.GetToken() != "secret-T" {
					t.Fatalf("expected adopted token secret-T, got %q", cfg.GetToken())
				}
			})
		}
	})
}

func TestRejectCrossOriginMutationsWhenTokenless(t *testing.T) {
	srv, _, cfg := newTokenTestServer(t, "open-node", "")
	h := srv.Handler()

	t.Run("cross-origin Origin header rejected with 403", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:7681/api/alerts/ack-all", bytes.NewReader([]byte(`{}`)))
		req.Header.Set("Origin", "https://evil.example")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected 403 for cross-origin POST, got %d body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("null Origin header rejected with 403", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:7681/api/alerts/ack-all", bytes.NewReader([]byte(`{}`)))
		req.Header.Set("Origin", "null")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected 403 for Origin: null, got %d body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("Sec-Fetch-Site cross-site without Origin rejected with 403", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:7681/api/alerts/ack-all", bytes.NewReader([]byte(`{}`)))
		req.Header.Set("Sec-Fetch-Site", "cross-site")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected 403 for Sec-Fetch-Site: cross-site, got %d body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("same-origin Origin header allowed with 200", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:7681/api/alerts/ack-all", bytes.NewReader([]byte(`{}`)))
		req.Header.Set("Origin", "http://127.0.0.1:7681")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 for same-origin POST, got %d body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("originless native/CLI/peer client allowed with 200", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:7681/api/alerts/ack-all", bytes.NewReader([]byte(`{}`)))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 for originless POST, got %d body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("configured CORSOrigin allowed with 200", func(t *testing.T) {
		cfg.CORSOrigin = "https://trusted.example"
		defer func() { cfg.CORSOrigin = "" }()

		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:7681/api/alerts/ack-all", bytes.NewReader([]byte(`{}`)))
		req.Header.Set("Origin", "https://trusted.example")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 for trusted CORSOrigin POST, got %d body=%s", rec.Code, rec.Body.String())
		}
	})
}

func TestAuthSetTokenHTTP(t *testing.T) {
	srv, _, cfg := newTokenTestServer(t, "cluster-node", "")
	cfg.TokenFile = filepath.Join(t.TempDir(), "token")
	h := srv.Handler()

	// 1. Public IP cannot set token in open mode.
	req := httptest.NewRequest(http.MethodPut, "http://127.0.0.1:7681/api/auth/token", bytes.NewReader([]byte(`{"token":"cluster-a"}`)))
	req.RemoteAddr = "203.0.113.9:55555"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 from public IP in open mode, got %d body=%s", rec.Code, rec.Body.String())
	}

	// 2. Private/loopback IP can set initial cluster token and persist it.
	req = httptest.NewRequest(http.MethodPut, "http://127.0.0.1:7681/api/auth/token", bytes.NewReader([]byte(`{"token":"cluster-a"}`)))
	req.RemoteAddr = "127.0.0.1:55555"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 setting initial token, got %d body=%s", rec.Code, rec.Body.String())
	}
	if cfg.GetToken() != "cluster-a" {
		t.Fatalf("expected token cluster-a, got %q", cfg.GetToken())
	}
	if data, err := os.ReadFile(cfg.TokenFile); err != nil || strings.TrimSpace(string(data)) != "cluster-a" {
		t.Fatalf("expected persisted cluster-a, err=%v content=%q", err, string(data))
	}

	// 3. Updating token without old token returns 401.
	req = httptest.NewRequest(http.MethodPut, "http://127.0.0.1:7681/api/auth/token", bytes.NewReader([]byte(`{"token":"cluster-b"}`)))
	req.RemoteAddr = "127.0.0.1:55555"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without old token, got %d body=%s", rec.Code, rec.Body.String())
	}

	// 4. Updating token with valid old token rotates token & updates persisted file.
	req = httptest.NewRequest(http.MethodPut, "http://127.0.0.1:7681/api/auth/token", bytes.NewReader([]byte(`{"token":"cluster-b"}`)))
	req.RemoteAddr = "127.0.0.1:55555"
	req.Header.Set("Authorization", "Bearer cluster-a")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 rotating token, got %d body=%s", rec.Code, rec.Body.String())
	}
	if cfg.GetToken() != "cluster-b" {
		t.Fatalf("expected token cluster-b, got %q", cfg.GetToken())
	}
	if data, err := os.ReadFile(cfg.TokenFile); err != nil || strings.TrimSpace(string(data)) != "cluster-b" {
		t.Fatalf("expected persisted cluster-b, err=%v content=%q", err, string(data))
	}

	// 5. Clearing token back to open mode removes token file.
	req = httptest.NewRequest(http.MethodPut, "http://127.0.0.1:7681/api/auth/token", bytes.NewReader([]byte(`{"token":""}`)))
	req.RemoteAddr = "127.0.0.1:55555"
	req.Header.Set("Authorization", "Bearer cluster-b")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 clearing token, got %d body=%s", rec.Code, rec.Body.String())
	}
	if cfg.GetToken() != "" {
		t.Fatalf("expected empty token after clear, got %q", cfg.GetToken())
	}
	if _, err := os.Stat(cfg.TokenFile); !os.IsNotExist(err) {
		t.Fatalf("expected token file removed, err=%v", err)
	}
}

func TestPeerRegisterReturnsHubAndGossipsPeers(t *testing.T) {
	hubSrv, _, _ := newTokenTestServer(t, "hub-1", "")
	h := hubSrv.Handler()

	// Node 2 registers with Hub 1 (non-loopback BaseURL so it is gossip-eligible).
	req2 := httptest.NewRequest(http.MethodPost, "http://100.64.0.1:7681/api/peers/register",
		bytes.NewReader([]byte(`{"name":"node-2","base_url":"http://100.64.0.2:7681"}`)))
	req2.RemoteAddr = "100.64.0.2:41000"
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("node-2 register status = %d body=%s", rec2.Code, rec2.Body.String())
	}
	var resp2 hub.RegisterResponse
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("decode resp2: %v", err)
	}
	if resp2.HubName != "hub-1" {
		t.Fatalf("resp2.HubName = %q, want hub-1", resp2.HubName)
	}

	// Node 3 registers with Hub 1 and also gossips Node 4.
	req3 := httptest.NewRequest(http.MethodPost, "http://100.64.0.1:7681/api/peers/register",
		bytes.NewReader([]byte(`{"name":"node-3","base_url":"http://100.64.0.3:7681","peers":[{"name":"node-4","base_url":"http://100.64.0.4:7681"},{"name":"bad-local","base_url":"http://127.0.0.1:7681"}]}`)))
	req3.RemoteAddr = "100.64.0.3:41001"
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("node-3 register status = %d body=%s", rec3.Code, rec3.Body.String())
	}
	var resp3 hub.RegisterResponse
	if err := json.Unmarshal(rec3.Body.Bytes(), &resp3); err != nil {
		t.Fatalf("decode resp3: %v", err)
	}

	// Hub 1 must return node-2, node-3, node-4 (and must NOT include loopback bad-local).
	got := map[string]string{}
	for _, p := range resp3.Peers {
		got[p.Name] = p.BaseURL
	}
	if got["node-2"] != "http://100.64.0.2:7681" || got["node-3"] != "http://100.64.0.3:7681" || got["node-4"] != "http://100.64.0.4:7681" {
		t.Fatalf("unexpected gossip peers returned by hub-1: %+v", got)
	}
	if _, hasLoopback := got["bad-local"]; hasLoopback {
		t.Fatalf("loopback peer must not be gossiped: %+v", got)
	}
}
