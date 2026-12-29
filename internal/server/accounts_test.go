package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/aiusage"
	"github.com/Gold-Farmer/rmux/internal/hub"
)

func TestAIAccounts(t *testing.T) {
	t.Setenv("RTMUX_AI_ACCOUNTS", "")
	_, agg, ts := newTestServer(t, "hub", "token")
	var calls atomic.Int32
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/ai/accounts" {
			http.NotFound(w, r)
			return
		}
		calls.Add(1)
		if r.URL.RawQuery != "scope=local&provider=codex" || r.Header.Get("Authorization") != "Bearer peer-token" || r.Header.Get("X-RTD-Forwarded") != "1" {
			t.Error("wrong forwarded request")
		}
		pct := 42.0
		a := aiusage.Account{Provider: "codex", Key: "shared", Checked: time.Now().Unix(), Weekly: []aiusage.Weekly{{ID: "default", Remaining: &pct}}}
		writeJSON(w, 200, aiusage.Merge(map[string]aiusage.Snapshot{"fake": aiusage.Local([]aiusage.Account{a})}, "", time.Now()))
	}))
	defer peer.Close()
	old := httptest.NewServer(http.NotFoundHandler())
	defer old.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := agg.Start(ctx, []hub.PeerConfig{{Name: "mac", BaseURL: peer.URL, Token: "peer-token"}, {Name: "old", BaseURL: old.URL}}); err != nil {
		t.Fatal(err)
	}
	get := func(q string, want int) aiusage.Snapshot {
		t.Helper()
		req, _ := http.NewRequest("GET", ts.URL+"/api/ai/accounts"+q, nil)
		if want != 401 {
			req.Header.Set("Authorization", "Bearer token")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("status %d expected %d", resp.StatusCode, want)
		}
		var result aiusage.Snapshot
		if want == 200 {
			if resp.Header.Get("Cache-Control") != "private, no-store" {
				t.Fatal("cache policy")
			}
			if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
				t.Fatal(err)
			}
		}
		return result
	}
	get("", 401)
	get("?provider=bad", 400)
	get("?scope=all&scope=local", 400)
	local := get("?scope=local", 200)
	if local.NodeCount != 1 || calls.Load() != 0 || local.Issues[0].Code != "disabled" {
		t.Fatal(local)
	}
	all := get("?provider=codex", 200)
	if all.NodeCount != 3 || !all.Partial || all.Count != 1 || calls.Load() != 1 || len(all.Issues) != 2 || all.Issues[1].Code != "unsupported_peer" {
		t.Fatal(all)
	}
	row := all.Providers[0].Accounts[0]
	if row.Nodes[0] != "mac" || row.Limits[0].Node != "mac" {
		t.Fatal(row)
	}
}
