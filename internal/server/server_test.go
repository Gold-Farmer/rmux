package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/config"
	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/hub"
	"github.com/Gold-Farmer/rmux/internal/tmux"
	"github.com/gorilla/websocket"
)

func TestFormatHydration(t *testing.T) {
	const defaultModes = "\x1b[?1l\x1b>\x1b[?2004l\x1b[?1000l\x1b[?1002l\x1b[?1003l\x1b[?1005l\x1b[?1006l"

	cur := &tmux.PaneCursor{X: 13, Y: 0, Visible: true}
	got := formatHydration("user@host:~$ ", cur)
	want := "\x1b[r\x1b[2J\x1b[Huser@host:~$ \x1b[1;14H\x1b[?25h" + defaultModes
	if got != want {
		t.Fatalf("prompt hydration = %q, want %q", got, want)
	}

	hidden := &tmux.PaneCursor{X: 4, Y: 2, Visible: false}
	gotMulti := formatHydration("line1\nline2\nline3\n", hidden)
	wantMulti := "\x1b[r\x1b[2J\x1b[Hline1\r\nline2\r\nline3\r\n\x1b[3;5H\x1b[?25l" + defaultModes
	if gotMulti != wantMulti {
		t.Fatalf("multiline hydration = %q, want %q", gotMulti, wantMulti)
	}

	modes := &tmux.PaneCursor{
		X:                 7,
		Y:                 0,
		Visible:           true,
		KeypadCursor:      true,
		KeypadApp:         true,
		BracketedPaste:    true,
		MouseStandard:     true,
		MouseSGR:          true,
		HasScrollRegion:   true,
		ScrollRegionUpper: 4,
		ScrollRegionLower: 14,
	}
	gotModes := formatHydration("ready> ", modes)
	wantModes := "\x1b[r\x1b[2J\x1b[Hready> \x1b[5;15r\x1b[1;8H\x1b[?25h\x1b[?1h\x1b=\x1b[?2004h\x1b[?1000l\x1b[?1002l\x1b[?1003l\x1b[?1005l\x1b[?1006l\x1b[?1000h\x1b[?1006h"
	if gotModes != wantModes {
		t.Fatalf("modes hydration = %q, want %q", gotModes, wantModes)
	}

	gotNoCursor := formatHydration("hello\nworld", nil)
	wantNoCursor := "\x1b[r\x1b[2J\x1b[Hhello\r\nworld"
	if gotNoCursor != wantNoCursor {
		t.Fatalf("nil-cursor hydration = %q, want %q", gotNoCursor, wantNoCursor)
	}
}

func newTestServer(t *testing.T, nodeName, token string) (*Server, *hub.Aggregator, *httptest.Server) {
	t.Helper()
	cfg := &config.Config{
		NodeName: nodeName,
		Token:    token,
	}
	mgr := tmux.NewServerManager("nonexistent-tmux-bin-for-test", "", "")
	rules, err := detector.NewRuleStore("")
	if err != nil {
		t.Fatalf("NewRuleStore: %v", err)
	}
	watcher := detector.NewWatcher(mgr, nil, rules, "", time.Second, time.Second, time.Second, time.Second)
	agg := hub.NewAggregator(nodeName, watcher, "", nil)
	srv := New(cfg, mgr, watcher, agg, rules)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return srv, agg, ts
}

func TestCreateSessionStripsNodeAliasOnForward(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const token = "secret-token"

	t.Run("strips node field and preserves session fields", func(t *testing.T) {
		gotCh := make(chan map[string]any, 1)
		mockPeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/sessions" || r.Method != http.MethodPost {
				http.NotFound(w, r)
				return
			}
			body, _ := io.ReadAll(r.Body)
			var payload map[string]any
			if err := json.Unmarshal(body, &payload); err != nil {
				t.Errorf("invalid forwarded json: %v", err)
			}
			gotCh <- payload
			writeJSON(w, http.StatusCreated, map[string]any{"ok": true, "name": payload["name"]})
		}))
		defer mockPeer.Close()

		_, agg, hubTS := newTestServer(t, "hub", token)
		if err := agg.Start(ctx, []hub.PeerConfig{{Name: "gpu1", BaseURL: mockPeer.URL, Token: token}}); err != nil {
			t.Fatalf("agg.Start: %v", err)
		}

		req, _ := http.NewRequest(http.MethodPost, hubTS.URL+"/api/sessions", bytes.NewBufferString(`{"name":"dev","node":"gpu1","socket":"work","dir":"/tmp","command":"zsh"}`))
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST /api/sessions: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("status = %d, body = %s", resp.StatusCode, string(b))
		}

		payload := <-gotCh
		if _, exists := payload["node"]; exists {
			t.Fatalf("forwarded payload still contains node: %v", payload)
		}
		if payload["name"] != "dev" || payload["socket"] != "work" || payload["dir"] != "/tmp" || payload["command"] != "zsh" {
			t.Fatalf("unexpected forwarded payload: %v", payload)
		}
	})

	t.Run("strips case-variant Node key", func(t *testing.T) {
		gotCh := make(chan map[string]any, 1)
		mockPeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/sessions" || r.Method != http.MethodPost {
				http.NotFound(w, r)
				return
			}
			body, _ := io.ReadAll(r.Body)
			var payload map[string]any
			_ = json.Unmarshal(body, &payload)
			gotCh <- payload
			writeJSON(w, http.StatusCreated, map[string]any{"ok": true, "name": payload["name"]})
		}))
		defer mockPeer.Close()

		_, agg, hubTS := newTestServer(t, "hub", token)
		if err := agg.Start(ctx, []hub.PeerConfig{{Name: "gpu1", BaseURL: mockPeer.URL, Token: token}}); err != nil {
			t.Fatalf("agg.Start: %v", err)
		}

		req, _ := http.NewRequest(http.MethodPost, hubTS.URL+"/api/sessions", bytes.NewBufferString(`{"name":"dev","Node":"gpu1"}`))
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST /api/sessions: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("status = %d, body = %s", resp.StatusCode, string(b))
		}

		payload := <-gotCh
		for k := range payload {
			if strings.EqualFold(k, "node") {
				t.Fatalf("forwarded payload still contains routing key %q: %v", k, payload)
			}
		}
		if payload["name"] != "dev" {
			t.Fatalf("unexpected forwarded payload: %v", payload)
		}
	})

	t.Run("alias peer creates locally on worker with different hostname", func(t *testing.T) {
		_, workerAgg, workerTS := newTestServer(t, "worker-a", token)
		if err := workerAgg.Start(ctx, nil); err != nil {
			t.Fatalf("workerAgg.Start: %v", err)
		}

		_, hubAgg, hubTS := newTestServer(t, "hub", token)
		if err := hubAgg.Start(ctx, []hub.PeerConfig{{Name: "gpu1", BaseURL: workerTS.URL, Token: token}}); err != nil {
			t.Fatalf("hubAgg.Start: %v", err)
		}

		req, _ := http.NewRequest(http.MethodPost, hubTS.URL+"/api/sessions", bytes.NewBufferString(`{"name":"dev","node":"gpu1"}`))
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST /api/sessions: %v", err)
		}
		defer resp.Body.Close()

		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode == http.StatusNotFound || strings.Contains(string(body), `peer "gpu1" not found`) {
			t.Fatalf("worker treated alias as another remote peer: status=%d body=%s", resp.StatusCode, string(body))
		}
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("expected local NewSession failure (400), got status=%d body=%s", resp.StatusCode, string(body))
		}
	})
}

func TestWSEventsLocalScope(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const token = "secret-token"
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	mockPeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			writeJSON(w, http.StatusOK, map[string]string{"hostname": "worker-a"})
		case "/ws/events":
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.WriteJSON(hub.HubEvent{
				Type:      "snapshot",
				Timestamp: time.Now(),
				Panes: []hub.AggregatedPane{
					{
						PaneState: detector.PaneState{
							Pane: tmux.Pane{PaneID: "%9", SessionName: "train", Target: "train:0.0"},
						},
						Node: "worker-a",
					},
				},
			})
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	defer mockPeer.Close()

	_, agg, hubTS := newTestServer(t, "hub", token)
	if err := agg.Start(ctx, []hub.PeerConfig{{Name: "gpu1", BaseURL: mockPeer.URL, Token: token}}); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(agg.Snapshot()) == 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(agg.Snapshot()) != 1 {
		t.Fatalf("timed out waiting for peer pane")
	}

	readInitialSnapshot := func(pathAndQuery string) hub.HubEvent {
		t.Helper()
		wsURL := "ws" + strings.TrimPrefix(hubTS.URL, "http") + pathAndQuery
		conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatalf("dial %s: %v", wsURL, err)
		}
		defer conn.Close()
		var ev hub.HubEvent
		if err := conn.ReadJSON(&ev); err != nil {
			t.Fatalf("read initial snapshot from %s: %v", pathAndQuery, err)
		}
		return ev
	}

	full := readInitialSnapshot("/ws/events?token=" + token)
	if len(full.Panes) != 1 || full.Panes[0].PaneID != "@gpu1:%9" {
		t.Fatalf("full /ws/events panes = %+v, want [@gpu1:%%9]", full.Panes)
	}

	local := readInitialSnapshot("/ws/events?scope=local&token=" + token)
	if len(local.Panes) != 0 {
		t.Fatalf("local /ws/events?scope=local panes = %+v, want empty", local.Panes)
	}
}
