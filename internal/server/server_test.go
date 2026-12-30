package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/config"
	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/hub"
	"github.com/Gold-Farmer/rmux/internal/notify"
	"github.com/Gold-Farmer/rmux/internal/tmux"
	"github.com/gorilla/websocket"
)

func TestFormatHydration(t *testing.T) {
	const defaultModes = "\x1b[?1l\x1b>\x1b[?2004l\x1b[?1000l\x1b[?1002l\x1b[?1003l\x1b[?1005l\x1b[?1006l"

	cur := &tmux.PaneCursor{X: 13, Y: 0, Visible: true}
	got := formatHydration("user@host:~$ ", cur)
	want := "\x1b[?6l\x1b[r\x1b[2J\x1b[Huser@host:~$ \x1b[1;14H\x1b[?25h" + defaultModes
	if got != want {
		t.Fatalf("prompt hydration = %q, want %q", got, want)
	}

	hidden := &tmux.PaneCursor{X: 4, Y: 2, Visible: false}
	gotMulti := formatHydration("line1\nline2\nline3\n", hidden)
	wantMulti := "\x1b[?6l\x1b[r\x1b[2J\x1b[Hline1\r\nline2\r\nline3\r\n\x1b[3;5H\x1b[?25l" + defaultModes
	if gotMulti != wantMulti {
		t.Fatalf("multiline hydration = %q, want %q", gotMulti, wantMulti)
	}

	modes := &tmux.PaneCursor{
		X:                 7,
		Y:                 6,
		Visible:           true,
		KeypadCursor:      true,
		KeypadApp:         true,
		BracketedPaste:    true,
		MouseStandard:     true,
		MouseSGR:          true,
		HasScrollRegion:   true,
		ScrollRegionUpper: 4,
		ScrollRegionLower: 14,
		HasOriginMode:     true,
		OriginMode:        true,
	}
	gotModes := formatHydration("ready> ", modes)
	wantModes := "\x1b[?6l\x1b[r\x1b[2J\x1b[Hready> \x1b[5;15r\x1b[?6h\x1b[3;8H\x1b[?25h\x1b[?1h\x1b=\x1b[?2004h\x1b[?1000l\x1b[?1002l\x1b[?1003l\x1b[?1005l\x1b[?1006l\x1b[?1000h\x1b[?1006h"
	if gotModes != wantModes {
		t.Fatalf("modes hydration = %q, want %q", gotModes, wantModes)
	}

	originOff := &tmux.PaneCursor{X: 4, Y: 2, Visible: true, HasOriginMode: true}
	gotOriginOff := formatHydration("ready", originOff)
	if !strings.Contains(gotOriginOff, "\x1b[3;5H") || strings.Contains(gotOriginOff, "\x1b[?6h") {
		t.Fatalf("origin-off hydration should use absolute cursor row: %q", gotOriginOff)
	}

	gotNoCursor := formatHydration("hello\nworld", nil)
	wantNoCursor := "\x1b[?6l\x1b[r\x1b[2J\x1b[Hhello\r\nworld"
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
	notifier, err := notify.NewManager(200, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	srv := New(cfg, mgr, watcher, agg, rules, notifier)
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
	if len(full.Panes) != 1 || full.Panes[0].PaneID != "@gpu1/%9" {
		t.Fatalf("full /ws/events panes = %+v, want [@gpu1/%%9]", full.Panes)
	}

	local := readInitialSnapshot("/ws/events?scope=local&token=" + token)
	if len(local.Panes) != 0 {
		t.Fatalf("local /ws/events?scope=local panes = %+v, want empty", local.Panes)
	}
}

func TestAuthCookieHandlesSpecialCharacters(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const specialToken = "sec;ret\"\\中文"
	srv, agg, ts := newTestServer(t, "hub", specialToken)
	cookieName := srv.sessionCookieName()
	if err := agg.Start(ctx, nil); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}

	loginBody, err := json.Marshal(map[string]string{"token": specialToken})
	if err != nil {
		t.Fatalf("marshal login body: %v", err)
	}
	resp, err := http.Post(ts.URL+"/api/auth/login", "application/json", bytes.NewReader(loginBody))
	if err != nil {
		t.Fatalf("POST /api/auth/login: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("login status = %d, body = %s", resp.StatusCode, string(b))
	}

	var sessionCookie *http.Cookie
	for _, c := range resp.Cookies() {
		if c.Name == cookieName {
			sessionCookie = c
			break
		}
	}
	if sessionCookie == nil {
		t.Fatalf("missing %s cookie in login response", cookieName)
	}
	wantVal := base64.RawURLEncoding.EncodeToString([]byte(specialToken))
	if sessionCookie.Value != wantVal {
		t.Fatalf("cookie value = %q, want %q", sessionCookie.Value, wantVal)
	}

	// Authenticated REST request via cookie only
	panesReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/panes", nil)
	panesReq.AddCookie(sessionCookie)
	panesResp, err := http.DefaultClient.Do(panesReq)
	if err != nil {
		t.Fatalf("GET /api/panes with cookie: %v", err)
	}
	defer panesResp.Body.Close()
	if panesResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(panesResp.Body)
		t.Fatalf("GET /api/panes status = %d, body = %s", panesResp.StatusCode, string(b))
	}

	// Authenticated WebSocket request via cookie only (no ?token= query param)
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws/events"
	wsHeaders := http.Header{"Cookie": []string{sessionCookie.Name + "=" + sessionCookie.Value}}
	conn, wsResp, err := websocket.DefaultDialer.Dial(wsURL, wsHeaders)
	if err != nil {
		status := 0
		if wsResp != nil {
			status = wsResp.StatusCode
		}
		t.Fatalf("dial %s with cookie failed (status=%d): %v", wsURL, status, err)
	}
	defer conn.Close()
	var ev hub.HubEvent
	if err := conn.ReadJSON(&ev); err != nil {
		t.Fatalf("read initial snapshot over cookie-auth WS: %v", err)
	}
	if ev.Type != "snapshot" {
		t.Fatalf("initial event type = %q, want snapshot", ev.Type)
	}

	// Invalid cookie is still rejected
	badReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/panes", nil)
	badReq.AddCookie(&http.Cookie{Name: cookieName, Value: "wrong"})
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatalf("GET /api/panes with bad cookie: %v", err)
	}
	defer badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("bad cookie status = %d, want 401", badResp.StatusCode)
	}
}

func TestListPanesPreservesPerPeerLLMCapability(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const token = "secret-token"
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	workerTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			writeJSON(w, http.StatusOK, map[string]any{"hostname": "worker-llm", "llm_enabled": true})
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
							Pane: tmux.Pane{PaneID: "%5", SessionName: "work", Target: "work:0.0"},
						},
						Node:       "worker-llm",
						LLMEnabled: true,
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
	defer workerTS.Close()

	_, agg, hubTS := newTestServer(t, "hub", token)
	agg.SetLocalLLMEnabled(false)
	if err := agg.Start(ctx, []hub.PeerConfig{{Name: "gpu1", BaseURL: workerTS.URL, Token: token}}); err != nil {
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

	req, _ := http.NewRequest(http.MethodGet, hubTS.URL+"/api/panes", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /api/panes: %v", err)
	}
	defer resp.Body.Close()

	var body struct {
		LLMEnabled bool              `json:"llm_enabled"`
		Peers      []hub.PeerStatus  `json:"peers"`
		Panes      []json.RawMessage `json:"panes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode /api/panes: %v", err)
	}
	if body.LLMEnabled {
		t.Fatalf("hub llm_enabled = true, want false")
	}
	if len(body.Peers) != 1 || !body.Peers[0].LLMEnabled {
		t.Fatalf("peers = %+v, want llm_enabled=true", body.Peers)
	}
	if len(body.Panes) != 1 {
		t.Fatalf("panes len = %d, want 1", len(body.Panes))
	}
	var paneObj map[string]any
	if err := json.Unmarshal(body.Panes[0], &paneObj); err != nil {
		t.Fatalf("unmarshal pane: %v", err)
	}
	if paneObj["pane_id"] != "@gpu1/%5" || paneObj["llm_enabled"] != true {
		t.Fatalf("pane = %v, want @gpu1/%%5 with llm_enabled=true", paneObj)
	}

	// Verify /ws/events snapshot also carries explicit llm_enabled on the pane JSON.
	wsURL := "ws" + strings.TrimPrefix(hubTS.URL, "http") + "/ws/events?token=" + token
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial /ws/events: %v", err)
	}
	defer conn.Close()
	var ev struct {
		Type  string            `json:"type"`
		Panes []json.RawMessage `json:"panes"`
	}
	if err := conn.ReadJSON(&ev); err != nil {
		t.Fatalf("read /ws/events snapshot: %v", err)
	}
	if ev.Type != "snapshot" || len(ev.Panes) != 1 {
		t.Fatalf("unexpected ws snapshot: %+v", ev)
	}
	var wsPane map[string]any
	if err := json.Unmarshal(ev.Panes[0], &wsPane); err != nil {
		t.Fatalf("unmarshal ws pane: %v", err)
	}
	if wsPane["pane_id"] != "@gpu1/%5" || wsPane["llm_enabled"] != true {
		t.Fatalf("ws pane = %v, want @gpu1/%%5 with llm_enabled=true", wsPane)
	}
}

func TestQueryTokenTakesPrecedenceOverCookie(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const token = "instance-b-token"
	srv, agg, ts := newTestServer(t, "node-b", token)
	cookieName := srv.sessionCookieName()
	if err := agg.Start(ctx, nil); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}

	staleCookie := &http.Cookie{Name: cookieName, Value: base64.RawURLEncoding.EncodeToString([]byte("instance-a-token"))}

	// Mismatched cookie + valid query token succeeds for REST.
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/panes?token="+token, nil)
	req.AddCookie(staleCookie)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /api/panes with valid query token and stale cookie: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 200 (body=%s)", resp.StatusCode, string(b))
	}

	// Mismatched cookie + valid query token succeeds for WebSocket upgrade.
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws/events?token=" + token
	wsHeaders := http.Header{"Cookie": []string{staleCookie.Name + "=" + staleCookie.Value}}
	conn, wsResp, err := websocket.DefaultDialer.Dial(wsURL, wsHeaders)
	if err != nil {
		status := 0
		if wsResp != nil {
			status = wsResp.StatusCode
		}
		t.Fatalf("dial %s with valid query token and stale cookie failed (status=%d): %v", wsURL, status, err)
	}
	conn.Close()

	// Mismatched cookie + invalid query token is rejected with 401.
	badReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/panes?token=wrong", nil)
	badReq.AddCookie(staleCookie)
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatalf("GET /api/panes with invalid query token: %v", err)
	}
	defer badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("invalid query token status = %d, want 401", badResp.StatusCode)
	}

	// Valid cookie + invalid query token is also rejected because explicit query credential wins.
	validCookie := &http.Cookie{Name: cookieName, Value: base64.RawURLEncoding.EncodeToString([]byte(token))}
	overrideReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/panes?token=wrong", nil)
	overrideReq.AddCookie(validCookie)
	overrideResp, err := http.DefaultClient.Do(overrideReq)
	if err != nil {
		t.Fatalf("GET /api/panes with valid cookie and invalid query token: %v", err)
	}
	defer overrideResp.Body.Close()
	if overrideResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("override invalid query token status = %d, want 401", overrideResp.StatusCode)
	}
}

func TestSessionCookiesIsolatedAcrossInstances(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srvA, aggA, tsA := newTestServer(t, "node-a", "token-a")
	srvB, aggB, tsB := newTestServer(t, "node-b", "token-b")
	if err := aggA.Start(ctx, nil); err != nil {
		t.Fatalf("aggA.Start: %v", err)
	}
	if err := aggB.Start(ctx, nil); err != nil {
		t.Fatalf("aggB.Start: %v", err)
	}

	if srvA.sessionCookieName() == srvB.sessionCookieName() {
		t.Fatalf("expected distinct session cookie names, both got %q", srvA.sessionCookieName())
	}

	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("cookiejar.New: %v", err)
	}
	client := &http.Client{Jar: jar}

	login := func(baseURL, token string) {
		t.Helper()
		body, _ := json.Marshal(map[string]string{"token": token})
		resp, err := client.Post(baseURL+"/api/auth/login", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("login to %s: %v", baseURL, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("login to %s status = %d, body = %s", baseURL, resp.StatusCode, string(b))
		}
	}

	// Simulate a single browser logging into two instances on the same host (different ports).
	login(tsA.URL, "token-a")
	login(tsB.URL, "token-b")

	assertCookieAuth := func(name, baseURL string) {
		t.Helper()
		resp, err := client.Get(baseURL + "/api/panes")
		if err != nil {
			t.Fatalf("%s GET /api/panes: %v", name, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("%s GET /api/panes status = %d, body = %s", name, resp.StatusCode, string(b))
		}

		u, _ := url.Parse(baseURL)
		var cookiePairs []string
		for _, c := range jar.Cookies(u) {
			cookiePairs = append(cookiePairs, c.Name+"="+c.Value)
		}
		wsURL := "ws" + strings.TrimPrefix(baseURL, "http") + "/ws/events"
		conn, wsResp, err := websocket.DefaultDialer.Dial(wsURL, http.Header{
			"Cookie": []string{strings.Join(cookiePairs, "; ")},
		})
		if err != nil {
			status := 0
			if wsResp != nil {
				status = wsResp.StatusCode
			}
			t.Fatalf("%s dial /ws/events with shared cookie jar failed (status=%d): %v", name, status, err)
		}
		defer conn.Close()
		var ev hub.HubEvent
		if err := conn.ReadJSON(&ev); err != nil {
			t.Fatalf("%s read /ws/events snapshot: %v", name, err)
		}
		if ev.Type != "snapshot" {
			t.Fatalf("%s initial ws event type = %q, want snapshot", name, ev.Type)
		}
	}

	assertCookieAuth("node-a", tsA.URL)
	assertCookieAuth("node-b", tsB.URL)
}

func TestLocalAtSocketNotForwardedAsRemotePeer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const token = "secret-token"
	forwardedCh := make(chan string, 4)
	remotePeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/api/panes/") {
			if r.URL.Path == "/api/health" {
				writeJSON(w, http.StatusOK, map[string]any{"hostname": "work"})
				return
			}
			http.NotFound(w, r)
			return
		}
		forwardedCh <- r.URL.Path
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "via": "remote"})
	}))
	defer remotePeer.Close()
	defer cancel()

	_, agg, hubTS := newTestServer(t, "hub", token)
	if err := agg.Start(ctx, []hub.PeerConfig{{Name: "work", BaseURL: remotePeer.URL, Token: token}}); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}

	// Local tmux socket named "@work" (pane "@work:%0") must NOT be forwarded to peer "work".
	localReq, _ := http.NewRequest(http.MethodGet, hubTS.URL+"/api/panes/"+url.PathEscape("@work:%0")+"/capture", nil)
	localReq.Header.Set("Authorization", "Bearer "+token)
	localResp, err := http.DefaultClient.Do(localReq)
	if err != nil {
		t.Fatalf("GET local @work:%%0 capture: %v", err)
	}
	defer localResp.Body.Close()
	if localResp.StatusCode != http.StatusBadRequest {
		b, _ := io.ReadAll(localResp.Body)
		t.Fatalf("expected local CapturePane error (400), got status=%d body=%s", localResp.StatusCode, string(b))
	}
	select {
	case p := <-forwardedCh:
		t.Fatalf("local pane @work:%%0 was erroneously forwarded to peer path %q", p)
	default:
	}

	// Actual remote pane "@work/@work:%0" (with percent-encoded "/") MUST be forwarded to peer "work".
	remoteReq, _ := http.NewRequest(http.MethodGet, hubTS.URL+"/api/panes/"+url.PathEscape("@work/@work:%0")+"/capture", nil)
	remoteReq.Header.Set("Authorization", "Bearer "+token)
	remoteResp, err := http.DefaultClient.Do(remoteReq)
	if err != nil {
		t.Fatalf("GET remote @work/@work:%%0 capture: %v", err)
	}
	defer remoteResp.Body.Close()
	if remoteResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(remoteResp.Body)
		t.Fatalf("expected forwarded response (200), got status=%d body=%s", remoteResp.StatusCode, string(b))
	}
	select {
	case p := <-forwardedCh:
		if p != "/api/panes/@work:%0/capture" {
			t.Fatalf("forwarded path = %q, want %q", p, "/api/panes/@work:%0/capture")
		}
	default:
		t.Fatalf("expected remote pane @work/@work:%%0 to be forwarded to peer")
	}
}

func TestCORSPreflightAllowsPUTForAlertConfig(t *testing.T) {
	srv, _, ts := newTestServer(t, "hub", "secret-token")
	srv.cfg.CORSOrigin = "https://console.example"

	req, err := http.NewRequest(http.MethodOptions, ts.URL+"/api/alerts/config", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Origin", "https://console.example")
	req.Header.Set("Access-Control-Request-Method", http.MethodPut)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do preflight: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("preflight status = %d, want %d", resp.StatusCode, http.StatusNoContent)
	}
	methods := resp.Header.Get("Access-Control-Allow-Methods")
	if !strings.Contains(methods, http.MethodPut) {
		t.Fatalf("Access-Control-Allow-Methods = %q, want to include PUT", methods)
	}
	if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "https://console.example" {
		t.Fatalf("Access-Control-Allow-Origin = %q, want %q", got, "https://console.example")
	}
}

func TestAlertsInitReturnsAllRetainedAlerts(t *testing.T) {
	const token = "secret-token"
	srv, _, ts := newTestServer(t, "hub", token)
	cfg := notify.DefaultConfig()
	cfg.CooldownSeconds = 0
	cfg.MinNewChars = 1
	if err := srv.notifier.UpdateConfig(cfg); err != nil {
		t.Fatalf("UpdateConfig: %v", err)
	}

	const total = 80
	for i := 0; i < total; i++ {
		if _, ok := srv.notifier.Publish(notify.Alert{
			ID:          fmt.Sprintf("al-%03d", i),
			Kind:        notify.KindAutoHandled,
			PaneID:      "%1",
			SessionName: "agent",
			Body:        "retained alert",
		}); !ok {
			t.Fatalf("expected alert %d to publish", i)
		}
	}

	// Verify /ws/alerts init carries all retained alerts matching unread_count.
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws/alerts?token=" + token
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial /ws/alerts: %v", err)
	}
	defer conn.Close()
	var wsInit notify.StreamEvent
	if err := conn.ReadJSON(&wsInit); err != nil {
		t.Fatalf("read ws init: %v", err)
	}
	if wsInit.Type != "init" || wsInit.UnreadCount != total || len(wsInit.Alerts) != total {
		t.Fatalf("ws init = (type=%q unread=%d len=%d), want (init %d %d)", wsInit.Type, wsInit.UnreadCount, len(wsInit.Alerts), total, total)
	}

	// Verify /api/alerts/stream SSE init carries all retained alerts matching unread_count.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/alerts/stream?token="+token, nil)
	if err != nil {
		t.Fatalf("NewRequest SSE: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /api/alerts/stream: %v", err)
	}
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	var dataLine string
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read SSE init: %v", err)
		}
		if strings.HasPrefix(line, "data: ") {
			dataLine = strings.TrimSpace(strings.TrimPrefix(line, "data: "))
			break
		}
	}
	var sseInit notify.StreamEvent
	if err := json.Unmarshal([]byte(dataLine), &sseInit); err != nil {
		t.Fatalf("unmarshal SSE init: %v", err)
	}
	if sseInit.Type != "init" || sseInit.UnreadCount != total || len(sseInit.Alerts) != total {
		t.Fatalf("sse init = (type=%q unread=%d len=%d), want (init %d %d)", sseInit.Type, sseInit.UnreadCount, len(sseInit.Alerts), total, total)
	}
}

func TestNodesAPIIncludesLocalAndPeerMetrics(t *testing.T) {
	const token = "nodes-metrics-token"

	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/panes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"hostname": "gpu1-host",
				"panes": []map[string]any{
					{"pane_id": "%1", "session_name": "train", "window_index": 0, "pane_index": 0, "status": "running"},
					{"pane_id": "%2", "session_name": "train", "window_index": 0, "pane_index": 1, "status": "needs_attention"},
					{"pane_id": "%3", "session_name": "eval", "window_index": 0, "pane_index": 0, "status": "idle"},
				},
			})
		case "/api/metrics":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"cpu_percent":          42.5,
				"cpu_cores":            16,
				"mem_total_bytes":      68719476736,
				"mem_used_bytes":       34359738368,
				"mem_percent":          50.0,
				"disk_total_bytes":     1000000000000,
				"disk_used_bytes":      250000000000,
				"disk_percent":         25.0,
				"net_rx_bytes_per_sec": 102400,
				"net_tx_bytes_per_sec": 51200,
				"os":                   "linux",
				"arch":                 "amd64",
			})
		case "/ws/events":
			up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
			conn, err := up.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.WriteJSON(map[string]any{
				"type": "snapshot",
				"panes": []map[string]any{
					{"pane_id": "%1", "session_name": "train", "window_index": 0, "pane_index": 0, "status": "running"},
					{"pane_id": "%2", "session_name": "train", "window_index": 0, "pane_index": 1, "status": "needs_attention"},
					{"pane_id": "%3", "session_name": "eval", "window_index": 0, "pane_index": 0, "status": "idle"},
				},
			})
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer peerSrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := &config.Config{Token: token, NodeName: "hub-main"}
	agg := hub.NewAggregator("hub-main", nil, "", nil)
	if err := agg.Start(ctx, []hub.PeerConfig{{Name: "gpu1", BaseURL: peerSrv.URL, Token: token}}); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}

	// Wait until peer connects and syncs panes
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		peers := agg.ListPeers()
		if len(peers) == 1 && peers[0].Connected && peers[0].PaneCount == 3 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	notifier, _ := notify.NewManager(50, "")
	srv := New(cfg, nil, nil, agg, nil, notifier)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/nodes", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /api/nodes: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/nodes status = %d", resp.StatusCode)
	}
	var body struct {
		Hub   string         `json:"hub"`
		Nodes []hub.NodeInfo `json:"nodes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode /api/nodes: %v", err)
	}
	if body.Hub != "hub-main" || len(body.Nodes) != 2 {
		t.Fatalf("unexpected /api/nodes body: hub=%q len=%d", body.Hub, len(body.Nodes))
	}
	if body.Nodes[0].Role != "hub" || body.Nodes[0].Metrics == nil || body.Nodes[0].Metrics.CPUCores <= 0 {
		t.Fatalf("unexpected local hub node: %+v", body.Nodes[0])
	}
	peer := body.Nodes[1]
	if peer.Name != "gpu1" || peer.Role != "peer" || !peer.Connected {
		t.Fatalf("unexpected peer node: %+v", peer)
	}
	if peer.SessionCount != 2 || peer.PaneCount != 3 || peer.AttentionCount != 1 {
		t.Fatalf("peer counts = (sessions=%d panes=%d att=%d), want (2 3 1)", peer.SessionCount, peer.PaneCount, peer.AttentionCount)
	}
	if peer.Metrics == nil || peer.Metrics.CPUPercent != 42.5 || peer.Metrics.MemPercent != 50.0 || peer.Metrics.DiskPercent != 25.0 {
		t.Fatalf("unexpected peer metrics: %+v", peer.Metrics)
	}
}

func TestNodesAPISessionDetailsPreservesSockets(t *testing.T) {
	const token = "nodes-sockets-token"

	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/metrics":
			_ = json.NewEncoder(w).Encode(map[string]any{"cpu_cores": 4, "os": "linux", "arch": "amd64"})
		case "/ws/events":
			up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
			conn, err := up.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.WriteJSON(map[string]any{
				"type": "snapshot",
				"panes": []map[string]any{
					{"pane_id": "@work:%1", "socket_name": "work", "session_name": "dev", "window_index": 0, "pane_index": 0, "status": "running"},
					{"pane_id": "%2", "socket_name": "default", "session_name": "dev", "window_index": 0, "pane_index": 0, "status": "idle"},
					{"pane_id": "%3", "socket_name": "default", "session_name": "dev", "window_index": 0, "pane_index": 1, "status": "running"},
				},
			})
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer peerSrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := &config.Config{Token: token, NodeName: "hub-main"}
	agg := hub.NewAggregator("hub-main", nil, "", nil)
	if err := agg.Start(ctx, []hub.PeerConfig{{Name: "gpu1", BaseURL: peerSrv.URL, Token: token}}); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		peers := agg.ListPeers()
		if len(peers) == 1 && peers[0].Connected && peers[0].PaneCount == 3 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	notifier, _ := notify.NewManager(50, "")
	srv := New(cfg, nil, nil, agg, nil, notifier)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/nodes", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /api/nodes: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/nodes status = %d", resp.StatusCode)
	}
	var body struct {
		Nodes []hub.NodeInfo `json:"nodes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode /api/nodes: %v", err)
	}
	if len(body.Nodes) != 2 {
		t.Fatalf("len(nodes) = %d, want 2", len(body.Nodes))
	}
	peer := body.Nodes[1]
	if peer.SessionCount != 2 || peer.PaneCount != 3 {
		t.Fatalf("peer counts = (sessions=%d panes=%d), want (2 3)", peer.SessionCount, peer.PaneCount)
	}
	if len(peer.Sessions) != 2 || peer.Sessions[0] != "dev" || peer.Sessions[1] != "dev" {
		t.Fatalf("peer.Sessions = %v, want [dev dev]", peer.Sessions)
	}
	wantDetails := []hub.NodeSession{
		{Name: "dev", Socket: "default"},
		{Name: "dev", Socket: "work"},
	}
	if len(peer.SessionDetails) != len(wantDetails) || peer.SessionDetails[0] != wantDetails[0] || peer.SessionDetails[1] != wantDetails[1] {
		t.Fatalf("peer.SessionDetails = %+v, want %+v", peer.SessionDetails, wantDetails)
	}
}

func TestWSAppLevelPingPong(t *testing.T) {
	cfg := &config.Config{Token: "secret-token", NodeName: "hub-main"}
	rules, _ := detector.NewRuleStore("")
	notifier, err := notify.NewManager(50, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	agg := hub.NewAggregator("hub-main", nil, "", nil)
	srv := New(cfg, nil, nil, agg, rules, notifier)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	for _, path := range []string{"/ws/events", "/ws/alerts"} {
		t.Run(path, func(t *testing.T) {
			wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + path + "?token=" + cfg.Token
			conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
			if err != nil {
				t.Fatalf("dial %s: %v", path, err)
			}
			defer conn.Close()

			// Read initial snapshot/init frame
			_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			if _, _, err := conn.ReadMessage(); err != nil {
				t.Fatalf("read initial frame on %s: %v", path, err)
			}

			// Send application-level ping and expect matching pong
			const wantTS int64 = 1700000123456
			if err := conn.WriteJSON(map[string]any{"type": "ping", "ts": wantTS}); err != nil {
				t.Fatalf("write ping on %s: %v", path, err)
			}
			_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			var pong wsPongMsg
			if err := conn.ReadJSON(&pong); err != nil {
				t.Fatalf("read pong on %s: %v", path, err)
			}
			if pong.Type != "pong" || pong.TS != wantTS {
				t.Fatalf("%s pong = %+v, want {Type:pong TS:%d}", path, pong, wantTS)
			}
		})
	}
}

func TestStandbyHubServerActivationAndForwardedIsolation(t *testing.T) {
	cfg := &config.Config{Token: "secret-token", NodeName: "standby-node"}
	rules, _ := detector.NewRuleStore("")
	notifier, err := notify.NewManager(50, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	agg := hub.NewAggregator("standby-node", nil, "", nil)
	agg.SetResourceMonitorConfig(hub.ResourceMonitorConfig{CheckInterval: 0})
	agg.SetStandbyMode(true, 150*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := agg.Start(ctx, nil); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}

	srv := New(cfg, nil, nil, agg, rules, notifier)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. /api/health, /api/metrics, /ws/events?scope=local, and X-RTD-Forwarded requests must NOT wake standby Hub
	resp, err := http.Get(ts.URL + "/api/health")
	if err != nil {
		t.Fatalf("GET /api/health: %v", err)
	}
	var health struct {
		HubMode string `json:"hub_mode"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&health)
	resp.Body.Close()
	if health.HubMode != "standby" || agg.HubMode() != "standby" {
		t.Fatalf("health woke standby hub: health=%q agg=%q", health.HubMode, agg.HubMode())
	}

	fwdReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/panes", nil)
	fwdReq.Header.Set("Authorization", "Bearer "+cfg.Token)
	fwdReq.Header.Set("X-RTD-Forwarded", "1")
	fwdResp, err := http.DefaultClient.Do(fwdReq)
	if err != nil {
		t.Fatalf("forwarded GET /api/panes: %v", err)
	}
	fwdResp.Body.Close()
	if agg.HubMode() != "standby" {
		t.Fatalf("forwarded request should not wake standby hub, got %q", agg.HubMode())
	}

	localWSURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws/events?scope=local&token=" + cfg.Token
	localConn, _, err := websocket.DefaultDialer.Dial(localWSURL, nil)
	if err != nil {
		t.Fatalf("dial local /ws/events: %v", err)
	}
	localConn.Close()
	if agg.HubMode() != "standby" {
		t.Fatalf("scope=local WS should not wake standby hub, got %q", agg.HubMode())
	}

	// 2. User request to /api/panes wakes standby Hub immediately
	userReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/panes", nil)
	userReq.Header.Set("Authorization", "Bearer "+cfg.Token)
	userResp, err := http.DefaultClient.Do(userReq)
	if err != nil {
		t.Fatalf("user GET /api/panes: %v", err)
	}
	var panesBody struct {
		HubMode string `json:"hub_mode"`
	}
	_ = json.NewDecoder(userResp.Body).Decode(&panesBody)
	userResp.Body.Close()
	if panesBody.HubMode != "active" || agg.HubMode() != "active" {
		t.Fatalf("expected active after user request, got body=%q agg=%q", panesBody.HubMode, agg.HubMode())
	}

	// 3. Returns to standby after idle timeout
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if agg.HubMode() == "standby" {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("expected hub to return to standby after idle, still %q", agg.HubMode())
}


func TestStandbyHubEnsureActiveAndSyncRemotePeer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const token = "secret-token"

	// Create a mock peer server that serves /api/health and /ws/events with a snapshot
	mockPeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/health" {
			writeJSON(w, http.StatusOK, map[string]any{
				"hostname":    "remote-peer-1",
				"instance_id": "inst_peer_1",
				"llm_enabled": true,
			})
			return
		}
		if r.URL.Path == "/ws/events" {
			upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()

			// Send initial snapshot with panes
			snap := hub.HubEvent{
				Type:      "snapshot",
				Timestamp: time.Now(),
				Panes: []hub.AggregatedPane{
					{
						Node: "remote-peer-1",
						PaneState: detector.PaneState{
							Pane: tmux.Pane{
								PaneID:      "%1",
								Target:      "remote-peer-1/%1",
								SessionName: "dev",
								Title:       "bash",
							},
							Status: detector.StatusRunning,
						},
					},
				},
			}
			_ = conn.WriteJSON(snap)

			// Keep connection open until closed
			for {
				_, _, err := conn.ReadMessage()
				if err != nil {
					return
				}
			}
		}
		http.NotFound(w, r)
	}))
	defer mockPeer.Close()

	cfg := &config.Config{Token: token, NodeName: "hub-node"}
	rules, _ := detector.NewRuleStore("")
	notifier, err := notify.NewManager(50, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	agg := hub.NewAggregator("hub-node", nil, "", nil)
	agg.SetResourceMonitorConfig(hub.ResourceMonitorConfig{CheckInterval: 0})
	agg.SetStandbyMode(true, 10*time.Second)

	if err := agg.Start(ctx, []hub.PeerConfig{{Name: "worker-1", BaseURL: mockPeer.URL, Token: token}}); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}

	srv := New(cfg, nil, nil, agg, rules, notifier)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Initially hub is in standby and has no connected remote panes
	if agg.HubMode() != "standby" {
		t.Fatalf("expected standby mode, got %q", agg.HubMode())
	}

	// Make REST GET /api/panes request which wakes hub via EnsureActiveAndSync and waits for remote peer initial snapshot
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/panes", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /api/panes: %v", err)
	}
	defer resp.Body.Close()

	var body struct {
		HubMode string                `json:"hub_mode"`
		Peers   []hub.PeerStatus      `json:"peers"`
		Panes   []hub.AggregatedPane  `json:"panes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if body.HubMode != "active" {
		t.Fatalf("expected hub_mode active, got %q", body.HubMode)
	}
	if len(body.Peers) != 1 || !body.Peers[0].Connected {
		t.Fatalf("expected 1 connected peer, got %+v", body.Peers)
	}
	if len(body.Panes) != 1 {
		t.Fatalf("expected remote peer pane in very first response, got %d panes (%+v)", len(body.Panes), body.Panes)
	}
	pane := body.Panes[0]
	if pane.Node != "worker-1" || pane.PaneID != "@worker-1/%1" {
		t.Fatalf("unexpected pane: %+v", pane)
	}
}

func TestRenameSessionForward(t *testing.T) {
	const token = "secret-token"
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/sessions/rename" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		var body map[string]string
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body) != 3 || body["socket"] != "work" || body["old_name"] != "dev" || body["name"] != "新会话" {
			t.Errorf("forwarded body = %v, %v", body, err)
		}
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	}))
	defer peer.Close()
	_, agg, ts := newTestServer(t, "hub", token)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := agg.Start(ctx, []hub.PeerConfig{{Name: "alias", BaseURL: peer.URL, Token: token}}); err != nil {
		t.Fatal(err)
	}
	const payload = `{"node":"alias","socket":"work","old_name":"dev","name":"新会话"}`
	for _, tc := range []struct {
		auth, body string
		want       int
	}{{"", payload, 401}, {token, "{", 400}, {token, payload, 200}} {
		req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/sessions/rename", strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		if tc.auth != "" {
			req.Header.Set("Authorization", "Bearer "+tc.auth)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("status %d, want %d", resp.StatusCode, tc.want)
		}
	}
}
