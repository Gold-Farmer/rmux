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
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/config"
	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/hub"
	"github.com/Gold-Farmer/rmux/internal/notify"
	"github.com/Gold-Farmer/rmux/internal/store"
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

func TestPinsAPISyncsOverWSAlerts(t *testing.T) {
	const token = "pin-sync-token"
	notifier, err := notify.NewManagerWithPins(50, "", "")
	if err != nil {
		t.Fatalf("NewManagerWithPins: %v", err)
	}
	cfg := &config.Config{Token: token, NodeName: "hub-main"}
	agg := hub.NewAggregator("hub-main", nil, "", nil)
	srv := New(cfg, nil, nil, agg, nil, notifier)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Connect WS client to observe live pin sync
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws/alerts?token=" + token
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial /ws/alerts: %v", err)
	}
	defer conn.Close()
	_, rawInit, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read ws init: %v", err)
	}
	if !strings.Contains(string(rawInit), `"pins":[]`) {
		t.Fatalf("ws init json = %s, want explicit empty \"pins\":[]", string(rawInit))
	}
	var initEv notify.StreamEvent
	if err := json.Unmarshal(rawInit, &initEv); err != nil {
		t.Fatalf("unmarshal ws init: %v", err)
	}
	if len(initEv.Pins) != 0 {
		t.Fatalf("expected 0 initial pins, got %+v", initEv.Pins)
	}

	// Verify SSE /api/alerts/stream init also emits explicit empty "pins":[]
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sseReq, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/alerts/stream?token="+token, nil)
	if err != nil {
		t.Fatalf("NewRequest SSE: %v", err)
	}
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("GET /api/alerts/stream: %v", err)
	}
	defer sseResp.Body.Close()
	reader := bufio.NewReader(sseResp.Body)
	var sseInitData string
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read SSE init: %v", err)
		}
		if strings.HasPrefix(line, "data: ") {
			sseInitData = strings.TrimSpace(strings.TrimPrefix(line, "data: "))
			break
		}
	}
	if !strings.Contains(sseInitData, `"pins":[]`) {
		t.Fatalf("sse init json = %s, want explicit empty \"pins\":[]", sseInitData)
	}

	// POST /api/pins (empty node defaults to Hub hostname)
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/pins", strings.NewReader(`{"session":"agent-1"}`))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/pins status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	var pinEv notify.StreamEvent
	if err := conn.ReadJSON(&pinEv); err != nil {
		t.Fatalf("read ws pin event: %v", err)
	}
	if pinEv.Type != "pins" || len(pinEv.Pins) != 1 || pinEv.Pins[0].Node != "hub-main" || pinEv.Pins[0].Session != "agent-1" {
		t.Fatalf("unexpected ws pin event: %+v", pinEv)
	}

	// DELETE /api/pins via query params
	delReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/api/pins?session=agent-1", nil)
	delReq.Header.Set("Authorization", "Bearer "+token)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil || delResp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /api/pins status=%v err=%v", delResp, err)
	}
	_ = delResp.Body.Close()

	_, rawUnpin, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read ws unpin event: %v", err)
	}
	if !strings.Contains(string(rawUnpin), `"pins":[]`) {
		t.Fatalf("ws unpin json = %s, want explicit empty \"pins\":[]", string(rawUnpin))
	}
	var unpinEv notify.StreamEvent
	if err := json.Unmarshal(rawUnpin, &unpinEv); err != nil {
		t.Fatalf("unmarshal ws unpin event: %v", err)
	}
	if unpinEv.Type != "pins" || len(unpinEv.Pins) != 0 {
		t.Fatalf("unexpected ws unpin event: %+v", unpinEv)
	}

	// Non-pin events (e.g. alert) must omit "pins".
	if _, ok := notifier.Publish(notify.Alert{
		Kind:        notify.KindNeedsAttention,
		PaneID:      "%1",
		SessionName: "agent-1",
		Body:        "confirm",
	}); !ok {
		t.Fatalf("expected alert to publish")
	}
	_, rawAlert, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read ws alert event: %v", err)
	}
	if strings.Contains(string(rawAlert), `"pins"`) {
		t.Fatalf("ws alert json = %s, must omit \"pins\"", string(rawAlert))
	}

	// Whitespace-padded session names must survive /api/pins round-trip unchanged.
	wsReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/pins", strings.NewReader(`{"session":" spaced "}`))
	wsReq.Header.Set("Authorization", "Bearer "+token)
	wsReq.Header.Set("Content-Type", "application/json")
	wsResp, err := http.DefaultClient.Do(wsReq)
	if err != nil || wsResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/pins spaced status=%v err=%v", wsResp, err)
	}
	var spacedPinResp struct {
		Pins []notify.PinnedSession `json:"pins"`
	}
	if err := json.NewDecoder(wsResp.Body).Decode(&spacedPinResp); err != nil {
		_ = wsResp.Body.Close()
		t.Fatalf("decode spaced pin response: %v", err)
	}
	_ = wsResp.Body.Close()
	if len(spacedPinResp.Pins) != 1 || spacedPinResp.Pins[0].Session != " spaced " {
		t.Fatalf("spaced pin response = %+v, want session %q", spacedPinResp.Pins, " spaced ")
	}
	unpinSpacedReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/api/pins?session="+url.QueryEscape(" spaced "), nil)
	unpinSpacedReq.Header.Set("Authorization", "Bearer "+token)
	unpinSpacedResp, err := http.DefaultClient.Do(unpinSpacedReq)
	if err != nil || unpinSpacedResp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /api/pins spaced status=%v err=%v", unpinSpacedResp, err)
	}
	var spacedUnpinResp struct {
		Pins []notify.PinnedSession `json:"pins"`
	}
	if err := json.NewDecoder(unpinSpacedResp.Body).Decode(&spacedUnpinResp); err != nil {
		_ = unpinSpacedResp.Body.Close()
		t.Fatalf("decode spaced unpin response: %v", err)
	}
	_ = unpinSpacedResp.Body.Close()
	if len(spacedUnpinResp.Pins) != 0 {
		t.Fatalf("spaced unpin response = %+v, want empty", spacedUnpinResp.Pins)
	}

	// Whitespace-padded socket names must survive /api/pins round-trip unchanged.
	sockReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/pins", strings.NewReader(`{"socket":" work ","session":"agent"}`))
	sockReq.Header.Set("Authorization", "Bearer "+token)
	sockReq.Header.Set("Content-Type", "application/json")
	sockResp, err := http.DefaultClient.Do(sockReq)
	if err != nil || sockResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/pins spaced socket status=%v err=%v", sockResp, err)
	}
	var spacedSockResp struct {
		Pins []notify.PinnedSession `json:"pins"`
	}
	if err := json.NewDecoder(sockResp.Body).Decode(&spacedSockResp); err != nil {
		_ = sockResp.Body.Close()
		t.Fatalf("decode spaced socket pin response: %v", err)
	}
	_ = sockResp.Body.Close()
	if len(spacedSockResp.Pins) != 1 || spacedSockResp.Pins[0].Socket != " work " || spacedSockResp.Pins[0].Session != "agent" {
		t.Fatalf("spaced socket pin response = %+v, want socket %q session %q", spacedSockResp.Pins, " work ", "agent")
	}
	unpinSockReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/api/pins?socket="+url.QueryEscape(" work ")+"&session=agent", nil)
	unpinSockReq.Header.Set("Authorization", "Bearer "+token)
	unpinSockResp, err := http.DefaultClient.Do(unpinSockReq)
	if err != nil || unpinSockResp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /api/pins spaced socket status=%v err=%v", unpinSockResp, err)
	}
	var spacedSockUnpinResp struct {
		Pins []notify.PinnedSession `json:"pins"`
	}
	if err := json.NewDecoder(unpinSockResp.Body).Decode(&spacedSockUnpinResp); err != nil {
		_ = unpinSockResp.Body.Close()
		t.Fatalf("decode spaced socket unpin response: %v", err)
	}
	_ = unpinSockResp.Body.Close()
	if len(spacedSockUnpinResp.Pins) != 0 {
		t.Fatalf("spaced socket unpin response = %+v, want empty", spacedSockUnpinResp.Pins)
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

func TestClusterStateReplicationAndRecovery(t *testing.T) {
	const token = "cluster-sync-token"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Start a Peer node with its own SQLite DB (starts empty at v0)
	peerDB, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("Open peerDB: %v", err)
	}
	defer peerDB.Close()
	peerRules, _ := detector.NewRuleStore("")
	peerNotify, _ := notify.NewManager(50, "")
	peerAgg := hub.NewAggregator("peer-1", nil, "", nil)
	pGet, pApply := hub.WireClusterStore(peerDB, "peer-1", peerAgg, peerRules, peerNotify)
	peerSrv := New(&config.Config{Token: token, NodeName: "peer-1"}, nil, nil, peerAgg, peerRules, peerNotify)
	peerSrv.SetClusterStateHandlers(pGet, pApply)
	peerTS := httptest.NewServer(peerSrv.Handler())
	defer peerTS.Close()

	// 2. Start Hub #1 with its own SQLite DB connected to peer-1
	hub1DB, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("Open hub1DB: %v", err)
	}
	defer hub1DB.Close()
	hub1Rules, _ := detector.NewRuleStore("")
	hub1Notify, _ := notify.NewManager(50, "")
	hub1Agg := hub.NewAggregator("hub-1", nil, "", nil)
	h1Get, h1Apply := hub.WireClusterStore(hub1DB, "hub-1", hub1Agg, hub1Rules, hub1Notify)
	if err := hub1Agg.Start(ctx, []hub.PeerConfig{{Name: "peer-1", BaseURL: peerTS.URL, Token: token}}); err != nil {
		t.Fatalf("hub1Agg.Start: %v", err)
	}
	hub1Srv := New(&config.Config{Token: token, NodeName: "hub-1"}, nil, nil, hub1Agg, hub1Rules, hub1Notify)
	hub1Srv.SetClusterStateHandlers(h1Get, h1Apply)

	// Wait for hub-1 to connect to peer-1
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		peers := hub1Agg.ListPeers()
		if len(peers) == 1 && peers[0].Connected {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Mutate state on Hub #1 (pin a session + add a rule) -> should replicate to peer-1's SQLite DB
	if _, err := hub1Notify.PinSession(notify.PinnedSession{Node: "peer-1", Session: "critical-job"}); err != nil {
		t.Fatalf("PinSession: %v", err)
	}
	if err := hub1Rules.Upsert(detector.ActionRule{ID: "r1", Name: "ignore-logs", Enabled: true, Action: "ignore", Pattern: "DEBUG"}); err != nil {
		t.Fatalf("Upsert rule: %v", err)
	}

	// Wait for peer-1 to receive replicated state
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap, _ := peerDB.LoadSnapshot()
		if snap.Version >= 2 && len(peerNotify.ListPins()) == 1 && len(peerRules.List()) == 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	peerSnap, _ := peerDB.LoadSnapshot()
	if peerSnap.Version < 2 || len(peerNotify.ListPins()) != 1 || len(peerRules.List()) != 1 {
		t.Fatalf("peer-1 did not receive replicated state: ver=%d pins=%d rules=%d",
			peerSnap.Version, len(peerNotify.ListPins()), len(peerRules.List()))
	}

	// 3. Simulate wiped Hub: start brand-new Hub #2 with an EMPTY SQLite DB (v0) connecting to peer-1.
	// Hub #2 must automatically recover pins & rules from peer-1!
	hub2DB, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("Open hub2DB: %v", err)
	}
	defer hub2DB.Close()
	hub2Rules, _ := detector.NewRuleStore("")
	hub2Notify, _ := notify.NewManager(50, "")
	hub2Agg := hub.NewAggregator("hub-2", nil, "", nil)
	hub.WireClusterStore(hub2DB, "hub-2", hub2Agg, hub2Rules, hub2Notify)
	if err := hub2Agg.Start(ctx, []hub.PeerConfig{{Name: "peer-1", BaseURL: peerTS.URL, Token: token}}); err != nil {
		t.Fatalf("hub2Agg.Start: %v", err)
	}

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap, _ := hub2DB.LoadSnapshot()
		if snap.Version == peerSnap.Version && len(hub2Notify.ListPins()) == 1 && len(hub2Rules.List()) == 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	h2Snap, _ := hub2DB.LoadSnapshot()
	if h2Snap.Version != peerSnap.Version {
		t.Fatalf("hub-2 version = %d, want recovered %d", h2Snap.Version, peerSnap.Version)
	}
	if pins := hub2Notify.ListPins(); len(pins) != 1 || pins[0].Session != "critical-job" {
		t.Fatalf("hub-2 recovered pins = %+v, want critical-job", pins)
	}
	if rules := hub2Rules.List(); len(rules) != 1 || rules[0].ID != "r1" {
		t.Fatalf("hub-2 recovered rules = %+v, want r1", rules)
	}
}

func TestHubRestartRestoresAllStateFromSQLite(t *testing.T) {
	const token = "restart-token"
	dbPath := filepath.Join(t.TempDir(), "hub", "rtd.db")

	// Phase 1: start Hub, mutate all 5 state sections through REST API / notifier, then shut down.
	st1, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("Open st1: %v", err)
	}
	rules1, _ := detector.NewRuleStore("")
	notify1, _ := notify.NewManager(50, "")
	agg1 := hub.NewAggregator("hub-main", nil, "", nil)
	g1, a1 := hub.WireClusterStore(st1, "hub-main", agg1, rules1, notify1)
	srv1 := New(&config.Config{Token: token, NodeName: "hub-main"}, nil, nil, agg1, rules1, notify1)
	srv1.SetClusterStateHandlers(g1, a1)
	ts1 := httptest.NewServer(srv1.Handler())

	doJSON := func(baseURL, method, path, body string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(method, baseURL+path, strings.NewReader(body))
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, path, err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		return resp
	}

	// 1) Update notify config
	resp := doJSON(ts1.URL, http.MethodPut, "/api/alerts/config", `{"notify_on_new_text":false,"notify_on_attention":true,"notify_on_error":true,"notify_on_auto_handle":false,"cooldown_seconds":42,"min_new_chars":5}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT /api/alerts/config status=%d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	// 2) Pin 2 sessions (local + remote peer)
	for _, body := range []string{`{"session":"backend"}`, `{"node":"gpu1","socket":"work","session":"train"}`} {
		r := doJSON(ts1.URL, http.MethodPost, "/api/pins", body)
		if r.StatusCode != http.StatusOK {
			t.Fatalf("POST /api/pins status=%d", r.StatusCode)
		}
		_ = r.Body.Close()
	}

	// 3) Add a custom rule
	r := doJSON(ts1.URL, http.MethodPost, "/api/rules", `{"id":"rule-1","name":"mute-noise","enabled":true,"action":"ignore","pattern":"heartbeat"}`)
	if r.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/rules status=%d", r.StatusCode)
	}
	_ = r.Body.Close()

	// 4) Publish 2 alerts and ack one of them
	al1, ok := notify1.Publish(notify.Alert{Kind: notify.KindNeedsAttention, Node: "hub-main", PaneID: "%1", SessionName: "backend", Body: "Approve?"})
	if !ok {
		t.Fatalf("publish al1 failed")
	}
	al2, ok := notify1.Publish(notify.Alert{Kind: notify.KindError, Node: "gpu1", PaneID: "@gpu1/%2", SessionName: "train", Body: "OOM"})
	if !ok {
		t.Fatalf("publish al2 failed")
	}
	r = doJSON(ts1.URL, http.MethodPost, "/api/alerts/"+al1.ID+"/ack", "")
	if r.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/alerts/%s/ack status=%d", al1.ID, r.StatusCode)
	}
	_ = r.Body.Close()

	snapBeforeShutdown, err := st1.LoadSnapshot()
	if err != nil || snapBeforeShutdown.Version < 6 {
		t.Fatalf("unexpected pre-shutdown snapshot: v=%d err=%v", snapBeforeShutdown.Version, err)
	}

	ts1.Close()
	_ = st1.Close()

	// Phase 2: restart brand-new Hub against the same rtd.db and verify full restoration.
	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("Reopen st2: %v", err)
	}
	defer st2.Close()
	rules2, _ := detector.NewRuleStore("")
	notify2, _ := notify.NewManager(50, "")
	agg2 := hub.NewAggregator("hub-main", nil, "", nil)
	g2, a2 := hub.WireClusterStore(st2, "hub-main", agg2, rules2, notify2)
	srv2 := New(&config.Config{Token: token, NodeName: "hub-main"}, nil, nil, agg2, rules2, notify2)
	srv2.SetClusterStateHandlers(g2, a2)
	ts2 := httptest.NewServer(srv2.Handler())
	defer ts2.Close()

	// Verify /api/cluster/state version preserved
	r = doJSON(ts2.URL, http.MethodGet, "/api/cluster/state", "")
	var restoredSnap store.ClusterSnapshot
	if err := json.NewDecoder(r.Body).Decode(&restoredSnap); err != nil {
		t.Fatalf("decode /api/cluster/state: %v", err)
	}
	_ = r.Body.Close()
	if restoredSnap.Version != snapBeforeShutdown.Version {
		t.Fatalf("restored version = %d, want %d", restoredSnap.Version, snapBeforeShutdown.Version)
	}

	// Verify notify_config
	gotCfg := notify2.GetConfig()
	if gotCfg.NotifyOnNewText != false || gotCfg.CooldownSeconds != 42 || gotCfg.MinNewChars != 5 {
		t.Fatalf("restored notify config = %+v, want NotifyOnNewText=false Cooldown=42 MinNewChars=5", gotCfg)
	}

	// Verify pins
	gotPins := notify2.ListPins()
	if len(gotPins) != 2 {
		t.Fatalf("restored pins = %+v, want 2", gotPins)
	}

	// Verify rules
	gotRules := rules2.List()
	if len(gotRules) != 1 || gotRules[0].ID != "rule-1" {
		t.Fatalf("restored rules = %+v, want rule-1", gotRules)
	}

	// Verify alerts + acked status + unread count
	gotAlerts, unread := notify2.List(false, 50)
	if len(gotAlerts) != 2 || unread != 1 {
		t.Fatalf("restored alerts = (len=%d unread=%d), want (2, 1)", len(gotAlerts), unread)
	}
	ackedByID := map[string]bool{}
	for _, a := range gotAlerts {
		ackedByID[a.ID] = a.Acked
	}
	if !ackedByID[al1.ID] || ackedByID[al2.ID] {
		t.Fatalf("restored ack states = %+v, want %s=true %s=false", ackedByID, al1.ID, al2.ID)
	}

	// Verify stale POST /api/cluster/state is rejected
	staleBody := `{"version":1,"origin_node":"old-node","pins":[]}`
	r = doJSON(ts2.URL, http.MethodPost, "/api/cluster/state", staleBody)
	var staleResp struct {
		OK      bool   `json:"ok"`
		Applied bool   `json:"applied"`
		Version uint64 `json:"version"`
	}
	if err := json.NewDecoder(r.Body).Decode(&staleResp); err != nil {
		t.Fatalf("decode stale POST: %v", err)
	}
	_ = r.Body.Close()
	if staleResp.Applied || staleResp.Version != snapBeforeShutdown.Version {
		t.Fatalf("stale POST should be rejected: %+v", staleResp)
	}
	if len(notify2.ListPins()) != 2 {
		t.Fatalf("stale POST must not alter pins, got %+v", notify2.ListPins())
	}
}

func TestClusterMultiPeerCatchUpAndHubFailover(t *testing.T) {
	const token = "failover-token"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Peer A (on-disk DB) and Peer B (on-disk DB, will lag behind then catch up)
	peerADBPath := filepath.Join(t.TempDir(), "peer-a.db")
	peerBDBPath := filepath.Join(t.TempDir(), "peer-b.db")

	startPeer := func(name, dbPath string) (*store.Store, *notify.Manager, *detector.RuleStore, *httptest.Server) {
		st, err := store.Open(dbPath)
		if err != nil {
			t.Fatalf("Open %s: %v", name, err)
		}
		rs, _ := detector.NewRuleStore("")
		nm, _ := notify.NewManager(50, "")
		ag := hub.NewAggregator(name, nil, "", nil)
		g, a := hub.WireClusterStore(st, name, ag, rs, nm)
		sv := New(&config.Config{Token: token, NodeName: name}, nil, nil, ag, rs, nm)
		sv.SetClusterStateHandlers(g, a)
		ts := httptest.NewServer(sv.Handler())
		return st, nm, rs, ts
	}

	pADB, pANotify, _, pATS := startPeer("peer-a", peerADBPath)
	defer pADB.Close()
	defer pATS.Close()

	pBDB, pBNotify, _, pBTS := startPeer("peer-b", peerBDBPath)
	defer pBDB.Close()
	defer pBTS.Close()

	// Hub 1 connects to Peer A & Peer B and writes initial state (v1, v2)
	hub1DB, err := store.Open(filepath.Join(t.TempDir(), "hub1.db"))
	if err != nil {
		t.Fatalf("Open hub1: %v", err)
	}
	defer hub1DB.Close()
	hub1Rules, _ := detector.NewRuleStore("")
	hub1Notify, _ := notify.NewManager(50, "")
	hub1Agg := hub.NewAggregator("hub-1", nil, "", nil)
	hub.WireClusterStore(hub1DB, "hub-1", hub1Agg, hub1Rules, hub1Notify)
	if err := hub1Agg.Start(ctx, []hub.PeerConfig{
		{Name: "peer-a", BaseURL: pATS.URL, Token: token},
		{Name: "peer-b", BaseURL: pBTS.URL, Token: token},
	}); err != nil {
		t.Fatalf("hub1 Start: %v", err)
	}

	waitPeersConnected := func(ag *hub.Aggregator, want int) {
		t.Helper()
		dl := time.Now().Add(3 * time.Second)
		for time.Now().Before(dl) {
			n := 0
			for _, p := range ag.ListPeers() {
				if p.Connected {
					n++
				}
			}
			if n >= want {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %d peers connected", want)
	}
	waitPeersConnected(hub1Agg, 2)

	if _, err := hub1Notify.PinSession(notify.PinnedSession{Node: "peer-a", Session: "s1"}); err != nil {
		t.Fatalf("Pin s1: %v", err)
	}
	if _, ok := hub1Notify.Publish(notify.Alert{Kind: notify.KindNeedsAttention, Node: "peer-a", PaneID: "%1", SessionName: "s1", Body: "Proceed?"}); !ok {
		t.Fatalf("Publish alert failed")
	}

	// Both peers must receive replicated v >= 2
	dl := time.Now().Add(3 * time.Second)
	for time.Now().Before(dl) {
		sa, _ := pADB.LoadSnapshot()
		sb, _ := pBDB.LoadSnapshot()
		if sa.Version >= 2 && sb.Version >= 2 && len(pANotify.ListPins()) == 1 && len(pBNotify.ListPins()) == 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	sa, _ := pADB.LoadSnapshot()
	sb, _ := pBDB.LoadSnapshot()
	if sa.Version < 2 || sb.Version != sa.Version {
		t.Fatalf("peer versions mismatch: peer-a=%d peer-b=%d", sa.Version, sb.Version)
	}

	// Disconnect peer-b from Hub 1, advance Hub 1 with a new pin (s2) -> only peer-a gets it while peer-b lags.
	if err := hub1Agg.RemovePeer("peer-b"); err != nil {
		t.Fatalf("RemovePeer peer-b: %v", err)
	}
	if _, err := hub1Notify.PinSession(notify.PinnedSession{Node: "peer-b", Session: "s2"}); err != nil {
		t.Fatalf("Pin s2: %v", err)
	}
	h1Snap, _ := hub1DB.LoadSnapshot()
	dl = time.Now().Add(3 * time.Second)
	for time.Now().Before(dl) {
		curA, _ := pADB.LoadSnapshot()
		if curA.Version == h1Snap.Version && len(pANotify.ListPins()) == 2 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	curA, _ := pADB.LoadSnapshot()
	curB, _ := pBDB.LoadSnapshot()
	if curA.Version != h1Snap.Version || curB.Version >= curA.Version {
		t.Fatalf("expected peer-a (%d) ahead of lagging peer-b (%d)", curA.Version, curB.Version)
	}

	// Now simulate Hub 1 lost completely: Hub 2 starts with EMPTY DB, connects to peer-a (newer) and peer-b (lagging).
	// Hub 2 must recover the newer state from peer-a AND push it to lagging peer-b!
	hub2DB, err := store.Open(filepath.Join(t.TempDir(), "hub2.db"))
	if err != nil {
		t.Fatalf("Open hub2: %v", err)
	}
	defer hub2DB.Close()
	hub2Rules, _ := detector.NewRuleStore("")
	hub2Notify, _ := notify.NewManager(50, "")
	hub2Agg := hub.NewAggregator("hub-2", nil, "", nil)
	hub.WireClusterStore(hub2DB, "hub-2", hub2Agg, hub2Rules, hub2Notify)
	if err := hub2Agg.Start(ctx, []hub.PeerConfig{
		{Name: "peer-a", BaseURL: pATS.URL, Token: token},
	}); err != nil {
		t.Fatalf("hub2 Start: %v", err)
	}

	// Wait for Hub 2 to recover v(curA) from peer-a
	dl = time.Now().Add(3 * time.Second)
	for time.Now().Before(dl) {
		s2, _ := hub2DB.LoadSnapshot()
		if s2.Version == curA.Version && len(hub2Notify.ListPins()) == 2 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	s2, _ := hub2DB.LoadSnapshot()
	if s2.Version != curA.Version || len(hub2Notify.ListPins()) != 2 {
		t.Fatalf("hub2 failed to recover latest from peer-a: v=%d (want %d) pins=%d", s2.Version, curA.Version, len(hub2Notify.ListPins()))
	}

	// Now connect lagging peer-b to Hub 2 -> peer-b must catch up to Hub 2 (and NOT downgrade Hub 2)
	if err := hub2Agg.UpsertPeer(hub.PeerConfig{Name: "peer-b", BaseURL: pBTS.URL, Token: token}, false); err != nil {
		t.Fatalf("hub2 UpsertPeer peer-b: %v", err)
	}
	dl = time.Now().Add(3 * time.Second)
	for time.Now().Before(dl) {
		cb, _ := pBDB.LoadSnapshot()
		if cb.Version >= curA.Version && len(pBNotify.ListPins()) == 2 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	finalB, _ := pBDB.LoadSnapshot()
	if finalB.Version < curA.Version || len(pBNotify.ListPins()) != 2 {
		t.Fatalf("lagging peer-b did not catch up: v=%d (want >=%d) pins=%d", finalB.Version, curA.Version, len(pBNotify.ListPins()))
	}
	finalH2, _ := hub2DB.LoadSnapshot()
	if finalH2.Version < curA.Version || len(hub2Notify.ListPins()) != 2 {
		t.Fatalf("hub2 downgraded by lagging peer-b: v=%d pins=%d", finalH2.Version, len(hub2Notify.ListPins()))
	}
}

func TestMutationEndpointsReturn500OnSQLitePersistFailure(t *testing.T) {
	const token = "err-token"
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	rules, _ := detector.NewRuleStore("")
	notifier, _ := notify.NewManager(50, "")
	agg := hub.NewAggregator("hub", nil, "", nil)
	g, a := hub.WireClusterStore(st, "hub", agg, rules, notifier)
	srv := New(&config.Config{Token: token, NodeName: "hub"}, nil, nil, agg, rules, notifier)
	srv.SetClusterStateHandlers(g, a)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	al, ok := notifier.Publish(notify.Alert{ID: "al-1", Kind: notify.KindNeedsAttention, Node: "hub", PaneID: "%1", Body: "Confirm?"})
	if !ok {
		t.Fatalf("seed Publish failed")
	}

	_ = st.Close()

	cases := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/api/pins", `{"session":"s1"}`},
		{http.MethodPut, "/api/alerts/config", `{"notify_on_attention":false}`},
		{http.MethodPost, "/api/rules", `{"id":"r1","name":"r1","enabled":true,"action":"ignore","pattern":"OK"}`},
		{http.MethodPost, "/api/peers", `{"name":"p1","base_url":"http://127.0.0.1:19999"}`},
		{http.MethodPost, "/api/alerts/" + al.ID + "/ack", ""},
		{http.MethodPost, "/api/alerts/ack-all", `{}`},
		{http.MethodDelete, "/api/alerts", ""},
	}
	for _, tc := range cases {
		req, err := http.NewRequest(tc.method, ts.URL+tc.path, strings.NewReader(tc.body))
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", tc.method, tc.path, err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if tc.body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", tc.method, tc.path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusInternalServerError {
			t.Fatalf("%s %s status = %d, want 500", tc.method, tc.path, resp.StatusCode)
		}
	}
}
