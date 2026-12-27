package server

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Gold-Farmer/rmux/internal/config"
	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/hub"
	"github.com/Gold-Farmer/rmux/internal/notify"
	"github.com/Gold-Farmer/rmux/internal/store"
	"github.com/Gold-Farmer/rmux/internal/tmux"
	"github.com/Gold-Farmer/rmux/web"
	"github.com/gorilla/websocket"
)

type Server struct {
	cfg      *config.Config
	mgr      *tmux.ServerManager
	watcher  *detector.Watcher
	hub      *hub.Aggregator
	rules            *detector.RuleStore
	notifier         *notify.Manager
	hostname         string
	upgrader         websocket.Upgrader
	getClusterSnap   func() (store.ClusterSnapshot, error)
	applyClusterSnap func(store.ClusterSnapshot) (bool, error)
}

func (s *Server) SetClusterStateHandlers(
	getSnap func() (store.ClusterSnapshot, error),
	applySnap func(store.ClusterSnapshot) (bool, error),
) {
	s.getClusterSnap = getSnap
	s.applyClusterSnap = applySnap
}

func New(cfg *config.Config, mgr *tmux.ServerManager, watcher *detector.Watcher, agg *hub.Aggregator, rules *detector.RuleStore, notifier *notify.Manager) *Server {
	host := cfg.NodeName
	if host == "" {
		host, _ = os.Hostname()
	}
	if host == "" {
		host = "remote-host"
	}
	s := &Server{
		cfg:      cfg,
		mgr:      mgr,
		watcher:  watcher,
		hub:      agg,
		rules:    rules,
		notifier: notifier,
		hostname: host,
	}
	s.upgrader = websocket.Upgrader{
		ReadBufferSize:  4096,
		WriteBufferSize: 4096,
		CheckOrigin:     s.checkWSOrigin,
	}
	return s
}

func (s *Server) checkWSOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		// Non-browser clients (peer rtd, CLI, native SwiftUI app)
		return true
	}
	if s.cfg.CORSOrigin != "" && origin == s.cfg.CORSOrigin {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	return strings.EqualFold(u.Host, r.Host)
}

const sessionCookiePrefix = "rtd_session_"

func (s *Server) sessionCookieName() string {
	sum := sha256.Sum256([]byte("rtd-session-cookie:" + s.cfg.Token))
	return sessionCookiePrefix + hex.EncodeToString(sum[:6])
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Public health check & cookie login/logout
	mux.HandleFunc("GET /api/health", s.handleHealth)
	mux.HandleFunc("POST /api/auth/login", s.handleAuthLogin)
	mux.HandleFunc("POST /api/auth/logout", s.handleAuthLogout)

	// Authenticated REST API (local + transparent remote peer forwarding)
	mux.HandleFunc("GET /api/panes", s.requireAuth(s.handleListPanes))
	mux.HandleFunc("POST /api/sessions", s.requireAuth(s.handleCreateSession))
	mux.HandleFunc("DELETE /api/sessions/{name}", s.requireAuth(s.handleKillSession))
	mux.HandleFunc("POST /api/panes/{id}/send", s.requireAuth(s.handleSendToPane))
	mux.HandleFunc("POST /api/panes/{id}/analyze", s.requireAuth(s.handleAnalyzePane))
	mux.HandleFunc("GET /api/panes/{id}/capture", s.requireAuth(s.handleCapturePane))

	// Filter & Direct-Action Rules API
	mux.HandleFunc("GET /api/rules", s.requireAuth(s.handleListRules))
	mux.HandleFunc("POST /api/rules", s.requireAuth(s.handleUpsertRule))
	mux.HandleFunc("DELETE /api/rules/{id}", s.requireAuth(s.handleDeleteRule))

	// Multi-Host Hub Peer Management & Auto-Registration API
	mux.HandleFunc("GET /api/nodes", s.requireAuth(s.handleListNodes))
	mux.HandleFunc("GET /api/metrics", s.requireAuth(s.handleMetrics))
	mux.HandleFunc("GET /api/cluster/state", s.requireAuth(s.handleGetClusterState))
	mux.HandleFunc("POST /api/cluster/state", s.requireAuth(s.handlePostClusterState))
	mux.HandleFunc("GET /api/peers", s.requireAuth(s.handleListPeers))
	mux.HandleFunc("POST /api/peers", s.requireAuth(s.handleUpsertPeer))
	mux.HandleFunc("POST /api/peers/register", s.requireAuth(s.handleRegisterPeer))
	mux.HandleFunc("DELETE /api/peers/{name}", s.requireAuth(s.handleDeletePeer))

	// Independent Alerts / Notification API (REST + SSE + WebSocket)
	mux.HandleFunc("GET /api/alerts", s.requireAuth(s.handleListAlerts))
	mux.HandleFunc("POST /api/alerts/ack-all", s.requireAuth(s.handleAckAllAlerts))
	mux.HandleFunc("POST /api/alerts/{id}/ack", s.requireAuth(s.handleAckAlert))
	mux.HandleFunc("DELETE /api/alerts", s.requireAuth(s.handleClearAlerts))
	mux.HandleFunc("GET /api/alerts/config", s.requireAuth(s.handleGetAlertConfig))
	mux.HandleFunc("PUT /api/alerts/config", s.requireAuth(s.handlePutAlertConfig))
	mux.HandleFunc("GET /api/alerts/stream", s.requireAuth(s.handleSSEAlerts))
	mux.HandleFunc("GET /ws/alerts", s.requireAuth(s.handleWSAlerts))

	// Hub-synced Pinned Sessions API (shared across Web / iPad / macOS clients)
	mux.HandleFunc("GET /api/pins", s.requireAuth(s.handleListPins))
	mux.HandleFunc("POST /api/pins", s.requireAuth(s.handlePinSession))
	mux.HandleFunc("DELETE /api/pins", s.requireAuth(s.handleUnpinSession))

	// Authenticated WebSockets (unified events + Control Mode / peer terminal forwarding)
	mux.HandleFunc("GET /ws/events", s.requireAuth(s.handleWSEvents))
	mux.HandleFunc("GET /ws/terminal", s.requireAuth(s.handleWSTerminal))

	// Embedded Web / PWA static assets
	staticFS, err := fs.Sub(web.Assets, ".")
	if err != nil {
		log.Fatalf("embed static fs: %v", err)
	}
	mux.Handle("/", http.FileServer(http.FS(staticFS)))

	return s.withSecurityHeaders(mux)
}

func (s *Server) withSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")
		if s.cfg.TLSEnabled() {
			w.Header().Set("Strict-Transport-Security", "max-age=31536000")
		}
		if strings.HasPrefix(r.URL.Path, "/api/") {
			w.Header().Set("Cache-Control", "no-store")
		}
		if s.cfg.CORSOrigin != "" {
			w.Header().Set("Access-Control-Allow-Origin", s.cfg.CORSOrigin)
			w.Header().Set("Access-Control-Allow-Credentials", "true")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) sessionCookieValue() string {
	return base64.RawURLEncoding.EncodeToString([]byte(s.cfg.Token))
}

func (s *Server) checkToken(r *http.Request) bool {
	if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
		if provided := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer ")); provided != "" {
			return subtle.ConstantTimeCompare([]byte(provided), []byte(s.cfg.Token)) == 1
		}
	}
	if provided := r.URL.Query().Get("token"); provided != "" {
		return subtle.ConstantTimeCompare([]byte(provided), []byte(s.cfg.Token)) == 1
	}
	if c, err := r.Cookie(s.sessionCookieName()); err == nil {
		if provided := strings.TrimSpace(c.Value); provided != "" {
			return subtle.ConstantTimeCompare([]byte(provided), []byte(s.sessionCookieValue())) == 1
		}
	}
	return false
}

func (s *Server) handleAuthLogin(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if subtle.ConstantTimeCompare([]byte(strings.TrimSpace(req.Token)), []byte(s.cfg.Token)) != 1 {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	http.SetCookie(w, &http.Cookie{
		Name:     s.sessionCookieName(),
		Value:    s.sessionCookieValue(),
		Path:     "/",
		HttpOnly: true,
		Secure:   s.cfg.TLSEnabled() || r.TLS != nil,
		SameSite: http.SameSiteStrictMode,
		MaxAge:   86400 * 30,
	})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleAuthLogout(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     s.sessionCookieName(),
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		Secure:   s.cfg.TLSEnabled() || r.TLS != nil,
		SameSite: http.SameSiteStrictMode,
		MaxAge:   -1,
	})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) requireAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.checkToken(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next(w, r)
	}
}

func (s *Server) activeSockets() []string {
	if s.mgr == nil {
		return nil
	}
	return s.mgr.ActiveSockets()
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":          true,
		"service":     "rtd",
		"mode":        "tmux-control-mode",
		"tls":         s.cfg.TLSEnabled(),
		"hostname":    s.hostname,
		"instance_id": s.hub.InstanceID(),
		"sockets":     s.activeSockets(),
		"peers":       s.hub.ListPeers(),
		"llm_enabled": s.cfg.LLMEnabled(),
	})
}

func (s *Server) handleListPanes(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"service":     "rtd",
		"hostname":    s.hostname,
		"mode":        "tmux-control-mode",
		"sockets":     s.activeSockets(),
		"peers":       s.hub.ListPeers(),
		"llm_enabled": s.cfg.LLMEnabled(),
		"panes":       s.hub.Snapshot(),
	})
}

func (s *Server) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 1<<16))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "read body failed"})
		return
	}
	var req struct {
		Node    string `json:"node,omitempty"`
		Socket  string `json:"socket,omitempty"`
		Name    string `json:"name"`
		Dir     string `json:"dir,omitempty"`
		Command string `json:"command,omitempty"`
	}
	if err := json.Unmarshal(rawBody, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if req.Node != "" && req.Node != s.hostname {
		peerName := req.Node
		req.Node = ""
		forwardBody, err := json.Marshal(req)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "encode request failed"})
			return
		}
		status, respBytes, ferr := s.hub.ForwardHTTP(r.Context(), peerName, http.MethodPost, "/api/sessions", forwardBody)
		if ferr != nil {
			writeJSON(w, status, map[string]string{"error": ferr.Error()})
			return
		}
		writeRawJSON(w, status, respBytes)
		return
	}
	if err := s.mgr.NewSession(r.Context(), req.Socket, req.Name, req.Dir, req.Command); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"ok": true, "name": req.Name})
}

func (s *Server) handleKillSession(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimSpace(r.PathValue("name"))
	if name == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "session name is required"})
		return
	}
	nodeName := strings.TrimSpace(r.URL.Query().Get("node"))
	socketName := strings.TrimSpace(r.URL.Query().Get("socket"))
	if nodeName != "" && nodeName != s.hostname {
		p := "/api/sessions/" + url.PathEscape(name)
		if socketName != "" {
			p += "?socket=" + url.QueryEscape(socketName)
		}
		status, respBytes, ferr := s.hub.ForwardHTTP(r.Context(), nodeName, http.MethodDelete, p, nil)
		if ferr != nil {
			writeJSON(w, status, map[string]string{"error": ferr.Error()})
			return
		}
		writeRawJSON(w, status, respBytes)
		return
	}
	if err := s.mgr.KillSession(r.Context(), socketName, name); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSendToPane(w http.ResponseWriter, r *http.Request) {
	paneID := strings.TrimSpace(r.PathValue("id"))
	if paneID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "pane id is required"})
		return
	}
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 1<<16))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "read body failed"})
		return
	}
	if peerName, remoteID, isRemote := hub.SplitNodePaneID(paneID); isRemote {
		status, respBytes, ferr := s.hub.ForwardHTTP(r.Context(), peerName, http.MethodPost, "/api/panes/"+url.PathEscape(remoteID)+"/send", rawBody)
		if ferr != nil {
			writeJSON(w, status, map[string]string{"error": ferr.Error()})
			return
		}
		writeRawJSON(w, status, respBytes)
		return
	}

	var req struct {
		Text  string `json:"text"`
		Enter bool   `json:"enter"`
		Key   string `json:"key"`
	}
	if err := json.Unmarshal(rawBody, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if req.Key != "" {
		err = s.mgr.SendSpecialKey(r.Context(), paneID, req.Key)
	} else {
		err = s.mgr.SendText(r.Context(), paneID, req.Text, req.Enter)
	}
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleAnalyzePane(w http.ResponseWriter, r *http.Request) {
	paneID := strings.TrimSpace(r.PathValue("id"))
	if paneID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "pane id is required"})
		return
	}
	if peerName, remoteID, isRemote := hub.SplitNodePaneID(paneID); isRemote {
		status, respBytes, ferr := s.hub.ForwardHTTP(r.Context(), peerName, http.MethodPost, "/api/panes/"+url.PathEscape(remoteID)+"/analyze", nil)
		if ferr != nil {
			writeJSON(w, status, map[string]string{"error": ferr.Error()})
			return
		}
		writeRawJSON(w, status, respBytes)
		return
	}
	state, err := s.watcher.AnalyzeNow(r.Context(), paneID)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"pane": state})
}

func (s *Server) handleCapturePane(w http.ResponseWriter, r *http.Request) {
	paneID := strings.TrimSpace(r.PathValue("id"))
	if paneID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "pane id is required"})
		return
	}
	lines, _ := strconv.Atoi(r.URL.Query().Get("lines"))
	if lines <= 0 || lines > 2000 {
		lines = 100
	}
	if peerName, remoteID, isRemote := hub.SplitNodePaneID(paneID); isRemote {
		p := "/api/panes/" + url.PathEscape(remoteID) + "/capture?lines=" + strconv.Itoa(lines)
		status, respBytes, ferr := s.hub.ForwardHTTP(r.Context(), peerName, http.MethodGet, p, nil)
		if ferr != nil {
			writeJSON(w, status, map[string]string{"error": ferr.Error()})
			return
		}
		writeRawJSON(w, status, respBytes)
		return
	}
	out, err := s.mgr.CapturePane(r.Context(), paneID, lines, false)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"pane_id": paneID,
		"content": detector.StripANSI(out),
	})
}

func (s *Server) handleListRules(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"rules": s.rules.List()})
}

func (s *Server) handleUpsertRule(w http.ResponseWriter, r *http.Request) {
	var rule detector.ActionRule
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&rule); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if err := s.rules.Upsert(rule); err != nil {
		writeJSON(w, mutationErrorStatus(err), map[string]string{"error": err.Error()})
		return
	}
	if s.watcher != nil {
		s.watcher.ReinspectAll(r.Context())
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "rule": rule})
}

func (s *Server) handleDeleteRule(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "rule id is required"})
		return
	}
	if err := s.rules.Delete(id); err != nil {
		writeJSON(w, mutationErrorStatus(err), map[string]string{"error": err.Error()})
		return
	}
	if s.watcher != nil {
		s.watcher.ReinspectAll(r.Context())
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleListNodes(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"hub":   s.hostname,
		"nodes": s.hub.ListNodes(r.Context()),
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.hub.LocalMetrics())
}

func (s *Server) handleGetClusterState(w http.ResponseWriter, r *http.Request) {
	if s.getClusterSnap == nil {
		writeJSON(w, http.StatusOK, store.ClusterSnapshot{})
		return
	}
	snap, err := s.getClusterSnap()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) handlePostClusterState(w http.ResponseWriter, r *http.Request) {
	if s.applyClusterSnap == nil {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "applied": false})
		return
	}
	var snap store.ClusterSnapshot
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(&snap); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	applied, err := s.applyClusterSnap(snap)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	var curVer uint64
	if s.getClusterSnap != nil {
		if cur, err := s.getClusterSnap(); err == nil {
			curVer = cur.Version
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "applied": applied, "version": curVer})
}

func (s *Server) handleListPeers(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"peers": s.hub.ListPeers()})
}

func (s *Server) handleUpsertPeer(w http.ResponseWriter, r *http.Request) {
	var cfg hub.PeerConfig
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&cfg); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if err := s.hub.UpsertPeer(cfg, true); err != nil {
		writeJSON(w, mutationErrorStatus(err), map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "peers": s.hub.ListPeers()})
}

func (s *Server) handleRegisterPeer(w http.ResponseWriter, r *http.Request) {
	var req hub.RegisterRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	baseURL, err := hub.ResolveRemotePeerURL(req, r.RemoteAddr)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	tok := req.Token
	if tok == "" {
		tok = s.cfg.Token
	}
	if err := s.hub.UpsertPeer(hub.PeerConfig{
		Name:    req.Name,
		BaseURL: baseURL,
		Token:   tok,
	}, false); err != nil {
		writeJSON(w, mutationErrorStatus(err), map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "base_url": baseURL})
}

func (s *Server) handleDeletePeer(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimSpace(r.PathValue("name"))
	if name == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "peer name is required"})
		return
	}
	if err := s.hub.RemovePeer(name); err != nil {
		writeJSON(w, mutationErrorStatus(err), map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "peers": s.hub.ListPeers()})
}

func (s *Server) handleListAlerts(w http.ResponseWriter, r *http.Request) {
	unreadOnly := r.URL.Query().Get("unread") == "1" || r.URL.Query().Get("unread") == "true"
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	alerts, unread := s.notifier.List(unreadOnly, limit)
	writeJSON(w, http.StatusOK, map[string]any{
		"alerts":       alerts,
		"unread_count": unread,
		"config":       s.notifier.GetConfig(),
		"pins":         s.notifier.ListPins(),
	})
}

func (s *Server) handleAckAlert(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "alert id required"})
		return
	}
	ok, err := s.notifier.Ack(id)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": ok})
}

func (s *Server) handleAckAllAlerts(w http.ResponseWriter, r *http.Request) {
	var req struct {
		PaneID string `json:"pane_id"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&req)
	n, err := s.notifier.AckAll(strings.TrimSpace(req.PaneID))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "acked": n})
}

func (s *Server) handleClearAlerts(w http.ResponseWriter, r *http.Request) {
	if err := s.notifier.Clear(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleGetAlertConfig(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"config": s.notifier.GetConfig()})
}

func (s *Server) handlePutAlertConfig(w http.ResponseWriter, r *http.Request) {
	var cfg notify.Config
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&cfg); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if err := s.notifier.UpdateConfig(cfg); err != nil {
		writeJSON(w, mutationErrorStatus(err), map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "config": s.notifier.GetConfig()})
}

func (s *Server) handleListPins(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"pins": s.notifier.ListPins()})
}

func (s *Server) handlePinSession(w http.ResponseWriter, r *http.Request) {
	var req notify.PinnedSession
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if strings.TrimSpace(req.Node) == "" {
		req.Node = s.hostname
	}
	pins, err := s.notifier.PinSession(req)
	if err != nil {
		writeJSON(w, mutationErrorStatus(err), map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "pins": pins})
}

func (s *Server) handleUnpinSession(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Node    string `json:"node"`
		Socket  string `json:"socket"`
		Session string `json:"session"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&req)
	if req.Session == "" {
		req.Session = r.URL.Query().Get("session")
	}
	if req.Node == "" {
		req.Node = r.URL.Query().Get("node")
	}
	if req.Socket == "" {
		req.Socket = r.URL.Query().Get("socket")
	}
	if strings.TrimSpace(req.Node) == "" {
		req.Node = s.hostname
	}
	pins, err := s.notifier.UnpinSession(req.Node, req.Socket, req.Session)
	if err != nil {
		writeJSON(w, mutationErrorStatus(err), map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "pins": pins})
}

func mutationErrorStatus(err error) int {
	if errors.Is(err, store.ErrPersist) {
		return http.StatusInternalServerError
	}
	return http.StatusBadRequest
}

func (s *Server) handleSSEAlerts(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "streaming unsupported"})
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	alerts, unread, cfg, pins, ch, cancel := s.notifier.SubscribeWithSnapshot(0)
	defer cancel()

	initEv := notify.StreamEvent{
		Type:        "init",
		Timestamp:   time.Now(),
		Alerts:      alerts,
		UnreadCount: unread,
		Config:      &cfg,
		Pins:        pins,
	}
	if data, err := json.Marshal(initEv); err == nil {
		_, _ = w.Write([]byte("event: init\ndata: "))
		_, _ = w.Write(data)
		_, _ = w.Write([]byte("\n\n"))
		flusher.Flush()
	}

	pingTicker := time.NewTicker(20 * time.Second)
	defer pingTicker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if data, err := json.Marshal(ev); err == nil {
				_, _ = w.Write([]byte("event: " + ev.Type + "\ndata: "))
				_, _ = w.Write(data)
				_, _ = w.Write([]byte("\n\n"))
				flusher.Flush()
			}
		case <-pingTicker.C:
			_, _ = w.Write([]byte(": ping\n\n"))
			flusher.Flush()
		}
	}
}

func (s *Server) handleWSAlerts(w http.ResponseWriter, r *http.Request) {
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	alerts, unread, cfg, pins, ch, cancel := s.notifier.SubscribeWithSnapshot(0)
	defer cancel()

	initEv := notify.StreamEvent{
		Type:        "init",
		Timestamp:   time.Now(),
		Alerts:      alerts,
		UnreadCount: unread,
		Config:      &cfg,
		Pins:        pins,
	}
	if err := conn.WriteJSON(initEv); err != nil {
		return
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	pingTicker := time.NewTicker(25 * time.Second)
	defer pingTicker.Stop()

	for {
		select {
		case <-done:
			return
		case ev, ok := <-ch:
			if !ok {
				_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, "stream overflow"))
				return
			}
			_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteJSON(ev); err != nil {
				return
			}
		case <-pingTicker.C:
			_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (s *Server) handleWSEvents(w http.ResponseWriter, r *http.Request) {
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	var (
		ch     chan hub.HubEvent
		cancel func()
		panes  []hub.AggregatedPane
	)
	if r.URL.Query().Get("scope") == "local" {
		ch, cancel = s.hub.SubscribeLocal()
		panes = s.hub.LocalSnapshot()
	} else {
		ch, cancel = s.hub.Subscribe()
		panes = s.hub.Snapshot()
	}
	defer cancel()

	initEvent := hub.HubEvent{
		Type:      "snapshot",
		Timestamp: time.Now(),
		Panes:     panes,
	}
	if err := conn.WriteJSON(initEvent); err != nil {
		return
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	pingTicker := time.NewTicker(25 * time.Second)
	defer pingTicker.Stop()

	for {
		select {
		case <-done:
			return
		case ev := <-ch:
			_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteJSON(ev); err != nil {
				return
			}
		case <-pingTicker.C:
			_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

type termControlMsg struct {
	Type string `json:"type"`
	Cols uint16 `json:"cols"`
	Rows uint16 `json:"rows"`
}

func (s *Server) handleWSTerminal(w http.ResponseWriter, r *http.Request) {
	paneID := strings.TrimSpace(r.URL.Query().Get("target"))
	if paneID == "" {
		paneID = strings.TrimSpace(r.URL.Query().Get("pane"))
	}
	if paneID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "target pane id query param required"})
		return
	}

	// Transparently proxy WebSocket terminal to remote peer rtd if target is @<peer>/<pane>
	if peerName, remoteID, isRemote := hub.SplitNodePaneID(paneID); isRemote {
		s.hub.ProxyTerminalWS(w, r, s.upgrader, peerName, remoteID)
		return
	}

	snap, cursor, outCh, cancelSub, err := s.mgr.SubscribeAndHydrate(r.Context(), paneID, 150, true)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	defer cancelSub()

	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	var writeMu sync.Mutex
	writeBin := func(data []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
		return conn.WriteMessage(websocket.BinaryMessage, data)
	}

	// 1. Hydrate current visible screen + recent scrollback with ANSI colors and restore cursor
	if hydrated := formatHydration(snap, cursor); hydrated != "" {
		if err := writeBin([]byte(hydrated)); err != nil {
			return
		}
	}

	done := make(chan struct{})

	go func() {
		defer close(done)
		for {
			msgType, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if msgType == websocket.TextMessage && len(data) > 0 && data[0] == '{' {
				var ctrl termControlMsg
				if json.Unmarshal(data, &ctrl) == nil && ctrl.Type == "resize" {
					continue
				}
			}
			if err := s.mgr.SendRawBytes(r.Context(), paneID, data); err != nil {
				log.Printf("[ws/terminal] send to %s error: %v", paneID, err)
			}
		}
	}()

	pingTicker := time.NewTicker(25 * time.Second)
	defer pingTicker.Stop()

	for {
		select {
		case <-done:
			return
		case chunk, ok := <-outCh:
			if !ok {
				writeMu.Lock()
				_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
				_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, "tmux server disconnected"))
				writeMu.Unlock()
				return
			}
			if err := writeBin(chunk); err != nil {
				return
			}
		case <-pingTicker.C:
			writeMu.Lock()
			_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			err := conn.WriteMessage(websocket.PingMessage, nil)
			writeMu.Unlock()
			if err != nil {
				return
			}
		}
	}
}

func formatHydration(snap string, cursor *tmux.PaneCursor) string {
	if snap == "" && cursor == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString("\x1b[r\x1b[2J\x1b[H")
	if snap != "" {
		b.WriteString(strings.ReplaceAll(snap, "\n", "\r\n"))
	}
	if cursor != nil {
		// Restore scroll margins before positioning the cursor because DECSTBM homes the cursor.
		if cursor.HasScrollRegion {
			fmt.Fprintf(&b, "\x1b[%d;%dr", cursor.ScrollRegionUpper+1, cursor.ScrollRegionLower+1)
		}
		row := cursor.Y + 1
		col := cursor.X + 1
		if row < 1 {
			row = 1
		}
		if col < 1 {
			col = 1
		}
		fmt.Fprintf(&b, "\x1b[%d;%dH", row, col)
		if cursor.Visible {
			b.WriteString("\x1b[?25h")
		} else {
			b.WriteString("\x1b[?25l")
		}
		if cursor.KeypadCursor {
			b.WriteString("\x1b[?1h")
		} else {
			b.WriteString("\x1b[?1l")
		}
		if cursor.KeypadApp {
			b.WriteString("\x1b=")
		} else {
			b.WriteString("\x1b>")
		}
		if cursor.BracketedPaste {
			b.WriteString("\x1b[?2004h")
		} else {
			b.WriteString("\x1b[?2004l")
		}
		// Reset mouse tracking/encoding modes before re-enabling active pane modes.
		b.WriteString("\x1b[?1000l\x1b[?1002l\x1b[?1003l\x1b[?1005l\x1b[?1006l")
		switch {
		case cursor.MouseAll:
			b.WriteString("\x1b[?1003h")
		case cursor.MouseButton:
			b.WriteString("\x1b[?1002h")
		case cursor.MouseStandard:
			b.WriteString("\x1b[?1000h")
		}
		if cursor.MouseUTF8 {
			b.WriteString("\x1b[?1005h")
		}
		if cursor.MouseSGR {
			b.WriteString("\x1b[?1006h")
		}
	}
	return b.String()
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeRawJSON(w http.ResponseWriter, status int, data []byte) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}
