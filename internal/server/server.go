package server

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Gold-Farmer/rmux/internal/aiusage"
	"github.com/Gold-Farmer/rmux/internal/config"
	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/hub"
	"github.com/Gold-Farmer/rmux/internal/notify"
	"github.com/Gold-Farmer/rmux/internal/tmux"
	"github.com/Gold-Farmer/rmux/web"
	"github.com/gorilla/websocket"
)

type Server struct {
	ai       aiusage.Collector
	cfg      *config.Config
	mgr      *tmux.ServerManager
	watcher  *detector.Watcher
	hub      *hub.Aggregator
	rules    *detector.RuleStore
	notifier *notify.Manager
	hostname string
	version  string
	upgrader websocket.Upgrader
}

// SetVersion sets the daemon version exposed by /api/health.
func (s *Server) SetVersion(v string) {
	s.version = strings.TrimSpace(v)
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

func (s *Server) isAllowedOrigin(r *http.Request) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		if strings.EqualFold(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")), "cross-site") && s.cfg.CORSOrigin == "" {
			return false
		}
		// Non-browser clients (peer rtd, CLI, native SwiftUI app)
		return true
	}
	if strings.EqualFold(origin, "null") {
		return false
	}
	if s.cfg.CORSOrigin != "" && strings.EqualFold(origin, s.cfg.CORSOrigin) {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return false
	}
	return strings.EqualFold(u.Host, r.Host)
}

func (s *Server) checkWSOrigin(r *http.Request) bool {
	return s.isAllowedOrigin(r)
}

const sessionCookiePrefix = "rtd_session_"

func (s *Server) sessionCookieName() string {
	sum := sha256.Sum256([]byte("rtd-session-cookie:" + s.cfg.GetToken()))
	return sessionCookiePrefix + hex.EncodeToString(sum[:6])
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Public health check & cookie login/logout
	mux.HandleFunc("GET /api/health", s.handleHealth)
	mux.HandleFunc("POST /api/auth/login", s.handleAuthLogin)
	mux.HandleFunc("POST /api/auth/logout", s.handleAuthLogout)
	mux.HandleFunc("POST /api/auth/sync", s.handleAuthSync)
	mux.HandleFunc("PUT /api/auth/token", s.handleAuthSetToken)
	mux.HandleFunc("POST /api/auth/token", s.handleAuthSetToken)

	// Authenticated REST API (local + transparent remote peer forwarding)
	mux.HandleFunc("GET /api/panes", s.requireAuth(s.handleListPanes))
	mux.HandleFunc("GET /api/sessions", s.requireAuth(s.handleListSessions))
	mux.HandleFunc("POST /api/sessions", s.requireAuth(s.handleCreateSession))
	mux.HandleFunc("POST /api/sessions/rename", s.requireAuth(s.handleRenameSession))
	mux.HandleFunc("DELETE /api/sessions/{name}", s.requireAuth(s.handleKillSession))
	mux.HandleFunc("POST /api/panes/{id}/{operation}", s.requireAuth(s.handlePaneLayout))
	mux.HandleFunc("POST /api/panes/{id}/send", s.requireAuth(s.handleSendToPane))
	mux.HandleFunc("POST /api/panes/{id}/analyze", s.requireAuth(s.handleAnalyzePane))
	mux.HandleFunc("GET /api/panes/{id}/capture", s.requireAuth(s.handleCapturePane))

	// Filter & Direct-Action Rules API
	mux.HandleFunc("GET /api/rules", s.requireAuth(s.handleListRules))
	mux.HandleFunc("POST /api/rules", s.requireAuth(s.handleUpsertRule))
	mux.HandleFunc("DELETE /api/rules/{id}", s.requireAuth(s.handleDeleteRule))

	// Multi-Host Hub Peer Management & Auto-Registration API
	mux.HandleFunc("GET /api/nodes", s.requireAuth(s.handleListNodes))
	mux.HandleFunc("GET /api/ai/accounts", s.requireAuth(s.handleAIAccounts))
	mux.HandleFunc("GET /api/metrics", s.requireAuth(s.handleMetrics))
	mux.HandleFunc("GET /api/peers", s.requireAuth(s.handleListPeers))
	mux.HandleFunc("POST /api/peers", s.requireAuth(s.handleUpsertPeer))
	mux.HandleFunc("POST /api/peers/register", s.handleRegisterPeer)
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
		if strings.HasPrefix(r.URL.Path, "/api/") &&
			r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodOptions {
			if !s.isAllowedOrigin(r) {
				writeJSON(w, http.StatusForbidden, map[string]string{"error": "cross-origin request forbidden"})
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) sessionCookieValue() string {
	return base64.RawURLEncoding.EncodeToString([]byte(s.cfg.GetToken()))
}

func bearerTokenFromRequest(r *http.Request) string {
	if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
		return strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
	}
	return ""
}

func (s *Server) checkToken(r *http.Request) bool {
	cur := s.cfg.GetToken()
	if cur == "" {
		return true
	}
	if provided := bearerTokenFromRequest(r); provided != "" {
		return subtle.ConstantTimeCompare([]byte(provided), []byte(cur)) == 1
	}
	if provided := r.URL.Query().Get("token"); provided != "" {
		return subtle.ConstantTimeCompare([]byte(provided), []byte(cur)) == 1
	}
	if c, err := r.Cookie(s.sessionCookieName()); err == nil {
		if provided := strings.TrimSpace(c.Value); provided != "" {
			return subtle.ConstantTimeCompare([]byte(provided), []byte(s.sessionCookieValue())) == 1
		}
	}
	return false
}

func (s *Server) handleAuthLogin(w http.ResponseWriter, r *http.Request) {
	cur := s.cfg.GetToken()
	if cur == "" {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "auth_required": false})
		return
	}
	var req struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if subtle.ConstantTimeCompare([]byte(strings.TrimSpace(req.Token)), []byte(cur)) != 1 {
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
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "auth_required": true})
}

var cgnatPrefix = netip.MustParsePrefix("100.64.0.0/10")

// isTrustedPrivateRemoteAddr returns true only when remoteAddr (from r.RemoteAddr,
// never X-Forwarded-For) resolves to a loopback, RFC1918/ULA private, link-local
// unicast, or CGNAT/Tailscale (100.64.0.0/10) IP address.
func isTrustedPrivateRemoteAddr(remoteAddr string) bool {
	host := strings.TrimSpace(remoteAddr)
	if host == "" {
		return false
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	} else {
		host = strings.TrimPrefix(strings.TrimSuffix(host, "]"), "[")
	}
	if idx := strings.IndexByte(host, '%'); idx >= 0 {
		host = host[:idx]
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	addr = addr.Unmap()
	return addr.IsLoopback() || addr.IsPrivate() || addr.IsLinkLocalUnicast() || cgnatPrefix.Contains(addr)
}

func (s *Server) handleAuthSync(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Token string `json:"token"`
	}
	if r.Body != nil {
		_ = json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&req)
	}
	provided := strings.TrimSpace(req.Token)
	if provided == "" {
		provided = bearerTokenFromRequest(r)
	}
	cur := s.cfg.GetToken()
	if (cur != "" && provided == "") || (cur == "" && provided != "") {
		if !isTrustedPrivateRemoteAddr(r.RemoteAddr) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "token sync requires trusted private network"})
			return
		}
	}
	adopted, matched := s.cfg.AdoptToken(provided)
	if !matched {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "token mismatch"})
		return
	}
	cur = s.cfg.GetToken()
	if adopted && s.hub != nil {
		s.hub.ApplySyncedToken(cur)
		log.Printf("[rtd] synced auth token from peer (%s)", r.RemoteAddr)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":    true,
		"token": cur,
	})
}

func (s *Server) handleAuthSetToken(w http.ResponseWriter, r *http.Request) {
	cur := s.cfg.GetToken()
	if cur != "" {
		if !s.checkToken(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
	} else if !isTrustedPrivateRemoteAddr(r.RemoteAddr) {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "setting token from open mode requires trusted private network"})
		return
	}

	var req struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}

	oldCookieName := s.sessionCookieName()
	newToken := strings.TrimSpace(req.Token)
	if err := s.cfg.SetToken(newToken); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "persist token failed: " + err.Error()})
		return
	}
	if s.hub != nil {
		s.hub.OnTokenChanged(newToken)
	}

	newCookieName := s.sessionCookieName()
	secure := s.cfg.TLSEnabled() || r.TLS != nil
	if cur != "" && (newToken == "" || oldCookieName != newCookieName) {
		http.SetCookie(w, &http.Cookie{
			Name:     oldCookieName,
			Value:    "",
			Path:     "/",
			HttpOnly: true,
			Secure:   secure,
			SameSite: http.SameSiteStrictMode,
			MaxAge:   -1,
		})
	}
	if newToken != "" {
		http.SetCookie(w, &http.Cookie{
			Name:     newCookieName,
			Value:    s.sessionCookieValue(),
			Path:     "/",
			HttpOnly: true,
			Secure:   secure,
			SameSite: http.SameSiteStrictMode,
			MaxAge:   86400 * 30,
		})
	}

	log.Printf("[rmuxd] cluster auth token updated via HTTP (%s, auth_required=%v)", r.RemoteAddr, newToken != "")
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                   true,
		"auth_required":        newToken != "",
		"token_file":           s.cfg.TokenFile,
		"env_override_warning": s.cfg.TokenFromEnv,
	})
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

func (s *Server) isUserRequest(r *http.Request) bool {
	return r.Header.Get("X-RTD-Forwarded") == ""
}

func (s *Server) touchHub(r *http.Request) {
	if s.hub != nil && s.isUserRequest(r) {
		s.hub.EnsureActiveAndSync(r.Context(), 2*time.Second)
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":            true,
		"service":       "rtd",
		"version":       s.version,
		"mode":          "tmux-control-mode",
		"hub_mode":      s.hub.HubMode(),
		"auth_required": s.cfg.GetToken() != "",
		"tls":           s.cfg.TLSEnabled(),
		"hostname":      s.hostname,
		"instance_id":   s.hub.InstanceID(),
		"sockets":       s.activeSockets(),
		"peers":         s.hub.ListPeers(),
		"llm_enabled":   s.cfg.LLMEnabled(),
	})
}

func (s *Server) handleListPanes(w http.ResponseWriter, r *http.Request) {
	s.touchHub(r)
	writeJSON(w, http.StatusOK, map[string]any{
		"service":     "rtd",
		"hostname":    s.hostname,
		"mode":        "tmux-control-mode",
		"hub_mode":    s.hub.HubMode(),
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

func (s *Server) handleRenameSession(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Node    string `json:"node,omitempty"`
		Socket  string `json:"socket,omitempty"`
		OldName string `json:"old_name"`
		Name    string `json:"name"`
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<16))
	if err != nil || json.Unmarshal(body, &req) != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if peer := req.Node; peer != "" && peer != s.hostname {
		req.Node = ""
		forwardBody, err := json.Marshal(req)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "encode request failed"})
			return
		}
		status, resp, err := s.hub.ForwardHTTP(r.Context(), peer, http.MethodPost, "/api/sessions/rename", forwardBody)
		if err != nil {
			writeJSON(w, status, map[string]string{"error": err.Error()})
			return
		}
		writeRawJSON(w, status, resp)
		return
	}
	if err := s.mgr.RenameSession(r.Context(), req.Socket, req.OldName, req.Name); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "name": req.Name})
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
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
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
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if s.watcher != nil {
		s.watcher.ReinspectAll(r.Context())
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleListNodes(w http.ResponseWriter, r *http.Request) {
	s.touchHub(r)
	writeJSON(w, http.StatusOK, map[string]any{
		"hub":      s.hostname,
		"hub_mode": s.hub.HubMode(),
		"nodes":    s.hub.ListNodes(r.Context()),
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.hub.LocalMetrics())
}

func (s *Server) handleListPeers(w http.ResponseWriter, r *http.Request) {
	s.touchHub(r)
	writeJSON(w, http.StatusOK, map[string]any{"peers": s.hub.ListPeers()})
}

func (s *Server) handleUpsertPeer(w http.ResponseWriter, r *http.Request) {
	s.touchHub(r)
	var cfg hub.PeerConfig
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&cfg); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if err := s.hub.UpsertPeer(cfg, true); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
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
	provided := strings.TrimSpace(req.Token)
	if provided == "" {
		provided = bearerTokenFromRequest(r)
	}
	cur := s.cfg.GetToken()
	if (cur != "" && provided == "") || (cur == "" && provided != "") {
		if !isTrustedPrivateRemoteAddr(r.RemoteAddr) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "token sync requires trusted private network"})
			return
		}
	}
	adopted, matched := s.cfg.AdoptToken(provided)
	if !matched {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "token mismatch"})
		return
	}
	cur = s.cfg.GetToken()
	if adopted && s.hub != nil {
		s.hub.ApplySyncedToken(cur)
		log.Printf("[rtd] synced auth token from registering peer %q", req.Name)
	}
	baseURL, err := hub.ResolveRemotePeerURL(req, r.RemoteAddr)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.hub.UpsertPeer(hub.PeerConfig{
		Name:    req.Name,
		BaseURL: baseURL,
		Token:   cur,
	}, false); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if len(req.Peers) > 0 {
		s.hub.MergeGossipPeers(req.Peers, cur)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"base_url": baseURL,
		"token":    cur,
		"hub_name": s.hostname,
		"peers":    s.hub.GossipPeers(),
	})
}

func (s *Server) handleDeletePeer(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimSpace(r.PathValue("name"))
	if name == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "peer name is required"})
		return
	}
	if err := s.hub.RemovePeer(name); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "peers": s.hub.ListPeers()})
}

func (s *Server) handleListAlerts(w http.ResponseWriter, r *http.Request) {
	s.touchHub(r)
	unreadOnly := r.URL.Query().Get("unread") == "1" || r.URL.Query().Get("unread") == "true"
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	alerts, unread := s.notifier.List(unreadOnly, limit)
	writeJSON(w, http.StatusOK, map[string]any{
		"alerts":       alerts,
		"unread_count": unread,
		"config":       s.notifier.GetConfig(),
	})
}

func (s *Server) handleAckAlert(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "alert id required"})
		return
	}
	ok := s.notifier.Ack(id)
	writeJSON(w, http.StatusOK, map[string]any{"ok": ok})
}

func (s *Server) handleAckAllAlerts(w http.ResponseWriter, r *http.Request) {
	var req struct {
		PaneID string `json:"pane_id"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&req)
	n := s.notifier.AckAll(strings.TrimSpace(req.PaneID))
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "acked": n})
}

func (s *Server) handleClearAlerts(w http.ResponseWriter, r *http.Request) {
	s.notifier.Clear()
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
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "config": s.notifier.GetConfig()})
}

func (s *Server) handleSSEAlerts(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "streaming unsupported"})
		return
	}
	if s.hub != nil && s.isUserRequest(r) {
		release := s.hub.AcquireClient()
		defer release()
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	alerts, unread, cfg, ch, cancel := s.notifier.SubscribeWithSnapshot(0)
	defer cancel()

	initEv := notify.StreamEvent{
		Type:        "init",
		Timestamp:   time.Now(),
		Alerts:      alerts,
		UnreadCount: unread,
		Config:      &cfg,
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
	if s.hub != nil && s.isUserRequest(r) {
		release := s.hub.AcquireClient()
		defer release()
	}

	alerts, unread, cfg, ch, cancel := s.notifier.SubscribeWithSnapshot(0)
	defer cancel()

	initEv := notify.StreamEvent{
		Type:        "init",
		Timestamp:   time.Now(),
		Alerts:      alerts,
		UnreadCount: unread,
		Config:      &cfg,
	}
	var writeMu sync.Mutex
	writeJSONMsg := func(v any) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
		return conn.WriteJSON(v)
	}
	writeCtrl := func(msgType int, data []byte, timeout time.Duration) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(timeout))
		return conn.WriteMessage(msgType, data)
	}

	if err := writeJSONMsg(initEv); err != nil {
		return
	}

	const (
		wsPingInterval = 15 * time.Second
		wsPongWait     = 40 * time.Second
	)
	_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
		return nil
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			msgType, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
			if msgType == websocket.TextMessage && len(data) > 0 && data[0] == '{' {
				var ctrl wsControlMsg
				if json.Unmarshal(data, &ctrl) == nil && ctrl.Type == "ping" {
					if err := writeJSONMsg(wsPongMsg{Type: "pong", TS: ctrl.TS}); err != nil {
						return
					}
				}
			}
		}
	}()

	pingTicker := time.NewTicker(wsPingInterval)
	defer pingTicker.Stop()

	for {
		select {
		case <-done:
			return
		case ev, ok := <-ch:
			if !ok {
				_ = writeCtrl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, "stream overflow"), 5*time.Second)
				return
			}
			if err := writeJSONMsg(ev); err != nil {
				return
			}
		case <-pingTicker.C:
			if err := writeCtrl(websocket.PingMessage, nil, 10*time.Second); err != nil {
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
		if s.hub != nil && s.isUserRequest(r) {
			release := s.hub.AcquireClient()
			defer release()
		}
		ch, cancel = s.hub.Subscribe()
		panes = s.hub.Snapshot()
	}
	defer cancel()

	var writeMu sync.Mutex
	writeJSONMsg := func(v any) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
		return conn.WriteJSON(v)
	}
	writeCtrl := func(msgType int, data []byte, timeout time.Duration) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(timeout))
		return conn.WriteMessage(msgType, data)
	}

	initEvent := hub.HubEvent{
		Type:      "snapshot",
		Timestamp: time.Now(),
		Panes:     panes,
	}
	if err := writeJSONMsg(initEvent); err != nil {
		return
	}

	const (
		wsPingInterval = 15 * time.Second
		wsPongWait     = 40 * time.Second
	)
	_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
		return nil
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			msgType, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
			if msgType == websocket.TextMessage && len(data) > 0 && data[0] == '{' {
				var ctrl wsControlMsg
				if json.Unmarshal(data, &ctrl) == nil && ctrl.Type == "ping" {
					if err := writeJSONMsg(wsPongMsg{Type: "pong", TS: ctrl.TS}); err != nil {
						return
					}
				}
			}
		}
	}()

	pingTicker := time.NewTicker(wsPingInterval)
	defer pingTicker.Stop()

	for {
		select {
		case <-done:
			return
		case ev := <-ch:
			if err := writeJSONMsg(ev); err != nil {
				return
			}
		case <-pingTicker.C:
			if err := writeCtrl(websocket.PingMessage, nil, 10*time.Second); err != nil {
				return
			}
		}
	}
}

type wsControlMsg struct {
	Type string `json:"type"`
	TS   int64  `json:"ts,omitempty"`
	Cols uint16 `json:"cols,omitempty"`
	Rows uint16 `json:"rows,omitempty"`
}

type wsPongMsg struct {
	Type string `json:"type"`
	TS   int64  `json:"ts,omitempty"`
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
		if s.hub != nil && s.isUserRequest(r) {
			release := s.hub.AcquireClient()
			defer release()
		}
		s.hub.ProxyTerminalWS(w, r, s.upgrader, peerName, remoteID)
		return
	}

	if s.hub != nil && s.isUserRequest(r) {
		release := s.hub.AcquireClient()
		defer release()
	}

	hydrateLines := 150
	if raw := strings.TrimSpace(r.URL.Query().Get("lines")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			if n < 0 {
				n = 0
			} else if n > 500 {
				n = 500
			}
			hydrateLines = n
		}
	}
	hydrateState := r.URL.Query().Get("hydrate_state") == "1"

	coalesceDelay := 16 * time.Millisecond
	if raw := strings.TrimSpace(r.URL.Query().Get("coalesce_ms")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			if n < 0 {
				n = 0
			} else if n > 200 {
				n = 200
			}
			coalesceDelay = time.Duration(n) * time.Millisecond
		}
	}

	repaintOptIn := r.URL.Query().Get("repaint") == "1"
	sessionName := strings.TrimSpace(r.URL.Query().Get("session"))
	var (
		snap           string
		cursor         *tmux.PaneCursor
		outCh          chan []byte
		orderedEvents  <-chan tmux.PaneStreamEvent
		cancelSub      func()
		requestRepaint func()
		repaintCapable bool
		err            error
	)
	if repaintOptIn && sessionName != "" {
		snap, cursor, orderedEvents, cancelSub, requestRepaint, err = s.mgr.SubscribeAndHydrateOrdered(r.Context(), paneID, sessionName, hydrateLines, true)
		if err == nil {
			repaintCapable = true
		}
	}
	if !repaintCapable {
		snap, cursor, outCh, cancelSub, err = s.mgr.SubscribeAndHydrate(r.Context(), paneID, hydrateLines, true)
	}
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
	writeJSONMsg := func(v any) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
		return conn.WriteJSON(v)
	}
	if repaintCapable {
		if err := writeJSONMsg(map[string]any{"type": "terminal_capabilities", "repaint": true}); err != nil {
			return
		}
	}

	if hydrateState {
		if cursor != nil && cursor.HasAlternateOn {
			if err := writeJSONMsg(map[string]any{"type": "hydrate_state", "alternate_on": cursor.AlternateOn}); err != nil {
				return
			}
		}
	}

	// 1. Hydrate current visible screen + recent scrollback with ANSI colors and restore cursor
	if hydrated := formatHydration(snap, cursor); hydrated != "" {
		if err := writeBin([]byte(hydrated)); err != nil {
			return
		}
	}

	const (
		wsPingInterval     = 15 * time.Second
		wsPongWait         = 40 * time.Second
		maxCoalesceBufSize = 64 * 1024
	)
	_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
		return nil
	})

	done := make(chan struct{})

	go func() {
		defer close(done)
		resize := s.mgr.TerminalResize(paneID)
		defer func() {
			if err := resize.Close(); err != nil {
				log.Printf("[ws/terminal] restore size for %s: %v", paneID, err)
			}
		}()

		for {
			msgType, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
			if msgType == websocket.TextMessage && len(data) > 0 && data[0] == '{' {
				var ctrl wsControlMsg
				if json.Unmarshal(data, &ctrl) == nil {
					switch ctrl.Type {
					case "resize":
						cols := int(ctrl.Cols)
						rows := int(ctrl.Rows)
						if cols >= 20 && cols <= 500 && rows >= 5 && rows <= 200 {
							if err := resize.Apply(cols, rows); err != nil {
								log.Printf("[ws/terminal] resize %s to %dx%d error: %v", paneID, cols, rows, err)
							}
						}
						continue
					case "ping":
						if err := writeJSONMsg(wsPongMsg{Type: "pong", TS: ctrl.TS}); err != nil {
							return
						}
						continue
					case "repaint":
						if repaintCapable && requestRepaint != nil {
							requestRepaint()
						}
						continue
					}
				}
			}
			if err := s.mgr.SendRawBytes(r.Context(), paneID, data); err != nil {
				log.Printf("[ws/terminal] send to %s error: %v", paneID, err)
			}
		}
	}()

	pingTicker := time.NewTicker(wsPingInterval)
	defer pingTicker.Stop()

	var (
		pending    []byte
		flushTimer *time.Timer
		flushCh    <-chan time.Time
	)
	stopFlushTimer := func() {
		if flushTimer != nil {
			if !flushTimer.Stop() {
				select {
				case <-flushTimer.C:
				default:
				}
			}
			flushCh = nil
		}
	}
	defer stopFlushTimer()

	flushPending := func() error {
		stopFlushTimer()
		if len(pending) == 0 {
			return nil
		}
		err := writeBin(pending)
		pending = pending[:0]
		return err
	}

	for {
		select {
		case <-done:
			return
		case chunk, ok := <-outCh:
			if !ok {
				_ = flushPending()
				writeMu.Lock()
				_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
				_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, "tmux server disconnected"))
				writeMu.Unlock()
				return
			}
			if coalesceDelay == 0 {
				if err := writeBin(chunk); err != nil {
					return
				}
				continue
			}
			pending = append(pending, chunk...)
			if len(pending) >= maxCoalesceBufSize {
				if err := flushPending(); err != nil {
					return
				}
				continue
			}
			if flushCh == nil {
				if flushTimer == nil {
					flushTimer = time.NewTimer(coalesceDelay)
				} else {
					flushTimer.Reset(coalesceDelay)
				}
				flushCh = flushTimer.C
			}
		case event, ok := <-orderedEvents:
			if !ok {
				_ = flushPending()
				writeMu.Lock()
				_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
				_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, "tmux session disconnected"))
				writeMu.Unlock()
				return
			}
			if event.Repaint != nil {
				if err := flushPending(); err != nil {
					return
				}
				var result tmux.PaneRepaintResult
				select {
				case next, ok := <-event.Repaint.Result:
					if ok {
						result = next
					}
				case <-done:
					return
				case <-r.Context().Done():
					return
				}
				var alternate any
				var cursorX any
				var paneWidth any
				if result.Cursor != nil && result.Cursor.HasAlternateOn {
					alternate = result.Cursor.AlternateOn
				}
				if result.Cursor != nil {
					cursorX = result.Cursor.X
					if result.Cursor.HasPaneWidth {
						paneWidth = result.Cursor.PaneWidth
					}
				}
				hydrated := formatHydration(result.Snapshot, result.Cursor)
				if err := writeJSONMsg(map[string]any{
					"type": "repaint_begin", "alternate_on": alternate, "has_snapshot": hydrated != "",
					"cursor_x": cursorX, "pane_width": paneWidth,
				}); err != nil {
					return
				}
				if hydrated != "" {
					if err := writeBin([]byte(hydrated)); err != nil {
						return
					}
				}
				continue
			}
			if len(event.Data) == 0 {
				continue
			}
			if coalesceDelay == 0 {
				if err := writeBin(event.Data); err != nil {
					return
				}
				continue
			}
			pending = append(pending, event.Data...)
			if len(pending) >= maxCoalesceBufSize {
				if err := flushPending(); err != nil {
					return
				}
				continue
			}
			if flushCh == nil {
				if flushTimer == nil {
					flushTimer = time.NewTimer(coalesceDelay)
				} else {
					flushTimer.Reset(coalesceDelay)
				}
				flushCh = flushTimer.C
			}
		case <-flushCh:
			if err := flushPending(); err != nil {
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
	b.WriteString("\x1b[?6l\x1b[r\x1b[2J\x1b[H")
	if snap != "" {
		b.WriteString(strings.ReplaceAll(snap, "\n", "\r\n"))
	}
	if cursor != nil {
		// Restore scroll margins before positioning the cursor because DECSTBM homes the cursor.
		if cursor.HasScrollRegion {
			fmt.Fprintf(&b, "\x1b[%d;%dr", cursor.ScrollRegionUpper+1, cursor.ScrollRegionLower+1)
		}
		row := cursor.Y + 1
		if cursor.HasOriginMode && cursor.OriginMode {
			if cursor.HasScrollRegion {
				row = cursor.Y - cursor.ScrollRegionUpper + 1
			}
			b.WriteString("\x1b[?6h")
		}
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
