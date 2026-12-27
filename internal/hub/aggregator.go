package hub

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/store"
	"github.com/Gold-Farmer/rmux/internal/sysinfo"
	"github.com/gorilla/websocket"
)

// PeerConfig configures one remote rtd node to aggregate.
type PeerConfig struct {
	Name     string `json:"name"`
	BaseURL  string `json:"base_url"`
	Token    string `json:"token,omitempty"`
	NodeName string `json:"node_name,omitempty"`
}

// PeerStatus is the public (token-free) runtime status of a remote peer.
type PeerStatus struct {
	Name       string    `json:"name"`
	BaseURL    string    `json:"base_url"`
	Hostname   string    `json:"hostname,omitempty"`
	Connected  bool      `json:"connected"`
	LLMEnabled bool      `json:"llm_enabled"`
	PaneCount  int       `json:"pane_count"`
	LastError  string    `json:"last_error,omitempty"`
	LastSyncAt time.Time `json:"last_sync_at,omitempty"`
}

// AggregatedPane extends detector.PaneState with the owning node name and LLM capability.
type AggregatedPane struct {
	detector.PaneState
	Node       string `json:"node"`
	LLMEnabled bool   `json:"llm_enabled"`
}

// HubEvent is the unified event pushed by the Hub's /ws/events.
type HubEvent struct {
	Type      string           `json:"type"` // "snapshot", "attention", "auto_handled"
	EventID   string           `json:"event_id,omitempty"`
	Timestamp time.Time        `json:"timestamp"`
	Panes     []AggregatedPane `json:"panes,omitempty"`
	Pane      *AggregatedPane  `json:"pane,omitempty"`
	Message   string           `json:"message,omitempty"`
}

func newHubEventID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "ev_" + hex.EncodeToString(b)
}

// MarshalJSON ensures snapshot events always include a "panes" JSON array (even when empty),
// while non-snapshot events omit "panes" when unset.
func (e HubEvent) MarshalJSON() ([]byte, error) {
	type eventAlias HubEvent
	if e.Type == "snapshot" {
		panes := e.Panes
		if panes == nil {
			panes = []AggregatedPane{}
		}
		return json.Marshal(struct {
			eventAlias
			Panes []AggregatedPane `json:"panes"`
		}{
			eventAlias: eventAlias(e),
			Panes:      panes,
		})
	}
	return json.Marshal(eventAlias(e))
}

type peerRuntime struct {
	cfg          PeerConfig
	cancel       context.CancelFunc
	connected    bool
	readded      bool
	syncDirty    bool
	syncErrSeq   uint64
	syncCh       chan struct{}
	hostname     string
	instanceID   string
	llmEnabled   bool
	lastError    string
	lastSyncAt   time.Time
	panes        []AggregatedPane
	metrics      *sysinfo.Metrics
	metricsAt    time.Time
	metricsStale bool
	metricsError string
}

// NodeSession identifies a tmux session on a specific socket.
type NodeSession struct {
	Name   string `json:"name"`
	Socket string `json:"socket,omitempty"`
}

// NodeInfo describes a Hub or remote peer machine, its active session/pane counts,
// and its latest host resource usage (CPU, memory, disk, network).
type NodeInfo struct {
	Name           string           `json:"name"`
	Role           string           `json:"role"` // "hub" | "peer"
	BaseURL        string           `json:"base_url"`
	Hostname       string           `json:"hostname,omitempty"`
	Connected      bool             `json:"connected"`
	LLMEnabled     bool             `json:"llm_enabled"`
	SessionCount   int              `json:"session_count"`
	PaneCount      int              `json:"pane_count"`
	AttentionCount int              `json:"attention_count"`
	Sessions       []string         `json:"sessions,omitempty"`
	SessionDetails []NodeSession    `json:"session_details,omitempty"`
	LastError      string           `json:"last_error,omitempty"`
	LastSyncAt     time.Time        `json:"last_sync_at,omitempty"`
	Metrics        *sysinfo.Metrics `json:"metrics,omitempty"`
	MetricsStale   bool             `json:"metrics_stale,omitempty"`
	MetricsError   string           `json:"metrics_error,omitempty"`
}

type localWatcher interface {
	Snapshot() []detector.PaneState
	Subscribe() (chan detector.Event, func())
}

const defaultTerminalPingInterval = 25 * time.Second

var errSelfPeer = errors.New("peer endpoint resolves to local node")

// Aggregator combines local watcher panes with any number of remote rtd peers
// into a single unified view and transparently proxies terminal/API calls.
type Aggregator struct {
	localName            string
	instanceID           string
	watcher              localWatcher
	peersFile            string
	httpClient           *http.Client
	forwardClient        *http.Client
	wsDialer             *websocket.Dialer
	terminalPingInterval time.Duration
	syncRetryInterval    time.Duration
	syncPollInterval     time.Duration
	collector            *sysinfo.Collector

	mu               sync.RWMutex
	persistMu        sync.Mutex
	localLLMEnabled  bool
	selfPeer         *PeerConfig
	selfPeerExplicit bool
	peers            map[string]*peerRuntime
	removedPeers     map[string]struct{}
	subs             map[chan HubEvent]struct{}
	localSubs        map[chan HubEvent]struct{}
	ctx              context.Context
	onPeersChange    func([]PeerConfig) error
	onPeerDirChange  func([]PeerConfig, []string) error
	onPeerResolved   func()
	onRulesApplied   func()
	getClusterSnap   func() (store.ClusterSnapshot, error)
	applyClusterSnap func(store.ClusterSnapshot) (bool, error)
}

// SetLocalLLMEnabled records whether this node has an LLM classifier enabled.
func (a *Aggregator) SetLocalLLMEnabled(enabled bool) {
	a.mu.Lock()
	a.localLLMEnabled = enabled
	a.mu.Unlock()
}

func (a *Aggregator) isLocalLLMEnabled() bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.localLLMEnabled
}

func NewAggregator(localName string, watcher *detector.Watcher, peersFile string, clientTLS *tls.Config) *Aggregator {
	if localName == "" {
		localName = "local"
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if clientTLS != nil {
		transport.TLSClientConfig = clientTLS
	}
	dialer := *websocket.DefaultDialer
	if clientTLS != nil {
		dialer.TLSClientConfig = clientTLS
	}
	var lw localWatcher
	if watcher != nil {
		lw = watcher
	}
	return &Aggregator{
		localName:            localName,
		instanceID:           newHubEventID(),
		watcher:              lw,
		peersFile: peersFile,
		httpClient: &http.Client{
			Timeout:   15 * time.Second,
			Transport: transport,
		},
		forwardClient: &http.Client{
			Timeout:   0,
			Transport: transport,
		},
		wsDialer:             &dialer,
		terminalPingInterval: defaultTerminalPingInterval,
		collector:            sysinfo.NewCollector(),
		peers:                make(map[string]*peerRuntime),
		removedPeers:         make(map[string]struct{}),
		subs:      make(map[chan HubEvent]struct{}),
		localSubs: make(map[chan HubEvent]struct{}),
	}
}

// Start launches the local watcher event forwarder and connects to all configured peers.
// Startup peer loading is treated as bootstrap configuration so it does not advance
// the local cluster version before peer recovery completes, and honors any peer
// directory entries or tombstones already restored from SQLite.
func (a *Aggregator) Start(ctx context.Context, initialPeers []PeerConfig) error {
	a.ctx = ctx

	a.mu.RLock()
	restoredPeers := make(map[string]struct{}, len(a.peers))
	for name := range a.peers {
		restoredPeers[name] = struct{}{}
	}
	restoredRemoved := make(map[string]struct{}, len(a.removedPeers))
	for name := range a.removedPeers {
		restoredRemoved[name] = struct{}{}
	}
	a.mu.RUnlock()

	skipBootstrap := func(p PeerConfig) bool {
		name := sanitizePeerName(p.Name)
		if name == "" || name == a.localName {
			return true
		}
		if _, removed := restoredRemoved[name]; removed {
			return true
		}
		if _, exists := restoredPeers[name]; exists {
			return true
		}
		return false
	}

	// Load persisted peers file if present
	if a.peersFile != "" {
		if data, err := os.ReadFile(a.peersFile); err == nil && len(data) > 0 {
			var filePeers []PeerConfig
			if err := json.Unmarshal(data, &filePeers); err != nil {
				return fmt.Errorf("parse peers file %s: %w", a.peersFile, err)
			}
			for _, p := range filePeers {
				if skipBootstrap(p) {
					continue
				}
				_ = a.upsertPeerInternal(p, false, false)
			}
		} else if err != nil && !os.IsNotExist(err) {
			return err
		}
	}

	for _, p := range initialPeers {
		if skipBootstrap(p) {
			continue
		}
		if err := a.upsertPeerInternal(p, false, false); err != nil {
			log.Printf("[hub] invalid initial peer %q: %v", p.Name, err)
		}
	}

	// Forward local watcher events into the unified Hub broadcast
	go a.forwardLocalEvents(ctx)
	return nil
}

func (a *Aggregator) forwardLocalEvents(ctx context.Context) {
	if a.watcher == nil {
		return
	}
	ch, cancel := a.watcher.Subscribe()
	defer cancel()

	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-ch:
			switch ev.Type {
			case "snapshot":
				a.broadcast(HubEvent{
					Type:      "snapshot",
					Timestamp: ev.Timestamp,
					Panes:     a.Snapshot(),
				})
				a.broadcastLocal(HubEvent{
					Type:      "snapshot",
					Timestamp: ev.Timestamp,
					Panes:     a.LocalSnapshot(),
				})
			case "attention":
				if ev.Pane != nil {
					ap := AggregatedPane{
						PaneState:  *ev.Pane,
						Node:       a.localName,
						LLMEnabled: a.isLocalLLMEnabled(),
					}
					hubEv := HubEvent{
						Type:      "attention",
						EventID:   newHubEventID(),
						Timestamp: ev.Timestamp,
						Pane:      &ap,
					}
					a.broadcast(hubEv)
					a.broadcastLocal(hubEv)
				}
			case "new_text":
				if ev.Pane != nil {
					ap := AggregatedPane{
						PaneState:  *ev.Pane,
						Node:       a.localName,
						LLMEnabled: a.isLocalLLMEnabled(),
					}
					hubEv := HubEvent{
						Type:      "new_text",
						EventID:   newHubEventID(),
						Timestamp: ev.Timestamp,
						Pane:      &ap,
						Message:   ev.Message,
					}
					a.broadcast(hubEv)
					a.broadcastLocal(hubEv)
				}
			case "auto_handled":
				var ap *AggregatedPane
				if ev.Pane != nil {
					p := AggregatedPane{
						PaneState:  *ev.Pane,
						Node:       a.localName,
						LLMEnabled: a.isLocalLLMEnabled(),
					}
					ap = &p
				}
				hubEv := HubEvent{
					Type:      "auto_handled",
					EventID:   newHubEventID(),
					Timestamp: ev.Timestamp,
					Pane:      ap,
					Message:   "[" + a.localName + "] " + ev.Message,
				}
				a.broadcast(hubEv)
				a.broadcastLocal(hubEv)
			}
		}
	}
}

// ParsePeersFlag parses comma-separated specs like:
//
//	gpu1=http://100.64.0.2:7681?token=abc,dev2=http://100.64.0.3:7681?token=def
func ParsePeersFlag(raw string) ([]PeerConfig, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	var out []PeerConfig
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		var name, rawURL string
		if eq := strings.IndexByte(entry, '='); eq > 0 && !strings.HasPrefix(entry, "http://") && !strings.HasPrefix(entry, "https://") {
			name = strings.TrimSpace(entry[:eq])
			rawURL = strings.TrimSpace(entry[eq+1:])
		} else {
			rawURL = entry
		}
		u, err := url.Parse(rawURL)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return nil, fmt.Errorf("invalid peer URL %q", entry)
		}
		q := u.Query()
		token := q.Get("token")
		q.Del("token")
		u.RawQuery = q.Encode()
		u.Path = strings.TrimRight(u.Path, "/")
		if name == "" {
			name = u.Hostname()
		}
		out = append(out, PeerConfig{
			Name:    sanitizePeerName(name),
			BaseURL: u.String(),
			Token:   token,
		})
	}
	return out, nil
}

func sanitizePeerName(s string) string {
	s = strings.TrimSpace(s)
	s = strings.ReplaceAll(s, " ", "-")
	s = strings.ReplaceAll(s, ":", "-")
	s = strings.ReplaceAll(s, "/", "-")
	s = strings.ReplaceAll(s, "@", "")
	return s
}

// QualifyPeerPaneID prefixes a remote peer's pane ID with "@<peerName>/".
// "/" cannot appear in POSIX tmux socket names, avoiding collisions with local
// socket-qualified IDs such as "@work:%0".
func QualifyPeerPaneID(peerName, remotePaneID string) string {
	return "@" + peerName + "/" + remotePaneID
}

// SplitNodePaneID parses "@<peerName>/<remotePaneID>".
func SplitNodePaneID(id string) (peerName string, remotePaneID string, isRemote bool) {
	if !strings.HasPrefix(id, "@") {
		return "", id, false
	}
	rest := id[1:]
	idx := strings.IndexByte(rest, '/')
	if idx <= 0 || idx+1 >= len(rest) {
		return "", id, false
	}
	return rest[:idx], rest[idx+1:], true
}

// UpsertPeer adds or updates a remote rtd peer and starts its live /ws/events subscriber.
func (a *Aggregator) UpsertPeer(cfg PeerConfig, persist bool) error {
	return a.upsertPeerInternal(cfg, persist, true)
}

func (a *Aggregator) upsertPeerInternal(cfg PeerConfig, persist bool, notifyChange bool) error {
	cfg.Name = sanitizePeerName(cfg.Name)
	cfg.BaseURL = strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if cfg.Name == "" || cfg.Name == a.localName {
		return fmt.Errorf("invalid peer name %q", cfg.Name)
	}
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid peer base_url %q", cfg.BaseURL)
	}

	if notifyChange {
		a.persistMu.Lock()
		defer a.persistMu.Unlock()
	}

	a.mu.Lock()
	oldRT, hadOld := a.peers[cfg.Name]
	if hadOld && oldRT.cfg == cfg && oldRT.connected {
		var persistErr error
		if persist {
			persistErr = a.persistPeersLocked()
		}
		a.mu.Unlock()
		return persistErr
	}

	parentCtx := a.ctx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	peerCtx, cancel := context.WithCancel(parentCtx)

	rt := &peerRuntime{
		cfg:     cfg,
		cancel:  cancel,
		readded: notifyChange,
		syncCh:  make(chan struct{}, 1),
	}
	a.peers[cfg.Name] = rt
	_, wasRemoved := a.removedPeers[cfg.Name]
	if notifyChange && a.removedPeers != nil {
		delete(a.removedPeers, cfg.Name)
	}
	var persistErr error
	if persist {
		persistErr = a.persistPeersLocked()
	}
	cb := a.onPeersChange
	dirCB := a.onPeerDirChange
	var (
		peerSnap    []PeerConfig
		removedSnap []string
	)
	if notifyChange && persistErr == nil && (cb != nil || dirCB != nil) {
		peerSnap = a.exportPeerDirectoryLocked()
		removedSnap = a.exportRemovedPeersLocked()
	}
	a.mu.Unlock()

	var cbErr error
	if notifyChange && persistErr == nil {
		if cb != nil {
			cbErr = cb(peerSnap)
		}
		if cbErr == nil && dirCB != nil {
			cbErr = dirCB(peerSnap, removedSnap)
		}
	}
	if cbErr != nil {
		cancel()
		a.mu.Lock()
		if hadOld {
			a.peers[cfg.Name] = oldRT
		} else {
			delete(a.peers, cfg.Name)
		}
		if wasRemoved {
			if a.removedPeers == nil {
				a.removedPeers = make(map[string]struct{})
			}
			a.removedPeers[cfg.Name] = struct{}{}
		}
		if persist {
			_ = a.persistPeersLocked()
		}
		a.mu.Unlock()
		return cbErr
	}

	if hadOld && oldRT.cancel != nil {
		oldRT.cancel()
	}
	go a.runPeerLoop(peerCtx, rt)
	return persistErr
}

// RemovePeer disconnects and removes a remote rtd peer.
func (a *Aggregator) RemovePeer(name string) error {
	_, err := a.removePeerInternal(name, true, true)
	return err
}

func (a *Aggregator) removePeerInternal(name string, persist bool, notifyChange bool) (bool, error) {
	if notifyChange {
		a.persistMu.Lock()
	}
	a.mu.Lock()
	oldRT, hadOld := a.peers[name]
	removed := false
	if hadOld {
		delete(a.peers, name)
		removed = true
	}
	sanitized := sanitizePeerName(name)
	canonical := ""
	if hadOld && oldRT.hostname != "" {
		c := sanitizePeerName(oldRT.hostname)
		if c != "" && c != sanitized && !a.isSelfNodeName(c) {
			canonical = c
		}
	}
	_, wasRemoved := a.removedPeers[sanitized]
	_, wasCanonicalRemoved := a.removedPeers[canonical]
	if notifyChange {
		if sanitized != "" && !a.isSelfNodeName(sanitized) {
			if a.removedPeers == nil {
				a.removedPeers = make(map[string]struct{})
			}
			a.removedPeers[sanitized] = struct{}{}
		}
		if canonical != "" {
			if a.removedPeers == nil {
				a.removedPeers = make(map[string]struct{})
			}
			a.removedPeers[canonical] = struct{}{}
		}
	}
	var err error
	if persist {
		err = a.persistPeersLocked()
	}
	cb := a.onPeersChange
	dirCB := a.onPeerDirChange
	var (
		peerSnap    []PeerConfig
		removedSnap []string
	)
	if notifyChange && err == nil && (cb != nil || dirCB != nil) {
		peerSnap = a.exportPeerDirectoryLocked()
		removedSnap = a.exportRemovedPeersLocked()
	}
	a.mu.Unlock()

	if notifyChange {
		var cbErr error
		if err == nil {
			if cb != nil {
				cbErr = cb(peerSnap)
			}
			if cbErr == nil && dirCB != nil {
				cbErr = dirCB(peerSnap, removedSnap)
			}
		}
		if cbErr != nil {
			a.mu.Lock()
			if hadOld {
				a.peers[name] = oldRT
			}
			if !wasRemoved && sanitized != "" {
				delete(a.removedPeers, sanitized)
			}
			if !wasCanonicalRemoved && canonical != "" {
				delete(a.removedPeers, canonical)
			}
			if persist {
				_ = a.persistPeersLocked()
			}
			a.mu.Unlock()
			a.persistMu.Unlock()
			return false, cbErr
		}
		if hadOld && oldRT.cancel != nil {
			oldRT.cancel()
		}
		a.persistMu.Unlock()
		a.broadcast(HubEvent{
			Type:      "snapshot",
			Timestamp: time.Now(),
			Panes:     a.Snapshot(),
		})
		return removed, err
	}
	if hadOld && oldRT.cancel != nil {
		oldRT.cancel()
	}
	return removed, err
}

func (a *Aggregator) clearResolvedTombstone(ctx context.Context, rt *peerRuntime, canonical string) {
	if ctx.Err() != nil {
		return
	}
	a.persistMu.Lock()
	defer a.persistMu.Unlock()

	a.mu.Lock()
	cur, ok := a.peers[rt.cfg.Name]
	if !ok || cur != rt || ctx.Err() != nil {
		a.mu.Unlock()
		return
	}
	if _, still := a.removedPeers[canonical]; !still {
		a.mu.Unlock()
		return
	}
	delete(a.removedPeers, canonical)
	cb := a.onPeersChange
	dirCB := a.onPeerDirChange
	var (
		peerSnap    []PeerConfig
		removedSnap []string
	)
	if cb != nil || dirCB != nil {
		peerSnap = a.exportPeerDirectoryLocked()
		removedSnap = a.exportRemovedPeersLocked()
	}
	a.mu.Unlock()

	var cbErr error
	if cb != nil {
		cbErr = cb(peerSnap)
	}
	if cbErr == nil && dirCB != nil {
		cbErr = dirCB(peerSnap, removedSnap)
	}
	if cbErr != nil {
		log.Printf("[hub] clear canonical tombstone %q for re-added peer %q failed: %v", canonical, rt.cfg.Name, cbErr)
		a.mu.Lock()
		if a.removedPeers == nil {
			a.removedPeers = make(map[string]struct{})
		}
		a.removedPeers[canonical] = struct{}{}
		if cur, ok := a.peers[rt.cfg.Name]; ok && cur == rt {
			rt.readded = true
		}
		a.mu.Unlock()
	}
}

func (a *Aggregator) persistPeersLocked() error {
	if a.peersFile == "" {
		return nil
	}
	list := make([]PeerConfig, 0, len(a.peers))
	for _, rt := range a.peers {
		list = append(list, rt.cfg)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	data, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(a.peersFile, data, 0600)
}

func (a *Aggregator) ListPeers() []PeerStatus {
	a.mu.RLock()
	defer a.mu.RUnlock()
	out := make([]PeerStatus, 0, len(a.peers))
	for _, rt := range a.peers {
		out = append(out, PeerStatus{
			Name:       rt.cfg.Name,
			BaseURL:    rt.cfg.BaseURL,
			Hostname:   rt.hostname,
			Connected:  rt.connected,
			LLMEnabled: rt.llmEnabled,
			PaneCount:  len(rt.panes),
			LastError:  rt.lastError,
			LastSyncAt: rt.lastSyncAt,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// LocalMetrics returns the current host's resource usage snapshot.
func (a *Aggregator) LocalMetrics() sysinfo.Metrics {
	return a.collector.Sample()
}

func sortNodeSessions(details []NodeSession) {
	sort.Slice(details, func(i, j int) bool {
		if details[i].Name != details[j].Name {
			return details[i].Name < details[j].Name
		}
		return details[i].Socket < details[j].Socket
	})
}

func summarizePaneStates(panes []detector.PaneState) (sessionCount, paneCount, attentionCount int, sessions []string, details []NodeSession) {
	seen := make(map[string]struct{})
	for _, p := range panes {
		paneCount++
		if p.Status == detector.StatusNeedsAttention || p.Status == detector.StatusError {
			attentionCount++
		}
		if p.SessionName != "" {
			key := p.SocketName + "\x00" + p.SessionName
			if _, ok := seen[key]; !ok {
				seen[key] = struct{}{}
				sessions = append(sessions, p.SessionName)
				details = append(details, NodeSession{
					Name:   p.SessionName,
					Socket: p.SocketName,
				})
			}
		}
	}
	sort.Strings(sessions)
	sortNodeSessions(details)
	return len(seen), paneCount, attentionCount, sessions, details
}

func summarizeAggregatedPanes(panes []AggregatedPane) (sessionCount, paneCount, attentionCount int, sessions []string, details []NodeSession) {
	seen := make(map[string]struct{})
	for _, p := range panes {
		paneCount++
		if p.Status == detector.StatusNeedsAttention || p.Status == detector.StatusError {
			attentionCount++
		}
		if p.SessionName != "" {
			key := p.SocketName + "\x00" + p.SessionName
			if _, ok := seen[key]; !ok {
				seen[key] = struct{}{}
				sessions = append(sessions, p.SessionName)
				details = append(details, NodeSession{
					Name:   p.SessionName,
					Socket: p.SocketName,
				})
			}
		}
	}
	sort.Strings(sessions)
	sortNodeSessions(details)
	return len(seen), paneCount, attentionCount, sessions, details
}

// ListNodes returns the Hub local node plus all registered remote peer nodes,
// including session/pane counts and fresh host metrics (CPU, memory, disk, network).
func (a *Aggregator) ListNodes(ctx context.Context) []NodeInfo {
	localM := a.LocalMetrics()
	var localPanes []detector.PaneState
	if a.watcher != nil {
		localPanes = a.watcher.Snapshot()
	}
	ls, lp, la, lsess, ldetails := summarizePaneStates(localPanes)
	localNode := NodeInfo{
		Name:           a.localName,
		Role:           "hub",
		BaseURL:        "local",
		Hostname:       a.localName,
		Connected:      true,
		LLMEnabled:     a.isLocalLLMEnabled(),
		SessionCount:   ls,
		PaneCount:      lp,
		AttentionCount: la,
		Sessions:       lsess,
		SessionDetails: ldetails,
		LastSyncAt:     time.Now(),
		Metrics:        &localM,
	}

	type peerFetch struct {
		name    string
		baseURL string
		token   string
	}
	var toFetch []peerFetch
	now := time.Now()

	a.mu.RLock()
	for _, rt := range a.peers {
		if rt.connected && (rt.metrics == nil || now.Sub(rt.metricsAt) >= 4*time.Second) {
			toFetch = append(toFetch, peerFetch{
				name:    rt.cfg.Name,
				baseURL: rt.cfg.BaseURL,
				token:   rt.cfg.Token,
			})
		}
	}
	a.mu.RUnlock()

	if len(toFetch) > 0 {
		var wg sync.WaitGroup
		for _, pf := range toFetch {
			wg.Add(1)
			go func(pf peerFetch) {
				defer wg.Done()
				fctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				m, err := a.fetchPeerMetrics(fctx, pf.baseURL, pf.token)
				a.mu.Lock()
				if rt, ok := a.peers[pf.name]; ok {
					if err != nil {
						rt.metricsStale = true
						rt.metricsError = err.Error()
					} else {
						cp := m
						rt.metrics = &cp
						rt.metricsAt = time.Now()
						rt.metricsStale = false
						rt.metricsError = ""
					}
				}
				a.mu.Unlock()
			}(pf)
		}
		wg.Wait()
	}

	a.mu.RLock()
	peersOut := make([]NodeInfo, 0, len(a.peers))
	for _, rt := range a.peers {
		ps, pp, pa, psess, pdetails := summarizeAggregatedPanes(rt.panes)
		var mCopy *sysinfo.Metrics
		if rt.metrics != nil {
			cp := *rt.metrics
			mCopy = &cp
		}
		peersOut = append(peersOut, NodeInfo{
			Name:           rt.cfg.Name,
			Role:           "peer",
			BaseURL:        rt.cfg.BaseURL,
			Hostname:       rt.hostname,
			Connected:      rt.connected,
			LLMEnabled:     rt.llmEnabled,
			SessionCount:   ps,
			PaneCount:      pp,
			AttentionCount: pa,
			Sessions:       psess,
			SessionDetails: pdetails,
			LastError:      rt.lastError,
			LastSyncAt:     rt.lastSyncAt,
			Metrics:        mCopy,
			MetricsStale:   rt.metricsStale,
			MetricsError:   rt.metricsError,
		})
	}
	a.mu.RUnlock()

	sort.Slice(peersOut, func(i, j int) bool { return peersOut[i].Name < peersOut[j].Name })
	out := make([]NodeInfo, 0, 1+len(peersOut))
	out = append(out, localNode)
	out = append(out, peersOut...)
	return out
}

func (a *Aggregator) fetchPeerMetrics(ctx context.Context, baseURL, token string) (sysinfo.Metrics, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/api/metrics", nil)
	if err != nil {
		return sysinfo.Metrics{}, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := a.httpClient.Do(req)
	if err != nil {
		return sysinfo.Metrics{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return sysinfo.Metrics{}, fmt.Errorf("peer /api/metrics returned %d", resp.StatusCode)
	}
	var m sysinfo.Metrics
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&m); err != nil {
		return sysinfo.Metrics{}, err
	}
	return m, nil
}

// InstanceID returns the ephemeral per-process identifier used to detect self-referential peers.
func (a *Aggregator) InstanceID() string {
	return a.instanceID
}

func (a *Aggregator) runPeerLoop(ctx context.Context, rt *peerRuntime) {
	backoff := 2 * time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		err := a.connectPeerOnce(ctx, rt)
		if ctx.Err() != nil || errors.Is(err, errSelfPeer) {
			return
		}
		a.mu.Lock()
		rt.connected = false
		if err != nil {
			rt.lastError = err.Error()
		}
		a.mu.Unlock()

		a.broadcast(HubEvent{
			Type:      "snapshot",
			Timestamp: time.Now(),
			Panes:     a.Snapshot(),
		})

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			if backoff < 10*time.Second {
				backoff += 2 * time.Second
			}
		}
	}
}

func (a *Aggregator) connectPeerOnce(ctx context.Context, rt *peerRuntime) error {
	// Fetch health/hostname and LLM capability first
	if info, err := a.fetchPeerHealth(ctx, rt.cfg); err == nil {
		if (info.InstanceID != "" && info.InstanceID == a.instanceID) || a.isSelfNodeName(info.Hostname) {
			log.Printf("[hub] ignoring self-referential peer alias %q (%s -> node %q)", rt.cfg.Name, rt.cfg.BaseURL, info.Hostname)
			a.mu.Lock()
			if cur, ok := a.peers[rt.cfg.Name]; ok && cur == rt {
				delete(a.peers, rt.cfg.Name)
			}
			a.mu.Unlock()
			a.broadcast(HubEvent{
				Type:      "snapshot",
				Timestamp: time.Now(),
				Panes:     a.Snapshot(),
			})
			return errSelfPeer
		}
		a.mu.Lock()
		for otherName, other := range a.peers {
			if otherName == rt.cfg.Name || other == rt {
				continue
			}
			sameInstance := info.InstanceID != "" && other.instanceID != "" && other.instanceID == info.InstanceID
			sameHost := info.Hostname != "" && other.hostname != "" && sanitizePeerName(other.hostname) == sanitizePeerName(info.Hostname)
			if !sameInstance && !sameHost {
				continue
			}
			if other.connected || (!rt.connected && otherName < rt.cfg.Name) {
				if cur, ok := a.peers[rt.cfg.Name]; ok && cur == rt {
					delete(a.peers, rt.cfg.Name)
				}
				a.mu.Unlock()
				log.Printf("[hub] ignoring duplicate peer alias %q (%s -> node %q, already tracked as %q)", rt.cfg.Name, rt.cfg.BaseURL, info.Hostname, otherName)
				a.broadcast(HubEvent{
					Type:      "snapshot",
					Timestamp: time.Now(),
					Panes:     a.Snapshot(),
				})
				return errSelfPeer
			}
			if !other.connected {
				delete(a.peers, otherName)
				if other.cancel != nil {
					other.cancel()
				}
				log.Printf("[hub] replaced duplicate peer alias %q (%s -> node %q) with %q", otherName, other.cfg.BaseURL, info.Hostname, rt.cfg.Name)
			}
		}
		hostnameChanged := false
		if info.Hostname != "" && info.Hostname != rt.hostname {
			rt.hostname = info.Hostname
			hostnameChanged = true
		}
		if info.InstanceID != "" {
			rt.instanceID = info.InstanceID
		}
		rt.llmEnabled = info.LLMEnabled
		resolvedCB := a.onPeerResolved
		var clearCanonical string
		if rt.readded && info.Hostname != "" {
			c := sanitizePeerName(info.Hostname)
			if c != "" && !a.isSelfNodeName(c) {
				if _, tombstoned := a.removedPeers[c]; tombstoned {
					clearCanonical = c
				}
			}
			rt.readded = false
		}
		a.mu.Unlock()
		if clearCanonical != "" {
			go a.clearResolvedTombstone(ctx, rt, clearCanonical)
		}
		if hostnameChanged && resolvedCB != nil {
			go resolvedCB()
		}
	}

	wsURL, err := toWSURL(rt.cfg.BaseURL, "/ws/events?scope=local", rt.cfg.Token)
	if err != nil {
		return err
	}

	conn, _, err := a.wsDialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return err
	}
	defer conn.Close()

	a.mu.Lock()
	rt.connected = true
	rt.lastError = ""
	rt.lastSyncAt = time.Now()
	peerCfgCopy := rt.cfg
	hasClusterSync := a.getClusterSnap != nil && a.applyClusterSnap != nil
	if rt.syncCh == nil {
		rt.syncCh = make(chan struct{}, 1)
	}
	a.mu.Unlock()
	log.Printf("[hub] connected to peer %q (%s)", rt.cfg.Name, rt.cfg.BaseURL)

	syncCtx, cancelSync := context.WithCancel(ctx)
	var syncWG sync.WaitGroup
	if hasClusterSync {
		syncWG.Add(1)
		go func() {
			defer syncWG.Done()
			a.runPeerClusterSyncLoop(syncCtx, rt, peerCfgCopy)
		}()
	}
	defer func() {
		cancelSync()
		syncWG.Wait()
	}()

	connDone := make(chan struct{})
	defer close(connDone)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-connDone:
		}
	}()

	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var ev HubEvent
		if err := json.Unmarshal(msg, &ev); err != nil {
			continue
		}

		now := time.Now()
		switch ev.Type {
		case "snapshot":
			a.mu.RLock()
			peerLLM := rt.llmEnabled
			a.mu.RUnlock()
			mapped := make([]AggregatedPane, 0, len(ev.Panes))
			for _, p := range ev.Panes {
				if isRemoteAggregatedPane(p) {
					continue
				}
				mapped = append(mapped, a.qualifyPeerPane(rt.cfg.Name, p.PaneState, peerLLM || p.LLMEnabled))
			}
			a.mu.Lock()
			rt.panes = mapped
			rt.lastSyncAt = now
			a.mu.Unlock()

			a.broadcast(HubEvent{
				Type:      "snapshot",
				Timestamp: now,
				Panes:     a.Snapshot(),
			})
		case "attention":
			if ev.Pane != nil && !isRemoteAggregatedPane(*ev.Pane) {
				a.mu.RLock()
				peerLLM := rt.llmEnabled
				a.mu.RUnlock()
				evTS := ev.Timestamp
				if evTS.IsZero() {
					evTS = now
				}
				ap := a.qualifyPeerPane(rt.cfg.Name, ev.Pane.PaneState, peerLLM || ev.Pane.LLMEnabled)
				a.broadcast(HubEvent{
					Type:      "attention",
					EventID:   ev.EventID,
					Timestamp: evTS,
					Pane:      &ap,
				})
			}
		case "new_text":
			if ev.Pane != nil && !isRemoteAggregatedPane(*ev.Pane) {
				a.mu.RLock()
				peerLLM := rt.llmEnabled
				a.mu.RUnlock()
				evTS := ev.Timestamp
				if evTS.IsZero() {
					evTS = now
				}
				ap := a.qualifyPeerPane(rt.cfg.Name, ev.Pane.PaneState, peerLLM || ev.Pane.LLMEnabled)
				a.broadcast(HubEvent{
					Type:      "new_text",
					EventID:   ev.EventID,
					Timestamp: evTS,
					Pane:      &ap,
					Message:   ev.Message,
				})
			}
		case "auto_handled":
			var ap *AggregatedPane
			if ev.Pane != nil {
				if isRemoteAggregatedPane(*ev.Pane) {
					continue
				}
				a.mu.RLock()
				peerLLM := rt.llmEnabled
				a.mu.RUnlock()
				p := a.qualifyPeerPane(rt.cfg.Name, ev.Pane.PaneState, peerLLM || ev.Pane.LLMEnabled)
				ap = &p
			}
			evTS := ev.Timestamp
			if evTS.IsZero() {
				evTS = now
			}
			a.broadcast(HubEvent{
				Type:      "auto_handled",
				EventID:   ev.EventID,
				Timestamp: evTS,
				Pane:      ap,
				Message:   "[" + rt.cfg.Name + "] " + ev.Message,
			})
		}
	}
}

func isRemoteAggregatedPane(p AggregatedPane) bool {
	_, _, isRemote := SplitNodePaneID(p.PaneID)
	return isRemote
}

func (a *Aggregator) qualifyPeerPane(peerName string, p detector.PaneState, llmEnabled bool) AggregatedPane {
	cp := p
	cp.PaneID = QualifyPeerPaneID(peerName, p.PaneID)
	cp.Target = peerName + "/" + p.Target
	return AggregatedPane{
		PaneState:  cp,
		Node:       peerName,
		LLMEnabled: llmEnabled,
	}
}

type peerHealth struct {
	Hostname   string `json:"hostname"`
	InstanceID string `json:"instance_id,omitempty"`
	LLMEnabled bool   `json:"llm_enabled"`
}

func (a *Aggregator) fetchPeerHealth(ctx context.Context, cfg PeerConfig) (peerHealth, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, cfg.BaseURL+"/api/health", nil)
	if err != nil {
		return peerHealth{}, err
	}
	resp, err := a.httpClient.Do(req)
	if err != nil {
		return peerHealth{}, err
	}
	defer resp.Body.Close()
	var h peerHealth
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<14)).Decode(&h); err != nil {
		return peerHealth{}, err
	}
	return h, nil
}

// LocalSnapshot returns only local watcher panes, sorted by urgency.
func (a *Aggregator) LocalSnapshot() []AggregatedPane {
	if a.watcher == nil {
		return nil
	}
	local := a.watcher.Snapshot()
	llmEnabled := a.isLocalLLMEnabled()
	out := make([]AggregatedPane, 0, len(local))
	for _, p := range local {
		out = append(out, AggregatedPane{
			PaneState:  p,
			Node:       a.localName,
			LLMEnabled: llmEnabled,
		})
	}
	sortPanes(out)
	return out
}

// Snapshot returns the unified, urgency-sorted pane list across local + all connected remote peers.
func (a *Aggregator) Snapshot() []AggregatedPane {
	out := a.LocalSnapshot()

	a.mu.RLock()
	for _, rt := range a.peers {
		if rt.connected {
			out = append(out, rt.panes...)
		}
	}
	a.mu.RUnlock()

	sortPanes(out)
	return out
}

func sortPanes(out []AggregatedPane) {
	sort.Slice(out, func(i, j int) bool {
		pi := statusPriority(out[i].Status)
		pj := statusPriority(out[j].Status)
		if pi != pj {
			return pi < pj
		}
		if out[i].Node != out[j].Node {
			return out[i].Node < out[j].Node
		}
		if out[i].SessionName != out[j].SessionName {
			return out[i].SessionName < out[j].SessionName
		}
		if out[i].WindowIndex != out[j].WindowIndex {
			return out[i].WindowIndex < out[j].WindowIndex
		}
		return out[i].PaneIndex < out[j].PaneIndex
	})
}

func statusPriority(s detector.Status) int {
	switch s {
	case detector.StatusNeedsAttention:
		return 0
	case detector.StatusError:
		return 1
	case detector.StatusRunning:
		return 2
	default:
		return 3
	}
}

func (a *Aggregator) Subscribe() (chan HubEvent, func()) {
	ch := make(chan HubEvent, 32)
	a.mu.Lock()
	a.subs[ch] = struct{}{}
	a.mu.Unlock()
	return ch, func() {
		a.mu.Lock()
		delete(a.subs, ch)
		a.mu.Unlock()
	}
}

func (a *Aggregator) SubscribeLocal() (chan HubEvent, func()) {
	ch := make(chan HubEvent, 32)
	a.mu.Lock()
	a.localSubs[ch] = struct{}{}
	a.mu.Unlock()
	return ch, func() {
		a.mu.Lock()
		delete(a.localSubs, ch)
		a.mu.Unlock()
	}
}

func (a *Aggregator) broadcast(ev HubEvent) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	broadcastTo(a.subs, ev)
}

func (a *Aggregator) broadcastLocal(ev HubEvent) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	broadcastTo(a.localSubs, ev)
}

func broadcastTo(subs map[chan HubEvent]struct{}, ev HubEvent) {
	for ch := range subs {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (a *Aggregator) getPeerConfig(name string) (PeerConfig, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	rt, ok := a.peers[name]
	if !ok {
		return PeerConfig{}, false
	}
	return rt.cfg, true
}

// ForwardHTTP forwards a REST API request to a remote peer rtd node.
func (a *Aggregator) ForwardHTTP(ctx context.Context, peerName, method, pathWithQuery string, body []byte) (int, []byte, error) {
	cfg, ok := a.getPeerConfig(peerName)
	if !ok {
		return http.StatusNotFound, nil, fmt.Errorf("peer %q not found", peerName)
	}
	var bodyReader io.Reader
	if len(body) > 0 {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, cfg.BaseURL+pathWithQuery, bodyReader)
	if err != nil {
		return http.StatusBadGateway, nil, err
	}
	if cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+cfg.Token)
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	client := a.httpClient
	if isAnalyzeForward(method, pathWithQuery) {
		client = a.forwardClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return http.StatusBadGateway, nil, err
	}
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	return resp.StatusCode, respBytes, err
}

func isAnalyzeForward(method, pathWithQuery string) bool {
	if method != http.MethodPost {
		return false
	}
	pathOnly := pathWithQuery
	if idx := strings.IndexByte(pathOnly, '?'); idx >= 0 {
		pathOnly = pathOnly[:idx]
	}
	return strings.HasPrefix(pathOnly, "/api/panes/") && strings.HasSuffix(pathOnly, "/analyze")
}

// ProxyTerminalWS transparently bridges a client WebSocket to a remote peer's /ws/terminal.
func (a *Aggregator) ProxyTerminalWS(w http.ResponseWriter, r *http.Request, upgrader websocket.Upgrader, peerName, remotePaneID string) {
	cfg, ok := a.getPeerConfig(peerName)
	if !ok {
		http.Error(w, `{"error":"peer not found"}`, http.StatusNotFound)
		return
	}

	peerWSURL, err := toWSURL(cfg.BaseURL, "/ws/terminal?target="+url.QueryEscape(remotePaneID), cfg.Token)
	if err != nil {
		http.Error(w, `{"error":"invalid peer url"}`, http.StatusBadGateway)
		return
	}

	peerConn, _, err := a.wsDialer.DialContext(r.Context(), peerWSURL, nil)
	if err != nil {
		http.Error(w, `{"error":"failed to connect to peer terminal"}`, http.StatusBadGateway)
		return
	}
	defer peerConn.Close()

	clientConn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer clientConn.Close()

	var clientWriteMu sync.Mutex
	writeClient := func(mt int, data []byte) error {
		clientWriteMu.Lock()
		defer clientWriteMu.Unlock()
		_ = clientConn.SetWriteDeadline(time.Now().Add(10 * time.Second))
		return clientConn.WriteMessage(mt, data)
	}

	done := make(chan struct{}, 2)
	var wg sync.WaitGroup
	wg.Add(2)

	// peer -> client
	go func() {
		defer wg.Done()
		defer func() { done <- struct{}{} }()
		for {
			mt, data, err := peerConn.ReadMessage()
			if err != nil {
				return
			}
			if err := writeClient(mt, data); err != nil {
				return
			}
		}
	}()

	// client -> peer
	go func() {
		defer wg.Done()
		defer func() { done <- struct{}{} }()
		for {
			mt, data, err := clientConn.ReadMessage()
			if err != nil {
				return
			}
			if err := peerConn.WriteMessage(mt, data); err != nil {
				return
			}
		}
	}()

	defer func() {
		_ = peerConn.Close()
		_ = clientConn.Close()
		wg.Wait()
	}()

	interval := a.terminalPingInterval
	if interval <= 0 {
		interval = defaultTerminalPingInterval
	}
	pingTicker := time.NewTicker(interval)
	defer pingTicker.Stop()

	for {
		select {
		case <-done:
			return
		case <-pingTicker.C:
			if err := writeClient(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func toWSURL(baseURL, pathAndQuery, token string) (string, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	default:
		return "", fmt.Errorf("unsupported scheme %q", u.Scheme)
	}
	pq, err := url.Parse(pathAndQuery)
	if err != nil {
		return "", err
	}
	u.Path = strings.TrimRight(u.Path, "/") + pq.Path
	q := pq.Query()
	if token != "" {
		q.Set("token", token)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}
