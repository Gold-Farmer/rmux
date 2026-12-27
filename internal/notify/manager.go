package notify

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/Gold-Farmer/rmux/internal/detector"
)

// AlertKind classifies why a notification was emitted.
const (
	KindNewText        = "new_text"
	KindNeedsAttention = "needs_attention"
	KindError          = "error"
	KindAutoHandled    = "auto_handled"
)

// Alert is a single self-contained notification item consumed by Web, iPad, macOS, or external clients.
type Alert struct {
	ID               string                 `json:"id"`
	Kind             string                 `json:"kind"` // new_text, needs_attention, error, auto_handled
	Node             string                 `json:"node"`
	PaneID           string                 `json:"pane_id"`
	Target           string                 `json:"target"`
	SessionName      string                 `json:"session_name"`
	Command          string                 `json:"current_command"`
	Title            string                 `json:"title"`
	Body             string                 `json:"body"`
	Reason           string                 `json:"reason,omitempty"`
	SuggestedActions []detector.QuickAction `json:"suggested_actions,omitempty"`
	CreatedAt        time.Time              `json:"created_at"`
	Acked            bool                   `json:"acked"`
	AckedAt          *time.Time             `json:"acked_at,omitempty"`
}

// Config controls which alerts are emitted and rate-limiting for new_text alerts.
type Config struct {
	NotifyOnNewText    bool   `json:"notify_on_new_text"`
	NotifyOnAttention  bool   `json:"notify_on_attention"`
	NotifyOnError      bool   `json:"notify_on_error"`
	NotifyOnAutoHandle bool   `json:"notify_on_auto_handle"`
	CooldownSeconds    int    `json:"cooldown_seconds"`
	MinNewChars        int    `json:"min_new_chars"`
	IgnoreSessionRegex string `json:"ignore_session_regex,omitempty"`
	OnlySessionRegex   string `json:"only_session_regex,omitempty"`
}

func DefaultConfig() Config {
	return Config{
		NotifyOnNewText:    true,
		NotifyOnAttention:  true,
		NotifyOnError:      true,
		NotifyOnAutoHandle: true,
		CooldownSeconds:    5,
		MinNewChars:        3,
	}
}

// PinnedSession represents a Hub-synced pinned tmux session shared across all clients.
type PinnedSession struct {
	Node     string    `json:"node,omitempty"`
	Socket   string    `json:"socket,omitempty"`
	Session  string    `json:"session"`
	PinnedAt time.Time `json:"pinned_at,omitempty"`
}

// StreamEvent is pushed over /ws/alerts and /api/alerts/stream (SSE).
type StreamEvent struct {
	Type        string          `json:"type"` // "init", "alert", "ack", "ack_all", "cleared", "config", "pins"
	Timestamp   time.Time       `json:"timestamp"`
	Alert       *Alert          `json:"alert,omitempty"`
	AlertID     string          `json:"alert_id,omitempty"`
	PaneID      string          `json:"pane_id,omitempty"`
	Alerts      []Alert         `json:"alerts,omitempty"`
	UnreadCount int             `json:"unread_count"`
	Config      *Config         `json:"config,omitempty"`
	Pins        []PinnedSession `json:"pins,omitempty"`
}

// MarshalJSON always includes "pins" (as [] rather than omitting or emitting null)
// on "init" and "pins" events so clients clear cached pins when none remain.
// Non-pin events omit "pins" when empty.
func (e StreamEvent) MarshalJSON() ([]byte, error) {
	type streamEventAlias StreamEvent
	if e.Type == "init" || e.Type == "pins" || len(e.Pins) > 0 {
		pins := e.Pins
		if pins == nil {
			pins = []PinnedSession{}
		}
		return json.Marshal(struct {
			streamEventAlias
			Pins []PinnedSession `json:"pins"`
		}{
			streamEventAlias: streamEventAlias(e),
			Pins:             pins,
		})
	}
	return json.Marshal(streamEventAlias(e))
}

// Manager is an independent notification store, rule filter, and pub/sub broadcaster.
type Manager struct {
	maxHistory int
	configFile string
	pinsFile   string

	mu          sync.RWMutex
	persistMu   sync.Mutex
	cfg         Config
	ignoreRe    *regexp.Regexp
	onlyRe      *regexp.Regexp
	alerts      []Alert
	pins        []PinnedSession
	lastNewText map[string]time.Time // paneID -> last new_text alert timestamp
	subs        map[chan StreamEvent]struct{}
	onChange    func(section string, value any) error
}

func (m *Manager) SetOnChange(fn func(section string, value any) error) {
	m.mu.Lock()
	m.onChange = fn
	m.mu.Unlock()
}

// ApplySnapshot loads persisted or replicated notify_config, pins, and alerts
// into memory without triggering onChange, and broadcasts updated state to subscribers.
func (m *Manager) ApplySnapshot(cfgRaw, pinsRaw, alertsRaw []byte) {
	var (
		hasCfg    bool
		loadedCfg Config
		ignoreRe  *regexp.Regexp
		onlyRe    *regexp.Regexp
	)
	if len(cfgRaw) > 0 {
		var cfg Config
		if err := json.Unmarshal(cfgRaw, &cfg); err == nil {
			if cfg.CooldownSeconds < 0 {
				cfg.CooldownSeconds = 0
			}
			if cfg.MinNewChars < 1 {
				cfg.MinNewChars = 1
			}
			var compileErr error
			if strings.TrimSpace(cfg.IgnoreSessionRegex) != "" {
				ignoreRe, compileErr = regexp.Compile(cfg.IgnoreSessionRegex)
			}
			if compileErr == nil && strings.TrimSpace(cfg.OnlySessionRegex) != "" {
				onlyRe, compileErr = regexp.Compile(cfg.OnlySessionRegex)
			}
			if compileErr == nil {
				hasCfg = true
				loadedCfg = cfg
			}
		}
	}

	var (
		hasPins    bool
		loadedPins []PinnedSession
	)
	if len(pinsRaw) > 0 {
		var rawPins []PinnedSession
		if err := json.Unmarshal(pinsRaw, &rawPins); err == nil {
			seen := make(map[string]struct{}, len(rawPins))
			next := make([]PinnedSession, 0, len(rawPins))
			for _, p := range rawPins {
				np, ok := normalizePin(p)
				if !ok {
					continue
				}
				k := pinKey(np.Node, np.Socket, np.Session)
				if _, dup := seen[k]; dup {
					continue
				}
				seen[k] = struct{}{}
				next = append(next, np)
			}
			hasPins = true
			loadedPins = next
		}
	}

	var (
		hasAlerts    bool
		loadedAlerts []Alert
	)
	if len(alertsRaw) > 0 {
		var rawAlerts []Alert
		if err := json.Unmarshal(alertsRaw, &rawAlerts); err == nil {
			if len(rawAlerts) > m.maxHistory {
				rawAlerts = rawAlerts[:m.maxHistory]
			}
			hasAlerts = true
			loadedAlerts = rawAlerts
		}
	}

	m.mu.Lock()
	var cfgChanged, pinsChanged, alertsChanged bool
	if hasCfg {
		cfgChanged = m.cfg != loadedCfg
		m.cfg = loadedCfg
		m.ignoreRe = ignoreRe
		m.onlyRe = onlyRe
	}
	if hasPins {
		pinsChanged = !pinsEqual(m.pins, loadedPins)
		m.pins = loadedPins
	}
	if hasAlerts {
		alertsChanged = !alertsEqual(m.alerts, loadedAlerts)
		m.alerts = loadedAlerts
	}
	if alertsChanged || pinsChanged || cfgChanged {
		now := time.Now()
		unread := m.unreadCountLocked()
		cfgCopy := m.cfg
		switch {
		case alertsChanged:
			alertsCopy := make([]Alert, len(m.alerts))
			copy(alertsCopy, m.alerts)
			pinsCopy := make([]PinnedSession, len(m.pins))
			copy(pinsCopy, m.pins)
			m.broadcastLocked(StreamEvent{
				Type:        "init",
				Timestamp:   now,
				Alerts:      alertsCopy,
				UnreadCount: unread,
				Config:      &cfgCopy,
				Pins:        pinsCopy,
			})
		case pinsChanged:
			pinsCopy := make([]PinnedSession, len(m.pins))
			copy(pinsCopy, m.pins)
			ev := StreamEvent{
				Type:        "pins",
				Timestamp:   now,
				UnreadCount: unread,
				Pins:        pinsCopy,
			}
			if cfgChanged {
				ev.Config = &cfgCopy
			}
			m.broadcastLocked(ev)
		case cfgChanged:
			m.broadcastLocked(StreamEvent{
				Type:        "config",
				Timestamp:   now,
				UnreadCount: unread,
				Config:      &cfgCopy,
			})
		}
	}
	m.mu.Unlock()
}

func pinsEqual(a, b []PinnedSession) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Node != b[i].Node ||
			a[i].Socket != b[i].Socket ||
			a[i].Session != b[i].Session ||
			!a[i].PinnedAt.Equal(b[i].PinnedAt) {
			return false
		}
	}
	return true
}

func alertsEqual(a, b []Alert) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	if len(a) != len(b) {
		return false
	}
	aj, errA := json.Marshal(a)
	bj, errB := json.Marshal(b)
	if errA != nil || errB != nil {
		return false
	}
	return bytes.Equal(aj, bj)
}

func NewManager(maxHistory int, configFile string) (*Manager, error) {
	return NewManagerWithPins(maxHistory, configFile, "")
}

func NewManagerWithPins(maxHistory int, configFile, pinsFile string) (*Manager, error) {
	if maxHistory <= 0 {
		maxHistory = 200
	}
	m := &Manager{
		maxHistory:  maxHistory,
		configFile:  configFile,
		pinsFile:    pinsFile,
		cfg:         DefaultConfig(),
		lastNewText: make(map[string]time.Time),
		subs:        make(map[chan StreamEvent]struct{}),
	}
	if configFile != "" {
		if data, err := os.ReadFile(configFile); err == nil && len(data) > 0 {
			var loaded Config
			if err := json.Unmarshal(data, &loaded); err != nil {
				return nil, fmt.Errorf("parse notify config %s: %w", configFile, err)
			}
			if err := m.applyConfig(loaded, false); err != nil {
				return nil, err
			}
		} else if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
	}
	if pinsFile != "" {
		loaded, err := LoadPinsFile(pinsFile)
		if err != nil {
			return nil, err
		}
		m.pins = loaded
	}
	return m, nil
}

// LoadPinsFile reads, normalizes, and deduplicates pinned sessions from a JSON file.
// Missing or empty files return (nil, nil).
func LoadPinsFile(pinsFile string) ([]PinnedSession, error) {
	if pinsFile == "" {
		return nil, nil
	}
	data, err := os.ReadFile(pinsFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	if len(data) == 0 {
		return nil, nil
	}
	var loaded []PinnedSession
	if err := json.Unmarshal(data, &loaded); err != nil {
		return nil, fmt.Errorf("parse pins file %s: %w", pinsFile, err)
	}
	seen := make(map[string]struct{}, len(loaded))
	var pins []PinnedSession
	for _, p := range loaded {
		np, ok := normalizePin(p)
		if !ok {
			continue
		}
		k := pinKey(np.Node, np.Socket, np.Session)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		pins = append(pins, np)
	}
	return pins, nil
}

func normalizePin(p PinnedSession) (PinnedSession, bool) {
	p.Node = strings.TrimSpace(p.Node)
	if p.Socket == "" {
		p.Socket = "default"
	}
	if strings.TrimSpace(p.Session) == "" {
		return PinnedSession{}, false
	}
	return p, true
}

func pinKey(node, socket, session string) string {
	s := socket
	if s == "" {
		s = "default"
	}
	return strings.TrimSpace(node) + "\x00" + s + "\x00" + session
}

func (m *Manager) persistPinsLocked(pins []PinnedSession) error {
	if m.pinsFile == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(m.pinsFile), 0700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(pins, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal pins: %w", err)
	}
	tmp := m.pinsFile + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		return err
	}
	return os.Rename(tmp, m.pinsFile)
}

func (m *Manager) ListPins() []PinnedSession {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]PinnedSession, len(m.pins))
	copy(out, m.pins)
	return out
}

func (m *Manager) PinSession(p PinnedSession) ([]PinnedSession, error) {
	np, ok := normalizePin(p)
	if !ok {
		return nil, fmt.Errorf("session name is required")
	}
	if np.PinnedAt.IsZero() {
		np.PinnedAt = time.Now()
	}
	key := pinKey(np.Node, np.Socket, np.Session)

	m.persistMu.Lock()
	defer m.persistMu.Unlock()

	m.mu.Lock()
	for _, existing := range m.pins {
		if pinKey(existing.Node, existing.Socket, existing.Session) == key {
			out := make([]PinnedSession, len(m.pins))
			copy(out, m.pins)
			m.mu.Unlock()
			return out, nil
		}
	}
	prevPins := m.pins
	next := make([]PinnedSession, len(m.pins)+1)
	copy(next, m.pins)
	next[len(m.pins)] = np
	if err := m.persistPinsLocked(next); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	m.pins = next
	out := make([]PinnedSession, len(m.pins))
	copy(out, m.pins)
	cb := m.onChange
	ev := StreamEvent{
		Type:        "pins",
		Timestamp:   time.Now(),
		UnreadCount: m.unreadCountLocked(),
		Pins:        out,
	}
	if cb == nil {
		m.broadcastLocked(ev)
	}
	m.mu.Unlock()
	if cb != nil {
		if err := cb("pins", out); err != nil {
			m.mu.Lock()
			m.pins = prevPins
			_ = m.persistPinsLocked(prevPins)
			m.mu.Unlock()
			return nil, err
		}
		m.mu.Lock()
		m.broadcastLocked(ev)
		m.mu.Unlock()
	}
	return out, nil
}

func (m *Manager) UnpinSession(node, socket, session string) ([]PinnedSession, error) {
	if strings.TrimSpace(session) == "" {
		return nil, fmt.Errorf("session name is required")
	}
	key := pinKey(node, socket, session)

	m.persistMu.Lock()
	defer m.persistMu.Unlock()

	m.mu.Lock()
	idx := -1
	for i, existing := range m.pins {
		if pinKey(existing.Node, existing.Socket, existing.Session) == key {
			idx = i
			break
		}
	}
	if idx < 0 {
		out := make([]PinnedSession, len(m.pins))
		copy(out, m.pins)
		m.mu.Unlock()
		return out, nil
	}
	prevPins := m.pins
	next := make([]PinnedSession, 0, len(m.pins)-1)
	next = append(next, m.pins[:idx]...)
	next = append(next, m.pins[idx+1:]...)
	if err := m.persistPinsLocked(next); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	m.pins = next
	out := make([]PinnedSession, len(m.pins))
	copy(out, m.pins)
	cb := m.onChange
	ev := StreamEvent{
		Type:        "pins",
		Timestamp:   time.Now(),
		UnreadCount: m.unreadCountLocked(),
		Pins:        out,
	}
	if cb == nil {
		m.broadcastLocked(ev)
	}
	m.mu.Unlock()
	if cb != nil {
		if err := cb("pins", out); err != nil {
			m.mu.Lock()
			m.pins = prevPins
			_ = m.persistPinsLocked(prevPins)
			m.mu.Unlock()
			return nil, err
		}
		m.mu.Lock()
		m.broadcastLocked(ev)
		m.mu.Unlock()
	}
	return out, nil
}

func (m *Manager) GetConfig() Config {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cfg
}

func (m *Manager) UpdateConfig(cfg Config) error {
	return m.applyConfig(cfg, true)
}

func (m *Manager) applyConfig(cfg Config, persist bool) error {
	if cfg.CooldownSeconds < 0 {
		cfg.CooldownSeconds = 0
	}
	if cfg.MinNewChars < 1 {
		cfg.MinNewChars = 1
	}

	var ignoreRe, onlyRe *regexp.Regexp
	var err error
	if strings.TrimSpace(cfg.IgnoreSessionRegex) != "" {
		if ignoreRe, err = regexp.Compile(cfg.IgnoreSessionRegex); err != nil {
			return fmt.Errorf("invalid ignore_session_regex: %w", err)
		}
	}
	if strings.TrimSpace(cfg.OnlySessionRegex) != "" {
		if onlyRe, err = regexp.Compile(cfg.OnlySessionRegex); err != nil {
			return fmt.Errorf("invalid only_session_regex: %w", err)
		}
	}

	if persist {
		m.persistMu.Lock()
		defer m.persistMu.Unlock()
	}

	m.mu.Lock()
	if persist && m.configFile != "" {
		data, err := json.MarshalIndent(cfg, "", "  ")
		if err != nil {
			m.mu.Unlock()
			return fmt.Errorf("marshal notify config: %w", err)
		}
		if err := os.WriteFile(m.configFile, data, 0644); err != nil {
			m.mu.Unlock()
			return err
		}
	}
	prevCfg, prevIgnore, prevOnly := m.cfg, m.ignoreRe, m.onlyRe
	m.cfg = cfg
	m.ignoreRe = ignoreRe
	m.onlyRe = onlyRe
	unread := m.unreadCountLocked()
	cb := m.onChange
	var ev StreamEvent
	if persist {
		cfgCopy := cfg
		ev = StreamEvent{
			Type:        "config",
			Timestamp:   time.Now(),
			UnreadCount: unread,
			Config:      &cfgCopy,
		}
		if cb == nil {
			m.broadcastLocked(ev)
		}
	}
	m.mu.Unlock()
	if persist && cb != nil {
		if cbErr := cb("notify_config", cfg); cbErr != nil {
			m.mu.Lock()
			m.cfg = prevCfg
			m.ignoreRe = prevIgnore
			m.onlyRe = prevOnly
			if m.configFile != "" {
				if data, merr := json.MarshalIndent(prevCfg, "", "  "); merr == nil {
					_ = os.WriteFile(m.configFile, data, 0644)
				}
			}
			m.mu.Unlock()
			return cbErr
		}
		m.mu.Lock()
		m.broadcastLocked(ev)
		m.mu.Unlock()
	}
	return nil
}

// Publish evaluates the alert against the current notification policy, stores it, and broadcasts it.
// Returns (alert, true) if emitted, or (zero, false) if filtered/rate-limited.
func (m *Manager) Publish(a Alert) (Alert, bool) {
	now := time.Now()
	if a.CreatedAt.IsZero() {
		a.CreatedAt = now
	}
	if a.ID == "" {
		a.ID = newAlertID()
	}

	m.persistMu.Lock()
	defer m.persistMu.Unlock()

	m.mu.Lock()
	// Deduplicate alerts sharing a stable event ID across replicated snapshots and forwarded WS events.
	for _, existing := range m.alerts {
		if existing.ID == a.ID {
			m.mu.Unlock()
			return existing, false
		}
	}
	// Filter by kind toggle
	switch a.Kind {
	case KindNewText:
		if !m.cfg.NotifyOnNewText {
			m.mu.Unlock()
			return Alert{}, false
		}
		if len(strings.TrimSpace(a.Body)) < m.cfg.MinNewChars {
			m.mu.Unlock()
			return Alert{}, false
		}
		if m.cfg.CooldownSeconds > 0 {
			if last, ok := m.lastNewText[a.PaneID]; ok && now.Sub(last) < time.Duration(m.cfg.CooldownSeconds)*time.Second {
				m.mu.Unlock()
				return Alert{}, false
			}
		}
	case KindNeedsAttention:
		if !m.cfg.NotifyOnAttention {
			m.mu.Unlock()
			return Alert{}, false
		}
	case KindError:
		if !m.cfg.NotifyOnError {
			m.mu.Unlock()
			return Alert{}, false
		}
	case KindAutoHandled:
		if !m.cfg.NotifyOnAutoHandle {
			m.mu.Unlock()
			return Alert{}, false
		}
	}

	// Filter by session regexes
	if a.SessionName != "" {
		if m.ignoreRe != nil && m.ignoreRe.MatchString(a.SessionName) {
			m.mu.Unlock()
			return Alert{}, false
		}
		if m.onlyRe != nil && !m.onlyRe.MatchString(a.SessionName) {
			m.mu.Unlock()
			return Alert{}, false
		}
	}

	prevLast, hadPrevLast := m.lastNewText[a.PaneID]
	if a.Kind == KindNewText {
		m.lastNewText[a.PaneID] = now
	}

	// Prepend newest alert first
	prevAlerts := m.alerts
	m.alerts = append([]Alert{a}, m.alerts...)
	if len(m.alerts) > m.maxHistory {
		m.alerts = m.alerts[:m.maxHistory]
	}
	unread := m.unreadCountLocked()
	cp := a
	cb := m.onChange
	var alertsCopy []Alert
	if cb != nil {
		alertsCopy = make([]Alert, len(m.alerts))
		copy(alertsCopy, m.alerts)
	}
	ev := StreamEvent{
		Type:        "alert",
		Timestamp:   now,
		Alert:       &cp,
		UnreadCount: unread,
	}
	if cb == nil {
		m.broadcastLocked(ev)
	}
	m.mu.Unlock()
	if cb != nil {
		if err := cb("alerts", alertsCopy); err != nil {
			log.Printf("[notify] persist alert %s failed: %v", a.ID, err)
			m.mu.Lock()
			m.alerts = prevAlerts
			if a.Kind == KindNewText {
				if hadPrevLast {
					m.lastNewText[a.PaneID] = prevLast
				} else {
					delete(m.lastNewText, a.PaneID)
				}
			}
			m.mu.Unlock()
			return Alert{}, false
		}
		m.mu.Lock()
		m.broadcastLocked(ev)
		m.mu.Unlock()
	}
	return a, true
}

func (m *Manager) List(unreadOnly bool, limit int) ([]Alert, int) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if limit <= 0 {
		limit = 50
	}
	return m.listLocked(unreadOnly, limit)
}

func (m *Manager) listLocked(unreadOnly bool, limit int) ([]Alert, int) {
	unread := m.unreadCountLocked()
	if limit <= 0 || limit > m.maxHistory {
		limit = m.maxHistory
	}
	out := make([]Alert, 0, min(limit, len(m.alerts)))
	for _, a := range m.alerts {
		if unreadOnly && a.Acked {
			continue
		}
		out = append(out, a)
		if len(out) >= limit {
			break
		}
	}
	return out, unread
}

func (m *Manager) Ack(id string) (bool, error) {
	now := time.Now()
	m.persistMu.Lock()
	defer m.persistMu.Unlock()
	m.mu.Lock()
	prevAlerts := append([]Alert(nil), m.alerts...)
	found := false
	for i := range m.alerts {
		if m.alerts[i].ID == id {
			m.alerts[i].Acked = true
			m.alerts[i].AckedAt = &now
			found = true
			break
		}
	}
	unread := m.unreadCountLocked()
	cb := m.onChange
	var alertsCopy []Alert
	var ev StreamEvent
	if found {
		if cb != nil {
			alertsCopy = make([]Alert, len(m.alerts))
			copy(alertsCopy, m.alerts)
		}
		ev = StreamEvent{
			Type:        "ack",
			Timestamp:   now,
			AlertID:     id,
			UnreadCount: unread,
		}
		if cb == nil {
			m.broadcastLocked(ev)
		}
	}
	m.mu.Unlock()
	if found && cb != nil {
		if err := cb("alerts", alertsCopy); err != nil {
			m.mu.Lock()
			m.alerts = prevAlerts
			m.mu.Unlock()
			return false, err
		}
		m.mu.Lock()
		m.broadcastLocked(ev)
		m.mu.Unlock()
	}
	return found, nil
}

// AckAll marks all alerts (or only alerts for paneID if non-empty) as acknowledged.
func (m *Manager) AckAll(paneID string) (int, error) {
	now := time.Now()
	m.persistMu.Lock()
	defer m.persistMu.Unlock()
	m.mu.Lock()
	prevAlerts := append([]Alert(nil), m.alerts...)
	count := 0
	for i := range m.alerts {
		if m.alerts[i].Acked {
			continue
		}
		if paneID != "" && m.alerts[i].PaneID != paneID {
			continue
		}
		m.alerts[i].Acked = true
		m.alerts[i].AckedAt = &now
		count++
	}
	unread := m.unreadCountLocked()
	cb := m.onChange
	var alertsCopy []Alert
	var ev StreamEvent
	if count > 0 {
		if cb != nil {
			alertsCopy = make([]Alert, len(m.alerts))
			copy(alertsCopy, m.alerts)
		}
		ev = StreamEvent{
			Type:        "ack_all",
			Timestamp:   now,
			PaneID:      paneID,
			UnreadCount: unread,
		}
		if cb == nil {
			m.broadcastLocked(ev)
		}
	}
	m.mu.Unlock()
	if count > 0 && cb != nil {
		if err := cb("alerts", alertsCopy); err != nil {
			m.mu.Lock()
			m.alerts = prevAlerts
			m.mu.Unlock()
			return 0, err
		}
		m.mu.Lock()
		m.broadcastLocked(ev)
		m.mu.Unlock()
	}
	return count, nil
}

func (m *Manager) Clear() error {
	m.persistMu.Lock()
	defer m.persistMu.Unlock()
	m.mu.Lock()
	prevAlerts := m.alerts
	m.alerts = nil
	cb := m.onChange
	ev := StreamEvent{
		Type:        "cleared",
		Timestamp:   time.Now(),
		UnreadCount: 0,
	}
	if cb == nil {
		m.broadcastLocked(ev)
	}
	m.mu.Unlock()
	if cb != nil {
		if err := cb("alerts", []Alert{}); err != nil {
			m.mu.Lock()
			m.alerts = prevAlerts
			m.mu.Unlock()
			return err
		}
		m.mu.Lock()
		m.broadcastLocked(ev)
		m.mu.Unlock()
	}
	return nil
}

func (m *Manager) Subscribe() (chan StreamEvent, func()) {
	ch := make(chan StreamEvent, 32)
	m.mu.Lock()
	m.subs[ch] = struct{}{}
	m.mu.Unlock()
	return ch, func() {
		m.mu.Lock()
		delete(m.subs, ch)
		m.mu.Unlock()
	}
}

// SubscribeWithSnapshot atomically captures the current alert history, unread count, and config
// while registering the live subscriber channel so no concurrent event is duplicated or skipped
// across the init-to-stream boundary.
func (m *Manager) SubscribeWithSnapshot(limit int) ([]Alert, int, Config, []PinnedSession, chan StreamEvent, func()) {
	ch := make(chan StreamEvent, 32)
	m.mu.Lock()
	alerts, unread := m.listLocked(false, limit)
	cfg := m.cfg
	pins := make([]PinnedSession, len(m.pins))
	copy(pins, m.pins)
	m.subs[ch] = struct{}{}
	m.mu.Unlock()
	return alerts, unread, cfg, pins, ch, func() {
		m.mu.Lock()
		delete(m.subs, ch)
		m.mu.Unlock()
	}
}

func (m *Manager) unreadCountLocked() int {
	n := 0
	for _, a := range m.alerts {
		if !a.Acked {
			n++
		}
	}
	return n
}

func (m *Manager) broadcastLocked(ev StreamEvent) {
	for ch := range m.subs {
		select {
		case ch <- ev:
		default:
			// Drop slow subscriber and close its channel so SSE/WS handlers disconnect
			// and clients reconnect for a fresh authoritative init snapshot.
			delete(m.subs, ch)
			close(ch)
		}
	}
}

// DiffNewLines extracts newly added lines from curr compared to prev (tail-overlap matching).
func DiffNewLines(prev, curr []string) []string {
	if len(curr) == 0 {
		return nil
	}
	if len(prev) == 0 {
		return curr
	}
	// Find largest suffix of prev that matches a prefix of curr (rolling terminal scrollback)
	maxOverlap := min(len(prev), len(curr))
	for k := maxOverlap; k > 0; k-- {
		match := true
		for i := 0; i < k; i++ {
			if prev[len(prev)-k+i] != curr[i] {
				match = false
				break
			}
		}
		if match {
			if k == len(curr) {
				return nil
			}
			return curr[k:]
		}
	}
	// Fallback: return lines in curr that did not exist in prev
	prevSet := make(map[string]struct{}, len(prev))
	for _, l := range prev {
		prevSet[l] = struct{}{}
	}
	var added []string
	for _, l := range curr {
		if _, exists := prevSet[l]; !exists {
			added = append(added, l)
		}
	}
	return added
}

func newAlertID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "al_" + hex.EncodeToString(b)
}
