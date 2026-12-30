package tmux

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// ServerManager automatically discovers and watches ALL live tmux servers on the host
// (or a single pinned server if socketName/socketPath is explicitly configured).
type ServerManager struct {
	bin        string
	pinnedName string
	pinnedPath string

	mu         sync.RWMutex
	hubs       map[string]*ControlHub // socketName -> ControlHub
	clients    map[string]*Client     // socketName -> Client
	onOutput   func(ControlOutputEvent)
	onTopology func(ControlTopologyEvent)
}

func NewServerManager(bin, pinnedSocketName, pinnedSocketPath string) *ServerManager {
	if bin == "" {
		bin = "tmux"
	}
	return &ServerManager{
		bin:        bin,
		pinnedName: pinnedSocketName,
		pinnedPath: pinnedSocketPath,
		hubs:       make(map[string]*ControlHub),
		clients:    make(map[string]*Client),
	}
}

func (m *ServerManager) SetHandlers(onOutput func(ControlOutputEvent), onTopology func(ControlTopologyEvent)) {
	m.mu.Lock()
	m.onOutput = onOutput
	m.onTopology = onTopology
	for sockName, hub := range m.hubs {
		m.bindHubHandlersLocked(sockName, hub)
	}
	m.mu.Unlock()
}

func (m *ServerManager) bindHubHandlersLocked(sockName string, hub *ControlHub) {
	onOut := m.onOutput
	onTopo := m.onTopology
	hub.SetHandlers(
		func(ev ControlOutputEvent) {
			ev.PaneID = QualifyPaneID(sockName, ev.PaneID)
			if onOut != nil {
				onOut(ev)
			}
		},
		func(ev ControlTopologyEvent) {
			if onTopo != nil {
				onTopo(ev)
			}
		},
	)
}

// DefaultSocketDir returns the directory where tmux stores its Unix sockets for the current user.
func DefaultSocketDir() string {
	base := os.Getenv("TMUX_TMPDIR")
	if base == "" {
		base = "/tmp"
	}
	return filepath.Join(base, fmt.Sprintf("tmux-%d", os.Getuid()))
}

// DiscoverLiveSockets scans the tmux socket directory and returns map[socketName]socketPath
// for all currently reachable Unix sockets (using a fast non-forking unix dial probe).
func DiscoverLiveSockets(dir string) map[string]string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return map[string]string{}
	}
	live := make(map[string]string)
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil || info.Mode()&os.ModeSocket == 0 {
			continue
		}
		fullPath := filepath.Join(dir, entry.Name())
		conn, err := net.DialTimeout("unix", fullPath, 200*time.Millisecond)
		if err != nil {
			// Stale / dead tmux socket file; skip without spawning tmux
			continue
		}
		_ = conn.Close()
		live[entry.Name()] = fullPath
	}
	return live
}

// QualifyPaneID produces a globally unique pane ID across multiple tmux servers.
// The "default" server keeps plain "%3" for clean display; other servers use "<socket>:%3".
func QualifyPaneID(socketName, rawPaneID string) string {
	if socketName == "" || socketName == "default" {
		return rawPaneID
	}
	return socketName + ":" + rawPaneID
}

// SplitPaneID splits a qualified pane ID into (socketName, rawPaneID).
func SplitPaneID(qualifiedID string) (string, string) {
	if idx := strings.IndexByte(qualifiedID, ':'); idx > 0 {
		return qualifiedID[:idx], qualifiedID[idx+1:]
	}
	return "default", qualifiedID
}

// DiscoverAndSync scans for live tmux servers, creates hubs for newly discovered ones,
// and cleans up hubs for servers that have exited.
func (m *ServerManager) DiscoverAndSync(ctx context.Context) []string {
	discovered := make(map[string]string)
	if m.pinnedPath != "" {
		name := filepath.Base(m.pinnedPath)
		discovered[name] = m.pinnedPath
	} else if m.pinnedName != "" {
		discovered[m.pinnedName] = ""
	} else {
		discovered = DiscoverLiveSockets(DefaultSocketDir())
	}

	m.mu.Lock()
	// Remove exited servers
	for name, hub := range m.hubs {
		if _, ok := discovered[name]; !ok {
			log.Printf("[rtd] tmux server %q exited, detaching", name)
			hub.CloseAll()
			delete(m.hubs, name)
			delete(m.clients, name)
		}
	}

	// Register newly discovered servers
	for name, sockPath := range discovered {
		if _, exists := m.hubs[name]; !exists {
			var tc *Client
			if sockPath != "" {
				tc = NewClient(m.bin, "", sockPath)
			} else {
				tc = NewClient(m.bin, name, "")
			}
			hub := NewControlHub(tc)
			m.bindHubHandlersLocked(name, hub)
			m.clients[name] = tc
			m.hubs[name] = hub
			log.Printf("[rtd] discovered tmux server %q", name)
		}
	}

	names := make([]string, 0, len(m.hubs))
	for name := range m.hubs {
		names = append(names, name)
	}
	m.mu.Unlock()

	sort.Strings(names)
	return names
}

// ActiveSockets returns the sorted names of currently watched tmux servers.
func (m *ServerManager) ActiveSockets() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.hubs))
	for name := range m.hubs {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// ListAllPanes discovers active tmux servers and returns all panes across all of them.
func (m *ServerManager) ListAllPanes(ctx context.Context) ([]Pane, error) {
	m.DiscoverAndSync(ctx)

	m.mu.RLock()
	snapshot := make(map[string]*ControlHub, len(m.hubs))
	for name, hub := range m.hubs {
		snapshot[name] = hub
	}
	m.mu.RUnlock()

	var all []Pane
	for sockName, hub := range snapshot {
		panes, err := hub.ListPanes(ctx)
		if err != nil {
			continue
		}
		for i := range panes {
			panes[i].SocketName = sockName
			panes[i].RawPaneID = panes[i].PaneID
			panes[i].PaneID = QualifyPaneID(sockName, panes[i].RawPaneID)
			if sockName != "default" {
				panes[i].Target = sockName + "/" + panes[i].Target
			}
		}
		all = append(all, panes...)
	}
	return all, nil
}

// SyncSessionsPerSocket ensures each discovered tmux server's ControlHub watches its active sessions.
func (m *ServerManager) SyncSessionsPerSocket(ctx context.Context, sessionsBySocket map[string][]string) {
	m.mu.RLock()
	snapshot := make(map[string]*ControlHub, len(m.hubs))
	for name, hub := range m.hubs {
		snapshot[name] = hub
	}
	m.mu.RUnlock()

	for sockName, hub := range snapshot {
		hub.SyncSessions(ctx, sessionsBySocket[sockName])
	}
}

func (m *ServerManager) resolveHub(qualifiedPaneID string) (*ControlHub, string, error) {
	qualified := strings.ContainsRune(qualifiedPaneID, ':')
	sockName, rawID := SplitPaneID(qualifiedPaneID)
	m.mu.RLock()
	defer m.mu.RUnlock()
	if hub, ok := m.hubs[sockName]; ok {
		return hub, rawID, nil
	}
	// If only one server is active and caller passed unqualified "%0", use it
	if !qualified && len(m.hubs) == 1 {
		for _, hub := range m.hubs {
			return hub, rawID, nil
		}
	}
	return nil, "", fmt.Errorf("tmux server %q not found", sockName)
}

func (m *ServerManager) CapturePane(ctx context.Context, qualifiedPaneID string, lines int, withANSI bool) (string, error) {
	hub, rawID, err := m.resolveHub(qualifiedPaneID)
	if err != nil {
		return "", err
	}
	return hub.CapturePane(ctx, rawID, lines, withANSI)
}

func (m *ServerManager) CapturePaneCursor(ctx context.Context, qualifiedPaneID string) (PaneCursor, error) {
	hub, rawID, err := m.resolveHub(qualifiedPaneID)
	if err != nil {
		return PaneCursor{}, err
	}
	return hub.CapturePaneCursor(ctx, rawID)
}

func (m *ServerManager) SendRawBytes(ctx context.Context, qualifiedPaneID string, data []byte) error {
	hub, rawID, err := m.resolveHub(qualifiedPaneID)
	if err != nil {
		return err
	}
	return hub.SendRawBytes(ctx, rawID, data)
}

func (m *ServerManager) SendText(ctx context.Context, qualifiedPaneID, text string, enter bool) error {
	hub, rawID, err := m.resolveHub(qualifiedPaneID)
	if err != nil {
		return err
	}
	return hub.SendText(ctx, rawID, text, enter)
}

func (m *ServerManager) SendSpecialKey(ctx context.Context, qualifiedPaneID, key string) error {
	hub, rawID, err := m.resolveHub(qualifiedPaneID)
	if err != nil {
		return err
	}
	return hub.SendSpecialKey(ctx, rawID, key)
}

func (m *ServerManager) ResizeWindow(ctx context.Context, qualifiedPaneID string, cols, rows int) error {
	hub, rawID, err := m.resolveHub(qualifiedPaneID)
	if err != nil {
		return err
	}
	return hub.ResizeWindow(ctx, rawID, cols, rows)
}

func (m *ServerManager) SubscribePaneOutput(qualifiedPaneID string) (chan []byte, func(), error) {
	hub, rawID, err := m.resolveHub(qualifiedPaneID)
	if err != nil {
		return nil, nil, err
	}
	ch, cancel := hub.SubscribePaneOutput(rawID)
	return ch, cancel, nil
}

func (m *ServerManager) SubscribeAndHydrate(ctx context.Context, qualifiedPaneID string, lines int, withANSI bool) (string, *PaneCursor, chan []byte, func(), error) {
	hub, rawID, err := m.resolveHub(qualifiedPaneID)
	if err != nil {
		return "", nil, nil, nil, err
	}
	return hub.SubscribeAndHydrate(ctx, rawID, lines, withANSI)
}

func (m *ServerManager) SubscribeAndHydrateOrdered(ctx context.Context, qualifiedPaneID, sessionName string, lines int, withANSI bool) (string, *PaneCursor, <-chan PaneStreamEvent, func(), func(), error) {
	hub, rawID, err := m.resolveHub(qualifiedPaneID)
	if err != nil {
		return "", nil, nil, nil, nil, err
	}
	return hub.SubscribeAndHydrateOrdered(ctx, rawID, sessionName, lines, withANSI)
}

// NewSession creates a session on the specified socket (or "default" / pinned server if empty).
func (m *ServerManager) NewSession(ctx context.Context, socketName, name, dir, command string) error {
	var tc *Client
	m.mu.RLock()
	if socketName != "" {
		tc = m.clients[socketName]
	} else if c, ok := m.clients["default"]; ok {
		tc = c
	} else {
		for _, c := range m.clients {
			tc = c
			break
		}
	}
	m.mu.RUnlock()

	if tc == nil {
		// No tmux server running yet — start one (respecting pinned flags if any)
		sock := socketName
		if sock == "" {
			sock = m.pinnedName
		}
		tc = NewClient(m.bin, sock, m.pinnedPath)
	}
	return tc.NewSession(ctx, name, dir, command)
}

// RenameSession never guesses between multiple non-default servers.
func (m *ServerManager) RenameSession(ctx context.Context, socketName, oldName, name string) error {
	m.mu.RLock()
	tc := m.clients[socketName]
	if socketName == "" {
		tc = m.clients["default"]
		if tc == nil && len(m.clients) == 1 {
			for _, c := range m.clients {
				tc = c
			}
		}
	}
	m.mu.RUnlock()
	if tc == nil {
		return fmt.Errorf("unknown or ambiguous tmux socket %q", socketName)
	}
	return tc.RenameSession(ctx, oldName, name)
}

// KillSession kills a session on the specified socket (or searches active sockets if empty).
func (m *ServerManager) KillSession(ctx context.Context, socketName, name string) error {
	m.mu.RLock()
	var targets []*Client
	if socketName != "" {
		if c, ok := m.clients[socketName]; ok {
			targets = append(targets, c)
		}
	} else {
		for _, c := range m.clients {
			targets = append(targets, c)
		}
	}
	m.mu.RUnlock()

	var lastErr error
	for _, tc := range targets {
		if err := tc.KillSession(ctx, name); err == nil {
			return nil
		} else {
			lastErr = err
		}
	}
	if lastErr != nil {
		return lastErr
	}
	return fmt.Errorf("session %q not found", name)
}

func (m *ServerManager) CloseAll() {
	m.mu.Lock()
	hubs := m.hubs
	m.hubs = make(map[string]*ControlHub)
	m.clients = make(map[string]*Client)
	m.mu.Unlock()
	for _, h := range hubs {
		h.CloseAll()
	}
}
