package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/notify"
	"github.com/Gold-Farmer/rmux/internal/store"
)

// SetOnPeersChange registers a callback invoked whenever peers are added or removed.
func (a *Aggregator) SetOnPeersChange(fn func([]PeerConfig)) {
	a.mu.Lock()
	a.onPeersChange = fn
	a.mu.Unlock()
}

// SetClusterSync configures callbacks used to read and apply versioned cluster state
// snapshots during peer handshakes and live replication.
func (a *Aggregator) SetClusterSync(
	getSnap func() (store.ClusterSnapshot, error),
	applySnap func(store.ClusterSnapshot) (bool, error),
) {
	a.mu.Lock()
	a.getClusterSnap = getSnap
	a.applyClusterSnap = applySnap
	a.mu.Unlock()
}

// ExportPeerConfigs returns a sorted copy of all configured remote peers.
func (a *Aggregator) ExportPeerConfigs() []PeerConfig {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.exportPeerConfigsLocked()
}

func (a *Aggregator) exportPeerConfigsLocked() []PeerConfig {
	list := make([]PeerConfig, 0, len(a.peers))
	for _, rt := range a.peers {
		list = append(list, rt.cfg)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	return list
}

// ApplyPeerConfigs reconciles the local peer map with peers (skipping self)
// without re-triggering onPeersChange.
func (a *Aggregator) ApplyPeerConfigs(peers []PeerConfig) {
	desired := make(map[string]PeerConfig, len(peers))
	for _, p := range peers {
		name := sanitizePeerName(p.Name)
		baseURL := strings.TrimRight(strings.TrimSpace(p.BaseURL), "/")
		if name == "" || name == a.localName || baseURL == "" {
			continue
		}
		p.Name = name
		p.BaseURL = baseURL
		desired[name] = p
	}

	a.mu.RLock()
	var toUpsert []PeerConfig
	for name, p := range desired {
		if old, exists := a.peers[name]; !exists || old.cfg != p {
			toUpsert = append(toUpsert, p)
		}
	}
	var toRemove []string
	for name := range a.peers {
		if _, keep := desired[name]; !keep {
			toRemove = append(toRemove, name)
		}
	}
	a.mu.RUnlock()

	for _, p := range toUpsert {
		_ = a.upsertPeerInternal(p, false, false)
	}
	removedAny := false
	for _, name := range toRemove {
		if removed, _ := a.removePeerInternal(name, false, false); removed {
			removedAny = true
		}
	}
	if removedAny {
		a.broadcast(HubEvent{
			Type:      "snapshot",
			Timestamp: time.Now(),
			Panes:     a.Snapshot(),
		})
	}
}

// ReplicateClusterState asynchronously pushes snap to all currently connected peers.
func (a *Aggregator) ReplicateClusterState(snap store.ClusterSnapshot) {
	if snap.Version == 0 {
		return
	}
	a.mu.RLock()
	parentCtx := a.ctx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	targets := make([]PeerConfig, 0, len(a.peers))
	for _, rt := range a.peers {
		if rt.connected {
			targets = append(targets, rt.cfg)
		}
	}
	a.mu.RUnlock()

	for _, cfg := range targets {
		go func(cfg PeerConfig) {
			ctx, cancel := context.WithTimeout(parentCtx, 3*time.Second)
			defer cancel()
			if err := a.pushClusterStateToPeer(ctx, cfg, snap); err != nil {
				log.Printf("[cluster] replicate v%d to peer %q failed: %v", snap.Version, cfg.Name, err)
			}
		}(cfg)
	}
}

func (a *Aggregator) syncClusterStateWithPeer(ctx context.Context, cfg PeerConfig) {
	a.mu.RLock()
	getSnap := a.getClusterSnap
	applySnap := a.applyClusterSnap
	a.mu.RUnlock()
	if getSnap == nil || applySnap == nil {
		return
	}

	sctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	localSnap, err := getSnap()
	if err != nil {
		return
	}
	peerSnap, err := a.fetchPeerClusterState(sctx, cfg)
	if err != nil {
		// Older peers without /api/cluster/state simply skip sync.
		return
	}

	peerNewer := peerSnap.Version > localSnap.Version ||
		(peerSnap.Version == localSnap.Version && peerSnap.Version > 0 && peerSnap.UpdatedAt.After(localSnap.UpdatedAt))
	if peerNewer {
		applied, err := applySnap(peerSnap)
		if err == nil && applied {
			log.Printf("[cluster] recovered cluster state v%d (origin=%s) from peer %q", peerSnap.Version, peerSnap.OriginNode, cfg.Name)
		}
		return
	}

	if localSnap.Version > peerSnap.Version {
		if err := a.pushClusterStateToPeer(sctx, cfg, localSnap); err != nil {
			log.Printf("[cluster] push v%d to peer %q failed: %v", localSnap.Version, cfg.Name, err)
		} else {
			log.Printf("[cluster] synced cluster state v%d to peer %q", localSnap.Version, cfg.Name)
		}
	}
}

func (a *Aggregator) fetchPeerClusterState(ctx context.Context, cfg PeerConfig) (store.ClusterSnapshot, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(cfg.BaseURL, "/")+"/api/cluster/state", nil)
	if err != nil {
		return store.ClusterSnapshot{}, err
	}
	if cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+cfg.Token)
	}
	resp, err := a.httpClient.Do(req)
	if err != nil {
		return store.ClusterSnapshot{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return store.ClusterSnapshot{}, fmt.Errorf("peer /api/cluster/state returned %d", resp.StatusCode)
	}
	var snap store.ClusterSnapshot
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&snap); err != nil {
		return store.ClusterSnapshot{}, err
	}
	return snap, nil
}

func (a *Aggregator) pushClusterStateToPeer(ctx context.Context, cfg PeerConfig, snap store.ClusterSnapshot) error {
	body, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(cfg.BaseURL, "/")+"/api/cluster/state", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+cfg.Token)
	}
	resp, err := a.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("peer POST /api/cluster/state returned %d", resp.StatusCode)
	}
	return nil
}

// WireClusterStore binds a local SQLite store to the Aggregator, RuleStore, and Notify Manager:
//   - Restores any existing SQLite snapshot into memory on startup.
//   - Persists every local mutation to SQLite (bumping version) and replicates to connected peers.
//   - Returns (getSnap, applySnap) callbacks for HTTP /api/cluster/state and peer handshakes.
func WireClusterStore(
	st *store.Store,
	localNode string,
	agg *Aggregator,
	rules *detector.RuleStore,
	notifier *notify.Manager,
) (
	getSnap func() (store.ClusterSnapshot, error),
	applySnap func(store.ClusterSnapshot) (bool, error),
) {
	applyInMemory := func(snap store.ClusterSnapshot) {
		if len(snap.Rules) > 0 && rules != nil {
			var loaded []detector.ActionRule
			if err := json.Unmarshal(snap.Rules, &loaded); err == nil {
				rules.ReplaceAll(loaded)
			}
		}
		if notifier != nil {
			notifier.ApplySnapshot(snap.NotifyConfig, snap.Pins, snap.Alerts)
		}
		if len(snap.Peers) > 0 && agg != nil {
			var loaded []PeerConfig
			if err := json.Unmarshal(snap.Peers, &loaded); err == nil {
				agg.ApplyPeerConfigs(loaded)
			}
		}
	}

	// Restore existing local SQLite snapshot on startup.
	if snap, err := st.LoadSnapshot(); err == nil && snap.Version > 0 {
		applyInMemory(snap)
		log.Printf("[cluster] loaded local SQLite state v%d (origin=%s) from %s", snap.Version, snap.OriginNode, st.Path())
	}

	saveAndReplicate := func(section string, value any) {
		snap, err := st.SaveSection(section, value, localNode)
		if err != nil {
			log.Printf("[cluster] save section %s error: %v", section, err)
			return
		}
		if agg != nil {
			agg.ReplicateClusterState(snap)
		}
	}

	if rules != nil {
		rules.SetOnChange(func(list []detector.ActionRule) {
			saveAndReplicate(store.SectionRules, list)
		})
	}
	if notifier != nil {
		notifier.SetOnChange(func(section string, value any) {
			saveAndReplicate(section, value)
		})
	}
	if agg != nil {
		agg.SetOnPeersChange(func(peers []PeerConfig) {
			saveAndReplicate(store.SectionPeers, peers)
		})
	}

	getSnap = func() (store.ClusterSnapshot, error) {
		return st.LoadSnapshot()
	}
	var applyMu sync.Mutex
	applySnap = func(incoming store.ClusterSnapshot) (bool, error) {
		applyMu.Lock()
		defer applyMu.Unlock()

		applied, next, err := st.ApplyRemoteSnapshot(incoming)
		if err != nil || !applied {
			return applied, err
		}
		applyInMemory(next)
		return true, nil
	}

	if agg != nil {
		agg.SetClusterSync(getSnap, applySnap)
	}
	return getSnap, applySnap
}
