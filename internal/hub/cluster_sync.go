package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/notify"
	"github.com/Gold-Farmer/rmux/internal/store"
)

// SetOnPeersChange registers a callback invoked whenever peers are added or removed.
func (a *Aggregator) SetOnPeersChange(fn func([]PeerConfig) error) {
	a.mu.Lock()
	a.onPeersChange = fn
	a.mu.Unlock()
}

// SetOnPeerDirectoryChange registers a callback invoked with the node-independent
// peer directory and explicit removed-peer tombstones whenever peers are added or removed.
func (a *Aggregator) SetOnPeerDirectoryChange(fn func(peers []PeerConfig, removed []string) error) {
	a.mu.Lock()
	a.onPeerDirChange = fn
	a.mu.Unlock()
}

// SetOnRulesApplied registers an optional callback invoked asynchronously whenever
// a replicated cluster snapshot changes the effective RuleStore rules.
func (a *Aggregator) SetOnRulesApplied(fn func()) {
	a.mu.Lock()
	a.onRulesApplied = fn
	a.mu.Unlock()
}

func (a *Aggregator) getOnRulesApplied() func() {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.onRulesApplied
}

// SetOnPeerResolved registers an optional callback invoked asynchronously when a
// remote peer's canonical hostname is learned or changes via /api/health.
func (a *Aggregator) SetOnPeerResolved(fn func()) {
	a.mu.Lock()
	a.onPeerResolved = fn
	a.mu.Unlock()
}

func (a *Aggregator) canonicalPeerNodeName(name string) string {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" || a.isSelfNodeName(trimmed) {
		return trimmed
	}
	san := sanitizePeerName(trimmed)
	a.mu.RLock()
	defer a.mu.RUnlock()
	if rt, ok := a.peers[trimmed]; ok && rt.hostname != "" {
		return rt.hostname
	}
	if rt, ok := a.peers[san]; ok && rt.hostname != "" {
		return rt.hostname
	}
	return trimmed
}

func (a *Aggregator) aliasForCanonicalNode(name string) string {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return ""
	}
	san := sanitizePeerName(trimmed)
	a.mu.RLock()
	defer a.mu.RUnlock()
	if _, exact := a.peers[trimmed]; exact {
		return trimmed
	}
	names := make([]string, 0, len(a.peers))
	for k := range a.peers {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		rt := a.peers[k]
		if rt.hostname != "" && (rt.hostname == trimmed || sanitizePeerName(rt.hostname) == san) {
			return k
		}
	}
	return trimmed
}

// SetSelfPeer records this node's own reachable connection metadata so replicated
// peer directories include the originating node when known.
func (a *Aggregator) SetSelfPeer(cfg PeerConfig) error {
	name := sanitizePeerName(cfg.Name)
	if name == "" {
		name = a.localName
	}
	if name != a.localName {
		return fmt.Errorf("self peer name %q does not match local node %q", name, a.localName)
	}
	cfg.Name = name
	cfg.BaseURL = strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid self peer base_url %q", cfg.BaseURL)
	}
	a.mu.Lock()
	cp := cfg
	a.selfPeer = &cp
	a.selfPeerExplicit = true
	a.mu.Unlock()
	return nil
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

// ExportPeerDirectory returns a sorted copy of remote peers plus selfPeer when known.
func (a *Aggregator) ExportPeerDirectory() []PeerConfig {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.exportPeerDirectoryLocked()
}

// ExportRemovedPeers returns a sorted copy of explicitly removed peer tombstones.
func (a *Aggregator) ExportRemovedPeers() []string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.exportRemovedPeersLocked()
}

func (a *Aggregator) exportPeerConfigsLocked() []PeerConfig {
	list := make([]PeerConfig, 0, len(a.peers))
	for _, rt := range a.peers {
		list = append(list, rt.cfg)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	return list
}

func (a *Aggregator) exportPeerDirectoryLocked() []PeerConfig {
	capHint := len(a.peers)
	if a.selfPeer != nil {
		capHint++
	}
	list := make([]PeerConfig, 0, capHint)
	for _, rt := range a.peers {
		cp := rt.cfg
		if rt.hostname != "" && sanitizePeerName(rt.hostname) != cp.Name {
			cp.NodeName = rt.hostname
		}
		list = append(list, cp)
	}
	if a.selfPeer != nil {
		list = append(list, *a.selfPeer)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	return list
}

func (a *Aggregator) isSelfNodeName(name string) bool {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return false
	}
	return trimmed == a.localName || sanitizePeerName(trimmed) == sanitizePeerName(a.localName)
}

func normalizePeerBaseURL(raw string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	u, err := url.Parse(trimmed)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return trimmed
	}
	u.Scheme = strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if (u.Scheme == "http" && port == "80") || (u.Scheme == "https" && port == "443") {
		port = ""
	}
	if port != "" {
		u.Host = host + ":" + port
	} else {
		u.Host = host
	}
	u.Path = strings.TrimRight(u.Path, "/")
	return u.String()
}

func samePeerConfig(a, b PeerConfig) bool {
	return a.Name == b.Name && a.BaseURL == b.BaseURL && a.Token == b.Token
}

func (a *Aggregator) isSelfPeerConfigLocked(p PeerConfig) bool {
	if a.isSelfNodeName(p.Name) || a.isSelfNodeName(p.NodeName) {
		return true
	}
	if a.selfPeer != nil && normalizePeerBaseURL(p.BaseURL) == normalizePeerBaseURL(a.selfPeer.BaseURL) {
		return true
	}
	return false
}

func (a *Aggregator) exportRemovedPeersLocked() []string {
	list := make([]string, 0, len(a.removedPeers))
	for name := range a.removedPeers {
		list = append(list, name)
	}
	sort.Strings(list)
	return list
}

// ApplyPeerConfigs strictly reconciles the local peer map with peers (skipping self)
// without re-triggering onPeersChange.
func (a *Aggregator) ApplyPeerConfigs(peers []PeerConfig) {
	a.reconcilePeerConfigs(peers, nil, false, true)
}

// ApplyPeerDirectory applies a replicated cluster peer directory and explicit
// removed-peer tombstones without dropping node-local connections that were not removed
// and without re-triggering peer mutation callbacks.
func (a *Aggregator) ApplyPeerDirectory(peers []PeerConfig, removed []string, hasRemoved bool) {
	a.reconcilePeerConfigs(peers, removed, hasRemoved, false)
}

func (a *Aggregator) reconcilePeerConfigs(peers []PeerConfig, removed []string, hasRemoved bool, strictRemove bool) {
	a.mu.Lock()
	var selfCandidate *PeerConfig
	desired := make(map[string]PeerConfig, len(peers))
	for _, p := range peers {
		name := sanitizePeerName(p.Name)
		baseURL := strings.TrimRight(strings.TrimSpace(p.BaseURL), "/")
		if name == "" || baseURL == "" {
			continue
		}
		p.Name = name
		p.BaseURL = baseURL
		if a.isSelfPeerConfigLocked(p) {
			cp := PeerConfig{
				Name:    a.localName,
				BaseURL: p.BaseURL,
				Token:   p.Token,
			}
			selfCandidate = &cp
			continue
		}
		desired[name] = p
	}

	desiredResolvedIDs := make(map[string]struct{}, len(desired))
	for name, p := range desired {
		desiredResolvedIDs[name] = struct{}{}
		if id := sanitizePeerName(p.NodeName); id != "" {
			desiredResolvedIDs[id] = struct{}{}
		}
	}

	var removedSet map[string]struct{}
	if hasRemoved {
		removedSet = make(map[string]struct{}, len(removed))
		for _, rawName := range removed {
			name := sanitizePeerName(rawName)
			if name == "" || a.isSelfNodeName(name) {
				continue
			}
			if _, keep := desired[name]; keep {
				continue
			}
			if _, keepID := desiredResolvedIDs[name]; keepID {
				continue
			}
			removedSet[name] = struct{}{}
		}
	}

	isRemovedPeer := func(name string, old *peerRuntime) bool {
		if !hasRemoved || len(removedSet) == 0 {
			return false
		}
		if _, drop := removedSet[name]; drop {
			return true
		}
		if id := sanitizePeerName(old.hostname); id != "" {
			if _, drop := removedSet[id]; drop {
				return true
			}
		}
		return false
	}

	if selfCandidate != nil && !a.selfPeerExplicit {
		a.selfPeer = selfCandidate
	}
	if hasRemoved {
		a.removedPeers = removedSet
	}

	// Build lookup maps of live, non-self, non-removed peers by resolved node identity
	// and normalized URL so an incoming directory entry under a node's canonical name
	// reconciles onto an existing alias instead of creating a duplicate connection.
	existingByID := make(map[string]string, len(a.peers))
	existingByURL := make(map[string]string, len(a.peers))
	existingNames := make([]string, 0, len(a.peers))
	for name := range a.peers {
		existingNames = append(existingNames, name)
	}
	sort.Strings(existingNames)
	for _, name := range existingNames {
		old := a.peers[name]
		if a.isSelfPeerConfigLocked(old.cfg) || a.isSelfNodeName(old.hostname) {
			continue
		}
		if isRemovedPeer(name, old) {
			continue
		}
		if id := sanitizePeerName(old.hostname); id != "" {
			if _, exists := existingByID[id]; !exists {
				existingByID[id] = name
			}
		}
		if normURL := normalizePeerBaseURL(old.cfg.BaseURL); normURL != "" {
			if _, exists := existingByURL[normURL]; !exists {
				existingByURL[normURL] = name
			}
		}
	}

	desiredNames := make([]string, 0, len(desired))
	for name := range desired {
		desiredNames = append(desiredNames, name)
	}
	sort.Strings(desiredNames)

	keptExisting := make(map[string]bool, len(desiredNames))
	seenID := make(map[string]string, len(desiredNames))
	seenURL := make(map[string]string, len(desiredNames))
	var toUpsert []PeerConfig

	resolvedID := func(name string, p PeerConfig) string {
		if id := sanitizePeerName(p.NodeName); id != "" {
			return id
		}
		return name
	}

	applyEntry := func(targetName, pID string, p PeerConfig, isExisting bool) {
		nodeName := p.NodeName
		p.Name = targetName
		p.NodeName = ""
		normURL := normalizePeerBaseURL(p.BaseURL)
		if isExisting {
			old := a.peers[targetName]
			keptExisting[targetName] = true
			if oldID := sanitizePeerName(old.hostname); oldID != "" {
				seenID[oldID] = targetName
			}
			if !samePeerConfig(old.cfg, p) {
				toUpsert = append(toUpsert, p)
			} else if nodeName != "" && old.hostname == "" {
				old.hostname = nodeName
			}
		} else {
			toUpsert = append(toUpsert, p)
		}
		if pID != "" {
			seenID[pID] = targetName
		}
		if normURL != "" {
			seenURL[normURL] = targetName
		}
	}

	// Pass 1: preserve exact key matches against existing non-self peers
	// unless that exact key is explicitly tombstoned. If an existing aliased
	// entry is explicitly present in desired, clear any lingering canonical
	// hostname tombstone so re-adding an alias does not self-destruct.
	remaining := make([]string, 0, len(desiredNames))
	for _, name := range desiredNames {
		p := desired[name]
		old, exists := a.peers[name]
		if !exists || a.isSelfPeerConfigLocked(old.cfg) || a.isSelfNodeName(old.hostname) {
			remaining = append(remaining, name)
			continue
		}
		if hasRemoved {
			if _, exactDrop := removedSet[name]; exactDrop {
				remaining = append(remaining, name)
				continue
			}
			if id := sanitizePeerName(old.hostname); id != "" {
				delete(removedSet, id)
			}
		}
		applyEntry(name, resolvedID(name, p), p, true)
	}

	// Pass 2: match remaining entries by resolved node identity or normalized URL.
	for _, name := range remaining {
		p := desired[name]
		pID := resolvedID(name, p)
		normURL := normalizePeerBaseURL(p.BaseURL)

		if target, ok := existingByID[pID]; ok && !keptExisting[target] {
			applyEntry(target, pID, p, true)
			continue
		}
		if target, ok := existingByURL[normURL]; ok && !keptExisting[target] {
			applyEntry(target, pID, p, true)
			continue
		}
		if _, dup := seenID[pID]; dup {
			continue
		}
		if _, dup := seenURL[normURL]; dup {
			continue
		}
		applyEntry(name, pID, p, false)
	}

	var toRemove []string
	for name, old := range a.peers {
		if a.isSelfPeerConfigLocked(old.cfg) || a.isSelfNodeName(old.hostname) {
			toRemove = append(toRemove, name)
			continue
		}
		if strictRemove {
			if !keptExisting[name] {
				toRemove = append(toRemove, name)
			}
		} else if isRemovedPeer(name, old) {
			toRemove = append(toRemove, name)
		}
	}
	a.mu.Unlock()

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
// Failed pushes mark the peer dirty so its live sync loop retries without requiring a reconnect.
func (a *Aggregator) ReplicateClusterState(snap store.ClusterSnapshot) {
	a.replicateToPeersExcept(snap, "")
}

func (a *Aggregator) replicateToPeersExcept(snap store.ClusterSnapshot, skipPeer string) {
	if snap.Version == 0 {
		return
	}
	a.mu.RLock()
	parentCtx := a.ctx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	type target struct {
		cfg PeerConfig
		rt  *peerRuntime
	}
	targets := make([]target, 0, len(a.peers))
	for _, rt := range a.peers {
		if rt.connected && (skipPeer == "" || rt.cfg.Name != skipPeer) {
			targets = append(targets, target{cfg: rt.cfg, rt: rt})
		}
	}
	a.mu.RUnlock()

	for _, t := range targets {
		go func(cfg PeerConfig, rt *peerRuntime) {
			ctx, cancel := context.WithTimeout(parentCtx, 3*time.Second)
			defer cancel()
			if err := a.pushClusterStateToPeer(ctx, cfg, snap); err != nil {
				log.Printf("[cluster] replicate v%d to peer %q failed (will retry): %v", snap.Version, cfg.Name, err)
				a.mu.Lock()
				rt.syncDirty = true
				rt.syncErrSeq++
				if rt.syncCh != nil {
					select {
					case rt.syncCh <- struct{}{}:
					default:
					}
				}
				a.mu.Unlock()
			}
		}(t.cfg, t.rt)
	}
}

func (a *Aggregator) runPeerClusterSyncLoop(ctx context.Context, rt *peerRuntime, cfg PeerConfig) {
	baseRetry := a.syncRetryInterval
	if baseRetry <= 0 {
		baseRetry = 2 * time.Second
	}
	pollInterval := a.syncPollInterval
	if pollInterval <= 0 {
		pollInterval = 15 * time.Second
	}
	const maxRetry = 30 * time.Second
	backoff := baseRetry

	attemptSync := func() {
		a.mu.RLock()
		beforeErrSeq := rt.syncErrSeq
		a.mu.RUnlock()

		err := a.syncClusterStateWithPeer(ctx, cfg)
		a.mu.Lock()
		if err != nil {
			rt.syncDirty = true
			if backoff < maxRetry {
				backoff *= 2
				if backoff > maxRetry {
					backoff = maxRetry
				}
			}
		} else if rt.syncErrSeq == beforeErrSeq {
			rt.syncDirty = false
			backoff = baseRetry
		}
		a.mu.Unlock()
	}

	attemptSync()

	for {
		a.mu.RLock()
		dirty := rt.syncDirty
		wait := backoff
		a.mu.RUnlock()

		if !dirty {
			pollTimer := time.NewTimer(pollInterval)
			select {
			case <-ctx.Done():
				pollTimer.Stop()
				return
			case <-rt.syncCh:
				pollTimer.Stop()
				continue
			case <-pollTimer.C:
			}
			if ctx.Err() != nil {
				return
			}
			attemptSync()
			continue
		}

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return
		}
		attemptSync()
	}
}

func (a *Aggregator) syncClusterStateWithPeer(ctx context.Context, cfg PeerConfig) error {
	a.mu.RLock()
	getSnap := a.getClusterSnap
	applySnap := a.applyClusterSnap
	a.mu.RUnlock()
	if getSnap == nil || applySnap == nil {
		return nil
	}

	sctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	localSnap, err := getSnap()
	if err != nil {
		return err
	}
	peerSnap, err := a.fetchPeerClusterState(sctx, cfg)
	if err != nil {
		return err
	}

	peerNewer := peerSnap.Version > localSnap.Version ||
		(peerSnap.Version == localSnap.Version && peerSnap.Version > 0 && peerSnap.UpdatedAt.After(localSnap.UpdatedAt))
	if peerNewer {
		applied, err := applySnap(peerSnap)
		if err != nil {
			return err
		}
		if applied {
			log.Printf("[cluster] recovered cluster state v%d (origin=%s) from peer %q", peerSnap.Version, peerSnap.OriginNode, cfg.Name)
			if nextSnap, err := getSnap(); err == nil {
				a.replicateToPeersExcept(nextSnap, cfg.Name)
			}
		}
		return nil
	}

	localNewer := localSnap.Version > peerSnap.Version ||
		(localSnap.Version == peerSnap.Version && localSnap.Version > 0 && localSnap.UpdatedAt.After(peerSnap.UpdatedAt))
	if localNewer {
		if err := a.pushClusterStateToPeer(sctx, cfg, localSnap); err != nil {
			log.Printf("[cluster] push v%d to peer %q failed: %v", localSnap.Version, cfg.Name, err)
			return err
		}
		log.Printf("[cluster] synced cluster state v%d to peer %q", localSnap.Version, cfg.Name)
	}
	return nil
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

func canonicalizeAlertsForCluster(alerts []notify.Alert, agg *Aggregator, localNode string) []notify.Alert {
	out := make([]notify.Alert, len(alerts))
	for i, a := range alerts {
		out[i] = canonicalizeAlert(a, agg, localNode)
	}
	return out
}

func canonicalizeAlert(a notify.Alert, agg *Aggregator, defaultNode string) notify.Alert {
	resolveCanonical := func(owner string) string {
		if agg != nil {
			return agg.canonicalPeerNodeName(owner)
		}
		return owner
	}
	if a.PaneID == "" {
		owner := strings.TrimSpace(a.Node)
		if owner == "" {
			owner = strings.TrimSpace(defaultNode)
		}
		if owner != "" {
			a.Node = resolveCanonical(owner)
		}
		return a
	}
	if targetNode, rawPaneID, isQualified := SplitNodePaneID(a.PaneID); isQualified {
		canonical := resolveCanonical(targetNode)
		a.Node = canonical
		if san := sanitizePeerName(canonical); san != "" {
			a.PaneID = QualifyPeerPaneID(san, rawPaneID)
		} else {
			a.PaneID = QualifyPeerPaneID(targetNode, rawPaneID)
		}
		return a
	}
	owner := strings.TrimSpace(a.Node)
	if owner == "" {
		owner = strings.TrimSpace(defaultNode)
	}
	if owner == "" {
		return a
	}
	canonical := resolveCanonical(owner)
	a.Node = canonical
	if sanitized := sanitizePeerName(canonical); sanitized != "" {
		a.PaneID = QualifyPeerPaneID(sanitized, a.PaneID)
	}
	return a
}

func canonicalizeAlertsRaw(raw json.RawMessage, originNode string, agg *Aggregator) json.RawMessage {
	if len(raw) == 0 {
		return raw
	}
	var alerts []notify.Alert
	if err := json.Unmarshal(raw, &alerts); err != nil {
		return raw
	}
	encoded, err := json.Marshal(canonicalizeAlertsForCluster(alerts, agg, originNode))
	if err != nil {
		return raw
	}
	return encoded
}

func localizeAlertsForNode(raw json.RawMessage, originNode, localNode string, agg *Aggregator) []byte {
	if len(raw) == 0 {
		return nil
	}
	var alerts []notify.Alert
	if err := json.Unmarshal(raw, &alerts); err != nil {
		return raw
	}
	localTrim := strings.TrimSpace(localNode)
	localSan := sanitizePeerName(localTrim)
	resolveDisplay := func(owner string) (string, bool) {
		if localTrim != "" && (owner == localTrim || sanitizePeerName(owner) == localSan) {
			return localTrim, true
		}
		if agg != nil {
			return agg.aliasForCanonicalNode(owner), false
		}
		return owner, false
	}
	for i, a := range alerts {
		if a.PaneID == "" {
			if owner := strings.TrimSpace(a.Node); owner != "" {
				a.Node, _ = resolveDisplay(owner)
			}
			alerts[i] = a
			continue
		}
		if targetNode, rawPaneID, isQualified := SplitNodePaneID(a.PaneID); isQualified {
			displayNode, isLocal := resolveDisplay(targetNode)
			a.Node = displayNode
			if isLocal {
				a.PaneID = rawPaneID
			} else if san := sanitizePeerName(displayNode); san != "" {
				a.PaneID = QualifyPeerPaneID(san, rawPaneID)
			} else {
				a.PaneID = QualifyPeerPaneID(targetNode, rawPaneID)
			}
		} else {
			owner := strings.TrimSpace(a.Node)
			if owner == "" {
				owner = strings.TrimSpace(originNode)
			}
			if owner != "" {
				displayNode, isLocal := resolveDisplay(owner)
				a.Node = displayNode
				if !isLocal {
					if san := sanitizePeerName(displayNode); san != "" {
						a.PaneID = QualifyPeerPaneID(san, a.PaneID)
					}
				}
			}
		}
		alerts[i] = a
	}
	encoded, err := json.Marshal(alerts)
	if err != nil {
		return raw
	}
	return encoded
}

func canonicalizePinsForCluster(pins []notify.PinnedSession, agg *Aggregator, localNode string) []notify.PinnedSession {
	out := make([]notify.PinnedSession, len(pins))
	localTrim := strings.TrimSpace(localNode)
	for i, p := range pins {
		owner := strings.TrimSpace(p.Node)
		if owner == "" {
			if localTrim != "" {
				p.Node = localTrim
			}
		} else if agg != nil {
			p.Node = agg.canonicalPeerNodeName(owner)
		}
		out[i] = p
	}
	return out
}

func canonicalizePinsRaw(raw json.RawMessage, originNode string, agg *Aggregator) json.RawMessage {
	if len(raw) == 0 {
		return raw
	}
	var pins []notify.PinnedSession
	if err := json.Unmarshal(raw, &pins); err != nil {
		return raw
	}
	encoded, err := json.Marshal(canonicalizePinsForCluster(pins, agg, originNode))
	if err != nil {
		return raw
	}
	return encoded
}

func localizePinsForNode(raw json.RawMessage, originNode, localNode string, agg *Aggregator) []byte {
	if len(raw) == 0 {
		return nil
	}
	var pins []notify.PinnedSession
	if err := json.Unmarshal(raw, &pins); err != nil {
		return raw
	}
	localTrim := strings.TrimSpace(localNode)
	localSan := sanitizePeerName(localTrim)
	for i, p := range pins {
		owner := strings.TrimSpace(p.Node)
		if owner == "" {
			owner = strings.TrimSpace(originNode)
		}
		if owner != "" {
			ownerSan := sanitizePeerName(owner)
			if localTrim != "" && (owner == localTrim || ownerSan == localSan) {
				p.Node = localTrim
			} else if agg != nil {
				p.Node = agg.aliasForCanonicalNode(owner)
			} else {
				p.Node = owner
			}
		}
		pins[i] = p
	}
	encoded, err := json.Marshal(pins)
	if err != nil {
		return raw
	}
	return encoded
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
	applyNotifyState := func(snap store.ClusterSnapshot) {
		if notifier != nil {
			localizedPins := localizePinsForNode(snap.Pins, snap.OriginNode, localNode, agg)
			localizedAlerts := localizeAlertsForNode(snap.Alerts, snap.OriginNode, localNode, agg)
			notifier.ApplySnapshot(snap.NotifyConfig, localizedPins, localizedAlerts)
		}
	}

	applyInMemory := func(snap store.ClusterSnapshot) bool {
		var rulesChanged bool
		if len(snap.Rules) > 0 && rules != nil {
			var loaded []detector.ActionRule
			if err := json.Unmarshal(snap.Rules, &loaded); err == nil {
				rulesChanged = rules.ReplaceAll(loaded)
			}
		}
		// Apply peer directory first so resolved peer hostnames are available
		// before translating pinned-session ownership into the receiver's namespace.
		if (len(snap.Peers) > 0 || len(snap.RemovedPeers) > 0) && agg != nil {
			var loaded []PeerConfig
			hasPeers := len(snap.Peers) > 0
			if hasPeers {
				if err := json.Unmarshal(snap.Peers, &loaded); err != nil {
					hasPeers = false
				}
			}
			var removed []string
			hasRemoved := len(snap.RemovedPeers) > 0
			if hasRemoved {
				if err := json.Unmarshal(snap.RemovedPeers, &removed); err != nil {
					hasRemoved = false
				}
			}
			if hasPeers || hasRemoved {
				agg.ApplyPeerDirectory(loaded, removed, hasRemoved)
			}
		}
		applyNotifyState(snap)
		return rulesChanged
	}

	// Restore existing local SQLite snapshot on startup.
	if snap, err := st.LoadSnapshot(); err == nil && snap.Version > 0 {
		applyInMemory(snap)
		log.Printf("[cluster] loaded local SQLite state v%d (origin=%s) from %s", snap.Version, snap.OriginNode, st.Path())
	}

	var applyMu sync.Mutex
	if agg != nil {
		agg.SetOnPeerResolved(func() {
			applyMu.Lock()
			snap, err := st.LoadSnapshot()
			if err != nil || snap.Version == 0 {
				applyMu.Unlock()
				return
			}
			// Only re-localize pins and alerts into the newly resolved peer namespace;
			// do not re-run peer directory reconciliation here.
			applyNotifyState(snap)
			applyMu.Unlock()
		})
	}
	saveSectionsAndReplicate := func(updates map[string]any) error {
		applyMu.Lock()
		defaults := make(map[string]any, 6)
		if rules != nil {
			defaults[store.SectionRules] = rules.List()
		}
		if notifier != nil {
			defaults[store.SectionNotifyConfig] = notifier.GetConfig()
			pins := notifier.ListPins()
			if pins == nil {
				pins = []notify.PinnedSession{}
			}
			defaults[store.SectionPins] = canonicalizePinsForCluster(pins, agg, localNode)
			alerts, _ := notifier.List(false, math.MaxInt)
			defaults[store.SectionAlerts] = canonicalizeAlertsForCluster(alerts, agg, localNode)
		}
		if agg != nil {
			defaults[store.SectionPeers] = agg.ExportPeerDirectory()
			defaults[store.SectionRemovedPeers] = agg.ExportRemovedPeers()
		}
		if rawPins, ok := updates[store.SectionPins]; ok {
			if pins, ok := rawPins.([]notify.PinnedSession); ok {
				updates[store.SectionPins] = canonicalizePinsForCluster(pins, agg, localNode)
			}
		}
		if rawAlerts, ok := updates[store.SectionAlerts]; ok {
			if alerts, ok := rawAlerts.([]notify.Alert); ok {
				updates[store.SectionAlerts] = canonicalizeAlertsForCluster(alerts, agg, localNode)
			}
		}

		snap, err := st.SaveSectionsWithDefaults(updates, defaults, localNode)
		if err != nil {
			applyMu.Unlock()
			log.Printf("[cluster] save sections error: %v", err)
			return fmt.Errorf("%w: %w", store.ErrPersist, err)
		}
		// Keep in-memory state aligned with the committed snapshot if a remote
		// apply ran right before we acquired applyMu.
		rulesChanged := applyInMemory(snap)
		applyMu.Unlock()

		if rulesChanged && agg != nil {
			if fn := agg.getOnRulesApplied(); fn != nil {
				go fn()
			}
		}
		if agg != nil {
			agg.ReplicateClusterState(snap)
		}
		return nil
	}

	if rules != nil {
		rules.SetOnChange(func(list []detector.ActionRule) error {
			return saveSectionsAndReplicate(map[string]any{store.SectionRules: list})
		})
	}
	if notifier != nil {
		notifier.SetOnChange(func(section string, value any) error {
			return saveSectionsAndReplicate(map[string]any{section: value})
		})
	}
	if agg != nil {
		agg.SetOnPeerDirectoryChange(func(peers []PeerConfig, removed []string) error {
			return saveSectionsAndReplicate(map[string]any{
				store.SectionPeers:        peers,
				store.SectionRemovedPeers: removed,
			})
		})
	}

	getSnap = func() (store.ClusterSnapshot, error) {
		return st.LoadSnapshot()
	}
	applySnap = func(incoming store.ClusterSnapshot) (bool, error) {
		applyMu.Lock()
		if len(incoming.Pins) > 0 {
			incoming.Pins = canonicalizePinsRaw(incoming.Pins, incoming.OriginNode, agg)
		}
		if len(incoming.Alerts) > 0 {
			incoming.Alerts = canonicalizeAlertsRaw(incoming.Alerts, incoming.OriginNode, agg)
		}
		applied, next, err := st.ApplyRemoteSnapshot(incoming)
		if err != nil || !applied {
			applyMu.Unlock()
			return applied, err
		}
		rulesChanged := applyInMemory(next)
		applyMu.Unlock()

		if rulesChanged && agg != nil {
			if fn := agg.getOnRulesApplied(); fn != nil {
				go fn()
			}
		}
		return true, nil
	}

	if agg != nil {
		agg.SetClusterSync(getSnap, applySnap)
	}
	return getSnap, applySnap
}
