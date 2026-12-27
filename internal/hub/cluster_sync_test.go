package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/notify"
	"github.com/Gold-Farmer/rmux/internal/store"
	"github.com/gorilla/websocket"
)

func TestApplyPeerConfigsReconcilesUpdatesAndRemovals(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	agg := NewAggregator("replica", nil, "", nil)
	agg.watcher = newFakeLocalWatcher()
	agg.ctx = ctx

	var cbCalls atomic.Int32
	agg.SetOnPeersChange(func([]PeerConfig) error {
		cbCalls.Add(1)
		return nil
	})

	sub, unsub := agg.Subscribe()
	defer unsub()

	// Seed runtime peer entries with cancelable contexts so we can verify cancellation.
	ctxA, cancelA := context.WithCancel(ctx)
	ctxB, cancelB := context.WithCancel(ctx)
	ctxKeep, cancelKeep := context.WithCancel(ctx)
	defer cancelA()
	defer cancelB()
	defer cancelKeep()

	rtKeep := &peerRuntime{
		cfg:    PeerConfig{Name: "peer-keep", BaseURL: "http://127.0.0.1:19000", Token: "tok-keep"},
		cancel: cancelKeep,
	}
	agg.peers["peer-a"] = &peerRuntime{
		cfg:    PeerConfig{Name: "peer-a", BaseURL: "http://127.0.0.1:19001", Token: "old-tok"},
		cancel: cancelA,
	}
	agg.peers["peer-b"] = &peerRuntime{
		cfg:    PeerConfig{Name: "peer-b", BaseURL: "http://127.0.0.1:19002", Token: "tok-b"},
		cancel: cancelB,
	}
	agg.peers["peer-keep"] = rtKeep

	// Reconcile: update peer-a URL/token, remove peer-b, keep peer-keep (with trailing slash),
	// add peer-c, and include self ("replica") which must be skipped.
	agg.ApplyPeerConfigs([]PeerConfig{
		{Name: "replica", BaseURL: "http://127.0.0.1:7681", Token: "self"},
		{Name: "peer-keep", BaseURL: "http://127.0.0.1:19000/", Token: "tok-keep"},
		{Name: "peer-a", BaseURL: "http://127.0.0.1:29001/", Token: "new-tok"},
		{Name: "peer-c", BaseURL: "http://127.0.0.1:19003", Token: "tok-c"},
	})

	if cbCalls.Load() != 0 {
		t.Fatalf("ApplyPeerConfigs must not trigger onPeersChange, got %d calls", cbCalls.Load())
	}
	if ctxA.Err() == nil {
		t.Fatalf("expected updated peer-a old context to be canceled")
	}
	if ctxB.Err() == nil {
		t.Fatalf("expected removed peer-b context to be canceled")
	}
	if ctxKeep.Err() != nil {
		t.Fatalf("expected unchanged peer-keep context to remain active, got %v", ctxKeep.Err())
	}

	got := agg.ExportPeerConfigs()
	want := []PeerConfig{
		{Name: "peer-a", BaseURL: "http://127.0.0.1:29001", Token: "new-tok"},
		{Name: "peer-c", BaseURL: "http://127.0.0.1:19003", Token: "tok-c"},
		{Name: "peer-keep", BaseURL: "http://127.0.0.1:19000", Token: "tok-keep"},
	}
	if len(got) != len(want) {
		t.Fatalf("ExportPeerConfigs = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("peer[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
	agg.mu.RLock()
	keptSame := agg.peers["peer-keep"] == rtKeep
	agg.mu.RUnlock()
	if !keptSame {
		t.Fatalf("unchanged peer-keep runtime was unexpectedly replaced")
	}

	select {
	case ev := <-sub:
		if ev.Type != "snapshot" {
			t.Fatalf("expected snapshot broadcast on peer removal, got %q", ev.Type)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for snapshot broadcast after peer removal")
	}

	// Empty list removes all remaining peers without firing onPeersChange.
	agg.ApplyPeerConfigs([]PeerConfig{})
	if got := agg.ExportPeerConfigs(); len(got) != 0 {
		t.Fatalf("expected all peers removed, got %+v", got)
	}
	if cbCalls.Load() != 0 {
		t.Fatalf("empty ApplyPeerConfigs triggered onPeersChange %d times", cbCalls.Load())
	}
}

func TestReplicatedPeerRemovalDoesNotResurrectOnLocalMutation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	agg := NewAggregator("replica", nil, "", nil)
	agg.watcher = newFakeLocalWatcher()
	agg.ctx = ctx
	_, applySnap := WireClusterStore(st, "replica", agg, nil, nil)

	// Replicate v1 with peer-old and peer-a.
	p1, _ := json.Marshal([]PeerConfig{
		{Name: "peer-old", BaseURL: "http://127.0.0.1:18001", Token: "old"},
		{Name: "peer-a", BaseURL: "http://127.0.0.1:18002", Token: "tok1"},
	})
	if applied, err := applySnap(store.ClusterSnapshot{
		Version:    1,
		UpdatedAt:  time.Now().UTC(),
		OriginNode: "hub",
		Peers:      p1,
	}); err != nil || !applied {
		t.Fatalf("applySnap v1 = (%v, %v)", applied, err)
	}

	// Replicate v2 removing peer-old (via RemovedPeers tombstone) and updating peer-a.
	p2, _ := json.Marshal([]PeerConfig{
		{Name: "peer-a", BaseURL: "http://127.0.0.1:28002", Token: "tok2"},
	})
	rem2, _ := json.Marshal([]string{"peer-old"})
	if applied, err := applySnap(store.ClusterSnapshot{
		Version:      2,
		UpdatedAt:    time.Now().UTC().Add(time.Second),
		OriginNode:   "hub",
		Peers:        p2,
		RemovedPeers: rem2,
	}); err != nil || !applied {
		t.Fatalf("applySnap v2 = (%v, %v)", applied, err)
	}

	// Now perform a local peer addition and confirm peer-old and stale peer-a are not resurrected.
	if err := agg.UpsertPeer(PeerConfig{Name: "peer-new", BaseURL: "http://127.0.0.1:18003", Token: "new"}, false); err != nil {
		t.Fatalf("UpsertPeer peer-new: %v", err)
	}
	snap, err := st.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	var saved []PeerConfig
	if err := json.Unmarshal(snap.Peers, &saved); err != nil {
		t.Fatalf("unmarshal saved peers: %v", err)
	}
	want := []PeerConfig{
		{Name: "peer-a", BaseURL: "http://127.0.0.1:28002", Token: "tok2"},
		{Name: "peer-new", BaseURL: "http://127.0.0.1:18003", Token: "new"},
	}
	if len(saved) != len(want) {
		t.Fatalf("saved peers = %+v, want %+v", saved, want)
	}
	for i := range want {
		if saved[i] != want[i] {
			t.Fatalf("saved[%d] = %+v, want %+v", i, saved[i], want[i])
		}
	}
}

func TestOnPeersChangePreservesMutationOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	agg := NewAggregator("hub", nil, "", nil)
	agg.watcher = newFakeLocalWatcher()
	agg.ctx = ctx

	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondEntered := make(chan struct{}, 1)

	var (
		mu       sync.Mutex
		observed [][]PeerConfig
		calls    int
	)
	agg.SetOnPeersChange(func(peers []PeerConfig) error {
		mu.Lock()
		calls++
		callNum := calls
		cp := append([]PeerConfig(nil), peers...)
		mu.Unlock()

		if callNum == 1 {
			close(firstEntered)
			<-releaseFirst
		} else {
			select {
			case secondEntered <- struct{}{}:
			default:
			}
		}

		mu.Lock()
		observed = append(observed, cp)
		mu.Unlock()
		return nil
	})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := agg.UpsertPeer(PeerConfig{Name: "peer-a", BaseURL: "http://127.0.0.1:19101"}, false); err != nil {
			t.Errorf("UpsertPeer peer-a: %v", err)
		}
	}()

	<-firstEntered

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := agg.UpsertPeer(PeerConfig{Name: "peer-b", BaseURL: "http://127.0.0.1:19102"}, false); err != nil {
			t.Errorf("UpsertPeer peer-b: %v", err)
		}
	}()

	select {
	case <-secondEntered:
		t.Fatalf("second onPeersChange ran before first finished")
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseFirst)
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(observed) != 2 || len(observed[0]) != 1 || len(observed[1]) != 2 {
		t.Fatalf("unexpected callback ordering: %+v", observed)
	}
}

func TestConcurrentClusterMutationsNeverLoseStateInSQLite(t *testing.T) {
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	rules, err := detector.NewRuleStore("")
	if err != nil {
		t.Fatalf("NewRuleStore: %v", err)
	}
	notifier, err := notify.NewManager(200, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	agg := NewAggregator("hub", nil, "", nil)
	WireClusterStore(st, "hub", agg, rules, notifier)

	const n = 16
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			if _, err := notifier.PinSession(notify.PinnedSession{
				Node:    "hub",
				Session: fmt.Sprintf("sess-%02d", i),
			}); err != nil {
				t.Errorf("PinSession(%d): %v", i, err)
			}
		}(i)
		go func(i int) {
			defer wg.Done()
			if err := rules.Upsert(detector.ActionRule{
				ID:      fmt.Sprintf("rule-%02d", i),
				Name:    fmt.Sprintf("r-%02d", i),
				Enabled: true,
				Pattern: fmt.Sprintf("pat-%02d", i),
				Action:  "ignore",
			}); err != nil {
				t.Errorf("Upsert(%d): %v", i, err)
			}
		}(i)
	}
	wg.Wait()

	snap, err := st.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	var savedPins []notify.PinnedSession
	if err := json.Unmarshal(snap.Pins, &savedPins); err != nil {
		t.Fatalf("unmarshal pins: %v", err)
	}
	if len(savedPins) != n {
		t.Fatalf("persisted pins = %d, want %d", len(savedPins), n)
	}
	var savedRules []detector.ActionRule
	if err := json.Unmarshal(snap.Rules, &savedRules); err != nil {
		t.Fatalf("unmarshal rules: %v", err)
	}
	if len(savedRules) != n {
		t.Fatalf("persisted rules = %d, want %d", len(savedRules), n)
	}
}

func TestApplySnapSerializesDBCommitAndInMemoryApplication(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	rules, err := detector.NewRuleStore("")
	if err != nil {
		t.Fatalf("NewRuleStore: %v", err)
	}
	notifier, err := notify.NewManager(200, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	agg := NewAggregator("replica", nil, "", nil)
	agg.watcher = newFakeLocalWatcher()
	agg.ctx = ctx

	_, applySnap := WireClusterStore(st, "replica", agg, rules, notifier)

	baseTime := time.Now().UTC()
	var version uint64
	for round := 0; round < 30; round++ {
		const burst = 8
		snaps := make([]store.ClusterSnapshot, burst)
		for i := 0; i < burst; i++ {
			version++
			v := version
			pinsRaw, _ := json.Marshal([]notify.PinnedSession{{
				Node:    "hub",
				Socket:  "default",
				Session: fmt.Sprintf("v-%d", v),
			}})
			rulesRaw, _ := json.Marshal([]detector.ActionRule{{
				ID:      fmt.Sprintf("rule-%d", v),
				Name:    fmt.Sprintf("name-%d", v),
				Enabled: true,
				Pattern: fmt.Sprintf("p-%d", v),
				Action:  "ignore",
			}})
			cfgRaw, _ := json.Marshal(notify.Config{
				NotifyOnAttention: true,
				CooldownSeconds:   int(v),
				MinNewChars:       1,
			})
			snaps[i] = store.ClusterSnapshot{
				Version:      v,
				UpdatedAt:    baseTime.Add(time.Duration(v) * time.Millisecond),
				OriginNode:   "hub",
				Pins:         pinsRaw,
				Rules:        rulesRaw,
				NotifyConfig: cfgRaw,
			}
		}

		// Launch overlapping out-of-order applySnap calls concurrently.
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := burst - 1; i >= 0; i-- {
			wg.Add(1)
			go func(snap store.ClusterSnapshot) {
				defer wg.Done()
				<-start
				if _, err := applySnap(snap); err != nil {
					t.Errorf("applySnap(v%d): %v", snap.Version, err)
				}
			}(snaps[i])
		}
		close(start)
		wg.Wait()

		dbSnap, err := st.LoadSnapshot()
		if err != nil {
			t.Fatalf("LoadSnapshot round %d: %v", round, err)
		}
		wantTag := fmt.Sprintf("v-%d", dbSnap.Version)
		wantRuleID := fmt.Sprintf("rule-%d", dbSnap.Version)

		gotPins := notifier.ListPins()
		if len(gotPins) != 1 || gotPins[0].Session != wantTag {
			t.Fatalf("round %d: in-memory pins=%+v disagree with DB v%d", round, gotPins, dbSnap.Version)
		}
		gotRules := rules.List()
		if len(gotRules) != 1 || gotRules[0].ID != wantRuleID {
			t.Fatalf("round %d: in-memory rules=%+v disagree with DB v%d", round, gotRules, dbSnap.Version)
		}
		if gotCfg := notifier.GetConfig(); gotCfg.CooldownSeconds != int(dbSnap.Version) {
			t.Fatalf("round %d: in-memory cooldown=%d disagrees with DB v%d", round, gotCfg.CooldownSeconds, dbSnap.Version)
		}

		// Re-sending the highest committed version must be rejected as already applied.
		applied, err := applySnap(snaps[burst-1])
		if err != nil || applied {
			t.Fatalf("round %d: re-applying v%d returned (applied=%v, err=%v), want (false, nil)", round, version, applied, err)
		}
	}
}

func TestBidirectionalPeerReplicationPreservesSenderConnection(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	openWired := func(name string) (*store.Store, *Aggregator, *notify.Manager, func(store.ClusterSnapshot) (bool, error)) {
		st, err := store.Open(":memory:")
		if err != nil {
			t.Fatalf("store.Open(%s): %v", name, err)
		}
		t.Cleanup(func() { _ = st.Close() })
		nm, err := notify.NewManager(50, "")
		if err != nil {
			t.Fatalf("NewManager(%s): %v", name, err)
		}
		ag := NewAggregator(name, nil, "", nil)
		ag.watcher = newFakeLocalWatcher()
		ag.ctx = ctx
		_, apply := WireClusterStore(st, name, ag, nil, nm)
		return st, ag, nm, apply
	}

	peerNames := func(ag *Aggregator) map[string]PeerConfig {
		m := map[string]PeerConfig{}
		for _, p := range ag.ExportPeerConfigs() {
			m[p.Name] = p
		}
		return m
	}

	// 1. Bidirectional A <-> B without advertise URLs.
	stA, aggA, _, applyA := openWired("node-a")
	stB, aggB, nmB, applyB := openWired("node-b")
	if err := aggA.Start(ctx, []PeerConfig{{Name: "node-b", BaseURL: "http://127.0.0.1:21002", Token: "tb"}}); err != nil {
		t.Fatalf("aggA.Start: %v", err)
	}
	if err := aggB.Start(ctx, []PeerConfig{{Name: "node-a", BaseURL: "http://127.0.0.1:21001", Token: "ta"}}); err != nil {
		t.Fatalf("aggB.Start: %v", err)
	}

	// A adds node-c; B receives v1 and MUST keep node-a while adding node-c.
	if err := aggA.UpsertPeer(PeerConfig{Name: "node-c", BaseURL: "http://127.0.0.1:21003", Token: "tc"}, false); err != nil {
		t.Fatalf("aggA.UpsertPeer node-c: %v", err)
	}
	v1, _ := stA.LoadSnapshot()
	if applied, err := applyB(v1); err != nil || !applied {
		t.Fatalf("applyB(v1) = (%v, %v)", applied, err)
	}
	gotB := peerNames(aggB)
	if _, ok := gotB["node-a"]; !ok {
		t.Fatalf("node-b dropped sender node-a: %+v", gotB)
	}
	if _, ok := gotB["node-c"]; !ok {
		t.Fatalf("node-b did not add node-c: %+v", gotB)
	}

	// B mutates pins -> v2 (OriginNode="node-b"); A receives v2 and MUST keep node-b and node-c.
	if _, err := nmB.PinSession(notify.PinnedSession{Node: "node-b", Session: "s1"}); err != nil {
		t.Fatalf("nmB.PinSession: %v", err)
	}
	v2, _ := stB.LoadSnapshot()
	if applied, err := applyA(v2); err != nil || !applied {
		t.Fatalf("applyA(v2) = (%v, %v)", applied, err)
	}
	gotA := peerNames(aggA)
	if _, ok := gotA["node-b"]; !ok {
		t.Fatalf("node-a dropped node-b after pin replication: %+v", gotA)
	}
	if _, ok := gotA["node-c"]; !ok {
		t.Fatalf("node-a dropped node-c after pin replication: %+v", gotA)
	}

	// A removes node-c -> B MUST remove node-c while keeping node-a.
	if err := aggA.RemovePeer("node-c"); err != nil {
		t.Fatalf("aggA.RemovePeer node-c: %v", err)
	}
	v3, _ := stA.LoadSnapshot()
	if applied, err := applyB(v3); err != nil || !applied {
		t.Fatalf("applyB(v3) = (%v, %v)", applied, err)
	}
	gotB = peerNames(aggB)
	if _, ok := gotB["node-a"]; !ok {
		t.Fatalf("node-b dropped node-a after removing node-c: %+v", gotB)
	}
	if _, ok := gotB["node-c"]; ok {
		t.Fatalf("node-b retained explicitly removed node-c: %+v", gotB)
	}

	// A re-adds node-c -> B MUST re-add node-c while keeping node-a.
	if err := aggA.UpsertPeer(PeerConfig{Name: "node-c", BaseURL: "http://127.0.0.1:31003", Token: "tc2"}, false); err != nil {
		t.Fatalf("aggA re-add node-c: %v", err)
	}
	v4, _ := stA.LoadSnapshot()
	if applied, err := applyB(v4); err != nil || !applied {
		t.Fatalf("applyB(v4) = (%v, %v)", applied, err)
	}
	gotB = peerNames(aggB)
	if gotB["node-c"].BaseURL != "http://127.0.0.1:31003" || gotB["node-c"].Token != "tc2" {
		t.Fatalf("node-b did not re-add updated node-c: %+v", gotB)
	}

	// 2. Three-node star without advertise URLs: H has {P1, P2}, P1 has {H}, P2 has {}.
	// Even after P2 mutates pins (changing OriginNode from H to P2), P1 MUST keep H!
	stH, aggH, _, _ := openWired("hub")
	_, aggP1, _, applyP1 := openWired("p1")
	stP2, aggP2, nmP2, applyP2 := openWired("p2")
	_ = aggH.Start(ctx, []PeerConfig{
		{Name: "p1", BaseURL: "http://127.0.0.1:22001"},
		{Name: "p2", BaseURL: "http://127.0.0.1:22002"},
	})
	_ = aggP1.Start(ctx, []PeerConfig{{Name: "hub", BaseURL: "http://127.0.0.1:22000"}})
	_ = aggP2.Start(ctx, nil)

	_ = aggH.UpsertPeer(PeerConfig{Name: "p3", BaseURL: "http://127.0.0.1:22003"}, false)
	hv1, _ := stH.LoadSnapshot()
	_, _ = applyP1(hv1)
	_, _ = applyP2(hv1)
	_, _ = nmP2.PinSession(notify.PinnedSession{Node: "p2", Session: "job"})
	p2v2, _ := stP2.LoadSnapshot()
	if applied, err := applyP1(p2v2); err != nil || !applied {
		t.Fatalf("applyP1(p2v2) = (%v, %v)", applied, err)
	}
	gotP1 := peerNames(aggP1)
	if _, ok := gotP1["hub"]; !ok {
		t.Fatalf("p1 dropped hub after p2 pin mutation (OriginNode=p2): %+v", gotP1)
	}
	if _, ok := gotP1["p3"]; !ok {
		t.Fatalf("p1 missing p3: %+v", gotP1)
	}

	// 3. SetSelfPeer includes local node in replicated directory but keeps ExportPeerConfigs remote-only.
	stSelf, aggSelf, _, _ := openWired("origin")
	if err := aggSelf.SetSelfPeer(PeerConfig{Name: "origin", BaseURL: "https://origin.example:7681/", Token: "tok-self"}); err != nil {
		t.Fatalf("SetSelfPeer: %v", err)
	}
	_ = aggSelf.UpsertPeer(PeerConfig{Name: "worker", BaseURL: "http://127.0.0.1:23001"}, false)
	if got := peerNames(aggSelf); len(got) != 1 || got["worker"].Name != "worker" {
		t.Fatalf("ExportPeerConfigs must remain remote-only, got %+v", got)
	}
	selfSnap, _ := stSelf.LoadSnapshot()
	var dir []PeerConfig
	if err := json.Unmarshal(selfSnap.Peers, &dir); err != nil {
		t.Fatalf("unmarshal directory: %v", err)
	}
	if len(dir) != 2 || dir[0].Name != "origin" || dir[0].BaseURL != "https://origin.example:7681" || dir[1].Name != "worker" {
		t.Fatalf("expected node-independent directory [origin, worker], got %+v", dir)
	}
}

func TestStartBootstrapPeersDoNotAdvanceClusterVersion(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Peer holds newer cluster state v2.
	peerPins, _ := json.Marshal([]notify.PinnedSession{{Node: "peer-1", Socket: "default", Session: "from-peer"}})
	peerRules, _ := json.Marshal([]detector.ActionRule{{ID: "r-peer", Name: "peer-rule", Enabled: true, Pattern: "PEER", Action: "ignore"}})
	peerSnap := store.ClusterSnapshot{
		Version:    2,
		UpdatedAt:  time.Now().UTC().Add(-time.Second),
		OriginNode: "peer-1",
		Pins:       peerPins,
		Rules:      peerRules,
	}
	var peerPostCount atomic.Int32
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]string{"hostname": "peer-1"})
		case "/api/cluster/state":
			if r.Method == http.MethodPost {
				peerPostCount.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"ok":true,"applied":false}`))
				return
			}
			_ = json.NewEncoder(w).Encode(peerSnap)
		case "/ws/events":
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.WriteJSON(HubEvent{Type: "snapshot", Timestamp: time.Now(), Panes: []AggregatedPane{}})
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	defer peerSrv.Close()

	// Restarting node has stale local SQLite state at v1.
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	if _, err := st.SaveSections(map[string]any{
		store.SectionPins:  []notify.PinnedSession{{Node: "local", Socket: "default", Session: "stale-local"}},
		store.SectionRules: []detector.ActionRule{{ID: "r-stale", Name: "stale-rule", Enabled: true, Pattern: "STALE", Action: "ignore"}},
	}, "node-restart"); err != nil {
		t.Fatalf("seed stale v1: %v", err)
	}

	peersFile := filepath.Join(t.TempDir(), "peers.json")
	fileData, _ := json.Marshal([]PeerConfig{{Name: "peer-file", BaseURL: "http://127.0.0.1:1"}})
	if err := os.WriteFile(peersFile, fileData, 0600); err != nil {
		t.Fatalf("write peersFile: %v", err)
	}

	rules, _ := detector.NewRuleStore("")
	notifier, _ := notify.NewManager(50, "")
	agg := NewAggregator("node-restart", nil, peersFile, nil)
	agg.watcher = newFakeLocalWatcher()
	WireClusterStore(st, "node-restart", agg, rules, notifier)

	if err := agg.Start(ctx, []PeerConfig{{Name: "peer-1", BaseURL: peerSrv.URL}}); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}

	// Wait for recovery of peer's v2.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cur, _ := st.LoadSnapshot()
		if cur.Version == 2 && len(notifier.ListPins()) == 1 && notifier.ListPins()[0].Session == "from-peer" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	cur, err := st.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	if cur.Version != 2 || cur.OriginNode != "peer-1" {
		t.Fatalf("expected recovery of peer v2 (origin=peer-1), got v%d (origin=%s)", cur.Version, cur.OriginNode)
	}
	if pins := notifier.ListPins(); len(pins) != 1 || pins[0].Session != "from-peer" {
		t.Fatalf("expected recovered pin from-peer, got %+v", pins)
	}
	if gotRules := rules.List(); len(gotRules) != 1 || gotRules[0].ID != "r-peer" {
		t.Fatalf("expected recovered rule r-peer, got %+v", gotRules)
	}
	if peerPostCount.Load() != 0 {
		t.Fatalf("stale restarting node pushed state to newer peer %d times", peerPostCount.Load())
	}
}

func TestReplicatedAlertPaneIDTranslationRoundTrip(t *testing.T) {
	openNode := func(name string) (*store.Store, *notify.Manager, func(store.ClusterSnapshot) (bool, error)) {
		st, err := store.Open(":memory:")
		if err != nil {
			t.Fatalf("store.Open(%s): %v", name, err)
		}
		t.Cleanup(func() { _ = st.Close() })
		nm, err := notify.NewManager(50, "")
		if err != nil {
			t.Fatalf("NewManager(%s): %v", name, err)
		}
		ag := NewAggregator(name, nil, "", nil)
		ag.watcher = newFakeLocalWatcher()
		_, apply := WireClusterStore(st, name, ag, nil, nm)
		return st, nm, apply
	}

	stWorker, nmWorker, applyWorker := openNode("worker")
	stHub, nmHub, applyHub := openNode("hub")
	_, nmPeer2, applyPeer2 := openNode("peer2")

	// Publish plain, named-socket, and @-socket alerts locally on worker.
	a1, ok := nmWorker.Publish(notify.Alert{ID: "a-plain", Kind: notify.KindNeedsAttention, Node: "worker", PaneID: "%1", SessionName: "s1", Body: "plain"})
	if !ok {
		t.Fatalf("publish a-plain failed")
	}
	if _, ok := nmWorker.Publish(notify.Alert{ID: "a-sock", Kind: notify.KindNeedsAttention, Node: "worker", PaneID: "sock:%2", SessionName: "s2", Body: "sock"}); !ok {
		t.Fatalf("publish a-sock failed")
	}
	if _, ok := nmWorker.Publish(notify.Alert{ID: "a-atsock", Kind: notify.KindNeedsAttention, Node: "worker", PaneID: "@sock:%3", SessionName: "s3", Body: "atsock"}); !ok {
		t.Fatalf("publish a-atsock failed")
	}

	// Worker in-memory alerts stay unqualified.
	paneByID := func(nm *notify.Manager) map[string]notify.Alert {
		list, _ := nm.List(false, 50)
		m := make(map[string]notify.Alert, len(list))
		for _, a := range list {
			m[a.ID] = a
		}
		return m
	}
	if got := paneByID(nmWorker); got["a-plain"].PaneID != "%1" || got["a-sock"].PaneID != "sock:%2" || got["a-atsock"].PaneID != "@sock:%3" {
		t.Fatalf("worker local pane IDs unexpectedly modified: %+v", got)
	}

	// SQLite stores canonical node-independent @worker/<raw> pane IDs.
	workerSnap, err := stWorker.LoadSnapshot()
	if err != nil {
		t.Fatalf("stWorker.LoadSnapshot: %v", err)
	}
	var dbAlerts []notify.Alert
	if err := json.Unmarshal(workerSnap.Alerts, &dbAlerts); err != nil {
		t.Fatalf("unmarshal canonical alerts: %v", err)
	}
	dbMap := map[string]string{}
	for _, a := range dbAlerts {
		dbMap[a.ID] = a.PaneID
	}
	if dbMap["a-plain"] != "@worker/%1" || dbMap["a-sock"] != "@worker/sock:%2" || dbMap["a-atsock"] != "@worker/@sock:%3" {
		t.Fatalf("unexpected canonical SQLite pane IDs: %+v", dbMap)
	}

	// Worker -> Hub: translated to @worker/<raw>.
	if applied, err := applyHub(workerSnap); err != nil || !applied {
		t.Fatalf("applyHub(workerSnap) = (%v, %v)", applied, err)
	}
	hubAlerts := paneByID(nmHub)
	if hubAlerts["a-plain"].PaneID != "@worker/%1" || hubAlerts["a-sock"].PaneID != "@worker/sock:%2" || hubAlerts["a-atsock"].PaneID != "@worker/@sock:%3" {
		t.Fatalf("unexpected hub pane IDs: %+v", hubAlerts)
	}

	// Hub acks a-plain and replicates Hub -> Worker and Hub -> Peer2.
	if ok, err := nmHub.Ack(a1.ID); err != nil || !ok {
		t.Fatalf("nmHub.Ack failed: ok=%v err=%v", ok, err)
	}
	hubSnap, err := stHub.LoadSnapshot()
	if err != nil {
		t.Fatalf("stHub.LoadSnapshot: %v", err)
	}
	if applied, err := applyWorker(hubSnap); err != nil || !applied {
		t.Fatalf("applyWorker(hubSnap) = (%v, %v)", applied, err)
	}
	if applied, err := applyPeer2(hubSnap); err != nil || !applied {
		t.Fatalf("applyPeer2(hubSnap) = (%v, %v)", applied, err)
	}

	// Worker unqualifies back to local pane IDs and receives Acked=true.
	workerAfter := paneByID(nmWorker)
	if workerAfter["a-plain"].PaneID != "%1" || !workerAfter["a-plain"].Acked ||
		workerAfter["a-sock"].PaneID != "sock:%2" || workerAfter["a-atsock"].PaneID != "@sock:%3" {
		t.Fatalf("unexpected worker pane IDs after hub round-trip: %+v", workerAfter)
	}

	// Peer2 retains @worker/<raw> qualified pane IDs.
	peer2Alerts := paneByID(nmPeer2)
	if peer2Alerts["a-plain"].PaneID != "@worker/%1" || !peer2Alerts["a-plain"].Acked ||
		peer2Alerts["a-sock"].PaneID != "@worker/sock:%2" || peer2Alerts["a-atsock"].PaneID != "@worker/@sock:%3" {
		t.Fatalf("unexpected peer2 pane IDs: %+v", peer2Alerts)
	}

	// Legacy snapshot with unqualified PaneID and empty Node uses OriginNode as owner.
	legacyRaw, _ := json.Marshal([]notify.Alert{{ID: "a-legacy", Kind: notify.KindNeedsAttention, PaneID: "%9", Body: "legacy"}})
	legacySnap := store.ClusterSnapshot{
		Version:    hubSnap.Version + 1,
		UpdatedAt:  time.Now().UTC().Add(time.Second),
		OriginNode: "worker",
		Alerts:     legacyRaw,
	}
	if applied, err := applyHub(legacySnap); err != nil || !applied {
		t.Fatalf("applyHub(legacySnap) = (%v, %v)", applied, err)
	}
	if got := paneByID(nmHub)["a-legacy"]; got.PaneID != "@worker/%9" || got.Node != "worker" {
		t.Fatalf("legacy alert on hub = %+v, want @worker/%%9 (node=worker)", got)
	}
	if applied, err := applyWorker(legacySnap); err != nil || !applied {
		t.Fatalf("applyWorker(legacySnap) = (%v, %v)", applied, err)
	}
	if got := paneByID(nmWorker)["a-legacy"]; got.PaneID != "%9" || got.Node != "worker" {
		t.Fatalf("legacy alert on worker = %+v, want %%9 (node=worker)", got)
	}
}

func TestInitialConfigSeededOnFirstMutationWithoutBumpingStartupVersion(t *testing.T) {
	dir := t.TempDir()
	rulesFile := filepath.Join(dir, "rules.json")
	if err := os.WriteFile(rulesFile, []byte(`[{"id":"init-r1","name":"mute-debug","enabled":true,"pattern":"DEBUG","action":"ignore"}]`), 0600); err != nil {
		t.Fatalf("write rulesFile: %v", err)
	}
	notifyFile := filepath.Join(dir, "notify.json")
	if err := os.WriteFile(notifyFile, []byte(`{"notify_on_new_text":false,"notify_on_attention":true,"cooldown_seconds":77,"min_new_chars":4}`), 0600); err != nil {
		t.Fatalf("write notifyFile: %v", err)
	}

	rules, err := detector.NewRuleStore(rulesFile)
	if err != nil {
		t.Fatalf("NewRuleStore: %v", err)
	}
	notifier, err := notify.NewManagerWithPins(50, notifyFile, "")
	if err != nil {
		t.Fatalf("NewManagerWithPins: %v", err)
	}
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	agg := NewAggregator("hub-1", nil, "", nil)
	WireClusterStore(st, "hub-1", agg, rules, notifier)

	// Startup must NOT bump SQLite version before recovery can run.
	snap0, err := st.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot initial: %v", err)
	}
	if snap0.Version != 0 {
		t.Fatalf("expected startup version 0 before first local mutation, got %d", snap0.Version)
	}

	// Pinning a single session must seed missing loaded rules and notify_config into v1.
	if _, err := notifier.PinSession(notify.PinnedSession{Node: "hub-1", Session: "main"}); err != nil {
		t.Fatalf("PinSession: %v", err)
	}
	snap1, err := st.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot after pin: %v", err)
	}
	if snap1.Version != 1 || len(snap1.Rules) == 0 || len(snap1.NotifyConfig) == 0 || len(snap1.Pins) == 0 {
		t.Fatalf("incomplete v1 snapshot after pin: v=%d rules=%s cfg=%s pins=%s",
			snap1.Version, string(snap1.Rules), string(snap1.NotifyConfig), string(snap1.Pins))
	}

	// A replacement hub recovering solely from snap1 must restore rules, notify_config, and pins.
	repDB, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open replica: %v", err)
	}
	defer repDB.Close()
	repRules, _ := detector.NewRuleStore("")
	repNotify, _ := notify.NewManager(50, "")
	repAgg := NewAggregator("hub-2", nil, "", nil)
	_, repApply := WireClusterStore(repDB, "hub-2", repAgg, repRules, repNotify)
	if applied, err := repApply(snap1); err != nil || !applied {
		t.Fatalf("repApply(snap1) = (%v, %v)", applied, err)
	}
	if got := repRules.List(); len(got) != 1 || got[0].ID != "init-r1" {
		t.Fatalf("replacement hub lost initial rules: %+v", got)
	}
	if gotCfg := repNotify.GetConfig(); gotCfg.NotifyOnNewText || gotCfg.CooldownSeconds != 77 || gotCfg.MinNewChars != 4 {
		t.Fatalf("replacement hub lost initial notify config: %+v", gotCfg)
	}
	if gotPins := repNotify.ListPins(); len(gotPins) != 1 || gotPins[0].Session != "main" {
		t.Fatalf("replacement hub lost pins: %+v", gotPins)
	}
}

func TestSyncClusterStateWithPeerEqualVersionTieBreak(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tBase := time.Now().UTC().Truncate(time.Second)
	localSnap := store.ClusterSnapshot{
		Version:    2,
		UpdatedAt:  tBase.Add(5 * time.Second),
		OriginNode: "hub",
		Pins:       json.RawMessage(`[{"node":"hub","socket":"default","session":"winner"}]`),
	}
	peerSnap := store.ClusterSnapshot{
		Version:    2,
		UpdatedAt:  tBase,
		OriginNode: "peer",
		Pins:       json.RawMessage(`[{"node":"peer","socket":"default","session":"loser"}]`),
	}

	var (
		mu     sync.Mutex
		pushed []store.ClusterSnapshot
	)
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/cluster/state" {
			http.NotFound(w, r)
			return
		}
		if r.Method == http.MethodGet {
			_ = json.NewEncoder(w).Encode(peerSnap)
			return
		}
		var got store.ClusterSnapshot
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode pushed snapshot: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		pushed = append(pushed, got)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "applied": true})
	}))
	defer peerSrv.Close()

	agg := NewAggregator("hub", nil, "", nil)
	agg.SetClusterSync(
		func() (store.ClusterSnapshot, error) { return localSnap, nil },
		func(store.ClusterSnapshot) (bool, error) {
			t.Fatalf("peer snapshot is older and must not be applied")
			return false, nil
		},
	)

	// Equal version, local UpdatedAt strictly newer -> must push localSnap.
	agg.syncClusterStateWithPeer(ctx, PeerConfig{Name: "peer", BaseURL: peerSrv.URL})
	mu.Lock()
	if len(pushed) != 1 || pushed[0].OriginNode != "hub" || pushed[0].Version != 2 {
		t.Fatalf("expected local tie-break winner to be pushed, got %+v", pushed)
	}
	pushed = nil
	mu.Unlock()

	// Equal version and equal UpdatedAt -> must neither push nor pull.
	peerSnap.UpdatedAt = localSnap.UpdatedAt
	agg.syncClusterStateWithPeer(ctx, PeerConfig{Name: "peer", BaseURL: peerSrv.URL})
	mu.Lock()
	if len(pushed) != 0 {
		t.Fatalf("expected no push on identical version+timestamp, got %+v", pushed)
	}
	mu.Unlock()
}

func TestConcurrentLocalMutationsAndRemoteApplyStayConsistent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	rules, err := detector.NewRuleStore("")
	if err != nil {
		t.Fatalf("NewRuleStore: %v", err)
	}
	notifier, err := notify.NewManager(200, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	agg := NewAggregator("node-local", nil, "", nil)
	agg.watcher = newFakeLocalWatcher()
	agg.ctx = ctx

	_, applySnap := WireClusterStore(st, "node-local", agg, rules, notifier)

	baseTime := time.Now().UTC()
	for round := 0; round < 20; round++ {
		cur, err := st.LoadSnapshot()
		if err != nil {
			t.Fatalf("LoadSnapshot round %d: %v", round, err)
		}
		start := make(chan struct{})
		var wg sync.WaitGroup

		// Local concurrent mutations (pins, rules, config).
		for i := 0; i < 4; i++ {
			wg.Add(2)
			go func(i int) {
				defer wg.Done()
				<-start
				_, _ = notifier.PinSession(notify.PinnedSession{
					Node:    "node-local",
					Session: fmt.Sprintf("local-%d-%d", round, i),
				})
			}(i)
			go func(i int) {
				defer wg.Done()
				<-start
				_ = rules.Upsert(detector.ActionRule{
					ID:      fmt.Sprintf("local-r-%d-%d", round, i),
					Name:    "local",
					Enabled: true,
					Pattern: "LOCAL",
					Action:  "ignore",
				})
			}(i)
		}

		// Overlapping remote snapshots around the current version.
		for i := 1; i <= 4; i++ {
			v := cur.Version + uint64(i)
			pinsRaw, _ := json.Marshal([]notify.PinnedSession{{
				Node:    "remote",
				Socket:  "default",
				Session: fmt.Sprintf("remote-%d-%d", round, i),
			}})
			rulesRaw, _ := json.Marshal([]detector.ActionRule{{
				ID:      fmt.Sprintf("remote-r-%d-%d", round, i),
				Name:    "remote",
				Enabled: true,
				Pattern: "REMOTE",
				Action:  "ignore",
			}})
			cfgRaw, _ := json.Marshal(notify.Config{
				NotifyOnAttention: true,
				CooldownSeconds:   int(v),
				MinNewChars:       1,
			})
			snap := store.ClusterSnapshot{
				Version:      v,
				UpdatedAt:    baseTime.Add(time.Duration(v) * time.Millisecond),
				OriginNode:   "remote",
				Pins:         pinsRaw,
				Rules:        rulesRaw,
				NotifyConfig: cfgRaw,
			}
			wg.Add(1)
			go func(s store.ClusterSnapshot) {
				defer wg.Done()
				<-start
				if _, err := applySnap(s); err != nil {
					t.Errorf("applySnap(v%d): %v", s.Version, err)
				}
			}(snap)
		}

		close(start)
		wg.Wait()

		// In-memory state must match committed SQLite snapshot exactly after every round.
		dbSnap, err := st.LoadSnapshot()
		if err != nil {
			t.Fatalf("LoadSnapshot after round %d: %v", round, err)
		}
		var dbPins []notify.PinnedSession
		if err := json.Unmarshal(dbSnap.Pins, &dbPins); err != nil {
			t.Fatalf("unmarshal db pins: %v", err)
		}
		memPins := notifier.ListPins()
		if len(memPins) != len(dbPins) {
			t.Fatalf("round %d: pin count mismatch mem=%d db=%d (v%d)", round, len(memPins), len(dbPins), dbSnap.Version)
		}
		for i := range dbPins {
			if memPins[i].Node != dbPins[i].Node || memPins[i].Socket != dbPins[i].Socket || memPins[i].Session != dbPins[i].Session {
				t.Fatalf("round %d: pin[%d] mismatch mem=%+v db=%+v (v%d)", round, i, memPins[i], dbPins[i], dbSnap.Version)
			}
		}

		var dbRules []detector.ActionRule
		if err := json.Unmarshal(dbSnap.Rules, &dbRules); err != nil {
			t.Fatalf("unmarshal db rules: %v", err)
		}
		memRules := rules.List()
		if len(memRules) != len(dbRules) {
			t.Fatalf("round %d: rule count mismatch mem=%d db=%d (v%d)", round, len(memRules), len(dbRules), dbSnap.Version)
		}
		for i := range dbRules {
			if memRules[i].ID != dbRules[i].ID {
				t.Fatalf("round %d: rule[%d] mismatch mem=%s db=%s (v%d)", round, i, memRules[i].ID, dbRules[i].ID, dbSnap.Version)
			}
		}

		var dbCfg notify.Config
		if err := json.Unmarshal(dbSnap.NotifyConfig, &dbCfg); err != nil {
			t.Fatalf("unmarshal db cfg: %v", err)
		}
		if memCfg := notifier.GetConfig(); memCfg != dbCfg {
			t.Fatalf("round %d: cfg mismatch mem=%+v db=%+v (v%d)", round, memCfg, dbCfg, dbSnap.Version)
		}
	}
}

func TestStartHonorsRestoredPeerTombstonesAndDirectory(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "rtd.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	seeded, err := st.SaveSections(map[string]any{
		store.SectionPeers: []PeerConfig{
			{Name: "peer-keep", BaseURL: "http://127.0.0.1:29999", Token: "new-tok"},
		},
		store.SectionRemovedPeers: []string{"peer-removed"},
	}, "hub")
	if err != nil {
		t.Fatalf("SaveSections: %v", err)
	}

	peersFile := filepath.Join(dir, "peers.json")
	stalePeers, _ := json.Marshal([]PeerConfig{
		{Name: "peer-removed", BaseURL: "http://127.0.0.1:19998", Token: "old"},
		{Name: "peer-keep", BaseURL: "http://127.0.0.1:19999", Token: "old-tok"},
		{Name: "peer-fallback", BaseURL: "http://127.0.0.1:19997", Token: "tok-fallback"},
	})
	if err := os.WriteFile(peersFile, stalePeers, 0600); err != nil {
		t.Fatalf("WriteFile peers.json: %v", err)
	}

	agg := NewAggregator("replica", nil, peersFile, nil)
	agg.watcher = newFakeLocalWatcher()
	WireClusterStore(st, "replica", agg, nil, nil)

	if err := agg.Start(ctx, []PeerConfig{
		{Name: "peer-removed", BaseURL: "http://127.0.0.1:18888", Token: "cli-old"},
		{Name: "peer-keep", BaseURL: "http://127.0.0.1:18889", Token: "cli-old-tok"},
	}); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}

	got := agg.ExportPeerConfigs()
	want := []PeerConfig{
		{Name: "peer-fallback", BaseURL: "http://127.0.0.1:19997", Token: "tok-fallback"},
		{Name: "peer-keep", BaseURL: "http://127.0.0.1:29999", Token: "new-tok"},
	}
	if len(got) != len(want) {
		t.Fatalf("ExportPeerConfigs = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("peer[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}

	afterStart, err := st.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot after Start: %v", err)
	}
	if afterStart.Version != seeded.Version {
		t.Fatalf("Start bumped version from %d to %d", seeded.Version, afterStart.Version)
	}

	// Subsequent local mutation must not resurrect peer-removed or overwrite peer-keep.
	if err := agg.UpsertPeer(PeerConfig{Name: "peer-added", BaseURL: "http://127.0.0.1:30001", Token: "tok-added"}, false); err != nil {
		t.Fatalf("UpsertPeer peer-added: %v", err)
	}
	finalSnap, err := st.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot final: %v", err)
	}
	var saved []PeerConfig
	if err := json.Unmarshal(finalSnap.Peers, &saved); err != nil {
		t.Fatalf("unmarshal final peers: %v", err)
	}
	for _, p := range saved {
		if p.Name == "peer-removed" {
			t.Fatalf("tombstoned peer-removed was resurrected: %+v", saved)
		}
		if p.Name == "peer-keep" && (p.BaseURL != "http://127.0.0.1:29999" || p.Token != "new-tok") {
			t.Fatalf("peer-keep was overwritten with stale bootstrap entry: %+v", p)
		}
	}
}

func TestReplicateClusterStateRetriesAfterFailureWithoutReconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		mu       sync.Mutex
		wsDials  int
		postHits int
		peerSnap store.ClusterSnapshot
	)
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]string{"hostname": "peer-1"})
		case "/api/cluster/state":
			if r.Method == http.MethodGet {
				mu.Lock()
				snap := peerSnap
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(snap)
				return
			}
			mu.Lock()
			postHits++
			hit := postHits
			mu.Unlock()
			if hit == 1 {
				// Simulate transient 500 on the first live replication POST while WS stays up.
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			var incoming store.ClusterSnapshot
			if err := json.NewDecoder(r.Body).Decode(&incoming); err != nil {
				t.Errorf("decode incoming: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			peerSnap = incoming
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "applied": true})
		case "/ws/events":
			mu.Lock()
			wsDials++
			mu.Unlock()
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.WriteJSON(HubEvent{Type: "snapshot", Timestamp: time.Now(), Panes: []AggregatedPane{}})
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	defer peerSrv.Close()

	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	notifier, _ := notify.NewManager(50, "")
	agg := NewAggregator("hub", nil, "", nil)
	agg.watcher = newFakeLocalWatcher()
	agg.syncRetryInterval = 25 * time.Millisecond
	WireClusterStore(st, "hub", agg, nil, notifier)

	if err := agg.Start(ctx, []PeerConfig{{Name: "peer-1", BaseURL: peerSrv.URL}}); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if peers := agg.ListPeers(); len(peers) == 1 && peers[0].Connected {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Let the initial empty handshake finish cleanly before mutating.
	time.Sleep(40 * time.Millisecond)

	if _, err := notifier.PinSession(notify.PinnedSession{Node: "hub", Session: "important"}); err != nil {
		t.Fatalf("PinSession: %v", err)
	}

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		gotVer := peerSnap.Version
		hits := postHits
		dials := wsDials
		mu.Unlock()
		if gotVer >= 1 && hits >= 2 {
			if dials != 1 {
				t.Fatalf("expected retry without WS reconnect, got %d WS dials", dials)
			}
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	t.Fatalf("timed out waiting for retry replication: peerVer=%d postHits=%d wsDials=%d", peerSnap.Version, postHits, wsDials)
}

func TestPersistenceErrorsPropagateAndRollback(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	rules, _ := detector.NewRuleStore("")
	notifier, _ := notify.NewManager(50, "")
	agg := NewAggregator("hub", nil, "", nil)
	agg.watcher = newFakeLocalWatcher()
	agg.ctx = ctx
	WireClusterStore(st, "hub", agg, rules, notifier)

	// Seed valid baseline state while SQLite is healthy.
	if _, err := notifier.PinSession(notify.PinnedSession{Node: "hub", Session: "existing"}); err != nil {
		t.Fatalf("seed PinSession: %v", err)
	}
	if err := rules.Upsert(detector.ActionRule{ID: "r1", Name: "r1", Enabled: true, Pattern: "OK", Action: "ignore"}); err != nil {
		t.Fatalf("seed Upsert: %v", err)
	}
	al, ok := notifier.Publish(notify.Alert{ID: "al1", Kind: notify.KindNeedsAttention, Node: "hub", PaneID: "%1", Body: "Proceed?"})
	if !ok {
		t.Fatalf("seed Publish failed")
	}
	peerCtx, peerCancel := context.WithCancel(ctx)
	defer peerCancel()
	agg.peers["p1"] = &peerRuntime{cfg: PeerConfig{Name: "p1", BaseURL: "http://127.0.0.1:19999"}, cancel: peerCancel}

	// Close SQLite to simulate hard persistence failure (e.g. disk full / read-only / I/O error).
	_ = st.Close()

	checkPersistErr := func(op string, err error) {
		t.Helper()
		if err == nil || !errors.Is(err, store.ErrPersist) {
			t.Fatalf("%s err = %v, want wrapped store.ErrPersist", op, err)
		}
	}

	_, err = notifier.PinSession(notify.PinnedSession{Node: "hub", Session: "unsaved"})
	checkPersistErr("PinSession", err)
	if pins := notifier.ListPins(); len(pins) != 1 || pins[0].Session != "existing" {
		t.Fatalf("PinSession did not roll back: %+v", pins)
	}

	_, err = notifier.UnpinSession("hub", "default", "existing")
	checkPersistErr("UnpinSession", err)
	if pins := notifier.ListPins(); len(pins) != 1 || pins[0].Session != "existing" {
		t.Fatalf("UnpinSession did not roll back: %+v", pins)
	}

	prevCfg := notifier.GetConfig()
	badCfg := prevCfg
	badCfg.CooldownSeconds = 99
	checkPersistErr("UpdateConfig", notifier.UpdateConfig(badCfg))
	if notifier.GetConfig() != prevCfg {
		t.Fatalf("UpdateConfig did not roll back: got %+v want %+v", notifier.GetConfig(), prevCfg)
	}

	if _, ok := notifier.Publish(notify.Alert{ID: "al-fail", Kind: notify.KindNeedsAttention, Node: "hub", PaneID: "%2", Body: "lost"}); ok {
		t.Fatalf("Publish should fail when SQLite commit fails")
	}
	if list, _ := notifier.List(false, 10); len(list) != 1 || list[0].ID != al.ID {
		t.Fatalf("Publish did not roll back: %+v", list)
	}

	_, err = notifier.Ack(al.ID)
	checkPersistErr("Ack", err)
	if list, unread := notifier.List(false, 10); unread != 1 || list[0].Acked {
		t.Fatalf("Ack did not roll back: unread=%d list=%+v", unread, list)
	}

	_, err = notifier.AckAll("")
	checkPersistErr("AckAll", err)
	if list, unread := notifier.List(false, 10); unread != 1 || list[0].Acked {
		t.Fatalf("AckAll did not roll back: unread=%d list=%+v", unread, list)
	}

	checkPersistErr("Clear", notifier.Clear())
	if list, _ := notifier.List(false, 10); len(list) != 1 {
		t.Fatalf("Clear did not roll back: %+v", list)
	}

	checkPersistErr("RuleStore.Upsert", rules.Upsert(detector.ActionRule{ID: "r2", Name: "r2", Enabled: true, Pattern: "BAD", Action: "ignore"}))
	if got := rules.List(); len(got) != 1 || got[0].ID != "r1" {
		t.Fatalf("RuleStore.Upsert did not roll back: %+v", got)
	}

	checkPersistErr("RuleStore.Delete", rules.Delete("r1"))
	if got := rules.List(); len(got) != 1 || got[0].ID != "r1" {
		t.Fatalf("RuleStore.Delete did not roll back: %+v", got)
	}

	checkPersistErr("Aggregator.UpsertPeer", agg.UpsertPeer(PeerConfig{Name: "p2", BaseURL: "http://127.0.0.1:20000"}, false))
	if got := agg.ExportPeerConfigs(); len(got) != 1 || got[0].Name != "p1" {
		t.Fatalf("Aggregator.UpsertPeer did not roll back: %+v", got)
	}

	checkPersistErr("Aggregator.RemovePeer", agg.RemovePeer("p1"))
	if got := agg.ExportPeerConfigs(); len(got) != 1 || got[0].Name != "p1" {
		t.Fatalf("Aggregator.RemovePeer did not roll back: %+v", got)
	}
	if peerCtx.Err() != nil {
		t.Fatalf("failed RemovePeer unexpectedly canceled existing peer context: %v", peerCtx.Err())
	}
}

func TestReplicatedRuleChangeTriggersReinspectCallback(t *testing.T) {
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	rules, err := detector.NewRuleStore("")
	if err != nil {
		t.Fatalf("NewRuleStore: %v", err)
	}
	agg := NewAggregator("node-a", nil, "", nil)

	var calls atomic.Int32
	done := make(chan int32, 4)
	agg.SetOnRulesApplied(func() {
		done <- calls.Add(1)
	})
	_, applySnap := WireClusterStore(st, "node-a", agg, rules, nil)

	now := time.Now().UTC()
	rules1, _ := json.Marshal([]detector.ActionRule{{ID: "r1", Name: "r1", Enabled: true, Pattern: "AAA", Action: "ignore"}})
	if applied, err := applySnap(store.ClusterSnapshot{Version: 1, UpdatedAt: now, OriginNode: "hub", Rules: rules1}); err != nil || !applied {
		t.Fatalf("applySnap v1 = (%v, %v)", applied, err)
	}
	select {
	case n := <-done:
		if n != 1 {
			t.Fatalf("expected call 1, got %d", n)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for onRulesApplied on v1")
	}

	// Same rules with only pins changing must NOT trigger reinspection.
	pins2, _ := json.Marshal([]notify.PinnedSession{{Node: "hub", Socket: "default", Session: "s1"}})
	if applied, err := applySnap(store.ClusterSnapshot{Version: 2, UpdatedAt: now.Add(time.Second), OriginNode: "hub", Rules: rules1, Pins: pins2}); err != nil || !applied {
		t.Fatalf("applySnap v2 = (%v, %v)", applied, err)
	}
	select {
	case n := <-done:
		t.Fatalf("unexpected onRulesApplied (%d) when rules were unchanged", n)
	case <-time.After(60 * time.Millisecond):
	}

	// Modified rule pattern MUST trigger reinspection again.
	rules3, _ := json.Marshal([]detector.ActionRule{{ID: "r1", Name: "r1", Enabled: true, Pattern: "BBB", Action: "ignore"}})
	if applied, err := applySnap(store.ClusterSnapshot{Version: 3, UpdatedAt: now.Add(2 * time.Second), OriginNode: "hub", Rules: rules3, Pins: pins2}); err != nil || !applied {
		t.Fatalf("applySnap v3 = (%v, %v)", applied, err)
	}
	select {
	case n := <-done:
		if n != 2 {
			t.Fatalf("expected call 2, got %d", n)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for onRulesApplied on v3")
	}
}

func TestHealthyOneWayPeerMutationPulledByPeriodicSync(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		mu             sync.Mutex
		workerWSDials  int
		workerPostHits int
		workerSnap     store.ClusterSnapshot
		replica2Snap   store.ClusterSnapshot
	)
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	workerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]string{"hostname": "worker"})
		case "/api/cluster/state":
			if r.Method == http.MethodPost {
				mu.Lock()
				workerPostHits++
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
				return
			}
			mu.Lock()
			s := workerSnap
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(s)
		case "/ws/events":
			mu.Lock()
			workerWSDials++
			mu.Unlock()
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.WriteJSON(HubEvent{Type: "snapshot", Timestamp: time.Now(), Panes: []AggregatedPane{}})
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	defer workerSrv.Close()

	replica2Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]string{"hostname": "replica2"})
		case "/api/cluster/state":
			if r.Method == http.MethodPost {
				var incoming store.ClusterSnapshot
				if err := json.NewDecoder(r.Body).Decode(&incoming); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				mu.Lock()
				replica2Snap = incoming
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "applied": true})
				return
			}
			mu.Lock()
			s := replica2Snap
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(s)
		case "/ws/events":
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.WriteJSON(HubEvent{Type: "snapshot", Timestamp: time.Now(), Panes: []AggregatedPane{}})
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	defer replica2Srv.Close()

	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	rules, _ := detector.NewRuleStore("")
	notifier, _ := notify.NewManager(50, "")
	agg := NewAggregator("hub", nil, "", nil)
	agg.watcher = newFakeLocalWatcher()
	agg.syncPollInterval = 25 * time.Millisecond
	var ruleApplied atomic.Int32
	agg.SetOnRulesApplied(func() { ruleApplied.Add(1) })
	WireClusterStore(st, "hub", agg, rules, notifier)

	if err := agg.Start(ctx, []PeerConfig{
		{Name: "worker", BaseURL: workerSrv.URL},
		{Name: "replica2", BaseURL: replica2Srv.URL},
	}); err != nil {
		t.Fatalf("agg.Start: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		connected := 0
		for _, p := range agg.ListPeers() {
			if p.Connected {
				connected++
			}
		}
		if connected == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Let initial empty handshake settle.
	time.Sleep(40 * time.Millisecond)

	// Worker receives a local mutation without any outgoing connection back to hub.
	pins, _ := json.Marshal([]notify.PinnedSession{{Node: "worker", Socket: "default", Session: "worker-pin"}})
	wRules, _ := json.Marshal([]detector.ActionRule{{ID: "w-rule", Name: "w-rule", Enabled: true, Pattern: "WAIT", Action: "ignore"}})
	mu.Lock()
	workerSnap = store.ClusterSnapshot{
		Version:    1,
		UpdatedAt:  time.Now().UTC(),
		OriginNode: "worker",
		Pins:       pins,
		Rules:      wRules,
	}
	mu.Unlock()

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		hubSnap, _ := st.LoadSnapshot()
		mu.Lock()
		repVer := replica2Snap.Version
		dials := workerWSDials
		posts := workerPostHits
		mu.Unlock()
		if hubSnap.Version == 1 && repVer == 1 && ruleApplied.Load() == 1 &&
			len(notifier.ListPins()) == 1 && notifier.ListPins()[0].Session == "worker-pin" &&
			len(rules.List()) == 1 && rules.List()[0].ID == "w-rule" {
			if dials != 1 {
				t.Fatalf("expected one-way pull without WS reconnect, got %d WS dials", dials)
			}
			if posts != 0 {
				t.Fatalf("hub should not echo worker's snapshot back to worker, got %d POSTs", posts)
			}
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	hubSnap, _ := st.LoadSnapshot()
	mu.Lock()
	defer mu.Unlock()
	t.Fatalf("timed out waiting for periodic pull + fan-out: hubVer=%d repVer=%d ruleApplied=%d workerDials=%d workerPosts=%d",
		hubSnap.Version, replica2Snap.Version, ruleApplied.Load(), workerWSDials, workerPostHits)
}

func TestSetSelfPeerPreservedOverReplicatedDirectory(t *testing.T) {
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	// Persist an old self entry for node-a in SQLite.
	if _, err := st.SaveSection(store.SectionPeers, []PeerConfig{
		{Name: "node-a", BaseURL: "https://old.example:7681", Token: "old-tok"},
		{Name: "node-b", BaseURL: "https://b.example:7681", Token: "tok-b"},
	}, "node-a"); err != nil {
		t.Fatalf("SaveSection: %v", err)
	}

	// Restart node-a with a new explicit --advertise URL/token before WireClusterStore restores SQLite.
	aggA := NewAggregator("node-a", nil, "", nil)
	if err := aggA.SetSelfPeer(PeerConfig{Name: "node-a", BaseURL: "https://new.example:8443/", Token: "new-tok"}); err != nil {
		t.Fatalf("SetSelfPeer: %v", err)
	}
	_, applyA := WireClusterStore(st, "node-a", aggA, nil, nil)

	wantSelf := PeerConfig{Name: "node-a", BaseURL: "https://new.example:8443", Token: "new-tok"}
	checkDir := func(label string, dir []PeerConfig) {
		t.Helper()
		for _, p := range dir {
			if p.Name == "node-a" {
				if p != wantSelf {
					t.Fatalf("%s: self entry = %+v, want %+v", label, p, wantSelf)
				}
				return
			}
		}
		t.Fatalf("%s: missing node-a in directory %+v", label, dir)
	}
	checkDir("after startup restore", aggA.ExportPeerDirectory())

	// Receiving a newer replicated snapshot containing the obsolete self entry must not overwrite explicit config.
	stalePeers, _ := json.Marshal([]PeerConfig{
		{Name: "node-a", BaseURL: "https://stale.example:7681", Token: "stale-tok"},
		{Name: "node-b", BaseURL: "https://b.example:7681", Token: "tok-b"},
	})
	if applied, err := applyA(store.ClusterSnapshot{
		Version:    2,
		UpdatedAt:  time.Now().UTC().Add(time.Second),
		OriginNode: "node-b",
		Peers:      stalePeers,
	}); err != nil || !applied {
		t.Fatalf("applyA(stale) = (%v, %v)", applied, err)
	}
	checkDir("after replicated snapshot", aggA.ExportPeerDirectory())

	// A node without explicit SetSelfPeer still learns its own entry from replicated snapshots as a fallback.
	aggFallback := NewAggregator("node-c", nil, "", nil)
	aggFallback.ApplyPeerDirectory([]PeerConfig{{Name: "node-c", BaseURL: "https://c.example:7681", Token: "tok-c"}}, nil, false)
	dirC := aggFallback.ExportPeerDirectory()
	if len(dirC) != 1 || dirC[0].Name != "node-c" || dirC[0].BaseURL != "https://c.example:7681" || dirC[0].Token != "tok-c" {
		t.Fatalf("fallback selfPeer not learned: %+v", dirC)
	}
}

func TestPeerAliasResolvesSelfIdentity(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Case 1: Exported peer directory carries resolved NodeName so aliased worker skips itself immediately.
	hubAgg := NewAggregator("hub", nil, "", nil)
	hubAgg.peers["gpu1"] = &peerRuntime{
		cfg:      PeerConfig{Name: "gpu1", BaseURL: "http://10.0.0.5:7681", Token: "tok"},
		hostname: "worker",
	}
	dir := hubAgg.ExportPeerDirectory()
	if len(dir) != 1 || dir[0].NodeName != "worker" {
		t.Fatalf("expected exported directory to include NodeName=worker, got %+v", dir)
	}

	worker1 := NewAggregator("worker", nil, "", nil)
	worker1.watcher = newFakeLocalWatcher()
	worker1.ctx = ctx
	worker1.ApplyPeerDirectory(dir, nil, false)
	if got := worker1.ExportPeerConfigs(); len(got) != 0 {
		t.Fatalf("worker1 connected to self alias via NodeName: %+v", got)
	}

	// Case 2: Explicit selfPeer URL match skips self alias even when NodeName is absent.
	worker2 := NewAggregator("worker", nil, "", nil)
	worker2.watcher = newFakeLocalWatcher()
	worker2.ctx = ctx
	if err := worker2.SetSelfPeer(PeerConfig{Name: "worker", BaseURL: "HTTP://WORKER.LOCAL:80/"}); err != nil {
		t.Fatalf("SetSelfPeer: %v", err)
	}
	worker2.ApplyPeerDirectory([]PeerConfig{{Name: "gpu1", BaseURL: "http://worker.local", Token: "tok"}}, nil, false)
	if got := worker2.ExportPeerConfigs(); len(got) != 0 {
		t.Fatalf("worker2 connected to self alias via BaseURL: %+v", got)
	}

	// Case 3: Without NodeName or selfPeer, /api/health self-detection aborts before /ws/events and removes alias.
	var wsHits atomic.Int32
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	var worker3 *Aggregator
	selfSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"hostname":    "worker",
				"instance_id": worker3.InstanceID(),
			})
		case "/ws/events":
			wsHits.Add(1)
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}))
	defer selfSrv.Close()

	worker3 = NewAggregator("worker", nil, "", nil)
	worker3.watcher = newFakeLocalWatcher()
	worker3.ctx = ctx
	worker3.ApplyPeerDirectory([]PeerConfig{{Name: "gpu1", BaseURL: selfSrv.URL, Token: "tok"}}, nil, false)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(worker3.ExportPeerConfigs()) == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := worker3.ExportPeerConfigs(); len(got) != 0 {
		t.Fatalf("worker3 retained self alias after /api/health check: %+v", got)
	}
	if removed := worker3.ExportRemovedPeers(); len(removed) != 0 {
		t.Fatalf("self-alias cleanup must not add cluster tombstone, got %+v", removed)
	}
	if wsHits.Load() != 0 {
		t.Fatalf("worker3 opened /ws/events to itself %d times", wsHits.Load())
	}
}

func TestReconcileDeduplicatesPeerAliasByResolvedNodeIdentity(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Exact Codex scenario: hub configures alias "gpu1" for "worker"; worker exports itself under "worker"
	// after adding "peer-2". Hub must keep "gpu1" without adding a second "worker" connection.
	hub1 := NewAggregator("hub", nil, "", nil)
	hub1.watcher = newFakeLocalWatcher()
	hub1.ctx = ctx
	_, cancelGPU := context.WithCancel(ctx)
	defer cancelGPU()
	rtGPU := &peerRuntime{
		cfg:       PeerConfig{Name: "gpu1", BaseURL: "http://10.0.0.5:7681", Token: "tok"},
		cancel:    cancelGPU,
		connected: true,
		hostname:  "worker",
	}
	hub1.peers["gpu1"] = rtGPU

	hub1.ApplyPeerDirectory([]PeerConfig{
		{Name: "worker", BaseURL: "http://10.0.0.5:7681", Token: "tok"},
		{Name: "peer-2", BaseURL: "http://10.0.0.6:7681", Token: "tok2"},
	}, nil, false)

	got := hub1.ExportPeerConfigs()
	if len(got) != 2 || got[0].Name != "gpu1" || got[1].Name != "peer-2" {
		t.Fatalf("expected [gpu1, peer-2] with no duplicate worker entry, got %+v", got)
	}
	hub1.mu.RLock()
	keptSame := hub1.peers["gpu1"] == rtGPU
	hub1.mu.RUnlock()
	if !keptSame {
		t.Fatalf("expected existing gpu1 runtime to remain untouched")
	}

	// 2. If worker exports a changed URL/token under "worker", hub updates "gpu1" in place without duplicating.
	hub1.ApplyPeerDirectory([]PeerConfig{
		{Name: "worker", BaseURL: "http://10.0.0.5:8443", Token: "new-tok"},
		{Name: "peer-2", BaseURL: "http://10.0.0.6:7681", Token: "tok2"},
	}, nil, false)
	got = hub1.ExportPeerConfigs()
	if len(got) != 2 || got[0].Name != "gpu1" || got[0].BaseURL != "http://10.0.0.5:8443" || got[0].Token != "new-tok" {
		t.Fatalf("expected gpu1 updated in place without duplicating worker, got %+v", got)
	}

	// 3. Before hostname resolves, matching normalized BaseURL still deduplicates onto existing alias.
	hub2 := NewAggregator("hub", nil, "", nil)
	hub2.watcher = newFakeLocalWatcher()
	hub2.ctx = ctx
	hub2.peers["gpu1"] = &peerRuntime{
		cfg: PeerConfig{Name: "gpu1", BaseURL: "http://10.0.0.5:80", Token: "tok"},
	}
	hub2.ApplyPeerDirectory([]PeerConfig{
		{Name: "worker", BaseURL: "HTTP://10.0.0.5/", Token: "tok"},
	}, nil, false)
	if got := hub2.ExportPeerConfigs(); len(got) != 1 || got[0].Name != "gpu1" {
		t.Fatalf("expected normalized URL dedup onto gpu1, got %+v", got)
	}

	// 4. Duplicate entries within a single incoming directory collapse to one entry.
	hub3 := NewAggregator("hub", nil, "", nil)
	hub3.watcher = newFakeLocalWatcher()
	hub3.ctx = ctx
	hub3.ApplyPeerDirectory([]PeerConfig{
		{Name: "gpu1", BaseURL: "http://10.0.0.5:7681", Token: "tok", NodeName: "worker"},
		{Name: "worker", BaseURL: "http://10.0.0.5:7681", Token: "tok"},
	}, nil, false)
	if got := hub3.ExportPeerConfigs(); len(got) != 1 || got[0].Name != "gpu1" {
		t.Fatalf("expected duplicate incoming entries to collapse to [gpu1], got %+v", got)
	}

	// 5. Explicit tombstone for "gpu1" allows incoming "worker" entry instead of reusing removed alias.
	hub4 := NewAggregator("hub", nil, "", nil)
	hub4.watcher = newFakeLocalWatcher()
	hub4.ctx = ctx
	hub4.peers["gpu1"] = &peerRuntime{
		cfg:      PeerConfig{Name: "gpu1", BaseURL: "http://10.0.0.5:7681", Token: "tok"},
		hostname: "worker",
	}
	hub4.ApplyPeerDirectory([]PeerConfig{
		{Name: "worker", BaseURL: "http://10.0.0.5:7681", Token: "tok"},
	}, []string{"gpu1"}, true)
	if got := hub4.ExportPeerConfigs(); len(got) != 1 || got[0].Name != "worker" {
		t.Fatalf("expected tombstoned gpu1 replaced by worker, got %+v", got)
	}

	// 6. Runtime /api/health dedup prevents duplicate connections even with different names and URLs pointing to the same worker.
	var (
		healthHits atomic.Int32
		wsDials    atomic.Int32
	)
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	workerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			healthHits.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"hostname":    "worker",
				"instance_id": "inst-worker-1",
			})
		case "/ws/events":
			wsDials.Add(1)
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.WriteJSON(HubEvent{Type: "snapshot", Timestamp: time.Now(), Panes: []AggregatedPane{}})
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	defer workerSrv.Close()

	hub5 := NewAggregator("hub", nil, "", nil)
	hub5.watcher = newFakeLocalWatcher()
	hub5.ctx = ctx
	hub5.peers["gpu1"] = &peerRuntime{
		cfg:        PeerConfig{Name: "gpu1", BaseURL: "http://10.0.0.5:7681"},
		connected:  true,
		hostname:   "worker",
		instanceID: "inst-worker-1",
	}
	if err := hub5.upsertPeerInternal(PeerConfig{Name: "worker-lan", BaseURL: workerSrv.URL}, false, false); err != nil {
		t.Fatalf("upsertPeerInternal worker-lan: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if healthHits.Load() >= 1 && len(hub5.ExportPeerConfigs()) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if healthHits.Load() < 1 {
		t.Fatalf("expected /api/health probe for runtime dedup check")
	}
	if got := hub5.ExportPeerConfigs(); len(got) != 1 || got[0].Name != "gpu1" {
		t.Fatalf("expected runtime dedup to retain only gpu1, got %+v", got)
	}
	if wsDials.Load() != 0 {
		t.Fatalf("duplicate peer opened /ws/events %d times", wsDials.Load())
	}
}

func TestPeerTombstoneMatchesCanonicalNodeIdentity(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Hub A tracks worker as "gpu1" (hostname "worker"); Hub B tracks it as "worker".
	// Removing "worker" on Hub B replicates a tombstone that must remove "gpu1" on Hub A.
	stA, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open A: %v", err)
	}
	defer stA.Close()
	hubA := NewAggregator("hub-a", nil, "", nil)
	hubA.watcher = newFakeLocalWatcher()
	hubA.ctx = ctx
	_, cancelGPU := context.WithCancel(ctx)
	defer cancelGPU()
	hubA.peers["gpu1"] = &peerRuntime{
		cfg:       PeerConfig{Name: "gpu1", BaseURL: "http://10.0.0.5:7681", Token: "tok"},
		cancel:    cancelGPU,
		connected: true,
		hostname:  "worker",
	}
	_, applyA := WireClusterStore(stA, "hub-a", hubA, nil, nil)

	stB, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open B: %v", err)
	}
	defer stB.Close()
	hubB := NewAggregator("hub-b", nil, "", nil)
	hubB.watcher = newFakeLocalWatcher()
	hubB.ctx = ctx
	_, cancelW := context.WithCancel(ctx)
	defer cancelW()
	hubB.peers["worker"] = &peerRuntime{
		cfg:       PeerConfig{Name: "worker", BaseURL: "http://10.0.0.5:7681", Token: "tok"},
		cancel:    cancelW,
		connected: true,
		hostname:  "worker",
	}
	WireClusterStore(stB, "hub-b", hubB, nil, nil)

	if err := hubB.RemovePeer("worker"); err != nil {
		t.Fatalf("hubB.RemovePeer(worker): %v", err)
	}
	snapB, err := stB.LoadSnapshot()
	if err != nil {
		t.Fatalf("stB.LoadSnapshot: %v", err)
	}
	if applied, err := applyA(snapB); err != nil || !applied {
		t.Fatalf("applyA(snapB) = (%v, %v)", applied, err)
	}
	if got := hubA.ExportPeerConfigs(); len(got) != 0 {
		t.Fatalf("expected hubA to drop alias gpu1 on worker tombstone, got %+v", got)
	}

	// A later peer mutation on Hub A must not re-export gpu1.
	if err := hubA.UpsertPeer(PeerConfig{Name: "peer-2", BaseURL: "http://10.0.0.9:7681"}, false); err != nil {
		t.Fatalf("hubA.UpsertPeer(peer-2): %v", err)
	}
	dirA := hubA.ExportPeerDirectory()
	for _, p := range dirA {
		if p.Name == "gpu1" || p.NodeName == "worker" {
			t.Fatalf("removed worker alias resurfaced in hubA directory: %+v", dirA)
		}
	}

	// 2. Reverse direction: Hub C removes alias "gpu1" (hostname "worker"); Hub D tracking "worker" must remove it too.
	stC, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open C: %v", err)
	}
	defer stC.Close()
	hubC := NewAggregator("hub-c", nil, "", nil)
	hubC.watcher = newFakeLocalWatcher()
	hubC.ctx = ctx
	hubC.peers["gpu1"] = &peerRuntime{
		cfg:      PeerConfig{Name: "gpu1", BaseURL: "http://10.0.0.5:7681", Token: "tok"},
		hostname: "worker",
	}
	WireClusterStore(stC, "hub-c", hubC, nil, nil)
	if err := hubC.RemovePeer("gpu1"); err != nil {
		t.Fatalf("hubC.RemovePeer(gpu1): %v", err)
	}
	snapC, _ := stC.LoadSnapshot()

	hubD := NewAggregator("hub-d", nil, "", nil)
	hubD.watcher = newFakeLocalWatcher()
	hubD.ctx = ctx
	hubD.peers["worker"] = &peerRuntime{
		cfg:      PeerConfig{Name: "worker", BaseURL: "http://10.0.0.5:7681", Token: "tok"},
		hostname: "worker",
	}
	stD, _ := store.Open(":memory:")
	defer stD.Close()
	_, applyD := WireClusterStore(stD, "hub-d", hubD, nil, nil)
	if applied, err := applyD(snapC); err != nil || !applied {
		t.Fatalf("applyD(snapC) = (%v, %v)", applied, err)
	}
	if got := hubD.ExportPeerConfigs(); len(got) != 0 {
		t.Fatalf("expected hubD to drop worker on aliased tombstone from hubC, got %+v", got)
	}

	// 3. Re-adding under alias carrying NodeName="worker" supersedes the canonical "worker" tombstone.
	hubA.ApplyPeerDirectory(
		[]PeerConfig{{Name: "gpu1", BaseURL: "http://10.0.0.5:7681", Token: "tok2", NodeName: "worker"}},
		[]string{"worker"},
		true,
	)
	var found bool
	for _, p := range hubA.ExportPeerConfigs() {
		if p.Name == "gpu1" && p.Token == "tok2" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected live alias re-add to supersede canonical tombstone, got %+v", hubA.ExportPeerConfigs())
	}
}

func TestReaddedAliasDoesNotSelfDestructAfterHealthResolve(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		healthHits atomic.Int32
		wsDials    atomic.Int32
	)
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	workerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			healthHits.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"hostname": "worker"})
		case "/ws/events":
			wsDials.Add(1)
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.WriteJSON(HubEvent{Type: "snapshot", Timestamp: time.Now(), Panes: []AggregatedPane{}})
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	defer workerSrv.Close()

	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	nm, _ := notify.NewManager(50, "")
	hubC := NewAggregator("hub-c", nil, "", nil)
	hubC.watcher = newFakeLocalWatcher()
	hubC.ctx = ctx
	hubC.peers["gpu1"] = &peerRuntime{
		cfg:      PeerConfig{Name: "gpu1", BaseURL: workerSrv.URL},
		hostname: "worker",
	}
	_, applyC := WireClusterStore(st, "hub-c", hubC, nil, nm)

	// 1. Removing alias "gpu1" records both "gpu1" and canonical "worker" tombstones.
	if err := hubC.RemovePeer("gpu1"); err != nil {
		t.Fatalf("RemovePeer(gpu1): %v", err)
	}
	afterRemove, _ := st.LoadSnapshot()
	if !strings.Contains(string(afterRemove.RemovedPeers), `"gpu1"`) || !strings.Contains(string(afterRemove.RemovedPeers), `"worker"`) {
		t.Fatalf("expected both gpu1 and worker tombstones, got %s", string(afterRemove.RemovedPeers))
	}

	// 2. Re-adding "gpu1" without NodeName resolves hostname="worker" via /api/health.
	// It must NOT self-destruct and must clear the orphaned "worker" tombstone from SQLite.
	if err := hubC.UpsertPeer(PeerConfig{Name: "gpu1", BaseURL: workerSrv.URL}, false); err != nil {
		t.Fatalf("UpsertPeer(gpu1): %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap, _ := st.LoadSnapshot()
		if healthHits.Load() >= 1 && wsDials.Load() >= 1 && string(snap.RemovedPeers) == "[]" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	snap, _ := st.LoadSnapshot()
	if string(snap.RemovedPeers) != "[]" {
		t.Fatalf("expected orphaned worker tombstone cleared after /api/health, got %s", string(snap.RemovedPeers))
	}
	if got := hubC.ExportPeerConfigs(); len(got) != 1 || got[0].Name != "gpu1" {
		t.Fatalf("re-added gpu1 self-destructed after /api/health: %+v", got)
	}

	// 3. A newer replicated snapshot still carrying stale removed_peers=["worker"] alongside live "gpu1"
	// must keep "gpu1" connected and clear "worker".
	peersJSON, _ := json.Marshal([]PeerConfig{{Name: "gpu1", BaseURL: workerSrv.URL}})
	pinsJSON, _ := json.Marshal([]notify.PinnedSession{{Node: "worker", Socket: "default", Session: "after-readd"}})
	if applied, err := applyC(store.ClusterSnapshot{
		Version:      snap.Version + 1,
		UpdatedAt:    time.Now().UTC().Add(time.Second),
		OriginNode:   "hub-d",
		Peers:        peersJSON,
		RemovedPeers: json.RawMessage(`["worker"]`),
		Pins:         pinsJSON,
	}); err != nil || !applied {
		t.Fatalf("applyC(stale canonical tombstone) = (%v, %v)", applied, err)
	}
	if got := hubC.ExportPeerConfigs(); len(got) != 1 || got[0].Name != "gpu1" {
		t.Fatalf("gpu1 was dropped by stale canonical tombstone while present in desired: %+v", got)
	}
	if rem := hubC.ExportRemovedPeers(); len(rem) != 0 {
		t.Fatalf("expected stale canonical tombstone cleared, got %+v", rem)
	}
	if pins := nm.ListPins(); len(pins) != 1 || pins[0].Node != "gpu1" || pins[0].Session != "after-readd" {
		t.Fatalf("expected pin translated to gpu1/after-readd, got %+v", pins)
	}

	// 4. An authoritative removal that omits "gpu1" and tombstones "worker" must still remove "gpu1".
	if applied, err := applyC(store.ClusterSnapshot{
		Version:      snap.Version + 2,
		UpdatedAt:    time.Now().UTC().Add(2 * time.Second),
		OriginNode:   "hub-d",
		Peers:        json.RawMessage(`[]`),
		RemovedPeers: json.RawMessage(`["worker"]`),
	}); err != nil || !applied {
		t.Fatalf("applyC(authoritative removal) = (%v, %v)", applied, err)
	}
	if got := hubC.ExportPeerConfigs(); len(got) != 0 {
		t.Fatalf("expected gpu1 dropped on authoritative worker removal, got %+v", got)
	}
}

func TestReplicatedAlertTranslatesAcrossPeerAliases(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	openWired := func(name string) (*store.Store, *Aggregator, *notify.Manager, func(store.ClusterSnapshot) (bool, error)) {
		st, err := store.Open(":memory:")
		if err != nil {
			t.Fatalf("store.Open(%s): %v", name, err)
		}
		t.Cleanup(func() { _ = st.Close() })
		nm, err := notify.NewManager(50, "")
		if err != nil {
			t.Fatalf("NewManager(%s): %v", name, err)
		}
		ag := NewAggregator(name, nil, "", nil)
		ag.watcher = newFakeLocalWatcher()
		ag.ctx = ctx
		_, apply := WireClusterStore(st, name, ag, nil, nm)
		return st, ag, nm, apply
	}

	alertsByID := func(nm *notify.Manager) map[string]notify.Alert {
		list, _ := nm.List(false, 50)
		m := make(map[string]notify.Alert, len(list))
		for _, a := range list {
			m[a.ID] = a
		}
		return m
	}

	stWorker, _, nmWorker, applyWorker := openWired("worker")
	stHub1, hub1, nmHub1, applyHub1 := openWired("hub1")
	_, hub2, nmHub2, applyHub2 := openWired("hub2")

	hub1.peers["gpu1"] = &peerRuntime{
		cfg:      PeerConfig{Name: "gpu1", BaseURL: "http://10.0.0.5:7681"},
		hostname: "worker",
	}
	hub2.peers["ml-box"] = &peerRuntime{
		cfg:      PeerConfig{Name: "ml-box", BaseURL: "http://10.0.0.5:7681"},
		hostname: "worker",
	}

	// 1. Worker-originated plain and socket-qualified alerts replicate to hub1 as @gpu1/<raw> (Node="gpu1")
	// and to hub2 as @ml-box/<raw> (Node="ml-box").
	if _, ok := nmWorker.Publish(notify.Alert{ID: "a-plain", Kind: notify.KindNeedsAttention, Node: "worker", PaneID: "%1", SessionName: "train", Body: "Allow?"}); !ok {
		t.Fatalf("publish a-plain failed")
	}
	if _, ok := nmWorker.Publish(notify.Alert{ID: "a-sock", Kind: notify.KindNeedsAttention, Node: "worker", PaneID: "custom-sock:%2", SessionName: "eval", Body: "Allow sock?"}); !ok {
		t.Fatalf("publish a-sock failed")
	}
	wSnap, _ := stWorker.LoadSnapshot()
	if applied, err := applyHub1(wSnap); err != nil || !applied {
		t.Fatalf("applyHub1(wSnap) = (%v, %v)", applied, err)
	}
	if applied, err := applyHub2(wSnap); err != nil || !applied {
		t.Fatalf("applyHub2(wSnap) = (%v, %v)", applied, err)
	}

	h1Alerts := alertsByID(nmHub1)
	if h1Alerts["a-plain"].Node != "gpu1" || h1Alerts["a-plain"].PaneID != "@gpu1/%1" ||
		h1Alerts["a-sock"].Node != "gpu1" || h1Alerts["a-sock"].PaneID != "@gpu1/custom-sock:%2" {
		t.Fatalf("hub1 alerts not translated to alias gpu1: %+v", h1Alerts)
	}
	h2Alerts := alertsByID(nmHub2)
	if h2Alerts["a-plain"].Node != "ml-box" || h2Alerts["a-plain"].PaneID != "@ml-box/%1" ||
		h2Alerts["a-sock"].Node != "ml-box" || h2Alerts["a-sock"].PaneID != "@ml-box/custom-sock:%2" {
		t.Fatalf("hub2 alerts not translated to alias ml-box: %+v", h2Alerts)
	}

	// 2. Hub1-originated alert for alias @gpu1/%3 persists canonically as @worker/%3 (Node="worker"),
	// localizes on worker to %3 (Node="worker"), on hub1 to @gpu1/%3 (Node="gpu1"), and on hub2 to @ml-box/%3 (Node="ml-box").
	if _, ok := nmHub1.Publish(notify.Alert{ID: "a-hub", Kind: notify.KindNeedsAttention, Node: "gpu1", PaneID: "@gpu1/%3", SessionName: "build", Body: "Proceed?"}); !ok {
		t.Fatalf("publish a-hub failed")
	}
	h1Snap, _ := stHub1.LoadSnapshot()
	var dbAlerts []notify.Alert
	if err := json.Unmarshal(h1Snap.Alerts, &dbAlerts); err != nil {
		t.Fatalf("unmarshal hub1 db alerts: %v", err)
	}
	var foundHubCanonical bool
	for _, a := range dbAlerts {
		if a.ID == "a-hub" {
			if a.Node != "worker" || a.PaneID != "@worker/%3" {
				t.Fatalf("a-hub not stored canonically: %+v", a)
			}
			foundHubCanonical = true
		}
	}
	if !foundHubCanonical {
		t.Fatalf("missing a-hub in canonical SQLite snapshot: %+v", dbAlerts)
	}
	if applied, err := applyWorker(h1Snap); err != nil || !applied {
		t.Fatalf("applyWorker(h1Snap) = (%v, %v)", applied, err)
	}
	if applied, err := applyHub2(h1Snap); err != nil || !applied {
		t.Fatalf("applyHub2(h1Snap) = (%v, %v)", applied, err)
	}
	if got := alertsByID(nmHub1)["a-hub"]; got.Node != "gpu1" || got.PaneID != "@gpu1/%3" {
		t.Fatalf("hub1 a-hub = %+v, want gpu1 / @gpu1/%%3", got)
	}
	if got := alertsByID(nmWorker)["a-hub"]; got.Node != "worker" || got.PaneID != "%3" {
		t.Fatalf("worker a-hub = %+v, want worker / %%3", got)
	}
	if got := alertsByID(nmHub2)["a-hub"]; got.Node != "ml-box" || got.PaneID != "@ml-box/%3" {
		t.Fatalf("hub2 a-hub = %+v, want ml-box / @ml-box/%%3", got)
	}

	// 3. Deferred resolution: alert received before /api/health resolves alias hostname is re-localized without bumping DB version.
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	workerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]any{"hostname": "worker"})
		case "/ws/events":
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.WriteJSON(HubEvent{Type: "snapshot", Timestamp: time.Now(), Panes: []AggregatedPane{}})
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	defer workerSrv.Close()

	stLate, hubLate, nmLate, applyLate := openWired("hub-late")
	if applied, err := applyLate(h1Snap); err != nil || !applied {
		t.Fatalf("applyLate(h1Snap) = (%v, %v)", applied, err)
	}
	beforeVer, _ := stLate.LoadSnapshot()
	if got := alertsByID(nmLate)["a-plain"]; got.Node != "worker" || got.PaneID != "@worker/%1" {
		t.Fatalf("expected unresolved hubLate alert to stay worker / @worker/%%1 initially, got %+v", got)
	}
	if err := hubLate.Start(ctx, []PeerConfig{{Name: "gpu1", BaseURL: workerSrv.URL}}); err != nil {
		t.Fatalf("hubLate.Start: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got := alertsByID(nmLate)["a-plain"]; got.Node == "gpu1" && got.PaneID == "@gpu1/%1" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := alertsByID(nmLate)["a-plain"]; got.Node != "gpu1" || got.PaneID != "@gpu1/%1" {
		t.Fatalf("expected hubLate alert re-localized to gpu1 / @gpu1/%%1 after /api/health, got %+v", got)
	}
	if got := alertsByID(nmLate)["a-sock"]; got.Node != "gpu1" || got.PaneID != "@gpu1/custom-sock:%2" {
		t.Fatalf("expected hubLate sock alert re-localized to gpu1 / @gpu1/custom-sock:%%2, got %+v", got)
	}
	afterVer, _ := stLate.LoadSnapshot()
	if afterVer.Version != beforeVer.Version {
		t.Fatalf("re-localization must not bump DB version: before=%d after=%d", beforeVer.Version, afterVer.Version)
	}
}

func TestPinnedSessionOwnershipTranslatesAcrossPeerAliases(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	openWired := func(name string) (*store.Store, *Aggregator, *notify.Manager, func(store.ClusterSnapshot) (bool, error)) {
		st, err := store.Open(":memory:")
		if err != nil {
			t.Fatalf("store.Open(%s): %v", name, err)
		}
		t.Cleanup(func() { _ = st.Close() })
		nm, err := notify.NewManager(50, "")
		if err != nil {
			t.Fatalf("NewManager(%s): %v", name, err)
		}
		ag := NewAggregator(name, nil, "", nil)
		ag.watcher = newFakeLocalWatcher()
		ag.ctx = ctx
		_, apply := WireClusterStore(st, name, ag, nil, nm)
		return st, ag, nm, apply
	}

	stWorker, _, nmWorker, applyWorker := openWired("worker")
	stHub1, hub1, nmHub1, applyHub1 := openWired("hub1")
	_, hub2, nmHub2, applyHub2 := openWired("hub2")

	hub1.peers["gpu1"] = &peerRuntime{
		cfg:      PeerConfig{Name: "gpu1", BaseURL: "http://10.0.0.5:7681"},
		hostname: "worker",
	}
	hub2.peers["ml-box"] = &peerRuntime{
		cfg:      PeerConfig{Name: "ml-box", BaseURL: "http://10.0.0.5:7681"},
		hostname: "worker",
	}

	// 1. Pin created on worker ("train") -> canonical SQLite stores Node="worker".
	// Translated to "gpu1" on hub1 and "ml-box" on hub2.
	if _, err := nmWorker.PinSession(notify.PinnedSession{Node: "worker", Socket: "default", Session: "train"}); err != nil {
		t.Fatalf("worker PinSession(train): %v", err)
	}
	wSnap, _ := stWorker.LoadSnapshot()
	if applied, err := applyHub1(wSnap); err != nil || !applied {
		t.Fatalf("applyHub1(wSnap) = (%v, %v)", applied, err)
	}
	if applied, err := applyHub2(wSnap); err != nil || !applied {
		t.Fatalf("applyHub2(wSnap) = (%v, %v)", applied, err)
	}
	if got := nmHub1.ListPins(); len(got) != 1 || got[0].Node != "gpu1" || got[0].Session != "train" {
		t.Fatalf("hub1 pins = %+v, want [{Node:gpu1 Session:train}]", got)
	}
	if got := nmHub2.ListPins(); len(got) != 1 || got[0].Node != "ml-box" || got[0].Session != "train" {
		t.Fatalf("hub2 pins = %+v, want [{Node:ml-box Session:train}]", got)
	}

	// 2. Pin created on hub1 for alias "gpu1" ("eval") -> persisted canonically as Node="worker".
	// Hub1 keeps "gpu1", worker receives "worker", hub2 receives "ml-box".
	if _, err := nmHub1.PinSession(notify.PinnedSession{Node: "gpu1", Socket: "default", Session: "eval"}); err != nil {
		t.Fatalf("hub1 PinSession(eval): %v", err)
	}
	h1Snap, _ := stHub1.LoadSnapshot()
	var dbPins []notify.PinnedSession
	if err := json.Unmarshal(h1Snap.Pins, &dbPins); err != nil {
		t.Fatalf("unmarshal hub1 db pins: %v", err)
	}
	for _, p := range dbPins {
		if p.Node != "worker" {
			t.Fatalf("expected canonical pin ownership Node=worker in SQLite, got %+v", dbPins)
		}
	}
	if applied, err := applyWorker(h1Snap); err != nil || !applied {
		t.Fatalf("applyWorker(h1Snap) = (%v, %v)", applied, err)
	}
	if applied, err := applyHub2(h1Snap); err != nil || !applied {
		t.Fatalf("applyHub2(h1Snap) = (%v, %v)", applied, err)
	}
	if got := nmHub1.ListPins(); len(got) != 2 || got[0].Node != "gpu1" || got[1].Node != "gpu1" {
		t.Fatalf("hub1 pins after eval = %+v, want both Node=gpu1", got)
	}
	if got := nmWorker.ListPins(); len(got) != 2 || got[0].Node != "worker" || got[1].Node != "worker" {
		t.Fatalf("worker pins after eval = %+v, want both Node=worker", got)
	}
	if got := nmHub2.ListPins(); len(got) != 2 || got[0].Node != "ml-box" || got[1].Node != "ml-box" {
		t.Fatalf("hub2 pins after eval = %+v, want both Node=ml-box", got)
	}

	// 3. Unpinning "gpu1"/"train" on hub1 removes canonical "worker"/"train" everywhere.
	if _, err := nmHub1.UnpinSession("gpu1", "default", "train"); err != nil {
		t.Fatalf("hub1 UnpinSession(train): %v", err)
	}
	h1After, _ := stHub1.LoadSnapshot()
	_, _ = applyWorker(h1After)
	_, _ = applyHub2(h1After)
	if got := nmWorker.ListPins(); len(got) != 1 || got[0].Session != "eval" || got[0].Node != "worker" {
		t.Fatalf("worker pins after unpin = %+v, want only worker/eval", got)
	}
	if got := nmHub2.ListPins(); len(got) != 1 || got[0].Session != "eval" || got[0].Node != "ml-box" {
		t.Fatalf("hub2 pins after unpin = %+v, want only ml-box/eval", got)
	}

	// 4. Deferred resolution: pin arriving before /api/health resolves alias hostname is re-localized once resolved.
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	workerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(map[string]any{"hostname": "worker"})
		case "/ws/events":
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.WriteJSON(HubEvent{Type: "snapshot", Timestamp: time.Now(), Panes: []AggregatedPane{}})
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	defer workerSrv.Close()

	stLate, hubLate, nmLate, applyLate := openWired("hub-late")
	if applied, err := applyLate(h1After); err != nil || !applied {
		t.Fatalf("applyLate(h1After) = (%v, %v)", applied, err)
	}
	beforeVer, _ := stLate.LoadSnapshot()
	if got := nmLate.ListPins(); len(got) != 1 || got[0].Node != "worker" {
		t.Fatalf("expected unresolved hubLate pin to stay Node=worker initially, got %+v", got)
	}
	if err := hubLate.Start(ctx, []PeerConfig{{Name: "gpu1", BaseURL: workerSrv.URL}}); err != nil {
		t.Fatalf("hubLate.Start: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got := nmLate.ListPins(); len(got) == 1 && got[0].Node == "gpu1" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := nmLate.ListPins(); len(got) != 1 || got[0].Node != "gpu1" || got[0].Session != "eval" {
		t.Fatalf("expected hubLate pin re-localized to gpu1/eval after /api/health, got %+v", got)
	}
	afterVer, _ := stLate.LoadSnapshot()
	if afterVer.Version != beforeVer.Version {
		t.Fatalf("re-localization must not bump DB version: before=%d after=%d", beforeVer.Version, afterVer.Version)
	}
}
