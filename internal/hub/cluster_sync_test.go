package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
	agg.SetOnPeersChange(func([]PeerConfig) {
		cbCalls.Add(1)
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
	agg.SetOnPeersChange(func(peers []PeerConfig) {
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
