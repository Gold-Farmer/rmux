package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/notify"
	"github.com/Gold-Farmer/rmux/internal/store"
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

	// Replicate v2 removing peer-old and updating peer-a.
	p2, _ := json.Marshal([]PeerConfig{
		{Name: "peer-a", BaseURL: "http://127.0.0.1:28002", Token: "tok2"},
	})
	if applied, err := applySnap(store.ClusterSnapshot{
		Version:    2,
		UpdatedAt:  time.Now().UTC().Add(time.Second),
		OriginNode: "hub",
		Peers:      p2,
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
