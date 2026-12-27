package store

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestSQLiteStoreSaveReloadAndVersionedSync(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "rtd", "rtd.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	snap0, err := st.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot initial: %v", err)
	}
	if snap0.Version != 0 {
		t.Fatalf("initial version = %d, want 0", snap0.Version)
	}

	snap1, err := st.SaveSection(SectionPins, []map[string]string{{"node": "hub", "session": "agent-1"}}, "hub")
	if err != nil {
		t.Fatalf("SaveSection pins: %v", err)
	}
	if snap1.Version != 1 || snap1.OriginNode != "hub" {
		t.Fatalf("snap1 = (v=%d origin=%q), want (1 hub)", snap1.Version, snap1.OriginNode)
	}

	snap2, err := st.SaveSection(SectionPeers, []map[string]string{{"name": "gpu1"}}, "hub")
	if err != nil {
		t.Fatalf("SaveSection peers: %v", err)
	}
	if snap2.Version != 2 {
		t.Fatalf("snap2 version = %d, want 2", snap2.Version)
	}
	_ = st.Close()

	// Reopen from disk and verify both sections & version survived restart
	st2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer st2.Close()
	reloaded, err := st2.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot reloaded: %v", err)
	}
	if reloaded.Version != 2 || len(reloaded.Pins) == 0 || len(reloaded.Peers) == 0 {
		t.Fatalf("reloaded snapshot incomplete: %+v", reloaded)
	}

	// Replicate to a fresh peer node DB
	peerDB, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open peerDB: %v", err)
	}
	defer peerDB.Close()

	applied, cur, err := peerDB.ApplyRemoteSnapshot(reloaded)
	if err != nil || !applied || cur.Version != 2 {
		t.Fatalf("ApplyRemoteSnapshot to fresh peer = (applied=%v v=%d err=%v)", applied, cur.Version, err)
	}

	// Older snapshot must be rejected
	stale := reloaded
	stale.Version = 1
	stale.Pins = json.RawMessage(`[]`)
	applied, cur, err = peerDB.ApplyRemoteSnapshot(stale)
	if err != nil || applied || cur.Version != 2 {
		t.Fatalf("stale snapshot should be rejected: applied=%v v=%d err=%v", applied, cur.Version, err)
	}

	// Same version with newer timestamp is accepted
	tieBreak := reloaded
	tieBreak.UpdatedAt = reloaded.UpdatedAt.Add(2 * time.Second)
	applied, _, err = peerDB.ApplyRemoteSnapshot(tieBreak)
	if err != nil || !applied {
		t.Fatalf("tie-break newer timestamp should be applied: applied=%v err=%v", applied, err)
	}
}

func TestSQLiteStoreAllSectionsConcurrencyAndEdgeCases(t *testing.T) {
	// Invalid DB path beneath a regular file must fail cleanly.
	blocker := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blocker, []byte("x"), 0600); err != nil {
		t.Fatalf("WriteFile blocker: %v", err)
	}
	if _, err := Open(filepath.Join(blocker, "rtd.db")); err == nil {
		t.Fatalf("expected Open to fail under a regular file path")
	}

	dbPath := filepath.Join(t.TempDir(), "cluster", "rtd.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	// Persist all 5 sections sequentially and verify monotonic versioning.
	sections := []struct {
		name string
		val  any
	}{
		{SectionPeers, []map[string]string{{"name": "gpu1", "base_url": "http://10.0.0.2:7681"}}},
		{SectionRules, []map[string]any{{"id": "r1", "action": "ignore", "pattern": "DEBUG"}}},
		{SectionNotifyConfig, map[string]any{"notify_on_new_text": false, "cooldown_seconds": 12}},
		{SectionPins, []map[string]string{{"node": "gpu1", "socket": "default", "session": "train"}}},
		{SectionAlerts, []map[string]any{{"id": "al_1", "kind": "needs_attention", "acked": true}}},
	}
	for i, s := range sections {
		snap, err := st.SaveSection(s.name, s.val, "hub-a")
		if err != nil {
			t.Fatalf("SaveSection(%s): %v", s.name, err)
		}
		if snap.Version != uint64(i+1) {
			t.Fatalf("after %s: version = %d, want %d", s.name, snap.Version, i+1)
		}
	}

	// Version 0 remote snapshot must be ignored.
	if applied, cur, err := st.ApplyRemoteSnapshot(ClusterSnapshot{Version: 0}); err != nil || applied || cur.Version != 5 {
		t.Fatalf("version-0 snapshot: applied=%v v=%d err=%v", applied, cur.Version, err)
	}

	// Same version with older or equal timestamp must be rejected.
	curSnap, err := st.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	sameOlder := curSnap
	sameOlder.UpdatedAt = curSnap.UpdatedAt.Add(-time.Second)
	if applied, _, err := st.ApplyRemoteSnapshot(sameOlder); err != nil || applied {
		t.Fatalf("same version older timestamp must be rejected: applied=%v err=%v", applied, err)
	}
	if applied, _, err := st.ApplyRemoteSnapshot(curSnap); err != nil || applied {
		t.Fatalf("identical snapshot must be rejected: applied=%v err=%v", applied, err)
	}

	// Partial newer remote snapshot updates provided section without wiping omitted sections.
	partial := ClusterSnapshot{
		Version:    10,
		UpdatedAt:  time.Now().UTC(),
		OriginNode: "hub-b",
		Pins:       json.RawMessage(`[{"node":"gpu1","socket":"default","session":"eval"}]`),
	}
	applied, afterPartial, err := st.ApplyRemoteSnapshot(partial)
	if err != nil || !applied || afterPartial.Version != 10 {
		t.Fatalf("partial newer snapshot failed: applied=%v v=%d err=%v", applied, afterPartial.Version, err)
	}
	if len(afterPartial.Rules) == 0 || len(afterPartial.Peers) == 0 || len(afterPartial.Alerts) == 0 {
		t.Fatalf("partial snapshot unexpectedly wiped omitted sections: %+v", afterPartial)
	}

	// Concurrent writes + reads under -race on on-disk WAL DB must produce zero SQLITE_BUSY errors.
	const writers = 12
	var wg sync.WaitGroup
	errCh := make(chan error, writers*2)
	for i := 0; i < writers; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			if _, err := st.SaveSection(SectionPins, []map[string]string{{"session": fmt.Sprintf("s-%d", i)}}, "hub-a"); err != nil {
				errCh <- err
			}
		}(i)
		go func() {
			defer wg.Done()
			if _, err := st.LoadSnapshot(); err != nil {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent SQLite op failed: %v", err)
	}
	finalSnap, err := st.LoadSnapshot()
	if err != nil {
		t.Fatalf("final LoadSnapshot: %v", err)
	}
	if finalSnap.Version != 10+writers {
		t.Fatalf("final version = %d, want %d", finalSnap.Version, 10+writers)
	}

	// SaveSections persists peers + removed_peers atomically with a single version bump.
	multiSnap, err := st.SaveSections(map[string]any{
		SectionPeers:        []map[string]string{{"name": "node-a", "base_url": "http://10.0.0.1:7681"}},
		SectionRemovedPeers: []string{"node-old"},
	}, "hub-a")
	if err != nil {
		t.Fatalf("SaveSections: %v", err)
	}
	if multiSnap.Version != finalSnap.Version+1 {
		t.Fatalf("SaveSections version = %d, want %d", multiSnap.Version, finalSnap.Version+1)
	}
	if string(multiSnap.RemovedPeers) != `["node-old"]` {
		t.Fatalf("SaveSections RemovedPeers = %s, want [\"node-old\"]", string(multiSnap.RemovedPeers))
	}
	replica, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open replica: %v", err)
	}
	defer replica.Close()
	applied, repSnap, err := replica.ApplyRemoteSnapshot(multiSnap)
	if err != nil || !applied || string(repSnap.RemovedPeers) != `["node-old"]` {
		t.Fatalf("ApplyRemoteSnapshot RemovedPeers = (applied=%v raw=%s err=%v)", applied, string(repSnap.RemovedPeers), err)
	}

	// SaveSectionsWithDefaults seeds only missing sections without overwriting existing rows.
	seedDB, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open seedDB: %v", err)
	}
	defer seedDB.Close()
	if _, err := seedDB.SaveSection(SectionRemovedPeers, []string{"node-old"}, "hub-a"); err != nil {
		t.Fatalf("seedDB SaveSection removed_peers: %v", err)
	}
	seeded, err := seedDB.SaveSectionsWithDefaults(
		map[string]any{SectionPins: []map[string]string{{"session": "new-pin"}}},
		map[string]any{
			SectionRules:        []map[string]string{{"id": "seed-rule"}},
			SectionRemovedPeers: []string{"should-not-overwrite"},
		},
		"hub-b",
	)
	if err != nil {
		t.Fatalf("SaveSectionsWithDefaults: %v", err)
	}
	if string(seeded.RemovedPeers) != `["node-old"]` {
		t.Fatalf("SaveSectionsWithDefaults overwrote existing removed_peers: %s", string(seeded.RemovedPeers))
	}
	if string(seeded.Rules) != `[{"id":"seed-rule"}]` {
		t.Fatalf("SaveSectionsWithDefaults did not seed missing rules: %s", string(seeded.Rules))
	}
}
