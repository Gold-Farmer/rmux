package store

import (
	"encoding/json"
	"path/filepath"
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
