package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/hub"
	"github.com/Gold-Farmer/rmux/internal/notify"
	"github.com/Gold-Farmer/rmux/internal/store"
	"github.com/Gold-Farmer/rmux/internal/tmux"
)

func TestMigrateLegacyPinsIntoEmptySQLite(t *testing.T) {
	t.Run("imports deduplicated normalized pins when sqlite is empty", func(t *testing.T) {
		dir := t.TempDir()
		legacyPath := filepath.Join(dir, "pins.json")
		raw := `[
			{"node":"gpu1","session":"train"},
			{"node":"gpu1","socket":"default","session":"train"},
			{"node":"hub","socket":"work","session":"agent-1"},
			{"node":"hub","session":"   "}
		]`
		if err := os.WriteFile(legacyPath, []byte(raw), 0600); err != nil {
			t.Fatalf("WriteFile legacy pins: %v", err)
		}

		st, err := store.Open(filepath.Join(dir, "rtd.db"))
		if err != nil {
			t.Fatalf("store.Open: %v", err)
		}
		defer st.Close()

		migrated, err := migrateLegacyPins(st, legacyPath, "hub-main")
		if err != nil {
			t.Fatalf("migrateLegacyPins: %v", err)
		}
		if !migrated {
			t.Fatalf("expected migrated=true")
		}

		snap, err := st.LoadSnapshot()
		if err != nil {
			t.Fatalf("LoadSnapshot: %v", err)
		}
		if snap.Version != 1 || snap.OriginNode != "hub-main" {
			t.Fatalf("snap = (v=%d origin=%q), want (1 hub-main)", snap.Version, snap.OriginNode)
		}

		notifier, err := notify.NewManagerWithPins(50, "", "")
		if err != nil {
			t.Fatalf("NewManagerWithPins: %v", err)
		}
		rules, _ := detector.NewRuleStore("")
		agg := hub.NewAggregator("hub-main", nil, "", nil)
		hub.WireClusterStore(st, "hub-main", agg, rules, notifier)

		pins := notifier.ListPins()
		if len(pins) != 2 {
			t.Fatalf("restored pins = %+v, want 2", pins)
		}
		if pins[0].Node != "gpu1" || pins[0].Socket != "default" || pins[0].Session != "train" {
			t.Fatalf("pins[0] = %+v, want gpu1/default/train", pins[0])
		}
		if pins[1].Node != "hub" || pins[1].Socket != "work" || pins[1].Session != "agent-1" {
			t.Fatalf("pins[1] = %+v, want hub/work/agent-1", pins[1])
		}
	})

	t.Run("does not re-import when sqlite already has state", func(t *testing.T) {
		dir := t.TempDir()
		legacyPath := filepath.Join(dir, "pins.json")
		if err := os.WriteFile(legacyPath, []byte(`[{"node":"gpu1","session":"stale"}]`), 0600); err != nil {
			t.Fatalf("WriteFile legacy pins: %v", err)
		}

		st, err := store.Open(filepath.Join(dir, "rtd.db"))
		if err != nil {
			t.Fatalf("store.Open: %v", err)
		}
		defer st.Close()

		// Simulate a cluster where the user already unpinned everything at v2.
		if _, err := st.SaveSection(store.SectionRules, []detector.ActionRule{}, "hub-main"); err != nil {
			t.Fatalf("SaveSection rules: %v", err)
		}
		if _, err := st.SaveSection(store.SectionPins, []notify.PinnedSession{}, "hub-main"); err != nil {
			t.Fatalf("SaveSection pins: %v", err)
		}

		migrated, err := migrateLegacyPins(st, legacyPath, "hub-main")
		if err != nil || migrated {
			t.Fatalf("migrateLegacyPins = (%v, %v), want (false, nil)", migrated, err)
		}

		snap, err := st.LoadSnapshot()
		if err != nil {
			t.Fatalf("LoadSnapshot: %v", err)
		}
		if snap.Version != 2 || string(snap.Pins) != "[]" {
			t.Fatalf("existing sqlite state altered: v=%d pins=%s", snap.Version, string(snap.Pins))
		}
	})

	t.Run("missing or empty legacy file leaves db at version 0", func(t *testing.T) {
		dir := t.TempDir()
		st, err := store.Open(":memory:")
		if err != nil {
			t.Fatalf("store.Open: %v", err)
		}
		defer st.Close()

		if migrated, err := migrateLegacyPins(st, filepath.Join(dir, "missing.json"), "hub-main"); err != nil || migrated {
			t.Fatalf("missing file = (%v, %v), want (false, nil)", migrated, err)
		}

		emptyPath := filepath.Join(dir, "empty.json")
		if err := os.WriteFile(emptyPath, []byte(`[]`), 0600); err != nil {
			t.Fatalf("WriteFile empty: %v", err)
		}
		if migrated, err := migrateLegacyPins(st, emptyPath, "hub-main"); err != nil || migrated {
			t.Fatalf("empty array = (%v, %v), want (false, nil)", migrated, err)
		}

		snap, _ := st.LoadSnapshot()
		if snap.Version != 0 {
			t.Fatalf("expected db version 0, got %d", snap.Version)
		}
	})

	t.Run("corrupt legacy file returns error without bumping db version", func(t *testing.T) {
		dir := t.TempDir()
		badPath := filepath.Join(dir, "pins.json")
		if err := os.WriteFile(badPath, []byte(`{not-json`), 0600); err != nil {
			t.Fatalf("WriteFile bad: %v", err)
		}
		st, err := store.Open(":memory:")
		if err != nil {
			t.Fatalf("store.Open: %v", err)
		}
		defer st.Close()

		if migrated, err := migrateLegacyPins(st, badPath, "hub-main"); err == nil || migrated {
			t.Fatalf("corrupt file = (%v, %v), want (false, non-nil err)", migrated, err)
		}
		snap, _ := st.LoadSnapshot()
		if snap.Version != 0 {
			t.Fatalf("expected db version 0 after error, got %d", snap.Version)
		}
	})
}

func TestBridgeHubEventDeduplicatesAcrossReplicationAndWS(t *testing.T) {
	notifier, err := notify.NewManagerWithPins(50, "", "")
	if err != nil {
		t.Fatalf("NewManagerWithPins: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	ev := hub.HubEvent{
		Type:      "attention",
		EventID:   "ev_deadbeef01020304",
		Timestamp: now,
		Pane: &hub.AggregatedPane{
			PaneState: detector.PaneState{
				Pane:    tmux.Pane{PaneID: "@worker/%1", SessionName: "train", Target: "worker/train:0.0"},
				Status:  detector.StatusNeedsAttention,
				Preview: "Allow command?",
			},
			Node: "worker",
		},
	}

	bridgeHubEvent(notifier, "hub", ev)
	if ok, err := notifier.Ack(ev.EventID); err != nil || !ok {
		t.Fatalf("Ack replicated alert failed: ok=%v err=%v", ok, err)
	}
	// Forwarded WS event arriving later with the same EventID must not duplicate.
	bridgeHubEvent(notifier, "hub", ev)

	alerts, unread := notifier.List(false, 20)
	if len(alerts) != 1 || unread != 0 || alerts[0].ID != ev.EventID || !alerts[0].Acked {
		t.Fatalf("expected single acked alert %s, got len=%d unread=%d alerts=%+v", ev.EventID, len(alerts), unread, alerts)
	}
}
