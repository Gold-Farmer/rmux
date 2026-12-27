package notify

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestDiffNewLines(t *testing.T) {
	prev := []string{"line 1", "line 2", "line 3"}
	curr := []string{"line 2", "line 3", "line 4", "line 5"}
	got := DiffNewLines(prev, curr)
	if strings.Join(got, "|") != "line 4|line 5" {
		t.Fatalf("got %v, want [line 4 line 5]", got)
	}

	if gotSame := DiffNewLines(prev, prev); len(gotSame) != 0 {
		t.Fatalf("expected no diff for identical lines, got %v", gotSame)
	}
}

func TestManagerPublishFilterAndAck(t *testing.T) {
	m, err := NewManager(50, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	cfg := DefaultConfig()
	cfg.CooldownSeconds = 60
	cfg.MinNewChars = 4
	cfg.IgnoreSessionRegex = "^logs-"
	if err := m.UpdateConfig(cfg); err != nil {
		t.Fatalf("UpdateConfig: %v", err)
	}

	// 1. Too short -> filtered
	if _, ok := m.Publish(Alert{Kind: KindNewText, PaneID: "%1", SessionName: "work", Body: "ok"}); ok {
		t.Fatalf("expected short new_text to be filtered")
	}

	// 2. Ignored session -> filtered
	if _, ok := m.Publish(Alert{Kind: KindNewText, PaneID: "%2", SessionName: "logs-api", Body: "server started"}); ok {
		t.Fatalf("expected ignored session to be filtered")
	}

	// 3. Valid new_text -> emitted
	a1, ok := m.Publish(Alert{Kind: KindNewText, PaneID: "%1", SessionName: "work", Body: "Build finished!"})
	if !ok {
		t.Fatalf("expected valid new_text alert to be emitted")
	}

	// 4. Second new_text within cooldown -> rate limited
	if _, ok := m.Publish(Alert{Kind: KindNewText, PaneID: "%1", SessionName: "work", Body: "Another line"}); ok {
		t.Fatalf("expected cooldown to suppress rapid second new_text")
	}

	// 5. needs_attention bypasses new_text cooldown -> emitted
	a2, ok := m.Publish(Alert{Kind: KindNeedsAttention, PaneID: "%1", SessionName: "work", Body: "Proceed? [Y/n]"})
	if !ok {
		t.Fatalf("expected needs_attention alert to be emitted")
	}

	list, unread := m.List(true, 10)
	if unread != 2 || len(list) != 2 {
		t.Fatalf("got unread=%d len=%d, want 2", unread, len(list))
	}

	// 6. Ack one
	if ok, err := m.Ack(a1.ID); err != nil || !ok {
		t.Fatalf("expected Ack(%s) to succeed, got ok=%v err=%v", a1.ID, ok, err)
	}
	_, unread = m.List(true, 10)
	if unread != 1 {
		t.Fatalf("got unread=%d after ack, want 1", unread)
	}

	// 7. Ack all for pane
	if n, err := m.AckAll("%1"); err != nil || n != 1 {
		t.Fatalf("expected AckAll to ack 1 remaining alert (%s), got n=%d err=%v", a2.ID, n, err)
	}
	_, unread = m.List(true, 10)
	if unread != 0 {
		t.Fatalf("expected 0 unread, got %d", unread)
	}
}

func TestNewManagerLoadsReadOnlyConfigWithoutRewriting(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "notify.json")
	raw := `{"notify_on_new_text":true,"cooldown_seconds":-5,"min_new_chars":0,"ignore_session_regex":"^logs-"}`
	if err := os.WriteFile(cfgPath, []byte(raw), 0444); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := os.Chmod(dir, 0555); err != nil {
		t.Fatalf("Chmod dir: %v", err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(dir, 0755)
		_ = os.Chmod(cfgPath, 0644)
	})

	m, err := NewManager(50, cfgPath)
	if err != nil {
		t.Fatalf("NewManager on read-only config failed: %v", err)
	}

	got := m.GetConfig()
	if !got.NotifyOnNewText || got.CooldownSeconds != 0 || got.MinNewChars != 1 {
		t.Fatalf("unexpected normalized config: %+v", got)
	}
	if _, ok := m.Publish(Alert{Kind: KindNewText, PaneID: "%1", SessionName: "logs-1", Body: "hello world"}); ok {
		t.Fatalf("expected loaded ignore_session_regex to filter alert")
	}

	after, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("ReadFile after load: %v", err)
	}
	if string(after) != raw {
		t.Fatalf("config file was rewritten on load: got %q, want %q", string(after), raw)
	}

	// Verify invalid regex is still rejected without touching file.
	badDir := t.TempDir()
	badPath := filepath.Join(badDir, "bad.json")
	if err := os.WriteFile(badPath, []byte(`{"ignore_session_regex":"[invalid"}`), 0444); err != nil {
		t.Fatalf("WriteFile bad config: %v", err)
	}
	if _, err := NewManager(50, badPath); err == nil {
		t.Fatalf("expected NewManager to reject invalid ignore_session_regex")
	}
}

func TestAutoHandledAlertRespectsSessionRegexes(t *testing.T) {
	m, err := NewManager(50, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	cfg := DefaultConfig()
	cfg.IgnoreSessionRegex = "^noisy-"
	cfg.OnlySessionRegex = "^agent-"
	if err := m.UpdateConfig(cfg); err != nil {
		t.Fatalf("UpdateConfig: %v", err)
	}

	if _, ok := m.Publish(Alert{Kind: KindAutoHandled, PaneID: "%1", SessionName: "noisy-1", Body: "auto"}); ok {
		t.Fatalf("expected auto_handled alert for ignored session to be filtered")
	}
	if _, ok := m.Publish(Alert{Kind: KindAutoHandled, PaneID: "%2", SessionName: "other-1", Body: "auto"}); ok {
		t.Fatalf("expected auto_handled alert outside only_session_regex to be filtered")
	}
	if _, ok := m.Publish(Alert{Kind: KindAutoHandled, PaneID: "%3", SessionName: "agent-1", Body: "auto"}); !ok {
		t.Fatalf("expected auto_handled alert matching only_session_regex to be emitted")
	}
}

func TestSubscribeWithSnapshotAtomic(t *testing.T) {
	m, err := NewManager(200, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	cfg := DefaultConfig()
	cfg.CooldownSeconds = 0
	cfg.MinNewChars = 1
	if err := m.UpdateConfig(cfg); err != nil {
		t.Fatalf("UpdateConfig: %v", err)
	}

	// Publish concurrently with SubscribeWithSnapshot; every ID must appear in either snapshot or live channel, never both.
	const total = 25
	for round := 0; round < 10; round++ {
		_ = m.Clear()
		done := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer close(done)
			for i := 0; i < total; i++ {
				id := fmt.Sprintf("r%d-a-%03d", round, i)
				m.Publish(Alert{ID: id, Kind: KindAutoHandled, PaneID: "%1", SessionName: "agent", Body: id})
			}
		}()

		snap, unread, gotCfg, _, ch, unsub := m.SubscribeWithSnapshot(200)
		if unread != len(snap) {
			unsub()
			wg.Wait()
			t.Fatalf("unread=%d != len(snap)=%d", unread, len(snap))
		}
		if gotCfg.MinNewChars != 1 {
			unsub()
			wg.Wait()
			t.Fatalf("unexpected cfg: %+v", gotCfg)
		}
		seen := make(map[string]bool, total)
		for _, a := range snap {
			if seen[a.ID] {
				unsub()
				wg.Wait()
				t.Fatalf("duplicate alert %s in snapshot", a.ID)
			}
			seen[a.ID] = true
		}
		for {
			select {
			case ev := <-ch:
				if ev.Type == "alert" && ev.Alert != nil {
					if seen[ev.Alert.ID] {
						unsub()
						wg.Wait()
						t.Fatalf("duplicate alert %s appeared in both snapshot and live channel", ev.Alert.ID)
					}
					seen[ev.Alert.ID] = true
				}
			case <-done:
				for {
					select {
					case ev := <-ch:
						if ev.Type == "alert" && ev.Alert != nil {
							if seen[ev.Alert.ID] {
								unsub()
								wg.Wait()
								t.Fatalf("duplicate alert %s appeared in both snapshot and live channel", ev.Alert.ID)
							}
							seen[ev.Alert.ID] = true
						}
					default:
						goto roundDone
					}
				}
			}
		}
	roundDone:
		unsub()
		wg.Wait()
		if len(seen) != total {
			t.Fatalf("round %d: saw %d alerts across snapshot+stream, want %d", round, len(seen), total)
		}
	}
}

func TestBroadcastOverflowClosesSlowSubscriber(t *testing.T) {
	m, err := NewManager(200, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	cfg := DefaultConfig()
	cfg.CooldownSeconds = 0
	cfg.MinNewChars = 1
	if err := m.UpdateConfig(cfg); err != nil {
		t.Fatalf("UpdateConfig: %v", err)
	}

	_, _, _, _, ch, unsub := m.SubscribeWithSnapshot(50)
	// Publish more than the 32-event subscriber buffer without reading from ch.
	for i := 0; i < 40; i++ {
		m.Publish(Alert{
			ID:          fmt.Sprintf("ov-%02d", i),
			Kind:        KindAutoHandled,
			PaneID:      "%1",
			SessionName: "agent",
			Body:        "burst",
		})
	}

	// Drain buffered events and confirm channel was closed on overflow.
	drained := 0
	closed := false
	for i := 0; i < 40; i++ {
		if _, ok := <-ch; !ok {
			closed = true
			break
		}
		drained++
	}
	if !closed {
		t.Fatalf("expected slow subscriber channel to close on overflow (drained=%d)", drained)
	}
	if drained != 32 {
		t.Fatalf("drained %d events before close, want buffer capacity 32", drained)
	}

	// Calling unsub after overflow eviction must be safe (no panic / double close).
	unsub()
	// Subsequent publishes must also remain safe.
	m.Publish(Alert{ID: "after-ov", Kind: KindAutoHandled, PaneID: "%1", SessionName: "agent", Body: "ok"})
}

func TestSubscribeWithSnapshotReturnsFullRetainedHistory(t *testing.T) {
	m, err := NewManager(200, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	cfg := DefaultConfig()
	cfg.CooldownSeconds = 0
	cfg.MinNewChars = 1
	if err := m.UpdateConfig(cfg); err != nil {
		t.Fatalf("UpdateConfig: %v", err)
	}

	const total = 120
	for i := 0; i < total; i++ {
		m.Publish(Alert{
			ID:          fmt.Sprintf("hist-%03d", i),
			Kind:        KindAutoHandled,
			PaneID:      "%1",
			SessionName: "agent",
			Body:        "entry",
		})
	}

	snap, unread, _, _, _, unsub := m.SubscribeWithSnapshot(0)
	defer unsub()
	if unread != total {
		t.Fatalf("unread = %d, want %d", unread, total)
	}
	if len(snap) != total {
		t.Fatalf("SubscribeWithSnapshot(0) returned %d alerts, want %d", len(snap), total)
	}
	if snap[0].ID != "hist-119" || snap[total-1].ID != "hist-000" {
		t.Fatalf("unexpected history bounds: first=%s last=%s", snap[0].ID, snap[total-1].ID)
	}

	// Verify default List(false, 0) preserves its 50-item default while explicit high limit caps at maxHistory.
	defList, defUnread := m.List(false, 0)
	if defUnread != total || len(defList) != 50 {
		t.Fatalf("List(false, 0) = (len=%d, unread=%d), want (50, %d)", len(defList), defUnread, total)
	}
	highList, _ := m.List(false, 999)
	if len(highList) != total {
		t.Fatalf("List(false, 999) len = %d, want %d", len(highList), total)
	}
}

func TestUpdateConfigPreservesActivePolicyOnPersistError(t *testing.T) {
	m, err := NewManager(50, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	initial := DefaultConfig()
	initial.NotifyOnAttention = true
	initial.IgnoreSessionRegex = "^noisy-"
	initial.CooldownSeconds = 10
	initial.MinNewChars = 3
	if err := m.UpdateConfig(initial); err != nil {
		t.Fatalf("initial UpdateConfig: %v", err)
	}

	_, _, _, _, ch, unsub := m.SubscribeWithSnapshot(50)
	defer unsub()

	// Point configFile beneath a regular file so os.WriteFile fails reliably regardless of UID.
	notADir := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(notADir, []byte("file"), 0644); err != nil {
		t.Fatalf("WriteFile not-a-dir: %v", err)
	}
	m.configFile = filepath.Join(notADir, "notify.json")

	next := initial
	next.NotifyOnAttention = false
	next.IgnoreSessionRegex = ""
	next.CooldownSeconds = 99
	if err := m.UpdateConfig(next); err == nil {
		t.Fatalf("expected UpdateConfig to fail when persisting to invalid path")
	}

	// No config event may be broadcast on failed persistence.
	select {
	case ev := <-ch:
		t.Fatalf("unexpected event broadcast after failed UpdateConfig: %+v", ev)
	default:
	}

	// In-memory policy and compiled regexes must remain at initial values.
	if got := m.GetConfig(); got != initial {
		t.Fatalf("GetConfig() after failed save = %+v, want %+v", got, initial)
	}
	if _, ok := m.Publish(Alert{Kind: KindNewText, PaneID: "%1", SessionName: "noisy-1", Body: "hello world"}); ok {
		t.Fatalf("expected old ignore_session_regex to remain active after failed UpdateConfig")
	}
	if _, ok := m.Publish(Alert{Kind: KindNeedsAttention, PaneID: "%1", SessionName: "work", Body: "Confirm?"}); !ok {
		t.Fatalf("expected NotifyOnAttention=true to remain active after failed UpdateConfig")
	}
}

func TestPinSessionPersistenceAndBroadcast(t *testing.T) {
	pinsFile := filepath.Join(t.TempDir(), "rtd", "pins.json")
	m, err := NewManagerWithPins(50, "", pinsFile)
	if err != nil {
		t.Fatalf("NewManagerWithPins: %v", err)
	}

	_, _, _, initPins, ch, unsub := m.SubscribeWithSnapshot(50)
	defer unsub()
	if len(initPins) != 0 {
		t.Fatalf("initial pins = %v, want empty", initPins)
	}

	pins, err := m.PinSession(PinnedSession{Node: "gpu1", Session: "train"})
	if err != nil {
		t.Fatalf("PinSession: %v", err)
	}
	if len(pins) != 1 || pins[0].Node != "gpu1" || pins[0].Socket != "default" || pins[0].Session != "train" {
		t.Fatalf("unexpected pins after pin: %+v", pins)
	}

	// Broadcast event delivered
	select {
	case ev := <-ch:
		if ev.Type != "pins" || len(ev.Pins) != 1 || ev.Pins[0].Session != "train" {
			t.Fatalf("unexpected pin broadcast: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for pin broadcast")
	}

	// Idempotent re-pin should not duplicate
	pins, err = m.PinSession(PinnedSession{Node: "gpu1", Socket: "default", Session: "train"})
	if err != nil || len(pins) != 1 {
		t.Fatalf("re-pin pins=%+v err=%v, want len 1", pins, err)
	}

	// Reload from disk verifies persistence
	m2, err := NewManagerWithPins(50, "", pinsFile)
	if err != nil {
		t.Fatalf("reload NewManagerWithPins: %v", err)
	}
	reloaded := m2.ListPins()
	if len(reloaded) != 1 || reloaded[0].Node != "gpu1" || reloaded[0].Session != "train" {
		t.Fatalf("reloaded pins = %+v, want gpu1/train", reloaded)
	}

	// Unpin removes and broadcasts
	pins, err = m.UnpinSession("gpu1", "default", "train")
	if err != nil || len(pins) != 0 {
		t.Fatalf("UnpinSession pins=%+v err=%v, want empty", pins, err)
	}
	select {
	case ev := <-ch:
		if ev.Type != "pins" || len(ev.Pins) != 0 {
			t.Fatalf("unexpected unpin broadcast: %+v", ev)
		}
		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("marshal unpin broadcast: %v", err)
		}
		if !strings.Contains(string(raw), `"pins":[]`) {
			t.Fatalf("unpin broadcast json = %s, want explicit empty \"pins\":[]", string(raw))
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for unpin broadcast")
	}
}

func TestPinSessionPreservesExactSessionWhitespace(t *testing.T) {
	pinsFile := filepath.Join(t.TempDir(), "rtd", "pins.json")
	m, err := NewManagerWithPins(50, "", pinsFile)
	if err != nil {
		t.Fatalf("NewManagerWithPins: %v", err)
	}

	// Blank / whitespace-only session names must still be rejected.
	if _, err := m.PinSession(PinnedSession{Node: "hub", Session: "   \t"}); err == nil {
		t.Fatalf("expected PinSession to reject whitespace-only session name")
	}
	if _, err := m.UnpinSession("hub", "default", "   \t"); err == nil {
		t.Fatalf("expected UnpinSession to reject whitespace-only session name")
	}

	// Pinning " agent" and "agent" must store distinct exact identities.
	if _, err := m.PinSession(PinnedSession{Node: "hub", Session: " agent"}); err != nil {
		t.Fatalf("PinSession(\" agent\"): %v", err)
	}
	pins, err := m.PinSession(PinnedSession{Node: "hub", Session: "agent"})
	if err != nil {
		t.Fatalf("PinSession(\"agent\"): %v", err)
	}
	if len(pins) != 2 || pins[0].Session != " agent" || pins[1].Session != "agent" {
		t.Fatalf("pins after distinct whitespace pin = %+v, want [\" agent\", \"agent\"]", pins)
	}

	// Reload from disk preserves exact whitespace names without deduplicating them.
	m2, err := NewManagerWithPins(50, "", pinsFile)
	if err != nil {
		t.Fatalf("reload NewManagerWithPins: %v", err)
	}
	reloaded := m2.ListPins()
	if len(reloaded) != 2 || reloaded[0].Session != " agent" || reloaded[1].Session != "agent" {
		t.Fatalf("reloaded pins = %+v, want [\" agent\", \"agent\"]", reloaded)
	}

	// Unpinning " agent" removes only " agent" and leaves "agent".
	after, err := m.UnpinSession("hub", "default", " agent")
	if err != nil {
		t.Fatalf("UnpinSession(\" agent\"): %v", err)
	}
	if len(after) != 1 || after[0].Session != "agent" {
		t.Fatalf("pins after unpinning \" agent\" = %+v, want [\"agent\"]", after)
	}

	// Trailing whitespace is also distinct from the trimmed name.
	if _, err := m.PinSession(PinnedSession{Node: "hub", Session: "agent "}); err != nil {
		t.Fatalf("PinSession(\"agent \"): %v", err)
	}
	after, err = m.UnpinSession("hub", "default", "agent")
	if err != nil {
		t.Fatalf("UnpinSession(\"agent\"): %v", err)
	}
	if len(after) != 1 || after[0].Session != "agent " {
		t.Fatalf("pins after unpinning \"agent\" = %+v, want [\"agent \"]", after)
	}
}

func TestPinSessionPreservesExactSocketWhitespace(t *testing.T) {
	pinsFile := filepath.Join(t.TempDir(), "rtd", "pins.json")
	m, err := NewManagerWithPins(50, "", pinsFile)
	if err != nil {
		t.Fatalf("NewManagerWithPins: %v", err)
	}

	// Absent socket defaults to "default"; non-empty whitespace sockets stay verbatim.
	pins, err := m.PinSession(PinnedSession{Node: "hub", Socket: "", Session: "agent"})
	if err != nil {
		t.Fatalf("PinSession(empty socket): %v", err)
	}
	if len(pins) != 1 || pins[0].Socket != "default" {
		t.Fatalf("expected empty socket to default to \"default\", got %+v", pins)
	}

	if _, err := m.PinSession(PinnedSession{Node: "hub", Socket: " work ", Session: "agent"}); err != nil {
		t.Fatalf("PinSession(\" work \"): %v", err)
	}
	if _, err := m.PinSession(PinnedSession{Node: "hub", Socket: "work", Session: "agent"}); err != nil {
		t.Fatalf("PinSession(\"work\"): %v", err)
	}
	pins, err = m.PinSession(PinnedSession{Node: "hub", Socket: "   ", Session: "agent"})
	if err != nil {
		t.Fatalf("PinSession(\"   \"): %v", err)
	}
	if len(pins) != 4 ||
		pins[0].Socket != "default" ||
		pins[1].Socket != " work " ||
		pins[2].Socket != "work" ||
		pins[3].Socket != "   " {
		t.Fatalf("pins with distinct sockets = %+v, want [\"default\", \" work \", \"work\", \"   \"]", pins)
	}

	// Reload from disk preserves exact socket names without collapsing or defaulting whitespace sockets.
	m2, err := NewManagerWithPins(50, "", pinsFile)
	if err != nil {
		t.Fatalf("reload NewManagerWithPins: %v", err)
	}
	reloaded := m2.ListPins()
	if len(reloaded) != 4 ||
		reloaded[0].Socket != "default" ||
		reloaded[1].Socket != " work " ||
		reloaded[2].Socket != "work" ||
		reloaded[3].Socket != "   " {
		t.Fatalf("reloaded pins = %+v, want [\"default\", \" work \", \"work\", \"   \"]", reloaded)
	}

	// Unpinning " work " removes only " work ".
	after, err := m.UnpinSession("hub", " work ", "agent")
	if err != nil {
		t.Fatalf("UnpinSession(\" work \"): %v", err)
	}
	if len(after) != 3 || after[0].Socket != "default" || after[1].Socket != "work" || after[2].Socket != "   " {
		t.Fatalf("pins after unpinning \" work \" = %+v, want [\"default\", \"work\", \"   \"]", after)
	}

	// Unpinning "   " removes only "   ", leaving "default" and "work".
	after, err = m.UnpinSession("hub", "   ", "agent")
	if err != nil {
		t.Fatalf("UnpinSession(\"   \"): %v", err)
	}
	if len(after) != 2 || after[0].Socket != "default" || after[1].Socket != "work" {
		t.Fatalf("pins after unpinning \"   \" = %+v, want [\"default\", \"work\"]", after)
	}
}

func TestStreamEventMarshalPins(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()

	for _, tc := range []struct {
		name      string
		ev        StreamEvent
		wantSub   string
		rejectSub string
	}{
		{
			name:      "init with nil pins serializes empty array",
			ev:        StreamEvent{Type: "init", Timestamp: now},
			wantSub:   `"pins":[]`,
			rejectSub: `"pins":null`,
		},
		{
			name:      "init with empty slice serializes empty array",
			ev:        StreamEvent{Type: "init", Timestamp: now, Pins: []PinnedSession{}},
			wantSub:   `"pins":[]`,
			rejectSub: `"pins":null`,
		},
		{
			name:      "pins with nil slice serializes empty array",
			ev:        StreamEvent{Type: "pins", Timestamp: now},
			wantSub:   `"pins":[]`,
			rejectSub: `"pins":null`,
		},
		{
			name:      "pins with empty slice serializes empty array",
			ev:        StreamEvent{Type: "pins", Timestamp: now, Pins: []PinnedSession{}},
			wantSub:   `"pins":[]`,
			rejectSub: `"pins":null`,
		},
		{
			name:    "pins with entries serializes array",
			ev:      StreamEvent{Type: "pins", Timestamp: now, Pins: []PinnedSession{{Node: "gpu1", Session: "train", PinnedAt: now}}},
			wantSub: `"pins":[{"node":"gpu1","session":"train","pinned_at":"2023-11-14T22:13:20Z"}]`,
		},
		{
			name:      "alert omits nil pins",
			ev:        StreamEvent{Type: "alert", Timestamp: now},
			rejectSub: `"pins"`,
		},
		{
			name:      "alert omits empty pins slice",
			ev:        StreamEvent{Type: "alert", Timestamp: now, Pins: []PinnedSession{}},
			rejectSub: `"pins"`,
		},
		{
			name:      "ack omits pins",
			ev:        StreamEvent{Type: "ack", Timestamp: now, AlertID: "al_1"},
			rejectSub: `"pins"`,
		},
		{
			name:      "ack_all omits pins",
			ev:        StreamEvent{Type: "ack_all", Timestamp: now, PaneID: "%1"},
			rejectSub: `"pins"`,
		},
		{
			name:      "cleared omits pins",
			ev:        StreamEvent{Type: "cleared", Timestamp: now},
			rejectSub: `"pins"`,
		},
		{
			name:      "config omits pins",
			ev:        StreamEvent{Type: "config", Timestamp: now},
			rejectSub: `"pins"`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(tc.ev)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			got := string(raw)
			if tc.wantSub != "" && !strings.Contains(got, tc.wantSub) {
				t.Fatalf("json = %s, want substring %s", got, tc.wantSub)
			}
			if tc.rejectSub != "" && strings.Contains(got, tc.rejectSub) {
				t.Fatalf("json = %s, must not contain %s", got, tc.rejectSub)
			}
		})
	}
}

func TestConcurrentPinPersistencePreservesOrder(t *testing.T) {
	m, err := NewManagerWithPins(50, "", "")
	if err != nil {
		t.Fatalf("NewManagerWithPins: %v", err)
	}

	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondEntered := make(chan struct{}, 1)

	var (
		mu       sync.Mutex
		calls    int
		observed [][]PinnedSession
	)
	m.SetOnChange(func(section string, value any) error {
		if section != "pins" {
			return nil
		}
		pins := append([]PinnedSession(nil), value.([]PinnedSession)...)
		mu.Lock()
		calls++
		callNum := calls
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
		observed = append(observed, pins)
		mu.Unlock()
		return nil
	})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if _, err := m.PinSession(PinnedSession{Node: "hub", Session: "A"}); err != nil {
			t.Errorf("PinSession(A): %v", err)
		}
	}()

	<-firstEntered

	wg.Add(1)
	go func() {
		defer wg.Done()
		if _, err := m.PinSession(PinnedSession{Node: "hub", Session: "B"}); err != nil {
			t.Errorf("PinSession(B): %v", err)
		}
	}()

	select {
	case <-secondEntered:
		t.Fatalf("second onChange ran before first persistence finished")
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseFirst)
	wg.Wait()

	mu.Lock()
	if len(observed) != 2 || len(observed[0]) != 1 || len(observed[1]) != 2 {
		t.Fatalf("unexpected persisted pin order: %+v", observed)
	}
	if observed[0][0].Session != "A" || observed[1][0].Session != "A" || observed[1][1].Session != "B" {
		t.Fatalf("unexpected persisted pin contents: %+v", observed)
	}
	mu.Unlock()

	// Concurrent burst verifies strictly monotonic persisted lengths.
	var burstSizes []int
	m.SetOnChange(func(section string, value any) error {
		if section != "pins" {
			return nil
		}
		pins := value.([]PinnedSession)
		mu.Lock()
		burstSizes = append(burstSizes, len(pins))
		mu.Unlock()
		return nil
	})
	const extra = 12
	for i := 0; i < extra; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := m.PinSession(PinnedSession{Node: "hub", Session: fmt.Sprintf("S-%02d", i)}); err != nil {
				t.Errorf("PinSession(S-%02d): %v", i, err)
			}
		}(i)
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(burstSizes) != extra {
		t.Fatalf("got %d callbacks, want %d", len(burstSizes), extra)
	}
	for i, sz := range burstSizes {
		if sz != 2+i+1 {
			t.Fatalf("callback[%d] persisted len=%d, want %d (sizes=%v)", i, sz, 2+i+1, burstSizes)
		}
	}
}

func TestApplySnapshotBroadcastsConfigPinsAndAlerts(t *testing.T) {
	m, err := NewManagerWithPins(50, "", "")
	if err != nil {
		t.Fatalf("NewManagerWithPins: %v", err)
	}
	var onChangeCalls int
	m.SetOnChange(func(string, any) error {
		onChangeCalls++
		return nil
	})

	_, _, _, _, ch, unsub := m.SubscribeWithSnapshot(50)
	defer unsub()

	readEvent := func() StreamEvent {
		t.Helper()
		select {
		case ev := <-ch:
			return ev
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for stream event")
			return StreamEvent{}
		}
	}

	// 1. Config-only change emits "config" event.
	cfg1 := DefaultConfig()
	cfg1.NotifyOnNewText = false
	cfg1.CooldownSeconds = 33
	cfg1Raw, _ := json.Marshal(cfg1)
	m.ApplySnapshot(cfg1Raw, nil, nil)
	ev := readEvent()
	if ev.Type != "config" || ev.Config == nil || ev.Config.CooldownSeconds != 33 || ev.Config.NotifyOnNewText {
		t.Fatalf("unexpected config event: %+v", ev)
	}

	// 2. Pins-only change emits "pins" event.
	pins1Raw, _ := json.Marshal([]PinnedSession{{Node: "gpu1", Socket: "default", Session: "train"}})
	m.ApplySnapshot(cfg1Raw, pins1Raw, nil)
	ev = readEvent()
	if ev.Type != "pins" || len(ev.Pins) != 1 || ev.Pins[0].Session != "train" || ev.Config != nil {
		t.Fatalf("unexpected pins event: %+v", ev)
	}

	// 3. Combined config + pins change carries both.
	cfg2 := cfg1
	cfg2.CooldownSeconds = 44
	cfg2Raw, _ := json.Marshal(cfg2)
	pins2Raw, _ := json.Marshal([]PinnedSession{
		{Node: "gpu1", Socket: "default", Session: "train"},
		{Node: "hub", Socket: "default", Session: "eval"},
	})
	m.ApplySnapshot(cfg2Raw, pins2Raw, nil)
	ev = readEvent()
	if ev.Type != "pins" || len(ev.Pins) != 2 || ev.Config == nil || ev.Config.CooldownSeconds != 44 {
		t.Fatalf("unexpected combined pins+config event: %+v", ev)
	}

	// 4. New replicated alert emits "init" with alerts, unread count, config, and pins.
	now := time.Now().UTC().Truncate(time.Millisecond)
	alerts1 := []Alert{{
		ID:          "al-rep-1",
		Kind:        KindNeedsAttention,
		Node:        "gpu1",
		PaneID:      "%1",
		SessionName: "train",
		Body:        "Proceed?",
		CreatedAt:   now,
	}}
	alerts1Raw, _ := json.Marshal(alerts1)
	m.ApplySnapshot(cfg2Raw, pins2Raw, alerts1Raw)
	ev = readEvent()
	if ev.Type != "init" || ev.UnreadCount != 1 || len(ev.Alerts) != 1 || ev.Alerts[0].ID != "al-rep-1" || ev.Config == nil || len(ev.Pins) != 2 {
		t.Fatalf("unexpected replicated new-alert init event: %+v", ev)
	}

	// 5. Identical snapshot does not emit redundant events.
	m.ApplySnapshot(cfg2Raw, pins2Raw, alerts1Raw)
	select {
	case dup := <-ch:
		t.Fatalf("unexpected event for identical snapshot: %+v", dup)
	default:
	}

	// 6. Remotely acked alert emits "init" updating unread count and acked state.
	ackedAt := now.Add(time.Second)
	alerts2 := []Alert{{
		ID:          "al-rep-1",
		Kind:        KindNeedsAttention,
		Node:        "gpu1",
		PaneID:      "%1",
		SessionName: "train",
		Body:        "Proceed?",
		CreatedAt:   now,
		Acked:       true,
		AckedAt:     &ackedAt,
	}}
	alerts2Raw, _ := json.Marshal(alerts2)
	m.ApplySnapshot(cfg2Raw, pins2Raw, alerts2Raw)
	ev = readEvent()
	if ev.Type != "init" || ev.UnreadCount != 0 || len(ev.Alerts) != 1 || !ev.Alerts[0].Acked {
		t.Fatalf("unexpected replicated ack init event: %+v", ev)
	}

	// 7. Remotely cleared alerts emit "init" with empty alerts slice.
	m.ApplySnapshot(cfg2Raw, pins2Raw, []byte(`[]`))
	ev = readEvent()
	if ev.Type != "init" || ev.UnreadCount != 0 || len(ev.Alerts) != 0 {
		t.Fatalf("unexpected replicated clear init event: %+v", ev)
	}

	if onChangeCalls != 0 {
		t.Fatalf("ApplySnapshot must never invoke onChange, got %d calls", onChangeCalls)
	}
}

func TestPublishDeduplicatesByStableID(t *testing.T) {
	m, err := NewManagerWithPins(50, "", "")
	if err != nil {
		t.Fatalf("NewManagerWithPins: %v", err)
	}
	a1, ok := m.Publish(Alert{ID: "ev_same1234", Kind: KindNeedsAttention, Node: "worker", PaneID: "%1", Body: "Proceed?"})
	if !ok || a1.ID != "ev_same1234" {
		t.Fatalf("initial Publish failed: ok=%v alert=%+v", ok, a1)
	}
	if ok, err := m.Ack("ev_same1234"); err != nil || !ok {
		t.Fatalf("Ack failed: ok=%v err=%v", ok, err)
	}
	// Delayed duplicate with the same stable ID must not duplicate or reset Acked.
	dup, ok := m.Publish(Alert{ID: "ev_same1234", Kind: KindNeedsAttention, Node: "worker", PaneID: "@worker/%1", Body: "Proceed?"})
	if ok {
		t.Fatalf("expected duplicate alert ID to be suppressed, got %+v", dup)
	}
	list, unread := m.List(false, 10)
	if len(list) != 1 || !list[0].Acked || unread != 0 {
		t.Fatalf("unexpected alerts after dedup: len=%d unread=%d list=%+v", len(list), unread, list)
	}
}
