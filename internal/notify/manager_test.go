package notify

import (
	"strings"
	"testing"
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
	if !m.Ack(a1.ID) {
		t.Fatalf("expected Ack(%s) to succeed", a1.ID)
	}
	_, unread = m.List(true, 10)
	if unread != 1 {
		t.Fatalf("got unread=%d after ack, want 1", unread)
	}

	// 7. Ack all for pane
	if n := m.AckAll("%1"); n != 1 {
		t.Fatalf("expected AckAll to ack 1 remaining alert (%s), got %d", a2.ID, n)
	}
	_, unread = m.List(true, 10)
	if unread != 0 {
		t.Fatalf("expected 0 unread, got %d", unread)
	}
}
