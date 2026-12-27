package tmux

import "testing"

func TestUnescapeOctal(t *testing.T) {
	in := `HELLO\015\012\033[32mOK\033[0m\134`
	got := string(UnescapeOctal(in))
	want := "HELLO\r\n\x1b[32mOK\x1b[0m\\"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestQuoteTmux(t *testing.T) {
	got := QuoteTmux(`a "b" $c \d`)
	want := `"a \"b\" \$c \\d"`
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestQualifyAndSplitPaneID(t *testing.T) {
	if got := QualifyPaneID("default", "%3"); got != "%3" {
		t.Fatalf("default socket should stay unqualified, got %q", got)
	}
	if got := QualifyPaneID("work", "%0"); got != "work:%0" {
		t.Fatalf("named socket got %q, want work:%%0", got)
	}
	s, p := SplitPaneID("work:%0")
	if s != "work" || p != "%0" {
		t.Fatalf("SplitPaneID got (%q, %q)", s, p)
	}
	s2, p2 := SplitPaneID("%5")
	if s2 != "default" || p2 != "%5" {
		t.Fatalf("SplitPaneID unqualified got (%q, %q)", s2, p2)
	}
}

func TestResolveHubFallback(t *testing.T) {
	mgr := NewServerManager("tmux", "", "")
	defaultHub := NewControlHub(NewClient("tmux", "default", ""))
	mgr.hubs["default"] = defaultHub

	// Qualified pane ID targeting an exited/missing server must error instead of falling back.
	if _, _, err := mgr.resolveHub("work:%0"); err == nil {
		t.Fatalf("expected error for missing qualified server work:%%0, got nil")
	}

	// Explicit default:%0 must also error when only a different server is active.
	delete(mgr.hubs, "default")
	otherHub := NewControlHub(NewClient("tmux", "other", ""))
	mgr.hubs["other"] = otherHub
	if _, _, err := mgr.resolveHub("default:%0"); err == nil {
		t.Fatalf("expected error for missing qualified server default:%%0, got nil")
	}

	// Unqualified pane ID should still fall back when exactly one server is active.
	hub, rawID, err := mgr.resolveHub("%0")
	if err != nil {
		t.Fatalf("expected fallback for unqualified %%0, got error: %v", err)
	}
	if hub != otherHub || rawID != "%0" {
		t.Fatalf("unexpected fallback result: hub=%p (want %p), rawID=%q (want %%0)", hub, otherHub, rawID)
	}
}

func TestControlHubCloseAllClosesSubscribers(t *testing.T) {
	hub := NewControlHub(NewClient("tmux", "default", ""))
	ch, cancel := hub.SubscribePaneOutput("%0")

	hub.CloseAll()

	select {
	case _, ok := <-ch:
		if ok {
			t.Fatalf("expected closed channel after CloseAll")
		}
	default:
		t.Fatalf("expected subscriber channel to be immediately closed after CloseAll")
	}

	// Idempotent cleanup and repeated CloseAll must not panic.
	cancel()
	cancel()
	hub.CloseAll()

	// Subscribing after CloseAll must return an already-closed channel.
	lateCh, lateCancel := hub.SubscribePaneOutput("%0")
	select {
	case _, ok := <-lateCh:
		if ok {
			t.Fatalf("expected closed channel when subscribing to closed hub")
		}
	default:
		t.Fatalf("expected late subscriber channel to be closed immediately")
	}
	lateCancel()
}

func TestParsePaneCursor(t *testing.T) {
	cur, err := ParsePaneCursor("13 4 1\n")
	if err != nil {
		t.Fatalf("ParsePaneCursor: %v", err)
	}
	if cur.X != 13 || cur.Y != 4 || !cur.Visible {
		t.Fatalf("got %+v, want {X:13 Y:4 Visible:true}", cur)
	}

	hidden, err := ParsePaneCursor("0 0 0")
	if err != nil {
		t.Fatalf("ParsePaneCursor hidden: %v", err)
	}
	if hidden.X != 0 || hidden.Y != 0 || hidden.Visible {
		t.Fatalf("got %+v, want {X:0 Y:0 Visible:false}", hidden)
	}

	if _, err := ParsePaneCursor("-1 0 1"); err == nil {
		t.Fatalf("expected error for negative cursor_x")
	}
}
