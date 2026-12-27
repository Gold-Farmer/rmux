package tmux

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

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

	full, err := ParsePaneCursor("7\x1f2\x1f1\x1f1\x1f1\x1f1\x1f1\x1f0\x1f0\x1f0\x1f1\x1f4\x1f14\n")
	if err != nil {
		t.Fatalf("ParsePaneCursor full modes: %v", err)
	}
	if full.X != 7 || full.Y != 2 || !full.Visible ||
		!full.KeypadCursor || !full.KeypadApp || !full.BracketedPaste ||
		!full.MouseStandard || full.MouseButton || full.MouseAll || full.MouseUTF8 || !full.MouseSGR ||
		!full.HasScrollRegion || full.ScrollRegionUpper != 4 || full.ScrollRegionLower != 14 {
		t.Fatalf("unexpected full cursor modes: %+v", full)
	}

	missingScroll, err := ParsePaneCursor("7\x1f2\x1f1\x1f0\x1f0\x1f0\x1f0\x1f0\x1f0\x1f0\x1f0\x1f\x1f\n")
	if err != nil {
		t.Fatalf("ParsePaneCursor empty scroll fields: %v", err)
	}
	if missingScroll.HasScrollRegion {
		t.Fatalf("expected HasScrollRegion=false for empty scroll fields, got %+v", missingScroll)
	}
}

func TestControlHubOverflowClosesSubscriber(t *testing.T) {
	hub := NewControlHub(NewClient("tmux", "default", ""))
	ch, cancel := hub.SubscribePaneOutput("%0")
	defer cancel()

	// Fill the 128-entry buffer completely, then send one more chunk to trigger overflow disconnect.
	for i := 0; i < 129; i++ {
		hub.handleOutput(ControlOutputEvent{
			PaneID:     "%0",
			Data:       []byte("x"),
			ReceivedAt: time.Now(),
		})
	}

	// Drain buffered entries and confirm the channel is closed rather than silently dropping bytes.
	count := 0
	for range ch {
		count++
	}
	if count != 128 {
		t.Fatalf("drained %d chunks before close, want 128", count)
	}

	// Subsequent output and cancel/CloseAll must not panic.
	hub.handleOutput(ControlOutputEvent{PaneID: "%0", Data: []byte("after"), ReceivedAt: time.Now()})
	cancel()
	hub.CloseAll()
}

func TestControlHubHydrationBoundary(t *testing.T) {
	hub := NewControlHub(NewClient("/nonexistent/tmux-test", "default", ""))
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	defer outR.Close()

	cc := &ControlConn{
		sessionName: "work",
		stdin:       outW,
		closed:      make(chan struct{}),
	}
	hub.conns["work"] = cc

	// Drain commands written by ExecPair and emit pre-capture output, capture+cursor replies,
	// and immediate post-capture output on the same Control Mode stream.
	go cc.readLoop(inR, hub.handleOutput, hub.handleTopology)
	go func() {
		buf := make([]byte, 1024)
		_, _ = outR.Read(buf)
		_, _ = io.WriteString(inW,
			"%output %0 PRE\n"+
				"%begin 1 1 1\n"+
				"PRE\n"+
				"%end 1 1 1\n"+
				"%output %0 MID\n"+
				"%begin 1 2 1\n"+
				"3 0 1\n"+
				"%end 1 2 1\n"+
				"%output %0 POST\n")
	}()
	defer inW.Close()

	snap, cursor, ch, cancel, err := hub.SubscribeAndHydrate(context.Background(), "%0", 150, true)
	if err != nil {
		t.Fatalf("SubscribeAndHydrate: %v", err)
	}
	defer cancel()

	if snap != "PRE" {
		t.Fatalf("snap = %q, want PRE", snap)
	}
	if cursor == nil || cursor.X != 3 || cursor.Y != 0 || !cursor.Visible {
		t.Fatalf("cursor = %+v, want {X:3 Y:0 Visible:true}", cursor)
	}

	var got []string
	for _, want := range []string{"MID", "POST"} {
		select {
		case chunk, ok := <-ch:
			if !ok {
				t.Fatalf("expected %q chunk, channel closed", want)
			}
			got = append(got, string(chunk))
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for %q chunk (got %v)", want, got)
		}
	}
	if got[0] != "MID" || got[1] != "POST" {
		t.Fatalf("streamed chunks = %v, want [MID POST] (PRE excluded, MID preserved)", got)
	}

	select {
	case extra, ok := <-ch:
		if ok {
			t.Fatalf("unexpected extra chunk %q", string(extra))
		}
	default:
	}

	_ = outW.Close()
	_ = inW.Close()
	<-cc.closed
}

func TestDefaultSocketDir(t *testing.T) {
	uidDir := fmt.Sprintf("tmux-%d", os.Getuid())

	t.Setenv("TMUX_TMPDIR", "")
	t.Setenv("TMPDIR", "/custom/tmpdir")
	if got, want := DefaultSocketDir(), filepath.Join("/tmp", uidDir); got != want {
		t.Fatalf("DefaultSocketDir() with unset TMUX_TMPDIR = %q, want %q", got, want)
	}

	t.Setenv("TMUX_TMPDIR", "/custom/tmux-tmp")
	if got, want := DefaultSocketDir(), filepath.Join("/custom/tmux-tmp", uidDir); got != want {
		t.Fatalf("DefaultSocketDir() with TMUX_TMPDIR = %q, want %q", got, want)
	}
}
