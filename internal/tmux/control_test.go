package tmux

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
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

	alt, err := ParsePaneCursor("7\x1f2\x1f1\x1f1\x1f1\x1f1\x1f1\x1f0\x1f0\x1f0\x1f1\x1f4\x1f14\x1f1\n")
	if err != nil || !alt.HasAlternateOn || !alt.AlternateOn {
		t.Fatalf("expected alternate screen state, got %+v, err=%v", alt, err)
	}
	legacyAlt, err := ParsePaneCursor("7\x1f2\x1f1\x1f1\x1f1\x1f1\x1f1\x1f0\x1f0\x1f0\x1f1\x1f4\x1f14\x1f\n")
	if err != nil || legacyAlt.HasAlternateOn {
		t.Fatalf("blank alternate state should remain unknown, got %+v, err=%v", legacyAlt, err)
	}

	origin, err := ParsePaneCursor("7\x1f3\x1f1\x1f1\x1f1\x1f1\x1f1\x1f0\x1f0\x1f0\x1f1\x1f2\x1f7\x1f0\x1f1\n")
	if err != nil || !origin.HasOriginMode || !origin.OriginMode {
		t.Fatalf("expected origin mode, got %+v, err=%v", origin, err)
	}
	legacyOrigin, err := ParsePaneCursor("7\x1f3\x1f1\x1f1\x1f1\x1f1\x1f1\x1f0\x1f0\x1f0\x1f1\x1f2\x1f7\x1f0\x1f\n")
	if err != nil || legacyOrigin.HasOriginMode {
		t.Fatalf("blank origin state should remain unknown, got %+v, err=%v", legacyOrigin, err)
	}
	widthCursor, err := ParsePaneCursor("7\x1f2\x1f1\x1f1\x1f1\x1f1\x1f1\x1f0\x1f0\x1f0\x1f1\x1f4\x1f14\x1f1\x1f0\x1f80\n")
	if err != nil || !widthCursor.HasPaneWidth || widthCursor.PaneWidth != 80 {
		t.Fatalf("expected pane width 80, got %+v, err=%v", widthCursor, err)
	}
	if legacyOrigin.HasPaneWidth {
		t.Fatalf("legacy cursor unexpectedly has pane width: %+v", legacyOrigin)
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

func TestOrderedRepaintBoundaryPreservesOutputOrder(t *testing.T) {
	hub := NewControlHub(NewClient("/nonexistent/tmux-test", "default", ""))
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	defer outR.Close()
	cc := &ControlConn{sessionName: "work", stdin: outW, closed: make(chan struct{})}
	hub.conns["work"] = cc
	go cc.readLoop(inR, hub.handleOutput, hub.handleTopology)
	commands := bufio.NewReader(outR)
	writeReply := func(data string) {
		t.Helper()
		if _, err := io.WriteString(inW, data); err != nil {
			t.Fatalf("write Control Mode reply: %v", err)
		}
	}
	go func() {
		_, _ = commands.ReadString('\n')
		_, _ = commands.ReadString('\n')
		writeReply("%begin 1 1 1\nINITIAL\n%end 1 1 1\n%begin 1 2 1\n3 0 1\n%end 1 2 1\n")
	}()
	snap, _, events, cancel, requestRepaint, err := hub.SubscribeAndHydrateOrdered(context.Background(), "%0", "work", 150, true)
	if err != nil {
		t.Fatalf("SubscribeAndHydrateOrdered: %v", err)
	}
	defer cancel()
	if snap != "INITIAL" {
		t.Fatalf("initial snapshot = %q, want INITIAL", snap)
	}
	requestRepaint()
	go func() {
		_, _ = commands.ReadString('\n')
		_, _ = commands.ReadString('\n')
		writeReply("%output %0 BEFORE\n%begin 1 3 1\nSNAPSHOT\n%end 1 3 1\n%output %0 AFTER\n%begin 1 4 1\n4 1 1\n%end 1 4 1\n")
	}()
	read := func(want string) PaneStreamEvent {
		t.Helper()
		select {
		case event, ok := <-events:
			if !ok {
				t.Fatal("ordered event channel closed")
			}
			if got := string(event.Data); got != want {
				t.Fatalf("event data = %q, want %q (repaint=%v)", got, want, event.Repaint != nil)
			}
			return event
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for event %q", want)
			return PaneStreamEvent{}
		}
	}
	read("BEFORE")
	var marker PaneStreamEvent
	select {
	case marker = <-events:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for repaint marker")
	}
	if marker.Repaint == nil {
		t.Fatalf("expected repaint marker, got data %q", marker.Data)
	}
	select {
	case result := <-marker.Repaint.Result:
		if result.Snapshot != "SNAPSHOT" || result.Cursor == nil || result.Cursor.X != 4 || result.Err != nil {
			t.Fatalf("repaint result = %+v, want snapshot and cursor", result)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for repaint result")
	}
	read("AFTER")
}

func TestCapturePairIgnoresLateCallbackAfterTimeout(t *testing.T) {
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	cc := &ControlConn{sessionName: "work", stdin: outW, closed: make(chan struct{})}
	go cc.readLoop(inR, nil, nil)
	commands := bufio.NewReader(outR)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	called := atomic.Bool{}
	result := make(chan error, 1)
	go func() {
		_, _, err := capturePair(ctx, cc, "%0", 0, true, func(string) {
			called.Store(true)
		})
		result <- err
	}()
	_, _ = commands.ReadString('\n')
	_, _ = commands.ReadString('\n')
	if err := <-result; err == nil {
		t.Fatal("capturePair succeeded despite timeout")
	}
	_, _ = io.WriteString(inW, "%begin 1 1 1\nLATE\n%end 1 1 1\n%begin 1 2 1\n3 0 1\n%end 1 2 1\n")
	time.Sleep(20 * time.Millisecond)
	if called.Load() {
		t.Fatal("capture callback ran after capturePair returned")
	}
	_ = inW.Close()
	_ = outW.Close()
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

func TestSubscribeAndHydrateLinesPreservation(t *testing.T) {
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

	go cc.readLoop(inR, hub.handleOutput, hub.handleTopology)
	go func() {
		reader := bufio.NewReader(outR)
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "capture-pane") {
				if strings.Contains(line, "-S 0") {
					_, _ = io.WriteString(inW, "%begin 1 1 1\nSCREEN0\n%end 1 1 1\n")
				} else if strings.Contains(line, "-S -150") {
					_, _ = io.WriteString(inW, "%begin 1 1 1\nSCREEN150\n%end 1 1 1\n")
				} else {
					_, _ = io.WriteString(inW, "%begin 1 1 1\nOTHER\n%end 1 1 1\n")
				}
			} else if strings.HasPrefix(line, "display-message") {
				_, _ = io.WriteString(inW, "%begin 1 2 1\n0 0 1 0 0 0 0 0 0 0 0\n%end 1 2 1\n")
			}
		}
	}()
	defer inW.Close()

	ctx, cancelCtx := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelCtx()

	// Test lines == 0 -> -S 0
	snap0, _, _, cancel0, err0 := hub.SubscribeAndHydrate(ctx, "%0", 0, true)
	if err0 != nil {
		t.Fatalf("SubscribeAndHydrate lines=0: %v", err0)
	}
	cancel0()
	if snap0 != "SCREEN0" {
		t.Fatalf("snap for lines=0 = %q, want SCREEN0", snap0)
	}

	// Test lines == -1 -> -S -150
	snapNeg, _, _, cancelNeg, errNeg := hub.SubscribeAndHydrate(ctx, "%0", -1, true)
	if errNeg != nil {
		t.Fatalf("SubscribeAndHydrate lines=-1: %v", errNeg)
	}
	cancelNeg()
	if snapNeg != "SCREEN150" {
		t.Fatalf("snap for lines=-1 = %q, want SCREEN150", snapNeg)
	}
}

func TestControlHubResizeWindow(t *testing.T) {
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

	gotCmdCh := make(chan string, 1)
	go cc.readLoop(inR, hub.handleOutput, hub.handleTopology)
	go func() {
		reader := bufio.NewReader(outR)
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "resize-window") {
				gotCmdCh <- line
				_, _ = io.WriteString(inW, "%begin 1 1 1\n%end 1 1 1\n")
			}
		}
	}()
	defer inW.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Invalid sizes rejected without issuing command.
	for _, bad := range [][2]int{{10, 30}, {600, 30}, {80, 2}, {80, 300}} {
		if err := hub.ResizeWindow(ctx, "%5", bad[0], bad[1]); err == nil {
			t.Fatalf("ResizeWindow(%d, %d) expected error, got nil", bad[0], bad[1])
		}
	}

	if err := hub.ResizeWindow(ctx, "%5", 132, 42); err != nil {
		t.Fatalf("ResizeWindow(132, 42) unexpected error: %v", err)
	}
	select {
	case cmd := <-gotCmdCh:
		want := `resize-window -t "%5" -x 132 -y 42`
		if cmd != want {
			t.Fatalf("sent tmux cmd = %q, want %q", cmd, want)
		}
	case <-ctx.Done():
		t.Fatalf("timed out waiting for resize-window command")
	}
}
