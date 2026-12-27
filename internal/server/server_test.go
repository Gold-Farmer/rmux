package server

import (
	"testing"

	"github.com/Gold-Farmer/rmux/internal/tmux"
)

func TestFormatHydration(t *testing.T) {
	cur := &tmux.PaneCursor{X: 13, Y: 0, Visible: true}
	got := formatHydration("user@host:~$ ", cur)
	want := "\x1b[2J\x1b[Huser@host:~$ \x1b[1;14H\x1b[?25h"
	if got != want {
		t.Fatalf("prompt hydration = %q, want %q", got, want)
	}

	hidden := &tmux.PaneCursor{X: 4, Y: 2, Visible: false}
	gotMulti := formatHydration("line1\nline2\nline3\n", hidden)
	wantMulti := "\x1b[2J\x1b[Hline1\r\nline2\r\nline3\r\n\x1b[3;5H\x1b[?25l"
	if gotMulti != wantMulti {
		t.Fatalf("multiline hydration = %q, want %q", gotMulti, wantMulti)
	}

	gotNoCursor := formatHydration("hello\nworld", nil)
	wantNoCursor := "\x1b[2J\x1b[Hhello\r\nworld"
	if gotNoCursor != wantNoCursor {
		t.Fatalf("nil-cursor hydration = %q, want %q", gotNoCursor, wantNoCursor)
	}
}
