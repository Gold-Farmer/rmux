package server

import (
	"testing"

	"github.com/Gold-Farmer/rmux/internal/tmux"
)

func TestFormatHydration(t *testing.T) {
	const defaultModes = "\x1b[?1l\x1b>\x1b[?2004l\x1b[?1000l\x1b[?1002l\x1b[?1003l\x1b[?1005l\x1b[?1006l"

	cur := &tmux.PaneCursor{X: 13, Y: 0, Visible: true}
	got := formatHydration("user@host:~$ ", cur)
	want := "\x1b[r\x1b[2J\x1b[Huser@host:~$ \x1b[1;14H\x1b[?25h" + defaultModes
	if got != want {
		t.Fatalf("prompt hydration = %q, want %q", got, want)
	}

	hidden := &tmux.PaneCursor{X: 4, Y: 2, Visible: false}
	gotMulti := formatHydration("line1\nline2\nline3\n", hidden)
	wantMulti := "\x1b[r\x1b[2J\x1b[Hline1\r\nline2\r\nline3\r\n\x1b[3;5H\x1b[?25l" + defaultModes
	if gotMulti != wantMulti {
		t.Fatalf("multiline hydration = %q, want %q", gotMulti, wantMulti)
	}

	modes := &tmux.PaneCursor{
		X:                 7,
		Y:                 0,
		Visible:           true,
		KeypadCursor:      true,
		KeypadApp:         true,
		BracketedPaste:    true,
		MouseStandard:     true,
		MouseSGR:          true,
		HasScrollRegion:   true,
		ScrollRegionUpper: 4,
		ScrollRegionLower: 14,
	}
	gotModes := formatHydration("ready> ", modes)
	wantModes := "\x1b[r\x1b[2J\x1b[Hready> \x1b[5;15r\x1b[1;8H\x1b[?25h\x1b[?1h\x1b=\x1b[?2004h\x1b[?1000l\x1b[?1002l\x1b[?1003l\x1b[?1005l\x1b[?1006l\x1b[?1000h\x1b[?1006h"
	if gotModes != wantModes {
		t.Fatalf("modes hydration = %q, want %q", gotModes, wantModes)
	}

	gotNoCursor := formatHydration("hello\nworld", nil)
	wantNoCursor := "\x1b[r\x1b[2J\x1b[Hhello\r\nworld"
	if gotNoCursor != wantNoCursor {
		t.Fatalf("nil-cursor hydration = %q, want %q", gotNoCursor, wantNoCursor)
	}
}
