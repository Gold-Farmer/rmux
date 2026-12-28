package tmux

import "testing"

func TestParsePanesIncludesWindowGeometryAndSupportsOlderFormat(t *testing.T) {
	newFormat := "\x1f"
	row := []string{"%1", "dev", "2", "editor", "0", "bash", "/tmp", "shell", "80", "24", "1", "1", "100", "30"}
	panes := ParsePanes(joinParts(row, newFormat))
	if len(panes) != 1 {
		t.Fatalf("ParsePanes returned %d panes", len(panes))
	}
	if got := panes[0]; got.Width != 80 || got.Height != 24 || got.WindowWidth != 100 || got.WindowHeight != 30 || !got.Active || !got.SessionAttached {
		t.Fatalf("unexpected parsed pane: %+v", got)
	}
	oldRow := []string{"%2", "dev", "2", "editor", "1", "bash", "/tmp", "shell", "50", "30", "1", "1"}
	panes = ParsePanes(joinParts(oldRow, newFormat))
	if len(panes) != 1 || panes[0].WindowWidth != 0 || panes[0].WindowHeight != 0 || !panes[0].Active {
		t.Fatalf("old-format pane should parse without resize eligibility metadata: %+v", panes)
	}
}

func joinParts(parts []string, sep string) string {
	out := ""
	for i, part := range parts {
		if i > 0 {
			out += sep
		}
		out += part
	}
	return out
}
