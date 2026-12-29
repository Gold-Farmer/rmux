package tmux

import (
	"os/exec"
	"path/filepath"
	"testing"
)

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

func TestRenameSession(t *testing.T) {
	if _, err := exec.LookPath("tmux"); err != nil {
		t.Skip("tmux unavailable")
	}
	ctx := t.Context()
	t.Setenv("TMUX", "")
	c := NewClient("tmux", "", filepath.Join(t.TempDir(), "sock"))
	if _, stderr, err := c.run(ctx, "-f", "/dev/null", "new-session", "-ds", "development", "sleep 60"); err != nil {
		t.Fatal(err, stderr)
	}
	defer c.run(ctx, "kill-server")
	if err := c.NewSession(ctx, "taken", "", "sleep 60"); err != nil {
		t.Fatal(err)
	}
	m := NewServerManager("tmux", "", "")
	m.clients["work"] = c
	if err := m.RenameSession(ctx, "wrong", "development", "oops"); err == nil {
		t.Fatal("accepted unknown socket")
	}
	for _, pair := range [][2]string{{"dev", "oops"}, {"$0", "oops"}, {"development", "taken"}, {"development", " "}, {"development", "foo:bar"}, {"development", "bad\nname"}, {"development", "bad;"}} {
		if err := m.RenameSession(ctx, "work", pair[0], pair[1]); err == nil {
			t.Errorf("accepted %q", pair)
		}
	}
	const name = "工作 2 #{session_name}"
	if err := m.RenameSession(ctx, "work", "development", name); err != nil {
		t.Fatal(err)
	}
	got, stderr, err := c.run(ctx, "display-message", "-pt", "$0", "#{session_name}")
	if err != nil || got != name+"\n" {
		t.Fatalf("renamed session = %q, %v %s", got, err, stderr)
	}
}
