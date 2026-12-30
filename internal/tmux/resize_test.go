package tmux

import (
	"os/exec"
	"path/filepath"
	"testing"
)

func TestTerminalResize(t *testing.T) {
	bin, err := exec.LookPath("tmux")
	if err != nil {
		t.Skip("tmux unavailable")
	}
	socket := filepath.Join(t.TempDir(), "work")
	c := NewClient(bin, "", socket)
	run := func(args ...string) {
		t.Helper()
		if _, stderr, err := c.run(t.Context(), args...); err != nil {
			t.Fatalf("%q: %v %s", args, err, stderr)
		}
	}
	run("-f", "/dev/null", "new-session", "-d", "-x", "100", "-y", "30", "sleep 60")
	defer run("kill-server")
	mgr := NewServerManager(bin, "", socket)
	mgr.DiscoverAndSync(t.Context())
	defer mgr.CloseAll()
	check := func(cols, rows int, option string) {
		t.Helper()
		w, err := c.windowState(t.Context(), "%0")
		if err != nil || w.size != (windowSize{cols, rows}) || w.option != option {
			t.Fatalf("got %+v, %v, want %dx%d option %q", w, err, cols, rows, option)
		}
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	first := mgr.TerminalResize("work:%0")
	second := mgr.TerminalResize("%0")
	for _, bad := range [][2]int{{10, 30}, {600, 30}, {80, 2}, {80, 300}} {
		if first.Apply(bad[0], bad[1]) == nil {
			t.Fatalf("accepted %v", bad)
		}
	}
	check(100, 30, "")
	must(first.Apply(120, 40))
	must(first.Apply(125, 42))
	check(125, 42, "")
	must(second.Apply(130, 44))
	must(first.Close())
	check(130, 44, "")
	must(second.Close())
	check(100, 30, "")

	for _, option := range []string{"smallest", "largest", "latest", "manual"} {
		run("set-option", "-w", "window-size", option)
		must(first.Apply(120, 40))
		check(120, 40, option)
		must(first.Close())
		check(100, 30, option)
	}
	must(first.Apply(120, 40))
	run("resize-window", "-x", "90", "-y", "25")
	must(first.Close())
	check(90, 25, "manual")
	must(first.Apply(120, 40))
	run("resize-window", "-x", "95", "-y", "28")
	must(first.Apply(140, 45))
	must(first.Close())
	check(95, 28, "manual")
}
