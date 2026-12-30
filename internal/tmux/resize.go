package tmux

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
)

type windowSize struct{ cols, rows int }
type windowState struct {
	id     string
	pid    int
	size   windowSize
	option string // Empty when inherited from the global window options.
}
type windowResize struct {
	original windowState
	last     windowSize
	users    int
}

// TerminalResize belongs to one terminal WebSocket. Its reader serializes Apply and Close.
type TerminalResize struct {
	manager *ServerManager
	pane    string
	hub     *ControlHub
	window  *windowResize
}

func (m *ServerManager) TerminalResize(pane string) *TerminalResize {
	return &TerminalResize{manager: m, pane: pane}
}

func (c *Client) windowState(ctx context.Context, target string) (windowState, error) {
	var w windowState
	out, stderr, err := c.run(ctx, "display-message", "-p", "-t", target, "#{pid} #{window_id} #{window_width} #{window_height}",
		";", "show-options", "-wqv", "-t", target, "window-size")
	if err != nil {
		return w, fmt.Errorf("read window: %w (%s)", err, strings.TrimSpace(stderr))
	}
	line, option, _ := strings.Cut(out, "\n")
	if _, err := fmt.Sscan(line, &w.pid, &w.id, &w.size.cols, &w.size.rows); err != nil {
		return w, fmt.Errorf("invalid window geometry %q", line)
	}
	w.option = strings.TrimSpace(option)
	return w, nil
}

// resize-window silently forces window-size to manual. Restore the prior policy
// in the same tmux command queue so a native client can size the window even
// while the browser is open. Control clients use ignore-size.
func (c *Client) applyWindowSize(ctx context.Context, w windowState, size windowSize) error {
	args := []string{"resize-window", "-t", w.id, "-x", strconv.Itoa(size.cols), "-y", strconv.Itoa(size.rows)}
	if w.option == "" {
		args = append(args, ";", "set-option", "-wu", "-t", w.id, "window-size")
	} else if w.option != "manual" {
		args = append(args, ";", "set-option", "-w", "-t", w.id, "window-size", w.option)
	}
	if _, stderr, err := c.run(ctx, args...); err != nil {
		return fmt.Errorf("tmux resize-window: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return nil
}

func (r *TerminalResize) Apply(cols, rows int) error {
	if cols < 20 || cols > 500 || rows < 5 || rows > 200 {
		return fmt.Errorf("invalid terminal size %dx%d", cols, rows)
	}
	h, pane, err := r.manager.resolveHub(r.pane)
	if err != nil {
		return err
	}
	if r.hub != nil && r.hub != h {
		return fmt.Errorf("tmux server changed")
	}
	h.resizeMu.Lock()
	defer h.resizeMu.Unlock()
	// Bound the entire operation independently of a concurrent socket close.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	w, err := h.client.windowState(ctx, pane)
	if err != nil {
		return err
	}
	if r.window != nil && (r.window.original.id != w.id || r.window.original.pid != w.pid) {
		return fmt.Errorf("tmux window changed")
	}
	size := windowSize{cols, rows}
	if err := h.client.applyWindowSize(ctx, w, size); err != nil {
		return err
	}
	if h.resizes == nil {
		h.resizes = make(map[string]*windowResize)
	}
	group := h.resizes[w.id]
	if group == nil || group.original.pid != w.pid {
		group = &windowResize{original: w}
		h.resizes[w.id] = group
	} else if w.size != group.last || w.option != group.original.option {
		// A native resize between browser requests becomes the new baseline.
		group.original = w
	}
	if r.window == nil {
		r.hub, r.window = h, group
		group.users++
	}
	group.last = size
	return nil
}

func (r *TerminalResize) Close() error {
	h, group := r.hub, r.window
	if group == nil {
		return nil
	}
	r.hub, r.window = nil, nil
	h.resizeMu.Lock()
	defer h.resizeMu.Unlock()
	group.users--
	old := group.original
	if group.users != 0 || h.resizes[old.id] != group {
		return nil
	}
	delete(h.resizes, old.id)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	now, err := h.client.windowState(ctx, old.id)
	if err != nil {
		return err
	}
	// Leave later native changes and replacement servers alone.
	if now.pid != old.pid || now.option != old.option || now.size != group.last || now.size == old.size {
		return nil
	}
	return h.client.applyWindowSize(ctx, now, old.size)
}
