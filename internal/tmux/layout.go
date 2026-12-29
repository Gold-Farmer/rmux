package tmux

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
)

// SplitPane creates a shell beside an existing pane, retaining its working directory.
func (m *ServerManager) SplitPane(ctx context.Context, target, axis string, percent int, before bool) (string, error) {
	if axis != "horizontal" && axis != "vertical" {
		return "", fmt.Errorf("axis must be horizontal or vertical")
	}
	if percent < 10 || percent > 90 {
		return "", fmt.Errorf("percent must be 10..90")
	}
	h, raw, err := m.resolveHub(target)
	if err != nil {
		return "", err
	}
	args := []string{"split-window", "-d", "-P", "-F", "#{pane_id}", "-t", raw, "-c", "#{pane_current_path}", "-l", strconv.Itoa(percent) + "%"}
	if axis == "horizontal" {
		args = append(args, "-h")
	} else {
		args = append(args, "-v")
	}
	if before {
		args = append(args, "-b")
	}
	out, stderr, err := h.client.run(ctx, args...)
	if err != nil {
		return "", fmt.Errorf("split pane: %w: %s", err, stderr)
	}
	socket := h.client.SocketName
	if h.client.SocketPath != "" {
		socket = filepath.Base(h.client.SocketPath)
	}
	return QualifyPaneID(socket, strings.TrimSpace(out)), nil
}

// ResizePane changes an existing pane; tmux enforces the window's layout constraints.
func (m *ServerManager) ResizePane(ctx context.Context, target string, cols, rows int) error {
	if cols < 2 || cols > 1000 || rows < 2 || rows > 1000 {
		return fmt.Errorf("cols and rows must be 2..1000")
	}
	h, raw, err := m.resolveHub(target)
	if err != nil {
		return err
	}
	_, stderr, err := h.client.run(ctx, "resize-pane", "-t", raw, "-x", strconv.Itoa(cols), "-y", strconv.Itoa(rows))
	if err != nil {
		return fmt.Errorf("resize pane: %w: %s", err, stderr)
	}
	return nil
}
