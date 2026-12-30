package tmux

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"unicode"
)

// Pane represents a single tmux pane with its session and window metadata.
type Pane struct {
	PaneID          string `json:"pane_id"`
	RawPaneID       string `json:"raw_pane_id,omitempty"`
	SocketName      string `json:"socket_name,omitempty"`
	SessionName     string `json:"session_name"`
	WindowIndex     int    `json:"window_index"`
	WindowName      string `json:"window_name"`
	PaneIndex       int    `json:"pane_index"`
	Target          string `json:"target"`
	CurrentCommand  string `json:"current_command"`
	CurrentPath     string `json:"current_path"`
	Title           string `json:"title"`
	Width           int    `json:"width"`
	Height          int    `json:"height"`
	WindowWidth     int    `json:"window_width"`
	WindowHeight    int    `json:"window_height"`
	Active          bool   `json:"active"`
	SessionAttached bool   `json:"session_attached"`
}

// Client wraps a specific tmux server (optionally via -L socketName or -S socketPath).
type Client struct {
	Bin        string
	SocketName string
	SocketPath string
}

func NewClient(bin, socketName, socketPath string) *Client {
	if bin == "" {
		bin = "tmux"
	}
	return &Client{
		Bin:        bin,
		SocketName: socketName,
		SocketPath: socketPath,
	}
}

// BaseArgs returns socket flags (-L / -S) for any tmux invocation.
func (c *Client) BaseArgs() []string {
	var args []string
	if c.SocketName != "" {
		args = append(args, "-L", c.SocketName)
	}
	if c.SocketPath != "" {
		args = append(args, "-S", c.SocketPath)
	}
	return args
}

func (c *Client) run(ctx context.Context, args ...string) (string, string, error) {
	fullArgs := append(c.BaseArgs(), args...)
	cmd := exec.CommandContext(ctx, c.Bin, fullArgs...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.String(), stderr.String(), err
}

func isNoServerErr(stderr string) bool {
	s := strings.ToLower(stderr)
	return strings.Contains(s, "no server running") ||
		strings.Contains(s, "error connecting to") ||
		strings.Contains(s, "no such file or directory") ||
		strings.Contains(s, "can't find session")
}

// ListPanesFormat is the tmux format string shared by CLI and Control Mode.
const ListPanesSep = "\x1f"

var ListPanesFormat = strings.Join([]string{
	"#{pane_id}",
	"#{session_name}",
	"#{window_index}",
	"#{window_name}",
	"#{pane_index}",
	"#{pane_current_command}",
	"#{pane_current_path}",
	"#{pane_title}",
	"#{pane_width}",
	"#{pane_height}",
	"#{pane_active}",
	"#{session_attached}",
	"#{window_width}",
	"#{window_height}",
}, ListPanesSep)

// ParsePanes parses output lines produced by ListPanesFormat.
func ParsePanes(out string) []Pane {
	var panes []Pane
	for _, line := range strings.Split(strings.TrimRight(out, "\n"), "\n") {
		if line == "" {
			continue
		}
		parts := strings.Split(line, ListPanesSep)
		if len(parts) < 12 {
			continue
		}
		winIdx, _ := strconv.Atoi(parts[2])
		paneIdx, _ := strconv.Atoi(parts[4])
		w, _ := strconv.Atoi(parts[8])
		h, _ := strconv.Atoi(parts[9])
		var ww, wh int
		if len(parts) >= 14 {
			ww, _ = strconv.Atoi(parts[12])
			wh, _ = strconv.Atoi(parts[13])
		}

		panes = append(panes, Pane{
			PaneID:          parts[0],
			SessionName:     parts[1],
			WindowIndex:     winIdx,
			WindowName:      parts[3],
			PaneIndex:       paneIdx,
			Target:          fmt.Sprintf("%s:%d.%d", parts[1], winIdx, paneIdx),
			CurrentCommand:  parts[5],
			CurrentPath:     parts[6],
			Title:           parts[7],
			Width:           w,
			Height:          h,
			WindowWidth:     ww,
			WindowHeight:    wh,
			Active:          parts[10] == "1",
			SessionAttached: parts[11] != "0" && parts[11] != "",
		})
	}
	return panes
}

// ListPanes returns all panes across all sessions on the tmux server.
func (c *Client) ListPanes(ctx context.Context) ([]Pane, error) {
	out, stderr, err := c.run(ctx, "list-panes", "-a", "-F", ListPanesFormat)
	if err != nil {
		if isNoServerErr(stderr) {
			return []Pane{}, nil
		}
		return nil, fmt.Errorf("tmux list-panes: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return ParsePanes(out), nil
}

// PaneStateFormat is the tmux format string for cursor position and terminal input modes.
var PaneStateFormat = strings.Join([]string{
	"#{cursor_x}",
	"#{cursor_y}",
	"#{cursor_flag}",
	"#{keypad_cursor_flag}",
	"#{keypad_flag}",
	"#{bracket_paste_flag}",
	"#{mouse_standard_flag}",
	"#{mouse_button_flag}",
	"#{mouse_all_flag}",
	"#{mouse_utf8_flag}",
	"#{mouse_sgr_flag}",
	"#{scroll_region_upper}",
	"#{scroll_region_lower}",
	"#{alternate_on}",
	"#{origin_flag}",
	"#{pane_width}",
}, ListPanesSep)

// PaneCursor holds a pane's 0-based cursor coordinates, visibility flag, input modes,
// and 0-based inclusive scroll region margins.
type PaneCursor struct {
	X                 int
	Y                 int
	Visible           bool
	KeypadCursor      bool
	KeypadApp         bool
	BracketedPaste    bool
	MouseStandard     bool
	MouseButton       bool
	MouseAll          bool
	MouseUTF8         bool
	MouseSGR          bool
	HasScrollRegion   bool
	ScrollRegionUpper int
	ScrollRegionLower int
	AlternateOn       bool
	HasAlternateOn    bool
	OriginMode        bool
	HasOriginMode     bool
	PaneWidth         int
	HasPaneWidth      bool
}

// ParsePaneCursor parses output produced by PaneStateFormat or the legacy
// "display-message -p #{cursor_x} #{cursor_y} #{cursor_flag}" format.
func ParsePaneCursor(out string) (PaneCursor, error) {
	trimmed := strings.TrimRight(out, "\r\n")
	var fields []string
	if strings.Contains(trimmed, ListPanesSep) {
		fields = strings.Split(trimmed, ListPanesSep)
	} else {
		fields = strings.Fields(trimmed)
	}
	if len(fields) < 3 {
		return PaneCursor{}, fmt.Errorf("unexpected cursor format %q", strings.TrimSpace(out))
	}
	x, err := strconv.Atoi(fields[0])
	if err != nil || x < 0 {
		return PaneCursor{}, fmt.Errorf("invalid cursor_x %q", fields[0])
	}
	y, err := strconv.Atoi(fields[1])
	if err != nil || y < 0 {
		return PaneCursor{}, fmt.Errorf("invalid cursor_y %q", fields[1])
	}
	flag := func(idx int) bool {
		return idx < len(fields) && fields[idx] == "1"
	}
	hasScrollRegion := false
	scrollUpper := 0
	scrollLower := 0
	if len(fields) >= 13 && fields[11] != "" && fields[12] != "" {
		u, uerr := strconv.Atoi(fields[11])
		l, lerr := strconv.Atoi(fields[12])
		if uerr == nil && lerr == nil && u >= 0 && l > u {
			hasScrollRegion = true
			scrollUpper = u
			scrollLower = l
		}
	}
	paneWidth := 0
	hasPaneWidth := false
	if len(fields) > 15 && fields[15] != "" {
		if width, widthErr := strconv.Atoi(fields[15]); widthErr == nil && width > 0 {
			paneWidth = width
			hasPaneWidth = true
		}
	}
	return PaneCursor{
		X:                 x,
		Y:                 y,
		Visible:           fields[2] != "0",
		KeypadCursor:      flag(3),
		KeypadApp:         flag(4),
		BracketedPaste:    flag(5),
		MouseStandard:     flag(6),
		MouseButton:       flag(7),
		MouseAll:          flag(8),
		MouseUTF8:         flag(9),
		MouseSGR:          flag(10),
		HasScrollRegion:   hasScrollRegion,
		ScrollRegionUpper: scrollUpper,
		ScrollRegionLower: scrollLower,
		AlternateOn:       flag(13),
		HasAlternateOn:    len(fields) > 13 && fields[13] != "",
		OriginMode:        flag(14),
		HasOriginMode:     len(fields) > 14 && fields[14] != "",
		PaneWidth:         paneWidth,
		HasPaneWidth:      hasPaneWidth,
	}, nil
}

// CapturePane captures the last N lines of a pane. If withANSI is true, escape sequences are preserved.
func (c *Client) CapturePane(ctx context.Context, target string, lines int, withANSI bool) (string, error) {
	if lines < 0 {
		lines = 60
	}
	startArg := fmt.Sprintf("-%d", lines)
	if lines == 0 {
		startArg = "0"
	}
	args := []string{"capture-pane", "-p", "-t", target, "-S", startArg}
	if withANSI {
		args = append(args, "-e")
	}
	out, stderr, err := c.run(ctx, args...)
	if err != nil {
		return "", fmt.Errorf("tmux capture-pane %s: %w (%s)", target, err, strings.TrimSpace(stderr))
	}
	return strings.TrimSuffix(out, "\n"), nil
}

// CapturePaneCursor queries a pane's 0-based cursor coordinates, visibility flag, and input modes.
func (c *Client) CapturePaneCursor(ctx context.Context, target string) (PaneCursor, error) {
	out, stderr, err := c.run(ctx, "display-message", "-p", "-t", target, PaneStateFormat)
	if err != nil {
		return PaneCursor{}, fmt.Errorf("tmux display-message cursor %s: %w (%s)", target, err, strings.TrimSpace(stderr))
	}
	return ParsePaneCursor(out)
}

// SendText sends literal text to a pane, optionally followed by Enter.
func (c *Client) SendText(ctx context.Context, target, text string, enter bool) error {
	if text != "" {
		if _, stderr, err := c.run(ctx, "send-keys", "-t", target, "-l", "--", text); err != nil {
			return fmt.Errorf("tmux send-keys text: %w (%s)", err, strings.TrimSpace(stderr))
		}
	}
	if enter {
		if _, stderr, err := c.run(ctx, "send-keys", "-t", target, "Enter"); err != nil {
			return fmt.Errorf("tmux send-keys Enter: %w (%s)", err, strings.TrimSpace(stderr))
		}
	}
	return nil
}

var allowedSpecialKeys = map[string]bool{
	"Enter":  true,
	"Escape": true,
	"Tab":    true,
	"BTab":   true,
	"BSpace": true,
	"Space":  true,
	"Up":     true,
	"Down":   true,
	"Left":   true,
	"Right":  true,
	"C-c":    true,
	"C-d":    true,
	"C-z":    true,
	"C-l":    true,
	"C-u":    true,
	"C-b":    true,
}

// SendSpecialKey sends a validated special key name to a pane.
func (c *Client) SendSpecialKey(ctx context.Context, target, key string) error {
	if !allowedSpecialKeys[key] {
		return fmt.Errorf("unsupported special key: %q", key)
	}
	if _, stderr, err := c.run(ctx, "send-keys", "-t", target, key); err != nil {
		return fmt.Errorf("tmux send-keys %s: %w (%s)", key, err, strings.TrimSpace(stderr))
	}
	return nil
}

// NewSession creates a detached tmux session.
func (c *Client) NewSession(ctx context.Context, name, dir, command string) error {
	if strings.TrimSpace(name) == "" {
		return errors.New("session name is required")
	}
	args := []string{"new-session", "-d", "-s", name}
	if dir != "" {
		args = append(args, "-c", dir)
	}
	if command != "" {
		args = append(args, command)
	}
	if _, stderr, err := c.run(ctx, args...); err != nil {
		return fmt.Errorf("tmux new-session: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return nil
}

// RenameSession resolves the literal name to a stable ID. Even an "=" target
// can be interpreted as a session ID by tmux.
func (c *Client) RenameSession(ctx context.Context, oldName, name string) error {
	if strings.TrimSpace(oldName) == "" || strings.TrimSpace(name) == "" {
		return errors.New("both session names are required")
	}
	if oldName == name {
		return errors.New("new session name must differ from the current name")
	}
	if strings.ContainsAny(name, ".:;") || strings.IndexFunc(name, unicode.IsControl) >= 0 || strings.ContainsAny(name[:1], "$%@=") {
		return errors.New("invalid session name: avoid . : ; control characters and leading $ % @ =")
	}
	out, stderr, err := c.run(ctx, "list-sessions", "-F", "#{session_id}"+ListPanesSep+"#{session_name}")
	if err != nil {
		return fmt.Errorf("tmux list-sessions: %w (%s)", err, strings.TrimSpace(stderr))
	}
	for line := range strings.SplitSeq(out, "\n") {
		id, current, ok := strings.Cut(line, ListPanesSep)
		if !ok || current != oldName {
			continue
		}
		// rename-session expands tmux formats, including in a single argv entry.
		literal := strings.ReplaceAll(name, "#", "##")
		if _, stderr, err := c.run(ctx, "rename-session", "-t", id, "--", literal); err != nil {
			return fmt.Errorf("tmux rename-session: %w (%s)", err, strings.TrimSpace(stderr))
		}
		return nil
	}
	return fmt.Errorf("session %q not found", oldName)
}

// KillSession kills a tmux session by name.
func (c *Client) KillSession(ctx context.Context, name string) error {
	if strings.TrimSpace(name) == "" {
		return errors.New("session name is required")
	}
	if _, stderr, err := c.run(ctx, "kill-session", "-t", name); err != nil {
		return fmt.Errorf("tmux kill-session: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return nil
}

// QuoteTmux quotes a string safely for tmux Control Mode command lines.
func QuoteTmux(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\', '"', '$':
			b.WriteByte('\\')
			b.WriteByte(s[i])
		default:
			b.WriteByte(s[i])
		}
	}
	b.WriteByte('"')
	return b.String()
}
