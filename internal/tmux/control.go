package tmux

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ControlOutputEvent carries live decoded bytes pushed by tmux server's %output notification.
type ControlOutputEvent struct {
	SessionName string
	PaneID      string
	Data        []byte
	ReceivedAt  time.Time
	source      *ControlConn
}

// ControlTopologyEvent is emitted when tmux server reports session/window/layout changes.
type ControlTopologyEvent struct {
	Kind        string // e.g. "%sessions-changed", "%window-add", "%window-close", "%exit"
	SessionName string
	Raw         string
}

type cmdResult struct {
	output string
	err    error
}

type pendingCmd struct {
	ch     chan cmdResult
	onDone func(cmdResult)
}

// ControlConn represents one persistent `tmux -C attach-session -f ignore-size -t <session>` pipe.
type ControlConn struct {
	sessionName string
	cmd         *exec.Cmd
	stdin       io.WriteCloser

	writeMu   sync.Mutex
	pendingMu sync.Mutex
	pending   []pendingCmd
	closed    chan struct{}
	closeOnce sync.Once
}

func dialControlConn(
	ctx context.Context,
	client *Client,
	sessionName string,
	onOutput func(ControlOutputEvent),
	onTopology func(ControlTopologyEvent),
) (*ControlConn, error) {
	args := append(client.BaseArgs(), "-C", "attach-session", "-f", "ignore-size", "-t", sessionName)
	cmd := exec.CommandContext(ctx, client.Bin, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("stdout pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start tmux -C for %s: %w", sessionName, err)
	}

	cc := &ControlConn{
		sessionName: sessionName,
		cmd:         cmd,
		stdin:       stdin,
		closed:      make(chan struct{}),
	}

	go cc.readLoop(stdout, onOutput, onTopology)
	return cc, nil
}

func (c *ControlConn) readLoop(
	r io.Reader,
	onOutput func(ControlOutputEvent),
	onTopology func(ControlTopologyEvent),
) {
	defer func() {
		c.closeOnce.Do(func() { close(c.closed) })
		c.failAllPending(errors.New("control connection closed"))
		if c.cmd != nil {
			_ = c.cmd.Wait()
		}
		if onTopology != nil {
			onTopology(ControlTopologyEvent{
				Kind:        "%exit",
				SessionName: c.sessionName,
			})
		}
	}()

	scanner := bufio.NewScanner(r)
	// Allow large %output or capture-pane lines (up to 4MB).
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)

	inBlock := false
	blockHasLine := false
	isInitialHandshake := false
	var blockBuf strings.Builder

	for scanner.Scan() {
		line := scanner.Text()
		// Strip trailing \r if tmux emits CRLF
		line = strings.TrimSuffix(line, "\r")

		if strings.HasPrefix(line, "%begin ") {
			inBlock = true
			blockHasLine = false
			blockBuf.Reset()
			// Format: %begin <time> <cmd_num> <flags>
			// flags == "0" is tmux's initial attach handshake, not a command we queued.
			fields := strings.Fields(line)
			isInitialHandshake = len(fields) >= 4 && fields[3] == "0"
			continue
		}

		if inBlock && (strings.HasPrefix(line, "%end ") || strings.HasPrefix(line, "%error ")) {
			isErr := strings.HasPrefix(line, "%error ")
			inBlock = false
			blockHasLine = false
			if !isInitialHandshake {
				c.resolveNextPending(blockBuf.String(), isErr)
			}
			blockBuf.Reset()
			continue
		}

		if inBlock {
			if blockHasLine {
				blockBuf.WriteByte('\n')
			}
			blockHasLine = true
			blockBuf.WriteString(line)
			continue
		}

		// Asynchronous notifications pushed by tmux server
		if strings.HasPrefix(line, "%output ") {
			// Format: %output %<pane_id> <octal-escaped-bytes>
			rest := line[len("%output "):]
			sp := strings.IndexByte(rest, ' ')
			if sp > 0 && onOutput != nil {
				paneID := rest[:sp]
				rawPayload := rest[sp+1:]
				decoded := UnescapeOctal(rawPayload)
				onOutput(ControlOutputEvent{
					SessionName: c.sessionName,
					PaneID:      paneID,
					Data:        decoded,
					ReceivedAt:  time.Now(),
					source:      c,
				})
			}
			continue
		}

		if strings.HasPrefix(line, "%") && onTopology != nil {
			kind := line
			if sp := strings.IndexByte(line, ' '); sp > 0 {
				kind = line[:sp]
			}
			switch kind {
			case "%sessions-changed", "%session-changed", "%session-renamed",
				"%window-add", "%window-close", "%window-renamed",
				"%unlinked-window-add", "%unlinked-window-close",
				"%layout-change", "%exit":
				onTopology(ControlTopologyEvent{
					Kind:        kind,
					SessionName: c.sessionName,
					Raw:         line,
				})
			}
		}
	}
}

func (c *ControlConn) resolveNextPending(out string, isErr bool) {
	c.pendingMu.Lock()
	if len(c.pending) == 0 {
		c.pendingMu.Unlock()
		return
	}
	p := c.pending[0]
	c.pending = c.pending[1:]
	c.pendingMu.Unlock()

	var res cmdResult
	if isErr {
		res = cmdResult{err: errors.New(strings.TrimSpace(out))}
	} else {
		res = cmdResult{output: out}
	}
	if p.onDone != nil {
		p.onDone(res)
	}
	p.ch <- res
}

func (c *ControlConn) failAllPending(err error) {
	c.pendingMu.Lock()
	list := c.pending
	c.pending = nil
	c.pendingMu.Unlock()
	for _, p := range list {
		p.ch <- cmdResult{err: err}
	}
}

// Exec sends a tmux command over the Control Mode pipe and waits for its %begin/%end block.
func (c *ControlConn) Exec(ctx context.Context, cmdLine string) (string, error) {
	ch := make(chan cmdResult, 1)

	c.writeMu.Lock()
	select {
	case <-c.closed:
		c.writeMu.Unlock()
		return "", errors.New("control connection closed")
	default:
	}

	c.pendingMu.Lock()
	c.pending = append(c.pending, pendingCmd{ch: ch})
	c.pendingMu.Unlock()

	_, err := io.WriteString(c.stdin, cmdLine+"\n")
	c.writeMu.Unlock()
	if err != nil {
		return "", err
	}

	select {
	case res := <-ch:
		return res.output, res.err
	case <-ctx.Done():
		return "", ctx.Err()
	case <-c.closed:
		return "", errors.New("control connection closed")
	}
}

// ExecPair sends two commands back-to-back in a single write on the Control Mode pipe
// and invokes onFirstDone synchronously inside readLoop when the first command finishes.
func (c *ControlConn) ExecPair(ctx context.Context, cmd1, cmd2 string, onFirstDone func(cmdResult)) (cmdResult, cmdResult, error) {
	ch1 := make(chan cmdResult, 1)
	ch2 := make(chan cmdResult, 1)

	c.writeMu.Lock()
	select {
	case <-c.closed:
		c.writeMu.Unlock()
		return cmdResult{}, cmdResult{}, errors.New("control connection closed")
	default:
	}

	c.pendingMu.Lock()
	c.pending = append(c.pending,
		pendingCmd{
			ch:     ch1,
			onDone: onFirstDone,
		},
		pendingCmd{
			ch: ch2,
		},
	)
	c.pendingMu.Unlock()

	_, err := io.WriteString(c.stdin, cmd1+"\n"+cmd2+"\n")
	c.writeMu.Unlock()
	if err != nil {
		return cmdResult{}, cmdResult{}, err
	}

	wait := func(ch <-chan cmdResult) (cmdResult, error) {
		select {
		case res := <-ch:
			return res, nil
		case <-ctx.Done():
			return cmdResult{}, ctx.Err()
		case <-c.closed:
			select {
			case res := <-ch:
				return res, nil
			default:
				return cmdResult{}, errors.New("control connection closed")
			}
		}
	}

	res1, err := wait(ch1)
	if err != nil {
		return cmdResult{}, cmdResult{}, err
	}
	res2, err := wait(ch2)
	if err != nil {
		return res1, cmdResult{}, err
	}
	return res1, res2, nil
}

func (c *ControlConn) Close() {
	c.writeMu.Lock()
	_, _ = io.WriteString(c.stdin, "detach-client\n")
	_ = c.stdin.Close()
	c.writeMu.Unlock()
	if c.cmd.Process != nil {
		_ = c.cmd.Process.Kill()
	}
}

// UnescapeOctal decodes tmux's Control Mode %output octal escapes (\NNN).
func UnescapeOctal(s string) []byte {
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) &&
			isOctal(s[i+1]) && isOctal(s[i+2]) && isOctal(s[i+3]) {
			v := (s[i+1]-'0')*64 + (s[i+2]-'0')*8 + (s[i+3] - '0')
			out = append(out, v)
			i += 3
			continue
		}
		out = append(out, s[i])
	}
	return out
}

func isOctal(b byte) bool {
	return b >= '0' && b <= '7'
}

type paneSub struct {
	ch           chan []byte
	events       chan PaneStreamEvent
	sessionName  string
	conn         *ControlConn
	ready        bool
	repaintMu    sync.Mutex
	repainting   bool
	repaintAgain bool
}

// PaneStreamEvent preserves ordering between live output and a repaint capture.
type PaneStreamEvent struct {
	Data    []byte
	Repaint *PaneRepaint
}

// PaneRepaint is an in-band capture boundary. Result is buffered so Control Mode's
// read loop never waits for the WebSocket writer.
type PaneRepaint struct {
	Result chan PaneRepaintResult
}

type PaneRepaintResult struct {
	Snapshot string
	Cursor   *PaneCursor
	Err      error
}

// ControlHub manages persistent `tmux -C` connections to all active sessions on a tmux server.
// It provides zero-polling %output streaming and zero-fork command execution.
type ControlHub struct {
	client *Client

	mu       sync.RWMutex
	closed   bool
	conns    map[string]*ControlConn // sessionName -> ControlConn
	paneSubs map[string]map[*paneSub]struct{}

	onOutput   func(ControlOutputEvent)
	onTopology func(ControlTopologyEvent)
}

func NewControlHub(client *Client) *ControlHub {
	return &ControlHub{
		client:   client,
		conns:    make(map[string]*ControlConn),
		paneSubs: make(map[string]map[*paneSub]struct{}),
	}
}

func (h *ControlHub) SetHandlers(onOutput func(ControlOutputEvent), onTopology func(ControlTopologyEvent)) {
	h.mu.Lock()
	h.onOutput = onOutput
	h.onTopology = onTopology
	h.mu.Unlock()
}

// SyncSessions ensures every active tmux session has a live Control Mode connection
// and tears down connections for sessions that no longer exist.
func (h *ControlHub) SyncSessions(ctx context.Context, sessionNames []string) {
	wanted := make(map[string]bool, len(sessionNames))
	for _, s := range sessionNames {
		if s != "" {
			wanted[s] = true
		}
	}

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	var toClose []*ControlConn
	for name, conn := range h.conns {
		if !wanted[name] {
			delete(h.conns, name)
			toClose = append(toClose, conn)
		}
	}
	var toDial []string
	for name := range wanted {
		if _, exists := h.conns[name]; !exists {
			toDial = append(toDial, name)
		}
	}
	h.mu.Unlock()

	for _, c := range toClose {
		h.closeConnectionSubs(c)
		c.Close()
	}

	for _, name := range toDial {
		sessName := name
		var conn *ControlConn
		var err error
		conn, err = dialControlConn(ctx, h.client, sessName, h.handleOutput, func(ev ControlTopologyEvent) {
			if ev.Kind == "%exit" {
				h.mu.Lock()
				if cur, ok := h.conns[sessName]; ok && cur == conn {
					delete(h.conns, sessName)
				}
				h.mu.Unlock()
				h.closeConnectionSubs(conn)
			}
			h.handleTopology(ev)
		})
		if err != nil {
			log.Printf("[control-hub] dial %s failed: %v", sessName, err)
			continue
		}
		h.mu.Lock()
		if _, exists := h.conns[sessName]; !h.closed && !exists {
			h.conns[sessName] = conn
		} else {
			conn.Close()
		}
		h.mu.Unlock()
	}
}

func (h *ControlHub) handleOutput(ev ControlOutputEvent) {
	// 1. Forward raw terminal bytes to any WebSocket viewers subscribed to this pane.
	// If a subscriber buffer fills, drop and close the subscription so the client
	// reconnects and rehydrates rather than silently losing incremental terminal bytes.
	var overflow []*paneSub
	h.mu.RLock()
	subs := h.paneSubs[ev.PaneID]
	for sub := range subs {
		if sub.sessionName != "" && sub.sessionName != ev.SessionName {
			continue
		}
		if sub.events != nil && (h.conns[sub.sessionName] != sub.conn || ev.source != sub.conn) {
			continue
		}
		if !sub.ready {
			continue
		}
		cp := make([]byte, len(ev.Data))
		copy(cp, ev.Data)
		if sub.events != nil {
			select {
			case sub.events <- PaneStreamEvent{Data: cp}:
			default:
				overflow = append(overflow, sub)
			}
			continue
		}
		select {
		case sub.ch <- cp:
		default:
			overflow = append(overflow, sub)
		}
	}
	cb := h.onOutput
	h.mu.RUnlock()

	if len(overflow) > 0 {
		var toClose []chan []byte
		var toCloseEvents []chan PaneStreamEvent
		h.mu.Lock()
		if m := h.paneSubs[ev.PaneID]; m != nil {
			for _, sub := range overflow {
				if _, ok := m[sub]; ok {
					delete(m, sub)
					if sub.ch != nil {
						toClose = append(toClose, sub.ch)
					}
					if sub.events != nil {
						toCloseEvents = append(toCloseEvents, sub.events)
					}
				}
			}
			if len(m) == 0 {
				delete(h.paneSubs, ev.PaneID)
			}
		}
		h.mu.Unlock()
		for _, ch := range toClose {
			close(ch)
		}
		for _, ch := range toCloseEvents {
			close(ch)
		}
	}

	// 2. Pass to intervention filter/pipeline
	if cb != nil {
		cb(ev)
	}
}

func (h *ControlHub) handleTopology(ev ControlTopologyEvent) {
	h.mu.RLock()
	cb := h.onTopology
	h.mu.RUnlock()
	if cb != nil {
		cb(ev)
	}
}

func (h *ControlHub) closeConnectionSubs(conn *ControlConn) {
	if conn == nil {
		return
	}
	var closeEvents []chan PaneStreamEvent
	h.mu.Lock()
	for paneID, subs := range h.paneSubs {
		for sub := range subs {
			if sub.conn == conn {
				delete(subs, sub)
				if sub.events != nil {
					closeEvents = append(closeEvents, sub.events)
				}
			}
		}
		if len(subs) == 0 {
			delete(h.paneSubs, paneID)
		}
	}
	h.mu.Unlock()
	for _, events := range closeEvents {
		close(events)
	}
}

// SubscribePaneOutput subscribes to real-time raw terminal bytes for a single paneID.
func (h *ControlHub) SubscribePaneOutput(paneID string) (chan []byte, func()) {
	sub := &paneSub{ch: make(chan []byte, 128), ready: true}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		close(sub.ch)
		return sub.ch, func() {}
	}
	if h.paneSubs[paneID] == nil {
		h.paneSubs[paneID] = make(map[*paneSub]struct{})
	}
	h.paneSubs[paneID][sub] = struct{}{}
	h.mu.Unlock()

	cancel := func() {
		h.mu.Lock()
		if m := h.paneSubs[paneID]; m != nil {
			delete(m, sub)
			if len(m) == 0 {
				delete(h.paneSubs, paneID)
			}
		}
		h.mu.Unlock()
	}
	return sub.ch, cancel
}

// SubscribeAndHydrate registers a gated subscription and captures the pane's screen and cursor
// synchronized on the Control Mode stream so output already included in the snapshot is not
// replayed, while output emitted strictly after the snapshot is queued on the returned channel.
func (h *ControlHub) SubscribeAndHydrate(ctx context.Context, paneID string, lines int, withANSI bool) (string, *PaneCursor, chan []byte, func(), error) {
	if lines < 0 {
		lines = 150
	}
	sub := &paneSub{ch: make(chan []byte, 128), ready: false}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return "", nil, nil, nil, errors.New("control hub closed")
	}
	if h.paneSubs[paneID] == nil {
		h.paneSubs[paneID] = make(map[*paneSub]struct{})
	}
	h.paneSubs[paneID][sub] = struct{}{}
	h.mu.Unlock()

	cancel := func() {
		h.mu.Lock()
		if m := h.paneSubs[paneID]; m != nil {
			delete(m, sub)
			if len(m) == 0 {
				delete(h.paneSubs, paneID)
			}
		}
		h.mu.Unlock()
	}
	activate := func() {
		h.mu.Lock()
		if !h.closed {
			sub.ready = true
		}
		h.mu.Unlock()
	}

	if conn := h.anyConn(); conn != nil {
		ansiFlag := ""
		if withANSI {
			ansiFlag = " -e"
		}
		startArg := fmt.Sprintf("-%d", lines)
		if lines == 0 {
			startArg = "0"
		}
		captureCmd := fmt.Sprintf("capture-pane -p%s -t %s -S %s", ansiFlag, QuoteTmux(paneID), startArg)
		cursorCmd := fmt.Sprintf("display-message -p -t %s %s", QuoteTmux(paneID), QuoteTmux(PaneStateFormat))
		var captureDone atomic.Bool
		var capturedSnap string
		_, res2, err := conn.ExecPair(ctx, captureCmd, cursorCmd, func(first cmdResult) {
			if first.err == nil {
				capturedSnap = first.output
				captureDone.Store(true)
				activate()
			}
		})
		h.mu.RLock()
		closed := h.closed
		h.mu.RUnlock()
		if closed {
			cancel()
			return "", nil, nil, nil, errors.New("control hub closed")
		}
		if captureDone.Load() {
			var cursor *PaneCursor
			if err == nil && res2.err == nil {
				if cur, perr := ParsePaneCursor(res2.output); perr == nil {
					cursor = &cur
				}
			}
			return capturedSnap, cursor, sub.ch, cancel, nil
		}
	}

	snap, err := h.client.CapturePane(ctx, paneID, lines, withANSI)
	if err != nil {
		cancel()
		return "", nil, nil, nil, err
	}
	var cursor *PaneCursor
	if cur, curErr := h.client.CapturePaneCursor(ctx, paneID); curErr == nil {
		cursor = &cur
	}
	activate()
	return snap, cursor, sub.ch, cancel, nil
}

func (h *ControlHub) anyConn() *ControlConn {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, c := range h.conns {
		return c
	}
	return nil
}

// SubscribeAndHydrateOrdered binds hydration and live output to one session's Control Mode
// stream. Repaints are inserted into the same bounded queue as %output notifications.
func (h *ControlHub) SubscribeAndHydrateOrdered(ctx context.Context, paneID, sessionName string, lines int, withANSI bool) (string, *PaneCursor, <-chan PaneStreamEvent, func(), func(), error) {
	if lines < 0 {
		lines = 150
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return "", nil, nil, nil, nil, errors.New("control hub closed")
	}
	conn := h.conns[sessionName]
	if sessionName == "" || conn == nil {
		h.mu.Unlock()
		return "", nil, nil, nil, nil, errors.New("session control connection unavailable")
	}
	sub := &paneSub{events: make(chan PaneStreamEvent, 128), sessionName: sessionName, conn: conn}
	if h.paneSubs[paneID] == nil {
		h.paneSubs[paneID] = make(map[*paneSub]struct{})
	}
	h.paneSubs[paneID][sub] = struct{}{}
	h.mu.Unlock()

	cancel := func() {
		h.mu.Lock()
		if m := h.paneSubs[paneID]; m != nil {
			if _, ok := m[sub]; ok {
				delete(m, sub)
				close(sub.events)
			}
			if len(m) == 0 {
				delete(h.paneSubs, paneID)
			}
		}
		h.mu.Unlock()
	}

	snap, cursor, err := capturePair(ctx, conn, paneID, lines, withANSI, func(string) {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.closed || h.conns[sessionName] != conn {
			return
		}
		sub.ready = true
	})
	if err != nil {
		cancel()
		return "", nil, nil, nil, nil, err
	}
	h.mu.Lock()
	if h.closed || h.conns[sessionName] != conn {
		h.mu.Unlock()
		h.closeOrderedSub(paneID, sub)
		return "", nil, nil, nil, nil, errors.New("session control connection changed during hydration")
	}
	h.mu.Unlock()

	requestRepaint := func() { h.requestRepaint(paneID, sub) }
	return snap, cursor, sub.events, cancel, requestRepaint, nil
}

func capturePair(ctx context.Context, conn *ControlConn, paneID string, lines int, withANSI bool, onCapture func(string)) (string, *PaneCursor, error) {
	ansiFlag := ""
	if withANSI {
		ansiFlag = " -e"
	}
	startArg := fmt.Sprintf("-%d", lines)
	if lines == 0 {
		startArg = "0"
	}
	captureCmd := fmt.Sprintf("capture-pane -p%s -t %s -S %s", ansiFlag, QuoteTmux(paneID), startArg)
	cursorCmd := fmt.Sprintf("display-message -p -t %s %s", QuoteTmux(paneID), QuoteTmux(PaneStateFormat))
	var captured string
	captureOK := false
	var callbackMu sync.Mutex
	callbackFinished := false
	_, res2, err := conn.ExecPair(ctx, captureCmd, cursorCmd, func(first cmdResult) {
		callbackMu.Lock()
		defer callbackMu.Unlock()
		if callbackFinished {
			return
		}
		if first.err == nil {
			captured = first.output
			captureOK = true
			if onCapture != nil {
				onCapture(captured)
			}
		}
	})
	callbackMu.Lock()
	callbackFinished = true
	callbackCaptured, callbackOK := captured, captureOK
	callbackMu.Unlock()
	captured, captureOK = callbackCaptured, callbackOK
	if !captureOK && err != nil {
		return "", nil, err
	}
	if !captureOK {
		return "", nil, errors.New("tmux capture failed")
	}
	if err != nil || res2.err != nil {
		return captured, nil, nil
	}
	cursor, parseErr := ParsePaneCursor(res2.output)
	if parseErr != nil {
		return captured, nil, nil
	}
	return captured, &cursor, nil
}

func (h *ControlHub) requestRepaint(paneID string, sub *paneSub) {
	sub.repaintMu.Lock()
	if sub.repainting {
		sub.repaintAgain = true
		sub.repaintMu.Unlock()
		return
	}
	sub.repainting = true
	sub.repaintMu.Unlock()
	go func() {
		for {
			h.mu.RLock()
			active := !h.closed && h.conns[sub.sessionName] == sub.conn
			if m := h.paneSubs[paneID]; m == nil {
				active = false
			} else if _, ok := m[sub]; !ok {
				active = false
			}
			h.mu.RUnlock()
			if !active {
				break
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			resultCh := make(chan PaneRepaintResult, 1)
			marker := &PaneRepaint{Result: resultCh}
			var captured string
			markerQueued := false
			overflowed := false
			_, cursor, err := capturePair(ctx, sub.conn, paneID, 0, true, func(snap string) {
				captured = snap
				h.mu.RLock()
				defer h.mu.RUnlock()
				if h.closed || h.conns[sub.sessionName] != sub.conn {
					return
				}
				if m := h.paneSubs[paneID]; m == nil {
					return
				} else if _, ok := m[sub]; !ok {
					return
				}
				select {
				case sub.events <- PaneStreamEvent{Repaint: marker}:
					markerQueued = true
				default:
					overflowed = true
				}
			})
			cancel()
			if markerQueued {
				resultCh <- PaneRepaintResult{Snapshot: captured, Cursor: cursor, Err: err}
				close(resultCh)
			} else if overflowed {
				h.closeOrderedSub(paneID, sub)
			}
			sub.repaintMu.Lock()
			again := sub.repaintAgain
			sub.repaintAgain = false
			if !again {
				sub.repainting = false
			}
			sub.repaintMu.Unlock()
			if !again {
				break
			}
		}
	}()
}

func (h *ControlHub) closeOrderedSub(paneID string, sub *paneSub) {
	h.mu.Lock()
	if m := h.paneSubs[paneID]; m != nil {
		if _, ok := m[sub]; ok {
			delete(m, sub)
			close(sub.events)
		}
		if len(m) == 0 {
			delete(h.paneSubs, paneID)
		}
	}
	h.mu.Unlock()
}

// Exec runs a command via an existing Control Mode pipe (zero fork/exec), or returns err if no conn exists.
func (h *ControlHub) Exec(ctx context.Context, cmdLine string) (string, error) {
	conn := h.anyConn()
	if conn == nil {
		return "", errors.New("no active control connection")
	}
	return conn.Exec(ctx, cmdLine)
}

// ListPanes uses an active Control Mode pipe when available (zero fork), falling back to CLI.
func (h *ControlHub) ListPanes(ctx context.Context) ([]Pane, error) {
	if out, err := h.Exec(ctx, "list-panes -a -F "+QuoteTmux(ListPanesFormat)); err == nil {
		return ParsePanes(out), nil
	}
	return h.client.ListPanes(ctx)
}

// CapturePane captures a pane via Control Mode pipe (zero fork), falling back to CLI.
func (h *ControlHub) CapturePane(ctx context.Context, target string, lines int, withANSI bool) (string, error) {
	if lines < 0 {
		lines = 60
	}
	ansiFlag := ""
	if withANSI {
		ansiFlag = " -e"
	}
	startArg := fmt.Sprintf("-%d", lines)
	if lines == 0 {
		startArg = "0"
	}
	cmd := fmt.Sprintf("capture-pane -p%s -t %s -S %s", ansiFlag, QuoteTmux(target), startArg)
	if out, err := h.Exec(ctx, cmd); err == nil {
		return out, nil
	}
	return h.client.CapturePane(ctx, target, lines, withANSI)
}

// CapturePaneCursor queries a pane's cursor position and terminal modes via Control Mode pipe, falling back to CLI.
func (h *ControlHub) CapturePaneCursor(ctx context.Context, target string) (PaneCursor, error) {
	cmd := fmt.Sprintf("display-message -p -t %s %s", QuoteTmux(target), QuoteTmux(PaneStateFormat))
	if out, err := h.Exec(ctx, cmd); err == nil {
		if cur, perr := ParsePaneCursor(out); perr == nil {
			return cur, nil
		}
	}
	return h.client.CapturePaneCursor(ctx, target)
}

// SendRawBytes forwards raw client keystrokes directly to a pane using `send-keys -H` over Control Mode!
func (h *ControlHub) SendRawBytes(ctx context.Context, target string, data []byte) error {
	if len(data) == 0 {
		return nil
	}
	// Chunk to avoid overly long command lines on paste
	const chunkSize = 128
	for start := 0; start < len(data); start += chunkSize {
		end := start + chunkSize
		if end > len(data) {
			end = len(data)
		}
		chunk := data[start:end]
		var b strings.Builder
		b.WriteString("send-keys -H -t ")
		b.WriteString(QuoteTmux(target))
		for _, ch := range chunk {
			b.WriteByte(' ')
			b.WriteString(hex.EncodeToString([]byte{ch}))
		}
		if _, err := h.Exec(ctx, b.String()); err != nil {
			// Fallback to CLI
			args := []string{"send-keys", "-H", "-t", target}
			for _, ch := range chunk {
				args = append(args, hex.EncodeToString([]byte{ch}))
			}
			if _, stderr, cerr := h.client.run(ctx, args...); cerr != nil {
				return fmt.Errorf("tmux send-keys -H: %w (%s)", cerr, strings.TrimSpace(stderr))
			}
		}
	}
	return nil
}

// SendText sends literal text (+ optional Enter) over Control Mode pipe.
func (h *ControlHub) SendText(ctx context.Context, target, text string, enter bool) error {
	if text != "" {
		if err := h.SendRawBytes(ctx, target, []byte(text)); err != nil {
			return err
		}
	}
	if enter {
		return h.SendSpecialKey(ctx, target, "Enter")
	}
	return nil
}

// SendSpecialKey sends a validated special key over Control Mode pipe.
func (h *ControlHub) SendSpecialKey(ctx context.Context, target, key string) error {
	if !allowedSpecialKeys[key] {
		return fmt.Errorf("unsupported special key: %q", key)
	}
	cmd := fmt.Sprintf("send-keys -t %s %s", QuoteTmux(target), key)
	if _, err := h.Exec(ctx, cmd); err == nil {
		return nil
	}
	return h.client.SendSpecialKey(ctx, target, key)
}

// ResizeWindow resizes the tmux window containing target pane to cols x rows
// over the Control Mode pipe (falling back to CLI if needed).
func (h *ControlHub) ResizeWindow(ctx context.Context, target string, cols, rows int) error {
	if cols < 20 || cols > 500 || rows < 5 || rows > 200 {
		return fmt.Errorf("invalid terminal size %dx%d", cols, rows)
	}
	cmd := fmt.Sprintf("resize-window -t %s -x %d -y %d", QuoteTmux(target), cols, rows)
	if _, err := h.Exec(ctx, cmd); err == nil {
		return nil
	}
	if _, stderr, err := h.client.run(ctx, "resize-window", "-t", target, "-x", strconv.Itoa(cols), "-y", strconv.Itoa(rows)); err != nil {
		return fmt.Errorf("tmux resize-window: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return nil
}

func (h *ControlHub) CloseAll() {
	h.mu.Lock()
	h.closed = true
	conns := h.conns
	h.conns = make(map[string]*ControlConn)
	subs := h.paneSubs
	h.paneSubs = make(map[string]map[*paneSub]struct{})
	h.mu.Unlock()
	for _, c := range conns {
		c.Close()
	}
	for _, m := range subs {
		for sub := range m {
			if sub.ch != nil {
				close(sub.ch)
			}
			if sub.events != nil {
				close(sub.events)
			}
		}
	}
}
