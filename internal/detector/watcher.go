package detector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Gold-Farmer/rmux/internal/tmux"
)

// PaneState combines tmux metadata with live intervention detection state.
type PaneState struct {
	tmux.Pane
	Status           Status        `json:"status"`
	Reason           string        `json:"reason"`
	Source           string        `json:"source"`
	SuggestedActions []QuickAction `json:"suggested_actions,omitempty"`
	Preview          string        `json:"preview"`
	LastChangedAt    time.Time     `json:"last_changed_at"`
	IdleSeconds      int64         `json:"idle_seconds"`
	UpdatedAt        time.Time     `json:"updated_at"`
}

// Event is broadcast over /ws/events to Web, iPad, and macOS clients.
type Event struct {
	Type      string      `json:"type"` // "snapshot", "attention", "new_text", "auto_handled"
	Timestamp time.Time   `json:"timestamp"`
	Panes     []PaneState `json:"panes,omitempty"`
	Pane      *PaneState  `json:"pane,omitempty"`
	Message   string      `json:"message,omitempty"`
}

// MarshalJSON ensures snapshot events always include a "panes" JSON array (even when empty),
// while non-snapshot events omit "panes" when unset.
func (e Event) MarshalJSON() ([]byte, error) {
	type eventAlias Event
	if e.Type == "snapshot" {
		panes := e.Panes
		if panes == nil {
			panes = []PaneState{}
		}
		return json.Marshal(struct {
			eventAlias
			Panes []PaneState `json:"panes"`
		}{
			eventAlias: eventAlias(e),
			Panes:      panes,
		})
	}
	return json.Marshal(eventAlias(e))
}

type paneTracker struct {
	state                  PaneState
	contentHash            string
	outputSeq              uint64
	lastChangedAt          time.Time
	hadActivity            bool
	hasInitialBaseline     bool
	lastSettledLines       []string
	settleTimer            *time.Timer
	llmTimer               *time.Timer
	llmCheckedHash         string
	llmInFlightHash        string
	llmInFlightSeq         uint64
	llmAssessment          *Assessment
	activeAutoReplyRuleID     string
	activeAutoReplyPattern    string
	activeAutoReplyPrompt     string
	activeAutoReplyLineBefore string
	activeAutoReplyCount      int
}

func (tr *paneTracker) clearAutoReply() {
	tr.activeAutoReplyRuleID = ""
	tr.activeAutoReplyPattern = ""
	tr.activeAutoReplyPrompt = ""
	tr.activeAutoReplyLineBefore = ""
	tr.activeAutoReplyCount = 0
}

// selectAutoReply deduplicates auto-replies by matched prompt occurrence instead of capture hash.
// It suppresses re-sending while the same prompt occurrence remains matched in bottomText (e.g.
// after echoed input or subsequent output), and allows re-sending when a new occurrence appears,
// the prompt is replaced, or the prompt disappears and later reappears.
func (tr *paneTracker) selectAutoReply(matched *ActionRule, bottomText string) *ActionRule {
	m := matched.lastMatch(bottomText)
	if tr.activeAutoReplyRuleID == matched.ID &&
		tr.activeAutoReplyPattern == matched.Pattern &&
		tr.activeAutoReplyPrompt != "" &&
		strings.Contains(m.prompt, tr.activeAutoReplyPrompt) &&
		m.count <= tr.activeAutoReplyCount {
		sameBottomContext := m.linesAfter > 0 || tr.activeAutoReplyLineBefore == "" || m.lineBefore == tr.activeAutoReplyLineBefore
		if sameBottomContext {
			if m.count < tr.activeAutoReplyCount {
				tr.activeAutoReplyCount = m.count
			}
			return nil
		}
	}
	tr.activeAutoReplyRuleID = matched.ID
	tr.activeAutoReplyPattern = matched.Pattern
	tr.activeAutoReplyPrompt = m.prompt
	tr.activeAutoReplyLineBefore = m.lineBefore
	tr.activeAutoReplyCount = m.count
	return matched
}

func isCustomRuleSource(source string) bool {
	return source == "filter" || source == "rule" || source == "auto"
}

func (tr *paneTracker) evaluateActionRule(rules *RuleStore, bottomText string) (Assessment, *ActionRule) {
	if rules != nil {
		if matched := rules.Match(tr.state.SessionName, tr.state.CurrentCommand, bottomText); matched != nil {
			switch matched.Action {
			case "ignore":
				reason := matched.Reason
				if reason == "" {
					reason = "已过滤: " + matched.Name
				}
				tr.clearAutoReply()
				return Assessment{
					Status: StatusIdle,
					Reason: reason,
					Source: "filter",
				}, nil
			case "notify":
				reason := matched.Reason
				if reason == "" {
					reason = "命中规则: " + matched.Name
				}
				tr.clearAutoReply()
				return Assessment{
					Status: StatusNeedsAttention,
					Reason: reason,
					Source: "rule",
				}, nil
			case "reply":
				return Assessment{
					Status: StatusRunning,
					Reason: "已自动处理: " + matched.Name,
					Source: "auto",
				}, tr.selectAutoReply(matched, bottomText)
			}
		}
	}
	tr.clearAutoReply()
	return Assessment{}, nil
}

// Watcher is an event-driven filter, screener, and direct-action pipeline
// sitting directly on top of tmux's auto-discovered ServerManager.
type Watcher struct {
	mgr            *tmux.ServerManager
	llm            *LLMClassifier
	rules          *RuleStore
	ignoreSessions *regexp.Regexp

	syncInterval   time.Duration
	settleDelay    time.Duration
	quietThreshold time.Duration
	llmDelay       time.Duration

	mu           sync.RWMutex
	trackers     map[string]*paneTracker
	subs         map[chan Event]struct{}
	llmSem       chan struct{}
	topoDebounce *time.Timer
	ctx          context.Context
}

func NewWatcher(
	mgr *tmux.ServerManager,
	llm *LLMClassifier,
	rules *RuleStore,
	ignoreSessionsRegex string,
	syncInterval, settleDelay, quietThreshold, llmDelay time.Duration,
) *Watcher {
	var ignoreRe *regexp.Regexp
	if ignoreSessionsRegex != "" {
		if re, err := regexp.Compile(ignoreSessionsRegex); err == nil {
			ignoreRe = re
		} else {
			log.Printf("[watcher] invalid ignore-sessions regex %q: %v", ignoreSessionsRegex, err)
		}
	}
	return &Watcher{
		mgr:            mgr,
		llm:            llm,
		rules:          rules,
		ignoreSessions: ignoreRe,
		syncInterval:   syncInterval,
		settleDelay:    settleDelay,
		quietThreshold: quietThreshold,
		llmDelay:       llmDelay,
		trackers:       make(map[string]*paneTracker),
		subs:           make(map[chan Event]struct{}),
		llmSem:         make(chan struct{}, 2),
	}
}

func (w *Watcher) Start(ctx context.Context) {
	w.ctx = ctx
	w.mgr.SetHandlers(w.onControlOutput, w.onControlTopology)

	// Initial discovery + topology sync
	w.syncTopology(ctx, true)

	// Lightweight reconciliation for newly started/exited tmux servers
	ticker := time.NewTicker(w.syncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			w.mgr.CloseAll()
			return
		case <-ticker.C:
			w.syncTopology(ctx, false)
		}
	}
}

// onControlOutput is called in real time whenever tmux server pushes %output for any pane.
// Zero polling, zero fork/exec!
func (w *Watcher) onControlOutput(ev tmux.ControlOutputEvent) {
	now := ev.ReceivedAt
	statusChanged := false

	w.mu.Lock()
	tr, exists := w.trackers[ev.PaneID]
	if !exists {
		w.mu.Unlock()
		w.scheduleTopologySync()
		return
	}

	tr.lastChangedAt = now
	tr.hadActivity = true
	tr.outputSeq++
	tr.llmAssessment = nil

	if tr.state.Status != StatusRunning {
		tr.state.Status = StatusRunning
		tr.state.Reason = "输出更新中"
		tr.state.Source = "stream"
		tr.state.SuggestedActions = nil
		tr.state.UpdatedAt = now
		statusChanged = true
	}

	// Debounce inspection until output settles (e.g. 1.2s of silence)
	if tr.settleTimer != nil {
		tr.settleTimer.Stop()
	}
	paneID := ev.PaneID
	tr.settleTimer = time.AfterFunc(w.settleDelay, func() {
		if w.ctx != nil && w.ctx.Err() == nil {
			w.inspectPane(w.ctx, paneID, false)
		}
	})

	// Schedule optional LLM check after llmDelay if output stays quiet
	if w.llm != nil {
		if tr.llmTimer != nil {
			tr.llmTimer.Stop()
		}
		tr.llmTimer = time.AfterFunc(w.llmDelay, func() {
			if w.ctx != nil && w.ctx.Err() == nil {
				w.maybeTriggerLLM(w.ctx, paneID)
			}
		})
	}
	w.mu.Unlock()

	if statusChanged {
		w.broadcast(Event{
			Type:      "snapshot",
			Timestamp: now,
			Panes:     w.Snapshot(),
		})
	}
}

func (w *Watcher) onControlTopology(ev tmux.ControlTopologyEvent) {
	w.scheduleTopologySync()
}

func (w *Watcher) scheduleTopologySync() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.topoDebounce != nil {
		w.topoDebounce.Stop()
	}
	w.topoDebounce = time.AfterFunc(250*time.Millisecond, func() {
		if w.ctx != nil && w.ctx.Err() == nil {
			w.syncTopology(w.ctx, false)
		}
	})
}

// syncTopology discovers all live tmux servers and reconciles panes & Control Mode connections.
// Existing panes are NOT re-captured unless they are brand new or their foreground command changed.
func (w *Watcher) syncTopology(ctx context.Context, initial bool) {
	panes, err := w.mgr.ListAllPanes(ctx)
	if err != nil {
		log.Printf("[watcher] list panes error: %v", err)
		return
	}

	now := time.Now()
	seen := make(map[string]bool, len(panes))
	sessionsBySocket := make(map[string]map[string]bool)
	var toInspect []string
	var newPanes []string
	changed := false

	w.mu.Lock()
	for _, p := range panes {
		if w.ignoreSessions != nil && w.ignoreSessions.MatchString(p.SessionName) {
			continue
		}
		seen[p.PaneID] = true
		if sessionsBySocket[p.SocketName] == nil {
			sessionsBySocket[p.SocketName] = make(map[string]bool)
		}
		sessionsBySocket[p.SocketName][p.SessionName] = true

		tr, exists := w.trackers[p.PaneID]
		if !exists {
			tr = &paneTracker{
				state: PaneState{
					Pane:          p,
					Status:        StatusIdle,
					Reason:        "初始化",
					Source:        "init",
					LastChangedAt: now.Add(-w.quietThreshold),
					UpdatedAt:     now,
				},
				lastChangedAt: now.Add(-w.quietThreshold),
			}
			w.trackers[p.PaneID] = tr
			toInspect = append(toInspect, p.PaneID)
			newPanes = append(newPanes, p.PaneID)
			changed = true
		} else {
			cmdChanged := tr.state.CurrentCommand != p.CurrentCommand
			metaChanged := tr.state.SessionName != p.SessionName ||
				tr.state.WindowIndex != p.WindowIndex ||
				tr.state.WindowName != p.WindowName ||
				tr.state.PaneIndex != p.PaneIndex ||
				tr.state.Width != p.Width ||
				tr.state.Height != p.Height ||
				tr.state.WindowWidth != p.WindowWidth ||
				tr.state.WindowHeight != p.WindowHeight ||
				cmdChanged
			tr.state.Pane = p
			if metaChanged {
				changed = true
			}
			// If foreground command changed (e.g. agent exited back to zsh), re-inspect once
			if cmdChanged {
				toInspect = append(toInspect, p.PaneID)
			} else if tr.state.Status == StatusRunning && now.Sub(tr.lastChangedAt) >= w.quietThreshold {
				toInspect = append(toInspect, p.PaneID)
			}
		}
	}

	// Prune closed panes
	for id, tr := range w.trackers {
		if !seen[id] {
			if tr.settleTimer != nil {
				tr.settleTimer.Stop()
			}
			if tr.llmTimer != nil {
				tr.llmTimer.Stop()
			}
			delete(w.trackers, id)
			changed = true
		}
	}
	w.mu.Unlock()

	// Ensure every non-ignored session on every discovered tmux server has a live `tmux -C` connection
	perSocket := make(map[string][]string, len(sessionsBySocket))
	for sock, set := range sessionsBySocket {
		list := make([]string, 0, len(set))
		for s := range set {
			list = append(list, s)
		}
		perSocket[sock] = list
	}
	w.mgr.SyncSessionsPerSocket(ctx, perSocket)

	// Inspect only newly discovered or state-transitioned panes (not all panes!)
	for _, paneID := range toInspect {
		w.inspectPane(ctx, paneID, initial)
	}

	// Schedule quiet-time LLM screening for newly discovered panes so panes already
	// blocked on ambiguous prompts at startup/discovery are classified without waiting
	// for further terminal output.
	if w.llm != nil && len(newPanes) > 0 {
		w.mu.Lock()
		for _, paneID := range newPanes {
			tr, ok := w.trackers[paneID]
			if !ok || tr.contentHash == "" || isCustomRuleSource(tr.state.Source) || tr.llmTimer != nil {
				continue
			}
			delay := w.llmDelay - time.Since(tr.lastChangedAt)
			if delay < 0 {
				delay = 0
			}
			id := paneID
			tr.llmTimer = time.AfterFunc(delay, func() {
				if ctx.Err() == nil {
					w.maybeTriggerLLM(ctx, id)
				}
			})
		}
		w.mu.Unlock()
	}

	if changed {
		w.broadcast(Event{
			Type:      "snapshot",
			Timestamp: now,
			Panes:     w.Snapshot(),
		})
	}
}

// ReinspectAll re-evaluates all currently tracked panes (for example after custom action rules
// are added, updated, or deleted) so rule changes apply immediately to quiet panes.
func (w *Watcher) ReinspectAll(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	w.mu.RLock()
	paneIDs := make([]string, 0, len(w.trackers))
	for id := range w.trackers {
		paneIDs = append(paneIDs, id)
	}
	w.mu.RUnlock()

	for _, id := range paneIDs {
		if ctx.Err() != nil {
			return
		}
		w.inspectPane(ctx, id, false)
	}
}

// inspectPane captures a single pane over the Control Mode pipe and runs:
// 1. User ActionRules (filter/ignore, custom notify, or direct auto-reply)
// 2. Built-in heuristic rules
func (w *Watcher) inspectPane(ctx context.Context, paneID string, suppressAlert bool) {
	output, err := w.mgr.CapturePane(ctx, paneID, 60, false)
	if err != nil {
		return
	}

	now := time.Now()
	hash := hashText(output)
	tail := TailNonEmptyLines(output, 16)
	bottom := tail
	if len(bottom) > 8 {
		bottom = bottom[len(bottom)-8:]
	}
	bottomText := strings.Join(bottom, "\n")
	previewLines := TailNonEmptyLines(output, 4)
	preview := strings.Join(previewLines, "\n")

	var autoReplyRule *ActionRule
	var autoReplyPane *PaneState
	var alertPane *PaneState
	var newTextPane *PaneState
	var newTextDelta string
	var statusChanged bool

	currLines := TailNonEmptyLines(output, 20)

	w.mu.Lock()
	tr, exists := w.trackers[paneID]
	if !exists {
		w.mu.Unlock()
		return
	}

	prevStatus := tr.state.Status
	prevLines := tr.lastSettledLines
	hadBaseline := tr.hasInitialBaseline
	tr.lastSettledLines = currLines
	tr.hasInitialBaseline = true
	if tr.contentHash != hash {
		tr.outputSeq++
		tr.contentHash = hash
	}
	idleDur := now.Sub(tr.lastChangedAt)
	recentlyChanged := idleDur < w.settleDelay
	isQuiet := idleDur >= w.quietThreshold

	// Step 1: Custom Filter / Direct-Handling Rules
	assessment, autoReplyRule := tr.evaluateActionRule(w.rules, bottomText)

	// Step 2: Cached LLM or Built-in Heuristic Rules
	if assessment.Source == "" {
		if tr.llmAssessment != nil && tr.llmCheckedHash == hash {
			assessment = *tr.llmAssessment
		} else {
			assessment = EvaluateRules(tr.state.CurrentCommand, output, recentlyChanged, isQuiet)
		}
	}

	tr.state.Status = assessment.Status
	tr.state.Reason = assessment.Reason
	tr.state.Source = assessment.Source
	tr.state.SuggestedActions = assessment.SuggestedActions
	tr.state.Preview = preview
	tr.state.LastChangedAt = tr.lastChangedAt
	tr.state.IdleSeconds = int64(idleDur.Seconds())
	tr.state.UpdatedAt = now

	if prevStatus != assessment.Status || tr.state.Preview != preview {
		statusChanged = true
	}
	if autoReplyRule != nil {
		cp := tr.state
		autoReplyPane = &cp
	}
	if !suppressAlert && prevStatus != assessment.Status &&
		(assessment.Status == StatusNeedsAttention || assessment.Status == StatusError) {
		cp := tr.state
		alertPane = &cp
	} else if !suppressAlert && hadBaseline && assessment.Source != "filter" {
		if added := diffNewLines(prevLines, currLines); len(added) > 0 {
			if len(added) > 6 {
				added = added[len(added)-6:]
			}
			cp := tr.state
			newTextPane = &cp
			newTextDelta = strings.Join(added, "\n")
		}
	}
	w.mu.Unlock()

	// Execute direct auto-reply outside lock
	if autoReplyRule != nil {
		var sendErr error
		if autoReplyRule.ReplyKey != "" {
			sendErr = w.mgr.SendSpecialKey(ctx, paneID, autoReplyRule.ReplyKey)
		} else {
			sendErr = w.mgr.SendText(ctx, paneID, autoReplyRule.ReplyText, autoReplyRule.ReplyEnter)
		}
		if sendErr != nil {
			log.Printf("[watcher] auto-reply rule %q on %s failed: %v", autoReplyRule.Name, paneID, sendErr)
		} else {
			log.Printf("[watcher] auto-handled pane %s via rule %q", paneID, autoReplyRule.Name)
			w.broadcast(Event{
				Type:      "auto_handled",
				Timestamp: now,
				Pane:      autoReplyPane,
				Message:   "规则 [" + autoReplyRule.Name + "] 已自动处理 " + paneID,
			})
		}
	}

	if alertPane != nil {
		w.broadcast(Event{
			Type:      "attention",
			Timestamp: now,
			Pane:      alertPane,
		})
	} else if newTextPane != nil && newTextDelta != "" {
		w.broadcast(Event{
			Type:      "new_text",
			Timestamp: now,
			Pane:      newTextPane,
			Message:   newTextDelta,
		})
	}
	if statusChanged || !suppressAlert {
		w.broadcast(Event{
			Type:      "snapshot",
			Timestamp: now,
			Panes:     w.Snapshot(),
		})
	}
}

func (w *Watcher) maybeTriggerLLM(ctx context.Context, paneID string) {
	if w.llm == nil {
		return
	}
	output, err := w.mgr.CapturePane(ctx, paneID, 60, false)
	if err != nil {
		return
	}
	hash := hashText(output)

	w.mu.Lock()
	tr, ok := w.trackers[paneID]
	if !ok {
		w.mu.Unlock()
		return
	}
	if tr.llmCheckedHash == hash ||
		(tr.llmInFlightHash == hash && tr.llmInFlightSeq == tr.outputSeq) ||
		isCustomRuleSource(tr.state.Source) {
		w.mu.Unlock()
		return
	}
	if time.Since(tr.lastChangedAt) < w.llmDelay {
		w.mu.Unlock()
		return
	}
	reqSeq := tr.outputSeq
	tr.llmInFlightHash = hash
	tr.llmInFlightSeq = reqSeq
	paneCopy := tr.state.Pane
	w.mu.Unlock()

	go w.runLLMAsync(ctx, paneCopy, output, hash, reqSeq)
}

func (w *Watcher) runLLMAsync(ctx context.Context, p tmux.Pane, output, hash string, reqSeq uint64) {
	select {
	case w.llmSem <- struct{}{}:
		defer func() { <-w.llmSem }()
	case <-ctx.Done():
		return
	}

	assessment, err := w.llm.Classify(ctx, p.SessionName, p.WindowName, p.CurrentCommand, output)
	if err != nil {
		log.Printf("[watcher] llm classify %s error: %v", p.Target, err)
		w.mu.Lock()
		if tr, ok := w.trackers[p.PaneID]; ok && tr.llmInFlightHash == hash && tr.llmInFlightSeq == reqSeq {
			tr.llmInFlightHash = ""
			tr.llmInFlightSeq = 0
			if tr.outputSeq == reqSeq {
				tr.llmCheckedHash = hash
			}
		}
		w.mu.Unlock()
		return
	}

	var alertPane *PaneState
	applied := false
	w.mu.Lock()
	if tr, ok := w.trackers[p.PaneID]; ok {
		if tr.llmInFlightHash == hash && tr.llmInFlightSeq == reqSeq {
			tr.llmInFlightHash = ""
			tr.llmInFlightSeq = 0
		}
		if tr.outputSeq == reqSeq && tr.contentHash == hash && !isCustomRuleSource(tr.state.Source) {
			prevStatus := tr.state.Status
			tr.llmCheckedHash = hash
			tr.llmAssessment = &assessment
			tr.state.Status = assessment.Status
			tr.state.Reason = assessment.Reason
			tr.state.Source = assessment.Source
			tr.state.SuggestedActions = assessment.SuggestedActions
			tr.state.UpdatedAt = time.Now()
			applied = true
			if prevStatus != assessment.Status && (assessment.Status == StatusNeedsAttention || assessment.Status == StatusError) {
				cp := tr.state
				alertPane = &cp
			}
		}
	}
	w.mu.Unlock()

	if alertPane != nil {
		w.broadcast(Event{
			Type:      "attention",
			Timestamp: time.Now(),
			Pane:      alertPane,
		})
	}
	if applied {
		w.broadcast(Event{
			Type:      "snapshot",
			Timestamp: time.Now(),
			Panes:     w.Snapshot(),
		})
	}
}

// Subscribe returns a channel that receives real-time status events.
func (w *Watcher) Subscribe() (chan Event, func()) {
	ch := make(chan Event, 32)
	w.mu.Lock()
	w.subs[ch] = struct{}{}
	w.mu.Unlock()

	cancel := func() {
		w.mu.Lock()
		delete(w.subs, ch)
		w.mu.Unlock()
	}
	return ch, cancel
}

func (w *Watcher) broadcast(ev Event) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	for ch := range w.subs {
		select {
		case ch <- ev:
		default:
		}
	}
}

// Snapshot returns all tracked panes sorted by urgency.
func (w *Watcher) Snapshot() []PaneState {
	w.mu.RLock()
	defer w.mu.RUnlock()

	now := time.Now()
	out := make([]PaneState, 0, len(w.trackers))
	for _, tr := range w.trackers {
		s := tr.state
		s.IdleSeconds = int64(now.Sub(tr.lastChangedAt).Seconds())
		if s.IdleSeconds < 0 {
			s.IdleSeconds = 0
		}
		out = append(out, s)
	}

	sort.Slice(out, func(i, j int) bool {
		pi := statusPriority(out[i].Status)
		pj := statusPriority(out[j].Status)
		if pi != pj {
			return pi < pj
		}
		if out[i].SessionName != out[j].SessionName {
			return out[i].SessionName < out[j].SessionName
		}
		if out[i].WindowIndex != out[j].WindowIndex {
			return out[i].WindowIndex < out[j].WindowIndex
		}
		return out[i].PaneIndex < out[j].PaneIndex
	})
	return out
}

func statusPriority(s Status) int {
	switch s {
	case StatusNeedsAttention:
		return 0
	case StatusError:
		return 1
	case StatusWaitingInput:
		return 2
	case StatusRunning:
		return 3
	default:
		return 4
	}
}

// AnalyzeNow forces an immediate LLM classification for a pane.
func (w *Watcher) AnalyzeNow(ctx context.Context, paneID string) (PaneState, error) {
	if w.llm == nil {
		w.mu.RLock()
		defer w.mu.RUnlock()
		if tr, ok := w.trackers[paneID]; ok {
			return tr.state, nil
		}
		return PaneState{}, nil
	}

	w.mu.RLock()
	startTracker, startExists := w.trackers[paneID]
	var startSeq uint64
	var pane tmux.Pane
	if startExists {
		startSeq = startTracker.outputSeq
		pane = startTracker.state.Pane
	}
	w.mu.RUnlock()

	output, err := w.mgr.CapturePane(ctx, paneID, 80, false)
	if err != nil {
		return PaneState{}, err
	}

	assessment, err := w.llm.Classify(ctx, pane.SessionName, pane.WindowName, pane.CurrentCommand, output)
	if err != nil {
		return PaneState{}, err
	}

	hash := hashText(output)
	var updated PaneState
	applied := false
	w.mu.Lock()
	if tr, ok := w.trackers[paneID]; ok {
		updated = tr.state
		if startExists && tr == startTracker && tr.outputSeq == startSeq {
			tr.llmCheckedHash = hash
			tr.llmAssessment = &assessment
			tr.state.Status = assessment.Status
			tr.state.Reason = assessment.Reason
			tr.state.Source = assessment.Source
			tr.state.SuggestedActions = assessment.SuggestedActions
			tr.state.UpdatedAt = time.Now()
			updated = tr.state
			applied = true
		}
	}
	w.mu.Unlock()

	if applied {
		w.broadcast(Event{
			Type:      "snapshot",
			Timestamp: time.Now(),
			Panes:     w.Snapshot(),
		})
	}
	return updated, nil
}

func hashText(s string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(s)))
	return hex.EncodeToString(sum[:8])
}

func diffNewLines(prev, curr []string) []string {
	if len(curr) == 0 {
		return nil
	}
	if len(prev) == 0 {
		return curr
	}
	maxOverlap := len(prev)
	if len(curr) < maxOverlap {
		maxOverlap = len(curr)
	}
	for k := maxOverlap; k > 0; k-- {
		match := true
		for i := 0; i < k; i++ {
			if prev[len(prev)-k+i] != curr[i] {
				match = false
				break
			}
		}
		if match {
			if k == len(curr) {
				return nil
			}
			return curr[k:]
		}
	}
	prevSet := make(map[string]struct{}, len(prev))
	for _, l := range prev {
		prevSet[l] = struct{}{}
	}
	var added []string
	for _, l := range curr {
		if _, ok := prevSet[l]; !ok {
			added = append(added, l)
		}
	}
	return added
}
