package detector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/tmux"
)

func TestSyncTopologyBroadcastsWindowGeometryChange(t *testing.T) {
	dir := t.TempDir()
	fakeTmux := filepath.Join(dir, "tmux")
	script := `#!/bin/sh
for arg in "$@"; do
  case "$arg" in
    list-panes)
      printf '%%0\037work\0370\037agent\0370\037zsh\037/tmp\037shell\037120\03740\0371\0371\037120\03740\n'
      exit 0
      ;;
    capture-pane)
      printf 'user@host:~$ \n'
      exit 0
      ;;
    -C)
      exit 0
      ;;
  esac
done
exit 0
`
	if err := os.WriteFile(fakeTmux, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake tmux: %v", err)
	}

	mgr := tmux.NewServerManager(fakeTmux, "test", "")
	w := NewWatcher(mgr, nil, nil, "", time.Second, time.Hour, time.Hour, time.Hour)
	ch, unsub := w.Subscribe()
	defer unsub()

	now := time.Now()
	w.mu.Lock()
	w.trackers["%0"] = &paneTracker{
		state: PaneState{
			Pane: tmux.Pane{
				PaneID:          "%0",
				RawPaneID:       "%0",
				SocketName:      "test",
				SessionName:     "work",
				WindowIndex:     0,
				WindowName:      "agent",
				PaneIndex:       0,
				Target:          "test/work:0.0",
				CurrentCommand:  "zsh",
				CurrentPath:     "/tmp",
				Title:           "shell",
				Width:           120,
				Height:          40,
				WindowWidth:     100,
				WindowHeight:    30,
				Active:          true,
				SessionAttached: true,
			},
			Status:        StatusIdle,
			Reason:        "Shell 空闲",
			Source:        "rules",
			LastChangedAt: now.Add(-2 * time.Hour),
			UpdatedAt:     now,
		},
		lastChangedAt: now.Add(-2 * time.Hour),
	}
	w.mu.Unlock()

	w.syncTopology(context.Background(), false)

	select {
	case ev := <-ch:
		if ev.Type != "snapshot" {
			t.Fatalf("event type = %q, want snapshot", ev.Type)
		}
		if len(ev.Panes) != 1 {
			t.Fatalf("snapshot panes len = %d, want 1", len(ev.Panes))
		}
		if ev.Panes[0].Width != 120 || ev.Panes[0].Height != 40 || ev.Panes[0].WindowWidth != 120 || ev.Panes[0].WindowHeight != 40 {
			t.Fatalf("snapshot pane geometry = %dx%d in %dx%d window, want 120x40 in 120x40 window", ev.Panes[0].Width, ev.Panes[0].Height, ev.Panes[0].WindowWidth, ev.Panes[0].WindowHeight)
		}
	default:
		t.Fatalf("expected snapshot event after window geometry changed")
	}
}

func TestCustomNotifyRulePreservedOverLLM(t *testing.T) {
	dir := t.TempDir()
	fakeTmux := filepath.Join(dir, "tmux")
	script := `#!/bin/sh
for arg in "$@"; do
  case "$arg" in
    capture-pane)
      printf 'DEPLOY_READY\n'
      exit 0
      ;;
  esac
done
exit 0
`
	if err := os.WriteFile(fakeTmux, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake tmux: %v", err)
	}

	var llmCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		llmCalls.Add(1)
		resp := map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]string{
						"content": `{"status":"idle","reason":"llm says idle","suggested_actions":[]}`,
					},
				},
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	rs, err := NewRuleStore("")
	if err != nil {
		t.Fatalf("NewRuleStore: %v", err)
	}
	if err := rs.Upsert(ActionRule{
		ID:      "n1",
		Name:    "Deploy alert",
		Enabled: true,
		Pattern: "DEPLOY_READY",
		Action:  "notify",
		Reason:  "等待确认发布",
	}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	mgr := tmux.NewServerManager(fakeTmux, "default", "")
	mgr.DiscoverAndSync(context.Background())
	clf := NewLLMClassifier(srv.URL, "test-key", "test-model", 5*time.Second)
	w := NewWatcher(mgr, clf, rs, "", time.Second, time.Hour, time.Hour, time.Millisecond)

	ch, unsub := w.Subscribe()
	defer unsub()

	pane := tmux.Pane{PaneID: "%0", SessionName: "work", WindowName: "agent", CurrentCommand: "claude"}
	output := "DEPLOY_READY"
	hash := hashText(output)
	tr := &paneTracker{
		state: PaneState{
			Pane: pane,
		},
		contentHash:     hash,
		outputSeq:       1,
		lastChangedAt:   time.Now().Add(-2 * time.Hour),
		llmInFlightHash: hash,
		llmInFlightSeq:  1,
	}
	assessment, _ := tr.evaluateActionRule(rs, output)
	tr.state.Status = assessment.Status
	tr.state.Reason = assessment.Reason
	tr.state.Source = assessment.Source

	w.mu.Lock()
	w.trackers["%0"] = tr
	w.mu.Unlock()

	// An in-flight LLM result returning "idle" must not overwrite a matching custom notify rule.
	w.runLLMAsync(context.Background(), pane, output, hash, 1)

	w.mu.RLock()
	st := tr.state
	gotAssessment := tr.llmAssessment
	gotChecked := tr.llmCheckedHash
	w.mu.RUnlock()

	if st.Status != StatusNeedsAttention || st.Source != "rule" || st.Reason != "等待确认发布" {
		t.Fatalf("custom notify rule overwritten: status=%q source=%q reason=%q", st.Status, st.Source, st.Reason)
	}
	if gotAssessment != nil || gotChecked != "" {
		t.Fatalf("expected LLM result to be ignored for custom rule, got assessment=%v checked=%q", gotAssessment, gotChecked)
	}
	select {
	case ev := <-ch:
		t.Fatalf("expected no snapshot event when custom rule preserved, got %+v", ev)
	default:
	}

	// maybeTriggerLLM must also skip calling the LLM when a custom notify rule is active.
	beforeCalls := llmCalls.Load()
	w.maybeTriggerLLM(context.Background(), "%0")
	if got := llmCalls.Load(); got != beforeCalls {
		t.Fatalf("maybeTriggerLLM invoked LLM %d times for custom notify rule, want 0", got-beforeCalls)
	}
}

func TestReinspectAllAppliesRuleChanges(t *testing.T) {
	dir := t.TempDir()
	sentLog := filepath.Join(dir, "sent.log")
	fakeTmux := filepath.Join(dir, "tmux")
	script := `#!/bin/sh
for arg in "$@"; do
  case "$arg" in
    capture-pane)
      printf 'Do you want to proceed? [Y/n]\n'
      exit 0
      ;;
    send-keys)
      printf '%s\n' "$*" >> "` + sentLog + `"
      exit 0
      ;;
  esac
done
exit 0
`
	if err := os.WriteFile(fakeTmux, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake tmux: %v", err)
	}

	rs, err := NewRuleStore("")
	if err != nil {
		t.Fatalf("NewRuleStore: %v", err)
	}
	mgr := tmux.NewServerManager(fakeTmux, "default", "")
	mgr.DiscoverAndSync(context.Background())
	w := NewWatcher(mgr, nil, rs, "", time.Second, time.Hour, time.Hour, time.Hour)

	ch, unsub := w.Subscribe()
	defer unsub()

	now := time.Now()
	w.mu.Lock()
	w.trackers["%0"] = &paneTracker{
		state: PaneState{
			Pane: tmux.Pane{
				PaneID:         "%0",
				SessionName:    "work",
				WindowName:     "agent",
				CurrentCommand: "claude",
			},
			Status:        StatusNeedsAttention,
			Reason:        "等待确认 (y/n)",
			Source:        "rules",
			LastChangedAt: now.Add(-2 * time.Hour),
			UpdatedAt:     now,
		},
		lastChangedAt: now.Add(-2 * time.Hour),
	}
	w.mu.Unlock()

	// 1. Adding a reply rule triggers auto-reply on the already-quiet waiting pane.
	if err := rs.Upsert(ActionRule{
		ID:         "reply-yn",
		Name:       "Auto confirm",
		Enabled:    true,
		Pattern:    `\[Y/n\]`,
		Action:     "reply",
		ReplyText:  "y",
		ReplyEnter: true,
	}); err != nil {
		t.Fatalf("Upsert reply rule: %v", err)
	}

	w.ReinspectAll(context.Background())

	sent, err := os.ReadFile(sentLog)
	if err != nil || !strings.Contains(string(sent), "send-keys") {
		t.Fatalf("expected ReinspectAll to execute auto-reply send-keys, got %q (err=%v)", string(sent), err)
	}
	w.mu.RLock()
	st := w.trackers["%0"].state
	w.mu.RUnlock()
	if st.Status != StatusRunning || st.Source != "auto" {
		t.Fatalf("after adding reply rule: status=%q source=%q, want running/auto", st.Status, st.Source)
	}

	// Drain events emitted by the auto-reply reinspection.
	for {
		select {
		case <-ch:
		default:
			goto drained
		}
	}
drained:

	// 2. Replace with an ignore rule, verify pane is suppressed, then delete it and confirm re-alert.
	if err := rs.Delete("reply-yn"); err != nil {
		t.Fatalf("Delete reply rule: %v", err)
	}
	if err := rs.Upsert(ActionRule{
		ID:      "ignore-yn",
		Name:    "Mute prompt",
		Enabled: true,
		Pattern: `\[Y/n\]`,
		Action:  "ignore",
	}); err != nil {
		t.Fatalf("Upsert ignore rule: %v", err)
	}
	w.ReinspectAll(context.Background())

	w.mu.RLock()
	st = w.trackers["%0"].state
	w.mu.RUnlock()
	if st.Status != StatusIdle || st.Source != "filter" {
		t.Fatalf("after adding ignore rule: status=%q source=%q, want idle/filter", st.Status, st.Source)
	}

	if err := rs.Delete("ignore-yn"); err != nil {
		t.Fatalf("Delete ignore rule: %v", err)
	}
	w.ReinspectAll(context.Background())

	w.mu.RLock()
	st = w.trackers["%0"].state
	w.mu.RUnlock()
	if st.Status != StatusNeedsAttention || st.Source != "rules" {
		t.Fatalf("after deleting ignore rule: status=%q source=%q, want needs_attention/rules", st.Status, st.Source)
	}
}

func TestSyncTopologySchedulesLLMForNewQuietPane(t *testing.T) {
	dir := t.TempDir()
	fakeTmux := filepath.Join(dir, "tmux")
	script := `#!/bin/sh
for arg in "$@"; do
  case "$arg" in
    list-panes)
      printf '%%0\037work\0370\037agent\0370\037claude\037/tmp\037agent\03780\03724\0371\0371\n'
      exit 0
      ;;
    capture-pane)
      printf 'Please choose between option A and option B before I continue.\n'
      exit 0
      ;;
    -C)
      exit 0
      ;;
  esac
done
exit 0
`
	if err := os.WriteFile(fakeTmux, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake tmux: %v", err)
	}

	var llmCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		llmCalls.Add(1)
		resp := map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]string{
						"content": `{"status":"needs_attention","reason":"等待选择方案 A 或 B","suggested_actions":["A","B"]}`,
					},
				},
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	mgr := tmux.NewServerManager(fakeTmux, "test", "")
	clf := NewLLMClassifier(srv.URL, "test-key", "test-model", 5*time.Second)
	w := NewWatcher(mgr, clf, nil, "", time.Second, time.Millisecond, 5*time.Millisecond, 5*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch, unsub := w.Subscribe()
	defer unsub()

	w.syncTopology(ctx, true)

	// Wait for the scheduled quiet-time LLM screening to classify the newly discovered quiet pane
	// without any Control Mode %output event.
	deadline := time.After(2 * time.Second)
	for {
		select {
		case ev := <-ch:
			if ev.Type == "attention" && ev.Pane != nil && ev.Pane.PaneID == "test:%0" && ev.Pane.Source == "llm" {
				if llmCalls.Load() != 1 {
					t.Fatalf("llmCalls = %d, want 1", llmCalls.Load())
				}
				return
			}
		case <-deadline:
			w.mu.RLock()
			tr := w.trackers["test:%0"]
			var st PaneState
			if tr != nil {
				st = tr.state
			}
			w.mu.RUnlock()
			t.Fatalf("timed out waiting for LLM attention event on newly discovered quiet pane (calls=%d state=%+v)", llmCalls.Load(), st)
		}
	}
}

func TestAnalyzeNowRejectsStaleResult(t *testing.T) {
	dir := t.TempDir()
	fakeTmux := filepath.Join(dir, "tmux")
	script := `#!/bin/sh
for arg in "$@"; do
  case "$arg" in
    capture-pane)
      printf 'Old prompt?\n'
      exit 0
      ;;
  esac
done
exit 0
`
	if err := os.WriteFile(fakeTmux, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake tmux: %v", err)
	}

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		<-release
		resp := map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]string{
						"content": `{"status":"idle","reason":"stale manual analysis","suggested_actions":["old"]}`,
					},
				},
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	mgr := tmux.NewServerManager(fakeTmux, "default", "")
	mgr.DiscoverAndSync(context.Background())
	clf := NewLLMClassifier(srv.URL, "test-key", "test-model", 5*time.Second)
	w := NewWatcher(mgr, clf, nil, "", time.Second, time.Hour, time.Hour, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch, unsub := w.Subscribe()
	defer unsub()

	tr := &paneTracker{
		state: PaneState{
			Pane: tmux.Pane{
				PaneID:         "%0",
				SessionName:    "work",
				WindowName:     "agent",
				CurrentCommand: "claude",
			},
			Status: StatusIdle,
			Reason: "old idle",
			Source: "rules",
		},
		outputSeq: 1,
	}
	w.mu.Lock()
	w.trackers["%0"] = tr
	w.mu.Unlock()

	type result struct {
		state PaneState
		err   error
	}
	done := make(chan result, 1)
	go func() {
		st, err := w.AnalyzeNow(ctx, "%0")
		done <- result{state: st, err: err}
	}()

	<-started

	// New output arrives and settles on a newer prompt while manual AnalyzeNow is in flight.
	w.onControlOutput(tmux.ControlOutputEvent{PaneID: "%0", ReceivedAt: time.Now()})
	w.mu.Lock()
	if tr.settleTimer != nil {
		tr.settleTimer.Stop()
	}
	if tr.llmTimer != nil {
		tr.llmTimer.Stop()
	}
	tr.state.Status = StatusNeedsAttention
	tr.state.Reason = "newer prompt"
	tr.state.Source = "rules"
	tr.state.SuggestedActions = []QuickAction{{Label: "Yes (y)", Text: "y", Enter: true}}
	w.mu.Unlock()

	// Drain running snapshot emitted by onControlOutput.
	select {
	case ev := <-ch:
		if ev.Type != "snapshot" {
			t.Fatalf("expected snapshot from onControlOutput, got %q", ev.Type)
		}
	default:
		t.Fatalf("expected snapshot from onControlOutput")
	}

	close(release)
	res := <-done
	if res.err != nil {
		t.Fatalf("AnalyzeNow error: %v", res.err)
	}
	if res.state.Status != StatusNeedsAttention || res.state.Reason != "newer prompt" {
		t.Fatalf("AnalyzeNow returned stale state: status=%q reason=%q", res.state.Status, res.state.Reason)
	}

	w.mu.RLock()
	st := tr.state
	gotAssessment := tr.llmAssessment
	gotChecked := tr.llmCheckedHash
	w.mu.RUnlock()
	if st.Status != StatusNeedsAttention || st.Reason != "newer prompt" || st.Source != "rules" || len(st.SuggestedActions) != 1 || st.SuggestedActions[0].Label != "Yes (y)" {
		t.Fatalf("stale AnalyzeNow overwrote newer pane state: %+v", st)
	}
	if gotAssessment != nil || gotChecked != "" {
		t.Fatalf("expected stale AnalyzeNow not to cache LLM result: assessment=%v checked=%q", gotAssessment, gotChecked)
	}
	select {
	case ev := <-ch:
		t.Fatalf("expected no snapshot broadcast from stale AnalyzeNow, got %+v", ev)
	default:
	}
}
