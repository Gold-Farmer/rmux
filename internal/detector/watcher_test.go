package detector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/tmux"
)

func TestSyncTopologyBroadcastsPaneResize(t *testing.T) {
	dir := t.TempDir()
	fakeTmux := filepath.Join(dir, "tmux")
	script := `#!/bin/sh
for arg in "$@"; do
  case "$arg" in
    list-panes)
      printf '%%0\037work\0370\037agent\0370\037zsh\037/tmp\037shell\037120\03740\0371\0371\n'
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
				Width:           80,
				Height:          24,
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
		if ev.Panes[0].Width != 120 || ev.Panes[0].Height != 40 {
			t.Fatalf("snapshot pane geometry = %dx%d, want 120x40", ev.Panes[0].Width, ev.Panes[0].Height)
		}
	default:
		t.Fatalf("expected snapshot event after pane resize")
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
