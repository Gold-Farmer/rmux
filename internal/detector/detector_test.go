package detector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/tmux"
)

func TestEvaluateRules(t *testing.T) {
	tests := []struct {
		name            string
		cmd             string
		output          string
		recentlyChanged bool
		isQuiet         bool
		wantStatus      Status
	}{
		{
			name:            "Claude Code permission prompt",
			cmd:             "claude",
			output:          "Bash(rm -rf build/)\nDo you want to proceed?\n❯ 1. Yes\n  2. No\nEsc to cancel",
			recentlyChanged: false,
			isQuiet:         true,
			wantStatus:      StatusNeedsAttention,
		},
		{
			name:            "Codex CLI command approval prompt",
			cmd:             "codex",
			output:          "Would you like to run the following command?\n$ git push origin feat\n› 1. Yes, proceed\n  2. Yes, and don't ask again for commands that start with git push\n  3. No",
			recentlyChanged: false,
			isQuiet:         true,
			wantStatus:      StatusNeedsAttention,
		},
		{
			name:            "Antigravity (agy) permission request",
			cmd:             "agy",
			output:          "Tool permission: run_command\nAllow this command?\n1. Allow once\n2. Allow for this workspace\n3. Deny",
			recentlyChanged: false,
			isQuiet:         true,
			wantStatus:      StatusNeedsAttention,
		},
		{
			name:            "Yes/No confirmation",
			cmd:             "aider",
			output:          "Apply changes to main.go? [Y/n]",
			recentlyChanged: false,
			isQuiet:         false,
			wantStatus:      StatusNeedsAttention,
		},
		{
			name:            "Active spinner",
			cmd:             "node",
			output:          "⠋ Thinking... (esc to interrupt)",
			recentlyChanged: false,
			isQuiet:         false,
			wantStatus:      StatusRunning,
		},
		{
			name:            "Recently changed output",
			cmd:             "go",
			output:          "Compiling package internal/server...",
			recentlyChanged: true,
			isQuiet:         false,
			wantStatus:      StatusRunning,
		},
		{
			name:            "API rate limit error",
			cmd:             "python",
			output:          "Error: 429 Too Many Requests - rate limit exceeded",
			recentlyChanged: false,
			isQuiet:         true,
			wantStatus:      StatusError,
		},
		{
			name:            "Agent waiting with question mark",
			cmd:             "codex",
			output:          "I found two database configs. Which one should I migrate?",
			recentlyChanged: false,
			isQuiet:         true,
			wantStatus:      StatusNeedsAttention,
		},
		{
			name:            "Active spinner with esc to cancel status bar",
			cmd:             "agy",
			output:          "⡿ 5/6 steps · Running command... 4s\n────────────────\n>\nesc to cancel   auto · Gemini Neon",
			recentlyChanged: true,
			isQuiet:         false,
			wantStatus:      StatusRunning,
		},
		{
			name:            "Plain idle shell",
			cmd:             "zsh",
			output:          "Build succeeded.\nhurricane@dev ~/code $ ",
			recentlyChanged: false,
			isQuiet:         true,
			wantStatus:      StatusIdle,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := EvaluateRules(tc.cmd, tc.output, tc.recentlyChanged, tc.isQuiet)
			if got.Status != tc.wantStatus {
				t.Fatalf("got status %q (reason: %s), want %q", got.Status, got.Reason, tc.wantStatus)
			}
		})
	}
}

func TestLLMClassifier(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("unexpected auth header: %q", r.Header.Get("Authorization"))
		}
		resp := map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]string{
						"content": `{"status":"needs_attention","reason":"等待确认数据库迁移","suggested_actions":["y","n"]}`,
					},
				},
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	clf := NewLLMClassifier(srv.URL, "test-key", "test-model", 5*time.Second)
	res, err := clf.Classify(context.Background(), "work", "agent", "claude", "Ready to run migration?")
	if err != nil {
		t.Fatalf("Classify returned error: %v", err)
	}
	if res.Status != StatusNeedsAttention {
		t.Fatalf("got status %q, want %q", res.Status, StatusNeedsAttention)
	}
	if res.Reason != "等待确认数据库迁移" {
		t.Fatalf("got reason %q", res.Reason)
	}
	if len(res.SuggestedActions) != 2 {
		t.Fatalf("got %d actions, want 2", len(res.SuggestedActions))
	}
}

func TestRuleStore(t *testing.T) {
	rs, err := NewRuleStore("")
	if err != nil {
		t.Fatalf("NewRuleStore: %v", err)
	}
	if err := rs.Upsert(ActionRule{
		ID:           "r1",
		Name:         "Ignore logs",
		Enabled:      true,
		SessionRegex: "^logs-",
		Pattern:      "watching",
		Action:       "ignore",
	}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	if m := rs.Match("logs-api", "tail", "watching files..."); m == nil || m.Action != "ignore" {
		t.Fatalf("expected ignore match, got %+v", m)
	}
	if m := rs.Match("agent-1", "claude", "watching files..."); m != nil {
		t.Fatalf("expected no match for other session, got %+v", m)
	}
}

func TestEventMarshalJSON(t *testing.T) {
	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	snapEmpty, err := json.Marshal(Event{Type: "snapshot", Timestamp: ts, Panes: []PaneState{}})
	if err != nil {
		t.Fatalf("marshal empty snapshot: %v", err)
	}
	var snapEmptyObj map[string]json.RawMessage
	if err := json.Unmarshal(snapEmpty, &snapEmptyObj); err != nil {
		t.Fatalf("unmarshal empty snapshot: %v", err)
	}
	if string(snapEmptyObj["panes"]) != "[]" {
		t.Fatalf("empty snapshot panes = %q, want [] (full: %s)", string(snapEmptyObj["panes"]), string(snapEmpty))
	}

	snapNil, err := json.Marshal(Event{Type: "snapshot", Timestamp: ts})
	if err != nil {
		t.Fatalf("marshal nil snapshot: %v", err)
	}
	var snapNilObj map[string]json.RawMessage
	if err := json.Unmarshal(snapNil, &snapNilObj); err != nil {
		t.Fatalf("unmarshal nil snapshot: %v", err)
	}
	if string(snapNilObj["panes"]) != "[]" {
		t.Fatalf("nil snapshot panes = %q, want [] (full: %s)", string(snapNilObj["panes"]), string(snapNil))
	}

	nonSnap, err := json.Marshal(Event{Type: "auto_handled", Timestamp: ts, Message: "ok"})
	if err != nil {
		t.Fatalf("marshal non-snapshot: %v", err)
	}
	var nonSnapObj map[string]json.RawMessage
	if err := json.Unmarshal(nonSnap, &nonSnapObj); err != nil {
		t.Fatalf("unmarshal non-snapshot: %v", err)
	}
	if _, exists := nonSnapObj["panes"]; exists {
		t.Fatalf("non-snapshot should omit panes, got: %s", string(nonSnap))
	}
}

func TestAutoReplyDeduplication(t *testing.T) {
	rs, err := NewRuleStore("")
	if err != nil {
		t.Fatalf("NewRuleStore: %v", err)
	}
	if err := rs.Upsert(ActionRule{
		ID:         "r-yn",
		Name:       "Auto confirm",
		Enabled:    true,
		Pattern:    `\[Y/n\]`,
		Action:     "reply",
		ReplyText:  "y",
		ReplyEnter: true,
	}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	tr := &paneTracker{}

	// 1. Initial prompt triggers auto-reply.
	_, reply := tr.evaluateActionRule(rs, "Do you want to proceed? [Y/n]")
	if reply == nil || reply.ID != "r-yn" {
		t.Fatalf("initial prompt: got reply %+v, want r-yn", reply)
	}

	// 2. Echoed reply on next line and subsequent shell prompt while original prompt stays in bottomText must NOT re-send.
	_, reply = tr.evaluateActionRule(rs, "Do you want to proceed? [Y/n]\ny\nDone.\nuser@host:~$")
	if reply != nil {
		t.Fatalf("same prompt with subsequent output: expected nil reply, got %+v", reply)
	}

	// 3. Inline echoed reply on the same line must NOT re-send.
	_, reply = tr.evaluateActionRule(rs, "Do you want to proceed? [Y/n] y\nuser@host:~$")
	if reply != nil {
		t.Fatalf("same prompt with inline echo: expected nil reply, got %+v", reply)
	}

	// 4. Prompt replaced by a distinct prompt while the first prompt is still visible triggers a new reply.
	_, reply = tr.evaluateActionRule(rs, "Do you want to proceed? [Y/n]\ny\nOverwrite config.yaml? [Y/n]")
	if reply == nil || reply.ID != "r-yn" {
		t.Fatalf("replaced prompt: got reply %+v, want r-yn", reply)
	}

	// 5. Same replacement prompt with extra output must NOT re-send.
	_, reply = tr.evaluateActionRule(rs, "Do you want to proceed? [Y/n]\ny\nOverwrite config.yaml? [Y/n]\ny\nSaved.")
	if reply != nil {
		t.Fatalf("second prompt with subsequent output: expected nil reply, got %+v", reply)
	}

	// 6. Once the prompt disappears, dedup state clears so reappearing prompt sends again.
	_, reply = tr.evaluateActionRule(rs, "Saved.\nuser@host:~$")
	if reply != nil {
		t.Fatalf("non-matching output: expected nil reply, got %+v", reply)
	}
	_, reply = tr.evaluateActionRule(rs, "Do you want to proceed? [Y/n]")
	if reply == nil || reply.ID != "r-yn" {
		t.Fatalf("reappeared prompt: got reply %+v, want r-yn", reply)
	}

	// 7. Consecutive identical prompts must fire for each new occurrence while suppressing unchanged captures.
	if err := rs.Upsert(ActionRule{
		ID:         "r-proceed",
		Name:       "Auto proceed",
		Enabled:    true,
		Pattern:    `Proceed\?`,
		Action:     "reply",
		ReplyText:  "y",
		ReplyEnter: true,
	}); err != nil {
		t.Fatalf("Upsert proceed rule: %v", err)
	}
	tr2 := &paneTracker{}

	if _, r := tr2.evaluateActionRule(rs, "Proceed?"); r == nil || r.ID != "r-proceed" {
		t.Fatalf("first Proceed?: got reply %+v, want r-proceed", r)
	}
	if _, r := tr2.evaluateActionRule(rs, "Proceed?"); r != nil {
		t.Fatalf("unchanged Proceed?: expected nil reply, got %+v", r)
	}
	if _, r := tr2.evaluateActionRule(rs, "Proceed? y\nWorking...\nStep 2..."); r != nil {
		t.Fatalf("historical Proceed? with new output below: expected nil reply, got %+v", r)
	}
	if _, r := tr2.evaluateActionRule(rs, "Proceed? y\nProceed?"); r == nil || r.ID != "r-proceed" {
		t.Fatalf("second consecutive Proceed?: got reply %+v, want r-proceed", r)
	}
	if _, r := tr2.evaluateActionRule(rs, "Proceed? y\nProceed?"); r != nil {
		t.Fatalf("unchanged double Proceed?: expected nil reply, got %+v", r)
	}
	if _, r := tr2.evaluateActionRule(rs, "Proceed? y\nStep 1 done\nProceed?"); r == nil || r.ID != "r-proceed" {
		t.Fatalf("new Proceed? after intermediate output: got reply %+v, want r-proceed", r)
	}

	// Sliding window: earlier occurrence scrolls out (count drops 2 -> 1), then a new Proceed? arrives (1 -> 2).
	if _, r := tr2.evaluateActionRule(rs, "Proceed?\ny\nDone."); r != nil {
		t.Fatalf("single remaining historical Proceed?: expected nil reply, got %+v", r)
	}
	if _, r := tr2.evaluateActionRule(rs, "Proceed? y\nDone.\nProceed?"); r == nil || r.ID != "r-proceed" {
		t.Fatalf("new Proceed? after window scroll: got reply %+v, want r-proceed", r)
	}

	// Historical prompt pushed to top of window (lineBefore disappears, linesAfter > 0) must still suppress.
	tr3 := &paneTracker{}
	if _, r := tr3.evaluateActionRule(rs, "Build\nProceed?"); r == nil || r.ID != "r-proceed" {
		t.Fatalf("initial Build/Proceed?: got reply %+v, want r-proceed", r)
	}
	if _, r := tr3.evaluateActionRule(rs, "Proceed?\ny\n1\n2\n3\n4\n5\n6"); r != nil {
		t.Fatalf("historical Proceed? pushed to top of window: expected nil reply, got %+v", r)
	}

	// Full scroll burst where old context left and a new Proceed? sits at the bottom.
	if _, r := tr3.evaluateActionRule(rs, "s1\ns2\ns3\ns4\ns5\ns6\ns7\nProceed?"); r == nil || r.ID != "r-proceed" {
		t.Fatalf("full-scroll new Proceed?: got reply %+v, want r-proceed", r)
	}
}

func TestLLMResultInvalidatedByNewOutput(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		started <- struct{}{}
		if n == 1 {
			<-release
		}
		resp := map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]string{
						"content": `{"status":"needs_attention","reason":"stale prompt","suggested_actions":["y"]}`,
					},
				},
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	clf := NewLLMClassifier(srv.URL, "test-key", "test-model", 5*time.Second)
	w := NewWatcher(tmux.NewServerManager("tmux", "", ""), clf, nil, "", time.Second, time.Hour, time.Hour, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.ctx = ctx

	ch, unsub := w.Subscribe()
	defer unsub()

	pane := tmux.Pane{PaneID: "%0", SessionName: "work", WindowName: "agent", CurrentCommand: "claude"}
	output := "Ready to deploy?"
	hash := hashText(output)
	tr := &paneTracker{
		state: PaneState{
			Pane:   pane,
			Status: StatusIdle,
		},
		contentHash:     hash,
		outputSeq:       1,
		llmInFlightHash: hash,
		llmInFlightSeq:  1,
	}
	w.mu.Lock()
	w.trackers["%0"] = tr
	w.mu.Unlock()

	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		w.runLLMAsync(ctx, pane, output, hash, 1)
	}()

	<-started

	// New output arrives before the LLM request finishes; contentHash has not changed yet.
	w.onControlOutput(tmux.ControlOutputEvent{PaneID: "%0", ReceivedAt: time.Now()})
	// Drain the running snapshot broadcast caused by onControlOutput.
	select {
	case ev := <-ch:
		if ev.Type != "snapshot" {
			t.Fatalf("expected running snapshot, got %q", ev.Type)
		}
	default:
		t.Fatalf("expected running snapshot from onControlOutput")
	}

	close(release)
	<-done1

	w.mu.RLock()
	st := tr.state
	gotSeq := tr.outputSeq
	gotAssessment := tr.llmAssessment
	gotInFlightHash := tr.llmInFlightHash
	gotInFlightSeq := tr.llmInFlightSeq
	gotCheckedHash := tr.llmCheckedHash
	w.mu.RUnlock()

	if st.Status != StatusRunning {
		t.Fatalf("stale LLM result overwrote running status: got %q (reason %q)", st.Status, st.Reason)
	}
	if len(st.SuggestedActions) != 0 {
		t.Fatalf("stale LLM result restored suggested actions: %+v", st.SuggestedActions)
	}
	if gotAssessment != nil || gotInFlightHash != "" || gotInFlightSeq != 0 || gotCheckedHash != "" {
		t.Fatalf("unexpected tracker LLM state after stale result: assessment=%v inFlight=(%q,%d) checked=%q",
			gotAssessment, gotInFlightHash, gotInFlightSeq, gotCheckedHash)
	}
	select {
	case ev := <-ch:
		t.Fatalf("expected no events from stale LLM result, got %+v", ev)
	default:
	}

	// Clean up timers armed by onControlOutput before testing the fresh request path.
	w.mu.Lock()
	if tr.settleTimer != nil {
		tr.settleTimer.Stop()
	}
	if tr.llmTimer != nil {
		tr.llmTimer.Stop()
	}
	tr.llmInFlightHash = hash
	tr.llmInFlightSeq = gotSeq
	w.mu.Unlock()

	// Fresh request matching the current outputSeq must be applied.
	w.runLLMAsync(ctx, pane, output, hash, gotSeq)
	<-started

	w.mu.RLock()
	freshStatus := tr.state.Status
	freshChecked := tr.llmCheckedHash
	w.mu.RUnlock()
	if freshStatus != StatusNeedsAttention || freshChecked != hash {
		t.Fatalf("fresh LLM result not applied: status=%q checked=%q (want needs_attention, %q)",
			freshStatus, freshChecked, hash)
	}
}

func TestConcurrentRulePersistencePreservesOrder(t *testing.T) {
	rs, err := NewRuleStore("")
	if err != nil {
		t.Fatalf("NewRuleStore: %v", err)
	}

	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondEntered := make(chan struct{}, 1)

	var (
		mu       sync.Mutex
		calls    int
		observed [][]ActionRule
	)
	rs.SetOnChange(func(list []ActionRule) error {
		cp := append([]ActionRule(nil), list...)
		mu.Lock()
		calls++
		callNum := calls
		mu.Unlock()

		if callNum == 1 {
			close(firstEntered)
			<-releaseFirst
		} else {
			select {
			case secondEntered <- struct{}{}:
			default:
			}
		}

		mu.Lock()
		observed = append(observed, cp)
		mu.Unlock()
		return nil
	})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := rs.Upsert(ActionRule{ID: "r1", Name: "r1", Enabled: true, Pattern: "one", Action: "ignore"}); err != nil {
			t.Errorf("Upsert(r1): %v", err)
		}
	}()

	<-firstEntered

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := rs.Upsert(ActionRule{ID: "r2", Name: "r2", Enabled: true, Pattern: "two", Action: "ignore"}); err != nil {
			t.Errorf("Upsert(r2): %v", err)
		}
	}()

	select {
	case <-secondEntered:
		t.Fatalf("second onChange ran before first persistence finished")
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseFirst)
	wg.Wait()

	mu.Lock()
	if len(observed) != 2 || len(observed[0]) != 1 || len(observed[1]) != 2 {
		t.Fatalf("unexpected persisted rule order: %+v", observed)
	}
	if observed[0][0].ID != "r1" || observed[1][0].ID != "r1" || observed[1][1].ID != "r2" {
		t.Fatalf("unexpected persisted rule contents: %+v", observed)
	}
	mu.Unlock()

	var burstSizes []int
	rs.SetOnChange(func(list []ActionRule) error {
		mu.Lock()
		burstSizes = append(burstSizes, len(list))
		mu.Unlock()
		return nil
	})
	const extra = 12
	for i := 0; i < extra; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := "extra-" + string(rune('a'+i))
			if err := rs.Upsert(ActionRule{ID: id, Name: id, Enabled: true, Pattern: id, Action: "ignore"}); err != nil {
				t.Errorf("Upsert(%s): %v", id, err)
			}
		}(i)
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(burstSizes) != extra {
		t.Fatalf("got %d callbacks, want %d", len(burstSizes), extra)
	}
	for i, sz := range burstSizes {
		if sz != 2+i+1 {
			t.Fatalf("callback[%d] persisted len=%d, want %d (sizes=%v)", i, sz, 2+i+1, burstSizes)
		}
	}
}

