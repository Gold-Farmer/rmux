package detector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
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
}

