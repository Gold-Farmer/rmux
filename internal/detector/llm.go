package detector

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// LLMClassifier calls an OpenAI-compatible chat completions endpoint to classify ambiguous pane output.
type LLMClassifier struct {
	Endpoint   string
	APIKey     string
	Model      string
	HTTPClient *http.Client
}

func NewLLMClassifier(endpoint, apiKey, model string, timeout time.Duration) *LLMClassifier {
	if endpoint == "" || model == "" {
		return nil
	}
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	return &LLMClassifier{
		Endpoint: endpoint,
		APIKey:   apiKey,
		Model:    model,
		HTTPClient: &http.Client{
			Timeout: timeout,
		},
	}
}

type chatRequest struct {
	Model       string        `json:"model"`
	Temperature float64       `json:"temperature"`
	Messages    []chatMessage `json:"messages"`
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type chatResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
}

type llmJSONResult struct {
	Status           string   `json:"status"`
	Reason           string   `json:"reason"`
	SuggestedActions []string `json:"suggested_actions"`
}

const systemPrompt = `You classify whether a tmux terminal pane running a coding agent or CLI task currently needs human intervention.
Return ONLY valid JSON with this exact schema:
{"status": "needs_attention" | "waiting_input" | "running" | "idle" | "error", "reason": "short Chinese summary under 24 chars", "suggested_actions": ["y", "n"]}

Rules:
- "needs_attention": waiting for user confirmation/approval/selection, asking a question, or asking for credentials.
- "waiting_input": interactive agent/CLI finished its turn and is waiting for the user's next instruction/prompt.
- "error": crashed, stuck on rate limit, auth failure, or fatal error.
- "running": still actively working, compiling, testing, or streaming.
- "idle": finished and sitting at a normal shell prompt with nothing asking for input.
Keep suggested_actions short (0 to 3 items like "y", "n", "Enter", "Ctrl+C").`

// Classify analyzes the terminal snapshot and returns an Assessment.
func (c *LLMClassifier) Classify(ctx context.Context, sessionName, windowName, currentCmd, output string) (Assessment, error) {
	lines := TailNonEmptyLines(output, 45)
	snippet := strings.Join(lines, "\n")
	if len(snippet) > 3500 {
		snippet = snippet[len(snippet)-3500:]
	}

	userContent := fmt.Sprintf("Session: %s | Window: %s | Foreground command: %s\n\nLast terminal lines:\n```\n%s\n```",
		sessionName, windowName, currentCmd, snippet)

	reqBody := chatRequest{
		Model:       c.Model,
		Temperature: 0,
		Messages: []chatMessage{
			{Role: "system", Content: systemPrompt},
			{Role: "user", Content: userContent},
		},
	}

	data, err := json.Marshal(reqBody)
	if err != nil {
		return Assessment{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint, bytes.NewReader(data))
	if err != nil {
		return Assessment{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.APIKey)
	}

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return Assessment{}, err
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return Assessment{}, err
	}
	if resp.StatusCode >= 300 {
		return Assessment{}, fmt.Errorf("llm status %d: %s", resp.StatusCode, strings.TrimSpace(string(bodyBytes)))
	}

	var parsed chatResponse
	if err := json.Unmarshal(bodyBytes, &parsed); err != nil {
		return Assessment{}, fmt.Errorf("decode llm response: %w", err)
	}
	if len(parsed.Choices) == 0 {
		return Assessment{}, fmt.Errorf("llm returned no choices")
	}

	raw := strings.TrimSpace(parsed.Choices[0].Message.Content)
	raw = extractJSONObject(raw)

	var res llmJSONResult
	if err := json.Unmarshal([]byte(raw), &res); err != nil {
		return Assessment{}, fmt.Errorf("parse llm json %q: %w", raw, err)
	}

	status := StatusIdle
	switch strings.ToLower(strings.TrimSpace(res.Status)) {
	case "needs_attention":
		status = StatusNeedsAttention
	case "waiting_input":
		status = StatusWaitingInput
	case "error":
		status = StatusError
	case "running":
		status = StatusRunning
	case "idle":
		status = StatusIdle
	}

	var actions []QuickAction
	for _, a := range res.SuggestedActions {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		switch strings.ToLower(a) {
		case "enter":
			actions = append(actions, QuickAction{Label: "Enter", Key: "Enter"})
		case "esc", "escape":
			actions = append(actions, QuickAction{Label: "Esc", Key: "Escape"})
		case "ctrl+c", "c-c":
			actions = append(actions, QuickAction{Label: "Ctrl+C", Key: "C-c"})
		default:
			actions = append(actions, QuickAction{Label: a, Text: a, Enter: true})
		}
	}

	reason := strings.TrimSpace(res.Reason)
	if reason == "" {
		reason = "LLM 判定"
	}

	return Assessment{
		Status:           status,
		Reason:           reason,
		Source:           "llm",
		SuggestedActions: actions,
	}, nil
}

func extractJSONObject(s string) string {
	start := strings.IndexByte(s, '{')
	end := strings.LastIndexByte(s, '}')
	if start >= 0 && end > start {
		return s[start : end+1]
	}
	return s
}
