package detector

import (
	"regexp"
	"strings"
)

type Status string

const (
	StatusNeedsAttention Status = "needs_attention"
	StatusError          Status = "error"
	StatusWaitingInput   Status = "waiting_input"
	StatusRunning        Status = "running"
	StatusIdle           Status = "idle"
)

// QuickAction represents a 1-tap response button suggested for a pane.
type QuickAction struct {
	Label string `json:"label"`
	Text  string `json:"text,omitempty"`
	Key   string `json:"key,omitempty"`
	Enter bool   `json:"enter,omitempty"`
}

// Assessment is the result of evaluating a pane's terminal output.
type Assessment struct {
	Status           Status        `json:"status"`
	Reason           string        `json:"reason"`
	Source           string        `json:"source"` // "rules", "activity", "llm"
	SuggestedActions []QuickAction `json:"suggested_actions,omitempty"`
}

type rule struct {
	name    string
	status  Status
	reason  string
	pattern *regexp.Regexp
	actions []QuickAction
}

var (
	ansiRegex = regexp.MustCompile(`\x1b\[[0-9;?]*[a-zA-Z]|\x1b\][^\x07]*\x07`)

	spinnerRegex = regexp.MustCompile(`(?i)([⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏◐◓◑◒⣾⣽⣻⢿⡿⣟⣯⣷]|esc to interrupt|ctrl\+c to interrupt|thinking\.{2,3}|working\.{2,3}|generating\.{2,3}|running tool|executing\.{2,3})`)

	shellPromptRegex = regexp.MustCompile(`(?m)^.{0,120}(\$|#|%|❯|➜)\s*$`)

	waitingInputLineRegex = regexp.MustCompile(`^([❯›>])\s*$|^([❯›])\s+\S|^>\s+(Type your message|Ask anything|Send a message|Message |Enter a prompt|What would you like)`)

	waitingInputHintRegex = regexp.MustCompile(`(?i)(type your message|ask anything|send a message|message claude|enter a prompt|what would you like to do|how can i help|\?\s+for shortcuts|shift\+tab to cycle|use /help|@ to mention)`)

	attentionRules = []rule{
		{
			name:    "yes_no_prompt",
			status:  StatusNeedsAttention,
			reason:  "等待确认 (y/n)",
			pattern: regexp.MustCompile(`(?i)(\[y/n\]|\[Y/n\]|\[y/N\]|\(y/n\)|\(yes/no\)|proceed\?|continue\?|apply changes\?|overwrite\?|confirm\?)`),
			actions: []QuickAction{
				{Label: "Yes (y)", Text: "y", Enter: true},
				{Label: "No (n)", Text: "n", Enter: true},
				{Label: "Ctrl+C", Key: "C-c"},
			},
		},
		{
			name:    "agent_permission",
			status:  StatusNeedsAttention,
			reason:  "Agent 请求操作授权",
			pattern: regexp.MustCompile(`(?i)(do you want to (proceed|run|allow|edit|create|delete|execute|make|write)|would you like to (run|execute|apply|allow)|allow once|allow always|always allow|allow for this (session|workspace)|allow this command|allow codex to|claude wants to|approve (this|once|and run|for this session)|requesting approval|waiting for approval|requires approval|run this command\?|run command\?|execute command\?|apply patch\?|tool permission|permission (required|request)|needs your approval|esc to cancel|enter to confirm|yes,\s*(allow|proceed|and don't ask again)|tell claude what to do)`),
			actions: []QuickAction{
				{Label: "确认 (Enter)", Key: "Enter"},
				{Label: "允许 (1)", Text: "1", Enter: true},
				{Label: "允许 (y)", Text: "y", Enter: true},
				{Label: "取消 (Esc)", Key: "Escape"},
			},
		},
		{
			name:    "interactive_menu",
			status:  StatusNeedsAttention,
			reason:  "等待选择菜单选项",
			pattern: regexp.MustCompile(`(?i)(select an option|choose an option|use arrow keys|❯\s*1\.|›\s*1\.|press enter to continue)`),
			actions: []QuickAction{
				{Label: "确认 (Enter)", Key: "Enter"},
				{Label: "↑", Key: "Up"},
				{Label: "↓", Key: "Down"},
				{Label: "取消 (Esc)", Key: "Escape"},
			},
		},
		{
			name:    "credential_prompt",
			status:  StatusNeedsAttention,
			reason:  "等待输入密码或凭据",
			pattern: regexp.MustCompile(`(?i)(password\s*:|passphrase.*:|enter api key|verification code|2fa code|one-time password)`),
			actions: []QuickAction{
				{Label: "取消 (Ctrl+C)", Key: "C-c"},
			},
		},
	}

	errorRules = []rule{
		{
			name:    "rate_limit",
			status:  StatusError,
			reason:  "触发 API 限流或配额不足",
			pattern: regexp.MustCompile(`(?i)(rate limit|429 too many requests|quota exceeded|insufficient_quota|credit balance is too low)`),
			actions: []QuickAction{
				{Label: "重试 (Enter)", Key: "Enter"},
				{Label: "中断 (Ctrl+C)", Key: "C-c"},
			},
		},
		{
			name:    "fatal_error",
			status:  StatusError,
			reason:  "检测到异常或错误退出",
			pattern: regexp.MustCompile(`(?i)(traceback \(most recent call last\):|^panic:|fatal error:|authentication failed|unauthorized \(401\)|invalid api key)`),
			actions: []QuickAction{
				{Label: "中断 (Ctrl+C)", Key: "C-c"},
			},
		},
	}

	knownShells = map[string]bool{
		"bash": true,
		"zsh":  true,
		"fish": true,
		"sh":   true,
		"dash": true,
		"tcsh": true,
		"ksh":  true,
	}
)

// StripANSI removes terminal escape sequences for cleaner pattern matching and LLM input.
func StripANSI(s string) string {
	return ansiRegex.ReplaceAllString(s, "")
}

// TailNonEmptyLines returns up to maxLines non-empty trimmed lines from the bottom of output.
func TailNonEmptyLines(output string, maxLines int) []string {
	clean := StripANSI(output)
	rawLines := strings.Split(clean, "\n")
	var nonEmpty []string
	for _, l := range rawLines {
		t := strings.TrimSpace(l)
		if t != "" {
			nonEmpty = append(nonEmpty, t)
		}
	}
	if len(nonEmpty) > maxLines {
		return nonEmpty[len(nonEmpty)-maxLines:]
	}
	return nonEmpty
}

// EvaluateRules performs fast, zero-cost heuristic classification of a pane's state.
func EvaluateRules(currentCmd string, output string, recentlyChanged bool, isQuiet bool) Assessment {
	tail := TailNonEmptyLines(output, 16)
	tailText := strings.Join(tail, "\n")

	// Check only the very bottom (last 8 non-empty lines) for interactive prompts
	// so old scrollback prompts don't cause false positives.
	bottom := tail
	if len(bottom) > 8 {
		bottom = bottom[len(bottom)-8:]
	}
	bottomText := strings.Join(bottom, "\n")

	// 1. Active spinner / explicit running indicator takes precedence over status-bar hints like "esc to cancel"
	if len(bottom) > 0 && spinnerRegex.MatchString(bottomText) {
		return Assessment{
			Status: StatusRunning,
			Reason: "任务执行中",
			Source: "rules",
		}
	}

	// 2. High-priority: explicit interactive prompts / approvals in bottom lines
	for _, r := range attentionRules {
		if r.pattern.MatchString(bottomText) {
			return Assessment{
				Status:           r.status,
				Reason:           r.reason,
				Source:           "rules",
				SuggestedActions: r.actions,
			}
		}
	}

	// 3. Recent terminal output -> running
	if recentlyChanged {
		return Assessment{
			Status: StatusRunning,
			Reason: "输出更新中",
			Source: "activity",
		}
	}

	// 3. Errors in recent output when pane is no longer actively streaming
	for _, r := range errorRules {
		if r.pattern.MatchString(tailText) {
			return Assessment{
				Status:           r.status,
				Reason:           r.reason,
				Source:           "rules",
				SuggestedActions: r.actions,
			}
		}
	}

	// 4. If foreground command is NOT a plain shell and output has gone quiet,
	// check if the last line looks like an open question or waiting prompt.
	cmdLower := strings.ToLower(strings.TrimSpace(currentCmd))
	isShell := knownShells[cmdLower]
	if !isShell && len(bottom) > 0 {
		lastLine := bottom[len(bottom)-1]
		if strings.HasSuffix(lastLine, "?") || strings.HasSuffix(lastLine, "？") {
			return Assessment{
				Status: StatusNeedsAttention,
				Reason: "进程静默且末行疑似提问",
				Source: "rules",
				SuggestedActions: []QuickAction{
					{Label: "确认 (Enter)", Key: "Enter"},
					{Label: "Yes (y)", Text: "y", Enter: true},
					{Label: "No (n)", Text: "n", Enter: true},
				},
			}
		}
		// Interactive agent input prompt (e.g. Claude Code / Codex / Antigravity / Aider waiting for next instruction).
		// Scan the bottom 8 non-empty lines because TUI agents render a footer/status bar below the input prompt.
		if isQuiet && hasWaitingInputPrompt(bottom, bottomText) {
			return Assessment{
				Status: StatusWaitingInput,
				Reason: "等待用户输入",
				Source: "rules",
			}
		}
	}

	// 5. Bare shell prompt or long quiet period -> idle
	if isShell && len(bottom) > 0 && shellPromptRegex.MatchString(bottom[len(bottom)-1]) {
		return Assessment{
			Status: StatusIdle,
			Reason: "Shell 空闲",
			Source: "rules",
		}
	}

	if isQuiet {
		return Assessment{
			Status: StatusIdle,
			Reason: "输出已静止",
			Source: "activity",
		}
	}

	return Assessment{
		Status: StatusRunning,
		Reason: "等待输出",
		Source: "activity",
	}
}

func hasWaitingInputPrompt(bottom []string, bottomText string) bool {
	if waitingInputHintRegex.MatchString(bottomText) {
		return true
	}
	for _, line := range bottom {
		if waitingInputLineRegex.MatchString(line) {
			return true
		}
	}
	return false
}
