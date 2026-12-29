// Package aiusage collects opt-in account summaries using installed CLI tools.
package aiusage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type Profile struct {
	Provider   string `json:"provider"`
	Ref        string `json:"account_ref"`
	Label      string `json:"label"`
	Home       string `json:"home"`
	Expires    string `json:"expires_on"`
	StatusFile string `json:"status_file"`
}
type Weekly struct {
	ID        string
	Group     string   `json:"group,omitempty"`
	Remaining *float64 `json:"remaining_percent,omitempty"`
	Reset     int64    `json:"resets_at,omitempty"`
}
type Account struct {
	Provider string `json:"provider"`
	Label    string `json:"label,omitempty"`
	Source   string
	Key      string   `json:"key,omitempty"`
	Plan     string   `json:"plan,omitempty"`
	Expires  string   `json:"expires_on,omitempty"`
	Weekly   []Weekly `json:"weekly,omitempty"`
	Checked  int64    `json:"checked_at"`
	Error    string   `json:"error,omitempty"`
}
type Collector struct {
	mu       sync.Mutex
	next     time.Time
	accounts []Account
	running  bool
}

// Sample starts a background refresh without blocking a request on the CLI.
func (c *Collector) Sample() []Account {
	source := os.Getenv("RTMUX_AI_ACCOUNTS")
	if source == "" {
		return []Account{{Error: "disabled"}}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.running && time.Now().After(c.next) {
		c.running = true
		go func() {
			accounts := collect(source)
			c.mu.Lock()
			defer c.mu.Unlock()
			c.accounts = accounts
			c.next = time.Now().Add(5 * time.Minute)
			c.running = false
		}()
	}
	if c.accounts == nil {
		return []Account{{Error: "collecting"}}
	}
	return c.accounts
}

func readJSON(path string, dest any) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return json.NewDecoder(io.LimitReader(f, 1<<20)).Decode(dest)
}

func collect(source string) []Account {
	profiles := []Profile{{Provider: "codex"}, {Provider: "claude"}, {Provider: "agy"}}
	if source != "auto" {
		profiles = nil
		if readJSON(source, &profiles) != nil || len(profiles) > 32 {
			return []Account{{Error: "invalid_config"}}
		}
	}
	accounts := []Account{}
	seen := map[string]bool{}
	for _, p := range profiles {
		_, dateErr := time.Parse("2006-01-02", p.Expires)
		if !ValidProvider(p.Provider) || (p.Home != "" && !filepath.IsAbs(p.Home)) ||
			(p.StatusFile != "" && !filepath.IsAbs(p.StatusFile)) || (p.Expires != "" && dateErr != nil) {
			return []Account{{Error: "invalid_config"}}
		}
		if source == "auto" {
			if _, err := exec.LookPath(p.Provider); err != nil {
				continue
			}
		}
		a := probe(p)
		if a.Key != "" && seen[a.Key] {
			continue
		}
		seen[a.Key] = true
		accounts = append(accounts, a)
	}
	return accounts
}

func probe(p Profile) Account {
	a := Account{Provider: p.Provider, Label: p.Label, Error: "usage_unavailable", Checked: time.Now().Unix()}
	a.Expires = p.Expires
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var identity string
	switch p.Provider {
	case "codex":
		identity = codex(ctx, p, &a)
	case "claude":
		identity = claude(ctx, p, &a)
	case "agy":
		identity = agy(ctx, p, &a)
	}
	if a.Error == "ambiguous_login" {
		return a
	}
	a.Source = "provider"
	if identity == "" && a.Error == "" && strings.TrimSpace(p.Ref) != "" {
		identity = strings.TrimSpace(p.Ref)
		a.Source = "manual"
	}
	if identity != "" {
		sum := sha256.Sum256([]byte(p.Provider + "\x00" + a.Source + "\x00" + identity))
		a.Key = fmt.Sprintf("%x", sum[:12])
		a.Error = ""
	}
	return a
}

func command(ctx context.Context, p Profile, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, p.Provider, args...)
	cmd.Dir = os.TempDir()
	cmd.WaitDelay = time.Second
	if p.Home != "" {
		key := map[string]string{"codex": "CODEX_HOME", "claude": "CLAUDE_CONFIG_DIR", "agy": "HOME"}[p.Provider]
		cmd.Env = append(os.Environ(), key+"="+p.Home)
	}
	return cmd
}

func weekly(group string, used *float64, reset int64) Weekly {
	w := Weekly{Group: group, Reset: reset}
	if used != nil && *used >= 0 && *used <= 100 {
		n := 100 - *used
		w.Remaining = &n
	}
	return w
}

func claude(ctx context.Context, p Profile, a *Account) string {
	var status struct {
		LoggedIn                bool
		Email, SubscriptionType string
	}
	out, err := command(ctx, p, "auth", "status", "--json").Output()
	if err != nil || json.Unmarshal(out, &status) != nil || !status.LoggedIn || status.Email == "" {
		return ""
	}
	a.Plan = status.SubscriptionType
	// Optional Claude Code status line snapshot, containing only seven_day.
	var q struct {
		Used  *float64 `json:"used_percentage"`
		Reset int64    `json:"resets_at"`
	}
	if filepath.IsAbs(p.StatusFile) {
		// Check the timestamp before reading so a concurrent replacement
		// cannot make old usage look newer than it is.
		if info, err := os.Stat(p.StatusFile); err == nil && info.Mode().IsRegular() &&
			readJSON(p.StatusFile, &q) == nil && (q.Used != nil || q.Reset > 0) {
			a.Weekly = []Weekly{weekly("", q.Used, q.Reset)}
			a.Checked = info.ModTime().Unix()
		}
	}
	return strings.ToLower(strings.TrimSpace(status.Email))
}

func agyLogin(ctx context.Context, p Profile) string {
	out, err := command(ctx, p, "login", "--status").Output()
	if err != nil {
		return ""
	}
	text, ok := strings.CutPrefix(strings.TrimSpace(string(out)), "Signed in as ")
	if !ok {
		return ""
	}
	email, _, _ := strings.Cut(text, " ")
	if !strings.Contains(email, "@") {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(email))
}

func agy(ctx context.Context, p Profile, a *Account) string {
	var result struct {
		Command struct {
			Data struct {
				Groups []struct {
					Name    string
					Buckets []struct {
						ID        string
						Window    string
						Remaining *float64 `json:"remaining_fraction"`
						Reset     string   `json:"reset_time"`
					}
				}
			}
		}
	}
	before := agyLogin(ctx, p)
	out, err := command(ctx, p, "usage", "--json").Output()
	after := agyLogin(ctx, p)
	if before != after {
		a.Error = "ambiguous_login"
		return ""
	}
	if err != nil || json.Unmarshal(out, &result) != nil || len(result.Command.Data.Groups) == 0 {
		return before
	}
	a.Error = ""
	for _, group := range result.Command.Data.Groups {
		for _, b := range group.Buckets {
			if b.Window != "weekly" {
				continue
			}
			w := Weekly{ID: b.ID, Group: group.Name}
			if w.ID == "" {
				w.ID = group.Name
			}
			if b.Remaining != nil && *b.Remaining >= 0 && *b.Remaining <= 1 {
				n := *b.Remaining * 100
				w.Remaining = &n
			}
			if t, err := time.Parse(time.RFC3339, b.Reset); err == nil {
				w.Reset = t.Unix()
			}
			a.Weekly = append(a.Weekly, w)
		}
	}
	return before
}
