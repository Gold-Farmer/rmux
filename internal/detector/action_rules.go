package detector

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync"
)

// ActionRule defines a user-configurable filter or direct-handling rule.
// Action values:
//   - "ignore": suppress intervention alerts for matching output
//   - "notify": force needs_attention with custom reason
//   - "reply":  automatically send ReplyText/ReplyKey to the pane (direct handling)
type ActionRule struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	Enabled      bool   `json:"enabled"`
	SessionRegex string `json:"session_regex,omitempty"`
	CommandRegex string `json:"command_regex,omitempty"`
	Pattern      string `json:"pattern"`
	Action       string `json:"action"` // "ignore", "notify", "reply"
	Reason       string `json:"reason,omitempty"`
	ReplyText    string `json:"reply_text,omitempty"`
	ReplyKey     string `json:"reply_key,omitempty"`
	ReplyEnter   bool   `json:"reply_enter,omitempty"`

	reSession *regexp.Regexp
	reCommand *regexp.Regexp
	rePattern *regexp.Regexp
}

func (r *ActionRule) compile() error {
	if r.Pattern == "" {
		return fmt.Errorf("rule %q: pattern is required", r.Name)
	}
	var err error
	if r.rePattern, err = regexp.Compile(r.Pattern); err != nil {
		return fmt.Errorf("rule %q pattern: %w", r.Name, err)
	}
	if r.SessionRegex != "" {
		if r.reSession, err = regexp.Compile(r.SessionRegex); err != nil {
			return fmt.Errorf("rule %q session_regex: %w", r.Name, err)
		}
	}
	if r.CommandRegex != "" {
		if r.reCommand, err = regexp.Compile(r.CommandRegex); err != nil {
			return fmt.Errorf("rule %q command_regex: %w", r.Name, err)
		}
	}
	switch r.Action {
	case "ignore", "notify", "reply":
	default:
		return fmt.Errorf("rule %q: unsupported action %q", r.Name, r.Action)
	}
	return nil
}

func (r *ActionRule) Matches(sessionName, currentCmd, text string) bool {
	if !r.Enabled || r.rePattern == nil {
		return false
	}
	if r.reSession != nil && !r.reSession.MatchString(sessionName) {
		return false
	}
	if r.reCommand != nil && !r.reCommand.MatchString(currentCmd) {
		return false
	}
	return r.rePattern.MatchString(text)
}

type autoReplyMatch struct {
	prompt     string
	lineBefore string
	count      int
	linesAfter int
}

func (r *ActionRule) lastMatch(text string) autoReplyMatch {
	if r.rePattern == nil {
		return autoReplyMatch{}
	}
	locs := r.rePattern.FindAllStringIndex(text, -1)
	if len(locs) == 0 {
		return autoReplyMatch{}
	}
	loc := locs[len(locs)-1]
	start := strings.LastIndexByte(text[:loc[0]], '\n') + 1
	end := len(text)
	if rel := strings.IndexByte(text[loc[1]:], '\n'); rel >= 0 {
		end = loc[1] + rel
	}
	lineBefore := ""
	if start > 0 {
		prevEnd := start - 1
		prevStart := strings.LastIndexByte(text[:prevEnd], '\n') + 1
		lineBefore = text[prevStart:prevEnd]
	}
	return autoReplyMatch{
		prompt:     text[start:end],
		lineBefore: lineBefore,
		count:      len(locs),
		linesAfter: strings.Count(text[end:], "\n"),
	}
}

// RuleStore manages dynamic filter & direct-action rules in memory (optionally backed by a JSON file).
type RuleStore struct {
	mu        sync.RWMutex
	persistMu sync.Mutex
	filePath  string
	rules     []*ActionRule
	onChange  func([]ActionRule) error
}

func (s *RuleStore) SetOnChange(fn func([]ActionRule) error) {
	s.mu.Lock()
	s.onChange = fn
	s.mu.Unlock()
}

// ReplaceAll replaces all in-memory rules from a persisted or replicated cluster snapshot
// without triggering onChange. Returns true if the effective rule list changed.
func (s *RuleStore) ReplaceAll(rules []ActionRule) bool {
	compiled := make([]*ActionRule, 0, len(rules))
	for _, r := range rules {
		rc := r
		if err := rc.compile(); err != nil {
			continue
		}
		compiled = append(compiled, &rc)
	}
	s.mu.Lock()
	changed := !rulesEqual(s.rules, compiled)
	s.rules = compiled
	s.mu.Unlock()
	return changed
}

func rulesEqual(a, b []*ActionRule) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].ID != b[i].ID ||
			a[i].Name != b[i].Name ||
			a[i].Enabled != b[i].Enabled ||
			a[i].SessionRegex != b[i].SessionRegex ||
			a[i].CommandRegex != b[i].CommandRegex ||
			a[i].Pattern != b[i].Pattern ||
			a[i].Action != b[i].Action ||
			a[i].Reason != b[i].Reason ||
			a[i].ReplyText != b[i].ReplyText ||
			a[i].ReplyKey != b[i].ReplyKey ||
			a[i].ReplyEnter != b[i].ReplyEnter {
			return false
		}
	}
	return true
}

func NewRuleStore(filePath string) (*RuleStore, error) {
	rs := &RuleStore{filePath: filePath}
	if filePath != "" {
		data, err := os.ReadFile(filePath)
		if err != nil {
			if !os.IsNotExist(err) {
				return nil, err
			}
		} else if len(data) > 0 {
			var list []*ActionRule
			if err := json.Unmarshal(data, &list); err != nil {
				return nil, fmt.Errorf("parse rules file %s: %w", filePath, err)
			}
			for _, r := range list {
				if err := r.compile(); err != nil {
					return nil, err
				}
			}
			rs.rules = list
		}
	}
	return rs, nil
}

func (s *RuleStore) List() []ActionRule {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]ActionRule, 0, len(s.rules))
	for _, r := range s.rules {
		out = append(out, *r)
	}
	return out
}

func (s *RuleStore) Upsert(rule ActionRule) error {
	if rule.ID == "" {
		return fmt.Errorf("rule id is required")
	}
	rCopy := rule
	if err := rCopy.compile(); err != nil {
		return err
	}
	s.persistMu.Lock()
	defer s.persistMu.Unlock()
	s.mu.Lock()
	prevRules := append([]*ActionRule(nil), s.rules...)
	replaced := false
	for i, existing := range s.rules {
		if existing.ID == rCopy.ID {
			s.rules[i] = &rCopy
			replaced = true
			break
		}
	}
	if !replaced {
		s.rules = append(s.rules, &rCopy)
	}
	err := s.persistLocked()
	cb := s.onChange
	var snap []ActionRule
	if err == nil && cb != nil {
		snap = make([]ActionRule, 0, len(s.rules))
		for _, r := range s.rules {
			snap = append(snap, *r)
		}
	}
	if err != nil {
		s.rules = prevRules
	}
	s.mu.Unlock()
	if err == nil && cb != nil {
		if cbErr := cb(snap); cbErr != nil {
			s.mu.Lock()
			s.rules = prevRules
			_ = s.persistLocked()
			s.mu.Unlock()
			return cbErr
		}
	}
	return err
}

func (s *RuleStore) Delete(id string) error {
	s.persistMu.Lock()
	defer s.persistMu.Unlock()
	s.mu.Lock()
	prevRules := append([]*ActionRule(nil), s.rules...)
	next := make([]*ActionRule, 0, len(s.rules))
	for _, r := range s.rules {
		if r.ID != id {
			next = append(next, r)
		}
	}
	s.rules = next
	err := s.persistLocked()
	cb := s.onChange
	var snap []ActionRule
	if err == nil && cb != nil {
		snap = make([]ActionRule, 0, len(s.rules))
		for _, r := range s.rules {
			snap = append(snap, *r)
		}
	}
	if err != nil {
		s.rules = prevRules
	}
	s.mu.Unlock()
	if err == nil && cb != nil {
		if cbErr := cb(snap); cbErr != nil {
			s.mu.Lock()
			s.rules = prevRules
			_ = s.persistLocked()
			s.mu.Unlock()
			return cbErr
		}
	}
	return err
}

func (s *RuleStore) Match(sessionName, currentCmd, text string) *ActionRule {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, r := range s.rules {
		if r.Matches(sessionName, currentCmd, text) {
			cp := *r
			return &cp
		}
	}
	return nil
}

func (s *RuleStore) persistLocked() error {
	if s.filePath == "" {
		return nil
	}
	data, err := json.MarshalIndent(s.rules, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(s.filePath, data, 0644)
}
