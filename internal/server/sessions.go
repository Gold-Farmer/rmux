package server

import (
	"net/http"
	"path"
	"slices"
	"sort"
	"strings"

	"github.com/Gold-Farmer/rmux/internal/aiusage"
	"github.com/Gold-Farmer/rmux/internal/hub"
)

type sessionAgent struct {
	Provider  string   `json:"provider"`
	AccountID *string  `json:"account_id"`
	Label     *string  `json:"account_label"`
	PaneIDs   []string `json:"pane_ids"`
}
type sessionKey struct {
	Node   string `json:"node"`
	Socket string `json:"socket_name"`
	Name   string `json:"session_name"`
}
type sessionInfo struct {
	sessionKey
	PaneIDs []string       `json:"pane_ids"`
	Agents  []sessionAgent `json:"agents"`
}

func paneProvider(command string) string {
	switch strings.ToLower(path.Base(command)) {
	case "codex", "codex-cli":
		return "codex"
	case "claude", "claude-code", "claudecode":
		return "claude"
	case "agy", "antigravity":
		return "agy"
	}
	return ""
}

func (s *sessionInfo) matches(provider, account string) bool {
	if provider == "" && account == "" {
		return true
	}
	return slices.ContainsFunc(s.Agents, func(a sessionAgent) bool {
		return (provider == "" || a.Provider == provider) && (account == "" || a.AccountID != nil && *a.AccountID == account)
	})
}

func sessionList(panes []hub.AggregatedPane, snapshot aiusage.Snapshot, node, provider string) []*sessionInfo {
	type loginKey struct{ node, provider string }
	logins := map[loginKey]aiusage.Login{}
	for _, p := range snapshot.Providers {
		for _, a := range p.Accounts {
			for _, n := range a.Nodes {
				logins[loginKey{n, p.Name}] = a
			}
		}
	}
	sessions := map[sessionKey]*sessionInfo{}
	for _, pane := range panes {
		if pane.SessionName == "" || node != "" && pane.Node != node {
			continue
		}
		key := sessionKey{pane.Node, pane.SocketName, pane.SessionName}
		if key.Socket == "" {
			key.Socket = "default"
		}
		s := sessions[key]
		if s == nil {
			s = &sessionInfo{sessionKey: key, Agents: []sessionAgent{}}
			sessions[key] = s
		}
		s.PaneIDs = append(s.PaneIDs, pane.PaneID)
		ai := paneProvider(pane.CurrentCommand)
		if ai == "" {
			continue
		}
		idx := slices.IndexFunc(s.Agents, func(a sessionAgent) bool { return a.Provider == ai })
		if idx < 0 {
			agent := sessionAgent{Provider: ai}
			if login, ok := logins[loginKey{pane.Node, ai}]; ok {
				agent.AccountID = &login.ID
				agent.Label = login.Label
			}
			idx = len(s.Agents)
			s.Agents = append(s.Agents, agent)
		}
		s.Agents[idx].PaneIDs = append(s.Agents[idx].PaneIDs, pane.PaneID)
	}
	result := []*sessionInfo{}
	for _, s := range sessions {
		if !s.matches(provider, "") {
			continue
		}
		sort.Strings(s.PaneIDs)
		for i := range s.Agents {
			sort.Strings(s.Agents[i].PaneIDs)
		}
		sort.Slice(s.Agents, func(i, j int) bool { return s.Agents[i].Provider < s.Agents[j].Provider })
		result = append(result, s)
	}
	sort.Slice(result, func(i, j int) bool {
		a, b := result[i], result[j]
		if a.Node != b.Node {
			return a.Node < b.Node
		}
		if a.Socket != b.Socket {
			return a.Socket < b.Socket
		}
		return a.Name < b.Name
	})
	return result
}

func (s *Server) handleListSessions(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	q := r.URL.Query()
	scope, provider, ok := accountQuery(q)
	node, account := q.Get("node"), q.Get("account_id")
	if !ok || q.Has("node") && (node == "" || len(q["node"]) != 1) || q.Has("account_id") && (account == "" || len(q["account_id"]) != 1) {
		writeJSON(w, 400, map[string]string{"error": "invalid session filter"})
		return
	}
	var panes []hub.AggregatedPane
	if scope == "local" {
		panes = s.hub.LocalSnapshot()
	} else {
		s.touchHub(r)
		panes = s.hub.Snapshot()
	}
	// Resolve all providers before filtering to keep mixed sessions intact.
	snapshot := s.accountSnapshot(r.Context(), scope, "")
	// Missing quota or expiry does not prevent session attribution.
	issues := []aiusage.Issue{}
	for _, issue := range snapshot.Issues {
		if node != "" && issue.Node != node {
			continue
		}
		// Missing logins are reported below, once per affected node/provider.
		switch issue.Code {
		case "usage_stale", "usage_unavailable", "expiry_conflict":
			continue
		}
		issues = append(issues, issue)
	}
	if scope != "local" {
		for _, p := range s.hub.ListPeers() {
			if !p.Connected && (node == "" || node == p.Name) {
				issues = append(issues, aiusage.Issue{Node: p.Name, Code: "panes_unavailable"})
			}
		}
	}
	sessions := sessionList(panes, snapshot, node, provider)
	missing := map[[2]string]bool{}
	for _, session := range sessions {
		for _, a := range session.Agents {
			key := [2]string{session.Node, a.Provider}
			if a.AccountID == nil && !missing[key] {
				missing[key] = true
				issues = append(issues, aiusage.Issue{Node: session.Node, Provider: &a.Provider, Code: "missing_identity"})
			}
		}
	}
	if account != "" {
		sessions = slices.DeleteFunc(sessions, func(s *sessionInfo) bool { return !s.matches(provider, account) })
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"schema_version": 1, "generated_at": snapshot.Generated, "partial": len(issues) > 0,
		"issues": issues, "session_count": len(sessions), "sessions": sessions,
	})
}
