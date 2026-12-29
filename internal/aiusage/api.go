package aiusage

import (
	"slices"
	"sort"
	"time"
)

var providers = []string{"codex", "claude", "agy"}

func ValidProvider(name string) bool { return slices.Contains(providers, name) }

type Snapshot struct {
	Version   int        `json:"schema_version"`
	Generated time.Time  `json:"generated_at"`
	Partial   bool       `json:"partial"`
	NodeCount int        `json:"node_count"`
	Count     int        `json:"account_count"`
	Unknown   int        `json:"unidentified_count"`
	Providers []Provider `json:"providers"`
	Issues    []Issue    `json:"issues"`
}
type Provider struct {
	Name     string    `json:"provider"`
	Count    int       `json:"account_count"`
	Accounts []Login   `json:"accounts"`
	Unknown  []Unknown `json:"unidentified"`
}
type Login struct {
	ID           string   `json:"account_id"`
	Source       string   `json:"identity_source"`
	Label        *string  `json:"label"`
	Plan         *string  `json:"plan"`
	Nodes        []string `json:"nodes"`
	Expires      *string  `json:"subscription_expires_on"`
	ExpirySource *string  `json:"expiry_source"`
	Limits       []Limit  `json:"weekly_limits"`
}
type Unknown struct {
	Node   string  `json:"node"`
	Reason string  `json:"reason"`
	Limits []Limit `json:"weekly_limits"`
}
type Limit struct {
	ID        string     `json:"group_id"`
	Name      *string    `json:"group_name"`
	Remaining *float64   `json:"remaining_percent"`
	Reset     *time.Time `json:"resets_at"`
	Observed  time.Time  `json:"observed_at"`
	Node      string     `json:"source_node"`
	Status    string     `json:"status"`
}
type Issue struct {
	Node     string  `json:"node"`
	Provider *string `json:"provider"`
	Code     string  `json:"code"`
}

func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// Local converts private CLI observations into the same input used for peers.
func Local(samples []Account) Snapshot {
	s := Snapshot{Version: 1, NodeCount: 1}
	for _, a := range samples {
		if a.Error != "" {
			s.Issues = append(s.Issues, Issue{Provider: optional(a.Provider), Code: a.Error})
			continue
		}
		limits := []Limit{}
		for _, w := range a.Weekly {
			l := Limit{ID: w.ID, Name: optional(w.Group), Remaining: w.Remaining, Observed: time.Unix(a.Checked, 0).UTC()}
			if w.Reset > 0 {
				t := time.Unix(w.Reset, 0).UTC()
				l.Reset = &t
			}
			limits = append(limits, l)
		}
		p := Provider{Name: a.Provider}
		if a.Key == "" {
			p.Unknown = []Unknown{{Reason: "missing_identity", Limits: limits}}
		} else {
			row := Login{ID: a.Key, Source: a.Source, Label: optional(a.Label), Plan: optional(a.Plan), Expires: optional(a.Expires), Limits: limits}
			if a.Expires != "" {
				row.ExpirySource = optional("manual")
			}
			p.Accounts = []Login{row}
		}
		s.Providers = append(s.Providers, p)
	}
	return s
}

func (s *Snapshot) issue(node, provider, code string) {
	for _, i := range s.Issues {
		if i.Node == node && i.Code == code && ((i.Provider == nil && provider == "") || (i.Provider != nil && *i.Provider == provider)) {
			return
		}
	}
	s.Issues = append(s.Issues, Issue{Node: node, Provider: optional(provider), Code: code})
}

// Merge takes only local snapshots. The map key is authoritative for node
// ownership, even if a peer supplies different names in its response.
func Merge(inputs map[string]Snapshot, filter string, now time.Time) Snapshot {
	out := Snapshot{Version: 1, Generated: now.UTC(), NodeCount: len(inputs), Providers: []Provider{}, Issues: []Issue{}}
	names := make([]string, 0, len(inputs))
	for node := range inputs {
		names = append(names, node)
	}
	sort.Strings(names)
	for _, node := range names {
		for _, i := range inputs[node].Issues {
			name := ""
			if i.Provider != nil {
				name = *i.Provider
			}
			if filter == "" || name == "" || name == filter {
				out.issue(node, name, i.Code)
			}
		}
	}
	for _, name := range providers {
		if filter != "" && name != filter {
			continue
		}
		p := Provider{Name: name, Accounts: []Login{}, Unknown: []Unknown{}}
		logins := map[string]*Login{}
		conflicts := map[string]bool{}
		for _, node := range names {
			var rows []Login
			var unknown []Unknown
			for _, src := range inputs[node].Providers {
				if src.Name == name {
					rows = append(rows, src.Accounts...)
					unknown = append(unknown, src.Unknown...)
				}
			}
			if len(rows)+len(unknown) > 1 {
				out.issue(node, name, "ambiguous_login")
				continue
			}
			if len(unknown) == 1 {
				u := Unknown{Node: node, Reason: "missing_identity", Limits: []Limit{}}
				u.Limits = out.mergeLimits(nil, unknown[0].Limits, node, name)
				p.Unknown = append(p.Unknown, u)
				continue
			}
			if len(rows) == 0 {
				continue
			}
			row := rows[0]
			if row.ID == "" {
				out.issue(node, name, "ambiguous_login")
				continue
			}
			dst := logins[row.ID]
			if dst == nil {
				dst = &Login{ID: row.ID, Source: row.Source}
				logins[row.ID] = dst
			}
			dst.Nodes = append(dst.Nodes, node)
			if dst.Plan == nil {
				dst.Plan = row.Plan
			}
			if dst.Label == nil {
				dst.Label = row.Label
			}
			if row.Expires != nil && !conflicts[row.ID] {
				if dst.Expires != nil && *dst.Expires != *row.Expires {
					conflicts[row.ID] = true
					dst.Expires, dst.ExpirySource = nil, nil
					out.issue(node, name, "expiry_conflict")
				} else {
					dst.Expires, dst.ExpirySource = row.Expires, row.ExpirySource
				}
			}
			dst.Limits = out.mergeLimits(dst.Limits, row.Limits, node, name)
		}
		for _, a := range logins {
			p.Accounts = append(p.Accounts, *a)
		}
		sort.Slice(p.Accounts, func(i, j int) bool { return p.Accounts[i].ID < p.Accounts[j].ID })
		p.Count = len(p.Accounts)
		if p.Count+len(p.Unknown) > 0 {
			out.Providers = append(out.Providers, p)
		}
		out.Count += p.Count
		out.Unknown += len(p.Unknown)
	}
	out.Partial = len(out.Issues) > 0 || out.Unknown > 0
	return out
}

func (s *Snapshot) mergeLimits(current, incoming []Limit, node, provider string) []Limit {
	best := map[string]Limit{}
	for _, l := range current {
		best[l.ID] = l
	}
	if len(incoming) == 0 {
		s.issue(node, provider, "usage_unavailable")
	}
	for _, l := range incoming {
		l.Node = node
		l.Status = "fresh"
		switch {
		case l.Reset != nil && !l.Reset.After(s.Generated):
			l.Status = "awaiting_refresh"
		case s.Generated.Sub(l.Observed) > 10*time.Minute || l.Observed.After(s.Generated.Add(time.Minute)):
			l.Status = "stale"
		case l.Remaining == nil || *l.Remaining < 0 || *l.Remaining > 100:
			l.Status = "unavailable"
		}
		if l.Status != "fresh" {
			l.Remaining = nil
			if l.Status == "unavailable" {
				s.issue(node, provider, "usage_unavailable")
			} else {
				s.issue(node, provider, "usage_stale")
			}
		}
		prev, ok := best[l.ID]
		fresh, priorFresh := l.Status == "fresh", prev.Status == "fresh"
		if !ok || fresh && !priorFresh || fresh == priorFresh && l.Observed.After(prev.Observed) {
			best[l.ID] = l
		}
	}
	result := make([]Limit, 0, len(best))
	for _, l := range best {
		result = append(result, l)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}
