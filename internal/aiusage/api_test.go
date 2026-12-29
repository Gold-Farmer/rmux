package aiusage

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestMerge(t *testing.T) {
	now := time.Unix(2000000000, 0)
	sample := func(provider, id string, pct float64, age int64) Account {
		return Account{Provider: provider, Key: id, Source: "provider", Label: "same", Checked: now.Unix() - age, Weekly: []Weekly{{ID: "default", Remaining: &pct}}}
	}
	a := sample("codex", "A", 90, 120)
	b := sample("codex", "A", 0, 60)
	a.Expires = "2028-01-01"
	b.Expires = "2029-01-01"
	other := sample("codex", "B", 50, 0)
	other.Weekly[0].Reset = now.Unix()
	agy := sample("agy", "", 65, 601)
	inputs := map[string]Snapshot{
		"b": Local([]Account{b, agy}),
		"a": Local([]Account{a, sample("claude", "A", 15, 0)}),
		"c": Local([]Account{other}),
	}
	s := Merge(inputs, "", now)
	if s.Count != 3 || !s.Partial || s.Unknown != 1 || len(s.Providers) != 3 || s.NodeCount != 3 {
		t.Fatal(s)
	}
	codex := s.Providers[0].Accounts
	if !slices.Equal(codex[0].Nodes, []string{"a", "b"}) || codex[0].Expires != nil || codex[0].Limits[0].Node != "b" || *codex[0].Limits[0].Remaining != 0 {
		t.Fatal(codex)
	}
	if codex[1].Limits[0].Status != "awaiting_refresh" || codex[1].Limits[0].Remaining != nil || s.Providers[2].Unknown[0].Limits[0].Status != "stale" {
		t.Fatal(s)
	}
	raw, _ := json.Marshal(s)
	if !strings.Contains(string(raw), `"remaining_percent":0`) || !strings.Contains(string(raw), `"remaining_percent":null`) {
		t.Fatal(string(raw))
	}
	only := Merge(inputs, "claude", now)
	if only.Count != 1 || only.Partial || len(only.Providers) != 1 {
		t.Fatal(only)
	}
}

func TestGroupSelection(t *testing.T) {
	now := time.Now()
	pct := 24.0
	one := Account{Provider: "agy", Key: "id", Checked: now.Unix() - 1, Weekly: []Weekly{{ID: "first", Remaining: &pct}, {ID: "second"}}}
	two := one
	two.Checked++
	two.Weekly = []Weekly{{ID: "first"}, {ID: "second", Remaining: &pct}}
	s := Merge(map[string]Snapshot{"a": Local([]Account{one}), "b": Local([]Account{two})}, "", now)
	ls := s.Providers[0].Accounts[0].Limits
	if len(ls) != 2 || ls[0].Node != "a" || ls[1].Node != "b" {
		t.Fatal(ls)
	}
	two.Key = "other"
	s = Merge(map[string]Snapshot{"a": Local([]Account{one, two})}, "", now)
	if s.Count != 0 || s.Issues[0].Code != "ambiguous_login" {
		t.Fatal(s)
	}
}

func TestAGYIdentity(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	t.Setenv("STATE", filepath.Join(dir, "state"))
	script := `#!/bin/sh
if [ "$1" = login ]; then
 if [ -e "$STATE" ]; then echo "Signed in as $SECOND (Google OAuth)."; else echo "Signed in as $FIRST (Google OAuth)."; fi
else
 : > "$STATE"
 echo '{"command":{"data":{"groups":[{"name":"A","buckets":[{"id":"a-weekly","window":"weekly","remaining_fraction":1}]}]}}}'
fi`
	if err := os.WriteFile(filepath.Join(dir, "agy"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FIRST", "Me@example.org")
	t.Setenv("SECOND", "me@example.org")
	p := Profile{Provider: "agy", Label: "test"}
	a := probe(p)
	if a.Source != "provider" || a.Key == "" || a.Weekly[0].ID != "a-weekly" || probe(p).Key != a.Key {
		t.Fatal(a)
	}
	os.Remove(os.Getenv("STATE"))
	t.Setenv("SECOND", "other@example.org")
	if changed := probe(p); changed.Error != "ambiguous_login" || len(changed.Weekly) != 0 {
		t.Fatal(changed)
	}
	if probe(p).Key == a.Key {
		t.Fatal("same label merged distinct logins")
	}
	t.Setenv("SECOND", "")
	if unknown := probe(p); unknown.Key != "" || len(unknown.Weekly) != 1 {
		t.Fatal(unknown)
	}
	p.Ref = "team"
	if manual := probe(p); manual.Source != "manual" || manual.Key == "" {
		t.Fatal(manual)
	}
}
