package aiusage

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCollect(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	write := func(name, body string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(body), 0700); err != nil {
			t.Fatal(err)
		}
		return path
	}
	write("codex", `#!/bin/sh
read -r msg
echo '{"id":1,"result":{}}'
read -r msg
read -r msg
echo '{"id":2,"result":{"account":{"type":"chatgpt","planType":"pro","email":"hidden@example.org"},"userId":"private-user"}}'
read -r msg
echo '{"id":3,"result":{"accountId":"private-id","rateLimits":{"primary":{"windowDurationMins":300,"usedPercent":2},"secondary":{"windowDurationMins":10080,"usedPercent":100,"resetsAt":1900000000}}}}'
`)
	write("agy", `#!/bin/sh
if [ "$1" = login ]; then echo "Signed in as Hidden@example.org (Google OAuth)."; exit; fi
echo '{"command":{"data":{"groups":[{"name":"A","buckets":[{"window":"weekly","remaining_fraction":0.6,"reset_time":"2030-01-01T00:00:00Z"},{"window":"5h","remaining_fraction":0.2}]},{"name":"B","buckets":[{"window":"weekly"}]}]}}}'
`)
	write("claude", `#!/bin/sh
echo '{"loggedIn":true,"email":"hidden@example.org","subscriptionType":"max"}'
`)
	status := write("status", `{"used_percentage":23,"resets_at":4102444800}`)
	config := write("accounts", `[{"provider":"codex","expires_on":"2030-01-02"},{"provider":"codex"},{"provider":"agy"},{"provider":"claude","status_file":"`+status+`"}]`)
	got := collect(config)
	if len(got) != 3 {
		t.Fatalf("account count %d", len(got))
	}
	raw, _ := json.Marshal(got)
	if strings.Contains(string(raw), "hidden") || strings.Contains(string(raw), "private") || strings.Contains(string(raw), dir) {
		t.Fatal("private fields in metrics")
	}
	if got[0].Expires != "2030-01-02" || len(got[0].Weekly) != 1 || *got[0].Weekly[0].Remaining != 0 || got[0].Weekly[0].Reset != 1900000000 {
		t.Fatal(got[0])
	}
	if len(got[1].Weekly) != 2 || *got[1].Weekly[0].Remaining != 60 || got[1].Weekly[0].Reset != 1893456000 || got[1].Weekly[1].Remaining != nil {
		t.Fatal(got[1])
	}
	if len(got[2].Weekly) != 1 || *got[2].Weekly[0].Remaining != 77 {
		t.Fatal(got[2])
	}
	write("status", `{"used_percentage":23,"resets_at":1}`)
	expired := probe(Profile{Provider: "claude", StatusFile: status})
	s := Merge(map[string]Snapshot{"test": Local([]Account{expired})}, "", time.Now())
	if l := s.Providers[0].Accounts[0].Limits[0]; l.Status != "awaiting_refresh" || l.Remaining != nil {
		t.Fatal("stale usage")
	}
}

func TestUnavailable(t *testing.T) {
	t.Setenv("RTMUX_AI_ACCOUNTS", "")
	if new(Collector).Sample()[0].Error != "disabled" {
		t.Fatal("default should be disabled")
	}
	t.Setenv("PATH", t.TempDir())
	if a := probe(Profile{Provider: "codex"}); a.Key != "" || a.Error == "" {
		t.Fatal(a)
	}
}
