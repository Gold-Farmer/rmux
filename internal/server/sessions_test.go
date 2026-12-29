package server

import (
	"encoding/json"
	"net/http"
	"slices"
	"testing"

	"github.com/Gold-Farmer/rmux/internal/aiusage"
	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/hub"
	"github.com/Gold-Farmer/rmux/internal/tmux"
)

func TestSessionAttribution(t *testing.T) {
	pane := func(node, socket, id, command string) hub.AggregatedPane {
		return hub.AggregatedPane{Node: node, PaneState: detector.PaneState{Pane: tmux.Pane{SocketName: socket, SessionName: "codex-work", PaneID: id, CurrentCommand: command}}}
	}
	panes := []hub.AggregatedPane{
		pane("a", "", "%1", "/usr/bin/codex"), pane("a", "default", "%2", "claude"), pane("a", "", "%3", "codex"),
		pane("a", "second", "second:%0", "fish"), pane("b", "", "@b/%0", "codex"), pane("c", "", "@c/%0", "agy"),
	}
	snapshot := aiusage.Snapshot{Providers: []aiusage.Provider{
		{Name: "codex", Accounts: []aiusage.Login{{ID: "one", Nodes: []string{"a"}}, {ID: "two", Nodes: []string{"b"}}}},
		{Name: "claude", Accounts: []aiusage.Login{{ID: "three", Nodes: []string{"a"}}}},
	}}
	all := sessionList(panes, snapshot, "", "")
	if len(all) != 4 || len(all[1].Agents) != 0 || all[3].Agents[0].AccountID != nil {
		t.Fatal("incorrect grouping or guessed identity")
	}
	mixed := all[0]
	if len(mixed.Agents) != 2 || !slices.Equal(mixed.Agents[1].PaneIDs, []string{"%1", "%3"}) || !mixed.matches("codex", "one") || mixed.matches("codex", "three") {
		t.Fatal(mixed)
	}
	if got := sessionList(panes, snapshot, "b", "codex"); len(got) != 1 || !got[0].matches("", "two") {
		t.Fatal(got)
	}
	if got := sessionList(panes, snapshot, "a", "claude"); len(got) != 1 || len(got[0].PaneIDs) != 3 {
		t.Fatal(got)
	}
}

func TestListSessionsHTTP(t *testing.T) {
	t.Setenv("RTMUX_AI_ACCOUNTS", "")
	_, _, ts := newTestServer(t, "hub", "secret")
	for _, tc := range []struct {
		query  string
		status int
	}{
		{"", 401}, {"?provider=bad", 400}, {"?scope=local&node=a&node=b", 400}, {"?account_id=", 400}, {"?scope=local&provider=agy&account_id=abc", 200},
	} {
		req, _ := http.NewRequest("GET", ts.URL+"/api/sessions"+tc.query, nil)
		if tc.status != 401 {
			req.Header.Set("Authorization", "Bearer secret")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != tc.status {
			t.Fatalf("%q got %d", tc.query, resp.StatusCode)
		}
		if tc.status == 200 {
			var body struct {
				Sessions []sessionInfo
				Partial  bool
			}
			if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || body.Sessions == nil || !body.Partial {
				t.Fatal(body, err)
			}
		}
	}
}
