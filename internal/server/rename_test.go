package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/hub"
	"github.com/Gold-Farmer/rmux/internal/tmux"
	"github.com/gorilla/websocket"
)

func TestRenameSessionThroughHub(t *testing.T) {
	bin, err := exec.LookPath("tmux")
	if err != nil {
		t.Skip("tmux not installed")
	}
	t.Setenv("TMUX", "")
	socket := filepath.Join(t.TempDir(), "work")
	run := func(args ...string) string {
		t.Helper()
		out, err := exec.Command(bin, append([]string{"-S", socket, "-f", "/dev/null"}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return strings.TrimSpace(string(out))
	}
	pane := run("new-session", "-d", "-s", "dev-main", "-P", "-F", "#{pane_id}", "/bin/sh", "-c", `while read line; do for i in 1 2 3 4 5; do echo "received-$line"; sleep 0.1; done; done`)
	defer run("kill-server")
	run("new-session", "-d", "-s", "taken", "sleep 90")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	worker, _, peer := newTestServer(t, "worker", "test")
	worker.mgr = tmux.NewServerManager(bin, "", socket)
	worker.mgr.DiscoverAndSync(ctx)
	defer worker.mgr.CloseAll()
	_, agg, ts := newTestServer(t, "hub", "test")
	if err := agg.Start(ctx, []hub.PeerConfig{{Name: "gpu", BaseURL: peer.URL, Token: "test"}}); err != nil {
		t.Fatal(err)
	}
	post := func(name, next, sock, token string, want int) {
		t.Helper()
		body, _ := json.Marshal(map[string]string{"old_name": name, "name": next, "socket": sock, "node": "gpu"})
		req, err := http.NewRequest("POST", ts.URL+"/api/sessions/rename", strings.NewReader(string(body)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		data, _ := io.ReadAll(response.Body)
		if want == http.StatusOK {
			var reply struct {
				OK   bool
				Name string
			}
			if json.Unmarshal(data, &reply) != nil || !reply.OK || reply.Name != next {
				t.Fatalf("unexpected rename response: %s", data)
			}
		}
		if response.StatusCode != want {
			t.Fatalf("rename %q to %q: %d %s", name, next, response.StatusCode, data)
		}
	}
	post("dev-main", "other", "work", "wrong", 401)
	post("dev", "other", "work", "test", 400)
	post("dev-main", "other", "default", "test", 400)
	for _, invalid := range []string{"taken", "bad.name", "bad:name", "   ", "dev-main"} {
		post("dev-main", invalid, "work", "test", 400)
	}
	worker.mgr.SyncSessionsPerSocket(ctx, map[string][]string{"work": {"dev-main"}})
	endpoint := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws/terminal?target=" + url.QueryEscape("@gpu/"+tmux.QualifyPaneID("work", pane))
	ws, resp, err := websocket.DefaultDialer.Dial(endpoint, http.Header{"Authorization": {"Bearer test"}})
	if err != nil {
		if resp != nil {
			data, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			t.Fatalf("%v: %s %s", err, resp.Status, data)
		}
		t.Fatal(err)
	}
	defer ws.Close()
	checkStream := func(marker string) {
		t.Helper()
		if err := ws.WriteMessage(websocket.BinaryMessage, []byte(marker+"\r")); err != nil {
			t.Fatal(err)
		}
		ws.SetReadDeadline(time.Now().Add(4 * time.Second))
		var output strings.Builder
		for !strings.Contains(output.String(), "received-"+marker) {
			_, data, err := ws.ReadMessage()
			if err != nil {
				t.Fatalf("%s: %v, output: %q", marker, err, output.String())
			}
			output.Write(data)
		}
	}
	checkStream("before")
	post("dev-main", "开发 team", "work", "test", 200)
	worker.mgr.SyncSessionsPerSocket(ctx, map[string][]string{"work": {"开发 team"}})
	checkStream("after")
	if got := run("display-message", "-p", "-t", pane, "#{session_name} #{pane_id}"); got != "开发 team "+pane {
		t.Fatalf("renamed pane: %q", got)
	}
}
