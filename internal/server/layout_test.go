package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Gold-Farmer/rmux/internal/tmux"
)

func TestLayoutRejectsInvalidInput(t *testing.T) {
	for _, tc := range []struct {
		operation, body string
		status          int
	}{
		{"split", `{"axis":"diagonal","percent":50}`, 400},
		{"split", `{"axis":"horizontal","percent":0}`, 400},
		{"resize", `{"cols":1,"rows":24}`, 400},
		{"resize", `{"cols":80,"rows":1001}`, 400},
		{"split", `{`, 400},
		{"unknown", `{}`, 404},
	} {
		t.Run(tc.operation+tc.body, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/", strings.NewReader(tc.body))
			r.SetPathValue("id", "%1")
			r.SetPathValue("operation", tc.operation)
			w := httptest.NewRecorder()
			(&Server{}).handlePaneLayout(w, r)
			if w.Code != tc.status {
				t.Fatalf("status %d, want %d", w.Code, tc.status)
			}
		})
	}
}

func TestLayoutSplitAndResize(t *testing.T) {
	bin, err := exec.LookPath("tmux")
	if err != nil {
		t.Skip("tmux not installed")
	}
	socket := filepath.Join(t.TempDir(), "work")
	run := func(args ...string) string {
		t.Helper()
		out, err := exec.Command(bin, append([]string{"-S", socket, "-f", "/dev/null"}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return strings.TrimSpace(string(out))
	}
	id := run("new-session", "-d", "-x", "120", "-y", "40", "-P", "-F", "#{pane_id}", "sleep 60")
	defer run("kill-server")
	mgr := tmux.NewServerManager(bin, "", socket)
	mgr.DiscoverAndSync(t.Context())
	s := &Server{mgr: mgr}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/panes/{id}/{operation}", s.handlePaneLayout)
	post := func(target, op, body string, status int) string {
		t.Helper()
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("POST", "/api/panes/"+url.PathEscape(target)+"/"+op, strings.NewReader(body)))
		if w.Code != status {
			t.Fatalf("%s returned %d: %s", op, w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	body := post("work:"+id, "split", `{"axis":"horizontal","percent":50}`, 201)
	var result struct {
		ID string `json:"pane_id"`
	}
	if json.Unmarshal([]byte(body), &result) != nil || !strings.HasPrefix(result.ID, "work:%") || result.ID == "work:"+id {
		t.Fatal(body)
	}
	post(result.ID, "resize", `{"cols":35,"rows":40}`, 200)
	if width := run("display-message", "-p", "-t", strings.TrimPrefix(result.ID, "work:"), "#{pane_width}"); width != "35" {
		t.Fatalf("width = %s", width)
	}
}
