package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"time"

	"github.com/Gold-Farmer/rmux/internal/aiusage"
)

func (s *Server) handleAIAccounts(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	scope, provider, ok := accountQuery(r.URL.Query())
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid scope or provider"})
		return
	}
	writeJSON(w, http.StatusOK, s.accountSnapshot(r.Context(), scope, provider))
}

func accountQuery(q url.Values) (string, string, bool) {
	scope, provider := q.Get("scope"), q.Get("provider")
	validScope := !q.Has("scope") || len(q["scope"]) == 1 && (scope == "all" || scope == "local")
	validProvider := !q.Has("provider") || len(q["provider"]) == 1 && aiusage.ValidProvider(provider)
	return scope, provider, validScope && validProvider
}

func (s *Server) accountSnapshot(ctx context.Context, scope, provider string) aiusage.Snapshot {
	inputs := map[string]aiusage.Snapshot{s.hostname: aiusage.Local(s.ai.Sample())}
	if scope != "local" && s.hub != nil {
		peers := s.hub.ListPeers()
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		type result struct {
			node     string
			snapshot aiusage.Snapshot
		}
		results := make(chan result, len(peers))
		path := "/api/ai/accounts?scope=local"
		if provider != "" {
			path += "&provider=" + provider
		}
		for _, peer := range peers {
			go func() {
				status, body, err := s.hub.ForwardHTTP(ctx, peer.Name, http.MethodGet, path, nil)
				var snapshot aiusage.Snapshot
				switch {
				case err != nil || status != 200 && status != 404:
					snapshot.Issues = []aiusage.Issue{{Code: "node_unreachable"}}
				case status == 404 || json.Unmarshal(body, &snapshot) != nil || snapshot.Version != 1 || snapshot.NodeCount != 1:
					snapshot = aiusage.Snapshot{Issues: []aiusage.Issue{{Code: "unsupported_peer"}}}
				}
				results <- result{peer.Name, snapshot}
			}()
		}
		for range peers {
			res := <-results
			inputs[res.node] = res.snapshot
		}
	}
	return aiusage.Merge(inputs, provider, time.Now())
}
