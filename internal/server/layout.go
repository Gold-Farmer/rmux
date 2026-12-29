package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"

	"github.com/Gold-Farmer/rmux/internal/hub"
)

func (s *Server) handlePaneLayout(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	operation := r.PathValue("operation")
	if operation != "split" && operation != "resize" {
		writeJSON(w, 404, map[string]string{"error": "unknown operation"})
		return
	}
	var req struct {
		Axis    string `json:"axis"`
		Percent int    `json:"percent"`
		Before  bool   `json:"before"`
		Cols    int    `json:"cols"`
		Rows    int    `json:"rows"`
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil || json.Unmarshal(data, &req) != nil {
		writeJSON(w, 400, map[string]string{"error": "invalid layout request"})
		return
	}
	if operation == "split" && (req.Axis != "horizontal" && req.Axis != "vertical" || req.Percent < 10 || req.Percent > 90) || operation == "resize" && (req.Cols < 2 || req.Cols > 1000 || req.Rows < 2 || req.Rows > 1000) {
		writeJSON(w, 400, map[string]string{"error": "invalid axis, percent (10..90), or dimensions (2..1000)"})
		return
	}
	if peer, remote, ok := hub.SplitNodePaneID(id); ok {
		status, body, err := s.hub.ForwardHTTP(r.Context(), peer, http.MethodPost, "/api/panes/"+url.PathEscape(remote)+"/"+operation, data)
		if err != nil {
			writeJSON(w, status, map[string]string{"error": err.Error()})
			return
		}
		if operation == "split" && status == http.StatusCreated {
			var result map[string]any
			if json.Unmarshal(body, &result) == nil {
				if pane, ok := result["pane_id"].(string); ok {
					result["pane_id"] = hub.QualifyPeerPaneID(peer, pane)
					writeJSON(w, status, result)
					return
				}
			}
		}
		writeRawJSON(w, status, body)
		return
	}
	if operation == "split" {
		pane, err := s.mgr.SplitPane(r.Context(), id, req.Axis, req.Percent, req.Before)
		if err != nil {
			writeJSON(w, 400, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 201, map[string]any{"ok": true, "pane_id": pane})
		return
	}
	if err := s.mgr.ResizePane(r.Context(), id, req.Cols, req.Rows); err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}
