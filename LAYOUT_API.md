# Pane layout API

Both endpoints require the existing rmux authentication. Pane IDs use the same local, socket-qualified and `@peer/pane` forms as `/send`; URL-encode the entire ID as one path segment.

POST `/api/panes/{id}/split`

```json
{"axis":"horizontal","percent":50,"before":false}
```

`horizontal` creates side-by-side panes; `vertical` creates stacked panes. Percent (10–90) is the new pane's share. `before` places it left/above. The new shell inherits the target directory. Returns HTTP 201 with `{"ok":true,"pane_id":"%2"}`. Hub responses qualify the ID with its peer. Existing topology events announce the pane.

POST `/api/panes/{id}/resize`

```json
{"cols":80,"rows":24}
```

Dimensions are integers from 2 through 1000. Returns HTTP 200 with `{"ok":true}`. tmux applies window constraints, so actual dimensions may differ. This resizes a pane inside its current window, not the entire window. Other viewers see the change. Invalid input or a tmux error returns HTTP 400. Bodies are limited to 4096 bytes. No arbitrary tmux command endpoint is exposed.

WebSocket resize messages still resize the entire tmux window. Clients should send explicit REST resize requests after drag completion, rather than continuously resizing every viewer's terminal. Deploy this server on the Hub and participating peers before using the endpoints.
