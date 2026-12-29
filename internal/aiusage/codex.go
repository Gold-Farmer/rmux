package aiusage

import (
	"context"
	"encoding/json"
	"io"
)

type limit struct {
	Used   *float64 `json:"usedPercent"`
	Window int      `json:"windowDurationMins"`
	Reset  int64    `json:"resetsAt"`
}

func codex(ctx context.Context, p Profile, a *Account) string {
	cmd := command(ctx, p, "app-server")
	in, err := cmd.StdinPipe()
	if err != nil {
		return ""
	}
	defer in.Close()
	out, err := cmd.StdoutPipe()
	if err != nil || cmd.Start() != nil {
		return ""
	}
	defer func() { cmd.Process.Kill(); cmd.Wait() }()
	decoder := json.NewDecoder(io.LimitReader(out, 4<<20))
	call := func(request string, id int, dest any) bool {
		if _, err := io.WriteString(in, request+"\n"); err != nil {
			return false
		}
		for {
			var msg struct {
				ID     int
				Result json.RawMessage
			}
			if decoder.Decode(&msg) != nil {
				return false
			}
			if msg.ID == id {
				return json.Unmarshal(msg.Result, dest) == nil
			}
		}
	}
	var init struct{}
	if !call(`{"id":1,"method":"initialize","params":{"clientInfo":{"name":"rmuxd","version":"1"}}}`, 1, &init) {
		return ""
	}
	var info struct {
		Account struct{ Type, PlanType string }
		UserID  string
	}
	if !call(`{"method":"initialized"}
{"id":2,"method":"account/read","params":{"refreshToken":false}}`, 2, &info) || info.Account.Type != "chatgpt" {
		return ""
	}
	a.Plan = info.Account.PlanType
	a.Error = ""
	var data struct {
		AccountID  string
		RateLimits struct{ Primary, Secondary *limit }
	}
	if call(`{"id":3,"method":"account/rateLimits/read","params":{"excludeResetCreditDetails":true}}`, 3, &data) {
		for _, l := range []*limit{data.RateLimits.Primary, data.RateLimits.Secondary} {
			if l != nil && l.Window == 7*24*60 {
				a.Weekly = []Weekly{weekly("", l.Used, l.Reset)}
				break
			}
		}
		if info.UserID == "" {
			return data.AccountID
		}
	}
	return info.UserID
}
