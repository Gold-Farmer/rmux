package main

import (
	"testing"
	"time"

	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/hub"
	"github.com/Gold-Farmer/rmux/internal/notify"
	"github.com/Gold-Farmer/rmux/internal/tmux"
)

func TestBridgeHubEventDeduplicatesSameEventID(t *testing.T) {
	notifier, err := notify.NewManager(50, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	ev := hub.HubEvent{
		Type:      "attention",
		EventID:   "ev_deadbeef01020304",
		Timestamp: now,
		Pane: &hub.AggregatedPane{
			PaneState: detector.PaneState{
				Pane:    tmux.Pane{PaneID: "@worker/%1", SessionName: "train", Target: "worker/train:0.0"},
				Status:  detector.StatusNeedsAttention,
				Preview: "Allow command?",
			},
			Node: "worker",
		},
	}

	bridgeHubEvent(notifier, "hub", ev)
	if ok := notifier.Ack(ev.EventID); !ok {
		t.Fatalf("Ack alert failed")
	}
	// Duplicate event with the same EventID must not re-create an unread alert.
	bridgeHubEvent(notifier, "hub", ev)

	alerts, unread := notifier.List(false, 20)
	if len(alerts) != 1 || unread != 0 || alerts[0].ID != ev.EventID || !alerts[0].Acked {
		t.Fatalf("expected single acked alert %s, got len=%d unread=%d alerts=%+v", ev.EventID, len(alerts), unread, alerts)
	}
}

func TestBridgeHubEventPublishesNodeAlertAsError(t *testing.T) {
	notifier, err := notify.NewManager(50, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	bridgeHubEvent(notifier, "hub", hub.HubEvent{
		Type:      "node_alert",
		EventID:   "ev_node_001",
		Timestamp: now,
		Node:      "gpu1",
		Title:     "内存即将耗尽: gpu1 (93.5%)",
		Reason:    "节点内存占用超过阈值",
		Message:   "节点 gpu1 内存使用率达到 93.5%",
	})

	alerts, unread := notifier.List(false, 20)
	if len(alerts) != 1 || unread != 1 {
		t.Fatalf("expected 1 unread node alert, got len=%d unread=%d", len(alerts), unread)
	}
	if alerts[0].Kind != notify.KindError || alerts[0].Node != "gpu1" || alerts[0].Title != "内存即将耗尽: gpu1 (93.5%)" {
		t.Fatalf("unexpected bridged node alert: %+v", alerts[0])
	}
}
