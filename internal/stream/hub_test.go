package stream

import (
	"context"
	"testing"
	"time"
)

func TestHubDemoBroadcast(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hub := NewHub(ctx, nil, true)
	sub := hub.Subscribe([]string{"vgca_ads_logs"})
	defer sub.Close()

	select {
	case ev := <-sub.Ch:
		if ev.Topic != "vgca_ads_logs" || ev.ANSI == "" {
			t.Fatalf("unexpected event: %+v", ev)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for demo event")
	}
}
