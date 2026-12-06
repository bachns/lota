package stream

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"lota/internal/formatter"
)

func TestHubDemoBroadcast(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hub := NewHub(ctx, nil, true)
	sub := hub.Subscribe([]string{"vgca_ads_logs"})
	defer sub.Close()

	select {
	case ev := <-sub.Ch:
		if ev.Topic != "vgca_ads_logs" || ev.ANSI() == "" {
			t.Fatalf("unexpected event: %+v", ev)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for demo event")
	}
}

func TestFrameMatchesEncodingJSON(t *testing.T) {
	raw := json.RawMessage(`{"msg":"a \"quoted\" <tag> & more","n":1.5,"extra":{"host":"h"}}`)
	// Awkward characters: quotes, backslash, newline, control chars, HTML, U+2028, non-ASCII.
	ansi := "\x1b[90m12:00:00.000\x1b[0m [t] \"q\" \\ back\nline\ttab <b>&</b> \u2028 ü"
	ts := time.UnixMilli(1796462949315)
	ev := eventFromEntry("va.nginx.ocsp", formatter.Entry{TS: ts, ANSI: ansi, JSON: raw})

	frame := string(ev.Frame())
	const head = "event: log\ndata: "
	if !strings.HasPrefix(frame, head) || !strings.HasSuffix(frame, "}\n\n") {
		t.Fatalf("bad frame framing: %q", frame)
	}
	body := strings.TrimSuffix(strings.TrimPrefix(frame, head), "\n\n")
	if strings.Contains(body, "\n") {
		t.Fatalf("SSE data must be a single line: %q", body)
	}

	var got struct {
		T  string          `json:"t"`
		TS int64           `json:"ts"`
		A  string          `json:"a"`
		J  json.RawMessage `json:"j"`
	}
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("frame is not valid JSON: %v\n%s", err, body)
	}
	if got.T != "va.nginx.ocsp" || got.TS != ts.UnixMilli() || got.A != ansi {
		t.Fatalf("round-trip mismatch: %+v", got)
	}
	if string(got.J) != string(raw) {
		t.Fatalf("json mismatch: %s vs %s", got.J, raw)
	}
	if &ev.Frame()[0] != &ev.Frame()[0] {
		t.Fatal("frame should be built once and cached")
	}
}

func TestEventFormatsLazilyAndOnce(t *testing.T) {
	raw := []byte(`{"level":"error","extra":{"host":"OCSP.Example"}}`)
	ev := newEvent("custom_topic", time.Now(), raw)
	if ev.lazy.raw == nil {
		t.Fatal("raw record should be retained until first use")
	}
	if !strings.Contains(ev.Plain(), "ocsp.example") {
		t.Fatalf("plain text should include nested values: %q", ev.Plain())
	}
	if ev.lazy.raw != nil {
		t.Fatal("raw record should be released after formatting")
	}
	if string(ev.JSON()) != `{"level":"error","extra":{"host":"OCSP.Example"}}` {
		t.Fatalf("unexpected JSON: %s", ev.JSON())
	}
	// Copies of the event share the same formatted result.
	cp := ev
	if &cp.lazy.entry != &ev.lazy.entry {
		t.Fatal("copies must share one lazy entry")
	}
}

func TestFrameWithoutJSON(t *testing.T) {
	ev := newEvent("custom", time.Now(), []byte("plain text line"))
	if strings.Contains(string(ev.Frame()), `"j":`) {
		t.Fatalf("plain records must not carry a j field: %s", ev.Frame())
	}
}

func TestBroadcastSnapshotFollowsSubscribers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hub := NewHub(ctx, nil, true)
	hub.DemoRate = 0 // no generated traffic; we publish by hand

	a := hub.Subscribe([]string{"x"})
	b := hub.Subscribe([]string{"x"})
	hub.broadcast("x", newEvent("x", time.Now(), []byte("one")))
	for _, s := range []*Subscriber{a, b} {
		select {
		case <-s.Ch:
		case <-time.After(time.Second):
			t.Fatal("subscriber missed event")
		}
	}

	b.Close()
	hub.broadcast("x", newEvent("x", time.Now(), []byte("two")))
	select {
	case <-a.Ch:
	case <-time.After(time.Second):
		t.Fatal("remaining subscriber missed event")
	}
	select {
	case ev := <-b.Ch:
		t.Fatalf("closed subscriber still received %+v", ev)
	case <-time.After(100 * time.Millisecond):
	}
	a.Close()
}
