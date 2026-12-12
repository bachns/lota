package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"xelo/internal/config"
	"xelo/internal/stream"
)

type countingWriter struct {
	hdr     http.Header
	frames  atomic.Int64
	bytes   atomic.Int64
	flushes atomic.Int64
}

func (c *countingWriter) Header() http.Header {
	if c.hdr == nil {
		c.hdr = http.Header{}
	}
	return c.hdr
}
func (c *countingWriter) WriteHeader(int) {}
func (c *countingWriter) Write(p []byte) (int, error) {
	c.bytes.Add(int64(len(p)))
	if strings.HasPrefix(string(p[:min(len(p), 10)]), "event: log") {
		c.frames.Add(1)
	}
	return len(p), nil
}
func (c *countingWriter) Flush() { c.flushes.Add(1) }

var benchRecord = []byte(`{"timestamp":"2026-12-05T16:28:58.032617271+07:00","trace_id":"294a37f37b492dee","client_ip":"10.36.29.88","node_name":"ads-node-02","node_ip":"10.36.13.42","request_method":"GET","uri":"/tsa/timestamp","http_status":400,"request_time":82,"username":"vgca_signer","oganization_name":"VGCA-DEMO","cert":{"serial":"544E25E7C0A17C65","issuer":"VGCA Demo CA"}}`)

// Publishes b.N records (in chunks the 512-slot channel can absorb, so nothing
// is dropped) to `clients` concurrent unlimited SSE handlers and waits until
// every client has written every frame.
func benchHandler(b *testing.B, clients int) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hub := stream.NewHub(ctx, nil, true)
	hub.DemoRate = 0
	cfg := config.Config{DefaultTopic: "t", AllowedTopics: []string{"t"}, DefaultRate: 0}

	writers := make([]*countingWriter, clients)
	for i := range writers {
		writers[i] = &countingWriter{}
		req := httptest.NewRequest("GET", "/api/stream?topics=t&rate=0", nil).WithContext(ctx)
		go handleStream(writers[i], req, cfg, hub)
	}
	time.Sleep(100 * time.Millisecond) // let handlers subscribe

	const chunk = 256
	published := 0
	b.ReportAllocs()
	b.ResetTimer()
	for published < b.N {
		n := min(chunk, b.N-published)
		for i := 0; i < n; i++ {
			hub.Publish("t", stream.NewEvent("t", time.Now(), benchRecord))
		}
		published += n
		for _, w := range writers {
			for w.frames.Load() < int64(published) {
				runtime.Gosched()
			}
		}
	}
	b.StopTimer()
	var flushes, bytes int64
	for _, w := range writers {
		flushes += w.flushes.Load()
		bytes += w.bytes.Load()
	}
	b.ReportMetric(float64(flushes)/float64(b.N*clients), "flush/frame")
	b.ReportMetric(float64(bytes)/float64(b.N*clients), "B/frame")
}

func BenchmarkHandler(b *testing.B) {
	for _, clients := range []int{1, 5, 20} {
		b.Run(fmt.Sprintf("clients=%d", clients), func(b *testing.B) { benchHandler(b, clients) })
	}
}

// Viewers capped at 60 lines/s on a busy topic: almost every record is dropped,
// so this measures what the server pays per record that nobody ever sees.
func BenchmarkHandlerRateLimited(b *testing.B) {
	for _, clients := range []int{1, 5} {
		b.Run(fmt.Sprintf("clients=%d", clients), func(b *testing.B) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			hub := stream.NewHub(ctx, nil, true)
			hub.DemoRate = 0
			cfg := config.Config{DefaultTopic: "t", AllowedTopics: []string{"t"}, DefaultRate: 60}
			for i := 0; i < clients; i++ {
				req := httptest.NewRequest("GET", "/api/stream?topics=t&rate=60", nil).WithContext(ctx)
				go handleStream(&countingWriter{}, req, cfg, hub)
			}
			time.Sleep(100 * time.Millisecond)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				hub.Publish("t", stream.NewEvent("t", time.Now(), benchRecord))
				if i%256 == 255 {
					time.Sleep(200 * time.Microsecond) // let handlers drain; drops are fine here
				}
			}
		})
	}
}
