package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"lota/internal/formatter"
)

// Event is one consumed record on its way to subscribers.
//
// Formatting (JSON parse, ANSI line, filter text, JSON compaction) is lazy and
// shared: it runs at most once per record, and only when some subscriber has
// actually asked for it. A viewer capped at 60 lines/s on a 20,000 msg/s topic
// therefore pays for ~60 formats per second, not 20,000.
type Event struct {
	Topic string

	recTime time.Time
	lazy    *lazyEvent
}

type lazyEvent struct {
	raw   []byte // released once formatted
	once  sync.Once
	entry formatter.Entry

	frameOnce sync.Once
	frame     []byte
}

// newEvent wraps a raw record without formatting it.
func newEvent(topic string, recordTime time.Time, value []byte) Event {
	if recordTime.IsZero() {
		recordTime = time.Now()
	}
	return Event{Topic: topic, recTime: recordTime, lazy: &lazyEvent{raw: value}}
}

// eventFromEntry builds an already-formatted event (errors, tests).
func eventFromEntry(topic string, e formatter.Entry) Event {
	l := &lazyEvent{entry: e}
	l.once.Do(func() {}) // mark as formatted
	return Event{Topic: topic, recTime: e.TS, lazy: l}
}

func (e Event) entry() formatter.Entry {
	e.lazy.once.Do(func() {
		e.lazy.entry = formatter.Format(e.Topic, e.recTime, e.lazy.raw)
		e.lazy.raw = nil
	})
	return e.lazy.entry
}

// TS is the record time (the payload's "timestamp" when it has one).
func (e Event) TS() time.Time { return e.entry().TS }

// ANSI is the colored single-line rendering.
func (e Event) ANSI() string { return e.entry().ANSI }

// Plain is the lowercase text that filters match against.
func (e Event) Plain() string { return e.entry().Plain }

// JSON is the compacted raw record when it is a JSON object; nil otherwise.
func (e Event) JSON() json.RawMessage { return e.entry().JSON }

// Frame returns the complete SSE "log" frame for this event:
//
//	event: log\ndata: {"t":topic,"ts":ms,"a":ansi,"j":{...}}\n\n
//
// It is built once and shared between subscribers; it must not be modified.
func (e Event) Frame() []byte {
	e.lazy.frameOnce.Do(func() { e.lazy.frame = encodeFrame(e) })
	return e.lazy.frame
}

func encodeFrame(e Event) []byte {
	ent := e.entry()
	b := make([]byte, 0, 64+len(e.Topic)+len(ent.ANSI)+len(ent.ANSI)/8+len(ent.JSON))
	b = append(b, `event: log
data: {"t":`...)
	b = appendJSONString(b, e.Topic)
	b = append(b, `,"ts":`...)
	b = strconv.AppendInt(b, ent.TS.UnixMilli(), 10)
	b = append(b, `,"a":`...)
	b = appendJSONString(b, ent.ANSI)
	if len(ent.JSON) > 0 {
		// Already valid, compacted JSON from the formatter: copy as-is instead of
		// letting encoding/json re-validate and re-compact it for every subscriber.
		b = append(b, `,"j":`...)
		b = append(b, ent.JSON...)
	}
	return append(b, "}\n\n"...)
}

const hexDigits = "0123456789abcdef"

// appendJSONString appends s as a JSON string literal. Unlike encoding/json it
// does not HTML-escape <, > and &, which keeps frames smaller.
func appendJSONString(b []byte, s string) []byte {
	b = append(b, '"')
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			continue
		}
		b = append(b, s[start:i]...)
		switch c {
		case '"', '\\':
			b = append(b, '\\', c)
		case '\n':
			b = append(b, '\\', 'n')
		case '\r':
			b = append(b, '\\', 'r')
		case '\t':
			b = append(b, '\\', 't')
		default:
			b = append(b, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
		}
		start = i + 1
	}
	b = append(b, s[start:]...)
	return append(b, '"')
}

// NewEvent formats a raw record into an Event, exactly as the consumer does.
func NewEvent(topic string, recordTime time.Time, value []byte) Event {
	return newEvent(topic, recordTime, value)
}

// Publish delivers ev to the current subscribers of topic, as if it had just
// been consumed from Redpanda. It exists for tests and benchmarks.
func (h *Hub) Publish(topic string, ev Event) { h.broadcast(topic, ev) }

// Subscriber receives events from one or more topics.
type Subscriber struct {
	Ch     chan Event
	topics []string
	hub    *Hub
}

func (s *Subscriber) Close() {
	s.hub.unsubscribe(s)
}

type topicRunner struct {
	topic     string
	cancel    context.CancelFunc
	subs      map[*Subscriber]struct{} // guarded by Hub.mu
	idleTimer *time.Timer
	// snap is an immutable copy of subs, replaced on every (un)subscribe, so the
	// hot broadcast path needs no lock and no allocation per record.
	snap atomic.Pointer[[]*Subscriber]
}

// publish rebuilds the lock-free subscriber snapshot. Call with Hub.mu held.
func (r *topicRunner) publish() {
	list := make([]*Subscriber, 0, len(r.subs))
	for s := range r.subs {
		list = append(list, s)
	}
	r.snap.Store(&list)
}

// Hub manages on-demand Redpanda consumers and fans out records to SSE subscribers.
type Hub struct {
	brokers  []string
	demoMode bool
	// DemoRate is the number of demo records generated per second per topic.
	DemoRate int
	rootCtx  context.Context
	mu       sync.Mutex
	runners  map[string]*topicRunner

	topicsMu      sync.Mutex
	topicsCache   []string
	topicsCacheAt time.Time
}

const topicsCacheTTL = 20 * time.Second

func NewHub(ctx context.Context, brokers []string, demoMode bool) *Hub {
	return &Hub{
		brokers:  brokers,
		demoMode: demoMode,
		DemoRate: 25,
		rootCtx:  ctx,
		runners:  make(map[string]*topicRunner),
	}
}

// ListTopics queries Redpanda metadata for all non-internal topics, with a short cache.
func (h *Hub) ListTopics(ctx context.Context) ([]string, error) {
	if h.demoMode {
		return nil, nil
	}

	h.topicsMu.Lock()
	defer h.topicsMu.Unlock()

	if len(h.topicsCache) > 0 && time.Since(h.topicsCacheAt) < topicsCacheTTL {
		return append([]string(nil), h.topicsCache...), nil
	}

	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(h.brokers...),
		kgo.DialTimeout(5*time.Second),
	)
	if err != nil {
		if len(h.topicsCache) > 0 {
			return append([]string(nil), h.topicsCache...), nil
		}
		return nil, err
	}
	defer cl.Close()

	req := kmsg.NewPtrMetadataRequest()
	req.Topics = nil // fetch all topics
	resp, err := req.RequestWith(reqCtx, cl)
	if err != nil {
		if len(h.topicsCache) > 0 {
			return append([]string(nil), h.topicsCache...), nil
		}
		return nil, err
	}

	topics := make([]string, 0, len(resp.Topics))
	for _, t := range resp.Topics {
		if t.IsInternal || t.ErrorCode != 0 || t.Topic == nil || *t.Topic == "" {
			continue
		}
		topics = append(topics, *t.Topic)
	}
	sort.Strings(topics)

	h.topicsCache = topics
	h.topicsCacheAt = time.Now()
	return append([]string(nil), topics...), nil
}

func (h *Hub) Subscribe(topics []string) *Subscriber {
	sub := &Subscriber{
		Ch:     make(chan Event, 512),
		topics: append([]string(nil), topics...),
		hub:    h,
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	for _, topic := range sub.topics {
		r, exists := h.runners[topic]
		if !exists {
			rctx, cancel := context.WithCancel(h.rootCtx)
			r = &topicRunner{
				topic:  topic,
				cancel: cancel,
				subs:   make(map[*Subscriber]struct{}),
			}
			h.runners[topic] = r
			go h.runTopic(rctx, r)
		} else if r.idleTimer != nil {
			r.idleTimer.Stop()
			r.idleTimer = nil
		}
		r.subs[sub] = struct{}{}
		r.publish()
	}

	return sub
}

func (h *Hub) unsubscribe(sub *Subscriber) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for _, topic := range sub.topics {
		r, ok := h.runners[topic]
		if !ok {
			continue
		}
		delete(r.subs, sub)
		r.publish()
		if len(r.subs) == 0 && r.idleTimer == nil {
			topicName := topic
			r.idleTimer = time.AfterFunc(5*time.Second, func() {
				h.stopIfIdle(topicName)
			})
		}
	}
}

func (h *Hub) stopIfIdle(topic string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	r, ok := h.runners[topic]
	if !ok || len(r.subs) > 0 {
		return
	}
	r.cancel()
	delete(h.runners, topic)
	log.Printf("[hub] stopped idle consumer for topic %q", topic)
}

func (h *Hub) broadcast(topic string, ev Event) {
	h.mu.Lock()
	r := h.runners[topic]
	h.mu.Unlock()
	if r != nil {
		h.broadcastTo(r, ev)
	}
}

// broadcastTo fans ev out to the runner's current subscribers without locking.
func (h *Hub) broadcastTo(r *topicRunner, ev Event) {
	snap := r.snap.Load()
	if snap == nil {
		return
	}
	for _, s := range *snap {
		select {
		case s.Ch <- ev:
		default:
			// Slow client: drop oldest queued item so live tail stays real-time.
			select {
			case <-s.Ch:
			default:
			}
			select {
			case s.Ch <- ev:
			default:
			}
		}
	}
}

func (h *Hub) runTopic(ctx context.Context, r *topicRunner) {
	if h.demoMode {
		h.runDemoTopic(ctx, r)
		return
	}

	log.Printf("[hub] starting Redpanda live tail for topic %q (brokers=%v)", r.topic, h.brokers)

	// Direct partition consumption starting at the latest offset (AtEnd).
	// No consumer group is created and no offsets are committed, so existing
	// ClickHouse consumer groups are completely unaffected.
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(h.brokers...),
		kgo.ConsumeTopics(r.topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.FetchMaxBytes(2*1024*1024),
	)
	if err != nil {
		log.Printf("[hub] failed to create Redpanda client for %q: %v", r.topic, err)
		h.broadcast(r.topic, eventFromEntry(r.topic, formatter.Entry{
			TS:    time.Now(),
			ANSI:  fmt.Sprintf("\x1b[1;31m[ERROR]\x1b[0m Cannot connect to Redpanda for topic %s: %v", r.topic, err),
			Plain: "error connect redpanda",
		}))
		return
	}
	defer cl.Close()

	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				log.Printf("[hub] fetch error topic=%s partition=%d err=%v", fe.Topic, fe.Partition, fe.Err)
			}
			time.Sleep(500 * time.Millisecond)
			continue
		}

		fetches.EachRecord(func(rec *kgo.Record) {
			h.broadcastTo(r, newEvent(rec.Topic, rec.Timestamp, rec.Value))
		})
	}
}

func (h *Hub) runDemoTopic(ctx context.Context, r *topicRunner) {
	topic := r.topic
	log.Printf("[hub] starting DEMO generator for topic %q", topic)
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	// Generate in 10ms ticks; a fractional accumulator keeps low rates exact.
	perTick := float64(h.DemoRate) / 100
	if topic == "service_status" {
		perTick = 1.0 / 70 // ~1.4 records/s, status heartbeats
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	var carry float64
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			carry += perTick
			for ; carry >= 1; carry-- {
				raw, _ := json.Marshal(demoPayload(topic, now, rng))
				h.broadcastTo(r, newEvent(topic, now, raw))
			}
		}
	}
}

var (
	demoMethods  = []string{"GET", "POST", "POST", "GET", "PUT"}
	demoURIs     = []string{"/api/v1/sign", "/api/v1/verify", "/api/v1/cert/status", "/ocsp", "/tsa/timestamp", "/api/v1/auth/token"}
	demoStatuses = []int{200, 200, 200, 200, 200, 201, 204, 304, 400, 401, 404, 500, 502}
	demoNodes    = []string{"ads-node-01", "ads-node-02", "ads-node-03"}
	demoUsers    = []string{"vgca_signer", "portal_dvc", "mobile_ca", "system_sync"}
	demoAgents   = []string{"Mozilla/5.0 (Windows NT 10.0; Win64; x64)", "okhttp/4.12.0", "Go-http-client/2.0", "curl/8.5.0"}
	demoServices = []string{"nginx", "ocsp-responder", "tsa-server", "ads-api", "redis"}
)

// demoPayload builds a realistic JSON document for the given topic, with nested
// objects so the field picker and JSON views have something to show.
func demoPayload(topic string, now time.Time, rng *rand.Rand) map[string]any {
	pick := func(xs []string) string { return xs[rng.Intn(len(xs))] }
	clientIP := fmt.Sprintf("192.0.2.%d", rng.Intn(150)+100) // 192.0.2.100-249 (RFC 5737 TEST-NET-1)
	nodeIP := fmt.Sprintf("192.0.2.%d", rng.Intn(5)+41)
	status := demoStatuses[rng.Intn(len(demoStatuses))]

	switch {
	case topic == "service_status":
		state, active := "active", 1
		if rng.Intn(12) == 0 {
			state, active = "inactive", 0
		}
		return map[string]any{
			"timestamp":  now.Format(time.RFC3339Nano),
			"node_name":  pick(demoNodes),
			"node_ip":    nodeIP,
			"service":    pick(demoServices),
			"status":     state,
			"active":     active,
			"uptime_sec": rng.Intn(900000) + 60,
			"metrics": map[string]any{
				"cpu_pct": float64(rng.Intn(9000)) / 100,
				"mem_mb":  rng.Intn(4096) + 128,
			},
		}
	case strings.HasPrefix(topic, "va.nginx."):
		upstreamStatus := status
		if status == 502 {
			upstreamStatus = 0
		}
		return map[string]any{
			"timestamp":       now.Format(time.RFC3339Nano),
			"client_ip":       clientIP,
			"node_ip":         nodeIP,
			"request_method":  pick(demoMethods),
			"uri":             pick(demoURIs),
			"http_status":     status,
			"request_time":    float64(rng.Intn(450)+5) / 1000,
			"body_bytes_sent": rng.Intn(48000) + 120,
			"user_agent":      pick(demoAgents),
			"extra": map[string]any{
				"host":            strings.TrimPrefix(topic, "va.nginx.") + ".vgca.local",
				"upstream_addr":   fmt.Sprintf("192.0.2.%d:8080", rng.Intn(4)+10),
				"upstream_status": upstreamStatus,
			},
		}
	case topic == "vgca_ads_logs":
		return map[string]any{
			"timestamp":        now.Format(time.RFC3339Nano),
			"trace_id":         fmt.Sprintf("%016x", rng.Uint64()),
			"client_ip":        clientIP,
			"node_name":        pick(demoNodes),
			"node_ip":          nodeIP,
			"request_method":   pick(demoMethods),
			"uri":              pick(demoURIs),
			"http_status":      status,
			"request_time":     rng.Intn(450) + 5,
			"username":         pick(demoUsers),
			"oganization_name": "VGCA-DEMO",
			"cert": map[string]any{
				"serial": fmt.Sprintf("54%014X", rng.Uint64()>>8),
				"issuer": "VGCA Demo CA",
			},
		}
	default:
		levels := []string{"info", "info", "info", "warn", "error", "debug"}
		return map[string]any{
			"timestamp": now.Format(time.RFC3339Nano),
			"level":     levels[rng.Intn(len(levels))],
			"message":   "demo event from " + topic,
			"node_ip":   nodeIP,
		}
	}
}
