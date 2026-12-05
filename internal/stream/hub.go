package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"lota/internal/formatter"
)

// Event represents a single log record ready for SSE delivery.
type Event struct {
	Topic string
	TS    time.Time
	ANSI  string
	Plain string
	// JSON is the compacted raw record when it is a JSON object; nil otherwise.
	JSON json.RawMessage
}

func newEvent(topic string, recordTime time.Time, value []byte) Event {
	e := formatter.Format(topic, recordTime, value)
	return Event{Topic: topic, TS: e.TS, ANSI: e.ANSI, Plain: e.Plain, JSON: e.JSON}
}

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
	subs      map[*Subscriber]struct{}
	idleTimer *time.Timer
}

// Hub manages on-demand Redpanda consumers and fans out records to SSE subscribers.
type Hub struct {
	brokers  []string
	demoMode bool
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
	r, ok := h.runners[topic]
	if !ok {
		h.mu.Unlock()
		return
	}
	subs := make([]*Subscriber, 0, len(r.subs))
	for s := range r.subs {
		subs = append(subs, s)
	}
	h.mu.Unlock()

	for _, s := range subs {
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
		h.runDemoTopic(ctx, r.topic)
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
		h.broadcast(r.topic, Event{
			Topic: r.topic,
			TS:    time.Now(),
			ANSI:  fmt.Sprintf("\x1b[1;31m[ERROR]\x1b[0m Cannot connect to Redpanda for topic %s: %v", r.topic, err),
			Plain: "error connect redpanda",
		})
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
			h.broadcast(rec.Topic, newEvent(rec.Topic, rec.Timestamp, rec.Value))
		})
	}
}

func (h *Hub) runDemoTopic(ctx context.Context, topic string) {
	log.Printf("[hub] starting DEMO generator for topic %q", topic)
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	interval := 40 * time.Millisecond
	if topic == "service_status" {
		interval = 700 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			raw, _ := json.Marshal(demoPayload(topic, now, rng))
			h.broadcast(topic, newEvent(topic, now, raw))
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
