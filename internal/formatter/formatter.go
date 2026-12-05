package formatter

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	reset       = "\x1b[0m"
	dim         = "\x1b[90m"
	boldWhite   = "\x1b[1;37m"
	white       = "\x1b[37m"
	cyan        = "\x1b[36m"
	boldCyan    = "\x1b[1;36m"
	boldMagenta = "\x1b[1;35m"
	boldBlue    = "\x1b[1;34m"
	boldGreen   = "\x1b[1;32m"
	green       = "\x1b[32m"
	yellow      = "\x1b[33m"
	boldYellow  = "\x1b[1;33m"
	boldRed     = "\x1b[1;31m"
)

// MaxJSONBytes caps the size of the raw JSON document forwarded to the browser.
// Larger records are still shown in the formatted view, just not as JSON.
const MaxJSONBytes = 64 * 1024

// Entry is a single record prepared for delivery to clients.
type Entry struct {
	// TS is the record time (taken from the payload's "timestamp" field when present).
	TS time.Time
	// ANSI is the pre-formatted, colored single-line rendering.
	ANSI string
	// Plain is lowercase text used for keyword filtering. For JSON records it
	// also contains every leaf value, so filters match fields that are not displayed.
	Plain string
	// JSON is the compacted raw document when the record is a JSON object
	// no larger than MaxJSONBytes; nil otherwise.
	JSON json.RawMessage
}

// Format converts a raw Redpanda record value into an Entry.
func Format(topic string, recordTime time.Time, raw []byte) Entry {
	ts := recordTime
	if ts.IsZero() {
		ts = time.Now()
	}

	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		clean := sanitize(string(raw))
		if len(clean) > 260 {
			clean = clean[:260] + "..."
		}
		ansi := fmt.Sprintf("%s%s%s %s[%s]%s %s",
			dim, ts.Format("15:04:05.000"), reset,
			topicColor(topic), topic, reset,
			clean,
		)
		return Entry{TS: ts, ANSI: ansi, Plain: strings.ToLower(topic + " " + clean)}
	}

	if parsedTS, ok := parseTimestamp(obj["timestamp"]); ok {
		ts = parsedTS
	}

	var ansi, plain string
	switch {
	case topic == "vgca_ads_logs":
		ansi, plain = formatVGCA(topic, ts, obj)
	case strings.HasPrefix(topic, "va.nginx."):
		ansi, plain = formatNginx(topic, ts, obj)
	case topic == "service_status":
		ansi, plain = formatServiceStatus(topic, ts, obj)
	default:
		ansi, plain = formatGenericJSON(topic, ts, obj)
	}

	entry := Entry{TS: ts, ANSI: ansi, Plain: plain}

	var values strings.Builder
	collectValues(obj, &values, 0)
	entry.Plain += " " + strings.ToLower(values.String())

	if len(raw) <= MaxJSONBytes {
		var buf bytes.Buffer
		if err := json.Compact(&buf, raw); err == nil {
			entry.JSON = json.RawMessage(buf.Bytes())
		}
	}
	return entry
}

// FormatMessage converts a raw Redpanda record value into a single colored ANSI line
// plus a plain-text lowercase string for fast keyword filtering.
func FormatMessage(topic string, recordTime time.Time, raw []byte) (ansiLine string, plainText string) {
	e := Format(topic, recordTime, raw)
	return e.ANSI, e.Plain
}

// collectValues appends every leaf value of a decoded JSON document to sb,
// separated by spaces. Nesting is followed up to a fixed depth.
func collectValues(v any, sb *strings.Builder, depth int) {
	if depth > 6 || sb.Len() > 8192 {
		return
	}
	switch t := v.(type) {
	case map[string]any:
		for _, child := range t {
			collectValues(child, sb, depth+1)
		}
	case []any:
		for _, child := range t {
			collectValues(child, sb, depth+1)
		}
	case nil:
	case string:
		sb.WriteString(sanitize(t))
		sb.WriteByte(' ')
	default:
		fmt.Fprintf(sb, "%v ", t)
	}
}

func formatVGCA(topic string, ts time.Time, obj map[string]any) (string, string) {
	status := getInt(obj, "http_status")
	clientIP := getString(obj, "client_ip")
	nodeName := getString(obj, "node_name")
	if nodeName == "" {
		nodeName = getString(obj, "node_ip")
	}
	method := getString(obj, "request_method")
	uri := truncate(getString(obj, "uri"), 90)
	reqTime := getFloat(obj, "request_time")
	username := getString(obj, "username")
	orgName := getString(obj, "oganization_name")

	var parts []string
	parts = append(parts, fmt.Sprintf("%s%s%s", dim, ts.Format("15:04:05.000"), reset))
	parts = append(parts, fmt.Sprintf("%s[%-13s]%s", topicColor(topic), topic, reset))
	if status > 0 {
		parts = append(parts, colorStatus(status))
	}
	if clientIP != "" {
		parts = append(parts, fmt.Sprintf("%s%-15s%s", cyan, clientIP, reset))
	}
	if method != "" || uri != "" {
		parts = append(parts, fmt.Sprintf("%s%-4s%s %s%s%s", boldWhite, method, reset, white, uri, reset))
	}
	if reqTime > 0 {
		latColor := dim
		if reqTime >= 1000 {
			latColor = boldRed
		} else if reqTime >= 300 {
			latColor = yellow
		}
		parts = append(parts, fmt.Sprintf("%s(%.0fms)%s", latColor, reqTime, reset))
	}
	if username != "" {
		parts = append(parts, fmt.Sprintf("%suser=%s%s", green, username, reset))
	}
	if nodeName != "" {
		parts = append(parts, fmt.Sprintf("%snode=%s%s", dim, nodeName, reset))
	}
	if orgName != "" {
		parts = append(parts, fmt.Sprintf("%sorg=%s%s", dim, truncate(orgName, 36), reset))
	}

	plain := fmt.Sprintf("%s %d %s %s %s %s %s %s", topic, status, clientIP, method, uri, username, nodeName, orgName)
	return strings.Join(parts, " "), strings.ToLower(plain)
}

func formatNginx(topic string, ts time.Time, obj map[string]any) (string, string) {
	status := getInt(obj, "http_status")
	clientIP := getString(obj, "client_ip")
	method := getString(obj, "request_method")
	uri := truncate(getString(obj, "uri"), 90)
	reqTime := getFloat(obj, "request_time")
	nodeIP := getString(obj, "node_ip")

	host := ""
	if extra, ok := obj["extra"].(map[string]any); ok {
		host = getString(extra, "host")
	}

	var parts []string
	parts = append(parts, fmt.Sprintf("%s%s%s", dim, ts.Format("15:04:05.000"), reset))
	parts = append(parts, fmt.Sprintf("%s[%-13s]%s", topicColor(topic), topic, reset))
	if status > 0 {
		parts = append(parts, colorStatus(status))
	}
	if clientIP != "" {
		parts = append(parts, fmt.Sprintf("%s%-15s%s", cyan, clientIP, reset))
	}
	if method != "" || uri != "" {
		parts = append(parts, fmt.Sprintf("%s%-4s%s %s%s%s", boldWhite, method, reset, white, uri, reset))
	}
	if reqTime > 0 {
		latColor := dim
		if reqTime >= 1.0 {
			latColor = boldRed
		} else if reqTime >= 0.3 {
			latColor = yellow
		}
		parts = append(parts, fmt.Sprintf("%s(%.3fs)%s", latColor, reqTime, reset))
	}
	if host != "" {
		parts = append(parts, fmt.Sprintf("%shost=%s%s", dim, host, reset))
	} else if nodeIP != "" {
		parts = append(parts, fmt.Sprintf("%snode=%s%s", dim, nodeIP, reset))
	}

	plain := fmt.Sprintf("%s %d %s %s %s %s %s", topic, status, clientIP, method, uri, host, nodeIP)
	return strings.Join(parts, " "), strings.ToLower(plain)
}

func formatServiceStatus(topic string, ts time.Time, obj map[string]any) (string, string) {
	service := getString(obj, "service")
	status := getString(obj, "status")
	active := getInt(obj, "active")
	nodeName := getString(obj, "node_name")
	nodeIP := getString(obj, "node_ip")

	badge := boldRed + "[DOWN]" + reset
	if active == 1 || strings.EqualFold(status, "active") || strings.EqualFold(status, "running") {
		badge = boldGreen + "[ UP ]" + reset
	}

	ansi := fmt.Sprintf("%s%s%s %s[%-14s]%s %s %s%s%s %s(%s)%s %sservice=%s%s %sstatus=%s%s",
		dim, ts.Format("15:04:05.000"), reset,
		topicColor(topic), topic, reset,
		badge,
		cyan, nodeName, reset,
		dim, nodeIP, reset,
		boldWhite, service, reset,
		dim, status, reset,
	)
	plain := fmt.Sprintf("%s %s %s %s %s", topic, nodeName, nodeIP, service, status)
	return ansi, strings.ToLower(plain)
}

func formatGenericJSON(topic string, ts time.Time, obj map[string]any) (string, string) {
	keys := make([]string, 0, len(obj))
	for k := range obj {
		if k == "timestamp" {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var kvs []string
	for _, k := range keys {
		if len(kvs) >= 8 {
			kvs = append(kvs, dim+"..."+reset)
			break
		}
		v := sanitize(fmt.Sprintf("%v", obj[k]))
		if v == "" || v == "<nil>" {
			continue
		}
		kvs = append(kvs, fmt.Sprintf("%s%s=%s%s%s", dim, k, reset, white, truncate(v, 48)))
	}

	body := strings.Join(kvs, " ")
	ansi := fmt.Sprintf("%s%s%s %s[%s]%s %s%s",
		dim, ts.Format("15:04:05.000"), reset,
		topicColor(topic), topic, reset,
		body, reset,
	)
	return ansi, strings.ToLower(topic + " " + body)
}

func topicColor(topic string) string {
	switch {
	case topic == "vgca_ads_logs":
		return boldMagenta
	case strings.HasPrefix(topic, "va.nginx."):
		return boldCyan
	case topic == "service_status":
		return boldBlue
	default:
		return boldYellow
	}
}

func colorStatus(code int) string {
	switch {
	case code >= 500:
		return fmt.Sprintf("%s[%d]%s", boldRed, code, reset)
	case code >= 400:
		return fmt.Sprintf("%s[%d]%s", boldYellow, code, reset)
	case code >= 300:
		return fmt.Sprintf("%s[%d]%s", yellow, code, reset)
	default:
		return fmt.Sprintf("%s[%d]%s", boldGreen, code, reset)
	}
}

func parseTimestamp(v any) (time.Time, bool) {
	switch t := v.(type) {
	case string:
		t = strings.TrimSpace(t)
		if t == "" {
			return time.Time{}, false
		}
		layouts := []string{
			time.RFC3339Nano,
			time.RFC3339,
			"2006-01-02 15:04:05.999999999",
			"2006-01-02 15:04:05",
		}
		for _, layout := range layouts {
			if parsed, err := time.Parse(layout, t); err == nil {
				return parsed.Local(), true
			}
		}
	case float64:
		if t > 1e12 {
			return time.UnixMilli(int64(t)).Local(), true
		}
		if t > 1e9 {
			return time.Unix(int64(t), 0).Local(), true
		}
	}
	return time.Time{}, false
}

func getString(m map[string]any, key string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	switch s := v.(type) {
	case string:
		return sanitize(s)
	default:
		return sanitize(fmt.Sprintf("%v", s))
	}
}

func getInt(m map[string]any, key string) int {
	v, ok := m[key]
	if !ok || v == nil {
		return 0
	}
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	case string:
		if i, err := strconv.Atoi(strings.TrimSpace(n)); err == nil {
			return i
		}
	}
	return 0
}

func getFloat(m map[string]any, key string) float64 {
	v, ok := m[key]
	if !ok || v == nil {
		return 0
	}
	switch n := v.(type) {
	case float64:
		return n
	case int:
		return float64(n)
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(n), 64); err == nil {
			return f
		}
	}
	return 0
}

func sanitize(s string) string {
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	return strings.TrimSpace(s)
}

func truncate(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen-3] + "..."
}
