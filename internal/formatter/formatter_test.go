package formatter

import (
	"strings"
	"testing"
	"time"
)

func TestFormatVGCA(t *testing.T) {
	raw := []byte(`{"timestamp":"2026-12-03T23:55:00+07:00","client_ip":"10.1.2.3","node_name":"ads-01","request_method":"POST","uri":"/api/v1/sign","http_status":200,"request_time":42,"username":"alice","oganization_name":"VGCA"}`)
	ansi, plain := FormatMessage("vgca_ads_logs", time.Now(), raw)

	if !strings.Contains(ansi, "vgca_ads_logs") {
		t.Fatalf("expected topic in ansi output, got %q", ansi)
	}
	if !strings.Contains(ansi, "[200]") || !strings.Contains(ansi, "/api/v1/sign") {
		t.Fatalf("expected status and uri in ansi output, got %q", ansi)
	}
	if !strings.Contains(plain, "alice") || !strings.Contains(plain, "10.1.2.3") {
		t.Fatalf("expected plain text to include searchable fields, got %q", plain)
	}
}

func TestFormatNginxAndFallback(t *testing.T) {
	nginxRaw := []byte(`{"client_ip":"10.2.3.4","http_status":502,"request_method":"GET","uri":"/ocsp","request_time":1.234,"extra":{"host":"ocsp.vgca.gov.vn"}}`)
	ansi, _ := FormatMessage("va.nginx.ocsp", time.Now(), nginxRaw)
	if !strings.Contains(ansi, boldRed+"[502]") {
		t.Fatalf("expected red 502 status, got %q", ansi)
	}

	plainRaw := []byte("plain text line\nwith newline")
	ansi2, _ := FormatMessage("custom_topic", time.Now(), plainRaw)
	if strings.Contains(ansi2, "\n") {
		t.Fatalf("expected single line output without newline, got %q", ansi2)
	}
}

func TestFormatEntryJSON(t *testing.T) {
	raw := []byte("{\n  \"level\": \"error\",\n  \"extra\": {\"host\": \"OCSP.Example\"}\n}")
	e := Format("custom_topic", time.Now(), raw)

	if string(e.JSON) != `{"level":"error","extra":{"host":"OCSP.Example"}}` {
		t.Fatalf("expected compacted JSON, got %q", e.JSON)
	}
	if !strings.Contains(e.Plain, "ocsp.example") {
		t.Fatalf("expected nested values to be filterable, got %q", e.Plain)
	}

	notJSON := Format("custom_topic", time.Now(), []byte("plain text"))
	if notJSON.JSON != nil {
		t.Fatalf("expected no JSON for plain text record, got %q", notJSON.JSON)
	}

	big := []byte(`{"blob":"` + strings.Repeat("x", MaxJSONBytes) + `"}`)
	if e := Format("custom_topic", time.Now(), big); e.JSON != nil || e.ANSI == "" {
		t.Fatalf("expected oversize record to skip JSON but keep ANSI")
	}
}

func TestFormatUsesPayloadTimestamp(t *testing.T) {
	raw := []byte(`{"timestamp":"2026-12-03T23:55:00.123+07:00","message":"x"}`)
	e := Format("custom_topic", time.Now(), raw)
	if e.TS.UnixMilli() != time.Date(2026, 12, 3, 16, 55, 0, 123e6, time.UTC).UnixMilli() {
		t.Fatalf("expected payload timestamp, got %v", e.TS)
	}
}
