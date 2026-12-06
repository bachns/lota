package formatter

import (
	"testing"
	"time"
)

var benchVGCA = []byte(`{"timestamp":"2026-12-05T16:28:58.032617271+07:00","trace_id":"294a37f37b492dee","client_ip":"10.36.29.88","node_name":"ads-node-02","node_ip":"10.36.13.42","request_method":"GET","uri":"/tsa/timestamp","http_status":400,"request_time":82,"username":"vgca_signer","oganization_name":"VGCA-DEMO","cert":{"serial":"544E25E7C0A17C65","issuer":"VGCA Demo CA"}}`)

func BenchmarkFormatVGCA(b *testing.B) {
	now := time.Now()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = Format("vgca_ads_logs", now, benchVGCA)
	}
}
