package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestGeneratePassword(t *testing.T) {
	p1 := GeneratePassword(8)
	p2 := GeneratePassword(8)
	if len(p1) != 8 || len(p2) != 8 {
		t.Fatalf("expected length 8, got %d and %d", len(p1), len(p2))
	}
	if p1 == p2 {
		t.Fatalf("expected distinct random passwords, both were %q", p1)
	}
}

func TestVerifyPassword(t *testing.T) {
	m := NewManager("s3cr3t88")
	if !m.VerifyPassword("s3cr3t88") {
		t.Fatal("expected correct password to verify")
	}
	if m.VerifyPassword("wrong") || m.VerifyPassword("") {
		t.Fatal("expected wrong/empty password to fail")
	}
}

func TestSessionCookieRoundTripAndExpiry(t *testing.T) {
	m := NewManager("testpass")
	now := time.Unix(1_700_000_000, 0)
	m.now = func() time.Time { return now }

	req := httptest.NewRequest(http.MethodPost, "/api/login", nil)
	req.Header.Set("X-Forwarded-Proto", "https")
	rec := httptest.NewRecorder()
	m.SetSessionCookie(rec, req)

	cookies := rec.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("expected 1 cookie, got %d", len(cookies))
	}
	c := cookies[0]
	if !c.HttpOnly || !c.Secure || c.Name != CookieName {
		t.Fatalf("unexpected cookie attributes: %+v", c)
	}

	authedReq := httptest.NewRequest(http.MethodGet, "/", nil)
	authedReq.AddCookie(c)
	if !m.IsAuthenticated(authedReq) {
		t.Fatal("expected valid session cookie to authenticate")
	}

	// Tampered cookie must fail.
	tampered := *c
	tampered.Value += "x"
	tamperedReq := httptest.NewRequest(http.MethodGet, "/", nil)
	tamperedReq.AddCookie(&tampered)
	if m.IsAuthenticated(tamperedReq) {
		t.Fatal("expected tampered cookie to be rejected")
	}

	// Expired cookie must fail.
	m.now = func() time.Time { return now.Add(SessionTTL + time.Second) }
	if m.IsAuthenticated(authedReq) {
		t.Fatal("expected expired cookie to be rejected")
	}
}
