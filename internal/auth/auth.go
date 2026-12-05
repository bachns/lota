package auth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"math/big"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	CookieName = "lota_session"
	SessionTTL = 7 * 24 * time.Hour

	// Unambiguous alphanumeric alphabet (excludes 0/O, 1/l/I).
	passwordAlphabet = "ABCDEFGHJKLMNPQRSTUVWXYZabcdefghjkmnpqrstuvwxyz23456789"
)

// GeneratePassword returns a cryptographically random password of length n.
func GeneratePassword(n int) string {
	if n <= 0 {
		n = 8
	}
	max := big.NewInt(int64(len(passwordAlphabet)))
	out := make([]byte, n)
	for i := range out {
		v, err := rand.Int(rand.Reader, max)
		if err != nil {
			panic("crypto/rand failed: " + err.Error())
		}
		out[i] = passwordAlphabet[v.Int64()]
	}
	return string(out)
}

// Manager validates passwords and issues/verifies signed session cookies.
type Manager struct {
	password []byte
	secret   []byte
	now      func() time.Time
}

// NewManager creates an auth manager for the given password.
func NewManager(password string) *Manager {
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		panic("crypto/rand failed: " + err.Error())
	}
	return &Manager{
		password: []byte(password),
		secret:   secret,
		now:      time.Now,
	}
}

// VerifyPassword compares the candidate password in constant time.
func (m *Manager) VerifyPassword(candidate string) bool {
	if len(candidate) == 0 {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(candidate), m.password) == 1
}

// SetSessionCookie writes a signed HttpOnly session cookie to w.
func (m *Manager) SetSessionCookie(w http.ResponseWriter, r *http.Request) {
	exp := m.now().Add(SessionTTL).Unix()
	token := m.signToken(exp)

	http.SetCookie(w, &http.Cookie{
		Name:     CookieName,
		Value:    token,
		Path:     "/",
		MaxAge:   int(SessionTTL.Seconds()),
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   isHTTPS(r),
	})
}

// ClearSessionCookie expires the session cookie.
func (m *Manager) ClearSessionCookie(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     CookieName,
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   isHTTPS(r),
	})
}

// IsAuthenticated checks whether the request carries a valid, unexpired session cookie.
func (m *Manager) IsAuthenticated(r *http.Request) bool {
	c, err := r.Cookie(CookieName)
	if err != nil || c.Value == "" {
		return false
	}
	return m.verifyToken(c.Value)
}

func (m *Manager) signToken(exp int64) string {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		panic("crypto/rand failed: " + err.Error())
	}
	payload := strconv.FormatInt(exp, 10) + "." + hex.EncodeToString(nonce)
	sig := m.mac(payload)
	return payload + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func (m *Manager) verifyToken(token string) bool {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return false
	}
	exp, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || m.now().Unix() > exp {
		return false
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return false
	}
	expected := m.mac(parts[0] + "." + parts[1])
	return hmac.Equal(sig, expected)
}

func (m *Manager) mac(payload string) []byte {
	h := hmac.New(sha256.New, m.secret)
	_, _ = h.Write([]byte(payload))
	return h.Sum(nil)
}

func isHTTPS(r *http.Request) bool {
	if r.TLS != nil {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https")
}
