package config

import (
	"os"
	"strconv"
	"strings"

	"lota/internal/auth"
)

type Config struct {
	ListenAddr            string
	Brokers               []string
	AllowedTopics         []string
	DefaultTopic          string
	DefaultRate           int
	DemoMode              bool
	AuthPassword          string
	AuthPasswordGenerated bool
}

func Load() Config {
	brokersRaw := getEnv("REDPANDA_BROKERS", "192.0.2.44:9092,192.0.2.45:9092,192.0.2.46:9092")
	topicsRaw := getEnv("ALLOWED_TOPICS", "vgca_ads_logs,va.nginx.ocsp,va.nginx.tsa,va.nginx.gmon,va.nginx.crt,va.nginx.crl,service_status")
	defaultTopic := getEnv("DEFAULT_TOPIC", "vgca_ads_logs")

	allowed := splitCSV(topicsRaw)
	if len(allowed) == 0 {
		allowed = []string{defaultTopic}
	}

	// Ensure defaultTopic is in allowed list.
	found := false
	for _, t := range allowed {
		if t == defaultTopic {
			found = true
			break
		}
	}
	if !found {
		allowed = append([]string{defaultTopic}, allowed...)
	}

	authPassword := strings.TrimSpace(os.Getenv("AUTH_PASSWORD"))
	generated := false
	if authPassword == "" {
		authPassword = auth.GeneratePassword(8)
		generated = true
	}

	return Config{
		ListenAddr:            getEnv("LISTEN_ADDR", ":8080"),
		Brokers:               splitCSV(brokersRaw),
		AllowedTopics:         allowed,
		DefaultTopic:          defaultTopic,
		DefaultRate:           getEnvInt("DEFAULT_RATE", 60),
		DemoMode:              getEnvBool("DEMO_MODE", false),
		AuthPassword:          authPassword,
		AuthPasswordGenerated: generated,
	}
}

func (c Config) IsTopicAllowed(topic string) bool {
	for _, t := range c.AllowedTopics {
		if t == topic {
			return true
		}
	}
	return false
}

func getEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			return n
		}
	}
	return fallback
}

func getEnvBool(key string, fallback bool) bool {
	if v := strings.TrimSpace(strings.ToLower(os.Getenv(key))); v != "" {
		return v == "1" || v == "true" || v == "yes"
	}
	return fallback
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	return out
}
