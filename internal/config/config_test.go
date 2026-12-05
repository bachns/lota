package config

import "testing"

func TestLoadAuthPasswordFromEnv(t *testing.T) {
	t.Setenv("AUTH_PASSWORD", "my-secret")
	cfg := Load()
	if cfg.AuthPassword != "my-secret" {
		t.Fatalf("expected AUTH_PASSWORD=my-secret, got %q", cfg.AuthPassword)
	}
	if cfg.AuthPasswordGenerated {
		t.Fatal("expected AuthPasswordGenerated=false when AUTH_PASSWORD is set")
	}
}

func TestLoadAuthPasswordGeneratedWhenUnset(t *testing.T) {
	t.Setenv("AUTH_PASSWORD", "")
	cfg := Load()
	if len(cfg.AuthPassword) != 8 {
		t.Fatalf("expected generated 8-char password, got %q (len=%d)", cfg.AuthPassword, len(cfg.AuthPassword))
	}
	if !cfg.AuthPasswordGenerated {
		t.Fatal("expected AuthPasswordGenerated=true when AUTH_PASSWORD is empty")
	}
}
