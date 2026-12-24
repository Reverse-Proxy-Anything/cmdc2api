package config

import (
	"testing"
	"time"
)

func TestLoad_IdleDefaults(t *testing.T) {
	t.Setenv("CC_IDLE_FIRST_BYTE", "")
	t.Setenv("CC_IDLE_STREAM", "")
	t.Setenv("CC_IDLE_BUFFER", "")

	cfg := Load()
	if cfg.IdleFirstByte != 20*time.Second {
		t.Errorf("IdleFirstByte default = %v, want 20s", cfg.IdleFirstByte)
	}
	if cfg.IdleStream != 60*time.Second {
		t.Errorf("IdleStream default = %v, want 60s", cfg.IdleStream)
	}
	if cfg.IdleBuffer != 90*time.Second {
		t.Errorf("IdleBuffer default = %v, want 90s", cfg.IdleBuffer)
	}
}

func TestLoad_IdleEnvOverrides(t *testing.T) {
	t.Setenv("CC_IDLE_FIRST_BYTE", "15s")
	t.Setenv("CC_IDLE_STREAM", "2m")
	t.Setenv("CC_IDLE_BUFFER", "1500ms")

	cfg := Load()
	if cfg.IdleFirstByte != 15*time.Second {
		t.Errorf("IdleFirstByte = %v, want 15s", cfg.IdleFirstByte)
	}
	if cfg.IdleStream != 2*time.Minute {
		t.Errorf("IdleStream = %v, want 2m", cfg.IdleStream)
	}
	if cfg.IdleBuffer != 1500*time.Millisecond {
		t.Errorf("IdleBuffer = %v, want 1500ms", cfg.IdleBuffer)
	}
}

func TestLoad_IdleInvalidAndNonPositiveFallback(t *testing.T) {
	cases := []struct {
		name string
		val  string
	}{
		{"invalid string", "not-a-duration"},
		{"missing unit", "30"},
		{"zero", "0s"},
		{"negative", "-10s"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("CC_IDLE_FIRST_BYTE", tc.val)
			t.Setenv("CC_IDLE_STREAM", tc.val)
			t.Setenv("CC_IDLE_BUFFER", tc.val)

			cfg := Load()
			if cfg.IdleFirstByte != 20*time.Second {
				t.Errorf("IdleFirstByte(%q) = %v, want fallback 20s", tc.val, cfg.IdleFirstByte)
			}
			if cfg.IdleStream != 60*time.Second {
				t.Errorf("IdleStream(%q) = %v, want fallback 60s", tc.val, cfg.IdleStream)
			}
			if cfg.IdleBuffer != 90*time.Second {
				t.Errorf("IdleBuffer(%q) = %v, want fallback 90s", tc.val, cfg.IdleBuffer)
			}
		})
	}
}
