package config

import (
	"errors"
	"log/slog"
	"testing"
	"time"
)

func mapLookup(env map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		val, ok := env[key]
		return val, ok
	}
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := LoadFromLookup(
		mapLookup(nil),
		func() (string, error) { return "test-linux-host", nil },
	)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if cfg.HostID != "test-linux-host" {
		t.Errorf("HostID = %q, want %q", cfg.HostID, "test-linux-host")
	}
	if cfg.CollectionInterval != 10*time.Second {
		t.Errorf("CollectionInterval = %s, want 10s", cfg.CollectionInterval)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("LogLevel = %v, want %v", cfg.LogLevel, slog.LevelInfo)
	}
}

func TestLoadOverrides(t *testing.T) {
	cfg, err := LoadFromLookup(
		mapLookup(map[string]string{
			"PULSE_HOST_ID":             "prod-node-01",
			"PULSE_COLLECTION_INTERVAL": "5s",
			"PULSE_LOG_LEVEL":           "debug",
		}),
		func() (string, error) { return "ignored", nil },
	)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if cfg.HostID != "prod-node-01" {
		t.Errorf("HostID = %q, want %q", cfg.HostID, "prod-node-01")
	}
	if cfg.CollectionInterval != 5*time.Second {
		t.Errorf("CollectionInterval = %s, want 5s", cfg.CollectionInterval)
	}
	if cfg.LogLevel != slog.LevelDebug {
		t.Errorf("LogLevel = %v, want %v", cfg.LogLevel, slog.LevelDebug)
	}
}

func TestLoadErrors(t *testing.T) {
	tests := []struct {
		name       string
		env        map[string]string
		hostnameFn func() (string, error)
	}{
		{
			name: "hostname error when PULSE_HOST_ID unset",
			env:  nil,
			hostnameFn: func() (string, error) {
				return "", errors.New("hostname lookup failed")
			},
		},
		{
			name: "empty hostname",
			env:  nil,
			hostnameFn: func() (string, error) {
				return "   ", nil
			},
		},
		{
			name: "invalid collection interval",
			env: map[string]string{
				"PULSE_COLLECTION_INTERVAL": "not-a-duration",
			},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name: "non-positive collection interval",
			env: map[string]string{
				"PULSE_COLLECTION_INTERVAL": "0s",
			},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name: "invalid log level",
			env: map[string]string{
				"PULSE_LOG_LEVEL": "verbose",
			},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := LoadFromLookup(mapLookup(tc.env), tc.hostnameFn); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}
