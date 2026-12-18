package config

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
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
	cfg, err := LoadFromSources(
		nil,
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
	if cfg.InternalListenAddr != "127.0.0.1:9108" {
		t.Errorf("InternalListenAddr = %q, want 127.0.0.1:9108", cfg.InternalListenAddr)
	}
	if cfg.PprofListenAddr != "" {
		t.Errorf("PprofListenAddr = %q, want empty by default", cfg.PprofListenAddr)
	}
	if cfg.RemoteWriteURL != "http://localhost:9090/api/v1/write" {
		t.Errorf("RemoteWriteURL = %q", cfg.RemoteWriteURL)
	}
	if cfg.RetryMaxAttempts != 5 {
		t.Errorf("RetryMaxAttempts = %d, want 5", cfg.RetryMaxAttempts)
	}
}

func TestLoadYAMLAndEnvOverride(t *testing.T) {
	yamlCfg := []byte(`
host_id: yaml-host
collection_interval: 15s
log_level: warn
internal_listen_addr: 127.0.0.1:9109
pprof_listen_addr: 127.0.0.1:6060
remote_write_url: http://prom.internal:9090/api/v1/write
remote_write_timeout: 5s
retry_initial_backoff: 500ms
retry_max_backoff: 30s
retry_max_attempts: 3
spool_dir: /var/lib/pulse/spool
spool_max_bytes: 52428800
`)

	cfg, err := LoadFromSources(
		yamlCfg,
		mapLookup(map[string]string{
			"PULSE_HOST_ID":             "env-override-host",
			"PULSE_COLLECTION_INTERVAL": "5s",
			"PULSE_LOG_LEVEL":           "debug",
			"PULSE_PPROF_LISTEN_ADDR":   "127.0.0.1:6061",
			"PULSE_RETRY_MAX_ATTEMPTS":  "8",
		}),
		func() (string, error) { return "ignored", nil },
	)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if cfg.HostID != "env-override-host" {
		t.Errorf("HostID = %q, want env-override-host", cfg.HostID)
	}
	if cfg.CollectionInterval != 5*time.Second {
		t.Errorf("CollectionInterval = %s, want 5s", cfg.CollectionInterval)
	}
	if cfg.LogLevel != slog.LevelDebug {
		t.Errorf("LogLevel = %v, want debug", cfg.LogLevel)
	}
	if cfg.InternalListenAddr != "127.0.0.1:9109" {
		t.Errorf("InternalListenAddr = %q, want 127.0.0.1:9109", cfg.InternalListenAddr)
	}
	if cfg.PprofListenAddr != "127.0.0.1:6061" {
		t.Errorf("PprofListenAddr = %q, want 127.0.0.1:6061", cfg.PprofListenAddr)
	}
	if cfg.RemoteWriteURL != "http://prom.internal:9090/api/v1/write" {
		t.Errorf("RemoteWriteURL = %q", cfg.RemoteWriteURL)
	}
	if cfg.RetryInitialBackoff != 500*time.Millisecond {
		t.Errorf("RetryInitialBackoff = %s, want 500ms", cfg.RetryInitialBackoff)
	}
	if cfg.RetryMaxAttempts != 8 {
		t.Errorf("RetryMaxAttempts = %d, want 8", cfg.RetryMaxAttempts)
	}
	if cfg.SpoolDir != "/var/lib/pulse/spool" {
		t.Errorf("SpoolDir = %q, want /var/lib/pulse/spool", cfg.SpoolDir)
	}
	if cfg.SpoolMaxBytes != 52428800 {
		t.Errorf("SpoolMaxBytes = %d, want 52428800", cfg.SpoolMaxBytes)
	}
}

func TestLoadErrors(t *testing.T) {
	tests := []struct {
		name       string
		yaml       []byte
		env        map[string]string
		hostnameFn func() (string, error)
	}{
		{
			name: "hostname error when PULSE_HOST_ID unset",
			hostnameFn: func() (string, error) {
				return "", errors.New("hostname lookup failed")
			},
		},
		{
			name: "empty hostname",
			hostnameFn: func() (string, error) {
				return "   ", nil
			},
		},
		{
			name:       "invalid collection interval",
			env:        map[string]string{"PULSE_COLLECTION_INTERVAL": "not-a-duration"},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "non-positive collection interval",
			env:        map[string]string{"PULSE_COLLECTION_INTERVAL": "0s"},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "invalid log level",
			env:        map[string]string{"PULSE_LOG_LEVEL": "verbose"},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "invalid remote write url",
			env:        map[string]string{"PULSE_REMOTE_WRITE_URL": "ftp://invalid"},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name: "max backoff smaller than initial backoff",
			env: map[string]string{
				"PULSE_RETRY_INITIAL_BACKOFF": "10s",
				"PULSE_RETRY_MAX_BACKOFF":     "2s",
			},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "negative retry attempts",
			env:        map[string]string{"PULSE_RETRY_MAX_ATTEMPTS": "-1"},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "non-positive spool max bytes",
			env:        map[string]string{"PULSE_SPOOL_MAX_BYTES": "0"},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "invalid spool max bytes int",
			env:        map[string]string{"PULSE_SPOOL_MAX_BYTES": "abc"},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "invalid retry attempts int",
			env:        map[string]string{"PULSE_RETRY_MAX_ATTEMPTS": "abc"},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "non-positive remote write timeout",
			env:        map[string]string{"PULSE_REMOTE_WRITE_TIMEOUT": "0s"},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "non-positive retry initial backoff",
			env:        map[string]string{"PULSE_RETRY_INITIAL_BACKOFF": "0s"},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "malformed yaml",
			yaml:       []byte("collection_interval: [unclosed"),
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "invalid yaml collection_interval",
			yaml:       []byte("collection_interval: bad"),
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "invalid yaml log_level",
			yaml:       []byte("log_level: trace"),
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "invalid yaml remote_write_timeout",
			yaml:       []byte("remote_write_timeout: bad"),
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "invalid yaml retry_initial_backoff",
			yaml:       []byte("retry_initial_backoff: bad"),
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "invalid yaml retry_max_backoff",
			yaml:       []byte("retry_max_backoff: bad"),
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "invalid env remote_write_timeout",
			env:        map[string]string{"PULSE_REMOTE_WRITE_TIMEOUT": "bad"},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "invalid env retry_initial_backoff",
			env:        map[string]string{"PULSE_RETRY_INITIAL_BACKOFF": "bad"},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
		{
			name:       "invalid env retry_max_backoff",
			env:        map[string]string{"PULSE_RETRY_MAX_BACKOFF": "bad"},
			hostnameFn: func() (string, error) { return "host-a", nil },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := LoadFromSources(tc.yaml, mapLookup(tc.env), tc.hostnameFn); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestConfigEnvAllFieldsAndValidate(t *testing.T) {
	cfg, err := LoadFromSources(
		nil,
		mapLookup(map[string]string{
			"PULSE_HOST_ID":               "env-all",
			"PULSE_LOG_LEVEL":             "error",
			"PULSE_INTERNAL_LISTEN_ADDR":  "127.0.0.1:9999",
			"PULSE_REMOTE_WRITE_URL":      "https://prom.example.com/write",
			"PULSE_REMOTE_WRITE_TIMEOUT":  "15s",
			"PULSE_RETRY_INITIAL_BACKOFF": "2s",
			"PULSE_RETRY_MAX_BACKOFF":     "45s",
			"PULSE_SPOOL_DIR":             "/tmp/pulse-spool",
			"PULSE_SPOOL_MAX_BYTES":       "2048",
			"PULSE_RETRY_MAX_ATTEMPTS":    "0",
		}),
		func() (string, error) { return "ignored", nil },
	)
	if err != nil {
		t.Fatalf("LoadFromSources: %v", err)
	}
	if cfg.LogLevel != slog.LevelError || cfg.InternalListenAddr != "127.0.0.1:9999" ||
		cfg.RemoteWriteURL != "https://prom.example.com/write" || cfg.RemoteWriteTimeout != 15*time.Second ||
		cfg.RetryInitialBackoff != 2*time.Second || cfg.RetryMaxBackoff != 45*time.Second ||
		cfg.SpoolDir != "/tmp/pulse-spool" || cfg.SpoolMaxBytes != 2048 {
		t.Fatalf("unexpected env config: %+v", cfg)
	}

	badListen := cfg
	badListen.InternalListenAddr = "   "
	if err := badListen.Validate(); err == nil {
		t.Error("expected Validate error for empty InternalListenAddr")
	}

	badSpoolDir := cfg
	badSpoolDir.SpoolDir = " "
	if err := badSpoolDir.Validate(); err == nil {
		t.Error("expected Validate error for empty SpoolDir")
	}
}

func TestLoadFromFileAndEnvConfigPath(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "pulse.yaml")
	yamlBody := []byte("host_id: file-host\ncollection_interval: 12s\nlog_level: warn\n")
	if err := os.WriteFile(cfgPath, yamlBody, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load(%q): %v", cfgPath, err)
	}
	if cfg.HostID != "file-host" || cfg.CollectionInterval != 12*time.Second || cfg.LogLevel != slog.LevelWarn {
		t.Fatalf("unexpected config from file: %+v", cfg)
	}

	t.Setenv("PULSE_CONFIG_FILE", cfgPath)
	t.Setenv("PULSE_HOST_ID", "env-wins")
	cfgEnv, err := Load("")
	if err != nil {
		t.Fatalf("Load with PULSE_CONFIG_FILE: %v", err)
	}
	if cfgEnv.HostID != "env-wins" {
		t.Errorf("HostID = %q, want env-wins", cfgEnv.HostID)
	}

	if _, err := Load(filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Fatal("expected error for missing config file, got nil")
	}

	// Whitespace-only env var is ignored and "warning" alias maps to slog.LevelWarn.
	cfgWarn, err := LoadFromSources(
		nil,
		mapLookup(map[string]string{
			"PULSE_HOST_ID":   "   ",
			"PULSE_LOG_LEVEL": "warning",
		}),
		func() (string, error) { return "fallback-host", nil },
	)
	if err != nil {
		t.Fatalf("LoadFromSources(warning): %v", err)
	}
	if cfgWarn.HostID != "fallback-host" || cfgWarn.LogLevel != slog.LevelWarn {
		t.Errorf("unexpected config for whitespace host / warning level: %+v", cfgWarn)
	}

	cfgInfo, err := LoadFromSources(
		nil,
		mapLookup(map[string]string{"PULSE_LOG_LEVEL": "info"}),
		func() (string, error) { return "info-host", nil },
	)
	if err != nil {
		t.Fatalf("LoadFromSources(info): %v", err)
	}
	if cfgInfo.LogLevel != slog.LevelInfo {
		t.Errorf("LogLevel = %v, want info", cfgInfo.LogLevel)
	}
}
