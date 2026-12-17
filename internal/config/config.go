package config

import (
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	defaultCollectionInterval = 10 * time.Second
	defaultLogLevel           = slog.LevelInfo
	defaultInternalListenAddr = "127.0.0.1:9108"
	defaultRemoteWriteURL     = "http://localhost:9090/api/v1/write"
	defaultRemoteWriteTimeout = 10 * time.Second
	defaultRetryInitial       = 1 * time.Second
	defaultRetryMax           = 60 * time.Second
	defaultRetryMaxAttempts   = 5
	defaultSpoolDir           = "./data/spool"
	defaultSpoolMaxBytes      = int64(100 * 1024 * 1024) // 100 MiB
)

// Config holds runtime settings for the Pulse agent.
type Config struct {
	HostID              string
	CollectionInterval  time.Duration
	LogLevel            slog.Level
	InternalListenAddr  string
	PprofListenAddr     string
	RemoteWriteURL      string
	RemoteWriteTimeout  time.Duration
	RetryInitialBackoff time.Duration
	RetryMaxBackoff     time.Duration
	RetryMaxAttempts    int
	SpoolDir            string
	SpoolMaxBytes       int64
}

type fileConfig struct {
	HostID              string `yaml:"host_id"`
	CollectionInterval  string `yaml:"collection_interval"`
	LogLevel            string `yaml:"log_level"`
	InternalListenAddr  string `yaml:"internal_listen_addr"`
	PprofListenAddr     string `yaml:"pprof_listen_addr"`
	RemoteWriteURL      string `yaml:"remote_write_url"`
	RemoteWriteTimeout  string `yaml:"remote_write_timeout"`
	RetryInitialBackoff string `yaml:"retry_initial_backoff"`
	RetryMaxBackoff     string `yaml:"retry_max_backoff"`
	RetryMaxAttempts    *int   `yaml:"retry_max_attempts"`
	SpoolDir            string `yaml:"spool_dir"`
	SpoolMaxBytes       *int64 `yaml:"spool_max_bytes"`
}

// Load reads optional YAML configuration (from configPath or PULSE_CONFIG_FILE),
// applies environment variable overrides, resolves defaults, and validates all fields.
func Load(configPath string) (Config, error) {
	if strings.TrimSpace(configPath) == "" {
		if envPath, ok := os.LookupEnv("PULSE_CONFIG_FILE"); ok {
			configPath = strings.TrimSpace(envPath)
		}
	}

	var rawYAML []byte
	if configPath != "" {
		b, err := os.ReadFile(configPath)
		if err != nil {
			return Config{}, fmt.Errorf("read config file %q: %w", configPath, err)
		}
		rawYAML = b
	}

	return LoadFromSources(rawYAML, os.LookupEnv, os.Hostname)
}

// LoadFromSources builds and validates Config from optional YAML bytes, an environment
// lookup function, and a hostname resolver. Environment variables override file values.
func LoadFromSources(
	yamlBytes []byte,
	lookupEnv func(string) (string, bool),
	hostnameFn func() (string, error),
) (Config, error) {
	cfg := Config{
		CollectionInterval:  defaultCollectionInterval,
		LogLevel:            defaultLogLevel,
		InternalListenAddr:  defaultInternalListenAddr,
		RemoteWriteURL:      defaultRemoteWriteURL,
		RemoteWriteTimeout:  defaultRemoteWriteTimeout,
		RetryInitialBackoff: defaultRetryInitial,
		RetryMaxBackoff:     defaultRetryMax,
		RetryMaxAttempts:    defaultRetryMaxAttempts,
		SpoolDir:            defaultSpoolDir,
		SpoolMaxBytes:       defaultSpoolMaxBytes,
	}

	if len(yamlBytes) > 0 {
		if err := applyYAML(&cfg, yamlBytes); err != nil {
			return Config{}, err
		}
	}

	if err := applyEnv(&cfg, lookupEnv); err != nil {
		return Config{}, err
	}

	if cfg.HostID == "" {
		host, err := hostnameFn()
		if err != nil {
			return Config{}, fmt.Errorf("resolve host identifier: %w", err)
		}
		cfg.HostID = strings.TrimSpace(host)
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func applyYAML(cfg *Config, yamlBytes []byte) error {
	var fc fileConfig
	if err := yaml.Unmarshal(yamlBytes, &fc); err != nil {
		return fmt.Errorf("parse yaml config: %w", err)
	}

	if v := strings.TrimSpace(fc.HostID); v != "" {
		cfg.HostID = v
	}
	if v := strings.TrimSpace(fc.CollectionInterval); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse config collection_interval %q: %w", v, err)
		}
		cfg.CollectionInterval = d
	}
	if v := strings.TrimSpace(fc.LogLevel); v != "" {
		lvl, err := parseLogLevel(v)
		if err != nil {
			return err
		}
		cfg.LogLevel = lvl
	}
	if v := strings.TrimSpace(fc.InternalListenAddr); v != "" {
		cfg.InternalListenAddr = v
	}
	if v := strings.TrimSpace(fc.PprofListenAddr); v != "" {
		cfg.PprofListenAddr = v
	}
	if v := strings.TrimSpace(fc.RemoteWriteURL); v != "" {
		cfg.RemoteWriteURL = v
	}
	if v := strings.TrimSpace(fc.RemoteWriteTimeout); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse config remote_write_timeout %q: %w", v, err)
		}
		cfg.RemoteWriteTimeout = d
	}
	if v := strings.TrimSpace(fc.RetryInitialBackoff); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse config retry_initial_backoff %q: %w", v, err)
		}
		cfg.RetryInitialBackoff = d
	}
	if v := strings.TrimSpace(fc.RetryMaxBackoff); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse config retry_max_backoff %q: %w", v, err)
		}
		cfg.RetryMaxBackoff = d
	}
	if fc.RetryMaxAttempts != nil {
		cfg.RetryMaxAttempts = *fc.RetryMaxAttempts
	}
	if v := strings.TrimSpace(fc.SpoolDir); v != "" {
		cfg.SpoolDir = v
	}
	if fc.SpoolMaxBytes != nil {
		cfg.SpoolMaxBytes = *fc.SpoolMaxBytes
	}

	return nil
}

func applyEnv(cfg *Config, lookupEnv func(string) (string, bool)) error {
	if v, ok := lookupTrimmed(lookupEnv, "PULSE_HOST_ID"); ok {
		cfg.HostID = v
	}
	if v, ok := lookupTrimmed(lookupEnv, "PULSE_COLLECTION_INTERVAL"); ok {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse PULSE_COLLECTION_INTERVAL %q: %w", v, err)
		}
		cfg.CollectionInterval = d
	}
	if v, ok := lookupTrimmed(lookupEnv, "PULSE_LOG_LEVEL"); ok {
		lvl, err := parseLogLevel(v)
		if err != nil {
			return err
		}
		cfg.LogLevel = lvl
	}
	if v, ok := lookupTrimmed(lookupEnv, "PULSE_INTERNAL_LISTEN_ADDR"); ok {
		cfg.InternalListenAddr = v
	}
	if v, ok := lookupTrimmed(lookupEnv, "PULSE_PPROF_LISTEN_ADDR"); ok {
		cfg.PprofListenAddr = v
	}
	if v, ok := lookupTrimmed(lookupEnv, "PULSE_REMOTE_WRITE_URL"); ok {
		cfg.RemoteWriteURL = v
	}
	if v, ok := lookupTrimmed(lookupEnv, "PULSE_REMOTE_WRITE_TIMEOUT"); ok {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse PULSE_REMOTE_WRITE_TIMEOUT %q: %w", v, err)
		}
		cfg.RemoteWriteTimeout = d
	}
	if v, ok := lookupTrimmed(lookupEnv, "PULSE_RETRY_INITIAL_BACKOFF"); ok {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse PULSE_RETRY_INITIAL_BACKOFF %q: %w", v, err)
		}
		cfg.RetryInitialBackoff = d
	}
	if v, ok := lookupTrimmed(lookupEnv, "PULSE_RETRY_MAX_BACKOFF"); ok {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse PULSE_RETRY_MAX_BACKOFF %q: %w", v, err)
		}
		cfg.RetryMaxBackoff = d
	}
	if v, ok := lookupTrimmed(lookupEnv, "PULSE_RETRY_MAX_ATTEMPTS"); ok {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("parse PULSE_RETRY_MAX_ATTEMPTS %q: %w", v, err)
		}
		cfg.RetryMaxAttempts = n
	}
	if v, ok := lookupTrimmed(lookupEnv, "PULSE_SPOOL_DIR"); ok {
		cfg.SpoolDir = v
	}
	if v, ok := lookupTrimmed(lookupEnv, "PULSE_SPOOL_MAX_BYTES"); ok {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return fmt.Errorf("parse PULSE_SPOOL_MAX_BYTES %q: %w", v, err)
		}
		cfg.SpoolMaxBytes = n
	}

	return nil
}

// Validate checks invariants across all configuration fields.
func (c Config) Validate() error {
	if strings.TrimSpace(c.HostID) == "" {
		return fmt.Errorf("host identifier must not be empty")
	}
	if c.CollectionInterval <= 0 {
		return fmt.Errorf("collection_interval must be positive, got %s", c.CollectionInterval)
	}
	if strings.TrimSpace(c.InternalListenAddr) == "" {
		return fmt.Errorf("internal_listen_addr must not be empty")
	}
	u, err := url.Parse(c.RemoteWriteURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid remote_write_url %q: must be a valid http/https URL", c.RemoteWriteURL)
	}
	if c.RemoteWriteTimeout <= 0 {
		return fmt.Errorf("remote_write_timeout must be positive, got %s", c.RemoteWriteTimeout)
	}
	if c.RetryInitialBackoff <= 0 {
		return fmt.Errorf("retry_initial_backoff must be positive, got %s", c.RetryInitialBackoff)
	}
	if c.RetryMaxBackoff < c.RetryInitialBackoff {
		return fmt.Errorf("retry_max_backoff (%s) must be >= retry_initial_backoff (%s)", c.RetryMaxBackoff, c.RetryInitialBackoff)
	}
	if c.RetryMaxAttempts < 0 {
		return fmt.Errorf("retry_max_attempts must be >= 0, got %d", c.RetryMaxAttempts)
	}
	if strings.TrimSpace(c.SpoolDir) == "" {
		return fmt.Errorf("spool_dir must not be empty")
	}
	if c.SpoolMaxBytes <= 0 {
		return fmt.Errorf("spool_max_bytes must be positive, got %d", c.SpoolMaxBytes)
	}
	return nil
}

func lookupTrimmed(lookupEnv func(string) (string, bool), key string) (string, bool) {
	raw, ok := lookupEnv(key)
	if !ok {
		return "", false
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", false
	}
	return trimmed, true
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("invalid log level %q: expected debug, info, warn, or error", raw)
	}
}
