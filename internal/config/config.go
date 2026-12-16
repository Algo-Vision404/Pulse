package config

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"
)

const (
	defaultCollectionInterval = 10 * time.Second
	defaultLogLevel           = slog.LevelInfo
)

// Config holds runtime settings for the Pulse agent.
type Config struct {
	HostID             string
	CollectionInterval time.Duration
	LogLevel           slog.Level
}

// Load reads configuration from environment variables and applies defaults.
func Load() (Config, error) {
	return LoadFromLookup(os.LookupEnv, os.Hostname)
}

// LoadFromLookup reads configuration using the provided environment lookup and hostname resolver.
// Accepting these dependencies makes configuration loading deterministic in unit tests.
func LoadFromLookup(
	lookupEnv func(string) (string, bool),
	hostnameFn func() (string, error),
) (Config, error) {
	cfg := Config{
		CollectionInterval: defaultCollectionInterval,
		LogLevel:           defaultLogLevel,
	}

	if rawHost, ok := lookupEnv("PULSE_HOST_ID"); ok && strings.TrimSpace(rawHost) != "" {
		cfg.HostID = strings.TrimSpace(rawHost)
	} else {
		host, err := hostnameFn()
		if err != nil {
			return Config{}, fmt.Errorf("resolve host identifier: %w", err)
		}
		host = strings.TrimSpace(host)
		if host == "" {
			return Config{}, fmt.Errorf("resolved host identifier is empty")
		}
		cfg.HostID = host
	}

	if rawInterval, ok := lookupEnv("PULSE_COLLECTION_INTERVAL"); ok && strings.TrimSpace(rawInterval) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(rawInterval))
		if err != nil {
			return Config{}, fmt.Errorf("parse PULSE_COLLECTION_INTERVAL %q: %w", rawInterval, err)
		}
		if d <= 0 {
			return Config{}, fmt.Errorf("PULSE_COLLECTION_INTERVAL must be positive, got %s", d)
		}
		cfg.CollectionInterval = d
	}

	if rawLevel, ok := lookupEnv("PULSE_LOG_LEVEL"); ok && strings.TrimSpace(rawLevel) != "" {
		lvl, err := parseLogLevel(rawLevel)
		if err != nil {
			return Config{}, err
		}
		cfg.LogLevel = lvl
	}

	return cfg, nil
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
		return 0, fmt.Errorf("invalid PULSE_LOG_LEVEL %q: expected debug, info, warn, or error", raw)
	}
}
