package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	DatabaseURL       string
	HTTPAddr          string
	GRPCAddr          string
	APIKey            string
	HeartbeatTTL      time.Duration
	ReaperInterval    time.Duration
	DispatchInterval  time.Duration
	DispatchWait      time.Duration
	LeaseDuration     time.Duration
	MaxLogsPerAttempt int
}

func Load() Config {
	return Config{
		DatabaseURL:       getenv("ORBIT_DATABASE_URL", "postgres://orbit:orbit@localhost:5432/orbit?sslmode=disable"),
		HTTPAddr:          getenv("ORBIT_HTTP_ADDR", ":8080"),
		GRPCAddr:          getenv("ORBIT_GRPC_ADDR", ":9090"),
		APIKey:            getenv("ORBIT_API_KEY", "orbit-dev-key"),
		HeartbeatTTL:      mustDuration("ORBIT_HEARTBEAT_TTL", "20s"),
		ReaperInterval:    mustDuration("ORBIT_REAPER_INTERVAL", "10s"),
		DispatchInterval:  mustDuration("ORBIT_DISPATCH_INTERVAL", "2s"),
		DispatchWait:      mustDuration("ORBIT_DISPATCH_WAIT", "2s"),
		LeaseDuration:     mustDuration("ORBIT_LEASE_DURATION", "30s"),
		MaxLogsPerAttempt: mustInt("ORBIT_MAX_LOG_ROWS_PER_ATTEMPT", 500),
	}
}

func getenv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func mustDuration(key, fallback string) time.Duration {
	raw := getenv(key, fallback)
	value, err := time.ParseDuration(raw)
	if err != nil {
		panic(err)
	}
	return value
}

func mustInt(key string, fallback int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		panic(err)
	}
	return value
}
