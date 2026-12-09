package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/joho/godotenv"
)

type MetadataConfig struct {
	AppEnv      string
	LogLevel    string
	DatabaseURL string
	DBMaxConns  int32
	DBMinConns  int32
	GRPCPort    string
}

func LoadMetadata() (*MetadataConfig, error) {
	_ = godotenv.Load()

	maxConns, err := parseInt32Env("DB_MAX_CONNS", 25)
	if err != nil {
		return nil, err
	}
	minConns, err := parseInt32Env("DB_MIN_CONNS", 5)
	if err != nil {
		return nil, err
	}

	cfg := &MetadataConfig{
		AppEnv:      getEnv("APP_ENV", "development"),
		LogLevel:    getEnv("LOG_LEVEL", "info"),
		DatabaseURL: os.Getenv("DATABASE_URL"),
		DBMaxConns:  maxConns,
		DBMinConns:  minConns,
		GRPCPort:    getEnv("METADATA_GRPC_PORT", "50051"),
	}

	if cfg.DatabaseURL == "" {
		return nil, fmt.Errorf("DATABASE_URL is required")
	}
	return cfg, nil
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func parseInt32Env(key string, fallback int32) (int32, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.ParseInt(v, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", key, err)
	}
	return int32(n), nil
}

func ParseDurationEnv(key string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", key, err)
	}
	return d, nil
}
