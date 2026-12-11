package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

type MetadataConfig struct {
	AppEnv       string
	LogLevel     string
	DatabaseURL  string
	DBMaxConns   int32
	DBMinConns   int32
	GRPCPort     string
	OTLPEndpoint string
}

type S3Config struct {
	Endpoint         string
	PublicEndpoint   string
	UseSSL           bool
	AccessKey        string
	SecretKey        string
	Bucket           string
	Region           string
	PresignUploadTTL time.Duration
	PresignGetTTL    time.Duration
}

type GatewayConfig struct {
	AppEnv                  string
	LogLevel                string
	HTTPPort                string
	MetadataGRPCAddr        string
	JWTSecret               string
	JWTExpiresIn            time.Duration
	MaxUploadSizeBytes      int64
	S3                      S3Config
	KafkaBrokers            []string
	KafkaTopicMediaUploaded string
	OTLPEndpoint            string
}

type WorkerConfig struct {
	AppEnv                  string
	LogLevel                string
	MetadataGRPCAddr        string
	S3                      S3Config
	KafkaBrokers            []string
	KafkaTopicMediaUploaded string
	KafkaTopicMediaDLQ      string
	KafkaConsumerGroup      string
	MaxUploadSizeBytes      int64
	OTLPEndpoint            string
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
		AppEnv:       getEnv("APP_ENV", "development"),
		LogLevel:     getEnv("LOG_LEVEL", "info"),
		DatabaseURL:  os.Getenv("DATABASE_URL"),
		DBMaxConns:   maxConns,
		DBMinConns:   minConns,
		GRPCPort:     getEnv("METADATA_GRPC_PORT", "50051"),
		OTLPEndpoint: os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
	}

	if cfg.DatabaseURL == "" {
		return nil, fmt.Errorf("DATABASE_URL is required")
	}
	return cfg, nil
}

func LoadGateway() (*GatewayConfig, error) {
	_ = godotenv.Load()

	jwtTTL, err := ParseDurationEnv("JWT_EXPIRES_IN", 24*time.Hour)
	if err != nil {
		return nil, err
	}
	maxBytes, err := parseInt64Env("MAX_UPLOAD_SIZE_BYTES", 15*1024*1024)
	if err != nil {
		return nil, err
	}
	s3Cfg, err := loadS3Config()
	if err != nil {
		return nil, err
	}

	cfg := &GatewayConfig{
		AppEnv:                  getEnv("APP_ENV", "development"),
		LogLevel:                getEnv("LOG_LEVEL", "info"),
		HTTPPort:                getEnv("GATEWAY_HTTP_PORT", "8081"),
		MetadataGRPCAddr:        getEnv("METADATA_GRPC_ADDR", "localhost:50051"),
		JWTSecret:               os.Getenv("JWT_SECRET"),
		JWTExpiresIn:            jwtTTL,
		MaxUploadSizeBytes:      maxBytes,
		S3:                      s3Cfg,
		KafkaBrokers:            parseCSVEnv("KAFKA_BROKERS", "localhost:19092"),
		KafkaTopicMediaUploaded: getEnv("KAFKA_TOPIC_MEDIA_UPLOADED", "media.uploaded"),
		OTLPEndpoint:            os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
	}

	if len(cfg.JWTSecret) < 16 {
		return nil, fmt.Errorf("JWT_SECRET must be at least 16 characters")
	}
	return cfg, nil
}

func LoadWorker() (*WorkerConfig, error) {
	_ = godotenv.Load()

	maxBytes, err := parseInt64Env("MAX_UPLOAD_SIZE_BYTES", 15*1024*1024)
	if err != nil {
		return nil, err
	}
	s3Cfg, err := loadS3Config()
	if err != nil {
		return nil, err
	}

	return &WorkerConfig{
		AppEnv:                  getEnv("APP_ENV", "development"),
		LogLevel:                getEnv("LOG_LEVEL", "info"),
		MetadataGRPCAddr:        getEnv("METADATA_GRPC_ADDR", "localhost:50051"),
		S3:                      s3Cfg,
		KafkaBrokers:            parseCSVEnv("KAFKA_BROKERS", "localhost:19092"),
		KafkaTopicMediaUploaded: getEnv("KAFKA_TOPIC_MEDIA_UPLOADED", "media.uploaded"),
		KafkaTopicMediaDLQ:      getEnv("KAFKA_TOPIC_MEDIA_DLQ", "media.uploaded.dlq"),
		KafkaConsumerGroup:      getEnv("KAFKA_CONSUMER_GROUP", "assetflow-media-workers"),
		MaxUploadSizeBytes:      maxBytes,
		OTLPEndpoint:            os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
	}, nil
}

func loadS3Config() (S3Config, error) {
	uploadTTL, err := ParseDurationEnv("PRESIGN_UPLOAD_TTL", 5*time.Minute)
	if err != nil {
		return S3Config{}, err
	}
	downloadTTL, err := ParseDurationEnv("PRESIGN_DOWNLOAD_TTL", time.Minute)
	if err != nil {
		return S3Config{}, err
	}
	useSSL, err := parseBoolEnv("S3_USE_SSL", false)
	if err != nil {
		return S3Config{}, err
	}

	endpoint := getEnv("S3_ENDPOINT", "localhost:9000")
	pubEndpoint := getEnv("S3_PUBLIC_ENDPOINT", endpoint)

	return S3Config{
		Endpoint:         endpoint,
		PublicEndpoint:   pubEndpoint,
		UseSSL:           useSSL,
		AccessKey:        getEnv("S3_ACCESS_KEY", "minioadmin"),
		SecretKey:        getEnv("S3_SECRET_KEY", "minioadmin123"),
		Bucket:           getEnv("S3_BUCKET", "assetflow-media"),
		Region:           getEnv("S3_REGION", "us-east-1"),
		PresignUploadTTL: uploadTTL,
		PresignGetTTL:    downloadTTL,
	}, nil
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func parseCSVEnv(key, fallback string) []string {
	raw := getEnv(key, fallback)
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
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

func parseInt64Env(key string, fallback int64) (int64, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", key, err)
	}
	return n, nil
}

func parseBoolEnv(key string, fallback bool) (bool, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("invalid %s: %w", key, err)
	}
	return b, nil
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
