package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	metadatav1 "github.com/Inf-R/assetflow/gen/proto/metadata/v1"
	"github.com/Inf-R/assetflow/internal/config"
	"github.com/Inf-R/assetflow/internal/worker"
	workerkafka "github.com/Inf-R/assetflow/internal/worker/kafka"
	"github.com/Inf-R/assetflow/pkg/s3client"
	"github.com/Inf-R/assetflow/pkg/telemetry"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	cfg, err := config.LoadWorker()
	if err != nil {
		slog.Error("failed to load media-worker config", slog.Any("error", err))
		os.Exit(1)
	}

	logger := newLogger(cfg.LogLevel)
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := telemetry.InitTracer(ctx, "media-worker", cfg.OTLPEndpoint)
	if err != nil {
		logger.Warn("failed to initialize OpenTelemetry tracer, continuing without tracing", slog.Any("error", err))
	} else {
		defer func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = shutdownTracer(shutCtx)
		}()
	}

	// 1. gRPC client to metadata-service with OTel trace propagation
	grpcConn, err := grpc.NewClient(
		cfg.MetadataGRPCAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	)
	if err != nil {
		logger.Error("failed to connect to metadata-service gRPC", slog.Any("error", err))
		os.Exit(1)
	}
	defer func() { _ = grpcConn.Close() }()
	metadataClient := metadatav1.NewMetadataServiceClient(grpcConn)

	// 2. S3-compatible object storage client (RustFS / AWS S3)
	s3Client, err := s3client.New(ctx, cfg.S3)
	if err != nil {
		logger.Error("failed to initialize S3 client", slog.Any("error", err))
		os.Exit(1)
	}

	// 3. Redpanda / Kafka consumer group + DLQ publisher
	consumer, err := workerkafka.NewConsumer(
		cfg.KafkaBrokers,
		cfg.KafkaConsumerGroup,
		cfg.KafkaTopicMediaUploaded,
		cfg.KafkaTopicMediaDLQ,
		logger,
	)
	if err != nil {
		logger.Error("failed to initialize Kafka consumer", slog.Any("error", err))
		os.Exit(1)
	}
	defer consumer.Close()

	pipeline := worker.NewPipeline(metadataClient, s3Client, consumer, cfg.MaxUploadSizeBytes, logger)

	logger.Info("starting AssetFlow media-worker (Kafka Consumer)",
		slog.String("consumer_group", cfg.KafkaConsumerGroup),
		slog.String("topic", cfg.KafkaTopicMediaUploaded),
		slog.String("dlq_topic", cfg.KafkaTopicMediaDLQ),
		slog.String("metadata_grpc", cfg.MetadataGRPCAddr),
		slog.String("env", cfg.AppEnv),
	)

	if err := consumer.Run(ctx, pipeline); err != nil {
		logger.Error("media-worker exited with error", slog.Any("error", err))
		os.Exit(1)
	}
	logger.Info("media-worker stopped cleanly")
}

func newLogger(levelStr string) *slog.Logger {
	var level slog.Level
	switch strings.ToLower(levelStr) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
}
