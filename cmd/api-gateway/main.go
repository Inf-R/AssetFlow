package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	_ "github.com/Inf-R/assetflow/docs"
	metadatav1 "github.com/Inf-R/assetflow/gen/proto/metadata/v1"
	"github.com/Inf-R/assetflow/internal/config"
	"github.com/Inf-R/assetflow/internal/gateway/handler"
	"github.com/Inf-R/assetflow/internal/gateway/kafka"
	"github.com/Inf-R/assetflow/internal/gateway/service"
	"github.com/Inf-R/assetflow/pkg/jwt"
	"github.com/Inf-R/assetflow/pkg/s3client"
	"github.com/Inf-R/assetflow/pkg/telemetry"
	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// @title           AssetFlow API Gateway
// @version         1.0
// @description     Distributed Media & Document Processing Pipeline — REST Gateway with S3 Presigned URLs, gRPC Metadata Service, Redpanda/Kafka Event Streaming, OpenTelemetry Tracing, and Prometheus Metrics.
// @BasePath        /
// @securityDefinitions.apikey BearerAuth
// @in              header
// @name            Authorization
// @description     Enter your JWT token as: Bearer <token>
func main() {
	healthCheck := flag.Bool("healthcheck", false, "run HTTP health probe against local gateway and exit")
	flag.Parse()
	if *healthCheck {
		os.Exit(runHealthProbe())
	}

	cfg, err := config.LoadGateway()
	if err != nil {
		slog.Error("failed to load api-gateway config", slog.Any("error", err))
		os.Exit(1)
	}

	logger := newLogger(cfg.LogLevel)
	slog.SetDefault(logger)

	if cfg.AppEnv == "production" || cfg.AppEnv == "staging" {
		gin.SetMode(gin.ReleaseMode)
	}

	ctx := context.Background()

	shutdownTracer, err := telemetry.InitTracer(ctx, "api-gateway", cfg.OTLPEndpoint)
	if err != nil {
		logger.Warn("failed to initialize OpenTelemetry tracer, continuing without tracing", slog.Any("error", err))
	} else {
		defer func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = shutdownTracer(shutCtx)
		}()
	}

	// 1. gRPC connection to metadata-service with OTel trace propagation
	grpcConn, err := grpc.NewClient(
		cfg.MetadataGRPCAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	)
	if err != nil {
		logger.Error("failed to initialize metadata-service gRPC client", slog.Any("error", err))
		os.Exit(1)
	}
	defer func() { _ = grpcConn.Close() }()

	metadataClient := metadatav1.NewMetadataServiceClient(grpcConn)
	metadataHealth := healthpb.NewHealthClient(grpcConn)

	// 2. S3-compatible Object Storage client & presigner (RustFS / MinIO / AWS S3)
	s3Client, err := s3client.New(ctx, cfg.S3)
	if err != nil {
		logger.Error("failed to initialize S3 client", slog.Any("error", err))
		os.Exit(1)
	}
	if err := s3Client.EnsureBucket(ctx); err != nil {
		logger.Warn("s3 bucket bootstrap warning", slog.String("bucket", cfg.S3.Bucket), slog.Any("error", err))
	}

	// 3. Redpanda / Kafka event producer
	kafkaProducer, err := kafka.NewProducer(cfg.KafkaBrokers, cfg.KafkaTopicMediaUploaded)
	if err != nil {
		logger.Error("failed to initialize Kafka producer", slog.Any("error", err))
		os.Exit(1)
	}
	defer kafkaProducer.Close()

	// 4. Wire service & HTTP router
	jwtManager := jwt.NewManager(cfg.JWTSecret, cfg.JWTExpiresIn)
	gwSvc := service.NewGatewayService(
		metadataClient,
		s3Client,
		kafkaProducer,
		jwtManager,
		cfg.MaxUploadSizeBytes,
		cfg.S3.PresignUploadTTL,
		cfg.S3.PresignGetTTL,
	)

	router := handler.NewRouter(handler.RouterDeps{
		Logger:     logger,
		JWTManager: jwtManager,
		Health:     handler.NewHealthHandler(metadataHealth, s3Client, kafkaProducer),
		Auth:       handler.NewAuthHandler(gwSvc),
		Assets:     handler.NewAssetHandler(gwSvc),
	})

	srv := &http.Server{
		Addr:              ":" + cfg.HTTPPort,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		logger.Info("starting AssetFlow api-gateway (REST)",
			slog.String("port", cfg.HTTPPort),
			slog.String("metadata_grpc", cfg.MetadataGRPCAddr),
			slog.String("s3_bucket", cfg.S3.Bucket),
			slog.String("env", cfg.AppEnv),
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server exited unexpectedly", slog.Any("error", err))
			os.Exit(1)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	sig := <-quit
	logger.Info("shutting down api-gateway gracefully", slog.String("signal", sig.String()))

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", slog.Any("error", err))
		os.Exit(1)
	}
	logger.Info("api-gateway stopped cleanly")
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

func runHealthProbe() int {
	port := os.Getenv("GATEWAY_HTTP_PORT")
	if port == "" {
		port = "8081"
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://127.0.0.1:" + port + "/health")
	if err != nil {
		return 1
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}
