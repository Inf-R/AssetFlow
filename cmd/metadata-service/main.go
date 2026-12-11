package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	metadatav1 "github.com/Inf-R/assetflow/gen/proto/metadata/v1"
	"github.com/Inf-R/assetflow/internal/config"
	"github.com/Inf-R/assetflow/internal/metadata/grpcserver"
	"github.com/Inf-R/assetflow/internal/metadata/repository"
	"github.com/Inf-R/assetflow/internal/metadata/service"
	"github.com/Inf-R/assetflow/pkg/telemetry"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
)

func main() {
	healthCheck := flag.Bool("healthcheck", false, "run gRPC health probe against local metadata-service and exit")
	flag.Parse()
	if *healthCheck {
		os.Exit(runGRPCHealthProbe())
	}

	cfg, err := config.LoadMetadata()
	if err != nil {
		slog.Error("failed to load metadata-service config", slog.Any("error", err))
		os.Exit(1)
	}

	logger := newLogger(cfg.LogLevel)
	slog.SetDefault(logger)

	ctx := context.Background()

	shutdownTracer, err := telemetry.InitTracer(ctx, "metadata-service", cfg.OTLPEndpoint)
	if err != nil {
		logger.Warn("failed to initialize OpenTelemetry tracer, continuing without tracing", slog.Any("error", err))
	} else {
		defer func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = shutdownTracer(shutCtx)
		}()
	}

	pool, err := repository.NewPool(ctx, cfg.DatabaseURL, cfg.DBMaxConns, cfg.DBMinConns)
	if err != nil {
		logger.Error("failed to connect to PostgreSQL", slog.Any("error", err))
		os.Exit(1)
	}
	defer pool.Close()

	repo := repository.NewPostgresRepository(pool)
	svc := service.New(repo)
	srv := grpcserver.New(svc)

	grpcSrv := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.UnaryInterceptor(grpcserver.LoggingInterceptor(logger)),
	)
	metadatav1.RegisterMetadataServiceServer(grpcSrv, srv)

	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus("assetflow.metadata.v1.MetadataService", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcSrv, healthSrv)

	if cfg.AppEnv != "production" {
		reflection.Register(grpcSrv)
	}

	lis, err := net.Listen("tcp", ":"+cfg.GRPCPort)
	if err != nil {
		logger.Error("failed to listen on gRPC port", slog.String("port", cfg.GRPCPort), slog.Any("error", err))
		os.Exit(1)
	}

	go func() {
		logger.Info("starting AssetFlow metadata-service (gRPC)",
			slog.String("port", cfg.GRPCPort),
			slog.String("env", cfg.AppEnv),
		)
		if err := grpcSrv.Serve(lis); err != nil {
			logger.Error("gRPC server exited with error", slog.Any("error", err))
			os.Exit(1)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	sig := <-quit
	logger.Info("shutting down metadata-service gracefully", slog.String("signal", sig.String()))
	healthSrv.Shutdown()
	grpcSrv.GracefulStop()
	logger.Info("metadata-service stopped cleanly")
}

func runGRPCHealthProbe() int {
	port := os.Getenv("METADATA_GRPC_PORT")
	if port == "" {
		port = "50051"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	conn, err := grpc.NewClient("127.0.0.1:"+port, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return 1
	}
	defer func() { _ = conn.Close() }()

	resp, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		return 1
	}
	return 0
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
