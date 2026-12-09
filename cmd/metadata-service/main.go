package main

import (
	"context"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	metadatav1 "github.com/Inf-R/assetflow/gen/proto/metadata/v1"
	"github.com/Inf-R/assetflow/internal/config"
	"github.com/Inf-R/assetflow/internal/metadata/grpcserver"
	"github.com/Inf-R/assetflow/internal/metadata/repository"
	"github.com/Inf-R/assetflow/internal/metadata/service"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
)

func main() {
	cfg, err := config.LoadMetadata()
	if err != nil {
		slog.Error("failed to load metadata-service config", slog.Any("error", err))
		os.Exit(1)
	}

	logger := newLogger(cfg.LogLevel)
	slog.SetDefault(logger)

	ctx := context.Background()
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
		grpc.UnaryInterceptor(grpcserver.LoggingInterceptor(logger)),
	)
	metadatav1.RegisterMetadataServiceServer(grpcSrv, srv)

	// Register standard gRPC Health Checking Protocol (Kubernetes native probe compatible)
	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus("assetflow.metadata.v1.MetadataService", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcSrv, healthSrv)

	// Enable server reflection in non-production for easy grpcurl / Postman testing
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
