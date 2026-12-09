package grpcserver

import (
	"context"
	"errors"
	"log/slog"
	"time"

	metadatav1 "github.com/Inf-R/assetflow/gen/proto/metadata/v1"
	"github.com/Inf-R/assetflow/internal/metadata/domain"
	"github.com/Inf-R/assetflow/internal/metadata/service"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type Server struct {
	metadatav1.UnimplementedMetadataServiceServer
	svc *service.Service
}

func New(svc *service.Service) *Server {
	return &Server{svc: svc}
}

// LoggingInterceptor logs every unary gRPC call as structured JSON with latency and status code.
func LoggingInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		latencyMS := float64(time.Since(start).Microseconds()) / 1000.0
		code := status.Code(err)

		if logger != nil {
			level := slog.LevelInfo
			if code == codes.Internal || code == codes.Unknown || code == codes.Unavailable {
				level = slog.LevelError
			} else if code != codes.OK {
				level = slog.LevelWarn
			}
			logger.LogAttrs(ctx, level, "grpc_request",
				slog.String("method", info.FullMethod),
				slog.String("code", code.String()),
				slog.Float64("latency_ms", latencyMS),
			)
		}
		return resp, err
	}
}

func (s *Server) CreateUser(ctx context.Context, req *metadatav1.CreateUserRequest) (*metadatav1.CreateUserResponse, error) {
	user, err := s.svc.CreateUser(ctx, req.GetEmail(), req.GetFullName(), req.GetPasswordHash())
	if err != nil {
		return nil, mapError(err)
	}
	return &metadatav1.CreateUserResponse{User: toProtoUser(user)}, nil
}

func (s *Server) GetUserByEmail(ctx context.Context, req *metadatav1.GetUserByEmailRequest) (*metadatav1.GetUserByEmailResponse, error) {
	user, err := s.svc.GetUserByEmail(ctx, req.GetEmail())
	if err != nil {
		return nil, mapError(err)
	}
	return &metadatav1.GetUserByEmailResponse{User: toProtoUser(user)}, nil
}

func (s *Server) CreateAsset(ctx context.Context, req *metadatav1.CreateAssetRequest) (*metadatav1.CreateAssetResponse, error) {
	asset, err := s.svc.CreateAsset(
		ctx,
		req.GetAssetId(),
		req.GetOwnerId(),
		req.GetOriginalFilename(),
		req.GetDeclaredMimeType(),
		req.GetSizeBytes(),
		req.GetRawObjectKey(),
	)
	if err != nil {
		return nil, mapError(err)
	}
	return &metadatav1.CreateAssetResponse{Asset: toProtoAsset(asset)}, nil
}

func (s *Server) GetAsset(ctx context.Context, req *metadatav1.GetAssetRequest) (*metadatav1.GetAssetResponse, error) {
	asset, err := s.svc.GetAsset(ctx, req.GetAssetId(), req.GetRequesterId())
	if err != nil {
		return nil, mapError(err)
	}
	return &metadatav1.GetAssetResponse{Asset: toProtoAsset(asset)}, nil
}

func (s *Server) ListUserAssets(ctx context.Context, req *metadatav1.ListUserAssetsRequest) (*metadatav1.ListUserAssetsResponse, error) {
	assets, err := s.svc.ListUserAssets(ctx, req.GetOwnerId(), req.GetLimit(), req.GetOffset())
	if err != nil {
		return nil, mapError(err)
	}
	out := make([]*metadatav1.MediaAsset, 0, len(assets))
	for i := range assets {
		out = append(out, toProtoAsset(&assets[i]))
	}
	return &metadatav1.ListUserAssetsResponse{Assets: out}, nil
}

func (s *Server) MarkAssetProcessing(ctx context.Context, req *metadatav1.MarkAssetProcessingRequest) (*metadatav1.MarkAssetProcessingResponse, error) {
	asset, err := s.svc.MarkAssetProcessing(ctx, req.GetAssetId(), req.GetOwnerId(), req.GetActualSizeBytes())
	if err != nil {
		return nil, mapError(err)
	}
	return &metadatav1.MarkAssetProcessingResponse{Asset: toProtoAsset(asset)}, nil
}

func (s *Server) MarkAssetReady(ctx context.Context, req *metadatav1.MarkAssetReadyRequest) (*metadatav1.MarkAssetReadyResponse, error) {
	variants := make([]domain.VariantSpec, 0, len(req.GetVariants()))
	for _, v := range req.GetVariants() {
		variants = append(variants, domain.VariantSpec{
			VariantName: v.GetVariantName(),
			ObjectKey:   v.GetObjectKey(),
			MimeType:    v.GetMimeType(),
			Width:       v.GetWidth(),
			Height:      v.GetHeight(),
			SizeBytes:   v.GetSizeBytes(),
		})
	}
	asset, err := s.svc.MarkAssetReady(
		ctx,
		req.GetAssetId(),
		req.GetDetectedMimeType(),
		req.GetSha256Checksum(),
		req.GetOriginalWidth(),
		req.GetOriginalHeight(),
		variants,
	)
	if err != nil {
		return nil, mapError(err)
	}
	return &metadatav1.MarkAssetReadyResponse{Asset: toProtoAsset(asset)}, nil
}

func (s *Server) MarkAssetFailed(ctx context.Context, req *metadatav1.MarkAssetFailedRequest) (*metadatav1.MarkAssetFailedResponse, error) {
	asset, err := s.svc.MarkAssetFailed(ctx, req.GetAssetId(), req.GetFailureReason())
	if err != nil {
		return nil, mapError(err)
	}
	return &metadatav1.MarkAssetFailedResponse{Asset: toProtoAsset(asset)}, nil
}

func mapError(err error) error {
	switch {
	case errors.Is(err, domain.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, domain.ErrEmailAlreadyExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, domain.ErrForbidden):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, domain.ErrInvalidTransition):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, domain.ErrInvalidInput):
		return status.Error(codes.InvalidArgument, err.Error())
	default:
		return status.Error(codes.Internal, "internal metadata service error")
	}
}

func toProtoUser(u *domain.User) *metadatav1.User {
	return &metadatav1.User{
		Id:           u.ID,
		Email:        u.Email,
		FullName:     u.FullName,
		PasswordHash: u.PasswordHash,
		CreatedAt:    timestamppb.New(u.CreatedAt),
	}
}

func toProtoAsset(a *domain.MediaAsset) *metadatav1.MediaAsset {
	variants := make([]*metadatav1.AssetVariant, 0, len(a.Variants))
	for _, v := range a.Variants {
		variants = append(variants, &metadatav1.AssetVariant{
			Id:          v.ID,
			AssetId:     v.AssetID,
			VariantName: v.VariantName,
			ObjectKey:   v.ObjectKey,
			MimeType:    v.MimeType,
			Width:       v.Width,
			Height:      v.Height,
			SizeBytes:   v.SizeBytes,
			CreatedAt:   timestamppb.New(v.CreatedAt),
		})
	}

	return &metadatav1.MediaAsset{
		Id:               a.ID,
		OwnerId:          a.OwnerID,
		OriginalFilename: a.OriginalFilename,
		DeclaredMimeType: a.DeclaredMimeType,
		DetectedMimeType: a.DetectedMimeType,
		SizeBytes:        a.SizeBytes,
		Sha256Checksum:   a.SHA256Checksum,
		RawObjectKey:     a.RawObjectKey,
		OriginalWidth:    a.OriginalWidth,
		OriginalHeight:   a.OriginalHeight,
		Status:           toProtoStatus(a.Status),
		FailureReason:    a.FailureReason,
		Variants:         variants,
		CreatedAt:        timestamppb.New(a.CreatedAt),
		UpdatedAt:        timestamppb.New(a.UpdatedAt),
	}
}

func toProtoStatus(s string) metadatav1.AssetStatus {
	switch s {
	case domain.StatusPendingUpload:
		return metadatav1.AssetStatus_ASSET_STATUS_PENDING_UPLOAD
	case domain.StatusProcessing:
		return metadatav1.AssetStatus_ASSET_STATUS_PROCESSING
	case domain.StatusReady:
		return metadatav1.AssetStatus_ASSET_STATUS_READY
	case domain.StatusFailed:
		return metadatav1.AssetStatus_ASSET_STATUS_FAILED
	default:
		return metadatav1.AssetStatus_ASSET_STATUS_UNSPECIFIED
	}
}
