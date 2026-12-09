package service_test

import (
	"context"
	"errors"
	"testing"
	"time"

	metadatav1 "github.com/Inf-R/assetflow/gen/proto/metadata/v1"
	"github.com/Inf-R/assetflow/internal/gateway/response"
	"github.com/Inf-R/assetflow/internal/gateway/service"
	"github.com/Inf-R/assetflow/pkg/events"
	"github.com/Inf-R/assetflow/pkg/jwt"
	"github.com/Inf-R/assetflow/pkg/s3client"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type stubMetadataClient struct {
	asset *metadatav1.MediaAsset
}

func (s *stubMetadataClient) CreateUser(_ context.Context, in *metadatav1.CreateUserRequest, _ ...grpc.CallOption) (*metadatav1.CreateUserResponse, error) {
	return &metadatav1.CreateUserResponse{User: &metadatav1.User{Id: uuid.NewString(), Email: in.GetEmail(), FullName: in.GetFullName(), CreatedAt: timestamppb.Now()}}, nil
}
func (s *stubMetadataClient) GetUserByEmail(_ context.Context, _ *metadatav1.GetUserByEmailRequest, _ ...grpc.CallOption) (*metadatav1.GetUserByEmailResponse, error) {
	return nil, nil
}
func (s *stubMetadataClient) CreateAsset(_ context.Context, in *metadatav1.CreateAssetRequest, _ ...grpc.CallOption) (*metadatav1.CreateAssetResponse, error) {
	s.asset = &metadatav1.MediaAsset{
		Id:               in.GetAssetId(),
		OwnerId:          in.GetOwnerId(),
		OriginalFilename: in.GetOriginalFilename(),
		DeclaredMimeType: in.GetDeclaredMimeType(),
		SizeBytes:        in.GetSizeBytes(),
		RawObjectKey:     in.GetRawObjectKey(),
		Status:           metadatav1.AssetStatus_ASSET_STATUS_PENDING_UPLOAD,
		CreatedAt:        timestamppb.Now(),
		UpdatedAt:        timestamppb.Now(),
	}
	return &metadatav1.CreateAssetResponse{Asset: s.asset}, nil
}
func (s *stubMetadataClient) GetAsset(_ context.Context, _ *metadatav1.GetAssetRequest, _ ...grpc.CallOption) (*metadatav1.GetAssetResponse, error) {
	return &metadatav1.GetAssetResponse{Asset: s.asset}, nil
}
func (s *stubMetadataClient) ListUserAssets(_ context.Context, _ *metadatav1.ListUserAssetsRequest, _ ...grpc.CallOption) (*metadatav1.ListUserAssetsResponse, error) {
	return &metadatav1.ListUserAssetsResponse{}, nil
}
func (s *stubMetadataClient) MarkAssetProcessing(_ context.Context, in *metadatav1.MarkAssetProcessingRequest, _ ...grpc.CallOption) (*metadatav1.MarkAssetProcessingResponse, error) {
	s.asset.Status = metadatav1.AssetStatus_ASSET_STATUS_PROCESSING
	s.asset.SizeBytes = in.GetActualSizeBytes()
	return &metadatav1.MarkAssetProcessingResponse{Asset: s.asset}, nil
}
func (s *stubMetadataClient) MarkAssetReady(_ context.Context, _ *metadatav1.MarkAssetReadyRequest, _ ...grpc.CallOption) (*metadatav1.MarkAssetReadyResponse, error) {
	return nil, nil
}
func (s *stubMetadataClient) MarkAssetFailed(_ context.Context, _ *metadatav1.MarkAssetFailedRequest, _ ...grpc.CallOption) (*metadatav1.MarkAssetFailedResponse, error) {
	return nil, nil
}

type stubStorage struct {
	headMeta *s3client.ObjectMeta
	headErr  error
}

func (s *stubStorage) Ping(_ context.Context) error { return nil }
func (s *stubStorage) PresignPutObject(_ context.Context, key, _ string, _ time.Duration) (string, error) {
	return "http://localhost:9000/assetflow-media/" + key + "?sig=put", nil
}
func (s *stubStorage) PresignGetObject(_ context.Context, key, _ string, _ time.Duration) (string, error) {
	return "http://localhost:9000/assetflow-media/" + key + "?sig=get", nil
}
func (s *stubStorage) HeadObject(_ context.Context, _ string) (*s3client.ObjectMeta, error) {
	return s.headMeta, s.headErr
}

type spyPublisher struct {
	published []events.MediaUploadedEvent
}

func (s *spyPublisher) Ping(_ context.Context) error { return nil }
func (s *spyPublisher) PublishMediaUploaded(_ context.Context, ev events.MediaUploadedEvent) error {
	s.published = append(s.published, ev)
	return nil
}

func TestGatewayService_PresignAndCompleteFlow(t *testing.T) {
	meta := &stubMetadataClient{}
	storage := &stubStorage{headErr: s3client.ErrObjectNotFound}
	pub := &spyPublisher{}
	jwtMgr := jwt.NewManager("super-secret-jwt-key-for-tests-1234", time.Hour)

	svc := service.NewGatewayService(meta, storage, pub, jwtMgr, 5*1024*1024, 5*time.Minute, time.Minute)
	ownerID := uuid.NewString()

	// 1. Unsupported MIME type rejected
	if _, err := svc.RequestPresignedUpload(context.Background(), ownerID, service.PresignUploadInput{
		Filename:         "malware.exe",
		DeclaredMimeType: "application/x-msdownload",
		SizeBytes:        1024,
	}); !errors.Is(err, response.ErrUnsupportedMimeType) {
		t.Fatalf("expected ErrUnsupportedMimeType, got %v", err)
	}

	// 2. Oversized file rejected
	if _, err := svc.RequestPresignedUpload(context.Background(), ownerID, service.PresignUploadInput{
		Filename:         "huge.jpg",
		DeclaredMimeType: "image/jpeg",
		SizeBytes:        10 * 1024 * 1024,
	}); !errors.Is(err, response.ErrFileTooLarge) {
		t.Fatalf("expected ErrFileTooLarge, got %v", err)
	}

	// 3. Valid presign sanitizes path traversal filenames
	presign, err := svc.RequestPresignedUpload(context.Background(), ownerID, service.PresignUploadInput{
		Filename:         "../../etc/my ktp!.jpg",
		DeclaredMimeType: "image/jpeg",
		SizeBytes:        2048,
	})
	if err != nil {
		t.Fatalf("RequestPresignedUpload failed: %v", err)
	}
	if presign.Asset.OriginalFilename != "my_ktp_.jpg" {
		t.Fatalf("expected sanitized filename my_ktp_.jpg, got %q", presign.Asset.OriginalFilename)
	}

	// 4. CompleteUpload fails if object was never uploaded to S3
	if _, err := svc.CompleteUpload(context.Background(), ownerID, presign.Asset.ID); !errors.Is(err, response.ErrFileNotUploaded) {
		t.Fatalf("expected ErrFileNotUploaded before S3 PUT, got %v", err)
	}

	// 5. Once object exists in S3, CompleteUpload transitions to PROCESSING & publishes Kafka event
	storage.headErr = nil
	storage.headMeta = &s3client.ObjectMeta{SizeBytes: 2048, ContentType: "image/jpeg"}

	completed, err := svc.CompleteUpload(context.Background(), ownerID, presign.Asset.ID)
	if err != nil {
		t.Fatalf("CompleteUpload failed: %v", err)
	}
	if completed.Status != "PROCESSING" {
		t.Fatalf("expected status PROCESSING, got %s", completed.Status)
	}
	if len(pub.published) != 1 || pub.published[0].AssetID != presign.Asset.ID {
		t.Fatalf("expected 1 published MediaUploadedEvent, got %+v", pub.published)
	}
}
