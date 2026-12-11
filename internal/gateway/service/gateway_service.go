package service

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	metadatav1 "github.com/Inf-R/assetflow/gen/proto/metadata/v1"
	"github.com/Inf-R/assetflow/internal/gateway/response"
	"github.com/Inf-R/assetflow/pkg/crypto"
	"github.com/Inf-R/assetflow/pkg/events"
	"github.com/Inf-R/assetflow/pkg/jwt"
	"github.com/Inf-R/assetflow/pkg/s3client"
	"github.com/Inf-R/assetflow/pkg/telemetry"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var allowedMimeTypes = map[string]struct{}{
	"image/jpeg":      {},
	"image/png":       {},
	"image/webp":      {},
	"application/pdf": {},
}

var unsafeFilenameRe = regexp.MustCompile(`[^a-zA-Z0-9._-]+`)

type StorageClient interface {
	Ping(ctx context.Context) error
	PresignPutObject(ctx context.Context, key, contentType string, ttl time.Duration) (string, error)
	PresignGetObject(ctx context.Context, key, downloadFilename string, ttl time.Duration) (string, error)
	HeadObject(ctx context.Context, key string) (*s3client.ObjectMeta, error)
}

type EventPublisher interface {
	Ping(ctx context.Context) error
	PublishMediaUploaded(ctx context.Context, ev events.MediaUploadedEvent) error
}

// --- DTOs ---

type RegisterInput struct {
	Email    string `json:"email" binding:"required,email"`
	FullName string `json:"full_name" binding:"required,min=2,max=100"`
	Password string `json:"password" binding:"required,min=8,max=72"`
}

type LoginInput struct {
	Email    string `json:"email" binding:"required,email"`
	Password string `json:"password" binding:"required"`
}

type UserDTO struct {
	ID        string    `json:"id"`
	Email     string    `json:"email"`
	FullName  string    `json:"full_name"`
	CreatedAt time.Time `json:"created_at"`
}

type AuthResponse struct {
	AccessToken string    `json:"access_token"`
	TokenType   string    `json:"token_type"`
	ExpiresAt   time.Time `json:"expires_at"`
	User        UserDTO   `json:"user"`
}

type PresignUploadInput struct {
	Filename         string `json:"filename" binding:"required,min=1,max=200"`
	DeclaredMimeType string `json:"declared_mime_type" binding:"required"`
	SizeBytes        int64  `json:"size_bytes" binding:"required,gt=0"`
}

type AssetVariantDTO struct {
	ID          string    `json:"id"`
	VariantName string    `json:"variant_name"`
	ObjectKey   string    `json:"object_key"`
	MimeType    string    `json:"mime_type"`
	Width       int32     `json:"width"`
	Height      int32     `json:"height"`
	SizeBytes   int64     `json:"size_bytes"`
	CreatedAt   time.Time `json:"created_at"`
}

type MediaAssetDTO struct {
	ID               string            `json:"id"`
	OwnerID          string            `json:"owner_id"`
	OriginalFilename string            `json:"original_filename"`
	DeclaredMimeType string            `json:"declared_mime_type"`
	DetectedMimeType string            `json:"detected_mime_type,omitempty"`
	SizeBytes        int64             `json:"size_bytes"`
	SHA256Checksum   string            `json:"sha256_checksum,omitempty"`
	RawObjectKey     string            `json:"raw_object_key"`
	OriginalWidth    int32             `json:"original_width,omitempty"`
	OriginalHeight   int32             `json:"original_height,omitempty"`
	Status           string            `json:"status"`
	FailureReason    string            `json:"failure_reason,omitempty"`
	Variants         []AssetVariantDTO `json:"variants"`
	CreatedAt        time.Time         `json:"created_at"`
	UpdatedAt        time.Time         `json:"updated_at"`
}

type PresignUploadResponse struct {
	Asset            MediaAssetDTO     `json:"asset"`
	UploadURL        string            `json:"upload_url"`
	UploadMethod     string            `json:"upload_method"`
	RequiredHeaders  map[string]string `json:"required_headers"`
	ExpiresInSeconds int64             `json:"expires_in_seconds"`
}

type DownloadURLResponse struct {
	AssetID          string `json:"asset_id"`
	Variant          string `json:"variant"`
	DownloadURL      string `json:"download_url"`
	ExpiresInSeconds int64  `json:"expires_in_seconds"`
}

type GatewayService struct {
	metadata           metadatav1.MetadataServiceClient
	storage            StorageClient
	publisher          EventPublisher
	jwt                *jwt.Manager
	maxUploadSizeBytes int64
	uploadTTL          time.Duration
	downloadTTL        time.Duration
}

func NewGatewayService(
	metadata metadatav1.MetadataServiceClient,
	storage StorageClient,
	publisher EventPublisher,
	jwtManager *jwt.Manager,
	maxUploadSizeBytes int64,
	uploadTTL, downloadTTL time.Duration,
) *GatewayService {
	return &GatewayService{
		metadata:           metadata,
		storage:            storage,
		publisher:          publisher,
		jwt:                jwtManager,
		maxUploadSizeBytes: maxUploadSizeBytes,
		uploadTTL:          uploadTTL,
		downloadTTL:        downloadTTL,
	}
}

func (s *GatewayService) Register(ctx context.Context, input RegisterInput) (*AuthResponse, error) {
	hashed, err := crypto.HashPassword(input.Password)
	if err != nil {
		return nil, err
	}

	res, err := s.metadata.CreateUser(ctx, &metadatav1.CreateUserRequest{
		Email:        strings.ToLower(strings.TrimSpace(input.Email)),
		FullName:     strings.TrimSpace(input.FullName),
		PasswordHash: hashed,
	})
	if err != nil {
		return nil, err
	}

	u := res.GetUser()
	token, exp, err := s.jwt.Generate(u.GetId(), u.GetEmail())
	if err != nil {
		return nil, err
	}

	return &AuthResponse{
		AccessToken: token,
		TokenType:   "Bearer",
		ExpiresAt:   exp,
		User: UserDTO{
			ID:        u.GetId(),
			Email:     u.GetEmail(),
			FullName:  u.GetFullName(),
			CreatedAt: u.GetCreatedAt().AsTime(),
		},
	}, nil
}

func (s *GatewayService) Login(ctx context.Context, input LoginInput) (*AuthResponse, error) {
	res, err := s.metadata.GetUserByEmail(ctx, &metadatav1.GetUserByEmailRequest{
		Email: strings.ToLower(strings.TrimSpace(input.Email)),
	})
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, response.ErrInvalidCredentials
		}
		return nil, err
	}

	u := res.GetUser()
	if !crypto.VerifyPassword(u.GetPasswordHash(), input.Password) {
		return nil, response.ErrInvalidCredentials
	}

	token, exp, err := s.jwt.Generate(u.GetId(), u.GetEmail())
	if err != nil {
		return nil, err
	}

	return &AuthResponse{
		AccessToken: token,
		TokenType:   "Bearer",
		ExpiresAt:   exp,
		User: UserDTO{
			ID:        u.GetId(),
			Email:     u.GetEmail(),
			FullName:  u.GetFullName(),
			CreatedAt: u.GetCreatedAt().AsTime(),
		},
	}, nil
}

func (s *GatewayService) RequestPresignedUpload(ctx context.Context, ownerID string, input PresignUploadInput) (*PresignUploadResponse, error) {
	mimeType := strings.ToLower(strings.TrimSpace(input.DeclaredMimeType))
	if _, ok := allowedMimeTypes[mimeType]; !ok {
		return nil, response.ErrUnsupportedMimeType
	}
	if input.SizeBytes <= 0 || input.SizeBytes > s.maxUploadSizeBytes {
		return nil, fmt.Errorf("%w (max %d bytes)", response.ErrFileTooLarge, s.maxUploadSizeBytes)
	}

	safeName := sanitizeFilename(input.Filename)
	assetID := uuid.NewString()
	rawObjectKey := fmt.Sprintf("raw/%s/%s", assetID, safeName)

	createRes, err := s.metadata.CreateAsset(ctx, &metadatav1.CreateAssetRequest{
		AssetId:          assetID,
		OwnerId:          ownerID,
		OriginalFilename: safeName,
		DeclaredMimeType: mimeType,
		SizeBytes:        input.SizeBytes,
		RawObjectKey:     rawObjectKey,
	})
	if err != nil {
		return nil, err
	}

	uploadURL, err := s.storage.PresignPutObject(ctx, rawObjectKey, mimeType, s.uploadTTL)
	if err != nil {
		return nil, err
	}

	telemetry.UploadsPresignedTotal.Inc()

	return &PresignUploadResponse{
		Asset:        toAssetDTO(createRes.GetAsset()),
		UploadURL:    uploadURL,
		UploadMethod: "PUT",
		RequiredHeaders: map[string]string{
			"Content-Type": mimeType,
		},
		ExpiresInSeconds: int64(s.uploadTTL.Seconds()),
	}, nil
}

func (s *GatewayService) CompleteUpload(ctx context.Context, ownerID, assetID string) (*MediaAssetDTO, error) {
	if _, err := uuid.Parse(assetID); err != nil {
		return nil, fmt.Errorf("%w: invalid asset id", response.ErrInvalidInput)
	}

	// 1. Fetch asset & enforce ownership via metadata-service
	getRes, err := s.metadata.GetAsset(ctx, &metadatav1.GetAssetRequest{
		AssetId:     assetID,
		RequesterId: ownerID,
	})
	if err != nil {
		return nil, err
	}
	asset := getRes.GetAsset()

	// 2. Verify object actually exists in private S3 bucket before transitioning state
	objMeta, err := s.storage.HeadObject(ctx, asset.GetRawObjectKey())
	if err != nil {
		if errors.Is(err, s3client.ErrObjectNotFound) {
			return nil, response.ErrFileNotUploaded
		}
		return nil, err
	}
	if objMeta.SizeBytes <= 0 || objMeta.SizeBytes > s.maxUploadSizeBytes {
		return nil, fmt.Errorf("%w (uploaded %d bytes, max %d bytes)", response.ErrFileTooLarge, objMeta.SizeBytes, s.maxUploadSizeBytes)
	}

	// 3. Atomic state transition PENDING_UPLOAD -> PROCESSING
	procRes, err := s.metadata.MarkAssetProcessing(ctx, &metadatav1.MarkAssetProcessingRequest{
		AssetId:         assetID,
		OwnerId:         ownerID,
		ActualSizeBytes: objMeta.SizeBytes,
	})
	if err != nil {
		return nil, err
	}
	updated := procRes.GetAsset()

	// 4. Publish MediaUploadedEvent to Redpanda/Kafka for asynchronous media-worker processing
	ev := events.NewMediaUploadedEvent(
		updated.GetId(),
		updated.GetOwnerId(),
		updated.GetRawObjectKey(),
		updated.GetDeclaredMimeType(),
		updated.GetSizeBytes(),
	)
	if err := s.publisher.PublishMediaUploaded(ctx, ev); err != nil {
		return nil, fmt.Errorf("publish media uploaded event: %w", err)
	}

	telemetry.UploadsCompletedTotal.Inc()

	dto := toAssetDTO(updated)
	return &dto, nil
}

func (s *GatewayService) GetAsset(ctx context.Context, ownerID, assetID string) (*MediaAssetDTO, error) {
	if _, err := uuid.Parse(assetID); err != nil {
		return nil, fmt.Errorf("%w: invalid asset id", response.ErrInvalidInput)
	}
	res, err := s.metadata.GetAsset(ctx, &metadatav1.GetAssetRequest{
		AssetId:     assetID,
		RequesterId: ownerID,
	})
	if err != nil {
		return nil, err
	}
	dto := toAssetDTO(res.GetAsset())
	return &dto, nil
}

func (s *GatewayService) ListMyAssets(ctx context.Context, ownerID string, limit, offset int32) ([]MediaAssetDTO, error) {
	res, err := s.metadata.ListUserAssets(ctx, &metadatav1.ListUserAssetsRequest{
		OwnerId: ownerID,
		Limit:   limit,
		Offset:  offset,
	})
	if err != nil {
		return nil, err
	}
	out := make([]MediaAssetDTO, 0, len(res.GetAssets()))
	for _, a := range res.GetAssets() {
		out = append(out, toAssetDTO(a))
	}
	return out, nil
}

func (s *GatewayService) GetDownloadURL(ctx context.Context, ownerID, assetID, variant string) (*DownloadURLResponse, error) {
	if _, err := uuid.Parse(assetID); err != nil {
		return nil, fmt.Errorf("%w: invalid asset id", response.ErrInvalidInput)
	}
	res, err := s.metadata.GetAsset(ctx, &metadatav1.GetAssetRequest{
		AssetId:     assetID,
		RequesterId: ownerID,
	})
	if err != nil {
		return nil, err
	}
	asset := res.GetAsset()

	variant = strings.ToLower(strings.TrimSpace(variant))
	objectKey := asset.GetRawObjectKey()
	downloadName := asset.GetOriginalFilename()
	resolvedVariant := "raw"

	if variant != "" && variant != "raw" {
		found := false
		for _, v := range asset.GetVariants() {
			if strings.EqualFold(v.GetVariantName(), variant) {
				objectKey = v.GetObjectKey()
				resolvedVariant = v.GetVariantName()
				downloadName = fmt.Sprintf("%s_%s", resolvedVariant, asset.GetOriginalFilename())
				found = true
				break
			}
		}
		if !found {
			return nil, response.ErrVariantNotFound
		}
	}

	url, err := s.storage.PresignGetObject(ctx, objectKey, downloadName, s.downloadTTL)
	if err != nil {
		return nil, err
	}

	return &DownloadURLResponse{
		AssetID:          asset.GetId(),
		Variant:          resolvedVariant,
		DownloadURL:      url,
		ExpiresInSeconds: int64(s.downloadTTL.Seconds()),
	}, nil
}

func sanitizeFilename(name string) string {
	base := filepath.Base(strings.TrimSpace(name))
	cleaned := unsafeFilenameRe.ReplaceAllString(base, "_")
	cleaned = strings.Trim(cleaned, "._")
	if cleaned == "" {
		return "upload.bin"
	}
	if len(cleaned) > 120 {
		cleaned = cleaned[:120]
	}
	return cleaned
}

func toAssetDTO(a *metadatav1.MediaAsset) MediaAssetDTO {
	variants := make([]AssetVariantDTO, 0, len(a.GetVariants()))
	for _, v := range a.GetVariants() {
		variants = append(variants, AssetVariantDTO{
			ID:          v.GetId(),
			VariantName: v.GetVariantName(),
			ObjectKey:   v.GetObjectKey(),
			MimeType:    v.GetMimeType(),
			Width:       v.GetWidth(),
			Height:      v.GetHeight(),
			SizeBytes:   v.GetSizeBytes(),
			CreatedAt:   v.GetCreatedAt().AsTime(),
		})
	}

	return MediaAssetDTO{
		ID:               a.GetId(),
		OwnerID:          a.GetOwnerId(),
		OriginalFilename: a.GetOriginalFilename(),
		DeclaredMimeType: a.GetDeclaredMimeType(),
		DetectedMimeType: a.GetDetectedMimeType(),
		SizeBytes:        a.GetSizeBytes(),
		SHA256Checksum:   a.GetSha256Checksum(),
		RawObjectKey:     a.GetRawObjectKey(),
		OriginalWidth:    a.GetOriginalWidth(),
		OriginalHeight:   a.GetOriginalHeight(),
		Status:           protoStatusToString(a.GetStatus()),
		FailureReason:    a.GetFailureReason(),
		Variants:         variants,
		CreatedAt:        a.GetCreatedAt().AsTime(),
		UpdatedAt:        a.GetUpdatedAt().AsTime(),
	}
}

func protoStatusToString(s metadatav1.AssetStatus) string {
	switch s {
	case metadatav1.AssetStatus_ASSET_STATUS_PENDING_UPLOAD:
		return "PENDING_UPLOAD"
	case metadatav1.AssetStatus_ASSET_STATUS_PROCESSING:
		return "PROCESSING"
	case metadatav1.AssetStatus_ASSET_STATUS_READY:
		return "READY"
	case metadatav1.AssetStatus_ASSET_STATUS_FAILED:
		return "FAILED"
	default:
		return "UNSPECIFIED"
	}
}
