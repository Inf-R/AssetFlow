package service

import (
	"context"
	"fmt"
	"strings"

	"github.com/Inf-R/assetflow/internal/metadata/domain"
	"github.com/google/uuid"
)

type Service struct {
	repo domain.Repository
}

func New(repo domain.Repository) *Service {
	return &Service{repo: repo}
}

func (s *Service) CreateUser(ctx context.Context, email, fullName, passwordHash string) (*domain.User, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	fullName = strings.TrimSpace(fullName)
	if email == "" || !strings.Contains(email, "@") {
		return nil, fmt.Errorf("%w: valid email is required", domain.ErrInvalidInput)
	}
	if len(fullName) < 2 {
		return nil, fmt.Errorf("%w: full_name must be at least 2 characters", domain.ErrInvalidInput)
	}
	if strings.TrimSpace(passwordHash) == "" {
		return nil, fmt.Errorf("%w: password_hash is required", domain.ErrInvalidInput)
	}

	user := &domain.User{
		Email:        email,
		FullName:     fullName,
		PasswordHash: passwordHash,
	}
	if err := s.repo.CreateUser(ctx, user); err != nil {
		return nil, err
	}
	return user, nil
}

func (s *Service) GetUserByEmail(ctx context.Context, email string) (*domain.User, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	if email == "" {
		return nil, fmt.Errorf("%w: email is required", domain.ErrInvalidInput)
	}
	return s.repo.GetUserByEmail(ctx, email)
}

func (s *Service) CreateAsset(
	ctx context.Context,
	assetID, ownerID, filename, declaredMime string,
	sizeBytes int64,
	rawObjectKey string,
) (*domain.MediaAsset, error) {
	if assetID == "" {
		assetID = uuid.NewString()
	} else if _, err := uuid.Parse(assetID); err != nil {
		return nil, fmt.Errorf("%w: invalid asset_id UUID", domain.ErrInvalidInput)
	}
	if _, err := uuid.Parse(ownerID); err != nil {
		return nil, fmt.Errorf("%w: invalid owner_id UUID", domain.ErrInvalidInput)
	}
	if strings.TrimSpace(filename) == "" {
		return nil, fmt.Errorf("%w: original_filename is required", domain.ErrInvalidInput)
	}
	if strings.TrimSpace(declaredMime) == "" {
		return nil, fmt.Errorf("%w: declared_mime_type is required", domain.ErrInvalidInput)
	}
	if sizeBytes <= 0 {
		return nil, fmt.Errorf("%w: size_bytes must be positive", domain.ErrInvalidInput)
	}
	if strings.TrimSpace(rawObjectKey) == "" {
		return nil, fmt.Errorf("%w: raw_object_key is required", domain.ErrInvalidInput)
	}

	asset := &domain.MediaAsset{
		ID:               assetID,
		OwnerID:          ownerID,
		OriginalFilename: strings.TrimSpace(filename),
		DeclaredMimeType: strings.TrimSpace(declaredMime),
		SizeBytes:        sizeBytes,
		RawObjectKey:     strings.TrimSpace(rawObjectKey),
	}
	if err := s.repo.CreateAsset(ctx, asset); err != nil {
		return nil, err
	}
	return asset, nil
}

func (s *Service) GetAsset(ctx context.Context, assetID, requesterID string) (*domain.MediaAsset, error) {
	if _, err := uuid.Parse(assetID); err != nil {
		return nil, fmt.Errorf("%w: invalid asset_id UUID", domain.ErrInvalidInput)
	}

	asset, err := s.repo.GetAssetWithVariants(ctx, assetID)
	if err != nil {
		return nil, err
	}

	// Enforce ownership when requester_id is provided (prevents IDOR)
	if requesterID != "" && asset.OwnerID != requesterID {
		return nil, domain.ErrForbidden
	}
	return asset, nil
}

func (s *Service) ListUserAssets(ctx context.Context, ownerID string, limit, offset int32) ([]domain.MediaAsset, error) {
	if _, err := uuid.Parse(ownerID); err != nil {
		return nil, fmt.Errorf("%w: invalid owner_id UUID", domain.ErrInvalidInput)
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}
	return s.repo.ListUserAssetsWithVariants(ctx, ownerID, limit, offset)
}

func (s *Service) MarkAssetProcessing(ctx context.Context, assetID, ownerID string, actualSizeBytes int64) (*domain.MediaAsset, error) {
	if _, err := uuid.Parse(assetID); err != nil {
		return nil, fmt.Errorf("%w: invalid asset_id UUID", domain.ErrInvalidInput)
	}
	if _, err := uuid.Parse(ownerID); err != nil {
		return nil, fmt.Errorf("%w: invalid owner_id UUID", domain.ErrInvalidInput)
	}
	if actualSizeBytes <= 0 {
		return nil, fmt.Errorf("%w: actual_size_bytes must be positive", domain.ErrInvalidInput)
	}
	return s.repo.MarkAssetProcessing(ctx, assetID, ownerID, actualSizeBytes)
}

func (s *Service) MarkAssetReady(
	ctx context.Context,
	assetID, detectedMime, sha256 string,
	origWidth, origHeight int32,
	variants []domain.VariantSpec,
) (*domain.MediaAsset, error) {
	if _, err := uuid.Parse(assetID); err != nil {
		return nil, fmt.Errorf("%w: invalid asset_id UUID", domain.ErrInvalidInput)
	}
	if strings.TrimSpace(detectedMime) == "" || strings.TrimSpace(sha256) == "" {
		return nil, fmt.Errorf("%w: detected_mime_type and sha256_checksum are required", domain.ErrInvalidInput)
	}
	return s.repo.MarkAssetReady(ctx, assetID, strings.TrimSpace(detectedMime), strings.TrimSpace(sha256), origWidth, origHeight, variants)
}

func (s *Service) MarkAssetFailed(ctx context.Context, assetID, reason string) (*domain.MediaAsset, error) {
	if _, err := uuid.Parse(assetID); err != nil {
		return nil, fmt.Errorf("%w: invalid asset_id UUID", domain.ErrInvalidInput)
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "asset processing failed"
	}
	return s.repo.MarkAssetFailed(ctx, assetID, reason)
}
