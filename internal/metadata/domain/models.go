package domain

import (
	"context"
	"time"
)

const (
	StatusPendingUpload = "PENDING_UPLOAD"
	StatusProcessing    = "PROCESSING"
	StatusReady         = "READY"
	StatusFailed        = "FAILED"
)

type User struct {
	ID           string
	Email        string
	FullName     string
	PasswordHash string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type AssetVariant struct {
	ID          string
	AssetID     string
	VariantName string
	ObjectKey   string
	MimeType    string
	Width       int32
	Height      int32
	SizeBytes   int64
	CreatedAt   time.Time
}

type MediaAsset struct {
	ID               string
	OwnerID          string
	OriginalFilename string
	DeclaredMimeType string
	DetectedMimeType string
	SizeBytes        int64
	SHA256Checksum   string
	RawObjectKey     string
	OriginalWidth    int32
	OriginalHeight   int32
	Status           string
	FailureReason    string
	Variants         []AssetVariant
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

type VariantSpec struct {
	VariantName string
	ObjectKey   string
	MimeType    string
	Width       int32
	Height      int32
	SizeBytes   int64
}

type Repository interface {
	Ping(ctx context.Context) error

	CreateUser(ctx context.Context, user *User) error
	GetUserByEmail(ctx context.Context, email string) (*User, error)

	CreateAsset(ctx context.Context, asset *MediaAsset) error
	GetAssetWithVariants(ctx context.Context, assetID string) (*MediaAsset, error)
	ListUserAssetsWithVariants(ctx context.Context, ownerID string, limit, offset int32) ([]MediaAsset, error)
	MarkAssetProcessing(ctx context.Context, assetID, ownerID string, actualSizeBytes int64) (*MediaAsset, error)
	MarkAssetReady(
		ctx context.Context,
		assetID, detectedMime, sha256 string,
		origWidth, origHeight int32,
		variants []VariantSpec,
	) (*MediaAsset, error)
	MarkAssetFailed(ctx context.Context, assetID, reason string) (*MediaAsset, error)
}
