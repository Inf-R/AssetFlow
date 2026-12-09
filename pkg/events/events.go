package events

import (
	"time"

	"github.com/google/uuid"
)

// MediaUploadedEvent is published to Redpanda/Kafka when a client completes
// direct-to-S3 upload and api-gateway verifies the object exists in storage.
type MediaUploadedEvent struct {
	EventID          string    `json:"event_id"`
	AssetID          string    `json:"asset_id"`
	OwnerID          string    `json:"owner_id"`
	RawObjectKey     string    `json:"raw_object_key"`
	DeclaredMimeType string    `json:"declared_mime_type"`
	SizeBytes        int64     `json:"size_bytes"`
	OccurredAt       time.Time `json:"occurred_at"`
}

func NewMediaUploadedEvent(assetID, ownerID, rawKey, declaredMime string, sizeBytes int64) MediaUploadedEvent {
	return MediaUploadedEvent{
		EventID:          uuid.NewString(),
		AssetID:          assetID,
		OwnerID:          ownerID,
		RawObjectKey:     rawKey,
		DeclaredMimeType: declaredMime,
		SizeBytes:        sizeBytes,
		OccurredAt:       time.Now().UTC(),
	}
}
