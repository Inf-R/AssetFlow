package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	metadatav1 "github.com/Inf-R/assetflow/gen/proto/metadata/v1"
	"github.com/Inf-R/assetflow/internal/worker/processor"
	"github.com/Inf-R/assetflow/pkg/events"
	"github.com/Inf-R/assetflow/pkg/s3client"
)

type ObjectStore interface {
	GetObject(ctx context.Context, key string) (io.ReadCloser, error)
	PutObject(ctx context.Context, key, contentType string, body io.Reader, sizeBytes int64) error
}

type DLQPublisher interface {
	PublishDLQ(ctx context.Context, key string, rawPayload []byte, reason string, attempts int) error
}

// PermanentError marks a non-retryable validation or file corruption error.
type PermanentError struct {
	Err error
}

func (e PermanentError) Error() string { return e.Err.Error() }
func (e PermanentError) Unwrap() error { return e.Err }

func IsPermanent(err error) bool {
	var pe PermanentError
	return errors.As(err, &pe)
}

type Pipeline struct {
	metadata metadatav1.MetadataServiceClient
	storage  ObjectStore
	dlq      DLQPublisher
	maxBytes int64
	logger   *slog.Logger
}

func NewPipeline(
	metadata metadatav1.MetadataServiceClient,
	storage ObjectStore,
	dlq DLQPublisher,
	maxBytes int64,
	logger *slog.Logger,
) *Pipeline {
	if maxBytes <= 0 {
		maxBytes = 15 * 1024 * 1024
	}
	return &Pipeline{
		metadata: metadata,
		storage:  storage,
		dlq:      dlq,
		maxBytes: maxBytes,
		logger:   logger,
	}
}

// HandleEvent processes a single MediaUploadedEvent.
// Permanent validation/security errors are marked FAILED immediately and sent to DLQ.
// Transient I/O errors are returned so the consumer can apply exponential backoff retry.
func (p *Pipeline) HandleEvent(ctx context.Context, ev events.MediaUploadedEvent, rawRecord []byte) error {
	start := time.Now()

	// 1. Idempotency check: skip if asset is already READY
	getRes, err := p.metadata.GetAsset(ctx, &metadatav1.GetAssetRequest{
		AssetId: ev.AssetID,
	})
	if err != nil {
		return fmt.Errorf("fetch asset metadata: %w", err)
	}
	if getRes.GetAsset().GetStatus() == metadatav1.AssetStatus_ASSET_STATUS_READY {
		if p.logger != nil {
			p.logger.Info("skipping already-processed asset (idempotent)",
				slog.String("asset_id", ev.AssetID),
			)
		}
		return nil
	}

	// 2. Download raw object with strict memory cap (maxBytes + 1 byte sentinel)
	body, err := p.storage.GetObject(ctx, ev.RawObjectKey)
	if err != nil {
		if errors.Is(err, s3client.ErrObjectNotFound) {
			return p.failPermanently(ctx, ev, rawRecord, fmt.Errorf("raw object %q missing in storage", ev.RawObjectKey))
		}
		return fmt.Errorf("download raw object: %w", err)
	}
	rawBytes, readErr := io.ReadAll(io.LimitReader(body, p.maxBytes+1))
	_ = body.Close()
	if readErr != nil {
		return fmt.Errorf("read raw object stream: %w", readErr)
	}
	if int64(len(rawBytes)) == 0 {
		return p.failPermanently(ctx, ev, rawRecord, errors.New("uploaded file is empty (0 bytes)"))
	}
	if int64(len(rawBytes)) > p.maxBytes {
		return p.failPermanently(ctx, ev, rawRecord, fmt.Errorf("uploaded file exceeds maximum limit of %d bytes", p.maxBytes))
	}

	// 3. Magic-byte anti-spoofing inspection & SHA-256 checksum
	detectedMIME := processor.DetectMIME(rawBytes)
	if err := processor.ValidateMIME(ev.DeclaredMimeType, detectedMIME); err != nil {
		return p.failPermanently(ctx, ev, rawRecord, err)
	}
	checksum := processor.ComputeSHA256(rawBytes)

	// 4. Process based on verified file type
	var origWidth, origHeight int32
	var variantInputs []*metadatav1.VariantInput

	if detectedMIME != "application/pdf" {
		imgRes, err := processor.ProcessImage(rawBytes, processor.DefaultImageVariants)
		if err != nil {
			if errors.Is(err, processor.ErrCorruptImage) {
				return p.failPermanently(ctx, ev, rawRecord, err)
			}
			return fmt.Errorf("process image: %w", err)
		}
		origWidth = imgRes.OriginalWidth
		origHeight = imgRes.OriginalHeight

		variantInputs = make([]*metadatav1.VariantInput, 0, len(imgRes.Variants))
		for _, v := range imgRes.Variants {
			variantKey := fmt.Sprintf("processed/%s/%s.%s", ev.AssetID, v.Name, v.Extension)
			if err := p.storage.PutObject(ctx, variantKey, v.MimeType, bytes.NewReader(v.Data), int64(len(v.Data))); err != nil {
				return fmt.Errorf("upload variant %s to s3: %w", v.Name, err)
			}
			variantInputs = append(variantInputs, &metadatav1.VariantInput{
				VariantName: v.Name,
				ObjectKey:   variantKey,
				MimeType:    v.MimeType,
				Width:       v.Width,
				Height:      v.Height,
				SizeBytes:   int64(len(v.Data)),
			})
		}
	}

	// 5. Commit READY state & all generated variants atomically via gRPC metadata-service
	if _, err := p.metadata.MarkAssetReady(ctx, &metadatav1.MarkAssetReadyRequest{
		AssetId:          ev.AssetID,
		DetectedMimeType: detectedMIME,
		Sha256Checksum:   checksum,
		OriginalWidth:    origWidth,
		OriginalHeight:   origHeight,
		Variants:         variantInputs,
	}); err != nil {
		return fmt.Errorf("mark asset ready via gRPC: %w", err)
	}

	if p.logger != nil {
		p.logger.Info("asset_processed_ready",
			slog.String("asset_id", ev.AssetID),
			slog.String("detected_mime", detectedMIME),
			slog.String("sha256", checksum),
			slog.Int("variants_count", len(variantInputs)),
			slog.Float64("latency_ms", float64(time.Since(start).Microseconds())/1000.0),
		)
	}
	return nil
}

func (p *Pipeline) failPermanently(ctx context.Context, ev events.MediaUploadedEvent, rawRecord []byte, cause error) error {
	reason := cause.Error()
	if _, err := p.metadata.MarkAssetFailed(ctx, &metadatav1.MarkAssetFailedRequest{
		AssetId:       ev.AssetID,
		FailureReason: reason,
	}); err != nil && p.logger != nil {
		p.logger.Error("failed to mark asset FAILED via gRPC",
			slog.String("asset_id", ev.AssetID),
			slog.Any("error", err),
		)
	}

	if p.dlq != nil {
		if dlqErr := p.dlq.PublishDLQ(ctx, ev.AssetID, rawRecord, reason, 1); dlqErr != nil && p.logger != nil {
			p.logger.Error("failed to publish rejected asset to DLQ",
				slog.String("asset_id", ev.AssetID),
				slog.Any("error", dlqErr),
			)
		}
	}

	if p.logger != nil {
		p.logger.Warn("asset_rejected_permanently",
			slog.String("asset_id", ev.AssetID),
			slog.String("reason", reason),
		)
	}
	return PermanentError{Err: cause}
}

// MarkExhausted is called by the Kafka consumer when transient retries are exhausted.
func (p *Pipeline) MarkExhausted(ctx context.Context, assetID string, rawRecord []byte, lastErr error, attempts int) {
	reason := fmt.Sprintf("exhausted %d processing attempts: %v", attempts, lastErr)
	if assetID != "" {
		_, _ = p.metadata.MarkAssetFailed(ctx, &metadatav1.MarkAssetFailedRequest{
			AssetId:       assetID,
			FailureReason: reason,
		})
	}
	if p.dlq != nil {
		_ = p.dlq.PublishDLQ(ctx, assetID, rawRecord, reason, attempts)
	}
	if p.logger != nil {
		p.logger.Error("asset_sent_to_dlq_after_retries",
			slog.String("asset_id", assetID),
			slog.Int("attempts", attempts),
			slog.String("reason", reason),
		)
	}
}
