package worker_test

import (
	"bytes"
	"context"
	"image"
	"image/color"
	"image/png"
	"io"
	"testing"

	metadatav1 "github.com/Inf-R/assetflow/gen/proto/metadata/v1"
	"github.com/Inf-R/assetflow/internal/worker"
	"github.com/Inf-R/assetflow/pkg/events"
	"github.com/google/uuid"
	"google.golang.org/grpc"
)

type stubMetadata struct {
	status    metadatav1.AssetStatus
	readyReq  *metadatav1.MarkAssetReadyRequest
	failedReq *metadatav1.MarkAssetFailedRequest
}

func (s *stubMetadata) CreateUser(_ context.Context, _ *metadatav1.CreateUserRequest, _ ...grpc.CallOption) (*metadatav1.CreateUserResponse, error) {
	return nil, nil
}
func (s *stubMetadata) GetUserByEmail(_ context.Context, _ *metadatav1.GetUserByEmailRequest, _ ...grpc.CallOption) (*metadatav1.GetUserByEmailResponse, error) {
	return nil, nil
}
func (s *stubMetadata) CreateAsset(_ context.Context, _ *metadatav1.CreateAssetRequest, _ ...grpc.CallOption) (*metadatav1.CreateAssetResponse, error) {
	return nil, nil
}
func (s *stubMetadata) GetAsset(_ context.Context, in *metadatav1.GetAssetRequest, _ ...grpc.CallOption) (*metadatav1.GetAssetResponse, error) {
	return &metadatav1.GetAssetResponse{Asset: &metadatav1.MediaAsset{Id: in.GetAssetId(), Status: s.status}}, nil
}
func (s *stubMetadata) ListUserAssets(_ context.Context, _ *metadatav1.ListUserAssetsRequest, _ ...grpc.CallOption) (*metadatav1.ListUserAssetsResponse, error) {
	return nil, nil
}
func (s *stubMetadata) MarkAssetProcessing(_ context.Context, _ *metadatav1.MarkAssetProcessingRequest, _ ...grpc.CallOption) (*metadatav1.MarkAssetProcessingResponse, error) {
	return nil, nil
}
func (s *stubMetadata) MarkAssetReady(_ context.Context, in *metadatav1.MarkAssetReadyRequest, _ ...grpc.CallOption) (*metadatav1.MarkAssetReadyResponse, error) {
	s.readyReq = in
	return &metadatav1.MarkAssetReadyResponse{}, nil
}
func (s *stubMetadata) MarkAssetFailed(_ context.Context, in *metadatav1.MarkAssetFailedRequest, _ ...grpc.CallOption) (*metadatav1.MarkAssetFailedResponse, error) {
	s.failedReq = in
	return &metadatav1.MarkAssetFailedResponse{}, nil
}

type stubStore struct {
	raw     []byte
	written map[string][]byte
}

func (s *stubStore) GetObject(_ context.Context, _ string) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(s.raw)), nil
}
func (s *stubStore) PutObject(_ context.Context, key, _ string, body io.Reader, _ int64) error {
	if s.written == nil {
		s.written = make(map[string][]byte)
	}
	b, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	s.written[key] = b
	return nil
}

type spyDLQ struct {
	count      int
	lastReason string
}

func (d *spyDLQ) PublishDLQ(_ context.Context, _ string, _ []byte, reason string, _ int) error {
	d.count++
	d.lastReason = reason
	return nil
}

func makeSamplePNG(w, h int) []byte {
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	img.Set(0, 0, color.RGBA{R: 255, G: 100, B: 50, A: 255})
	var buf bytes.Buffer
	_ = png.Encode(&buf, img)
	return buf.Bytes()
}

func TestPipeline_ValidImageMarksReadyAndUploadsVariants(t *testing.T) {
	meta := &stubMetadata{status: metadatav1.AssetStatus_ASSET_STATUS_PROCESSING}
	store := &stubStore{raw: makeSamplePNG(1200, 600)}
	dlq := &spyDLQ{}

	p := worker.NewPipeline(meta, store, dlq, 5*1024*1024, nil)
	assetID := uuid.NewString()
	ev := events.NewMediaUploadedEvent(assetID, uuid.NewString(), "raw/"+assetID+"/pic.png", "image/png", int64(len(store.raw)))

	if err := p.HandleEvent(context.Background(), ev, []byte(`{}`)); err != nil {
		t.Fatalf("HandleEvent failed: %v", err)
	}
	if meta.readyReq == nil {
		t.Fatal("expected MarkAssetReady to be called")
	}
	if meta.readyReq.GetDetectedMimeType() != "image/png" || len(meta.readyReq.GetSha256Checksum()) != 64 {
		t.Fatalf("unexpected ready metadata: mime=%q sha=%q", meta.readyReq.GetDetectedMimeType(), meta.readyReq.GetSha256Checksum())
	}
	if len(meta.readyReq.GetVariants()) != 2 || len(store.written) != 2 {
		t.Fatalf("expected 2 uploaded variants, got meta=%d store=%d", len(meta.readyReq.GetVariants()), len(store.written))
	}
	if dlq.count != 0 {
		t.Fatalf("expected 0 DLQ publishes on valid image, got %d", dlq.count)
	}
}

func TestPipeline_SpoofedFileMarksFailedAndPublishesDLQ(t *testing.T) {
	meta := &stubMetadata{status: metadatav1.AssetStatus_ASSET_STATUS_PROCESSING}
	store := &stubStore{raw: []byte("#!/bin/sh\nrm -rf /\n")}
	dlq := &spyDLQ{}

	p := worker.NewPipeline(meta, store, dlq, 5*1024*1024, nil)
	assetID := uuid.NewString()
	ev := events.NewMediaUploadedEvent(assetID, uuid.NewString(), "raw/"+assetID+"/evil.jpg", "image/jpeg", int64(len(store.raw)))

	err := p.HandleEvent(context.Background(), ev, []byte(`{"asset_id":"evil"}`))
	if !worker.IsPermanent(err) {
		t.Fatalf("expected PermanentError for spoofed file, got %v", err)
	}
	if meta.failedReq == nil || meta.failedReq.GetAssetId() != assetID {
		t.Fatal("expected MarkAssetFailed to be called for spoofed file")
	}
	if dlq.count != 1 {
		t.Fatalf("expected 1 DLQ publish for spoofed file, got %d", dlq.count)
	}
}

func TestPipeline_SkipsAlreadyReadyAsset(t *testing.T) {
	meta := &stubMetadata{status: metadatav1.AssetStatus_ASSET_STATUS_READY}
	store := &stubStore{raw: nil}
	dlq := &spyDLQ{}

	p := worker.NewPipeline(meta, store, dlq, 5*1024*1024, nil)
	ev := events.NewMediaUploadedEvent(uuid.NewString(), uuid.NewString(), "raw/x/y.png", "image/png", 100)

	if err := p.HandleEvent(context.Background(), ev, []byte(`{}`)); err != nil {
		t.Fatalf("expected idempotent skip without error, got %v", err)
	}
	if meta.readyReq != nil || meta.failedReq != nil {
		t.Fatal("expected no gRPC mutations when asset is already READY")
	}
}
