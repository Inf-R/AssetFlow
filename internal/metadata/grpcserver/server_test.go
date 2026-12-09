package grpcserver_test

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	metadatav1 "github.com/Inf-R/assetflow/gen/proto/metadata/v1"
	"github.com/Inf-R/assetflow/internal/metadata/domain"
	"github.com/Inf-R/assetflow/internal/metadata/grpcserver"
	"github.com/Inf-R/assetflow/internal/metadata/service"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type memRepo struct {
	mu          sync.Mutex
	usersByMail map[string]*domain.User
	assetsByID  map[string]*domain.MediaAsset
}

func newMemRepo() *memRepo {
	return &memRepo{
		usersByMail: make(map[string]*domain.User),
		assetsByID:  make(map[string]*domain.MediaAsset),
	}
}

func (m *memRepo) Ping(_ context.Context) error { return nil }

func (m *memRepo) CreateUser(_ context.Context, u *domain.User) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.usersByMail[u.Email]; exists {
		return domain.ErrEmailAlreadyExists
	}
	u.ID = uuid.NewString()
	now := time.Now().UTC()
	u.CreatedAt = now
	u.UpdatedAt = now
	cp := *u
	m.usersByMail[u.Email] = &cp
	return nil
}

func (m *memRepo) GetUserByEmail(_ context.Context, email string) (*domain.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.usersByMail[email]
	if !ok {
		return nil, domain.ErrNotFound
	}
	cp := *u
	return &cp, nil
}

func (m *memRepo) CreateAsset(_ context.Context, a *domain.MediaAsset) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	a.Status = domain.StatusPendingUpload
	a.CreatedAt = now
	a.UpdatedAt = now
	a.Variants = []domain.AssetVariant{}
	cp := *a
	m.assetsByID[a.ID] = &cp
	return nil
}

func (m *memRepo) GetAssetWithVariants(_ context.Context, id string) (*domain.MediaAsset, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.assetsByID[id]
	if !ok {
		return nil, domain.ErrNotFound
	}
	cp := *a
	return &cp, nil
}

func (m *memRepo) ListUserAssetsWithVariants(_ context.Context, ownerID string, _, _ int32) ([]domain.MediaAsset, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]domain.MediaAsset, 0)
	for _, a := range m.assetsByID {
		if a.OwnerID == ownerID {
			out = append(out, *a)
		}
	}
	return out, nil
}

func (m *memRepo) MarkAssetProcessing(_ context.Context, assetID, ownerID string, actualSize int64) (*domain.MediaAsset, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.assetsByID[assetID]
	if !ok {
		return nil, domain.ErrNotFound
	}
	if a.OwnerID != ownerID {
		return nil, domain.ErrForbidden
	}
	if a.Status != domain.StatusPendingUpload {
		return nil, domain.ErrInvalidTransition
	}
	a.Status = domain.StatusProcessing
	a.SizeBytes = actualSize
	a.UpdatedAt = time.Now().UTC()
	cp := *a
	return &cp, nil
}

func (m *memRepo) MarkAssetReady(_ context.Context, assetID, detectedMime, sha256 string, origW, origH int32, variants []domain.VariantSpec) (*domain.MediaAsset, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.assetsByID[assetID]
	if !ok {
		return nil, domain.ErrNotFound
	}
	if a.Status != domain.StatusProcessing && a.Status != domain.StatusReady {
		return nil, domain.ErrInvalidTransition
	}
	a.Status = domain.StatusReady
	a.DetectedMimeType = detectedMime
	a.SHA256Checksum = sha256
	a.OriginalWidth = origW
	a.OriginalHeight = origH
	a.Variants = make([]domain.AssetVariant, 0, len(variants))
	for _, v := range variants {
		a.Variants = append(a.Variants, domain.AssetVariant{
			ID:          uuid.NewString(),
			AssetID:     assetID,
			VariantName: v.VariantName,
			ObjectKey:   v.ObjectKey,
			MimeType:    v.MimeType,
			Width:       v.Width,
			Height:      v.Height,
			SizeBytes:   v.SizeBytes,
			CreatedAt:   time.Now().UTC(),
		})
	}
	cp := *a
	return &cp, nil
}

func (m *memRepo) MarkAssetFailed(_ context.Context, assetID, reason string) (*domain.MediaAsset, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.assetsByID[assetID]
	if !ok {
		return nil, domain.ErrNotFound
	}
	a.Status = domain.StatusFailed
	a.FailureReason = reason
	cp := *a
	return &cp, nil
}

func startBufconnServer(t *testing.T) metadatav1.MetadataServiceClient {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	metadatav1.RegisterMetadataServiceServer(srv, grpcserver.New(service.New(newMemRepo())))

	go func() {
		_ = srv.Serve(lis)
	}()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn gRPC server: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return metadatav1.NewMetadataServiceClient(conn)
}

func TestMetadataGRPC_UserAndAssetLifecycle(t *testing.T) {
	ctx := context.Background()
	client := startBufconnServer(t)

	// 1. CreateUser & duplicate email -> AlreadyExists
	uResp, err := client.CreateUser(ctx, &metadatav1.CreateUserRequest{
		Email:        "alice@example.com",
		FullName:     "Alice Engineer",
		PasswordHash: "hashed_secret",
	})
	if err != nil {
		t.Fatalf("CreateUser failed: %v", err)
	}
	ownerID := uResp.GetUser().GetId()

	_, err = client.CreateUser(ctx, &metadatav1.CreateUserRequest{
		Email:        "alice@example.com",
		FullName:     "Alice Duplicate",
		PasswordHash: "hashed_secret",
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected AlreadyExists, got %v", status.Code(err))
	}

	// 2. CreateAsset -> PENDING_UPLOAD
	assetID := uuid.NewString()
	createRes, err := client.CreateAsset(ctx, &metadatav1.CreateAssetRequest{
		AssetId:          assetID,
		OwnerId:          ownerID,
		OriginalFilename: "kyc-id.jpg",
		DeclaredMimeType: "image/jpeg",
		SizeBytes:        204800,
		RawObjectKey:     "raw/" + assetID + "/kyc-id.jpg",
	})
	if err != nil {
		t.Fatalf("CreateAsset failed: %v", err)
	}
	if createRes.GetAsset().GetStatus() != metadatav1.AssetStatus_ASSET_STATUS_PENDING_UPLOAD {
		t.Fatalf("expected PENDING_UPLOAD, got %v", createRes.GetAsset().GetStatus())
	}

	// 3. Anti-IDOR enforcement on GetAsset
	_, err = client.GetAsset(ctx, &metadatav1.GetAssetRequest{
		AssetId:     assetID,
		RequesterId: uuid.NewString(),
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for non-owner, got %v", status.Code(err))
	}

	// Internal worker call (empty requester_id) succeeds
	if _, err := client.GetAsset(ctx, &metadatav1.GetAssetRequest{AssetId: assetID}); err != nil {
		t.Fatalf("internal GetAsset failed: %v", err)
	}

	// 4. Transition PENDING_UPLOAD -> PROCESSING -> READY
	procRes, err := client.MarkAssetProcessing(ctx, &metadatav1.MarkAssetProcessingRequest{
		AssetId:         assetID,
		OwnerId:         ownerID,
		ActualSizeBytes: 204900,
	})
	if err != nil || procRes.GetAsset().GetStatus() != metadatav1.AssetStatus_ASSET_STATUS_PROCESSING {
		t.Fatalf("MarkAssetProcessing failed: res=%v err=%v", procRes, err)
	}

	readyRes, err := client.MarkAssetReady(ctx, &metadatav1.MarkAssetReadyRequest{
		AssetId:          assetID,
		DetectedMimeType: "image/jpeg",
		Sha256Checksum:   "e3b0c44298fc1c149afbf4c8996fb924",
		OriginalWidth:    1920,
		OriginalHeight:   1080,
		Variants: []*metadatav1.VariantInput{
			{VariantName: "thumbnail", ObjectKey: "processed/" + assetID + "/thumb.jpg", MimeType: "image/jpeg", Width: 300, Height: 168, SizeBytes: 12000},
			{VariantName: "medium", ObjectKey: "processed/" + assetID + "/medium.jpg", MimeType: "image/jpeg", Width: 1080, Height: 607, SizeBytes: 85000},
		},
	})
	if err != nil {
		t.Fatalf("MarkAssetReady failed: %v", err)
	}
	if readyRes.GetAsset().GetStatus() != metadatav1.AssetStatus_ASSET_STATUS_READY || len(readyRes.GetAsset().GetVariants()) != 2 {
		t.Fatalf("unexpected ready asset: %+v", readyRes.GetAsset())
	}

	// Re-marking a READY asset as PROCESSING must fail with FailedPrecondition
	_, err = client.MarkAssetProcessing(ctx, &metadatav1.MarkAssetProcessingRequest{
		AssetId:         assetID,
		OwnerId:         ownerID,
		ActualSizeBytes: 204900,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition on invalid transition, got %v", status.Code(err))
	}
}

func TestMetadataGRPC_MarkAssetFailed(t *testing.T) {
	ctx := context.Background()
	client := startBufconnServer(t)

	uResp, _ := client.CreateUser(ctx, &metadatav1.CreateUserRequest{
		Email: "bob@example.com", FullName: "Bob", PasswordHash: "hash",
	})
	assetID := uuid.NewString()
	_, _ = client.CreateAsset(ctx, &metadatav1.CreateAssetRequest{
		AssetId:          assetID,
		OwnerId:          uResp.GetUser().GetId(),
		OriginalFilename: "fake.jpg",
		DeclaredMimeType: "image/jpeg",
		SizeBytes:        1024,
		RawObjectKey:     "raw/" + assetID + "/fake.jpg",
	})

	failRes, err := client.MarkAssetFailed(ctx, &metadatav1.MarkAssetFailedRequest{
		AssetId:       assetID,
		FailureReason: "spoofed file extension: detected application/x-msdownload",
	})
	if err != nil {
		t.Fatalf("MarkAssetFailed failed: %v", err)
	}
	if failRes.GetAsset().GetStatus() != metadatav1.AssetStatus_ASSET_STATUS_FAILED {
		t.Fatalf("expected FAILED status, got %v", failRes.GetAsset().GetStatus())
	}
	if failRes.GetAsset().GetFailureReason() == "" {
		t.Fatal("expected non-empty failure_reason")
	}
}
