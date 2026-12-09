package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/Inf-R/assetflow/internal/metadata/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func NewPool(ctx context.Context, dsn string, maxConns, minConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}
	cfg.MaxConns = maxConns
	cfg.MinConns = minConns
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return pool, nil
}

type PostgresRepository struct {
	pool *pgxpool.Pool
}

func NewPostgresRepository(pool *pgxpool.Pool) *PostgresRepository {
	return &PostgresRepository{pool: pool}
}

func (r *PostgresRepository) Ping(ctx context.Context) error {
	return r.pool.Ping(ctx)
}

func (r *PostgresRepository) CreateUser(ctx context.Context, user *domain.User) error {
	const q = `
		INSERT INTO users (email, full_name, password_hash)
		VALUES ($1, $2, $3)
		RETURNING id, created_at, updated_at
	`
	err := r.pool.QueryRow(ctx, q, user.Email, user.FullName, user.PasswordHash).
		Scan(&user.ID, &user.CreatedAt, &user.UpdatedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return domain.ErrEmailAlreadyExists
		}
		return fmt.Errorf("insert user: %w", err)
	}
	return nil
}

func (r *PostgresRepository) GetUserByEmail(ctx context.Context, email string) (*domain.User, error) {
	const q = `
		SELECT id, email, full_name, password_hash, created_at, updated_at
		FROM users
		WHERE email = $1
	`
	var u domain.User
	err := r.pool.QueryRow(ctx, q, email).Scan(
		&u.ID, &u.Email, &u.FullName, &u.PasswordHash, &u.CreatedAt, &u.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, fmt.Errorf("get user by email: %w", err)
	}
	return &u, nil
}

func (r *PostgresRepository) CreateAsset(ctx context.Context, asset *domain.MediaAsset) error {
	const q = `
		INSERT INTO media_assets (id, owner_id, original_filename, declared_mime_type, size_bytes, raw_object_key, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING created_at, updated_at
	`
	err := r.pool.QueryRow(
		ctx, q,
		asset.ID, asset.OwnerID, asset.OriginalFilename, asset.DeclaredMimeType,
		asset.SizeBytes, asset.RawObjectKey, domain.StatusPendingUpload,
	).Scan(&asset.CreatedAt, &asset.UpdatedAt)
	if err != nil {
		return fmt.Errorf("insert media asset: %w", err)
	}
	asset.Status = domain.StatusPendingUpload
	asset.Variants = []domain.AssetVariant{}
	return nil
}

func (r *PostgresRepository) GetAssetWithVariants(ctx context.Context, assetID string) (*domain.MediaAsset, error) {
	const q = `
		SELECT id, owner_id, original_filename, declared_mime_type, detected_mime_type,
		       size_bytes, sha256_checksum, raw_object_key, original_width, original_height,
		       status, failure_reason, created_at, updated_at
		FROM media_assets
		WHERE id = $1
	`
	a, err := scanAsset(r.pool.QueryRow(ctx, q, assetID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, fmt.Errorf("get asset by id: %w", err)
	}

	variants, err := r.listVariantsByAssetIDs(ctx, []string{a.ID})
	if err != nil {
		return nil, err
	}
	a.Variants = variants[a.ID]
	if a.Variants == nil {
		a.Variants = []domain.AssetVariant{}
	}
	return a, nil
}

func (r *PostgresRepository) ListUserAssetsWithVariants(ctx context.Context, ownerID string, limit, offset int32) ([]domain.MediaAsset, error) {
	const q = `
		SELECT id, owner_id, original_filename, declared_mime_type, detected_mime_type,
		       size_bytes, sha256_checksum, raw_object_key, original_width, original_height,
		       status, failure_reason, created_at, updated_at
		FROM media_assets
		WHERE owner_id = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3
	`
	rows, err := r.pool.Query(ctx, q, ownerID, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("list user assets: %w", err)
	}
	defer rows.Close()

	assets := make([]domain.MediaAsset, 0)
	assetIDs := make([]string, 0)
	for rows.Next() {
		a, err := scanAsset(rows)
		if err != nil {
			return nil, fmt.Errorf("scan asset row: %w", err)
		}
		a.Variants = []domain.AssetVariant{}
		assets = append(assets, *a)
		assetIDs = append(assetIDs, a.ID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate assets: %w", err)
	}
	if len(assets) == 0 {
		return assets, nil
	}

	// Batch load all variants in 1 query (prevents N+1 queries)
	variantsByAsset, err := r.listVariantsByAssetIDs(ctx, assetIDs)
	if err != nil {
		return nil, err
	}
	for i := range assets {
		if vs, ok := variantsByAsset[assets[i].ID]; ok {
			assets[i].Variants = vs
		}
	}
	return assets, nil
}

func (r *PostgresRepository) MarkAssetProcessing(ctx context.Context, assetID, ownerID string, actualSizeBytes int64) (*domain.MediaAsset, error) {
	const q = `
		UPDATE media_assets
		SET status = $3, size_bytes = $4, updated_at = NOW()
		WHERE id = $1 AND owner_id = $2 AND status = $5
		RETURNING id
	`
	var updatedID string
	err := r.pool.QueryRow(
		ctx, q,
		assetID, ownerID, domain.StatusProcessing, actualSizeBytes, domain.StatusPendingUpload,
	).Scan(&updatedID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			existing, findErr := r.GetAssetWithVariants(ctx, assetID)
			if findErr != nil {
				return nil, findErr
			}
			if existing.OwnerID != ownerID {
				return nil, domain.ErrForbidden
			}
			return nil, fmt.Errorf("%w: cannot transition asset from %s to %s", domain.ErrInvalidTransition, existing.Status, domain.StatusProcessing)
		}
		return nil, fmt.Errorf("mark asset processing: %w", err)
	}
	return r.GetAssetWithVariants(ctx, assetID)
}

func (r *PostgresRepository) MarkAssetReady(
	ctx context.Context,
	assetID, detectedMime, sha256 string,
	origWidth, origHeight int32,
	variants []domain.VariantSpec,
) (*domain.MediaAsset, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin mark ready tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var wArg, hArg any
	if origWidth > 0 {
		wArg = origWidth
	}
	if origHeight > 0 {
		hArg = origHeight
	}

	const updateAsset = `
		UPDATE media_assets
		SET status = 'READY',
		    detected_mime_type = $2,
		    sha256_checksum = $3,
		    original_width = $4,
		    original_height = $5,
		    failure_reason = NULL,
		    updated_at = NOW()
		WHERE id = $1 AND status IN ('PROCESSING', 'READY')
		RETURNING id
	`
	var updatedID string
	if err := tx.QueryRow(ctx, updateAsset, assetID, detectedMime, sha256, wArg, hArg).Scan(&updatedID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			existing, findErr := r.GetAssetWithVariants(ctx, assetID)
			if findErr != nil {
				return nil, findErr
			}
			return nil, fmt.Errorf("%w: cannot transition asset from %s to READY", domain.ErrInvalidTransition, existing.Status)
		}
		return nil, fmt.Errorf("update asset ready: %w", err)
	}

	// Upsert variants so duplicate Kafka redeliveries remain idempotent
	const upsertVariant = `
		INSERT INTO asset_variants (asset_id, variant_name, object_key, mime_type, width, height, size_bytes)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (asset_id, variant_name) DO UPDATE
		SET object_key = EXCLUDED.object_key,
		    mime_type = EXCLUDED.mime_type,
		    width = EXCLUDED.width,
		    height = EXCLUDED.height,
		    size_bytes = EXCLUDED.size_bytes
	`
	for _, v := range variants {
		if _, err := tx.Exec(
			ctx, upsertVariant,
			assetID, v.VariantName, v.ObjectKey, v.MimeType, v.Width, v.Height, v.SizeBytes,
		); err != nil {
			return nil, fmt.Errorf("upsert variant %s: %w", v.VariantName, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit mark ready tx: %w", err)
	}

	return r.GetAssetWithVariants(ctx, assetID)
}

func (r *PostgresRepository) MarkAssetFailed(ctx context.Context, assetID, reason string) (*domain.MediaAsset, error) {
	const q = `
		UPDATE media_assets
		SET status = 'FAILED',
		    failure_reason = $2,
		    updated_at = NOW()
		WHERE id = $1 AND status IN ('PENDING_UPLOAD', 'PROCESSING', 'FAILED')
		RETURNING id
	`
	var updatedID string
	if err := r.pool.QueryRow(ctx, q, assetID, reason).Scan(&updatedID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			existing, findErr := r.GetAssetWithVariants(ctx, assetID)
			if findErr != nil {
				return nil, findErr
			}
			return nil, fmt.Errorf("%w: cannot transition asset from %s to FAILED", domain.ErrInvalidTransition, existing.Status)
		}
		return nil, fmt.Errorf("mark asset failed: %w", err)
	}
	return r.GetAssetWithVariants(ctx, assetID)
}

func (r *PostgresRepository) listVariantsByAssetIDs(ctx context.Context, assetIDs []string) (map[string][]domain.AssetVariant, error) {
	const q = `
		SELECT id, asset_id, variant_name, object_key, mime_type, width, height, size_bytes, created_at
		FROM asset_variants
		WHERE asset_id = ANY($1::uuid[])
		ORDER BY width ASC
	`
	rows, err := r.pool.Query(ctx, q, assetIDs)
	if err != nil {
		return nil, fmt.Errorf("batch load variants: %w", err)
	}
	defer rows.Close()

	result := make(map[string][]domain.AssetVariant, len(assetIDs))
	for rows.Next() {
		var v domain.AssetVariant
		if err := rows.Scan(
			&v.ID, &v.AssetID, &v.VariantName, &v.ObjectKey,
			&v.MimeType, &v.Width, &v.Height, &v.SizeBytes, &v.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan asset variant: %w", err)
		}
		result[v.AssetID] = append(result[v.AssetID], v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate variants: %w", err)
	}
	return result, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanAsset(row rowScanner) (*domain.MediaAsset, error) {
	var a domain.MediaAsset
	var detectedMime, sha256, failureReason sql.NullString
	var origW, origH sql.NullInt32

	err := row.Scan(
		&a.ID, &a.OwnerID, &a.OriginalFilename, &a.DeclaredMimeType, &detectedMime,
		&a.SizeBytes, &sha256, &a.RawObjectKey, &origW, &origH,
		&a.Status, &failureReason, &a.CreatedAt, &a.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	a.DetectedMimeType = detectedMime.String
	a.SHA256Checksum = sha256.String
	a.FailureReason = failureReason.String
	a.OriginalWidth = origW.Int32
	a.OriginalHeight = origH.Int32
	return &a, nil
}
