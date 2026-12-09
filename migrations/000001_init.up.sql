CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- Users owning private media & document assets
CREATE TABLE users (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email         TEXT NOT NULL UNIQUE,
    full_name     TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Core media asset lifecycle table
CREATE TABLE media_assets (
    id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id           UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    original_filename  TEXT NOT NULL,
    declared_mime_type TEXT NOT NULL,
    detected_mime_type TEXT,
    size_bytes         BIGINT NOT NULL CHECK (size_bytes > 0),
    sha256_checksum    TEXT,
    raw_object_key     TEXT NOT NULL UNIQUE,
    original_width     INT CHECK (original_width IS NULL OR original_width > 0),
    original_height    INT CHECK (original_height IS NULL OR original_height > 0),
    status             TEXT NOT NULL DEFAULT 'PENDING_UPLOAD'
                       CHECK (status IN ('PENDING_UPLOAD', 'PROCESSING', 'READY', 'FAILED')),
    failure_reason     TEXT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Processed output variants (e.g., thumbnail 300px, medium 1080px)
CREATE TABLE asset_variants (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    asset_id     UUID NOT NULL REFERENCES media_assets(id) ON DELETE CASCADE,
    variant_name TEXT NOT NULL,
    object_key   TEXT NOT NULL UNIQUE,
    mime_type    TEXT NOT NULL,
    width        INT NOT NULL CHECK (width > 0),
    height       INT NOT NULL CHECK (height > 0),
    size_bytes   BIGINT NOT NULL CHECK (size_bytes > 0),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_asset_variant_name UNIQUE (asset_id, variant_name)
);

-- Indexes for common access patterns
CREATE INDEX idx_media_assets_owner_created ON media_assets(owner_id, created_at DESC);
CREATE INDEX idx_media_assets_status ON media_assets(status);
CREATE INDEX idx_media_assets_sha256 ON media_assets(sha256_checksum) WHERE sha256_checksum IS NOT NULL;
CREATE INDEX idx_asset_variants_asset_id ON asset_variants(asset_id);
