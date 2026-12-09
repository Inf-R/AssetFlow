# AssetFlow

**Distributed Media & Document Processing Pipeline** built with Go microservices, gRPC/Protobuf, S3 Presigned URLs (MinIO/AWS S3), Redpanda (Kafka-compatible event streaming), PostgreSQL, OpenTelemetry, and Kubernetes.

AssetFlow decouples large binary file transfers from backend API servers using direct-to-S3 **Presigned Upload/Download URLs**, enforces strict internal service contracts via **gRPC + Protocol Buffers**, and processes uploaded files asynchronously via **Redpanda/Kafka** with magic-byte spoofing detection, SHA-256 checksumming, EXIF GPS stripping, and multi-resolution image variants.

---

## Architecture Overview

```mermaid
flowchart LR
    Client["Client"] -->|"1. REST JSON"| GW["api-gateway\nAuth · Presigned URLs"]
    GW -->|"gRPC (HTTP/2)"| Meta["metadata-service\ngRPC Server · Source of Truth"]
    Meta <--> PG[("PostgreSQL 16\nusers · media_assets · asset_variants")]

    Client -->|"2. Direct PUT (Private Bucket)"| S3[("MinIO / AWS S3\nObject Storage")]
    GW -->|"3. Publish media.uploaded"| Kafka[("Redpanda\nKafka-Compatible Stream")]

    Kafka -->|"Consume Event"| Worker["media-worker\nMagic Bytes · SHA-256 · Resize · Strip EXIF"]
    Worker <-->|"Raw / Processed Objects"| S3
    Worker -->|"4. Update Status READY/FAILED (gRPC)"| Meta
```

---

## Implementation Progress

- [x] **Protobuf Contract & `metadata-service` (gRPC + PostgreSQL):** Versioned `metadata.proto` contract (8 RPCs), generated Go gRPC stubs, PostgreSQL schema & migrations (`users`, `media_assets`, `asset_variants`), anti-IDOR enforcement, atomic state transitions, idempotent variant upserts, structured JSON gRPC logging interceptor, native gRPC Health & Reflection, and `bufconn` unit tests.
- [ ] **`api-gateway` (REST + JWT + S3 Presigned URLs + Redpanda Producer):** Gin HTTP API with Swagger, JWT auth via gRPC, MinIO/AWS S3 Presigned PUT/GET URLs, `HeadObject` verification, and Kafka event publishing.
- [ ] **`media-worker` (Kafka Consumer + File Security + Image Processing):** `franz-go` consumer group, magic-byte validation, SHA-256 checksum, EXIF GPS stripping, multi-resolution thumbnail/medium generation, and Dead Letter Topic (`media.uploaded.dlq`).
- [ ] **Observability, Containers, Kubernetes & CI/CD:** OpenTelemetry distributed tracing (Jaeger), Prometheus `/metrics`, distroless multi-stage containers, Kubernetes/Helm manifests + HPA, and GitHub Actions CI/CD.

---

## Local Quick Start (Phase 1)

```bash
cp .env.example .env

# 1. Start PostgreSQL (host port 5433), MinIO, Redpanda, and Jaeger
make infra-up

# 2. Apply SQL migrations
make migrate-up

# 3. Run the gRPC metadata-service (port 50051)
make run-metadata

# 4. Run gRPC bufconn unit tests
make test
```
