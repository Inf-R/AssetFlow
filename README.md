# AssetFlow

**Distributed Media & Document Processing Pipeline** built with Go microservices, gRPC/Protobuf, S3 Presigned URLs (RustFS / AWS S3), Redpanda (Kafka-compatible event streaming), PostgreSQL, OpenTelemetry, and Kubernetes.

AssetFlow decouples large binary file transfers from backend API servers using direct-to-S3 **Presigned Upload/Download URLs**, enforces strict internal service contracts via **gRPC + Protocol Buffers**, and processes uploaded files asynchronously via **Redpanda/Kafka** with magic-byte spoofing detection, SHA-256 checksumming, EXIF GPS stripping, and multi-resolution image variants.

---

## Architecture Overview

```mermaid
flowchart LR
    Client["Client (Swagger / curl)"] -->|"1. REST JSON"| GW["api-gateway\nAuth · Presigned URLs · REST"]
    GW -->|"gRPC (HTTP/2)"| Meta["metadata-service\ngRPC Server · Source of Truth"]
    Meta <--> PG[("PostgreSQL 16\nusers · media_assets · asset_variants")]

    Client -->|"2. Direct PUT (Private Bucket)"| S3[("RustFS / AWS S3\nObject Storage")]
    GW -->|"3. Publish media.uploaded"| Kafka[("Redpanda\nKafka-Compatible Stream")]

    Kafka -->|"Consume Event"| Worker["media-worker\nMagic Bytes · SHA-256 · Resize · Strip EXIF"]
    Worker <-->|"Raw / Processed Objects"| S3
    Worker -->|"4. Update Status READY/FAILED (gRPC)"| Meta
```

---

## API Endpoints (`api-gateway` — Port `8081`)

| Method | Endpoint | Auth | Description |
| :--- | :--- | :--- | :--- |
| `GET` | `/health` | Public | Checks gRPC `metadata-service`, S3 bucket, and Redpanda brokers |
| `GET` | `/swagger/*any` | Public | Interactive Swagger / OpenAPI UI |
| `POST` | `/api/v1/auth/register` | Public | Register account via gRPC `metadata-service` & return JWT |
| `POST` | `/api/v1/auth/login` | Public | Authenticate user & return JWT |
| `POST` | `/api/v1/assets/presign` | Bearer | Register `PENDING_UPLOAD` asset & issue short-lived S3 Presigned PUT URL |
| `POST` | `/api/v1/assets/:id/complete` | Bearer | Verify S3 `HeadObject`, transition to `PROCESSING`, publish `media.uploaded` to Redpanda |
| `GET` | `/api/v1/assets` | Bearer | List authenticated user's assets & processed variants |
| `GET` | `/api/v1/assets/:id` | Bearer | Get single asset details (anti-IDOR ownership enforced via gRPC) |
| `GET` | `/api/v1/assets/:id/download` | Bearer | Issue short-lived S3 Presigned GET URL (`?variant=raw\|thumbnail\|medium`) |

---

## Local Quick Start

```bash
cp .env.example .env

# 1. Start PostgreSQL (5433), RustFS S3 (9000/9001), Redpanda (19092/8085), and Jaeger (16686)
make infra-up

# 2. Apply SQL migrations
make migrate-up

# 3. Terminal 1 — Start gRPC metadata-service (port 50051)
make run-metadata

# 4. Terminal 2 — Start REST api-gateway (port 8081)
make run-gateway

# 5. Terminal 3 — Start Redpanda media-worker
make run-worker
```

### Local Developer Consoles
- **Swagger UI:** `http://localhost:8081/swagger/index.html`
- **RustFS S3 Console:** `http://localhost:9001` (`minioadmin` / `minioadmin123`)
- **Redpanda Kafka Console:** `http://localhost:8085` (inspect `media.uploaded` topic & offsets)
- **Jaeger Tracing UI:** `http://localhost:16686`

---

## Implementation Progress

- [x] **Protobuf Contract & `metadata-service` (gRPC + PostgreSQL):** Versioned `metadata.proto` contract (8 RPCs), generated Go gRPC stubs, PostgreSQL schema & migrations (`users`, `media_assets`, `asset_variants`), anti-IDOR enforcement, atomic state transitions, idempotent variant upserts, structured JSON gRPC logging interceptor, native gRPC Health & Reflection, and `bufconn` unit tests.
- [x] **`api-gateway` (REST + JWT + S3 Presigned URLs + Redpanda Producer):** Gin HTTP API with Swagger, JWT auth via gRPC, AWS S3 SDK v2 dual-endpoint presigner (RustFS / MinIO / AWS S3), `HeadObject` upload verification, gRPC-to-HTTP error mapping, and `franz-go` Kafka event publishing partitioned by `asset_id`.
- [x] **`media-worker` (Kafka Consumer + File Security + Image Processing):** `franz-go` consumer group with manual offset commits, magic-byte anti-spoofing validation, SHA-256 checksum, EXIF GPS stripping via clean re-encoding, proportional multi-resolution variants (`thumbnail` 300px, `medium` 1080px), transient backoff retry, and Dead Letter Topic (`media.uploaded.dlq`).
- [ ] **Observability, Containers, Kubernetes & CI/CD:** OpenTelemetry distributed tracing (Jaeger), Prometheus `/metrics`, distroless multi-stage containers, Kubernetes/Helm manifests + HPA, and GitHub Actions CI/CD.
