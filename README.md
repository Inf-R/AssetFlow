# AssetFlow

[![CI/CD Pipeline](https://github.com/Inf-R/AssetFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/Inf-R/AssetFlow/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)
![gRPC](https://img.shields.io/badge/gRPC-Protobuf3-244C5A?logo=google&logoColor=white)
![Kafka](https://img.shields.io/badge/Redpanda-Kafka%20Compatible-E2401B)
![S3](https://img.shields.io/badge/Object%20Storage-AWS%20S3%20%2F%20RustFS-FF9900)
![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-Jaeger%20%2B%20Prometheus-425CC7)
![Docker](https://img.shields.io/badge/Docker-Distroless%20Non--Root-2496ED?logo=docker&logoColor=white)

**Distributed Media & Document Processing Pipeline** built with Go microservices, gRPC/Protobuf, direct-to-S3 Presigned URLs, Redpanda (Kafka-compatible event streaming), OpenTelemetry distributed tracing, Prometheus metrics, hardened distroless containers, Kubernetes HPA manifests, and GitHub Actions CI/CD.

AssetFlow eliminates API server RAM/bandwidth bottlenecks for large file uploads by issuing short-lived **S3 Presigned PUT/GET URLs** against a private bucket, enforcing strict inter-service contracts via **gRPC + Protocol Buffers**, and processing files asynchronously with **magic-byte anti-spoofing**, **SHA-256 checksumming**, **EXIF/GPS privacy stripping**, **multi-resolution resizing**, and **Dead Letter Topic (DLQ)** isolation.

---

## Architecture Overview

```mermaid
flowchart LR
    Client["Client (Swagger / curl)"] -->|"1. REST JSON"| GW["api-gateway\nGin · JWT · Presigner · /metrics"]
    GW -->|"gRPC (HTTP/2 + OTel)"| Meta["metadata-service\ngRPC Server · Source of Truth"]
    Meta <--> PG[("PostgreSQL 16\nusers · media_assets · asset_variants")]

    Client -->|"2. Direct PUT (Private Bucket)"| S3[("RustFS / AWS S3\nObject Storage")]
    GW -->|"3. Publish media.uploaded\n(W3C traceparent header)"| Kafka[("Redpanda\nKafka-Compatible Stream")]

    Kafka -->|"Consume Group (Manual Commit)"| Worker["media-worker\nMagic Bytes · SHA-256 · Resize · Strip EXIF"]
    Worker <-->|"Raw / Processed Variants"| S3
    Worker -->|"4. MarkAssetReady / Failed (gRPC)"| Meta
    Worker -.->|"Spoofed / Exhausted"| DLQ["media.uploaded.dlq"]

    GW -.->|"OTLP Traces"| Jaeger["Jaeger UI (:16686)"]
    Meta -.->|"OTLP Traces"| Jaeger
    Worker -.->|"OTLP Traces"| Jaeger
```

### Key Engineering Highlights
- **Zero-Bottleneck Direct-to-S3 Uploads:** Dual-endpoint AWS S3 SDK v2 client (`S3_ENDPOINT` internal vs `S3_PUBLIC_ENDPOINT` for SigV4-valid Presigned URLs) + mandatory `HeadObject` verification on `/complete` before transitioning `PENDING_UPLOAD -> PROCESSING`.
- **Strict Internal Contracts via gRPC & Protobuf:** Single-source-of-truth `proto/metadata/v1/metadata.proto` (8 RPCs), structured JSON gRPC logging interceptor, anti-IDOR ownership checks, anti-N+1 variant batch loading (`ANY($1::uuid[])`), idempotent variant upserts, native `grpc.health.v1`, and in-memory `bufconn` gRPC tests.
- **File Security & Clean Media Processing:** Raw **magic-byte inspection** (blocks spoofed extensions like `.sh`/`.exe` disguised as `.jpg`), `io.LimitReader(maxBytes+1)` OOM guard, **SHA-256 checksum**, proportional resizing (`thumbnail` 300px, `medium` 1080px, no upscaling), and **EXIF/GPS metadata stripping** via clean pixel re-encoding.
- **Resilient Kafka Consumer & DLQ:** `franz-go` Consumer Group with **manual offset commits**, Permanent vs Transient error classification, exponential backoff retries, and **Dead Letter Topic (`media.uploaded.dlq`)** with diagnostic headers (`x-dlq-reason`, `x-dlq-attempts`, `x-original-topic`).
- **End-to-End Distributed Tracing & Metrics:** OpenTelemetry W3C `traceparent` propagation spanning **REST -> gRPC -> Kafka Headers -> Worker -> gRPC** (11-span unified traces verified in Jaeger UI) plus low-cardinality **Prometheus `/metrics`** (`c.FullPath()`).
- **Hardened Distroless Containers & Kubernetes HPA:** Single multi-stage `Dockerfile` building 3 zero-shell `gcr.io/distroless/static-debian12:nonroot` images with built-in HTTP/gRPC `-healthcheck` probes, plus Kubernetes manifests (`k8s/`) featuring native gRPC probes and `HorizontalPodAutoscaler` (`2 -> 8` replicas for CPU-heavy `media-worker`).

---

## Project Structure

```text
AssetFlow/
├── .github/workflows/ci.yml    # Lint, -race unit/gRPC tests, 3-target matrix GHCR push
├── proto/metadata/v1/          # Single source of truth Protobuf contract
├── gen/proto/metadata/v1/      # Generated Go Protobuf & gRPC client/server stubs
├── cmd/
│   ├── metadata-service/       # gRPC server (:50051) + native gRPC -healthcheck probe
│   ├── api-gateway/            # REST gateway (:8081) + Swagger + /metrics + -healthcheck
│   └── media-worker/           # Redpanda Kafka consumer + image security/processing
├── internal/
│   ├── config/                 # Typed env loaders for all 3 services
│   ├── metadata/               # Domain, pgxpool repo, service, gRPC server & bufconn tests
│   ├── gateway/                # Gin handlers, middleware, Prometheus, Kafka producer, service
│   └── worker/                 # Magic-byte inspector, image processor, pipeline, Kafka consumer
├── pkg/
│   ├── crypto/ & jwt/          # Bcrypt & HS256 JWT helpers
│   ├── events/                 # Kafka event JSON contracts
│   ├── s3client/               # Dual-endpoint AWS S3 SDK v2 client & presigner
│   └── telemetry/              # OpenTelemetry OTLP tracer, Kafka header carrier & Prometheus metrics
├── migrations/                 # Versioned PostgreSQL SQL migrations
├── docs/                       # Auto-generated OpenAPI / Swagger specification
├── k8s/                        # Kubernetes Namespace, ConfigMap, Deployments, Services & HPA
├── Dockerfile                  # 3-target multi-stage distroless build
├── docker-compose.yml          # One-command full stack (all 9 containers)
└── Makefile                    # Developer workflow shortcuts
```

---

## Quick Start

### Option A: One-Command Full Stack (Docker Compose)
Builds all 3 distroless services and starts PostgreSQL 16, auto-migrate, RustFS (S3), Redpanda + Console, and Jaeger:

```bash
docker compose up -d --build
```

### Local Developer Consoles
- **Swagger UI:** `http://localhost:8081/swagger/index.html`
- **Prometheus Metrics:** `http://localhost:8081/metrics`
- **Jaeger Distributed Tracing UI:** `http://localhost:16686` *(select `api-gateway` -> Find Traces to view unified 3-service traces)*
- **Redpanda Kafka Console:** `http://localhost:8085` *(inspect `media.uploaded` & `media.uploaded.dlq`)*
- **RustFS S3 Console:** `http://localhost:9001` (`minioadmin` / `minioadmin123`)

### Option B: Run Go Binaries Natively
```bash
cp .env.example .env
make infra-up
make migrate-up

make run-metadata   # Terminal 1 (gRPC :50051)
make run-gateway    # Terminal 2 (REST :8081)
make run-worker     # Terminal 3 (Redpanda consumer)
```

### Kubernetes Deployment (Reference Manifests)
```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/metadata-service.yaml
kubectl apply -f k8s/api-gateway.yaml
kubectl apply -f k8s/media-worker.yaml
```

---

## API Endpoints (`api-gateway` — Port `8081`)

| Method | Endpoint | Auth | Description |
| :--- | :--- | :--- | :--- |
| `GET` | `/health` | Public | Checks gRPC `metadata-service`, S3 bucket, and Redpanda brokers |
| `GET` | `/metrics` | Public | Prometheus scrape endpoint (HTTP & custom upload counters) |
| `GET` | `/swagger/*any` | Public | Interactive Swagger / OpenAPI UI |
| `POST` | `/api/v1/auth/register` | Public | Register account via gRPC `metadata-service` & issue JWT |
| `POST` | `/api/v1/auth/login` | Public | Authenticate user & issue JWT |
| `POST` | `/api/v1/assets/presign` | Bearer | Register `PENDING_UPLOAD` asset & issue short-lived S3 Presigned PUT URL |
| `POST` | `/api/v1/assets/:id/complete` | Bearer | Verify S3 `HeadObject`, transition to `PROCESSING`, publish `media.uploaded` |
| `GET` | `/api/v1/assets` | Bearer | List authenticated user's assets & processed variants |
| `GET` | `/api/v1/assets/:id` | Bearer | Get single asset details (anti-IDOR enforced via gRPC) |
| `GET` | `/api/v1/assets/:id/download` | Bearer | Issue short-lived S3 Presigned GET URL (`?variant=raw\|thumbnail\|medium`) |

---

## Implementation Progress

- [x] **Protobuf Contract & `metadata-service` (gRPC + PostgreSQL):** Versioned `metadata.proto` (8 RPCs), generated Go stubs, PostgreSQL schema & migrations, anti-IDOR checks, atomic state transitions, idempotent variant upserts, structured JSON gRPC interceptor, native gRPC Health & Reflection, and `bufconn` tests.
- [x] **`api-gateway` (REST + JWT + S3 Presigned URLs + Redpanda Producer):** Gin HTTP API with Swagger, JWT auth via gRPC, dual-endpoint AWS S3 SDK v2 presigner (RustFS / AWS S3), `HeadObject` verification, gRPC-to-HTTP error mapping, and `franz-go` Kafka producer partitioned by `asset_id`.
- [x] **`media-worker` (Kafka Consumer + File Security + Image Processing):** `franz-go` consumer group with manual offset commits, magic-byte anti-spoofing, SHA-256 checksum, EXIF GPS stripping, proportional multi-resolution resizing (`thumbnail` 300px, `medium` 1080px), backoff retry, and Dead Letter Topic (`media.uploaded.dlq`).
- [x] **Observability, Distroless Containers, Kubernetes & CI/CD:** End-to-end OpenTelemetry distributed tracing across REST/gRPC/Kafka (verified in Jaeger), low-cardinality Prometheus `/metrics`, 3-target distroless non-root containers with built-in HTTP/gRPC health probes, Kubernetes manifests + `media-worker` HPA (`2 -> 8`), and GitHub Actions CI/CD pushing to GHCR.
