# syntax=docker/dockerfile:1

# ==========================================
# Stage 1: Build stripped static Go binaries
# ==========================================
FROM golang:1.27-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -tags="nomsgpack" -ldflags="-s -w" -o /out/metadata-service ./cmd/metadata-service && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -tags="nomsgpack" -ldflags="-s -w" -o /out/api-gateway ./cmd/api-gateway && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -tags="nomsgpack" -ldflags="-s -w" -o /out/media-worker ./cmd/media-worker

# ==========================================
# Target 1: gRPC metadata-service (distroless non-root)
# ==========================================
FROM gcr.io/distroless/static-debian12:nonroot AS metadata-service

WORKDIR /app
COPY --from=builder /out/metadata-service /app/metadata-service
USER nonroot:nonroot
EXPOSE 50051

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/app/metadata-service", "-healthcheck"]

ENTRYPOINT ["/app/metadata-service"]

# ==========================================
# Target 2: REST api-gateway (distroless non-root)
# ==========================================
FROM gcr.io/distroless/static-debian12:nonroot AS api-gateway

WORKDIR /app
COPY --from=builder /out/api-gateway /app/api-gateway
USER nonroot:nonroot
EXPOSE 8081

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/app/api-gateway", "-healthcheck"]

ENTRYPOINT ["/app/api-gateway"]

# ==========================================
# Target 3: Kafka media-worker (distroless non-root)
# ==========================================
FROM gcr.io/distroless/static-debian12:nonroot AS media-worker

WORKDIR /app
COPY --from=builder /out/media-worker /app/media-worker
USER nonroot:nonroot

ENTRYPOINT ["/app/media-worker"]
