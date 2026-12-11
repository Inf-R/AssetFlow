.PHONY: up down infra-up infra-down proto swagger migrate-up migrate-down run-metadata run-gateway run-worker build-all test

DATABASE_URL ?= postgres://assetflow:assetflow_secret@localhost:5433/assetflow?sslmode=disable

# One-command full-stack containerized AssetFlow (all 9 containers)
up:
	docker compose up -d --build

down:
	docker compose down

# Infrastructure only (when running Go services natively)
infra-up:
	docker compose up -d postgres rustfs redpanda redpanda-console jaeger

infra-down:
	docker compose down

proto:
	protoc \
		--go_out=gen/proto --go_opt=paths=source_relative \
		--go-grpc_out=gen/proto --go-grpc_opt=paths=source_relative \
		-I proto \
		proto/metadata/v1/metadata.proto

swagger:
	swag init -g cmd/api-gateway/main.go -o docs --parseDependency --parseInternal

migrate-up:
	migrate -path migrations -database "$(DATABASE_URL)" up

migrate-down:
	migrate -path migrations -database "$(DATABASE_URL)" down 1

run-metadata:
	go run ./cmd/metadata-service

run-gateway:
	go run ./cmd/api-gateway

run-worker:
	go run ./cmd/media-worker

build-all:
	go build -o bin/metadata-service ./cmd/metadata-service
	go build -o bin/api-gateway ./cmd/api-gateway
	go build -o bin/media-worker ./cmd/media-worker

test:
	go test -v ./...
