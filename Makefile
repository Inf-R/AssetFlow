.PHONY: infra-up infra-down proto migrate-up migrate-down run-metadata build-metadata test

DATABASE_URL ?= postgres://assetflow:assetflow_secret@localhost:5433/assetflow?sslmode=disable

infra-up:
	docker compose up -d postgres minio minio-init redpanda redpanda-console jaeger

infra-down:
	docker compose down

proto:
	protoc \
		--go_out=gen/proto --go_opt=paths=source_relative \
		--go-grpc_out=gen/proto --go-grpc_opt=paths=source_relative \
		-I proto \
		proto/metadata/v1/metadata.proto

migrate-up:
	migrate -path migrations -database "$(DATABASE_URL)" up

migrate-down:
	migrate -path migrations -database "$(DATABASE_URL)" down 1

run-metadata:
	go run ./cmd/metadata-service

build-metadata:
	go build -o bin/metadata-service ./cmd/metadata-service

test:
	go test -v ./...
