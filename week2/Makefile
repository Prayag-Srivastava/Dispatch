# "-include" (not "include") so targets like `make test` still work before
# you have copied .env.example to .env.
-include .env
export

.PHONY: db-up migrate migrate-down run-api run-worker keygen test

db-up:
	docker compose up -d postgres
migrate:
	migrate -path migrations -database "$(DATABASE_URL)" up
migrate-down:
	migrate -path migrations -database "$(DATABASE_URL)" down 1
run-api:
	go run ./cmd/api
run-worker:
	go run ./cmd/worker
keygen:
	go run ./cmd/keygen -name local
test:
	go test -race ./...
