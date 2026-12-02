.PHONY: swagger build test test-race test-integration up down logs clean

swagger:
	go run github.com/swaggo/swag/cmd/swag@v1.16.4 init -g cmd/api/main.go -o docs --parseInternal

build:
	go build -o bin/api ./cmd/api
	go build -o bin/worker ./cmd/worker
	go build -o bin/migrate ./cmd/migrate

test:
	go test -v ./...

test-race:
	go test -race -v ./...

test-integration:
	go test -race -tags=integration -v -count=1 ./...

up:
	docker compose up -d --build

down:
	docker compose down -v

logs:
	docker compose logs -f api worker legacy-erp

clean:
	rm -rf bin/ coverage.out
