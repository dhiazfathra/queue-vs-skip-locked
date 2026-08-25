.PHONY: build up down bench test lint clean

build:
	go build -o bin/producer ./cmd/producer
	go build -o bin/worker-skiplocked ./cmd/worker-skiplocked
	go build -o bin/worker-rabbitmq ./cmd/worker-rabbitmq
	go build -o bin/reconcile ./cmd/reconcile
	cd bullmq-worker && npm install --silent

up:
	docker compose up -d --wait

down:
	docker compose down -v

bench: build up
	./scripts/run.sh
	docker compose down -v

test:
	go test ./...

lint:
	golangci-lint run

clean:
	docker compose down -v
	rm -rf bin
