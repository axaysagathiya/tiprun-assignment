.PHONY: up down topics build run-all stop-all clean

up:
	docker-compose up -d

down:
	docker-compose down -v

topics:
	docker-compose exec -T redpanda rpk topic create trades --partitions 1 --replicas 1
	docker-compose exec -T redpanda rpk topic create settlement_batches --partitions 1 --replicas 1
	docker-compose exec -T redpanda rpk topic create dead_letter --partitions 1 --replicas 1

build:
	mkdir -p bin
	go build -o bin/feedadapter ./cmd/feedadapter
	go build -o bin/ingestor ./cmd/ingestor
	go build -o bin/chainsubmitter ./cmd/chainsubmitter

run-all: build
	mkdir -p logs
	./bin/feedadapter > logs/feedadapter.log 2>&1 &
	./bin/ingestor > logs/ingestor.log 2>&1 &
	./bin/chainsubmitter > logs/chainsubmitter.log 2>&1 &
	@sleep 0.5
	@echo "Services started in background. Logs: logs/, PIDs: logs/*.pid"

stop-all:
	@kill $$(cat logs/feedadapter.pid 2>/dev/null) 2>/dev/null || true
	@kill $$(cat logs/ingestor.pid 2>/dev/null) 2>/dev/null || true
	@kill $$(cat logs/chainsubmitter.pid 2>/dev/null) 2>/dev/null || true
	@rm -f logs/*.pid
	@echo "Services stopped."

clean: stop-all
	rm -rf bin logs
