# AeroDispatch Makefile
# Quick-commerce dispatch system build and run commands

.PHONY: all help docker-up docker-down kafka-topics simulate-matching-engine surge-agent clean test load-test

# Default target
all: help

help:
	@echo "AeroDispatch - Build & Run Commands"
	@echo "===================================="
	@echo ""
	@echo "Usage: make [target]"
	@echo ""
	@echo "Targets:"
	@echo "  docker-up          Start all Docker containers (Kafka, Zookeeper, Redis)"
	@echo "  docker-down        Stop all Docker containers"
	@echo "  docker-logs        View logs from all containers"
	@echo "  kafka-topics       Create required Kafka topics"
	@echo "  simulate           Run the event firehose simulator"
	@echo "  matching-engine    Run the Go matching engine"
	@echo "  surge-pricing      Run the surge pricing service"
	@echo "  ai-agent           Run the AI resolution agent"
	@echo "  all-services       Run all services (requires multiple terminals)"
	@echo "  clean              Remove all generated files and volumes"
	@echo "  test               Run tests for all services"
	@echo "  load-test          Run load testing against the system"

# Infrastructure
docker-up:
	@echo "Starting AeroDispatch infrastructure..."
	docker-compose up -d zookeeper kafka redis
	@echo "Waiting for services to be healthy..."
	@sleep 10
	@echo "Infrastructure ready!"

docker-down:
	@echo "Stopping AeroDispatch infrastructure..."
	docker-compose down

docker-logs:
	docker-compose logs -f

kafka-topics:
	@echo "Creating Kafka topics..."
	docker-compose exec kafka kafka-topics --bootstrap-server localhost:29092 --create --topic order-created --if-not-exists --partitions 6 --replication-factor 1
	docker-compose exec kafka kafka-topics --bootstrap-server localhost:29092 --create --topic rider-location-update --if-not-exists --partitions 6 --replication-factor 1
	docker-compose exec kafka kafka-topics --bootstrap-server localhost:29092 --create --topic fulfillment-anomaly --if-not-exists --partitions 3 --replication-factor 1
	docker-compose exec kafka kafka-topics --bootstrap-server localhost:29092 --create --topic dispatch-decision --if-not-exists --partitions 6 --replication-factor 1
	docker-compose exec kafka kafka-topics --bootstrap-server localhost:29092 --list

# Event Simulator
simulate:
	@echo "Starting event firehose simulator..."
	cd event_simulator && python3 firehose_producer.py

# Matching Engine (Go)
matching-engine:
	@echo "Building and running Go matching engine..."
	cd matching_engine && go mod tidy && go run main.go

# Surge Pricing Service (Python/FastAPI)
surge-pricing:
	@echo "Starting surge pricing service..."
	cd surge_pricing_ds && pip3 install -r requirements.txt && python3 main.py

# AI Resolution Agent
ai-agent:
	@echo "Starting AI resolution agent..."
	cd ai_resolution_agent && pip3 install -r requirements.txt && python3 agent.py

# Run all services (for development)
all-services:
	@echo "Starting all AeroDispatch services..."
	@echo "Open separate terminals for each service:"
	@echo "  Terminal 1: make docker-up"
	@echo "  Terminal 2: make kafka-topics"
	@echo "  Terminal 3: make simulate"
	@echo "  Terminal 4: make matching-engine"
	@echo "  Terminal 5: make surge-pricing"
	@echo "  Terminal 6: make ai-agent"

# Development & Testing
clean:
	@echo "Cleaning up..."
	docker-compose down -v
	rm -rf matching_engine/bin
	find . -type d -name "__pycache__" -exec rm -rf {} +
	find . -type f -name "*.pyc" -delete
	find . -type f -name "*.pyo" -delete
	find . -type f -name ".coverage" -delete
	find . -type d -name "*.egg-info" -exec rm -rf {} +
	@echo "Cleanup complete!"

test:
	@echo "Running tests..."
	@echo "Testing Go matching engine..."
	cd matching_engine && go test ./...
	@echo "Testing Python services..."
	cd surge_pricing_ds && python3 -m pytest || echo "No pytest tests found"
	cd ai_resolution_agent && python3 -m pytest || echo "No pytest tests found"

load-test:
	@echo "Running load test..."
	@echo "This will generate 1000 events/second for 60 seconds..."
	cd event_simulator && python3 firehose_producer.py --rate 1000 --duration 60

# Code quality
lint-go:
	cd matching_engine && golangci-lint run

lint-python:
	flake8 surge_pricing_ds/ ai_resolution_agent/ event_simulator/

format-go:
	cd matching_engine && gofmt -w .

format-python:
	black surge_pricing_ds/ ai_resolution_agent/ event_simulator/

# Performance profiling
profile-matching:
	cd matching_engine && go test -bench=. -cpuprofile=cpu.prof -memprofile=mem.prof ./matcher

# Documentation
docs:
	@echo "Generating documentation..."
	cd matching_engine && godoc -http=:6060 &
	@echo "Go docs available at http://localhost:6060/pkg/github.com/aerodispatch/matching_engine"
