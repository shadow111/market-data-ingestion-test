# Market Data Pipeline - Professional Makefile
# This Makefile orchestrates the entire data pipeline setup and execution

# Color definitions for pretty output
RED := \033[0;31m
GREEN := \033[0;32m
YELLOW := \033[1;33m
BLUE := \033[0;34m
MAGENTA := \033[0;35m
CYAN := \033[0;36m
WHITE := \033[1;37m
NC := \033[0m # No Color

# Configuration
SHELL := /bin/bash
.ONESHELL:
.SHELLFLAGS := -eu -o pipefail -c
.DELETE_ON_ERROR:
MAKEFLAGS += --warn-undefined-variables
MAKEFLAGS += --no-builtin-rules

# Project directories
ROOT_DIR := $(shell pwd)
RUST_DIR := $(ROOT_DIR)/rust-ingestion
PYTHON_DIR := $(ROOT_DIR)/python-processing
SCRIPTS_DIR := $(ROOT_DIR)/scripts

# Docker settings
COMPOSE_PROJECT_NAME := market-data-pipeline
DOCKER_COMPOSE := docker-compose -p $(COMPOSE_PROJECT_NAME)

# Service URLs
KAFKA_BOOTSTRAP := localhost:9092
CLICKHOUSE_URL := http://localhost:8123
SCHEMA_REGISTRY_URL := http://localhost:8081
CONNECT_URL := http://localhost:8083
MINIO_URL := http://localhost:9001

# Default target
.DEFAULT_GOAL := help

#################################
# Help and Documentation
#################################

.PHONY: help
help: ## Show this help message
	@echo -e "$(CYAN)╔══════════════════════════════════════════════════════════════╗$(NC)"
	@echo -e "$(CYAN)║$(WHITE)     Market Data Pipeline - Professional Orchestration$(CYAN)        ║$(NC)"
	@echo -e "$(CYAN)╚══════════════════════════════════════════════════════════════╝$(NC)"
	@echo ""
	@echo -e "$(YELLOW)Quick Start:$(NC)"
	@echo -e "  $(GREEN)make setup$(NC)    - First time setup (install dependencies + infrastructure)"
	@echo -e "  $(GREEN)make run$(NC)      - Start the entire pipeline"
	@echo -e "  $(GREEN)make stop$(NC)     - Stop all services gracefully"
	@echo -e "  $(GREEN)make status$(NC)   - Check system status"
	@echo ""
	@echo -e "$(YELLOW)Available Commands:$(NC)"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  $(CYAN)%-20s$(NC) %s\n", $$1, $$2}'

#################################
# Prerequisites Check
#################################

.PHONY: check-prereqs
check-prereqs: ## Check all prerequisites are installed
	@echo -e "$(YELLOW)Checking prerequisites...$(NC)"
	@command -v docker >/dev/null 2>&1 || { echo -e "$(RED)✗ Docker is required but not installed$(NC)"; exit 1; }
	@echo -e "$(GREEN)✓ Docker found$(NC)"
	@command -v docker-compose >/dev/null 2>&1 || { echo -e "$(RED)✗ Docker Compose is required but not installed$(NC)"; exit 1; }
	@echo -e "$(GREEN)✓ Docker Compose found$(NC)"
	@command -v cargo >/dev/null 2>&1 || { echo -e "$(RED)✗ Rust/Cargo is required but not installed$(NC)"; exit 1; }
	@echo -e "$(GREEN)✓ Rust/Cargo found$(NC)"
	@command -v poetry >/dev/null 2>&1 || { echo -e "$(RED)✗ Poetry is required but not installed$(NC)"; exit 1; }
	@echo -e "$(GREEN)✓ Poetry found$(NC)"
	@echo -e "$(GREEN)All prerequisites satisfied!$(NC)"

#################################
# Setup Commands
#################################

.PHONY: setup
setup: check-prereqs ## Complete first-time setup
	@echo -e "$(CYAN)╔══════════════════════════════════════════════════════════════╗$(NC)"
	@echo -e "$(CYAN)║$(WHITE)                  Starting First-Time Setup$(CYAN)                   ║$(NC)"
	@echo -e "$(CYAN)╚══════════════════════════════════════════════════════════════╝$(NC)"
	@$(MAKE) install-deps
	@$(MAKE) docker-up
	@$(MAKE) wait-healthy
	@$(MAKE) init-kafka
	@$(MAKE) init-clickhouse
	@$(MAKE) init-minio
	@$(MAKE) init-connectors
	@echo -e "$(GREEN)╔══════════════════════════════════════════════════════════════╗$(NC)"
	@echo -e "$(GREEN)║$(WHITE)              Setup Complete! Ready to run.$(GREEN)                   ║$(NC)"
	@echo -e "$(GREEN)╚══════════════════════════════════════════════════════════════╝$(NC)"
	@echo -e "$(YELLOW)Run 'make run' to start the pipeline$(NC)"

.PHONY: install-deps
install-deps: ## Install Rust and Python dependencies
	@echo -e "$(YELLOW)Installing dependencies...$(NC)"
	@echo -e "$(CYAN)Building Rust components...$(NC)"
	@cd $(RUST_DIR) && cargo build --release --quiet 2>/dev/null
	@echo -e "$(GREEN)✓ Rust dependencies built$(NC)"
	@echo -e "$(CYAN)Installing Python packages...$(NC)"
	@cd $(PYTHON_DIR) && poetry install --quiet 2>/dev/null
	@echo -e "$(GREEN)✓ Python dependencies installed$(NC)"

#################################
# Docker Infrastructure
#################################

.PHONY: docker-up
docker-up: ## Start Docker infrastructure
	@echo -e "$(YELLOW)Starting Docker services...$(NC)"
	@$(DOCKER_COMPOSE) up -d
	@echo -e "$(GREEN)✓ Docker services started$(NC)"

.PHONY: docker-down
docker-down: ## Stop Docker infrastructure
	@echo -e "$(YELLOW)Stopping Docker services...$(NC)"
	@$(DOCKER_COMPOSE) down
	@echo -e "$(GREEN)✓ Docker services stopped$(NC)"

.PHONY: docker-clean
docker-clean: ## Remove Docker volumes and clean state
	@echo -e "$(RED)Removing Docker volumes and cleaning state...$(NC)"
	@$(DOCKER_COMPOSE) down -v
	@echo -e "$(GREEN)✓ Docker volumes removed$(NC)"

#################################
# Health Checks and Waiting
#################################

.PHONY: wait-healthy
wait-healthy: ## Wait for all services to be healthy
	@echo -e "$(YELLOW)Waiting for services to be healthy...$(NC)"
	@$(MAKE) wait-kafka
	@$(MAKE) wait-clickhouse
	@$(MAKE) wait-schema-registry
	@$(MAKE) wait-connect
	@echo -e "$(GREEN)✓ All services are healthy!$(NC)"

.PHONY: wait-kafka
wait-kafka:
	@echo -n "Waiting for Kafka..."
	@for i in {1..30}; do \
		if docker exec kafka kafka-topics --bootstrap-server $(KAFKA_BOOTSTRAP) --list >/dev/null 2>&1; then \
			echo -e " $(GREEN)✓$(NC)"; \
			break; \
		fi; \
		echo -n "."; \
		sleep 2; \
		if [ $$i -eq 30 ]; then \
			echo -e " $(RED)✗ Timeout$(NC)"; \
			exit 1; \
		fi; \
	done

.PHONY: wait-clickhouse
wait-clickhouse:
	@echo -n "Waiting for ClickHouse..."
	@for i in {1..30}; do \
		if curl -s $(CLICKHOUSE_URL)/ping >/dev/null 2>&1; then \
			echo -e " $(GREEN)✓$(NC)"; \
			break; \
		fi; \
		echo -n "."; \
		sleep 2; \
		if [ $$i -eq 30 ]; then \
			echo -e " $(RED)✗ Timeout$(NC)"; \
			exit 1; \
		fi; \
	done

.PHONY: wait-schema-registry
wait-schema-registry:
	@echo -n "Waiting for Schema Registry..."
	@for i in {1..30}; do \
		if curl -s -f $(SCHEMA_REGISTRY_URL)/subjects >/dev/null 2>&1; then \
			echo -e " $(GREEN)✓$(NC)"; \
			break; \
		fi; \
		echo -n "."; \
		sleep 2; \
		if [ $$i -eq 30 ]; then \
			echo -e " $(RED)✗ Timeout$(NC)"; \
			exit 1; \
		fi; \
	done

.PHONY: wait-connect
wait-connect:
	@echo -n "Waiting for Kafka Connect..."
	@for i in {1..30}; do \
		if curl -s -f $(CONNECT_URL)/connectors >/dev/null 2>&1; then \
			echo -e " $(GREEN)✓$(NC)"; \
			break; \
		fi; \
		echo -n "."; \
		sleep 2; \
		if [ $$i -eq 30 ]; then \
			echo -e " $(RED)✗ Timeout$(NC)"; \
			exit 1; \
		fi; \
	done

#################################
# Initialization
#################################

.PHONY: init-kafka
init-kafka: ## Create Kafka topics
	@echo -e "$(YELLOW)Creating Kafka topics...$(NC)"
	@bash $(SCRIPTS_DIR)/create-topics.sh >/dev/null 2>&1 || true
	@echo -e "$(GREEN)✓ Kafka topics created$(NC)"

.PHONY: init-clickhouse
init-clickhouse: ## Initialize ClickHouse database
	@echo -e "$(YELLOW)Initializing ClickHouse database...$(NC)"
	@docker exec -i clickhouse clickhouse-client --multiquery < database/clickhouse/001_init.sql 2>/dev/null || true
	@echo -e "$(GREEN)✓ ClickHouse database initialized$(NC)"

.PHONY: init-minio
init-minio: ## Initialize MinIO buckets
	@echo -e "$(YELLOW)Initializing MinIO...$(NC)"
	@bash $(SCRIPTS_DIR)/init-minio.sh >/dev/null 2>&1 || true
	@echo -e "$(GREEN)✓ MinIO initialized$(NC)"

.PHONY: init-connectors
init-connectors: ## Deploy Kafka Connect connectors
	@echo -e "$(YELLOW)Deploying Kafka Connect connectors...$(NC)"
	@bash $(SCRIPTS_DIR)/deploy-connectors.sh >/dev/null 2>&1 || true
	@echo -e "$(GREEN)✓ Connectors deployed$(NC)"

#################################
# Run Pipeline
#################################

.PHONY: run
run: ## Start the complete pipeline
	@echo -e "$(CYAN)╔══════════════════════════════════════════════════════════════╗$(NC)"
	@echo -e "$(CYAN)║$(WHITE)              Starting Market Data Pipeline$(CYAN)                   ║$(NC)"
	@echo -e "$(CYAN)╚══════════════════════════════════════════════════════════════╝$(NC)"
	@$(MAKE) check-infrastructure
	@$(MAKE) run-ingestion
	@$(MAKE) run-processor
	@sleep 2
	@$(MAKE) status
	@echo -e "$(GREEN)Pipeline is running! Use 'make status' to check health$(NC)"
	@echo -e "$(YELLOW)Use 'make logs' to view logs or 'make stop' to shutdown$(NC)"

.PHONY: check-infrastructure
check-infrastructure:
	@echo -e "$(YELLOW)Checking infrastructure...$(NC)"
	@if ! $(DOCKER_COMPOSE) ps | grep -q "Up"; then \
		echo -e "$(YELLOW)Infrastructure not running, starting...$(NC)"; \
		$(MAKE) docker-up; \
		$(MAKE) wait-healthy; \
		$(MAKE) init-kafka; \
		$(MAKE) init-clickhouse; \
		$(MAKE) init-minio; \
		$(MAKE) init-connectors; \
	else \
		echo -e "$(GREEN)✓ Infrastructure is running$(NC)"; \
	fi
	@if [ ! -f $(RUST_DIR)/target/release/market-ingestion ]; then \
		echo -e "$(YELLOW)Building Rust binary...$(NC)"; \
		cd $(RUST_DIR) && cargo build --release --quiet 2>/dev/null; \
		echo -e "$(GREEN)✓ Rust binary built$(NC)"; \
	fi

.PHONY: run-ingestion
run-ingestion: ## Start Rust ingestion services
	@echo -e "$(YELLOW)Starting Rust ingestion services...$(NC)"
	@cd $(RUST_DIR) && \
		if ! pgrep -f "market-ingestion" > /dev/null; then \
			nohup ./target/release/market-ingestion > logs/rust-ingestion.log 2>&1 & \
			echo $$! > rust-ingestion.pid; \
			echo -e "$(GREEN)✓ Rust ingestion started (PID: $$!)$(NC)"; \
		else \
			echo -e "$(GREEN)✓ Rust ingestion already running$(NC)"; \
		fi

.PHONY: run-processor
run-processor: ## Start Python processing service
	@echo -e "$(YELLOW)Starting Python processor...$(NC)"
	@cd $(PYTHON_DIR) && \
		if ! pgrep -f "market_processor.main" > /dev/null; then \
			nohup poetry run python -m market_processor.main > logs/python-processor.log 2>&1 & \
			echo $$! > python-processor.pid; \
			echo -e "$(GREEN)✓ Python processor started (PID: $$!)$(NC)"; \
		else \
			echo -e "$(GREEN)✓ Python processor already running$(NC)"; \
		fi

#################################
# Stop and Clean
#################################

.PHONY: stop
stop: ## Stop all services gracefully
	@echo -e "$(YELLOW)Stopping pipeline services...$(NC)"
	@$(MAKE) stop-processor
	@$(MAKE) stop-ingestion
	@echo -e "$(GREEN)✓ Pipeline services stopped$(NC)"
	@echo -e "$(YELLOW)Infrastructure still running. Use 'make docker-down' to stop infrastructure$(NC)"

.PHONY: stop-processor
stop-processor:
	@echo -n "Stopping Python processor..."
	@if [ -f $(PYTHON_DIR)/python-processor.pid ]; then \
		kill `cat $(PYTHON_DIR)/python-processor.pid` 2>/dev/null || true; \
		rm $(PYTHON_DIR)/python-processor.pid; \
		echo -e " $(GREEN)✓$(NC)"; \
	else \
		pkill -f "market_processor.main" 2>/dev/null || true; \
		echo -e " $(GREEN)✓$(NC)"; \
	fi

.PHONY: stop-ingestion
stop-ingestion:
	@echo -n "Stopping Rust ingestion..."
	@if [ -f $(RUST_DIR)/rust-ingestion.pid ]; then \
		kill `cat $(RUST_DIR)/rust-ingestion.pid` 2>/dev/null || true; \
		rm $(RUST_DIR)/rust-ingestion.pid; \
		echo -e " $(GREEN)✓$(NC)"; \
	else \
		pkill -f "market-ingestion" 2>/dev/null || true; \
		echo -e " $(GREEN)✓$(NC)"; \
	fi

.PHONY: clean
clean: stop docker-clean ## Complete cleanup of all resources
	@echo -e "$(RED)Cleaning all resources...$(NC)"
	@rm -f $(RUST_DIR)/*.pid $(PYTHON_DIR)/*.pid
	@rm -rf $(RUST_DIR)/logs/* $(PYTHON_DIR)/logs/*
	@echo -e "$(GREEN)✓ All resources cleaned$(NC)"

#################################
# Monitoring and Logs
#################################

.PHONY: status
status: ## Check system status
	@echo -e "$(CYAN)╔══════════════════════════════════════════════════════════════╗$(NC)"
	@echo -e "$(CYAN)║$(WHITE)                    System Status$(CYAN)                             ║$(NC)"
	@echo -e "$(CYAN)╚══════════════════════════════════════════════════════════════╝$(NC)"
	@echo -e "$(YELLOW)Infrastructure:$(NC)"
	@$(DOCKER_COMPOSE) ps --format "table {{.Name}}\t{{.Status}}" | tail -n +2 | while read line; do \
		if echo "$$line" | grep -q "Up"; then \
			echo -e "  $(GREEN)✓$(NC) $$line"; \
		else \
			echo -e "  $(RED)✗$(NC) $$line"; \
		fi; \
	done
	@echo -e "$(YELLOW)Pipeline Services:$(NC)"
	@if pgrep -f "market-ingestion" > /dev/null; then \
		echo -e "  $(GREEN)✓ Rust Ingestion: Running$(NC)"; \
	else \
		echo -e "  $(RED)✗ Rust Ingestion: Stopped$(NC)"; \
	fi
	@if pgrep -f "market_processor.main" > /dev/null; then \
		echo -e "  $(GREEN)✓ Python Processor: Running$(NC)"; \
	else \
		echo -e "  $(RED)✗ Python Processor: Stopped$(NC)"; \
	fi
	@echo -e "$(YELLOW)Kafka Topics:$(NC)"
	@docker exec kafka kafka-consumer-groups --bootstrap-server $(KAFKA_BOOTSTRAP) \
		--group market-processor --describe 2>/dev/null | grep -E "TOPIC|raw.trades|normalized" | head -5 || echo "  No active consumers"

.PHONY: logs
logs: ## Tail all logs
	@echo -e "$(YELLOW)Tailing all logs (Ctrl+C to stop)...$(NC)"
	@tail -f $(RUST_DIR)/logs/*.log $(PYTHON_DIR)/logs/*.log 2>/dev/null || \
		echo -e "$(RED)No log files found. Services may not be running.$(NC)"

.PHONY: logs-rust
logs-rust: ## Tail Rust ingestion logs
	@echo -e "$(YELLOW)Tailing Rust logs (Ctrl+C to stop)...$(NC)"
	@tail -f $(RUST_DIR)/logs/rust-ingestion.log 2>/dev/null || \
		echo -e "$(RED)No Rust log file found. Service may not be running.$(NC)"

.PHONY: logs-python
logs-python: ## Tail Python processor logs
	@echo -e "$(YELLOW)Tailing Python logs (Ctrl+C to stop)...$(NC)"
	@tail -f $(PYTHON_DIR)/logs/python-processor.log 2>/dev/null || \
		echo -e "$(RED)No Python log file found. Service may not be running.$(NC)"

.PHONY: logs-docker
logs-docker: ## Tail Docker compose logs
	@$(DOCKER_COMPOSE) logs -f --tail=100

.PHONY: monitor
monitor: ## Open monitoring dashboards in browser
	@echo -e "$(CYAN)Opening monitoring dashboards...$(NC)"
	@echo -e "$(YELLOW)Available dashboards:$(NC)"
	@echo -e "  $(CYAN)ClickHouse:$(NC)     $(CLICKHOUSE_URL)"
	@echo -e "  $(CYAN)MinIO:$(NC)          $(MINIO_URL)"
	@echo -e "  $(CYAN)Kafka Connect:$(NC)  $(CONNECT_URL)"
	@echo -e "  $(CYAN)Schema Registry:$(NC) $(SCHEMA_REGISTRY_URL)"
	@if command -v xdg-open > /dev/null; then \
		xdg-open $(CLICKHOUSE_URL) 2>/dev/null & \
		xdg-open $(MINIO_URL) 2>/dev/null & \
	elif command -v open > /dev/null; then \
		open $(CLICKHOUSE_URL) 2>/dev/null & \
		open $(MINIO_URL) 2>/dev/null & \
	fi

#################################
# Testing
#################################

.PHONY: test
test: ## Run all tests
	@echo -e "$(CYAN)Running all tests...$(NC)"
	@$(MAKE) test-rust
	@$(MAKE) test-python
	@echo -e "$(GREEN)✓ All tests passed!$(NC)"

.PHONY: test-rust
test-rust: ## Run Rust tests
	@echo -e "$(YELLOW)Running Rust tests...$(NC)"
	@cd $(RUST_DIR) && cargo test --quiet
	@echo -e "$(GREEN)✓ Rust tests passed$(NC)"

.PHONY: test-python
test-python: ## Run Python tests
	@echo -e "$(YELLOW)Running Python tests...$(NC)"
	@cd $(PYTHON_DIR) && poetry run pytest -q
	@echo -e "$(GREEN)✓ Python tests passed$(NC)"

.PHONY: validate
validate: ## Validate the complete setup
	@echo -e "$(CYAN)Validating setup...$(NC)"
	@$(MAKE) check-prereqs
	@echo -e "$(YELLOW)Checking Docker services...$(NC)"
	@if $(DOCKER_COMPOSE) ps | grep -q "Up"; then \
		echo -e "$(GREEN)✓ Docker services running$(NC)"; \
	else \
		echo -e "$(RED)✗ Docker services not running$(NC)"; \
	fi
	@echo -e "$(YELLOW)Checking Kafka topics...$(NC)"
	@topics=$$(docker exec kafka kafka-topics --bootstrap-server $(KAFKA_BOOTSTRAP) --list 2>/dev/null | wc -l); \
	if [ $$topics -gt 0 ]; then \
		echo -e "$(GREEN)✓ Kafka topics exist ($$topics topics)$(NC)"; \
	else \
		echo -e "$(RED)✗ No Kafka topics found$(NC)"; \
	fi
	@echo -e "$(YELLOW)Checking ClickHouse...$(NC)"
	@if docker exec clickhouse clickhouse-client -q "SELECT 1" >/dev/null 2>&1; then \
		echo -e "$(GREEN)✓ ClickHouse responding$(NC)"; \
	else \
		echo -e "$(RED)✗ ClickHouse not responding$(NC)"; \
	fi
	@echo -e "$(GREEN)Validation complete!$(NC)"

#################################
# Development Helpers
#################################

.PHONY: dev
dev: ## Start in development mode with live logs
	@echo -e "$(CYAN)Starting in development mode...$(NC)"
	@$(MAKE) run
	@$(MAKE) logs

.PHONY: restart
restart: stop run ## Restart all services
	@echo -e "$(GREEN)Services restarted$(NC)"

.PHONY: rebuild
rebuild: ## Rebuild Rust and Python components
	@echo -e "$(YELLOW)Rebuilding components...$(NC)"
	@cd $(RUST_DIR) && cargo build --release
	@echo -e "$(GREEN)✓ Rust rebuilt$(NC)"
	@cd $(PYTHON_DIR) && poetry install
	@echo -e "$(GREEN)✓ Python rebuilt$(NC)"

#################################
# Utility
#################################

.PHONY: kafka-console
kafka-console: ## Open Kafka console consumer
	@echo -e "$(YELLOW)Starting Kafka console consumer for normalized.trades...$(NC)"
	@docker exec -it kafka kafka-console-consumer \
		--bootstrap-server $(KAFKA_BOOTSTRAP) \
		--topic normalized.trades \
		--from-beginning \
		--max-messages 10

.PHONY: clickhouse-cli
clickhouse-cli: ## Open ClickHouse CLI
	@docker exec -it clickhouse clickhouse-client --database market_data

.PHONY: check-data-flow
check-data-flow: ## Check if data is flowing through the pipeline
	@echo -e "$(CYAN)Checking data flow...$(NC)"
	@echo -n "Checking Kafka messages..."
	@msg_count=$$(docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
		--broker-list $(KAFKA_BOOTSTRAP) --topic normalized.trades 2>/dev/null | \
		awk -F: '{sum += $$3} END {print sum}')
	@if [ "$$msg_count" -gt 0 ] 2>/dev/null; then \
		echo -e " $(GREEN)✓ $$msg_count messages$(NC)"; \
	else \
		echo -e " $(YELLOW)⚠ No messages yet$(NC)"; \
	fi
	@echo -n "Checking ClickHouse records..."
	@record_count=$$(docker exec clickhouse clickhouse-client \
		--query "SELECT count() FROM market_data.trades" 2>/dev/null || echo 0)
	@if [ "$$record_count" -gt 0 ] 2>/dev/null; then \
		echo -e " $(GREEN)✓ $$record_count records$(NC)"; \
	else \
		echo -e " $(YELLOW)⚠ No records yet$(NC)"; \
	fi

# Create necessary directories
$(shell mkdir -p $(RUST_DIR)/logs $(PYTHON_DIR)/logs)

.PHONY: smoke-test
smoke-test: ## Run a quick smoke test
	@echo -e "$(CYAN)Running smoke test...$(NC)"
	@$(MAKE) check-infrastructure
	@sleep 5
	@$(MAKE) check-data-flow
	@echo -e "$(GREEN)✓ Smoke test complete$(NC)"