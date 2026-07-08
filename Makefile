.PHONY: help install dev test test-unit test-integration lint run clean docker-build docker-up docker-down

help: ## Show this help message
	@echo Usage: make [target]
	@echo.
	@echo Targets:
	@echo   install          Install production dependencies
	@echo   dev              Install development dependencies
	@echo   test             Run all tests
	@echo   test-unit        Run unit tests only
	@echo   test-integration Run integration tests only
	@echo   lint             Run linter (ruff)
	@echo   run              Start ObserveAI daemon
	@echo   clean            Remove build artifacts
	@echo   docker-build     Build Docker image
	@echo   docker-up        Start with Docker Compose
	@echo   docker-down      Stop Docker Compose

install: ## Install production dependencies
	uv pip install -r requirements.txt

dev: ## Install development dependencies
	uv pip install -e ".[dev]"

test: ## Run all tests
	python -m pytest tests/ -v --tb=short

test-unit: ## Run unit tests only
	python -m pytest tests/unit/ -v --tb=short

test-integration: ## Run integration tests only
	python -m pytest tests/integration/ -v --tb=short

lint: ## Run linter
	ruff check src/ tests/

run: ## Start ObserveAI daemon
	python -m observeai.cli.main --start

clean: ## Remove build artifacts
	@if exist build rmdir /s /q build
	@if exist dist rmdir /s /q dist
	@if exist *.egg-info rmdir /s /q *.egg-info
	@if exist .pytest_cache rmdir /s /q .pytest_cache
	@if exist audit_logs rmdir /s /q audit_logs
	@for /r %%d in (__pycache__) do @if exist "%%d" rmdir /s /q "%%d"

docker-build: ## Build Docker image
	docker build -f deploy/docker/Dockerfile -t observeai:latest .

docker-up: ## Start with Docker Compose
	docker-compose -f deploy/docker/docker-compose.yml up --build -d

docker-down: ## Stop Docker Compose
	docker-compose -f deploy/docker/docker-compose.yml down
