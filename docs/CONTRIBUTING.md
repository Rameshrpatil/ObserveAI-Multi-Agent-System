# Contributing to ObserveAI

## Development Setup

1. Clone the repository
2. Create a virtual environment: `uv venv`
3. Install dev dependencies: `uv pip install -e ".[dev]"`
4. Run tests: `make test`
5. Run linter: `make lint`

## Code Style

- We use `ruff` for linting
- We use `mypy` for type checking
- All functions must have type hints
- All modules must use `logging` (not `print`)
- Follow the existing pattern: `logger = logging.getLogger(__name__)`

## Adding a New Agent

1. Create a new file in `src/observeai/agents/`
2. Inherit from `BaseAgent`
3. Implement `setup_subscriptions()` to subscribe to event bus topics
4. Implement your processing logic
5. Add audit trail logging via `self.audit.log_action(...)`
6. Add unit tests in `tests/unit/`
7. Wire into the test pipeline in `tests/integration/`

## Adding a New Adapter

1. Create a new file in `src/observeai/adapters/`
2. Follow the async `start()`/`stop()` lifecycle pattern
3. Publish events to the Event Bus using established topics
4. Add integration tests

## Pull Request Guidelines

- All PRs must pass CI (lint + tests on Python 3.10, 3.11, 3.12)
- Include unit tests for new functionality
- Update `docs/ARCHITECTURE.md` for architectural changes
- Update `README.md` for user-facing changes
