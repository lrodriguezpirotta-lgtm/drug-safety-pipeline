.PHONY: install test lint check fix init up down

install:
	uv sync

test:
	uv run pytest

lint:
	uv run ruff check .

init:
	docker compose up airflow-init

up:
	docker compose up -d

down:
	docker compose down

check: lint test

fix:
	uv run ruff check . --fix