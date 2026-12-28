PYTHON ?= python3
VENV ?= .venv
BIN := $(VENV)/bin
PIP := $(BIN)/pip
PY := $(BIN)/python
PYTEST := $(BIN)/pytest
SQLMESH := $(BIN)/sqlmesh

export JAVA_HOME ?= /usr/lib/jvm/java-17-openjdk-amd64
export PATH := $(JAVA_HOME)/bin:$(PATH)
export PYSPARK_PYTHON := $(PY)
export PYSPARK_DRIVER_PYTHON := $(PY)

.PHONY: install run test warehouse audit clean pipeline

install:
	$(PYTHON) -m venv $(VENV)
	$(PIP) install --upgrade pip setuptools wheel
	$(PIP) install -e ".[dev]"

run: pipeline warehouse

pipeline:
	$(PY) -m lakehouse.pipeline

test:
	$(PYTEST) -v

warehouse:
	mkdir -p data/warehouse
	$(SQLMESH) --paths warehouse test
	$(SQLMESH) --paths warehouse plan --auto-apply --no-prompts
	$(SQLMESH) --paths warehouse run
	$(SQLMESH) --paths warehouse audit

audit:
	$(SQLMESH) --paths warehouse audit

clean:
	rm -rf data .pytest_cache .coverage htmlcov
	rm -rf warehouse/.cache warehouse/logs warehouse/.sqlmesh
	rm -rf src/*.egg-info *.egg-info
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	find . -type f -name "*.duckdb*" -delete
