# `--locked` fails when uv.lock is out of date with pyproject.toml instead of silently re-resolving,
# so CI and local runs always use the committed lock. Change it with `make lock-dependencies`.
UV_RUN := uv run --locked

all: clean dev lint fmt test integration coverage

clean:
	rm -fr .venv clean htmlcov .mypy_cache .pytest_cache .ruff_cache .coverage coverage.xml dist
	rm -fr **/*.pyc

dev:
	uv sync --locked

lock-dependencies:  # re-resolve uv.lock from pyproject.toml, keeping existing pins where possible
	uv lock

lock-upgrade-dbt:  # move only dbt to the newest release allowed by pyproject.toml
	uv lock --upgrade-package dbt-core --upgrade-package dbt-databricks

lint:
	$(UV_RUN) ruff format --check .
	$(UV_RUN) ruff check .
	$(UV_RUN) mypy .
	$(UV_RUN) pylint --output-format=colorized -j 0 src tests

fmt:
	$(UV_RUN) ruff format .
	$(UV_RUN) ruff check . --fix
	$(UV_RUN) mypy .
	$(UV_RUN) pylint --output-format=colorized -j 0 src tests

test:
	$(UV_RUN) pytest -n 10 src --timeout 30 --ignore=tests/integration tests --durations 20

integration:
	$(UV_RUN) pytest -n 10 --timeout 300 tests/integration --durations 20

coverage:
	$(UV_RUN) pytest -n 10 --cov src tests/ --timeout 300 --cov-report=html --durations 20
	open htmlcov/index.html

build:
	uv build
