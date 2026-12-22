# Run from the committed uv.lock without re-resolving. UV_FROZEN skips resolution entirely, which is
# required because the committed lock names the public PyPI hosts while the index actually used may be
# an internal proxy. Change the lock only with `make lock-dependencies` / `make lock-upgrade-dbt`.
export UV_FROZEN := 1

UV_RUN := uv run

# Rewrite the lock to the public hosts so it is identical whether it was produced behind a private proxy
# or on public PyPI. A proxy mirrors PyPI with identical paths, so the sha256-pinned entries stay
# verifiable everywhere. The registry index and every per-package "/packages/..." download URL are
# rewritten, and "size" is dropped because a private proxy never reports it.
NORMALIZE_LOCK = perl -pi -e 's|registry = "https://[^"]*"|registry = "https://pypi.org/simple"|g; s|url = "https://[^/"]+/packages/|url = "https://files.pythonhosted.org/packages/|g; s|, size = \d+||g' uv.lock

all: clean dev lint fmt test integration coverage

clean:
	rm -fr .venv clean htmlcov .mypy_cache .pytest_cache .ruff_cache .coverage coverage.xml dist
	rm -fr **/*.pyc

dev:
	uv sync

# Re-resolve uv.lock from pyproject.toml, only considering releases at least 7 days old.
lock-dependencies: export UV_FROZEN := 0
lock-dependencies:
	uv lock --exclude-newer "7 days"
	$(NORMALIZE_LOCK)

# Move only dbt to the newest release pyproject.toml allows. No age cut-off: the nightly run exists to
# see a new dbt release as soon as it is out.
lock-upgrade-dbt: export UV_FROZEN := 0
lock-upgrade-dbt:
	uv lock --upgrade-package dbt-core --upgrade-package dbt-databricks
	$(NORMALIZE_LOCK)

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
