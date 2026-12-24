"""Replays every selector generated for a real, parsed dbt project through the installed `dbt ls`.

The in-process dbt suite (`test_selector_against_dbt.py`) always runs against the dbt 1.x in the test
environment. This module checks the same property against *any* dbt executable — in particular dbt v2, whose
`file:` selector matches a different file than dbt 1.x for generic tests — using a project such as
`dbt-labs/jaffle-shop` that the caller has prepared. It is skipped unless that project is configured:

    git clone https://github.com/dbt-labs/jaffle-shop && cd jaffle-shop && dbt deps && dbt parse
    export DBT_FACTORY_PROJECT_DIR=/path/to/jaffle-shop     # the parsed project (needs target/manifest.json)
    export DBT_FACTORY_PROFILES_DIR=/path/to/profiles       # a profiles.yml the project can parse with
    export DBT_FACTORY_DBT=/path/to/dbt                     # optional, defaults to `dbt` on PATH
    pytest tests/integration/test_jaffle_shop_selectors.py

Every task selector must resolve to exactly one node.
"""

import json
import os
import shlex
import subprocess
from pathlib import Path

import pytest

from tests.conftest import create_dbt_factory

PROJECT_DIR = os.environ.get("DBT_FACTORY_PROJECT_DIR")
PROFILES_DIR = os.environ.get("DBT_FACTORY_PROFILES_DIR")
DBT = os.environ.get("DBT_FACTORY_DBT", "dbt")

pytestmark = pytest.mark.skipif(
    not (PROJECT_DIR and PROFILES_DIR),
    reason="set DBT_FACTORY_PROJECT_DIR and DBT_FACTORY_PROFILES_DIR to a parsed dbt project to run",
)


def _nodes_selected(command: str) -> list[str]:
    """Runs `dbt ls` with the selector of a generated `dbt run|test` command and returns the nodes it prints."""
    args = shlex.split(command)[2:]
    extra = [] if "--indirect-selection" in args else ["--indirect-selection", "empty"]
    result = subprocess.run(
        [DBT, "ls", *args, *extra, "--output", "name", "--quiet"]
        + ["--project-dir", str(PROJECT_DIR), "--profiles-dir", str(PROFILES_DIR)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    return [line for line in result.stdout.splitlines() if line.strip()]


@pytest.mark.parametrize("bundle_tests", [False, True], ids=["per-test", "bundled"])
def test_every_generated_selector_selects_exactly_one_node(bundle_tests: bool) -> None:
    manifest = json.loads((Path(str(PROJECT_DIR)) / "target" / "manifest.json").read_text(encoding="utf-8"))

    commands: list[tuple[str, str]] = []
    for task in create_dbt_factory(bundle_tests=bundle_tests).create_tasks(manifest):
        for command in task["dbt_task"]["commands"]:
            if command.startswith(("dbt run", "dbt test")):
                commands.append((task["task_key"], command))
    selected = {key: _nodes_selected(command) for key, command in commands}
    # A bundled test task selects one parent's tests, so it may legitimately select several.
    wrong = {
        key: nodes
        for key, nodes in selected.items()
        if len(nodes) != 1 and not (bundle_tests and key.endswith("_test") and nodes)
    }

    assert not wrong, f"selectors that do not select exactly one node: {wrong}"
