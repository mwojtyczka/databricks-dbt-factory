"""Prove `--select-file` against a real dbt: the factory must emit exactly the tasks `dbt ls` selected.

Selection is dbt's, so these tests never state what a selector should match. They write a dbt project,
have dbt parse it, ask `dbt ls` for the ids a selector resolves to, hand those ids to the factory, and
compare the emitted tasks with what dbt itself selected — in per-test and bundled mode, since
`--indirect-selection` changes which tests dbt lists.

dbt is a declared test dependency, so these tests never skip.
"""

# Module-scoped pytest fixtures are consumed by parameter name, which pylint reads as shadowing.
# pylint: disable=redefined-outer-name

import json
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

from databricks_dbt_factory.main import main
from databricks_dbt_factory.selection import parse_selected_ids, validate_selected_ids
from databricks_dbt_factory.utils import build_task_key_maps
from tests.conftest import create_dbt_factory
from tests.integration.dbt_helpers import PROFILES
from tests.integration.dbt_helpers import invoke_dbt as _dbt

SCHEMA_YML = """\
version: 2
sources:
  - name: raw
    tables:
      - name: t
        columns:
          - name: id
            tests: [not_null]
models:
  - name: a
    columns:
      - name: id
        tests: [not_null]
  - name: b
    columns:
      - name: id
        tests: [not_null, unique]
  - name: c
    config:
      tags: [daily]
    columns:
      - name: id
        tests:
          - relationships:
              to: ref('a')
              field: id
unit_tests:
  - name: ut_a
    model: a
    given: []
    expect:
      rows: [{id: 1}]
"""

FUNCTIONS_YML = """\
functions:
  - name: plus_b
    arguments:
      - name: x
        data_type: int
    returns:
      data_type: int
"""

# a -> b -> c, plus a model on a source, a singular test over b, and b -> plus_b (a UDF) -> d.
MODELS = {
    "a.sql": "select 1 as id\n",
    "b.sql": "select * from {{ ref('a') }}\n",
    "c.sql": "select * from {{ ref('b') }}\n",
    "d.sql": "select {{ function('plus_b') }}(1) as v\n",
    "staging/s.sql": "select * from {{ source('raw', 't') }}\n",
}


@pytest.fixture(scope="module")
def project(tmp_path_factory) -> Path:
    root = tmp_path_factory.mktemp("select_file_project")
    (root / "dbt_project.yml").write_text(
        'name: probe\nprofile: probe\nversion: "1.0"\nconfig-version: 2\nmodel-paths: ["models"]\n'
        'test-paths: ["tests"]\n',
        encoding="utf-8",
    )
    (root / "profiles.yml").write_text(PROFILES, encoding="utf-8")
    for relative_path, sql in MODELS.items():
        target = root / "models" / relative_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(sql, encoding="utf-8")
    (root / "models" / "schema.yml").write_text(SCHEMA_YML, encoding="utf-8")
    (root / "functions").mkdir()
    (root / "functions" / "plus_b.sql").write_text("x + (select count(*) from {{ ref('b') }})\n", encoding="utf-8")
    (root / "functions" / "schema.yml").write_text(FUNCTIONS_YML, encoding="utf-8")
    (root / "tests").mkdir()
    (root / "tests" / "singular_b.sql").write_text("select * from {{ ref('b') }} where 1 = 0\n", encoding="utf-8")
    result = _dbt(root, "parse", "--quiet")
    assert result.success, f"dbt could not parse the generated project: {result.exception}"
    return root


@pytest.fixture(scope="module")
def manifest(project: Path) -> dict:
    return json.loads((project / "target" / "manifest.json").read_text(encoding="utf-8"))


def _dbt_ls_output(
    project: Path, *selectors: str, indirect_selection: str | None = None, exclude: str | None = None
) -> str:
    """The text `dbt ls --output json --output-keys unique_id --quiet` prints, as a pipeline would save it."""
    args = ["ls", "--quiet", "--output", "json", "--output-keys", "unique_id"]
    for selector in selectors:
        args += ["--select", selector]
    if exclude:
        args += ["--exclude", exclude]
    if indirect_selection:
        args += ["--indirect-selection", indirect_selection]
    result = _dbt(project, *args)
    assert result.success, f"dbt ls failed for {selectors!r}: {result.exception}"
    assert isinstance(result.result, list)
    return "\n".join(result.result) + "\n"


def _expected_keys(selected: frozenset[str], manifest: dict) -> set[str]:
    """Task keys for the selected resources the factory builds, derived the way the factory derives them."""
    built = {
        unique_id
        for unique_id in selected
        if manifest["nodes"].get(unique_id, {}).get("resource_type") in {"model", "seed", "snapshot", "test"}
        or unique_id in manifest.get("unit_tests", {})
    }
    task_keys, _ = build_task_key_maps(sorted(built), [])
    return set(task_keys.values())


SELECTORS = [
    "a",
    "a c",
    "+c",
    "a+",
    "@b",
    "tag:daily",
    "path:models/staging",
    "fqn:probe.c",
    "resource_type:model,tag:daily",
]


@pytest.mark.parametrize("selector", SELECTORS)
def test_emitted_tasks_are_exactly_the_resources_dbt_selected(project, manifest, selector):
    output = _dbt_ls_output(project, selector)
    selected = parse_selected_ids(output)
    validate_selected_ids(selected, manifest)

    tasks = create_dbt_factory().create_tasks(manifest, selected_ids=selected)

    assert {task["task_key"] for task in tasks} == _expected_keys(selected, manifest)


def test_exclusions_are_dbts_to_apply(project, manifest):
    """`dbt ls --exclude` removes resources before the factory sees the file; the factory adds no rule of its own."""
    result = _dbt(
        project, "ls", "--quiet", "--select", "a+", "--exclude", "b", "--output", "json", "--output-keys", "unique_id"
    )
    assert result.success
    selected = parse_selected_ids("\n".join(result.result) + "\n")
    assert "model.probe.b" not in selected

    tasks = create_dbt_factory().create_tasks(manifest, selected_ids=selected)

    assert "b_model" not in {task["task_key"] for task in tasks}


@pytest.mark.parametrize("bundle_tests", [False, True])
def test_bundled_and_per_test_modes_both_honour_the_selection(project, manifest, bundle_tests):
    selected = parse_selected_ids(_dbt_ls_output(project, "a c"))

    tasks = create_dbt_factory(bundle_tests=bundle_tests).create_tasks(manifest, selected_ids=selected)

    keys = {task["task_key"] for task in tasks}
    assert "a_model" in keys
    assert "c_model" in keys
    assert "b_model" not in keys


def test_ordering_survives_a_deselected_model(project, manifest):
    """`dbt ls --select 'a c'` leaves out `b`, yet `c` still runs after `a`."""
    selected = parse_selected_ids(_dbt_ls_output(project, "a c"))

    tasks = create_dbt_factory().create_tasks(manifest, selected_ids=selected)

    c_task = next(task for task in tasks if task["task_key"] == "c_model")
    assert "a_model" in {dep["task_key"] for dep in c_task["depends_on"]}


@pytest.mark.parametrize("selector", ["+d", "b d"])
def test_ordering_survives_a_user_defined_function_between_two_models(project, manifest, selector):
    """
    `b -> plus_b (a UDF) -> d`: dbt lists `function.*` ids and the function sits between the two models.

    `d` waits for `b` and for every selected test of `b`, as `dbt build --select 'b d'` skips `d` when one
    of those tests fails (checked on dbt-core 1.12.8 with DuckDB).
    """
    selected = parse_selected_ids(_dbt_ls_output(project, selector))
    validate_selected_ids(selected, manifest)
    tests_of_b = {
        unique_id
        for unique_id in selected
        if manifest["nodes"].get(unique_id, {}).get("resource_type") == "test"
        and {
            dependency
            for dependency in manifest["nodes"][unique_id]["depends_on"]["nodes"]
            if dependency.startswith(("model.", "seed.", "snapshot.", "source."))
        }
        == {"model.probe.b"}
    }
    assert tests_of_b, "the fixture must select a test of `b`"
    test_keys, _ = build_task_key_maps(sorted(tests_of_b), [])

    tasks = create_dbt_factory().create_tasks(manifest, selected_ids=selected)

    d_task = next(task for task in tasks if task["task_key"] == "d_model")
    assert {dep["task_key"] for dep in d_task["depends_on"]} >= {"b_model", *test_keys.values()}


def test_dbt_lists_a_user_defined_function_in_a_selection(project, manifest):
    """The `functions` manifest section is one `dbt ls` selects from, so a selection holding one is valid."""
    selected = parse_selected_ids(_dbt_ls_output(project, "+d"))

    assert "function.probe.plus_b" in selected
    validate_selected_ids(selected, manifest)


@pytest.fixture(scope="module")
def udf_test_project(tmp_path_factory) -> Path:
    """The mixed test reads b directly and d through a function. The other test reaches b through two functions."""
    root = tmp_path_factory.mktemp("udf_tests")
    files = {
        "dbt_project.yml": 'name: probe\nprofile: probe\nversion: "1.0"\nconfig-version: 2\n',
        "profiles.yml": PROFILES,
        "models/b.sql": "select 1 as id",
        "models/d.sql": "select {{ function('plus_b') }}(1) as v",
        "functions/plus_b.sql": "x + (select count(*) from {{ ref('b') }})",
        "functions/plus_d.sql": "x + (select min(v) from {{ ref('d') }})",
        "functions/nested.sql": "{{ function('plus_b') }}(x)",
        "tests/check_b.sql": "select 1 where {{ function('nested') }}(1) < 0",
        "tests/check_b_d.sql": "select * from {{ ref('b') }} where {{ function('plus_d') }}(id) < 0",
    }
    for name in ("plus_b", "plus_d", "nested"):
        files[f"functions/{name}.yml"] = FUNCTIONS_YML.replace("plus_b", name)
    for path, content in files.items():
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    result = _dbt(root, "parse", "--quiet")
    assert result.success, result.exception
    return root


@pytest.mark.parametrize("selector", [None, "b d check_b check_b_d", "+check_b_d check_b"])
@pytest.mark.parametrize("bundle", [False, True])
def test_udf_test_dependencies_order_the_build_and_preserve_selection(udf_test_project, selector, bundle):
    """The test of b gates d. The test reading both b and d must wait for d in either mode."""
    project_manifest = json.loads((udf_test_project / "target/manifest.json").read_text(encoding="utf-8"))
    selected = parse_selected_ids(_dbt_ls_output(udf_test_project, selector)) if selector else None
    tasks = create_dbt_factory(bundle_tests=bundle).create_tasks(project_manifest, selected_ids=selected)
    deps = {task["task_key"]: {dep["task_key"] for dep in task["depends_on"]} for task in tasks}

    assert deps["check_b_d_test"] == {"b_model", "d_model"}
    gate = "b_test" if bundle else "check_b_test"
    assert deps[gate] == {"b_model"}
    assert deps["d_model"] == ({gate} if bundle else {"b_model", gate})
    assert _tests_run_by_bundled_commands(udf_test_project, tasks) == {"test.probe.check_b", "test.probe.check_b_d"}


def test_udf_test_requires_its_single_parent_when_bundled(udf_test_project):
    project_manifest = json.loads((udf_test_project / "target/manifest.json").read_text(encoding="utf-8"))
    selected = parse_selected_ids(_dbt_ls_output(udf_test_project, "check_b"))
    with pytest.raises(ValueError, match=r"tests of 'model\.probe\.b'"):
        create_dbt_factory(bundle_tests=True).create_tasks(project_manifest, selected_ids=selected)


@pytest.fixture(scope="module")
def collision_project(tmp_path_factory) -> Path:
    """A project named `test`: a model's fqn `test.test.a` is also the unique id of the singular test `a`."""
    root = tmp_path_factory.mktemp("select_file_collision")
    (root / "dbt_project.yml").write_text(
        'name: test\nprofile: probe\nversion: "1.0"\nconfig-version: 2\nmodel-paths: ["models"]\n'
        'test-paths: ["tests"]\n',
        encoding="utf-8",
    )
    (root / "profiles.yml").write_text(PROFILES, encoding="utf-8")
    (root / "models" / "test").mkdir(parents=True)
    (root / "models" / "test" / "a.sql").write_text("select 1 as id\n", encoding="utf-8")
    (root / "tests").mkdir()
    (root / "tests" / "a.sql").write_text("select * from {{ ref('a') }} where 1 = 0\n", encoding="utf-8")
    result = _dbt(root, "parse", "--quiet")
    assert result.success, f"dbt could not parse the generated project: {result.exception}"
    return root


def test_dbts_default_output_for_a_model_can_equal_the_unique_id_of_a_test(collision_project):
    """Why the file must be JSON: the plain line for the model names a different resource, a test."""
    plain = _dbt(collision_project, "ls", "--quiet", "--resource-type", "model")
    assert plain.success
    assert plain.result == ["test.test.a"]
    nodes = json.loads((collision_project / "target" / "manifest.json").read_text(encoding="utf-8"))["nodes"]
    assert nodes["model.test.a"]["resource_type"] == "model"
    assert nodes["test.test.a"]["resource_type"] == "test"

    with pytest.raises(ValueError, match=r"line 1.*--output json"):
        parse_selected_ids("\n".join(plain.result) + "\n")


def test_json_output_names_the_model_and_not_the_colliding_test(collision_project):
    selected = parse_selected_ids(_dbt_ls_output(collision_project, "resource_type:model", indirect_selection="empty"))

    assert selected == {"model.test.a"}


def _test_selectors(tasks: list[dict]) -> list[tuple[str, str | None]]:
    """The `--select` value and `--indirect-selection` mode of each emitted `dbt test` command."""
    found = []
    for task in tasks:
        command = shlex.split(task["dbt_task"]["commands"][-1])
        if command[:2] != ["dbt", "test"]:
            continue
        mode = command[command.index("--indirect-selection") + 1] if "--indirect-selection" in command else None
        found.append((command[command.index("--select") + 1], mode))
    return found


def test_each_emitted_test_selector_runs_only_its_own_test_in_the_full_project(project, manifest):
    """
    Test selectors are resolved by dbt against the whole project, not the selected subset.

    Feeding every emitted selector back through `dbt ls` shows it resolves to a single test even though
    sibling tests on the deselected models share its file and test type.
    """
    selected = parse_selected_ids(_dbt_ls_output(project, "a"))

    tasks = create_dbt_factory().create_tasks(manifest, selected_ids=selected)

    selectors = _test_selectors(tasks)
    assert selectors, "expected at least one test task for the selected model"
    for select, mode in selectors:
        args = ["ls", "--quiet", "--select", select, "--output", "json", "--output-keys", "unique_id"]
        if mode:
            args += ["--indirect-selection", mode]
        result = _dbt(project, *args)
        assert result.success, f"dbt ls failed for {select!r}: {result.exception}"
        assert len(result.result) == 1, f"{select!r} ran {result.result}"


@pytest.mark.parametrize("indirect_selection", ["eager", "cautious"])
def test_which_tests_run_is_dbts_decision_in_both_indirect_selection_modes(project, manifest, indirect_selection):
    """
    `dbt ls` decides the tests, so the factory follows `--indirect-selection` without modelling it.

    Selecting only `c` lists the `relationships` test between `c` and `a` under eager selection, and
    leaves it out under cautious selection, because `a` is not selected.
    """
    selected = parse_selected_ids(_dbt_ls_output(project, "c", indirect_selection=indirect_selection))
    listed_relationship_tests = {unique_id for unique_id in selected if ".relationships_" in unique_id}
    assert bool(listed_relationship_tests) == (indirect_selection == "eager")

    tasks = create_dbt_factory().create_tasks(manifest, selected_ids=selected)

    assert {task["task_key"] for task in tasks} == _expected_keys(selected, manifest)


def _tests_run_by_bundled_commands(project: Path, tasks: list[dict]) -> set[str]:
    """
    The test ids that every emitted bundled `dbt test` command resolves to, asked of dbt itself.

    A bundled command passes one `--select` per test and may pin an `--indirect-selection` mode; each
    command is replayed through `dbt ls` with exactly those arguments.
    """
    resolved: set[str] = set()
    for tokens in _bundled_test_commands(tasks):
        result = _dbt(project, *_ls_arguments_replaying(tokens))
        assert result.success, f"dbt ls failed for {tokens!r}: {result.exception}"
        assert isinstance(result.result, list)
        resolved.update(json.loads(entry)["unique_id"] for entry in result.result)
    return resolved


def _bundled_test_commands(tasks: list[dict]) -> list[list[str]]:
    """The tokenised `dbt test` commands of the given tasks."""
    commands = [shlex.split(command) for task in tasks for command in task.get("dbt_task", {}).get("commands", [])]
    return [tokens for tokens in commands if tokens[:2] == ["dbt", "test"]]


def _ls_arguments_replaying(tokens: list[str]) -> list[str]:
    """`dbt ls` arguments carrying the selection of a `dbt test` command: every `--select` and the indirect mode."""
    args = ["ls", "--quiet", "--output", "json", "--output-keys", "unique_id"]
    for index, token in enumerate(tokens):
        if token in {"--select", "--indirect-selection"}:
            args += [token, tokens[index + 1]]
    return args


def test_a_bundled_task_runs_only_the_tests_dbt_selected(project, manifest):
    """
    Selecting `b` but excluding its `unique` test leaves the bundle with the tests that remain.

    The bundled task's selectors are replayed through `dbt ls`: they must resolve to exactly the tests
    `dbt ls` listed, not to the excluded sibling.
    """
    selected = parse_selected_ids(_dbt_ls_output(project, "b", exclude="test_name:unique"))
    selected_tests = {unique_id for unique_id in selected if unique_id.startswith("test.")}
    assert selected_tests, "expected tests to remain on b"
    assert not any(".unique_b_id." in unique_id for unique_id in selected_tests), "the exclusion did not apply"

    tasks = create_dbt_factory(bundle_tests=True).create_tasks(manifest, selected_ids=selected)

    assert _tests_run_by_bundled_commands(project, tasks) == selected_tests


_DBT_CLI = "import sys; from dbt.cli.main import cli; sys.argv[0] = 'dbt'; cli()"
_JOB_TEMPLATE = Path(__file__).resolve().parents[1] / "test_data" / "job_definition_template.yaml"


def _save_dbt_ls_stdout(project: Path, destination: Path, *extra_args: str) -> None:
    """Runs the real `dbt ls` command and redirects its stdout to a file, exactly as a pipeline would."""
    with destination.open("w", encoding="utf-8") as stdout:
        completed = subprocess.run(
            [
                sys.executable,
                "-c",
                _DBT_CLI,
                "ls",
                "--select",
                "a c",
                "--output",
                "json",
                "--output-keys",
                "unique_id",
                *extra_args,
                "--project-dir",
                str(project),
                "--profiles-dir",
                str(project),
            ],
            stdout=stdout,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
    assert completed.returncode == 0, completed.stderr


def _run_factory(monkeypatch, project: Path, selection: Path, target: Path) -> None:
    monkeypatch.setattr(
        "sys.argv",
        [
            "main.py",
            "--dbt-manifest-path",
            str(project / "target" / "manifest.json"),
            "--select-file",
            str(selection),
            "--input-job-spec-path",
            str(_JOB_TEMPLATE),
            "--target-job-spec-path",
            str(target),
            "--task-type",
            "dbt",
        ],
    )
    main()


def test_the_saved_stdout_of_the_real_dbt_ls_drives_the_factory_cli(project, tmp_path, monkeypatch):
    """The documented pipeline end to end: `dbt ls --quiet > selected.json`, then the factory CLI reads the file."""
    selection = tmp_path / "selected.json"
    _save_dbt_ls_stdout(project, selection, "--quiet")
    target = tmp_path / "job.yaml"

    _run_factory(monkeypatch, project, selection, target)

    spec = target.read_text(encoding="utf-8")
    assert "task_key: a_model" in spec
    assert "task_key: c_model" in spec
    assert "task_key: b_model" not in spec


def test_the_saved_stdout_of_dbt_ls_without_quiet_is_refused_with_the_remedy(project, tmp_path, monkeypatch):
    """Without `--quiet` dbt prints log lines to stdout; the factory must name the flag, not guess."""
    selection = tmp_path / "selected.json"
    _save_dbt_ls_stdout(project, selection)
    target = tmp_path / "job.yaml"

    with pytest.raises(SystemExit, match=r"error: .*--quiet"):
        _run_factory(monkeypatch, project, selection, target)

    assert not target.exists()
