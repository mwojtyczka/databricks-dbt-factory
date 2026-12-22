import json
from pathlib import Path

import pytest

from databricks_dbt_factory.main import main, parse_args

BASE_PATH = str(Path(__file__).resolve().parent)


def _write_manifest(directory: Path) -> Path:
    def model(name: str, depends_on: list[str], tag: str) -> dict:
        return {
            "resource_type": "model",
            "name": name,
            "package_name": "pkg",
            "fqn": ["pkg", name],
            "original_file_path": f"models/{name}.sql",
            "depends_on": {"nodes": depends_on},
            "tags": [tag],
        }

    path = directory / "manifest.json"
    nodes = {
        "model.pkg.a": model("a", [], "sales"),
        "model.pkg.b": model("b", ["model.pkg.a"], "sales"),
        "model.pkg.c": model("c", ["model.pkg.b"], "crm"),
    }
    # The exposure is known to the manifest but the factory builds no task for it, like `dbt ls` output
    # that mentions resources outside models, seeds, snapshots and tests.
    exposures: dict[str, dict] = {"exposure.pkg.dashboard": {}}
    path.write_text(json.dumps({"nodes": nodes, "exposures": exposures}), encoding="utf-8")
    return path


def _run(monkeypatch, tmp_path: Path, selection: str | None, *extra: str) -> Path:
    manifest = _write_manifest(tmp_path)
    target = tmp_path / "job.yaml"
    argv = [
        "main.py",
        "--dbt-manifest-path",
        str(manifest),
        "--input-job-spec-path",
        BASE_PATH + "/test_data/job_definition_template.yaml",
        "--target-job-spec-path",
        str(target),
        "--task-type",
        "dbt",
        *extra,
    ]
    if selection is not None:
        selection_file = tmp_path / "selected.json"
        selection_file.write_text(selection, encoding="utf-8")
        argv += ["--select-file", str(selection_file)]
    monkeypatch.setattr("sys.argv", argv)
    return target


def _ids(*unique_ids: str) -> str:
    return "".join(json.dumps({"unique_id": unique_id}) + "\n" for unique_id in unique_ids)


def test_select_file_scopes_the_generated_job_to_the_selected_resources(monkeypatch, tmp_path):
    target = _run(monkeypatch, tmp_path, _ids("model.pkg.a", "model.pkg.c"))

    main()

    spec = target.read_text(encoding="utf-8")
    assert "a_model" in spec
    assert "c_model" in spec
    assert "b_model" not in spec


def test_without_select_file_every_resource_is_generated(monkeypatch, tmp_path):
    target = _run(monkeypatch, tmp_path, None)

    main()

    spec = target.read_text(encoding="utf-8")
    assert all(key in spec for key in ("a_model", "b_model", "c_model"))


def test_select_file_scopes_a_dry_run_too(monkeypatch, tmp_path, capsys):
    _run(monkeypatch, tmp_path, _ids("model.pkg.b"), "--dry-run")

    main()

    out = capsys.readouterr().out
    assert "b_model" in out
    assert "a_model" not in out
    assert "c_model" not in out


@pytest.mark.parametrize(
    "selection, message",
    [
        (_ids("model.pkg.a", "model.pkg.gone"), "not enabled in the manifest: model.pkg.gone"),
        ("", "selects nothing"),
        ("\x1b[0m12:14:38  Running with dbt=1.12.0\n" + _ids("model.pkg.a"), "--quiet"),
        (_ids("exposure.pkg.dashboard"), "selects nothing the factory builds a task for"),
    ],
)
def test_an_unusable_select_file_fails_before_writing_anything(monkeypatch, tmp_path, selection, message):
    target = _run(monkeypatch, tmp_path, selection)

    with pytest.raises(SystemExit, match=f"error: .*{message}"):
        main()

    assert not target.exists()


def test_a_missing_select_file_is_reported_by_path(monkeypatch, tmp_path):
    target = _run(monkeypatch, tmp_path, None, "--select-file", str(tmp_path / "nope.json"))  # file never created

    with pytest.raises(SystemExit, match="error: .*nope.json"):
        main()

    assert not target.exists()


def test_split_by_tag_splits_only_the_selected_resources(monkeypatch, tmp_path, capsys):
    """Selection applies before the split: `c` is tagged `crm` but not selected, so there is nothing to split off."""
    _run(monkeypatch, tmp_path, _ids("model.pkg.a", "model.pkg.b"), "--split-by-tag", "sales", "--dry-run")

    main()

    out = capsys.readouterr().out
    assert "a_model" in out
    assert "b_model" in out
    assert "c_model" not in out


def test_split_by_a_tag_of_only_deselected_resources_is_reported(monkeypatch, tmp_path):
    target = _run(monkeypatch, tmp_path, _ids("model.pkg.a", "model.pkg.b"), "--split-by-tag", "crm")

    with pytest.raises(SystemExit, match="error: --split-by-tag 'crm' matches no tag"):
        main()

    assert not target.exists()


def test_the_cli_takes_selected_ids_from_a_file_and_has_no_selector_option(monkeypatch):
    """Selection is dbt's: the factory reads ids from `--select-file` and never parses a selector expression."""
    monkeypatch.setattr(
        "sys.argv",
        [
            "main.py",
            "--dbt-manifest-path",
            "m.json",
            "--input-job-spec-path",
            "i.yaml",
            "--target-job-spec-path",
            "t.yaml",
            "--select-file",
            "selected.json",
        ],
    )

    assert parse_args().select_file == "selected.json"
    assert not hasattr(parse_args(), "select")
