# Databricks notebook source

import json
import os
import shlex
import shutil
import tempfile
from urllib.parse import urlparse

from databricks.sdk import WorkspaceClient
from dbt.cli.main import dbtRunner

# COMMAND ----------

dbutils.widgets.text("dbt_commands", "")
dbutils.widgets.text("project_directory", "")
dbutils.widgets.text("profiles_directory", "")

dbt_commands = dbutils.widgets.get("dbt_commands")
project_directory = dbutils.widgets.get("project_directory")
profiles_directory = dbutils.widgets.get("profiles_directory")

if not dbt_commands:
    raise ValueError("dbt_commands parameter is required")

# COMMAND ----------

# Authenticate dbt with the notebook's own credentials via the Databricks SDK. The captured token
# is short-lived (about an hour) and does not self-refresh, so a single task running longer than its
# lifetime can fail mid-run.
ws = WorkspaceClient()
os.environ["DBT_ACCESS_TOKEN"] = ws.config.authenticate()["Authorization"].removeprefix("Bearer ").strip()

# dbt's host must be a bare hostname, but `config.host` is a full URL (scheme + host, and potentially
# a trailing slash or path). Parse it and keep only the netloc so a value like
# "https://my-workspace.databricks.com/" yields "my-workspace.databricks.com".
_parsed = urlparse(ws.config.host)
os.environ["DBT_HOST"] = _parsed.netloc or _parsed.path.strip("/")

# chdir to the dbt project so dbt runs from inside it. Relative `project_directory` is
# resolved against this notebook's own workspace location — the same anchor native
# `dbt_task` uses. Auto-copy mode sends `.` (resolves to the notebook's dir, which is
# project root by construction); user-pinned `--notebook-path` with relative
# `--project-directory` resolves against wherever the user placed the notebook; absolute
# `project_directory` is used as-is.
if project_directory:
    ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    notebook_dir = os.path.dirname("/Workspace" + ctx.notebookPath().get())
    target_dir = (
        project_directory
        if os.path.isabs(project_directory)
        else os.path.normpath(os.path.join(notebook_dir, project_directory))
    )
    os.chdir(target_dir)

# Point dbt's artifact and log output at a private per-task dir so the parallel tasks of a job
# don't contend on the shared workspace `target/`/`logs/`.
local_dir = tempfile.mkdtemp(prefix="dbt_local_")
os.environ["DBT_TARGET_PATH"] = local_dir
os.environ["DBT_LOG_PATH"] = local_dir


# If a pre-built msgpack sits next to the project, deserialize it into a manifest and inject it into
# dbtRunner to skip dbt's parse phase (re-reading/hashing every file + DAG rebuild) on each task.
# Falls back to a normal parse if the msgpack is absent, unusable, or was not built by the installed dbt version.
# dbt makes that version check itself when it reads the file, but not for a manifest handed to dbtRunner.
def recorded_dbt_version(serialized: bytes):
    """
    The dbt version a serialized manifest records, or None when it records none.

    Read from the serialized map itself: `Manifest.from_msgpack` fills in the installed version for an
    artifact that has no `metadata` or no `dbt_version`, so the decoded manifest cannot show that. Only the
    top-level keys are read and every other value is skipped, so a large manifest is not decoded twice.
    """
    import msgpack

    unpacker = msgpack.Unpacker(raw=False, strict_map_key=False)
    unpacker.feed(serialized)
    for _ in range(unpacker.read_map_header()):
        key = unpacker.unpack()
        if key != "metadata":
            unpacker.skip()
            continue
        metadata = unpacker.unpack()
        return metadata.get("dbt_version") if isinstance(metadata, dict) else None
    return None


manifest = None
prebuilt_manifest_path = os.path.join("target", "partial_parse.msgpack")
if os.path.exists(prebuilt_manifest_path):
    try:
        from dbt.contracts.graph.manifest import Manifest
        from dbt.parser.manifest import extended_mashumuro_decoder
        from dbt.version import __version__ as installed_dbt_version

        with open(prebuilt_manifest_path, "rb") as f:
            serialized_manifest = f.read()
        built_by_dbt_version = recorded_dbt_version(serialized_manifest)
        if built_by_dbt_version is None:
            raise RuntimeError("the pre-built manifest records no dbt version")
        if built_by_dbt_version != installed_dbt_version:
            raise RuntimeError(
                f"the pre-built manifest was built by dbt {built_by_dbt_version}, "
                f"but this task runs dbt {installed_dbt_version}; rebuild it with `dbt parse` on that version"
            )
        manifest = Manifest.from_msgpack(serialized_manifest, decoder=extended_mashumuro_decoder)
        manifest.build_flat_graph()
        print(f"[dbt-factory] injecting pre-built manifest from {prebuilt_manifest_path} (skipping dbt parse)")
    except Exception as e:
        print(f"[dbt-factory] manifest injection unavailable, falling back to dbt parse: {e}")
        manifest = None

try:
    runner = dbtRunner(manifest=manifest)

    for command_str in json.loads(dbt_commands):
        command_str = command_str.strip()
        if not command_str:
            continue

        if command_str.startswith("dbt "):
            command_str = command_str[4:]

        args = shlex.split(command_str)

        if profiles_directory:
            args.extend(["--profiles-dir", profiles_directory])

        print(f"Running: dbt {' '.join(args)}")
        print("-" * 60)

        result = runner.invoke(args)

        if not result.success:
            detail = result.exception or result.result or "(no further details)"
            raise RuntimeError(f"dbt command failed: dbt {' '.join(args)}\n{detail}")

        print(f"Completed successfully: dbt {' '.join(args)}")
finally:
    os.environ.pop("DBT_ACCESS_TOKEN", None)
    os.environ.pop("DBT_HOST", None)
    os.environ.pop("DBT_TARGET_PATH", None)
    os.environ.pop("DBT_LOG_PATH", None)
    # Remove the private per-task target/log dir; on reused (all-purpose) clusters these
    # would otherwise accumulate under the system temp dir for the life of the cluster.
    if local_dir:
        shutil.rmtree(local_dir, ignore_errors=True)
