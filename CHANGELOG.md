# Changelog

## 0.5.0 - 2026-12-23

### What's Changed

* Add `--select-file` to generate a job for a subset of the project, for example one job per domain in a monorepo. The file holds the unique ids that `dbt ls --output json --output-keys unique_id --quiet` selected, so every selector syntax dbt supports works. A selected resource keeps the task key it has in a full run, and still runs after its selected ancestors when a deselected resource sits between them by @mwojtyczka @p-hebert in https://github.com/mwojtyczka/databricks-dbt-factory/pull/22
* fix: generic-test selectors no longer carry a `file:` term, so they select exactly one test on dbt v2 as well as on dbt 1.x. On dbt v2 the previous selectors matched nothing, so `dbt test` ran no tests and the task still succeeded. Regenerate job definitions to pick up the new selectors by @p-hebert in https://github.com/mwojtyczka/databricks-dbt-factory/pull/48
* fix: tighten `--select-file`. The file is read as JSON lines only, because dbt's default output prints fqns, and an fqn can equal another resource's unique id. User-defined functions are accepted in a selection, models keep their ordering through a function, and data tests are ordered after resources read through a function. Ids are validated against the enabled manifest entries for library callers as well as the CLI. Regenerated job definitions can gain dependencies: a model that lists a test folded into a bundle now waits for that bundle by @mwojtyczka @park-peter in https://github.com/mwojtyczka/databricks-dbt-factory/pull/51
* fix: the notebook runner falls back to a normal `dbt parse`, and logs both versions, when the pre-built `partial_parse.msgpack` was built by a different dbt version, instead of injecting it. Manifest injection keeps working for manifests above 100 MiB by @mwojtyczka @park-peter in https://github.com/mwojtyczka/databricks-dbt-factory/pull/50
* build: switch the development and CI tooling from hatch to uv with a committed `uv.lock`, and pin dbt exactly. The published package and its runtime dependency are unchanged by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/52
* feat: add a repeatable `--secret-env NAME=scope/key` option that loads Databricks secrets into environment variables for the packaged notebook runner. Tasks carry only the scope and key; the runner reads each secret with `dbutils.secrets.get` before dbt starts and removes it afterwards. Names must start with `DBT_ENV_SECRET_`, and `--task-type dbt` refuses the option by @p-hebert @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/55

### Contributors

@mwojtyczka @p-hebert @park-peter

**Full Changelog**: https://github.com/mwojtyczka/databricks-dbt-factory/compare/v0.4.0...v0.5.0

## 0.4.0 - 2026-10-20

### What's Changed

* docs: rename Workflows to Lakeflow Jobs and Asset Bundles to Declarative Automation Bundles by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/40
* fix: runner fails on manifests containing dates by @MaximHammer in https://github.com/mwojtyczka/databricks-dbt-factory/pull/42
* Ability to split jobs by tag by @MaximHammer in https://github.com/mwojtyczka/databricks-dbt-factory/pull/43

**Full Changelog**: https://github.com/mwojtyczka/databricks-dbt-factory/compare/v0.3.5...v0.4.0

## 0.3.5 - 2026-08-14

### What's Changed

* feat: authenticate the notebook runner via the Databricks SDK by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/38
* New release 0.3.5 by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/39

**Full Changelog**: https://github.com/mwojtyczka/databricks-dbt-factory/compare/v0.3.4...v0.3.5

## 0.3.4 - 2026-08-13

### What's Changed

* chore: adopt `ruff format` (double quotes) in place of black by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/32
* chore: drop DQX config leftovers from pyproject.toml by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/33
* chore: rename core modules to snake_case (match bundle-examples) by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/35
* chore: drop dead [tool.ruff.lint.isort] config by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/36
* Release 0.3.4 by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/37

**Full Changelog**: https://github.com/mwojtyczka/databricks-dbt-factory/compare/v0.3.3...v0.3.4

## 0.3.3 - 2026-08-12

The `v0.3.3` tag exists, but its GitHub release was left as an unpublished draft.

### What's Changed

* Address resources with one uniform selector; fix versioned unit tests, task-key ordering, and TaskFactory import by @mwojtyczka @park-peter  in https://github.com/mwojtyczka/databricks-dbt-factory/pull/31

**Full Changelog**: https://github.com/mwojtyczka/databricks-dbt-factory/compare/v0.3.2...v0.3.3

## 0.3.2 - 2026-07-31

### What's Changed

* Add --version flag and document upgrading the CLI by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/28
* Fix notebook runner host/isolation and default task_type to notebook by @park-peter in https://github.com/mwojtyczka/databricks-dbt-factory/pull/29

**BREAKING CHANGES**

The default `--task-type` has been changed to `notebook` as it provides much better performance compared to `dbt` task type.

**Full Changelog**: https://github.com/mwojtyczka/databricks-dbt-factory/compare/v0.3.1...v0.3.2

## 0.3.1 - 2026-07-29

### What's Changed

* Make DbtFactory file_handler optional by @park-peter @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/26

**Full Changelog**: https://github.com/mwojtyczka/databricks-dbt-factory/compare/v0.3.0...v0.3.1

## 0.3.0 - 2026-07-28

### What's Changed

* Readable, collision-safe task keys by @park-peter @mwojtyczka  in https://github.com/mwojtyczka/databricks-dbt-factory/pull/24

**Full Changelog**: https://github.com/mwojtyczka/databricks-dbt-factory/compare/v0.2.2...v0.3.0

## 0.2.2 - 2026-07-23

### What's Changed

* Add CI build workflow by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/15
* Add README badges by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/16
* Add automated integration tests for the installed CLI by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/17
* Validate test_data fixtures against the Databricks Asset Bundle schema by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/18
* Add offline end-to-end test of the documented example by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/19
* Recreate README images as editable Mermaid diagrams by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/20
* Fix unit tests being dropped and ambiguous node selection (#11, #12, #13) by @park-peter in https://github.com/mwojtyczka/databricks-dbt-factory/pull/21
* Release 0.2.2 by @mwojtyczka in https://github.com/mwojtyczka/databricks-dbt-factory/pull/23

### Contributors

@park-peter @mwojtyczka @MaximHammer

**Full Changelog**: https://github.com/mwojtyczka/databricks-dbt-factory/compare/v0.2.1...v0.2.2

## 0.2.1 - 2026-06-09

### What's Changed

* Notebook task speed increase via manifest injection by @MaximHammer and @mwojtyczka  in https://github.com/mwojtyczka/databricks-dbt-factory/pull/10

**Full Changelog**: https://github.com/mwojtyczka/databricks-dbt-factory/compare/v0.2.0...v0.2.1

## 0.2.0 - 2026-04-24

### What's Changed

* Adding notebook task type + small add in https://github.com/mwojtyczka/databricks-dbt-factory/pull/4

- New notebook task type (`--task-type notebook`): generates `notebook_task` entries instead of native `dbt_task`, improving performance of dbt on Databricks by 4x.
- When tests are enabled, downstream models now depend on upstream model tests that have severity error rather than the upstream model itself — so data-quality gates are enforced in the DAG.
- Added  `--bundle-tests` param (new, recommended for performance): bundle per-resource tests into a single dbt test task instead of one task per test node. For a typical project with ~5 tests per model, this collapses ~500 test tasks to ~100 — cutting task cold-starts, repeated dbt initialization, and scheduler overhead.

### Contributors

@MaximHammer @mwojtyczka

**Full Changelog**: https://github.com/mwojtyczka/databricks-dbt-factory/compare/v0.1.1...v0.2.0

## 0.1.1 - 2025-07-08

* Made `--target` optional so that if not provided, the default target from the dbt profile can be used.

**Full Changelog**: https://github.com/mwojtyczka/databricks-dbt-factory/compare/v0.1.0...v0.1.1

## 0.1.0 - 2025-07-08

### What's Changed

* Added option to enable dbt deps: `--enable-dbt-deps`. Previously all tasks run `dbt deps` by default.
* Added option to specify tasks that should run dbt deps: `--dbt-tasks-deps`. Only in effect when `--enable-dbt-deps` is enabled. It's a comma separate list of tasks. If not provided, deps are run for all tasks.

**Full Changelog**: https://github.com/mwojtyczka/databricks-dbt-factory/compare/v0.0.1...v0.1.0

## 0.0.1 - 2025-07-08

Published as a GitHub pre-release.

Initial version of the tool.

**Full Changelog**: https://github.com/mwojtyczka/databricks-dbt-factory/commits/v0.0.1
