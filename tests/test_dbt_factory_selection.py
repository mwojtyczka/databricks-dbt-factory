"""Task generation restricted to the unique ids `dbt ls` selected.

Selection is dbt's: the factory never interprets a selector. It receives the ids and emits tasks
for them only, while everything that must hold across the whole project — selector exactness, test
gating, ancestry — is still computed from the full manifest.
"""

import pytest

from tests.conftest import create_dbt_factory
from tests.test_dbt_factory import _model, _test, _unit_test


def _keys(tasks: list[dict]) -> set[str]:
    return {task["task_key"] for task in tasks}


def _task(tasks: list[dict], key: str) -> dict:
    return next(task for task in tasks if task["task_key"] == key)


def _deps(task: dict) -> set[str]:
    return {dep["task_key"] for dep in task.get("depends_on", [])}


def _chain(*names: str) -> dict:
    """Models where each one refs the previous: a -> b -> c ..."""
    entries = []
    previous: str | None = None
    for name in names:
        entries.append(_model("pkg", name, depends_on=[previous] if previous else None))
        previous = f"model.pkg.{name}"
    return dict(entries)


def test_only_selected_resources_get_tasks(dbt_factory):
    nodes = _chain("a", "b", "c")

    tasks = dbt_factory.create_tasks({"nodes": nodes}, selected_ids=frozenset({"model.pkg.a", "model.pkg.c"}))

    assert _keys(tasks) == {"a_model", "c_model"}


def test_dependencies_are_rewired_through_a_deselected_model(dbt_factory):
    """`a -> b -> c` with `b` deselected: `c` must still run after `a`, as `dbt build --select 'a c'` does."""
    nodes = _chain("a", "b", "c")

    tasks = dbt_factory.create_tasks({"nodes": nodes}, selected_ids=frozenset({"model.pkg.a", "model.pkg.c"}))

    assert _deps(_task(tasks, "c_model")) == {"a_model"}


def test_dependencies_are_rewired_through_several_deselected_levels(dbt_factory):
    nodes = _chain("a", "b", "c", "d", "e")

    tasks = dbt_factory.create_tasks(
        {"nodes": nodes}, selected_ids=frozenset({"model.pkg.a", "model.pkg.b", "model.pkg.e"})
    )

    assert _deps(_task(tasks, "b_model")) == {"a_model"}
    assert _deps(_task(tasks, "e_model")) == {"b_model"}


def test_rewiring_stops_at_the_nearest_selected_ancestor(dbt_factory):
    """With the whole chain selected nothing is rewired: `c` waits for `b` only, not for `a` as well."""
    nodes = _chain("a", "b", "c")

    tasks = dbt_factory.create_tasks(
        {"nodes": nodes}, selected_ids=frozenset({"model.pkg.a", "model.pkg.b", "model.pkg.c"})
    )

    assert _deps(_task(tasks, "c_model")) == {"b_model"}


def test_rewiring_follows_every_branch_of_a_diamond(dbt_factory):
    nodes = dict(
        [
            _model("pkg", "root"),
            _model("pkg", "left", depends_on=["model.pkg.root"]),
            _model("pkg", "right", depends_on=["model.pkg.root"]),
            _model("pkg", "leaf", depends_on=["model.pkg.left", "model.pkg.right"]),
        ]
    )

    tasks = dbt_factory.create_tasks({"nodes": nodes}, selected_ids=frozenset({"model.pkg.root", "model.pkg.leaf"}))

    assert _deps(_task(tasks, "leaf_model")) == {"root_model"}


def test_selected_tasks_are_identical_to_the_same_tasks_of_a_full_run(dbt_factory):
    """Selection only removes tasks and rewires edges: every emitted command is the full run's."""
    nodes = _chain("a", "b", "c")
    manifest = {"nodes": nodes}

    full = {task["task_key"]: task for task in dbt_factory.create_tasks(manifest)}
    selected = dbt_factory.create_tasks(manifest, selected_ids=frozenset({"model.pkg.a", "model.pkg.c"}))

    for task in selected:
        assert task["dbt_task"] == full[task["task_key"]]["dbt_task"]


def test_exactness_is_still_checked_against_the_deselected_nodes(dbt_factory):
    """
    A deselected node can make a selector inexact, because dbt runs it against the whole project.

    `b` nests under `a` and their Windows-style paths leave no `file:` term to tell them apart, so
    `a` is refused even though `b` is not selected.
    """
    nodes = dict(
        [
            _model("pkg", "a", fqn=["pkg", "a"], path="models\\a.sql"),
            _model("pkg", "b", fqn=["pkg", "a", "b"], path="models\\a\\b.sql"),
        ]
    )

    with pytest.raises(ValueError, match=r"also runs model\.pkg\.b"):
        dbt_factory.create_tasks({"nodes": nodes}, selected_ids=frozenset({"model.pkg.a"}))


def test_only_the_tests_dbt_selected_are_emitted(dbt_factory):
    nodes = dict(
        [
            _model("pkg", "a"),
            _model("pkg", "b"),
            _test("pkg", "t_a", ["model.pkg.a"], test_name="not_null"),
            _test("pkg", "t_b", ["model.pkg.b"], test_name="not_null"),
        ]
    )

    tasks = dbt_factory.create_tasks({"nodes": nodes}, selected_ids=frozenset({"model.pkg.a", "test.pkg.t_a"}))

    assert _keys(tasks) == {"a_model", "t_a_test"}
    assert _deps(_task(tasks, "t_a_test")) == {"a_model"}


def test_a_cross_model_test_keeps_only_its_selected_parents_as_dependencies(dbt_factory):
    """dbt's eager indirect selection runs a `relationships` test when either parent is selected."""
    nodes = dict(
        [
            _model("pkg", "a"),
            _model("pkg", "b"),
            _test("pkg", "rel", ["model.pkg.a", "model.pkg.b"], test_name="relationships"),
        ]
    )

    tasks = dbt_factory.create_tasks({"nodes": nodes}, selected_ids=frozenset({"model.pkg.a", "test.pkg.rel"}))

    assert _keys(tasks) == {"a_model", "rel_test"}
    assert _deps(_task(tasks, "rel_test")) == {"a_model"}


def test_test_gates_are_computed_from_the_full_graph(dbt_factory):
    """
    `a -> b -> c` with a test on `a` and `b` deselected: `c` must still wait for the test on `a`.

    Whether a test can gate a node depends on the node's ancestors, so reading them from a trimmed
    graph would lose the gate together with `b`.
    """
    nodes = {**_chain("a", "b", "c"), **dict([_test("pkg", "t_a", ["model.pkg.a"], test_name="not_null")])}

    tasks = dbt_factory.create_tasks(
        {"nodes": nodes}, selected_ids=frozenset({"model.pkg.a", "model.pkg.c", "test.pkg.t_a"})
    )

    assert _deps(_task(tasks, "c_model")) == {"a_model", "t_a_test"}


def test_bundled_tests_are_emitted_only_for_resources_with_selected_tests():
    factory = create_dbt_factory(bundle_tests=True)
    nodes = dict(
        [
            _model("pkg", "a"),
            _model("pkg", "b"),
            _test("pkg", "t_a", ["model.pkg.a"], test_name="not_null"),
            _test("pkg", "t_b", ["model.pkg.b"], test_name="not_null"),
        ]
    )

    tasks = factory.create_tasks(
        {"nodes": nodes}, selected_ids=frozenset({"model.pkg.a", "model.pkg.b", "test.pkg.t_a"})
    )

    assert _keys(tasks) == {"a_model", "b_model", "a_test"}


def test_unit_tests_are_emitted_only_when_selected(dbt_factory):
    nodes = dict([_model("pkg", "a")])
    unit_tests = dict(
        [
            _unit_test("pkg", "a", "ut_one", depends_on=["model.pkg.a"]),
            _unit_test("pkg", "a", "ut_two", depends_on=["model.pkg.a"]),
        ]
    )

    tasks = dbt_factory.create_tasks(
        {"nodes": nodes, "unit_tests": unit_tests},
        selected_ids=frozenset({"model.pkg.a", "unit_test.pkg.a.ut_one"}),
    )

    assert len(tasks) == 2
    assert not any("ut_two" in task["task_key"] for task in tasks)


def test_ids_of_resources_without_a_task_are_ignored(dbt_factory):
    """`dbt ls` also lists exposures, metrics and the like, for which the factory builds nothing."""
    nodes = dict([_model("pkg", "a")])

    tasks = dbt_factory.create_tasks(
        {"nodes": nodes}, selected_ids=frozenset({"model.pkg.a", "exposure.pkg.dashboard"})
    )

    assert _keys(tasks) == {"a_model"}


def test_bundled_tests_of_a_deselected_resource_are_refused():
    """A bundled test task runs after its resource's task, so tests without their resource cannot be honoured."""
    factory = create_dbt_factory(bundle_tests=True)
    nodes = dict([_model("pkg", "a"), _test("pkg", "t_a", ["model.pkg.a"], test_name="not_null")])

    with pytest.raises(ValueError, match=r"tests of 'model\.pkg\.a' but not 'model\.pkg\.a' itself"):
        factory.create_tasks({"nodes": nodes}, selected_ids=frozenset({"test.pkg.t_a"}))


def test_a_unit_test_whose_model_is_absent_does_not_count_as_a_selected_task(dbt_factory):
    """Such a unit test gets no task, so selecting only it must be refused rather than yield an empty job."""
    unit_tests = dict([_unit_test("pkg", "gone", "ut_gone", depends_on=["model.pkg.gone"])])

    with pytest.raises(ValueError, match="selects nothing"):
        dbt_factory.create_tasks(
            {"nodes": _chain("a"), "unit_tests": unit_tests},
            selected_ids=frozenset({"unit_test.pkg.gone.ut_gone"}),
        )


def test_an_empty_selection_is_refused(dbt_factory):
    with pytest.raises(ValueError, match="selects nothing"):
        dbt_factory.create_tasks({"nodes": _chain("a")}, selected_ids=frozenset())


def test_a_selection_naming_no_resource_the_factory_builds_is_refused(dbt_factory):
    """Only an exposure was selected: the generated job would have no tasks."""
    with pytest.raises(ValueError, match="selects nothing"):
        dbt_factory.create_tasks({"nodes": _chain("a")}, selected_ids=frozenset({"exposure.pkg.dashboard"}))


def test_without_a_selection_every_resource_is_emitted(dbt_factory):
    tasks = dbt_factory.create_tasks({"nodes": _chain("a", "b")})

    assert _keys(tasks) == {"a_model", "b_model"}
