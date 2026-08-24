import pytest
from hypothesis import given
from hypothesis import strategies as st

from resilio.workflow.dag import DagTask, DagValidationError, validate_dag


def test_validates_fan_out_and_fan_in() -> None:
    analysis = validate_dag(
        [
            DagTask("validate", ()),
            DagTask("inventory", ("validate",)),
            DagTask("payment", ("validate",)),
            DagTask("finalize", ("inventory", "payment")),
        ]
    )

    assert analysis.task_count == 4
    assert analysis.dependency_count == 4
    assert analysis.maximum_parallelism == 2
    assert analysis.topological_order.index("validate") < analysis.topological_order.index(
        "payment"
    )
    assert analysis.topological_order.index("payment") < analysis.topological_order.index(
        "finalize"
    )


@pytest.mark.parametrize(
    ("tasks", "code"),
    [
        ([], "empty_workflow"),
        ([DagTask("a", ()), DagTask("a", ())], "duplicate_task"),
        ([DagTask("a", ("missing",))], "unknown_dependency"),
        ([DagTask("a", ("a",))], "self_dependency"),
        ([DagTask("a", ()), DagTask("b", ("a", "a"))], "duplicate_dependency"),
        ([DagTask("a", ("b",)), DagTask("b", ("a",))], "cyclic_workflow"),
    ],
)
def test_rejects_invalid_graphs(tasks: list[DagTask], code: str) -> None:
    with pytest.raises(DagValidationError) as raised:
        validate_dag(tasks)

    assert raised.value.code == code


@st.composite
def acyclic_graphs(draw: st.DrawFn) -> list[DagTask]:
    task_count = draw(st.integers(min_value=1, max_value=25))
    tasks: list[DagTask] = []
    for index in range(task_count):
        possible_dependencies = [f"task_{dependency}" for dependency in range(index)]
        dependencies = draw(
            st.lists(
                st.sampled_from(possible_dependencies) if possible_dependencies else st.nothing(),
                unique=True,
                max_size=len(possible_dependencies),
            )
        )
        tasks.append(DagTask(f"task_{index}", tuple(dependencies)))
    return tasks


@given(acyclic_graphs())
def test_generated_dags_never_schedule_a_child_before_a_parent(tasks: list[DagTask]) -> None:
    analysis = validate_dag(tasks)
    positions = {task_key: position for position, task_key in enumerate(analysis.topological_order)}

    assert len(analysis.topological_order) == len(tasks)
    for task in tasks:
        for dependency in task.dependencies:
            assert positions[dependency] < positions[task.key]
