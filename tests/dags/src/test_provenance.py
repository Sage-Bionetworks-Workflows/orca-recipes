"""Unit tests for the shared provenance helpers (dags/src/provenance.py)."""

from synapseclient.models import UsedEntity

from src.provenance import build_dag_provenance, dag_source_url


def test_dag_source_url():
    assert dag_source_url("my-dag.py") == (
        "https://github.com/Sage-Bionetworks-Workflows/orca-recipes/blob/main/dags/my-dag.py"
    )


def test_build_dag_provenance_records_dag_and_inputs():
    used = [UsedEntity(target_id="syn123")]

    activity = build_dag_provenance("name", "description", "my-dag.py", used=used)

    assert activity.name == "name"
    assert activity.description == "description"
    assert activity.used == used
    assert [e.url for e in activity.executed] == [dag_source_url("my-dag.py")]


def test_build_dag_provenance_without_inputs():
    assert build_dag_provenance("n", "d", "my-dag.py").used == []
