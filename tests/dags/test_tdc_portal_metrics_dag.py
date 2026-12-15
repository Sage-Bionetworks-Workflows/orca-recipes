"""Tests for dags/tdc-portal-metrics-dag.py."""

import importlib
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

# The module's filename has hyphens, so it can't be reached with a normal
# dotted import - load it by its exact filename instead.
dag_module = importlib.import_module("tdc-portal-metrics-dag")
dag = dag_module.dag

PARAMS = {
    "snowflake_developer_service_conn": "snowflake_conn",
    "synapse_conn_id": "synapse_conn",
    "tdc_scope_id": "syn100",
    "synapse_results_table": "syn200",
    "status_key": "DataStatus",
    "annotation_status_key": "AnnotationStatus",
    "format_key": "Format",
    "disease_key": "DiseaseFocus",
}


def _callable(task_id):
    return dag.get_task(task_id).python_callable


def test_dag_structure():
    assert set(dag.task_ids) == {"query_datasets", "query_file_annotation_counts", "export_metrics"}
    assert dag.get_task("export_metrics").upstream_task_ids == {
        "query_datasets",
        "query_file_annotation_counts",
    }
    assert dag.catchup is False
    assert "tdc" in dag.tags


@patch.object(dag_module, "run_snowflake_query")
def test_query_datasets(mock_query):
    mock_query.return_value = pd.DataFrame(
        [{"dataset_id": 1, "project_id": 10, "data_status": '["data pending"]',
          "annotation_status": None, "format": None, "disease": None}]
    )

    datasets = _callable("query_datasets")(params=PARAMS)

    conn_id, sql = mock_query.call_args.args
    assert conn_id == "snowflake_conn"
    assert "n.id = 100" in sql
    assert datasets[0]["data_status"] == ["data pending"]


@patch.object(dag_module, "run_snowflake_query")
def test_query_datasets_fails_without_datasets(mock_query):
    mock_query.return_value = pd.DataFrame(
        columns=["dataset_id", "project_id", "data_status", "annotation_status", "format", "disease"]
    )
    with pytest.raises(ValueError, match="No datasets"):
        _callable("query_datasets")(params=PARAMS)


def test_query_datasets_requires_scope_id():
    with pytest.raises(ValueError, match="tdc_scope_id"):
        _callable("query_datasets")(params={**PARAMS, "tdc_scope_id": ""})


@patch.object(dag_module, "run_snowflake_query")
def test_query_file_annotation_counts(mock_query):
    mock_query.return_value = pd.DataFrame({"number_of_files": [8], "annotated_files": [6]})

    counts = _callable("query_file_annotation_counts")(params=PARAMS)

    assert counts == {"number_of_files": 8, "annotated_files": 6}


@patch.object(dag_module, "build_dag_provenance")
@patch.object(dag_module, "replace_rows")
@patch.object(dag_module, "SynapseHook")
def test_export_metrics_replaces_rows_and_records_provenance(mock_hook, mock_replace, mock_provenance):
    client = mock_hook.return_value.client

    _callable("export_metrics")(
        datasets=[], file_counts={"number_of_files": 0, "annotated_files": 0}, params=PARAMS
    )

    mock_hook.assert_called_once_with("synapse_conn")
    table_id, rows, delete_where, used_client = mock_replace.call_args.args
    assert table_id == "syn200"
    export_date = rows[0]["export_date"]
    assert delete_where == f"export_date = '{export_date}'"
    assert used_client is client

    assert mock_provenance.call_args.kwargs["dag_filename"] == "tdc-portal-metrics-dag.py"
    assert mock_provenance.call_args.kwargs["used"][0].target_id == "syn100"
    mock_provenance.return_value.store.assert_called_once_with(parent="syn200", synapse_client=client)


@patch.object(dag_module, "SynapseHook")
def test_export_metrics_requires_table_id(mock_hook):
    with pytest.raises(ValueError, match="synapse_results_table"):
        _callable("export_metrics")(
            datasets=[], file_counts={"number_of_files": 0, "annotated_files": 0},
            params={**PARAMS, "synapse_results_table": ""},
        )
    mock_hook.assert_not_called()
