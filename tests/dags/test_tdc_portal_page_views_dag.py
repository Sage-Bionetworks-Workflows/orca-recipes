"""Tests for dags/tdc-portal-page-views-dag.py."""

import importlib
from datetime import date
from unittest.mock import patch

import pandas as pd
import pytest

# The module's filename has hyphens, so it can't be reached with a normal
# dotted import - load it by its exact filename instead.
dag_module = importlib.import_module("tdc-portal-page-views-dag")
dag = dag_module.dag

PARAMS = {
    "snowflake_developer_service_conn": "snowflake_conn",
    "synapse_conn_id": "synapse_conn",
    "tdc_scope_id": "syn100",
    "synapse_results_table": "syn300",
    "portal_hostname": "namhub.synapse.org",
    "start_month": "",
}

PAGE_VIEWS = pd.DataFrame(
    [{"month": pd.Timestamp("2026-11-01"), "hostname": "www.synapse.org",
      "page_path": None, "dataset_id": 123, "views": 5}]
)


def _export_page_views():
    return dag.get_task("export_page_views").python_callable


def test_dag_structure():
    assert dag.task_ids == ["export_page_views"]
    assert dag.catchup is False
    assert "tdc" in dag.tags


@patch.object(dag_module, "month_window", return_value=(date(2026, 11, 1), date(2026, 12, 1)))
@patch.object(dag_module, "build_dag_provenance")
@patch.object(dag_module, "replace_rows")
@patch.object(dag_module, "SynapseHook")
@patch.object(dag_module, "run_snowflake_query", return_value=PAGE_VIEWS)
def test_export_page_views_replaces_exported_months(
    mock_query, mock_hook, mock_replace, mock_provenance, mock_window
):
    client = mock_hook.return_value.client

    _export_page_views()(params=PARAMS)

    assert mock_window.call_args.args[0] == ""
    conn_id, sql = mock_query.call_args.args
    assert conn_id == "snowflake_conn"
    assert "v.date >= '2026-11-01'" in sql
    table_id, rows, delete_where, used_client = mock_replace.call_args.args
    assert table_id == "syn300"
    assert rows[0]["dataset_id"] == "syn123"
    assert delete_where == "\"month\" >= '2026-11-01' AND \"month\" < '2026-12-01'"
    assert used_client is client

    assert mock_provenance.call_args.kwargs["dag_filename"] == "tdc-portal-page-views-dag.py"
    mock_provenance.return_value.store.assert_called_once_with(parent="syn300", synapse_client=client)


@patch.object(dag_module, "replace_rows")
@patch.object(dag_module, "SynapseHook")
@patch.object(dag_module, "run_snowflake_query", return_value=PAGE_VIEWS.iloc[0:0])
def test_export_page_views_fails_without_rows(mock_query, mock_hook, mock_replace):
    with pytest.raises(ValueError, match="No page views"):
        _export_page_views()(params=PARAMS)
    mock_replace.assert_not_called()


def test_export_page_views_rejects_bad_start_month():
    with pytest.raises(ValueError, match="start_month"):
        _export_page_views()(params={**PARAMS, "start_month": "2025/01"})
