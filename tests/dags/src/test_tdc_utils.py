"""Unit tests for the TDC portal metrics helpers (dags/src/tdc_utils.py)."""

import json
from datetime import date
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from src import tdc_utils
from src.tdc_utils import NOT_SET


def _dataset(status=None, annotation_status=None, formats=None, diseases=None):
    return {
        "dataset_id": 1,
        "project_id": 10,
        "data_status": [status] if status else [],
        "annotation_status": [annotation_status] if annotation_status else [],
        "format": formats or [],
        "disease": diseases or [],
    }


def _metric(rows, metric, dimension=None):
    matches = [r["value"] for r in rows if r["metric"] == metric and r["dimension"] == dimension]
    assert len(matches) == 1, f"expected one {metric}/{dimension} row, got {matches}"
    return matches[0]


class TestValidation:
    def test_synapse_id_number(self):
        assert tdc_utils.synapse_id_number(" syn123 ", "p") == 123

    @pytest.mark.parametrize("value", ["", "123", "syn", "syn12; DROP", None])
    def test_synapse_id_number_rejects_invalid(self, value):
        with pytest.raises(ValueError, match="tdc_scope_id"):
            tdc_utils.synapse_id_number(value, "tdc_scope_id")

    @pytest.mark.parametrize("key", ["", "Data Status", 'x":value', "a-b"])
    def test_annotation_key_rejects_invalid(self, key):
        with pytest.raises(ValueError):
            tdc_utils.validate_annotation_key(key)

    @pytest.mark.parametrize("hostname", ["", "a.org'; --", "a org"])
    def test_hostname_rejects_invalid(self, hostname):
        with pytest.raises(ValueError):
            tdc_utils.validate_hostname(hostname)


class TestQueries:
    def test_datasets_query_uses_scope_and_annotation_keys(self):
        sql = tdc_utils.build_datasets_query(123, "DataStatus", "AnnotationStatus", "Format", "DiseaseFocus")
        assert "n.id = 123" in sql
        assert "d.node_type = 'dataset'" in sql
        for key in ["DataStatus", "AnnotationStatus", "Format", "DiseaseFocus"]:
            assert f'annotations:annotations:"{key}":value' in sql

    def test_datasets_query_rejects_bad_key(self):
        with pytest.raises(ValueError):
            tdc_utils.build_datasets_query(1, "ok", "ok", "bad key", "ok")

    def test_file_annotation_query_reads_dataset_items(self):
        sql = tdc_utils.build_file_annotation_query(123)
        assert "n.id = 123" in sql
        assert "LATERAL FLATTEN(INPUT => d.items)" in sql

    def test_page_views_query_filters_months_and_hosts(self):
        sql = tdc_utils.build_page_views_query(123, "namhub.synapse.org", date(2026, 1, 1), date(2026, 3, 1))
        assert "v.date >= '2026-01-01'" in sql
        assert "v.date < '2026-03-01'" in sql
        assert "v.hostname IN ('namhub.synapse.org', 'www.synapse.org')" in sql
        assert "pv.hostname = 'namhub.synapse.org' OR d.id IS NOT NULL" in sql

    def test_page_views_query_rejects_bad_hostname(self):
        with pytest.raises(ValueError):
            tdc_utils.build_page_views_query(1, "x'; --", date(2026, 1, 1), date(2026, 2, 1))


class TestParseAnnotationValues:
    @pytest.mark.parametrize(
        "raw, expected",
        [
            (None, []),
            (float("nan"), []),
            ("null", []),
            (json.dumps(["fastq", " bam ", ""]), ["fastq", "bam"]),
            (json.dumps("tsv"), ["tsv"]),
            (["h5ad"], ["h5ad"]),
        ],
    )
    def test_parse(self, raw, expected):
        assert tdc_utils.parse_annotation_values(raw) == expected

    def test_datasets_from_dataframe(self):
        df = pd.DataFrame(
            [{
                "dataset_id": 1, "project_id": 10,
                "data_status": '["data pending"]', "annotation_status": None,
                "format": '["fastq","bam"]', "disease": '["Neurology"]',
            }]
        )
        assert tdc_utils.datasets_from_dataframe(df) == [
            {
                "dataset_id": 1, "project_id": 10,
                "data_status": ["data pending"], "annotation_status": [],
                "format": ["fastq", "bam"], "disease": ["Neurology"],
            }
        ]


class TestBuildMetricRows:
    def setup_method(self):
        datasets = [
            _dataset("data fully available", "annotation complete", ["fastq", "bam"], ["Neurology"]),
            _dataset("Data Fully Available", "annotation complete", ["fastq", "fastq"], ["Neurology", "Leukemia"]),
            _dataset("data under embargo"),
            _dataset("data pending", "annotation not started", ["tsv"]),
            _dataset(),
        ]
        self.rows = tdc_utils.build_metric_rows(
            "2026-12-10", datasets, {"number_of_files": 8, "annotated_files": 6}
        )

    def test_every_row_has_export_date(self):
        assert {r["export_date"] for r in self.rows} == {"2026-12-10"}

    def test_datasets_total(self):
        assert _metric(self.rows, "datasets_total") == 5

    def test_datasets_by_status_lowercases_and_marks_missing(self):
        assert _metric(self.rows, "datasets_by_status", "data fully available") == 2
        assert _metric(self.rows, "datasets_by_status", "data under embargo") == 1
        assert _metric(self.rows, "datasets_by_status", "data pending") == 1
        assert _metric(self.rows, "datasets_by_status", NOT_SET) == 1

    def test_annotation_status(self):
        assert _metric(self.rows, "datasets_by_annotation_status", "annotation complete") == 2
        assert _metric(self.rows, "datasets_by_annotation_status", NOT_SET) == 2

    def test_multi_valued_annotations_are_expanded_once_per_dataset(self):
        assert _metric(self.rows, "datasets_by_format", "fastq") == 2
        assert _metric(self.rows, "datasets_by_format", "bam") == 1
        assert _metric(self.rows, "datasets_by_disease", "Neurology") == 2
        assert _metric(self.rows, "datasets_by_disease", "Leukemia") == 1

    def test_file_metrics(self):
        assert _metric(self.rows, "files_total") == 8
        assert _metric(self.rows, "files_annotated") == 6
        assert _metric(self.rows, "files_annotated_pct") == 75.0

    def test_percent_annotated_is_null_without_files(self):
        rows = tdc_utils.build_metric_rows("2026-12-10", [], {"number_of_files": 0, "annotated_files": 0})
        assert _metric(rows, "files_annotated_pct") is None


def test_page_views_from_dataframe():
    df = pd.DataFrame(
        [
            {"month": pd.Timestamp("2026-11-01"), "hostname": "namhub.synapse.org",
             "page_path": "/Explore", "dataset_id": None, "views": 12},
            {"month": pd.Timestamp("2026-11-01"), "hostname": "www.synapse.org",
             "page_path": None, "dataset_id": 123.0, "views": 5},
        ]
    )
    assert tdc_utils.page_views_from_dataframe(df) == [
        {"month": "2026-11-01", "hostname": "namhub.synapse.org",
         "page_path": "/Explore", "dataset_id": None, "views": 12},
        {"month": "2026-11-01", "hostname": "www.synapse.org",
         "page_path": None, "dataset_id": "syn123", "views": 5},
    ]


class TestMonthWindow:
    @pytest.mark.parametrize(
        "today, expected",
        [
            (date(2026, 12, 3), (date(2026, 11, 1), date(2026, 12, 1))),
            (date(2027, 1, 3), (date(2026, 12, 1), date(2027, 1, 1))),
        ],
    )
    def test_default_is_last_completed_month(self, today, expected):
        assert tdc_utils.month_window("", today) == expected

    def test_backfill_from_start_month(self):
        assert tdc_utils.month_window("2025-01", date(2026, 12, 3)) == (date(2025, 1, 1), date(2026, 12, 1))

    @pytest.mark.parametrize("start_month", ["2025-1", "2025/01", "2026-12", "2027-01"])
    def test_invalid_start_month(self, start_month):
        with pytest.raises(ValueError):
            tdc_utils.month_window(start_month, date(2026, 12, 3))


class TestReplaceRows:
    @patch.object(tdc_utils, "Table")
    @patch.object(tdc_utils, "query")
    def test_deletes_existing_rows_then_stores(self, mock_query, mock_table):
        mock_query.return_value = pd.DataFrame({"ROW_ID": [1], "ROW_VERSION": [1]})
        client = MagicMock()

        tdc_utils.replace_rows("syn1", [{"a": 1}], "export_date = '2026-12-10'", client)

        select = "SELECT ROW_ID, ROW_VERSION FROM syn1 WHERE export_date = '2026-12-10'"
        mock_query.assert_called_once_with(query=select, synapse_client=client)
        table = mock_table.return_value
        table.delete_rows.assert_called_once_with(query=select, synapse_client=client)
        assert table.store_rows.call_args.kwargs["values"].to_dict("records") == [{"a": 1}]

    @patch.object(tdc_utils, "Table")
    @patch.object(tdc_utils, "query")
    def test_skips_delete_when_nothing_matches(self, mock_query, mock_table):
        mock_query.return_value = pd.DataFrame(columns=["ROW_ID", "ROW_VERSION"])

        tdc_utils.replace_rows("syn1", [{"a": 1}], "x = 1", MagicMock())

        mock_table.return_value.delete_rows.assert_not_called()
        mock_table.return_value.store_rows.assert_called_once()


@patch.object(tdc_utils, "query_to_dataframe")
@patch.object(tdc_utils, "SnowflakeHook")
def test_run_snowflake_query_lowercases_columns(mock_hook, mock_query):
    mock_query.return_value = pd.DataFrame({"DATASET_ID": [1]})

    df = tdc_utils.run_snowflake_query("conn", "SELECT 1")

    mock_hook.assert_called_once_with("conn")
    conn = mock_hook.return_value.get_conn.return_value.__enter__.return_value
    mock_query.assert_called_once_with("SELECT 1", conn=conn)
    assert list(df.columns) == ["dataset_id"]
