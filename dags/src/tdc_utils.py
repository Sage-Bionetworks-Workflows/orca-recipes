"""Snowflake queries and metric builders for the TDC portal metrics DAGs.

Used by:

- tdc-portal-metrics-dag.py (daily dataset and file metrics)
- tdc-portal-page-views-dag.py (monthly GA4 page views)

TDC datasets are the dataset entities in the projects in the scope of a single
Synapse view (the "TDC scope view"). Dataset annotation keys are passed in by
the DAGs as Params so they can change without a code change while the
annotation model is finalized.
"""

import json
import re
from dataclasses import asdict, dataclass
from datetime import date, timedelta
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from synapseclient import Synapse
from synapseclient.models import Table, query

from src.snowflake_utils import query_to_dataframe

NODE_LATEST = "SYNAPSE_DATA_WAREHOUSE.SYNAPSE.NODE_LATEST"
GA4_SCREEN_PAGE_VIEWS = "SAGE.GOOGLE_ANALYTICS_AGGREGATE.SCREEN_PAGE_VIEWS"
SYNAPSE_HOSTNAME = "www.synapse.org"

# Dimension value used when a dataset has no value for an annotation
NOT_SET = "not set"

_SYNAPSE_ID_PATTERN = re.compile(r"^syn(\d+)$")
_ANNOTATION_KEY_PATTERN = re.compile(r"^[A-Za-z0-9_]+$")
_HOSTNAME_PATTERN = re.compile(r"^[A-Za-z0-9.-]+$")
_MONTH_PATTERN = re.compile(r"^\d{4}-\d{2}$")


@dataclass
class MetricRow:
    """One row of the TDC portal metrics table.

    Attributes:
        export_date: Date of the export (YYYY-MM-DD)
        metric: Name of the metric, e.g. "datasets_by_status"
        dimension: Breakdown value, e.g. "data pending", or None for totals
        value: Value of the metric
    """

    export_date: str
    metric: str
    dimension: Optional[str]
    value: Optional[float]


def synapse_id_number(synapse_id: str, param_name: str) -> int:
    """Return the numeric part of a Synapse ID, validating its format.

    Arguments:
        synapse_id (str): Synapse ID such as "syn123"
        param_name (str): Name of the Param it came from, for the error message

    Raises:
        ValueError: If the value is not a Synapse ID

    Returns:
        int: The numeric ID, e.g. 123
    """
    match = _SYNAPSE_ID_PATTERN.match((synapse_id or "").strip())
    if not match:
        raise ValueError(
            f"Param '{param_name}' must be a Synapse ID like 'syn123', got {synapse_id!r}"
        )
    return int(match.group(1))


def validate_annotation_key(key: str) -> str:
    """Validate an annotation key before it is interpolated into SQL.

    Arguments:
        key (str): Annotation key, e.g. "DataStatus"

    Raises:
        ValueError: If the key contains characters other than letters, digits and _

    Returns:
        str: The key
    """
    if not _ANNOTATION_KEY_PATTERN.match(key or ""):
        raise ValueError(f"Invalid annotation key: {key!r}")
    return key


def validate_hostname(hostname: str) -> str:
    """Validate a hostname before it is interpolated into SQL.

    Arguments:
        hostname (str): Hostname, e.g. "namhub.synapse.org"

    Raises:
        ValueError: If the hostname contains unexpected characters

    Returns:
        str: The hostname
    """
    if not _HOSTNAME_PATTERN.match(hostname or ""):
        raise ValueError(f"Invalid hostname: {hostname!r}")
    return hostname


def _tdc_datasets_ctes(scope_id: int) -> str:
    """SQL CTEs listing the TDC projects (project_scope) and their datasets (tdc_datasets)."""
    return f"""
        project_scope AS (
            SELECT DISTINCT s.value::NUMBER AS project_id
            FROM {NODE_LATEST} AS n,
                LATERAL FLATTEN(INPUT => n.scope_ids) AS s
            WHERE n.id = {scope_id}
        ),
        tdc_datasets AS (
            SELECT d.*
            FROM project_scope AS p
            JOIN {NODE_LATEST} AS d
                ON d.project_id = p.project_id
            WHERE d.node_type = 'dataset'
        )"""


def build_datasets_query(
    scope_id: int,
    status_key: str,
    annotation_status_key: str,
    format_key: str,
    disease_key: str,
) -> str:
    """Build the query for every TDC dataset and its annotations.

    Annotation values are returned as JSON arrays because Format and
    DiseaseFocus can hold several values per dataset.

    Arguments:
        scope_id (int): Numeric ID of the TDC scope view
        status_key (str): Annotation key of the data status
        annotation_status_key (str): Annotation key of the annotation status
        format_key (str): Annotation key of the file formats
        disease_key (str): Annotation key of the disease areas

    Returns:
        str: Snowflake SQL returning DATASET_ID, PROJECT_ID, DATA_STATUS,
            ANNOTATION_STATUS, FORMAT and DISEASE columns
    """
    keys = {
        "data_status": status_key,
        "annotation_status": annotation_status_key,
        "format": format_key,
        "disease": disease_key,
    }
    annotation_columns = ",\n".join(
        f'TO_JSON(d.annotations:annotations:"{validate_annotation_key(key)}":value) AS {alias}'
        for alias, key in keys.items()
    )
    return f"""
        WITH {_tdc_datasets_ctes(scope_id)}
        SELECT
            d.id AS dataset_id,
            d.project_id,
            {annotation_columns}
        FROM tdc_datasets AS d
    """


def build_file_annotation_query(scope_id: int) -> str:
    """Build the query counting the files in TDC datasets and how many are annotated.

    Files are the items of the TDC datasets, counted once even if they are in
    several datasets. A file is annotated if it has at least one annotation
    key. Annotations are read from the latest version of each file.

    Arguments:
        scope_id (int): Numeric ID of the TDC scope view

    Returns:
        str: Snowflake SQL returning NUMBER_OF_FILES and ANNOTATED_FILES
    """
    return f"""
        WITH {_tdc_datasets_ctes(scope_id)},
        dataset_files AS (
            SELECT DISTINCT
                TRY_TO_NUMBER(REPLACE(i.value:entityId::STRING, 'syn', '')) AS file_id
            FROM tdc_datasets AS d,
                LATERAL FLATTEN(INPUT => d.items) AS i
        )
        SELECT
            COUNT(*) AS number_of_files,
            COUNT_IF(ARRAY_SIZE(OBJECT_KEYS(f.annotations:annotations)) > 0) AS annotated_files
        FROM dataset_files AS df
        JOIN {NODE_LATEST} AS f
            ON f.id = df.file_id
        WHERE f.node_type = 'file'
    """


def build_page_views_query(
    scope_id: int, portal_hostname: str, start: date, end: date
) -> str:
    """Build the query for monthly page views of the portal and the TDC datasets.

    The first Synapse ID in a page's URL (e.g. "Synapse:syn123" on
    www.synapse.org, "?id=syn123" on the portal) is matched against the TDC
    datasets. Portal rows are kept for every page and grouped by path (query
    string removed) and dataset. www.synapse.org rows are kept only for TDC
    dataset pages and grouped by dataset.

    Arguments:
        scope_id (int): Numeric ID of the TDC scope view
        portal_hostname (str): Hostname of the TDC portal
        start (date): First day of the first month to include
        end (date): First day of the month after the last month to include

    Returns:
        str: Snowflake SQL returning MONTH, HOSTNAME, PAGE_PATH, DATASET_ID
            and VIEWS columns
    """
    portal_hostname = validate_hostname(portal_hostname)
    return f"""
        WITH {_tdc_datasets_ctes(scope_id)},
        page_views AS (
            SELECT
                DATE_TRUNC('month', v.date)::DATE AS month,
                v.hostname,
                SPLIT_PART(v.pagepathplusquerystring, '?', 1) AS page_path,
                TRY_TO_NUMBER(REGEXP_SUBSTR(
                    v.pagepathplusquerystring, 'syn([0-9]+)', 1, 1, 'ie', 1
                )) AS entity_id,
                v.screenpageviews
            FROM {GA4_SCREEN_PAGE_VIEWS} AS v
            WHERE v.hostname IN ('{portal_hostname}', '{SYNAPSE_HOSTNAME}')
                AND v.date >= '{start.isoformat()}'
                AND v.date < '{end.isoformat()}'
        )
        SELECT
            pv.month,
            pv.hostname,
            CASE WHEN pv.hostname = '{portal_hostname}' THEN pv.page_path END AS page_path,
            d.id AS dataset_id,
            SUM(pv.screenpageviews) AS views
        FROM page_views AS pv
        LEFT JOIN tdc_datasets AS d
            ON pv.entity_id = d.id
        WHERE pv.hostname = '{portal_hostname}' OR d.id IS NOT NULL
        GROUP BY 1, 2, 3, 4
    """


def run_snowflake_query(conn_id: str, sql: str) -> pd.DataFrame:
    """Run a query on Snowflake and return the results with lowercase columns.

    Arguments:
        conn_id (str): Airflow connection ID for Snowflake
        sql (str): Query to run

    Returns:
        pd.DataFrame: The query results
    """
    with SnowflakeHook(conn_id).get_conn() as conn:
        df = query_to_dataframe(sql, conn=conn)
    df.columns = [column.lower() for column in df.columns]
    return df


def parse_annotation_values(raw: Any) -> List[str]:
    """Parse an annotation value array returned by Snowflake.

    Arguments:
        raw (Any): JSON array string (from TO_JSON), list, or None

    Returns:
        List[str]: Non-empty, stripped values; empty if the annotation is not set
    """
    if raw is None or (isinstance(raw, float) and pd.isna(raw)):
        return []
    values = json.loads(raw) if isinstance(raw, str) else raw
    if values is None:
        return []
    if not isinstance(values, list):
        values = [values]
    return [str(v).strip() for v in values if v is not None and str(v).strip()]


def datasets_from_dataframe(df: pd.DataFrame) -> List[Dict[str, Any]]:
    """Convert the datasets query results into JSON-serializable dicts.

    Arguments:
        df (pd.DataFrame): Results of build_datasets_query

    Returns:
        List[Dict[str, Any]]: One dict per dataset with list-valued annotations
    """
    return [
        {
            "dataset_id": int(row["dataset_id"]),
            "project_id": int(row["project_id"]),
            "data_status": parse_annotation_values(row["data_status"]),
            "annotation_status": parse_annotation_values(row["annotation_status"]),
            "format": parse_annotation_values(row["format"]),
            "disease": parse_annotation_values(row["disease"]),
        }
        for _, row in df.iterrows()
    ]


def _count_rows(
    export_date: str, metric: str, values: List[str]
) -> List[MetricRow]:
    """Count occurrences of each value, sorted by value, as metric rows."""
    counts = pd.Series(values, dtype="object").value_counts()
    return [
        MetricRow(export_date, metric, dimension, float(count))
        for dimension, count in sorted(counts.items())
    ]


def build_metric_rows(
    export_date: str,
    datasets: List[Dict[str, Any]],
    file_counts: Dict[str, int],
) -> List[Dict[str, Any]]:
    """Build the rows of the TDC portal metrics table for one export.

    Single-valued annotations (data status, annotation status) count each
    dataset once, using "not set" when missing; data status is lowercased.
    Multi-valued annotations (format, disease) are expanded, so a dataset with
    two values is counted under both.

    Arguments:
        export_date (str): Date of the export (YYYY-MM-DD)
        datasets (List[Dict[str, Any]]): Output of datasets_from_dataframe
        file_counts (Dict[str, int]): "number_of_files" and "annotated_files"

    Returns:
        List[Dict[str, Any]]: Metric rows as dicts (see MetricRow)
    """
    rows = [MetricRow(export_date, "datasets_total", None, float(len(datasets)))]
    rows += _count_rows(
        export_date,
        "datasets_by_status",
        [(d["data_status"] or [NOT_SET])[0].lower() for d in datasets],
    )
    rows += _count_rows(
        export_date,
        "datasets_by_annotation_status",
        [(d["annotation_status"] or [NOT_SET])[0] for d in datasets],
    )
    rows += _count_rows(
        export_date,
        "datasets_by_format",
        [value for d in datasets for value in sorted(set(d["format"]))],
    )
    rows += _count_rows(
        export_date,
        "datasets_by_disease",
        [value for d in datasets for value in sorted(set(d["disease"]))],
    )

    number_of_files = int(file_counts["number_of_files"])
    annotated_files = int(file_counts["annotated_files"])
    percent_annotated = (
        round(100.0 * annotated_files / number_of_files, 2) if number_of_files else None
    )
    rows += [
        MetricRow(export_date, "files_total", None, float(number_of_files)),
        MetricRow(export_date, "files_annotated", None, float(annotated_files)),
        MetricRow(export_date, "files_annotated_pct", None, percent_annotated),
    ]
    return [asdict(row) for row in rows]


def page_views_from_dataframe(df: pd.DataFrame) -> List[Dict[str, Any]]:
    """Convert the page views query results into JSON-serializable dicts.

    Arguments:
        df (pd.DataFrame): Results of build_page_views_query

    Returns:
        List[Dict[str, Any]]: One dict per (month, page) with dataset_id as "synN"
    """
    rows = []
    for _, row in df.iterrows():
        dataset_id = row["dataset_id"]
        page_path = row["page_path"]
        rows.append(
            {
                "month": pd.Timestamp(row["month"]).date().isoformat(),
                "hostname": row["hostname"],
                "page_path": None if pd.isna(page_path) else page_path,
                "dataset_id": None if pd.isna(dataset_id) else f"syn{int(dataset_id)}",
                "views": int(row["views"]),
            }
        )
    return rows


def month_window(start_month: str, today: date) -> Tuple[date, date]:
    """Return the months to export as [start, end), ending at the current month.

    Arguments:
        start_month (str): First month to export as YYYY-MM, or "" for only
            the last completed month
        today (date): Date of the run

    Raises:
        ValueError: If start_month is malformed or not a completed month

    Returns:
        Tuple[date, date]: First day of the first month, and first day of the
            current month (exclusive)
    """
    end = today.replace(day=1)
    if not start_month:
        return (end - timedelta(days=1)).replace(day=1), end
    if not _MONTH_PATTERN.match(start_month):
        raise ValueError(f"start_month must be YYYY-MM, got {start_month!r}")
    start = date(int(start_month[:4]), int(start_month[5:]), 1)
    if start >= end:
        raise ValueError(
            f"start_month {start_month} must be before the current month {end:%Y-%m}"
        )
    return start, end


def replace_rows(
    table_id: str,
    rows: List[Dict[str, Any]],
    delete_where: str,
    synapse_client: Synapse,
) -> None:
    """Delete the rows matching a condition from a Synapse table, then insert rows.

    Makes reruns idempotent: rows from an earlier run for the same export date
    or month are removed before the new rows are stored.

    Arguments:
        table_id (str): Synapse ID of the table
        rows (List[Dict[str, Any]]): Rows to insert, keyed by column name
        delete_where (str): Synapse SQL condition selecting the rows to replace
        synapse_client (Synapse): Authenticated Synapse client
    """
    select_rows = f"SELECT ROW_ID, ROW_VERSION FROM {table_id} WHERE {delete_where}"
    existing = query(query=select_rows, synapse_client=synapse_client)
    table = Table(id=table_id)
    if not existing.empty:
        table.delete_rows(query=select_rows, synapse_client=synapse_client)
    if rows:
        table.store_rows(values=pd.DataFrame(rows), synapse_client=synapse_client)
