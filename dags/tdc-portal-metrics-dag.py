"""TDC Portal Metrics DAG

Exports daily dataset and file metrics for the TDC portal from the Synapse
Data Warehouse (Snowflake) to a Synapse table, as the data source for the
portal's charts.

TDC datasets are the dataset entities in the projects in the scope of the TDC
scope view (`tdc_scope_id`). Dataset annotations are read with the keys in the
`*_key` Params.

Synapse table (`synapse_results_table`), one row per metric per export:

    export_date  DATE
    metric       STRING (50)
    dimension    STRING (250), null for totals
    value        DOUBLE

Metrics:

- datasets_total: number of TDC datasets
- datasets_by_status: datasets per DataStatus, lowercased ("not set" if missing)
- datasets_by_annotation_status: datasets per AnnotationStatus
- datasets_by_format: datasets per Format value (multi-valued, a dataset is
  counted under each of its formats)
- datasets_by_disease: datasets per DiseaseFocus value (multi-valued)
- files_total, files_annotated, files_annotated_pct: files in the datasets and
  how many have at least one annotation

Reruns on the same day replace that day's rows. Materialized view for the
latest export (create one per environment):

    SELECT * FROM <table_id>
    WHERE export_date = (SELECT MAX(export_date) FROM <table_id>)
"""

from datetime import datetime, timezone
from typing import Any, Dict, List

from airflow.sdk import Param, dag, task
from synapseclient.models import UsedEntity

from src.environment import by_environment
from src.provenance import build_dag_provenance
from src.synapse_alerts import synapse_failure_callback
from src.synapse_hook import SynapseHook
from src.tdc_utils import (
    build_datasets_query,
    build_file_annotation_query,
    build_metric_rows,
    datasets_from_dataframe,
    replace_rows,
    run_snowflake_query,
    synapse_id_number,
)

DAG_FILENAME = "tdc-portal-metrics-dag.py"

dag_params = {
    "snowflake_developer_service_conn": Param("SNOWFLAKE_DEVELOPER_SERVICE_RAW_CONN", type="string"),
    "synapse_conn_id": Param("SYNAPSE_ORCA_SERVICE_ACCOUNT_CONN", type="string"),
    # View whose scope is all TDC projects
    # TODO: set once the TDC scope view ID is confirmed
    "tdc_scope_id": Param(by_environment(dev="syn74589195", prod="", type="string")),
    # TODO: set once the tables are created
    "synapse_results_table": Param(by_environment(dev="syn79127918", prod=""), type="string"),
    # Dataset annotation keys, Params while the annotation model is finalized
    "status_key": Param("DataStatus", type="string"),
    "annotation_status_key": Param("AnnotationStatus", type="string"),
    "format_key": Param("Format", type="string"),
    "disease_key": Param("DiseaseFocus", type="string"),
    # Comma-separated Synapse usernames or IDs of DPE/developers to alert on failure
    "dev_user_list": Param(by_environment(dev=None, prod="3485485"), type=["null", "string"]), # DPE service team
    "dev_team_list": Param(by_environment(dev="3622772", prod=None), type=["null", "string"]),
}

dag_config = {
    # Schedule: daily at 18:00 UTC
    "schedule": "0 18 * * *",
    "start_date": datetime(2026, 12, 1),
    "catchup": False,
    "default_args": {
        "retries": 3,
    },
    "tags": ["snowflake", "tdc"],
    "params": dag_params,
}


@dag(
    on_failure_callback=synapse_failure_callback(
        message=(
            "The TDC portal metrics export failed. Check that the tdc_scope_id "
            "view still lists the TDC projects in its scope, and that the "
            "annotation key Params match the dataset annotations."
        )
    ),
    **dag_config,
)
def tdc_portal_metrics() -> None:
    """Export daily TDC portal metrics from Snowflake to a Synapse table."""

    @task
    def query_datasets(**context) -> List[Dict[str, Any]]:
        """Get every TDC dataset with its annotations, failing if there are none."""
        params = context["params"]
        scope_id = synapse_id_number(params["tdc_scope_id"], "tdc_scope_id")
        sql = build_datasets_query(
            scope_id=scope_id,
            status_key=params["status_key"],
            annotation_status_key=params["annotation_status_key"],
            format_key=params["format_key"],
            disease_key=params["disease_key"],
        )
        datasets = datasets_from_dataframe(
            run_snowflake_query(params["snowflake_developer_service_conn"], sql)
        )
        if not datasets:
            raise ValueError(f"No datasets found in the projects in the scope of syn{scope_id}")
        return datasets

    @task
    def query_file_annotation_counts(**context) -> Dict[str, int]:
        """Count the files in the TDC datasets and how many are annotated."""
        params = context["params"]
        scope_id = synapse_id_number(params["tdc_scope_id"], "tdc_scope_id")
        df = run_snowflake_query(
            params["snowflake_developer_service_conn"], build_file_annotation_query(scope_id)
        )
        return {
            "number_of_files": int(df["number_of_files"].iloc[0]),
            "annotated_files": int(df["annotated_files"].iloc[0]),
        }

    @task
    def export_metrics(
        datasets: List[Dict[str, Any]],
        file_counts: Dict[str, int],
        **context,
    ) -> None:
        """Replace today's rows in the metrics table and record provenance."""
        params = context["params"]
        table_id = params["synapse_results_table"]
        synapse_id_number(table_id, "synapse_results_table")
        export_date = datetime.now(timezone.utc).date().isoformat()

        rows = build_metric_rows(export_date, datasets, file_counts)
        client = SynapseHook(params["synapse_conn_id"]).client
        replace_rows(table_id, rows, f"export_date = '{export_date}'", client)
        build_dag_provenance(
            name="TDC portal metrics export",
            description=(
                "Daily TDC dataset and file metrics from "
                "SYNAPSE_DATA_WAREHOUSE.SYNAPSE.NODE_LATEST, for the datasets "
                "in the projects in the scope of the TDC scope view."
            ),
            dag_filename=DAG_FILENAME,
            used=[UsedEntity(target_id=params["tdc_scope_id"])],
        ).store(parent=table_id, synapse_client=client)

    export_metrics(
        datasets=query_datasets(),
        file_counts=query_file_annotation_counts(),
    )


dag = tdc_portal_metrics()

if __name__ == "__main__":
    dag.test()
