"""TDC Portal Page Views DAG

Exports monthly GA4 page views for the TDC portal and the TDC dataset pages on
www.synapse.org from Snowflake to a Synapse table.

Runs on the 3rd of each month (allowing for GA4 lag) and exports the month that
just ended. To load history, trigger it manually with `start_month` (YYYY-MM):
every completed month from then on is exported.

Synapse table (`synapse_results_table`), one row per month per page:

    month       DATE
    hostname    STRING (100)
    page_path   STRING (1000), portal rows only, query string removed
    dataset_id  ENTITYID, null if the page is not a TDC dataset page
    views       INTEGER

A page belongs to a TDC dataset when the first Synapse ID in its URL is the
dataset (e.g. "Synapse:syn123" on www.synapse.org, "?id=syn123" on the
portal). Every portal page is exported; www.synapse.org pages only if they are
TDC dataset pages. Reruns replace the rows of the months they export.
"""

from datetime import datetime, timezone

from airflow.sdk import Param, dag, task
from synapseclient.models import UsedEntity

from src.environment import by_environment
from src.provenance import build_dag_provenance
from src.synapse_alerts import synapse_failure_callback
from src.synapse_hook import SynapseHook
from src.tdc_utils import (
    build_page_views_query,
    month_window,
    page_views_from_dataframe,
    replace_rows,
    run_snowflake_query,
    synapse_id_number,
)

DAG_FILENAME = "tdc-portal-page-views-dag.py"

dag_params = {
    "snowflake_developer_service_conn": Param("SNOWFLAKE_DEVELOPER_SERVICE_RAW_CONN", type="string"),
    "synapse_conn_id": Param("SYNAPSE_ORCA_SERVICE_ACCOUNT_CONN", type="string"),
    # View whose scope is all TDC projects
    # TODO: set once the TDC scope view ID is confirmed
    "tdc_scope_id": Param(by_environment(dev="syn74589195", prod=""), type="string"),
    # TODO: set once the tables are created
    "synapse_results_table": Param(by_environment(dev="syn79127919", prod=""), type="string"),
    "portal_hostname": Param("namhub.synapse.org", type="string"),
    # First month to export as YYYY-MM; empty exports only the last completed month
    "start_month": Param("", type="string"),
    # Comma-separated Synapse usernames or IDs of DPE/developers to alert on failure
    "dev_user_list": Param(by_environment(dev=None, prod="3485485"), type=["null", "string"]), # DPE service team
    "dev_team_list": Param(by_environment(dev="3622772", prod=None), type=["null", "string"]),
}

dag_config = {
    # 3rd of every month at midnight
    "schedule": "0 0 3 * *",
    "start_date": datetime(2026, 12, 1),
    "catchup": False,
    "default_args": {
        "retries": 3,
    },
    "tags": ["snowflake", "tdc", "ga4"],
    "params": dag_params,
}


@dag(
    on_failure_callback=synapse_failure_callback(
        message=(
            "The TDC portal page views export failed. Check that "
            "sage.google_analytics_aggregate.screen_page_views has data for "
            "the exported months."
        )
    ),
    **dag_config,
)
def tdc_portal_page_views() -> None:
    """Export monthly TDC page views from Snowflake to a Synapse table."""

    @task
    def export_page_views(**context) -> None:
        """Replace the exported months' rows in the page views table."""
        params = context["params"]
        table_id = params["synapse_results_table"]
        synapse_id_number(table_id, "synapse_results_table")
        start, end = month_window(
            params["start_month"], datetime.now(timezone.utc).date()
        )

        sql = build_page_views_query(
            scope_id=synapse_id_number(params["tdc_scope_id"], "tdc_scope_id"),
            portal_hostname=params["portal_hostname"],
            start=start,
            end=end,
        )
        rows = page_views_from_dataframe(
            run_snowflake_query(params["snowflake_developer_service_conn"], sql)
        )
        if not rows:
            raise ValueError(f"No page views found from {start} to {end}")

        client = SynapseHook(params["synapse_conn_id"]).client
        # "month" is a Synapse SQL keyword, so the column name must be quoted
        replace_rows(
            table_id,
            rows,
            f"\"month\" >= '{start.isoformat()}' AND \"month\" < '{end.isoformat()}'",
            client,
        )
        build_dag_provenance(
            name="TDC portal page views export",
            description=(
                "Monthly GA4 page views of the TDC portal and TDC datasets from "
                "sage.google_analytics_aggregate.screen_page_views."
            ),
            dag_filename=DAG_FILENAME,
            used=[UsedEntity(target_id=params["tdc_scope_id"])],
        ).store(parent=table_id, synapse_client=client)

    export_page_views()


dag = tdc_portal_page_views()

if __name__ == "__main__":
    dag.test()
