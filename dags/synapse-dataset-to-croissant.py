"""
This DAG interacts with a few different services to accomplish the following:

- (Synapse, Unauthenticated) Given list of dataset collections query Synapse to retrieve Anonymously accessible datasets
- (Synapse, Unauthenticated) For each dataset in the dataset collections, query Synapse Anonymously to retrieve metadata about each dataset
- (Synapse, Unauthenticated) For each Anonymously accessible dataset, query Synapse Anonymously to retrieve the files attached to the dataset
- (Snowflake, Authenticated) For each file which is not Anonymously downloadable, query Snowflake to retrieve the content_md5 (Authenticated calls to the datawarehouse)
- (S3, Authenticated) For each dataset push an object a public S3 bucket in the `org-sagebase-dpe-prod` AWS account
- (Synapse, Authenticated) For each dataset query a Synapse table which contains links to the S3 object
- (Synapse, Authenticated) Delete rows from the Synapse table which are not in a dataset collection
- (Synapse, Authenticated) For each dataset push a link for the S3 object to a Synapse table via the authenticated Synapse client
- (S3, Authenticated) Delete S3 objects from the S3 bucket which are not in a dataset collection


To add more datasets to be processed by this dag:
Simply add the dataset collections to the `dataset_collections` parameter in the DAG to
run this process for the given dataset collections.


For each dataset in the dataset collections, it queries the dataset in Synapse and
pushes the results to a Croissant file in S3. The S3 bucket is stored in the
`org-sagebase-dpe-prod` AWS account. That S3 bucket is deployed to AWS through the code
in this PR: https://github.com/Sage-Bionetworks-Workflows/eks-stack/pull/57 .

Additional note on the pushing to S3. The S3 hook (`S3Hook(aws_conn_id=None)`) uses the
default AWS credential chain: your SSO profile (`AWS_PROFILE`) when run locally, and the
environment's execution role on MWAA. Those credentials need PutObject, GetObject,
DeleteObject, and ListBucket permissions on the S3 bucket.

The DAG sends its own traces and logs to SigNoz over OTLP with the OpenTelemetry SDK,
authenticated with the `SIGNOZ_INGESTION_KEY` Airflow Variable. This does not depend on
Airflow's built-in OpenTelemetry integration, so it needs no Airflow configuration.

DAG Parameters:
- Review the DAG Parameters under the `@dag` decorated function

Running locally (`python dags/synapse-dataset-to-croissant.py`):
Follow the README's local development steps, which cover AWS credentials and the Airflow secrets backend:
https://github.com/Sage-Bionetworks-Workflows/orca-recipes/blob/main/README.md#local-development

This DAG also needs one setting of its own, in the same terminal:

    export AIRFLOW__CORE__MAX_MAP_LENGTH=2000

It maps tasks over every dataset in the collection, which is now longer than Airflow's
default `max_map_length` of 1024 (1277 datasets at the time of writing). Without the
export, a local run fails with `UnmappableXComLengthPushed: unmappable return value
length: 1277 > 1024`.

TODO: Revisit once https://github.com/Sage-Bionetworks-Workflows/eks-stack/pull/90 is
deployed to prod. It raises the deployed limit from 1024 to 8192 but is held up by the
ongoing migration work. A local run uses its own Airflow config rather than the
deployed one, so check whether this export is still needed locally at that point.

The script checks credentials and secrets first and stops with a message if any is
missing or expired.
"""

import json
import os
import re
import tempfile
from datetime import datetime
from io import BytesIO
from logging import NOTSET, Logger, LogRecord, getLogger
from types import MethodType
from typing import Any, Dict, List
from urllib.parse import quote_plus
import resource
import psutil
import logging


from airflow.sdk import Param, Variable, dag, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from opentelemetry import context as otel_context
from opentelemetry import trace
from opentelemetry._logs import set_logger_provider
from opentelemetry.exporter.otlp.proto.http._log_exporter import \
    OTLPLogExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import \
    OTLPSpanExporter
from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.resources import (DEPLOYMENT_ENVIRONMENT, SERVICE_NAME,
                                         SERVICE_VERSION, Resource)
from opentelemetry.sdk.trace import Tracer, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.trace.propagation.tracecontext import \
    TraceContextTextMapPropagator
from pandas import DataFrame
from synapseclient import Entity, Synapse, Table
from synapseclient.core.exceptions import (SynapseAuthenticationError,
                                           SynapseHTTPError)
from synapseclient.core.retry import with_retry
from synapseclient.models import File
from src.croissant_utils import build_croissant_metadata, FileSummary
from src.environment import ENVIRONMENT, by_environment
from src.synapse_alerts import synapse_failure_callback
from src.synapse_hook import SynapseHook
from src.utils import validate_aws_credentials, validate_required_secrets

logging.getLogger("snowflake.connector").setLevel(logging.WARNING)

def log_memory(files_loaded: int) -> None:
    """Log this task's memory, so a run can be compared before and after a change."""
    rss = psutil.Process().memory_info().rss / 1024**2
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024  # KB on Linux
    otel_logger.info(f"Loaded {files_loaded} files; RSS {rss:.0f} MB; peak {peak:.0f} MB")


dag_params = {
    "snowflake_developer_service_conn": Param("SNOWFLAKE_DEVELOPER_SERVICE_RAW_CONN", type="string"),
    "synapse_conn_id": Param("SYNAPSE_ORCA_SERVICE_ACCOUNT_CONN", type="string"),
    # Synapse table holding the links to the croissant files in S3
    "synapse_table_for_croissant_links": Param(by_environment(dev="syn77524795", prod="syn65903895"), type="string"),
    # S3 bucket the croissant files are written to. The prod bucket is public
    "bucket_name": Param(by_environment(dev="synapse-croissant-metadata-dev", prod="synapse-croissant-metadata"), type="string"),
    "dataset_collections": Param(["syn50913342", "syn68939725", "syn71493541", "syn74529385", "syn77025587"], type="array"),
    "push_results_to_s3": Param(True, type="boolean"),
    "push_links_to_synapse": Param(True, type="boolean"),
    "delete_out_of_date_from_s3": Param(True, type="boolean"),
    "delete_out_of_date_from_synapse": Param(True, type="boolean"),
    "dataset_collections_for_cleanup": Param(["syn50913342", "syn68939725", "syn71493541", "syn74529385", "syn77025587"], type="array"),
    # Emailed when any task fails. Comma-separated Synapse usernames/IDs (dev_user_list)
    # and team IDs (dev_team_list). Dev alerts the Orca airflow DAGs testing team
    # (3622772); prod alerts users. At least one list must be set in each environment.
    # Unused lists are None (nullable) so the trigger form doesn't flag them as required.
    "dev_user_list": Param(by_environment(dev=None, prod="3485485"), type=["null", "string"]), # DPE service team
    "dev_team_list": Param(by_environment(dev="3622772", prod=None), type=["null", "string"]),
}

dag_config = {
    # Every Monday at 02:00 UTC, two hours after save_minimal_jsonld_to_s3 (00:00 UTC),
    # so the two DAGs don't share a worker. Running together has OOM-killed tasks.
    "schedule": "0 2 * * 1",
    "start_date": datetime(2025, 2, 1),
    "catchup": False,
    "max_active_tasks": 4,
    "default_args": {
        "retries": 3,
    },
    "tags": ["snowflake"],
    "params": dag_params,
}

tracer = trace.get_tracer(__name__)

REGION_NAME = "us-east-1"
MY_SERVICE_VERSION = "1.0.0"
MY_SERVICE_NAME = "airflow-synapse-dataset-to-croissant"
# Used to set `deployment.environment` in the telemetry data.
# Since tracing and logging is getting set up outside of the DAG, we need to set
# the deployment environment here.
MY_DEPLOYMENT_ENVIRONMENT = ENVIRONMENT

# Regular expression to match `_{dataset_id}.{dataset_version}_`
DATASET_ID_VERSION_PATTERN = r"_syn\d+\.\d+_"

# Regular expression to match `_datasetCollection_{dataset_collection}_`
DATASET_COLLECTION_PATTERN = r"_datasetCollection_syn\d+_"


def set_up_tracing() -> Tracer:
    """
    Set up the opentelemetry tracing library to export telemetry data via a BatchSpanProcessor.

    The following environment variables are used to configure the service:
    - SERVICE_NAME: The name of the service.
    - DEPLOYMENT_ENVIRONMENT: The environment in which the service is running.
    - MY_SERVICE_VERSION: The version of the service.


    These attributes are used by the OTLP exporter to tag the telemetry data. They
    should be set to something that uniquely identifies the code that is producing this
    data. Within the telemetry backend these attributes will be used to filter and
    group the data.
    """
    service_name = os.environ.get("SERVICE_NAME", MY_SERVICE_NAME)
    deployment_environment = os.environ.get(
        "DEPLOYMENT_ENVIRONMENT", MY_DEPLOYMENT_ENVIRONMENT)
    service_version = os.environ.get("MY_SERVICE_VERSION", MY_SERVICE_VERSION)

    trace.set_tracer_provider(
        TracerProvider(
            resource=Resource(
                attributes={
                    SERVICE_NAME: service_name,
                    SERVICE_VERSION: service_version,
                    DEPLOYMENT_ENVIRONMENT: deployment_environment,
                }
            )
        )
    )

    exporter = OTLPSpanExporter(endpoint="https://ingest.us.signoz.cloud:443/v1/traces", headers={
                                "signoz-ingestion-key": Variable.get("SIGNOZ_INGESTION_KEY")})
    trace.get_tracer_provider().add_span_processor(SimpleSpanProcessor(exporter))
    return trace.get_tracer(__name__)


def set_up_logging() -> Logger:
    """
    Set up the opentelemetry logging library to export telemetry data via a BatchLogRecordProcessor.

    The following static variables are used to configure the service:
    - SERVICE_NAME: The name of the service.
    - DEPLOYMENT_ENVIRONMENT: The environment in which the service is running.
    - MY_SERVICE_VERSION: The version of the service.


    These attributes are used by the OTLP exporter to tag the telemetry data. They
    should be set to something that uniquely identifies the code that is producing this
    data. Within the telemetry backend these attributes will be used to filter and
    group the data.
    """
    service_name = os.environ.get("SERVICE_NAME", MY_SERVICE_NAME)
    deployment_environment = os.environ.get(
        "DEPLOYMENT_ENVIRONMENT", MY_DEPLOYMENT_ENVIRONMENT)
    service_version = os.environ.get("MY_SERVICE_VERSION", MY_SERVICE_VERSION)

    resource = Resource.create(
        {
            SERVICE_NAME: service_name,
            SERVICE_VERSION: service_version,
            DEPLOYMENT_ENVIRONMENT: deployment_environment,
        }
    )

    logger_provider = LoggerProvider(resource=resource)
    set_logger_provider(logger_provider=logger_provider)

    exporter = OTLPLogExporter(endpoint="https://ingest.us.signoz.cloud:443/v1/logs", headers={
                               "signoz-ingestion-key": Variable.get("SIGNOZ_INGESTION_KEY")})
    logger_provider.add_log_record_processor(BatchLogRecordProcessor(exporter))

    handler = LoggingHandler(level=NOTSET,
                             logger_provider=logger_provider)
    logger = getLogger()
    logger.addHandler(handler)
    return logger


# When run locally as a script, fail fast with a clear message if the Synapse or
# Snowflake connection or the SigNoz variable can't be resolved. This has to run before
# the two lines below: they read the variable at import time, so a check in the
# __main__ block at the bottom of the file would never be reached.
if __name__ == "__main__":
    # The S3 upload uses ambient AWS credentials (see S3Hook(aws_conn_id=None) below)
    validate_aws_credentials(region_name=REGION_NAME)

    validate_required_secrets(
        connection_ids=[
            dag_params["snowflake_developer_service_conn"].value,
            dag_params["synapse_conn_id"].value,
        ],
        variable_names=["SIGNOZ_INGESTION_KEY"],
    )

otel_tracer = set_up_tracing()
otel_logger = set_up_logging()

# TODO: Remove this on the next > 4.7.0 release of the Synapse Python Client
# This is a temporary hack to include the changes from: https://github.com/Sage-Bionetworks/synapsePythonClient/pull/1188
# The hack is used here because the current SYNPY client does not have an HTTP timeout
# for requests to Synapse. As a result and due to the significant number of HTTP calls that
# occur during the DAG, the DAG can stall and never return due to the requests library.
# https://requests.readthedocs.io/en/latest/user/advanced/#timeouts


def _rest_call_replacement(
    self,
    method,
    uri,
    data,
    endpoint,
    headers,
    retryPolicy,
    requests_session,
    **kwargs,
):
    """
    See original _rest_call method in the Synapse client for more details.
    """
    self.logger.debug(f"Sending {method} request to {uri}")
    uri, headers = self._build_uri_and_headers(
        uri, endpoint=endpoint, headers=headers
    )

    retryPolicy = self._build_retry_policy(retryPolicy)
    requests_session = requests_session or self._requests_session

    auth = kwargs.pop("auth", self.credentials)
    requests_method_fn = getattr(requests_session, method)
    response = with_retry(
        lambda: requests_method_fn(
            uri,
            data=data,
            headers=headers,
            auth=auth,
            timeout=70,
            **kwargs,
        ),
        verbose=self.debug,
        **retryPolicy,
    )
    self._handle_synapse_http_error(response)
    return response


def drop_anonymous_credentials_warning(record: LogRecord) -> bool:
    """
    Logging filter that drops synapseclient's "You have not provided valid
    credentials" warning.

    synapseclient logs it for every file with an unmet access requirement that is
    fetched without logging in. The client here is anonymous on purpose, and the
    file's metadata is still returned, so the warning is noise.

    Arguments:
        record: The log record to check.

    Returns:
        False for the anonymous credentials warning, True for any other record.
    """
    return "You have not provided valid credentials" not in record.getMessage()


def create_syn_client() -> Synapse:
    """
    Create a Synapse client that can be used to query Synapse.

    Returns:
        The Synapse client.
    """
    syn_client: Synapse = Synapse(skip_checks=True)
    syn_client._rest_call = MethodType(_rest_call_replacement, syn_client)
    # The logger is shared by every client; addFilter skips a filter it already has
    syn_client.logger.addFilter(drop_anonymous_credentials_warning)
    assert syn_client.credentials is None, "Synapse client is not logged out"
    return syn_client


def get_file_summaries_and_annotation_keys(
    synapse_files: list[dict[str, str]], syn_client: Synapse
) -> tuple[list[FileSummary], set[str]]:
    """
    Fetch each file from Synapse and keep only what the croissant file needs: a
    `FileSummary` per file and the annotation keys across all files.

    This avoids running out of memory on large datasets. Each `File` object
    holds about 30 KB (mostly its annotations), so keeping all ~8,000 files of
    the largest dataset used hundreds of MB. A `FileSummary` is under 1 KB.

    Arguments:
        synapse_files: The files to fetch, each a dict with `file_id` and
            `file_version`.
        syn_client: The anonymous Synapse client to fetch the files with.

    Returns:
        A tuple of:
        - One `FileSummary` for each file that could be fetched. Files that are
          not found or not anonymously accessible are skipped with a warning.
        - The set of annotation keys found across all of those files.
    """
    file_metadata: List[FileSummary] = []
    annotation_keys = set()
    for synapse_file in synapse_files:
        try:
            file_instance = File(id=synapse_file.get(
                "file_id"), version_number=synapse_file.get("file_version"), download_file=False).get(synapse_client=syn_client)
            annotation_keys.update(file_instance.annotations)
            file_metadata.append(FileSummary(
                id=file_instance.id,
                version_number=file_instance.version_number,
                name=file_instance.name,
                description=file_instance.description,
                file_name=file_instance.file_handle.file_name if file_instance.file_handle else None,
            ))
            if len(file_metadata) % 250 == 0:
                log_memory(len(file_metadata))
        except SynapseHTTPError as ex:
            if "404 Client Error" in str(ex):
                otel_logger.warning(
                    f"File {synapse_file.get('file_id')} not found in Synapse.")
            else:
                raise ex
        except SynapseAuthenticationError as ex:
            if "You are not logged in and do not have access to a requested resource." in str(ex):
                otel_logger.warning(
                    f"File {synapse_file.get('file_id')} is not anonymously accessible.")
            else:
                raise ex
    log_memory(len(file_metadata))
    return file_metadata, annotation_keys

def query_snowflake_for_file_md5_and_types(files_attached_to_dataset: List[File], **context) -> DataFrame:
    """
    Query the synapse_data_warehouse database in Snowflake for the content_md5 and
    content type of each file attached to the dataset. The resulting DataFrame is
    passed to `build_croissant_metadata` to construct the distribution section.

    Arguments:
        files_attached_to_dataset: The list of files attached to the dataset.
        context: The context of the DAG run.

    Returns:
        A DataFrame with columns `ID`, `CONTENTMD5`, and `CONTENT_TYPE` for the
        files, or an empty DataFrame when there are no files to look up.
    """
    ids_of_files = []
    id_and_version_pairs = []
    for file in files_attached_to_dataset:
        modified_file_id = int(file.id.replace("syn", ""))
        ids_of_files.append(modified_file_id)
        id_and_version_pairs.append(modified_file_id)
        id_and_version_pairs.append(file.version_number)

    if not ids_of_files:
        return DataFrame()

    snow_hook = SnowflakeHook(
        context["params"]["snowflake_developer_service_conn"])
    ctx = snow_hook.get_conn()
    cs = ctx.cursor()

    query = f"""
    WITH version_data AS (
        SELECT
            nl.id,
            flattened.value:versionNumber::int AS versionNumber,
            flattened.value:contentMd5::string AS contentMd5,
            flattened.value:fileHandleId::int AS fileHandleId
        FROM synapse_data_warehouse.synapse.node_latest AS nl,
        LATERAL FLATTEN(input => nl.VERSION_HISTORY) AS flattened
        WHERE nl.id IN ({', '.join(['%s'] * len(ids_of_files))})
        AND nl.is_public = TRUE
    )
    SELECT
        vd.id,
        vd.versionNumber,
        vd.contentMd5,
        vd.fileHandleId,
        COALESCE(fl.content_type, 'NOT_SET') as CONTENT_TYPE,
    FROM version_data AS vd
    LEFT JOIN synapse_data_warehouse.synapse.file_latest fl
        ON fl.id = vd.fileHandleId
    WHERE (vd.id, vd.versionNumber) IN ({', '.join(['(%s, %s)'] * (len(id_and_version_pairs)//2))});
    """
    try:
        cs.execute(
            query,
            (ids_of_files + id_and_version_pairs),
        )
        return cs.fetch_pandas_all()
    finally:
        cs.close()


def extract_s3_objects_to_delete(bucket_objects: List[str], dataset_collections_to_consider_for_deletion: List[str], combined_dataset_collection_and_datasets: List[Dict[str, str]]) -> List[str]:
    """
    Extract the S3 objects to delete from the S3 bucket. This is done by retrieving
    all of the objects in the S3 bucket and checking if the object matches one of the
    datasets that will be kept after the full DAG as been run. Every object in the S3
    bucket that matches the pattern `_syn####.###_` and
    `_datasetCollection_syn####_` will be considered for deletion. The DAG param
    `dataset_collections_for_cleanup` is used to filter the objects that will be
    considered for deletion as the second filter.

    The last filter enforces that each object in the S3 bucket must match a dataset
    id, dataset version, dataset collection, and dataset name in the
    `combined_dataset_collection_and_datasets` list. If the object does not match
    any of the objects in the list, then it will be marked for deletion.

    Arguments:
        bucket_objects: The list of objects in the S3 bucket.
        dataset_collections_to_consider_for_deletion: The dataset collections to
            consider for deletion. This is passed in from the
            `dataset_collections_for_cleanup` DAG parameter.
        combined_dataset_collection_and_datasets: The combined list of dataset IDs,
            dataset collections, and dataset versions to use to determine which
            datasets to delete.

    Returns:
        The list of objects to delete from the S3 bucket.
    """
    objects_to_delete = []

    if not bucket_objects:
        otel_logger.info(
            "No objects found in S3.")
        return objects_to_delete

    for bucket_object in bucket_objects:
        dataset_id_and_version = re.search(
            DATASET_ID_VERSION_PATTERN, bucket_object)
        dataset_collection = re.search(
            DATASET_COLLECTION_PATTERN, bucket_object)

        if not dataset_id_and_version or not dataset_collection:
            otel_logger.info(
                f"Object {bucket_object} does not match the pattern. Skipping.")
            continue

        dataset_collection = dataset_collection.group(0).replace(
            "_datasetCollection_", "").replace("_", "")

        if dataset_collection not in dataset_collections_to_consider_for_deletion:
            otel_logger.info(
                f"Object {bucket_object} does not match a dataset collection present in `dataset_collections_for_cleanup`. Skipping.")
            continue

        dataset_id, dataset_version = dataset_id_and_version.group(0).split(
            ".")
        dataset_id = dataset_id.replace("_", "")
        dataset_version = dataset_version.replace("_", "")
        dataset_name = bucket_object.split(dataset_id_and_version.group(0))[0]

        match_found_for_object = False

        for combined_dataset_collection_and_dataset in combined_dataset_collection_and_datasets:

            matches_dataset_collection = dataset_collection == combined_dataset_collection_and_dataset[
                "dataset_collection"]
            matches_dataset_id = dataset_id == combined_dataset_collection_and_dataset[
                "dataset_id"]
            matches_dataset_version = dataset_version == str(
                combined_dataset_collection_and_dataset["dataset_version"])
            matches_dataset_name = dataset_name == combined_dataset_collection_and_dataset[
                "dataset_name"]

            if matches_dataset_collection and matches_dataset_id and matches_dataset_version and matches_dataset_name:
                match_found_for_object = True
                break
        if not match_found_for_object:
            objects_to_delete.append(bucket_object)

    return objects_to_delete


def extract_synapse_rows_to_delete(synapse_rows: DataFrame, combined_dataset_collection_and_datasets: List[Dict[str, str]]) -> List[str]:
    """
    Extract the rows to delete from the Synapse table. This is done by retrieving the
    dataset ids along with their versions from the dataset collections passed in via
    the `dataset_collections_for_cleanup` DAG parameter. The rows to delete are
    determined by checking if the dataset id and version are present in the
    `combined_dataset_collection_and_datasets` list. If the dataset id and version
    are not present in the list, then the row is marked for deletion.

    Arguments:
        synapse_rows: A Pandas DataFrame with the columns `dataset`, `dataset_version`,
            `dataset_collection`, and `ROW_ID`.
        combined_dataset_collection_and_datasets: The combined list of dataset IDs,
            dataset collections, and dataset versions to use to determine which
            datasets to delete.

    Returns:
        The list of rows to delete from the Synapse table.
    """
    rows_to_delete = []

    if synapse_rows.empty:
        otel_logger.info(
            "No rows found in Synapse.")
        return rows_to_delete

    for synapse_row in synapse_rows.itertuples():
        dataset_collection = synapse_row.dataset_collection
        dataset_id = synapse_row.dataset
        dataset_version = synapse_row.dataset_version
        row_id = synapse_row.ROW_ID

        match_found_for_object = False

        for combined_dataset_collection_and_dataset in combined_dataset_collection_and_datasets:
            if (dataset_collection == combined_dataset_collection_and_dataset["dataset_collection"] and
                    dataset_id == combined_dataset_collection_and_dataset["dataset_id"] and
                    dataset_version == combined_dataset_collection_and_dataset["dataset_version"]):
                match_found_for_object = True
                break
        if not match_found_for_object:
            rows_to_delete.append(row_id)

    return rows_to_delete


def execute_push_to_s3(dataset: Entity, dataset_id: str, dataset_version: str, s3_key: str, croissant_file: Dict[str, Any], push_to_s3: bool, **context) -> None:
    """
    Handle the push to S3 of the croissant file. This is done by using the S3Hook to
    upload the file to S3. The S3 bucket is stored in the `org-sagebase-dpe-prod` AWS
    account.

    Arguments:
        dataset: The dataset to push to S3.
        dataset_id: The ID of the dataset.
        dataset_version: The version of the dataset.
        s3_key: The S3 key to use to push the file to S3.
        croissant_file: The croissant file to push to S3.
        push_to_s3: A boolean to indicate if the results should be pushed to S3.
            When set to `False`, the results will be printed to the logs.
        context: The context of the DAG run.

    Returns:

    """
    try:
        if not push_to_s3:
            otel_logger.info(
                f"Croissant file for [dataset: {dataset.name}, id: {dataset_id}.{dataset_version}]:\n{json.dumps(croissant_file)}")
            return

        otel_logger.info(
            f"Uploading croissant file for [dataset: {dataset.name}, id: {dataset_id}.{dataset_version}]")

        croissant_metadata_bytes = json.dumps(croissant_file).encode(
            'utf-8')
        metadata_file = BytesIO(croissant_metadata_bytes)
        s3_hook = S3Hook(
            aws_conn_id=None, region_name=REGION_NAME, extra_args={
                "ContentType": "application/ld+json"
            }
        )

        otel_logger.info(
            f"Uploading croissant file to S3: {s3_key}")
        s3_hook.load_file_obj(file_obj=metadata_file,
                              key=s3_key,
                              bucket_name=context["params"]["bucket_name"],
                              replace=True,
                              )
    except Exception as ex:
        otel_logger.exception(
            "Failed to query snowflake and push croissant file to S3.")
        otel_tracer.span_processor.force_flush()
        otel_logger.handlers[0].flush()
        raise ex


def execute_push_to_synapse(push_to_synapse: bool, dataset: Entity, dataset_id: str, dataset_version: str, dataset_collection: str, s3_url: str, **context) -> None:
    """
    Handle the push to Synapse of the croissant file link. This is done by using
    an authenticated Synapse client to first query the table to determine if an
    update is needed. If the link already exists with the expected S3 URL, then
    skip the update. If the link does not exist or the S3 URL is different, then
    update the link with the new S3 URL using the authenticated Synapse client.

    Arguments:
        push_to_synapse: A boolean to indicate if the results should be pushed to
            Synapse. When set to `False`, the results will be printed to the logs.
        dataset: The dataset to push to Synapse.
        dataset_id: The ID of the dataset.
        dataset_version: The version of the dataset.
        dataset_collection: The ID of the dataset collection where the dataset came from.
        s3_url: The S3 URL to use for the value of the cell in the table.
        syn_client: The unauthenticated Synapse client to use to query the table.
        context: The context of the DAG run.

    Returns:
        None
    """
    try:
        if not push_to_synapse:
            otel_logger.info(
                f"Croissant file link for [dataset: {dataset.name}, id: {dataset_id}.{dataset_version}]: {s3_url}")
            return

        links_table = context["params"]["synapse_table_for_croissant_links"]

        otel_logger.info(
            f"Uploading croissant file link to Synapse table {links_table}"
        )

        # TODO: When 4.8.0 of the SYNPY client is released this may be
        # replaced by the upsert functionality

        # Warning: Using an authenticated Synapse Client during this section of code
        syn_hook = SynapseHook(
            context["params"]["synapse_conn_id"])
        authenticated_syn_client: Synapse = syn_hook.client
        authenticated_syn_client._rest_call = MethodType(
            _rest_call_replacement, authenticated_syn_client)
        existing_row = authenticated_syn_client.tableQuery(
            query=f"SELECT * FROM {links_table} WHERE dataset = '{dataset_id}' AND dataset_version = {dataset_version} AND dataset_collection = '{dataset_collection}'", resultsAs="csv")

        try:
            existing_row_df = existing_row.asDataFrame()
        finally:
            os.remove(existing_row.filepath)
        if not existing_row_df.empty and existing_row_df["croissant_file_s3_object"].values[0] == s3_url:
            otel_logger.info(
                f"Croissant file link already exists in Synapse table {links_table}. Skipping.")
            return

        df = DataFrame(
            data={
                "dataset": [dataset_id],
                "dataset_version": [dataset_version],
                "dataset_collection": [dataset_collection],
                "croissant_file_s3_object": [s3_url]
            }
        )
        temp_dir = tempfile.mkdtemp()
        filepath = os.path.join(temp_dir, "table.csv")

        schema = authenticated_syn_client.get(links_table)
        if existing_row_df.empty:
            # If the row does not exist, create a new row
            authenticated_syn_client.store(
                Table(schema=schema, values=df, filepath=filepath))
        else:
            # Update the existing row with the new value
            existing_row_df["croissant_file_s3_object"] = [s3_url]
            authenticated_syn_client.store(
                Table(schema=schema, values=existing_row_df, filepath=filepath))

        os.remove(filepath)
    except Exception as ex:
        otel_logger.exception(
            "Failed to push croissant file link to Synapse.")
        otel_tracer.span_processor.force_flush()
        otel_logger.handlers[0].flush()
        raise ex


@dag(
    on_failure_callback=synapse_failure_callback(
        message=(
            "The Croissant JSON-LD file processing failed. Please review the task logs."
        )
    ),
    **dag_config,
)
def dataset_to_croissant() -> None:
    """Execute api calls to Synapse, and queries on snowflake to convert datasets into croissant JSON-LD files.


    DAG Parameters:
    - `snowflake_developer_service_conn`: A JSON-formatted string containing the connection details required to authenticate and connect to Snowflake.
    - `synapse_conn_id`: The connection ID for the Synapse connection.
    - `dataset_collections`: The dataset collections to query for datasets.
    - `push_results_to_s3`: A boolean to indicate if the results should be pushed to S3.
                            When set to `False`, the results will be printed to the logs.
    - `delete_out_of_date_from_s3`: A boolean to indicate if the old files should be
                            deleted from S3. When set to `False`, the old files will not
                            be deleted, but a message will be logged to indicate that
                            the files will be deleted when set to `True`.
    - `push_links_to_synapse`: A boolean to indicate if the links should be pushed to
                            Synapse. When set to `False`, the links will not be pushed,
                            but a message will be logged to indicate that the links will
                            be pushed when set to `True`.
    - `delete_out_of_date_from_synapse`: A boolean to indicate if the old files should be
                            deleted from Synapse. When set to `False`, the old files will
                            not be deleted, but a message will be logged to indicate that
                            the files will be deleted when set to `True`.
    - `dataset_collections_for_cleanup`: The dataset collections to query for datasets
                            to delete the old files from S3. Also consider the Synapse table
                            where links back to Synapse entities are connected with the S3
                            object. When this is filled this array is used to filter the
                            S3 objects which will be considered for deletion.
    """

    @task
    def create_root_span(**context) -> Dict:
        """
        Create a root span that all other spans will be children of. This also will
        create a context that can be used to propagate the trace context. This is
        detailed in this document:
        <https://opentelemetry.io/docs/languages/python/propagation/#manual-context-propagation>

        The reason by context is being propogated is that due to the distributed nature
        of Airflow, the context is not automatically propagated to the tasks. This is
        a workaround to ensure that the trace context is propagated to the tasks and
        all child spans are correctly linked to the root span.

        One of the issues with this is that the root span does not seem to get sent
        to the telemetry backend. This is likely due to the fact that the root span
        is not ended before the process is finished. An upgrade to the latest version
        of Apache airflow may resolve some issues with this:
        <https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html#opentelemetry-traces-for-apache-airflow-37948>

        Returns:
            The trace context that can be used to propagate the trace context.
        """
        root_span = otel_tracer.start_span(
            name="synapse_dataset_to_croissant", context=otel_context.get_current()
        )
        parent_context = trace.set_span_in_context(root_span)
        otel_context.attach(parent_context)
        carrier = {}
        TraceContextTextMapPropagator().inject(carrier)
        return carrier

    @task
    def get_dataset_collections(root_carrier_context: Dict, **context) -> List[Dict[str, str]]:
        """
        Split the dataset collection ids into a format that is usable by the forking
        operation of the `expand_kwargs` function in Airflow.

        Returns:
            The dataset collections in a format that can be used by the
            `expand_kwargs` function.
        """
        with otel_tracer.start_span("get_dataset_collections", context=TraceContextTextMapPropagator().extract(root_carrier_context)):
            dataset_collections = context["params"]["dataset_collections"]
            result = [{"dataset_collection": dataset_collection}
                      for dataset_collection in dataset_collections]
        otel_tracer.span_processor.force_flush()
        return result

    # Label each mapped instance in the UI with its collection instead of its map index
    @task(map_index_template="{{ task.op_kwargs['dataset_collection'] }}")
    def query_synapse_dataset_collection_for_datasets(
        root_carrier_context: Dict, dataset_collection: str, **context
    ) -> List[Dict[str, str]]:
        """
        Query the dataset_collection to get the IDs for the dataset we are going to
        be running this process for.

        Arguments:
            dataset_collection: The dataset collection to query for datasets.

        Returns:
            The list of dataset IDs for the given dataset collection.
        """
        with otel_tracer.start_span("query_synapse_dataset_collection_for_datasets", context=TraceContextTextMapPropagator().extract(root_carrier_context)) as span:
            span.set_attribute("airflow.dataset_collection",
                               dataset_collection)

            otel_logger.info(
                f"Performing query for dataset_collection {dataset_collection}")

            syn_client = create_syn_client()

            try:
                results = []
                dataset_collection_entity = syn_client.get(
                    dataset_collection, downloadFile=False)

                if not hasattr(dataset_collection_entity, "datasetItems") or not dataset_collection_entity.get("datasetItems"):
                    otel_logger.warning(
                        f"No datasets found for dataset collection {dataset_collection}")
                    return results
                dataset_items = dataset_collection_entity.get("datasetItems")
                otel_logger.info(f"Dataset collection {dataset_collection} has {len(dataset_items)} datasets")
                for dataset_item in dataset_items:
                    syn_id = dataset_item["entityId"]
                    version_number = dataset_item["versionNumber"]

                    try:
                        dataset = syn_client.get(
                            f"{syn_id}.{version_number}", downloadFile=False)
                        span.set_attribute(
                            "airflow.dataset_name", dataset.name)
                    except Exception as ex:
                        otel_logger.warning(
                            f"Failed to get dataset {syn_id}.{version_number} from Synapse: {ex}")

                    results.append({"dataset_id": syn_id, "dataset_version": version_number,
                                   "dataset_collection": dataset_collection, "dataset_name": dataset.name})

            except Exception as ex:
                otel_logger.exception(
                    "Failed to query synapse for datasets.")
                otel_tracer.span_processor.force_flush()
                otel_logger.handlers[0].flush()
                raise ex

        otel_tracer.span_processor.force_flush()
        otel_logger.handlers[0].flush()
        return results

    @task
    def combine_dataset_lists(root_carrier_context: Dict, dataset_ids: List[List[Dict[str, str]]]) -> List[Dict[str, str]]:
        """
        Combine the dataset IDs into a single list. This is used to force the
        tasks to join together before being expanded again.

        Arguments:
            dataset_ids: The list of dataset IDs to combine.

        Returns:
            The combined list of dataset IDs.
        """
        with otel_tracer.start_as_current_span("combine_dataset_lists", context=TraceContextTextMapPropagator().extract(root_carrier_context)):
            return_value = [
                dataset for datasets in dataset_ids for dataset in datasets]
        otel_tracer.span_processor.force_flush()
        return return_value

    @task
    def delete_non_current_croissant_file_in_s3(
        root_carrier_context: Dict, combined_dataset_collection_and_datasets: List[Dict[str, str]], **context
    ) -> None:
        """
        Delete the non-current croissant files from S3.
        This is used to remove the old files from S3 that are no longer needed.
        A "non-current" file is defined as a croissant JSON LD file which is no longer
        present in any Dataset collection.

        This can occur if the dataset has been removed from the dataset collection, or
        if there is a new version of the dataset that has been added to the dataset
        collection.

        Arguments:
            root_carrier_context: The root carrier context to use for the trace context.
            combined_dataset_collection_and_datasets: The combined list of dataset IDs,
                dataset collections, and dataset versions to use to determine which
                datasets to delete.

        Returns:
            None
        """
        with otel_tracer.start_as_current_span("delete_non_current_files_from_s3", context=TraceContextTextMapPropagator().extract(root_carrier_context)) as span:
            bucket_name = context["params"]["bucket_name"]
            s3_hook = S3Hook(
                aws_conn_id=None, region_name=REGION_NAME)
            bucket_objects = s3_hook.list_keys(bucket_name=bucket_name)

            objects_to_delete = extract_s3_objects_to_delete(
                bucket_objects=bucket_objects,
                dataset_collections_to_consider_for_deletion=context[
                    "params"]["dataset_collections_for_cleanup"],
                combined_dataset_collection_and_datasets=combined_dataset_collection_and_datasets,
            )

            if objects_to_delete:
                delete_out_of_date_from_s3 = context["params"]["delete_out_of_date_from_s3"]
                if delete_out_of_date_from_s3:
                    otel_logger.info(
                        f"Deleting the following objects from S3: {objects_to_delete}")
                    s3_hook.delete_objects(
                        bucket=bucket_name, keys=objects_to_delete)
                else:
                    otel_logger.info(
                        f"Found objects to delete from S3, but not deleting due to `delete_out_of_date_from_s3` param: {objects_to_delete}")
            else:
                otel_logger.info(
                    "No objects to delete from S3. All objects are current.")
            otel_tracer.span_processor.force_flush()
            otel_logger.handlers[0].flush()
            return None

    @task
    def delete_non_current_croissant_file_in_synapse(
        root_carrier_context: Dict, combined_dataset_collection_and_datasets: List[Dict[str, str]], **context
    ) -> None:
        """
        Delete the non-current croissant files from the Synapse table.
        This is used to remove the old files from Synapse that are no longer needed.
        A "non-current" file is defined as a croissant JSON LD file which is no longer
        present in any Dataset collection.

        This can occur if the dataset has been removed from the dataset collection, or
        if there is a new version of the dataset that has been added to the dataset
        collection.

        Arguments:
            root_carrier_context: The root carrier context to use for the trace context.
            combined_dataset_collection_and_datasets: The combined list of dataset IDs,
                dataset collections, and dataset versions to use to determine which
                datasets to delete.

        Returns:
            None
        """
        # Warning: Using an authenticated Synapse Client during this section of code
        with otel_tracer.start_as_current_span("delete_non_current_files_from_s3", context=TraceContextTextMapPropagator().extract(root_carrier_context)) as span:
            syn_hook = SynapseHook(context["params"]["synapse_conn_id"])
            syn_client: Synapse = syn_hook.client
            syn_client._rest_call = MethodType(
                _rest_call_replacement, syn_client)
            dataset_collections_to_consider_for_deletion = [f"'{ds}'" for ds in context[
                "params"]["dataset_collections_for_cleanup"]]
            links_table = context["params"]["synapse_table_for_croissant_links"]
            query = f"SELECT * FROM {links_table} WHERE dataset_collection in ({','.join(dataset_collections_to_consider_for_deletion)})"
            table_results = syn_client.tableQuery(
                query=query, resultsAs="csv")
            table_dataframe = table_results.asDataFrame(
                rowIdAndVersionInIndex=False)
            os.remove(table_results.filepath)
            rows_to_delete = extract_synapse_rows_to_delete(
                synapse_rows=table_dataframe,
                combined_dataset_collection_and_datasets=combined_dataset_collection_and_datasets,
            )

            if rows_to_delete:
                delete_out_of_date_from_synapse = context["params"]["delete_out_of_date_from_synapse"]
                if delete_out_of_date_from_synapse:
                    otel_logger.info(
                        f"Deleting the following rows from Synapse: {rows_to_delete}")
                    results_from_synapse = syn_client.tableQuery(
                        query=f"SELECT ROW_ID, ROW_VERSION FROM {links_table} WHERE ROW_ID in ({','.join(rows_to_delete)})", resultsAs="csv")
                    syn_client.delete(results_from_synapse)
                    os.remove(results_from_synapse.filepath)
                else:
                    otel_logger.info(
                        f"Found rows to delete from Synapse, but not deleting due to `delete_out_of_date_from_synapse` param: {rows_to_delete}")
            else:
                otel_logger.info(
                    "No rows to delete from Synapse. All rows are current.")
            otel_tracer.span_processor.force_flush()
            otel_logger.handlers[0].flush()
            return None

    # Label each mapped instance in the UI with its dataset, e.g. syn12345.3
    @task(map_index_template="{{ task.op_kwargs['dataset_id'] }}.{{ task.op_kwargs['dataset_version'] }}")
    def query_and_push_croissant_file(root_carrier_context: Dict, dataset_id: str, dataset_version: int, dataset_collection: str, **context) -> None:
        """
        Query the Snowflake database for the dataset in order to perform the Croissant
        transformation and push the results to S3.

        Arguments:
            root_carrier_context: The root carrier context to use for the trace context.
            dataset_id: The ID of the dataset to query.
            dataset_version: The version of the dataset to query.
            dataset_collection: The ID of the dataset collection to query.
            context: The context of the DAG run.

        Returns:
            None
        """
        with otel_tracer.start_as_current_span("query_and_push_croissant_file", context=TraceContextTextMapPropagator().extract(root_carrier_context)) as span:
            push_to_s3 = context["params"]["push_results_to_s3"]
            push_to_synapse = context["params"]["push_links_to_synapse"]
            span.set_attribute("airflow.push_results_to_s3", push_to_s3)
            span.set_attribute(
                "airflow.push_links_to_synapse", push_to_synapse)
            if not dataset_id:
                otel_logger.info("No dataset found")
                otel_tracer.span_processor.force_flush()
                otel_logger.handlers[0].flush()
                return

            span.set_attribute("airflow.dataset_id", f"{dataset_id}")
            path_to_remove = None
            syn_client = create_syn_client()
            file_ids_and_versions_attached_to_dataset = []

            try:
                dataset = syn_client.get(
                    f"{dataset_id}.{dataset_version}", downloadFile=False)
                span.set_attribute("airflow.dataset_name", dataset.name)

                # The dataset entity in synapse returned a list of files that are
                # attached to the dataset. This is used to get the file IDs and
                # versions of the files that are attached to the dataset.
                if not hasattr(dataset, "datasetItems") or not dataset.get("datasetItems"):
                    span.set_attribute("airflow.croissant_result", False)
                    otel_logger.warning(
                        f"No files found for dataset {dataset_id}.{dataset_version}")
                    return

                dataset_items = dataset.get("datasetItems")
                for dataset_item in dataset_items:
                    syn_id = dataset_item["entityId"]
                    version_number = dataset_item["versionNumber"]
                    file_ids_and_versions_attached_to_dataset.append(
                        {"file_id": syn_id, "file_version": version_number})

            except Exception as ex:
                otel_logger.exception(
                    f"Failed to query synapse dataset for files. {dataset_id}")
                otel_tracer.span_processor.force_flush()
                otel_logger.handlers[0].flush()
                raise ex
            finally:
                if path_to_remove:
                    os.remove(path_to_remove)

            # Sort so we have a consistent order for the data shown in the croissant file
            file_ids_and_versions_attached_to_dataset.sort(
                key=lambda x: x["file_id"])

            otel_logger.info(
                f"Dataset {dataset_id}.{dataset_version} has {len(file_ids_and_versions_attached_to_dataset)} files")
            files_attached_to_dataset, annotation_keys = get_file_summaries_and_annotation_keys(
                synapse_files=file_ids_and_versions_attached_to_dataset, syn_client=syn_client)

            if not files_attached_to_dataset:
                otel_logger.warning(
                    f"No files found for dataset {dataset_id}.{dataset_version}")
                span.set_attribute("airflow.croissant_result", False)
                return

            span.set_attribute("airflow.croissant_result", True)

            file_md5_and_types = query_snowflake_for_file_md5_and_types(
                files_attached_to_dataset=files_attached_to_dataset, **context)

            croissant_file = build_croissant_metadata(
                dataset=dataset,
                dataset_id=dataset_id,
                dataset_version=dataset_version,
                files_attached_to_dataset=files_attached_to_dataset,
                annotation_keys=annotation_keys,
                file_md5_and_types=file_md5_and_types,
            )

            # The logic to push the file to S3 and push to Synapse is occurring within
            # the same DAG task is to prevent any issues with the large amount of
            # content that would need to be passed between tasks.
            s3_key = f"{dataset.name}_{dataset_id}.{dataset_version}_datasetCollection_{dataset_collection}_croissant.jsonld"
            execute_push_to_s3(dataset=dataset, dataset_id=dataset_id, dataset_version=dataset_version,
                               s3_key=s3_key, croissant_file=croissant_file, push_to_s3=push_to_s3, **context)

            s3_url = f"https://{context['params']['bucket_name']}.s3.us-east-1.amazonaws.com/{quote_plus(s3_key)}"
            execute_push_to_synapse(push_to_synapse=push_to_synapse, dataset=dataset, dataset_id=dataset_id,
                                    dataset_version=dataset_version, dataset_collection=dataset_collection, s3_url=s3_url, **context)

        otel_tracer.span_processor.force_flush()
        otel_logger.handlers[0].flush()

    root_carrier_context = create_root_span()

    datasets = query_synapse_dataset_collection_for_datasets.partial(root_carrier_context=root_carrier_context).expand_kwargs(
        get_dataset_collections(root_carrier_context=root_carrier_context))

    combined_dataset_lists = combine_dataset_lists(
        root_carrier_context=root_carrier_context, dataset_ids=datasets)

    query_and_push_croissant_file.partial(root_carrier_context=root_carrier_context).expand_kwargs(
        combined_dataset_lists)

    delete_non_current_croissant_file_in_s3(root_carrier_context=root_carrier_context,
                                            combined_dataset_collection_and_datasets=combined_dataset_lists)

    delete_non_current_croissant_file_in_synapse(root_carrier_context=root_carrier_context,
                                                 combined_dataset_collection_and_datasets=combined_dataset_lists)


dag = dataset_to_croissant()

if __name__ == "__main__":
    # Test S3 bucket in the `org-sagebase-dpe-prod` account, which the local AWS
    # credentials can write to. The dev bucket is in the MWAA dev account.
    dag.test(
        run_conf={
            "bucket_name": "test-synapse-croissant-metadata",
        }
    )
