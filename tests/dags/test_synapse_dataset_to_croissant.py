"""Tests for dags/synapse-dataset-to-croissant.py."""

import importlib
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from airflow.sdk import Variable
from synapseclient.core.exceptions import (SynapseAuthenticationError,
                                           SynapseHTTPError)

from src.croissant_utils import FileSummary


@pytest.fixture(scope="module")
def dag_module() -> ModuleType:
    """Imports the DAG module with the parse-time SigNoz Variable lookup mocked.

    The module reads SIGNOZ_INGESTION_KEY at import time to set up OpenTelemetry
    (see KNOWN_PARSE_TIME_DEPENDENCIES in test_all_dags.py). The file name has
    hyphens, so it can only be imported with importlib.
    """
    with patch.object(Variable, "get", return_value="fake-signoz-key"):
        return importlib.import_module("dags.synapse-dataset-to-croissant")


@pytest.fixture
def mock_logging(dag_module: ModuleType, monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """Replaces the module's OpenTelemetry logger and log_memory, so tests can check
    warnings and nothing is sent to SigNoz."""
    mocks = SimpleNamespace(otel_logger=MagicMock(), log_memory=MagicMock())
    monkeypatch.setattr(dag_module, "otel_logger", mocks.otel_logger)
    monkeypatch.setattr(dag_module, "log_memory", mocks.log_memory)
    return mocks


def _synapse_file(
    file_id: str,
    annotations: dict[str, list[Any]],
    file_name: str | None = "data.csv",
    version_number: int = 1,
) -> SimpleNamespace:
    """A stand-in for what `File.get()` returns, with only the attributes the DAG reads."""
    return SimpleNamespace(
        id=file_id,
        version_number=version_number,
        name=f"name of {file_id}",
        description=f"description of {file_id}",
        annotations=annotations,
        file_handle=SimpleNamespace(file_name=file_name) if file_name else None,
    )


def _use_synapse_responses(
    dag_module: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    responses: dict[str, SimpleNamespace | Exception],
) -> None:
    """Replaces `File` in the DAG module, so `File(id=...).get()` returns or raises
    the response for that id instead of calling Synapse."""

    class FakeFile:
        def __init__(self, id: str, version_number: int, download_file: bool) -> None:
            self.id = id

        def get(self, synapse_client: Any) -> SimpleNamespace:
            response = responses[self.id]
            if isinstance(response, Exception):
                raise response
            return response

    monkeypatch.setattr(dag_module, "File", FakeFile)


def _items(*file_ids: str) -> list[dict[str, Any]]:
    """The DAG's input format: one dict per file in the dataset."""
    return [{"file_id": file_id, "file_version": 1} for file_id in file_ids]


def test_returns_a_summary_per_file_and_all_annotation_keys(
    dag_module: ModuleType, monkeypatch: pytest.MonkeyPatch, mock_logging: SimpleNamespace
) -> None:
    """Tests that each file becomes a FileSummary and annotation keys are merged across files."""
    _use_synapse_responses(dag_module, monkeypatch, {
        "syn1": _synapse_file("syn1", {"species": ["human"], "assay": ["rnaSeq"]}, version_number=3),
        "syn2": _synapse_file("syn2", {"species": ["mouse"], "tissue": ["brain"]}),
    })

    summaries, annotation_keys = dag_module.get_file_summaries_and_annotation_keys(
        synapse_files=_items("syn1", "syn2"), syn_client=MagicMock())

    assert summaries == [
        FileSummary(id="syn1", version_number=3, name="name of syn1",
                    description="description of syn1", file_name="data.csv"),
        FileSummary(id="syn2", version_number=1, name="name of syn2",
                    description="description of syn2", file_name="data.csv"),
    ]
    assert annotation_keys == {"species", "assay", "tissue"}


def test_file_name_is_none_without_file_handle(
    dag_module: ModuleType, monkeypatch: pytest.MonkeyPatch, mock_logging: SimpleNamespace
) -> None:
    """Tests that a file without a file handle gets file_name None instead of failing."""
    _use_synapse_responses(dag_module, monkeypatch, {
        "syn1": _synapse_file("syn1", {}, file_name=None),
    })

    summaries, annotation_keys = dag_module.get_file_summaries_and_annotation_keys(
        synapse_files=_items("syn1"), syn_client=MagicMock())

    assert summaries[0].file_name is None
    assert annotation_keys == set()


def test_no_files_returns_empty_results(
    dag_module: ModuleType, monkeypatch: pytest.MonkeyPatch, mock_logging: SimpleNamespace
) -> None:
    """Tests that an empty file list returns no summaries and no annotation keys."""
    _use_synapse_responses(dag_module, monkeypatch, {})

    summaries, annotation_keys = dag_module.get_file_summaries_and_annotation_keys(
        synapse_files=[], syn_client=MagicMock())

    assert summaries == []
    assert annotation_keys == set()


@pytest.mark.parametrize(
    "error, warning",
    [
        (SynapseHTTPError("404 Client Error: Not Found"), "File syn2 not found in Synapse."),
        (
            SynapseAuthenticationError(
                "You are not logged in and do not have access to a requested resource."),
            "File syn2 is not anonymously accessible.",
        ),
    ],
    ids=["not_found", "not_anonymously_accessible"],
)
def test_skips_file_that_cannot_be_fetched(
    dag_module: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    mock_logging: SimpleNamespace,
    error: Exception,
    warning: str,
) -> None:
    """Tests that a missing or restricted file is skipped with a warning, and its
    annotations are not counted, while the other files are still returned."""
    _use_synapse_responses(dag_module, monkeypatch, {
        "syn1": _synapse_file("syn1", {"species": ["human"]}),
        "syn2": error,
        "syn3": _synapse_file("syn3", {"assay": ["rnaSeq"]}),
    })

    summaries, annotation_keys = dag_module.get_file_summaries_and_annotation_keys(
        synapse_files=_items("syn1", "syn2", "syn3"), syn_client=MagicMock())

    assert [summary.id for summary in summaries] == ["syn1", "syn3"]
    assert annotation_keys == {"species", "assay"}
    mock_logging.otel_logger.warning.assert_called_once_with(warning)


@pytest.mark.parametrize(
    "error",
    [
        SynapseHTTPError("500 Server Error: Internal Server Error"),
        SynapseAuthenticationError("Some other authentication failure"),
    ],
    ids=["other_http_error", "other_authentication_error"],
)
def test_reraises_other_synapse_errors(
    dag_module: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    mock_logging: SimpleNamespace,
    error: Exception,
) -> None:
    """Tests that Synapse errors other than not found or not accessible fail the task."""
    _use_synapse_responses(dag_module, monkeypatch, {"syn1": error})

    with pytest.raises(type(error)):
        dag_module.get_file_summaries_and_annotation_keys(
            synapse_files=_items("syn1"), syn_client=MagicMock())
