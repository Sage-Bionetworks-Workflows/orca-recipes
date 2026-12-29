"""Shared helpers for recording Synapse provenance (Activity) from DAGs.

Every DAG that writes to Synapse should attach an Activity that at least
records the GitHub URL of the DAG that produced the output.
"""

from typing import List, Optional, Union

from synapseclient.models import Activity, UsedEntity, UsedURL

ORCA_RECIPES_BLOB_URL = (
    "https://github.com/Sage-Bionetworks-Workflows/orca-recipes/blob/main"
)


def dag_source_url(dag_filename: str) -> str:
    """Return the GitHub URL of a DAG file in this repository.

    Arguments:
        dag_filename (str): Filename of the DAG under dags/, e.g. "my-dag.py"

    Returns:
        str: The GitHub blob URL of the DAG on the main branch
    """
    return f"{ORCA_RECIPES_BLOB_URL}/dags/{dag_filename}"


def build_dag_provenance(
    name: str,
    description: str,
    dag_filename: str,
    used: Optional[List[Union[UsedEntity, UsedURL]]] = None,
) -> Activity:
    """Build an Activity whose executed step is the DAG's source on GitHub.

    Arguments:
        name (str): Name of the Activity
        description (str): Description of what the DAG produced and from where
        dag_filename (str): Filename of the DAG under dags/
        used (Optional[List[Union[UsedEntity, UsedURL]]]): Inputs the DAG used

    Returns:
        Activity: The provenance to attach to the DAG's Synapse output
    """
    return Activity(
        name=name,
        description=description,
        used=list(used or []),
        executed=[
            UsedURL(
                name=f"{dag_filename} source (orca-recipes)",
                url=dag_source_url(dag_filename),
            )
        ],
    )
