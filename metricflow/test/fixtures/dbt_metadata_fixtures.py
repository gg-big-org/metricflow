import pytest
from typing import Any, Dict, Tuple

from dbt_metadata_client.dbt_metadata_api_schema import MetricNode


@pytest.fixture
def dbt_metric_json() -> Dict[str, Any]:  # type: ignore[misc]
    """JSON representing a simple dbt metadata API MetricNode"""

    return {
        "name": "cats",
        "model": {
            "name": "cats_source",
            "description": "So many cats, all the cats",
            "schema": "animals",
            "database": "earth_data",
        },
    }


@pytest.fixture
def dbt_metric(dbt_metric_json: Dict[str, Any]) -> MetricNode:  # type: ignore[misc]
    """A dbt MetricNode"""
    return MetricNode(json_data=dbt_metric_json)


@pytest.fixture
def dbt_metrics(dbt_metric: MetricNode) -> Tuple[MetricNode]:
    """A list of dbt MetricNodes"""
    return (dbt_metric,)
