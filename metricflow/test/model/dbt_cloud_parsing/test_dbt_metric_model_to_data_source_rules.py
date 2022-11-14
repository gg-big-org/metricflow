from typing import Tuple

from dbt_metadata_client.dbt_metadata_api_schema import MetricNode
from metricflow.model.dbt_transformations.dbt_metric_model_to_data_source_rules import (
    DbtMapToDataSourceName,
    DbtMapToDataSourceDescription,
    DbtMapDataSourceSqlTable,
    DbtMapToDataSourceDbtModel,
)
from metricflow.model.dbt_transformations.dbt_transform_rule import DbtTransformedObjects


def test_dbt_map_to_data_source_name(dbt_metrics: Tuple[MetricNode, ...]) -> None:  # noqa: D
    objects = DbtTransformedObjects()
    issues = DbtMapToDataSourceName().run(dbt_metrics=dbt_metrics, objects=objects)
    assert (
        not issues.has_blocking_issues
    ), f"DbtMapToDataSourceName raised issues went it shouldn't: {issues.to_pretty_json()}"
    for dbt_metric in dbt_metrics:
        assert (
            objects.data_sources[dbt_metric.model.name].get("name") is not None
        ), "Expected data source to have name, got `None`"


def test_dbt_map_to_data_source_name_missing_model_name(dbt_metrics: Tuple[MetricNode, ...]) -> None:  # noqa: D
    objects = DbtTransformedObjects()
    # Remove a model name from a metric
    dbt_metrics[0].model.name = None

    issues = DbtMapToDataSourceName().run(dbt_metrics=dbt_metrics, objects=objects)
    assert (
        issues.has_blocking_issues
    ), f"DbtMapToDataSourceName didn't raise issues went it should have: {issues.to_pretty_json()}"


def test_dbt_map_to_data_source_description(dbt_metrics: Tuple[MetricNode, ...]) -> None:  # noqa: D
    objects = DbtTransformedObjects()
    issues = DbtMapToDataSourceDescription().run(dbt_metrics=dbt_metrics, objects=objects)
    assert (
        not issues.has_blocking_issues
    ), f"DbtMapToDataSourceDescription raised issues went it shouldn't: {issues.to_pretty_json()}"
    for dbt_metric in dbt_metrics:
        assert (
            objects.data_sources[dbt_metric.model.name]["description"] == dbt_metric.model.description
        ), f"Got description `{objects.data_sources[dbt_metric.model.name]['description']}`, but expected `{dbt_metric.model.description}`"


def test_dbt_map_to_data_source_description_can_be_optional(dbt_metrics: Tuple[MetricNode, ...]) -> None:  # noqa: D
    objects = DbtTransformedObjects()
    # Remove a model description from a metric
    dbt_metrics[0].model.description = None
    issues = DbtMapToDataSourceDescription().run(dbt_metrics=dbt_metrics, objects=objects)
    assert (
        not issues.has_blocking_issues
    ), f"DbtMapToDataSourceDescription raised issues went it shouldn't: {issues.to_pretty_json()}"


def test_dbt_map_data_source_sql_table(dbt_metrics: Tuple[MetricNode, ...]) -> None:  # noqa: D
    objects = DbtTransformedObjects()

    issues = DbtMapDataSourceSqlTable().run(dbt_metrics=dbt_metrics, objects=objects)
    assert (
        not issues.has_blocking_issues
    ), f"DbtMapToDataSourceSqlTable raised issues went it shouldn't have: {issues.to_pretty_json()}"
    for dbt_metric in dbt_metrics:
        assert (
            objects.data_sources[dbt_metric.model.name]["sql_table"]
            == f"{dbt_metric.model.database}.{dbt_metric.model.schema}.{dbt_metric.model.name}"
        )


def test_dbt_map_data_source_sql_table_issues_when_missing_name(dbt_metrics: Tuple[MetricNode, ...]) -> None:  # noqa: D
    objects = DbtTransformedObjects()
    # remove model name
    dbt_metrics[0].model.name = None

    issues = DbtMapDataSourceSqlTable().run(dbt_metrics=dbt_metrics, objects=objects)
    assert (
        issues.has_blocking_issues
    ), f"DbtMapToDataSourceSqlTable didn't raise issues went it should have: {issues.to_pretty_json()}"


def test_dbt_map_data_source_sql_table_issues_when_missing_schema(  # noqa: D
    dbt_metrics: Tuple[MetricNode, ...]
) -> None:
    objects = DbtTransformedObjects()
    # remove model schema
    dbt_metrics[0].model.schema = None

    issues = DbtMapDataSourceSqlTable().run(dbt_metrics=dbt_metrics, objects=objects)
    assert (
        issues.has_blocking_issues
    ), f"DbtMapToDataSourceSqlTable didn't raise issues went it should have: {issues.to_pretty_json()}"


def test_dbt_map_data_source_sql_table_issues_when_missing_database(  # noqa: D
    dbt_metrics: Tuple[MetricNode, ...]
) -> None:
    objects = DbtTransformedObjects()
    # remove model database
    dbt_metrics[0].model.database = None

    issues = DbtMapDataSourceSqlTable().run(dbt_metrics=dbt_metrics, objects=objects)
    assert (
        issues.has_blocking_issues
    ), f"DbtMapToDataSourceSqlTable didn't raise issues went it should have: {issues.to_pretty_json()}"


def test_dbt_map_to_data_source_dbt_model(dbt_metrics: Tuple[MetricNode, ...]) -> None:  # noqa: D
    objects = DbtTransformedObjects()

    issues = DbtMapToDataSourceDbtModel().run(dbt_metrics=dbt_metrics, objects=objects)
    assert (
        not issues.has_blocking_issues
    ), f"DbtMapToDataSourceDbtModel raised issues went it shouldn't have: {issues.to_pretty_json()}"
    for dbt_metric in dbt_metrics:
        assert (
            objects.data_sources[dbt_metric.model.name]["dbt_model"]
            == f"{dbt_metric.model.database}.{dbt_metric.model.schema}.{dbt_metric.model.name}"
        )


def test_dbt_map_to_data_source_dbt_model_issues_when_missing_name(  # noqa: D
    dbt_metrics: Tuple[MetricNode, ...]
) -> None:
    objects = DbtTransformedObjects()
    # remove model name
    dbt_metrics[0].model.name = None

    issues = DbtMapToDataSourceDbtModel().run(dbt_metrics=dbt_metrics, objects=objects)
    assert (
        issues.has_blocking_issues
    ), f"DbtMapToDataSourceDbtModel didn't raise issues went it should have: {issues.to_pretty_json()}"


def test_dbt_map_to_data_source_dbt_model_issues_when_missing_schema(  # noqa: D
    dbt_metrics: Tuple[MetricNode, ...]
) -> None:
    objects = DbtTransformedObjects()
    # remove model schema
    dbt_metrics[0].model.schema = None

    issues = DbtMapToDataSourceDbtModel().run(dbt_metrics=dbt_metrics, objects=objects)
    assert (
        issues.has_blocking_issues
    ), f"DbtMapToDataSourceDbtModel didn't raise issues went it should have: {issues.to_pretty_json()}"


def test_dbt_map_to_data_source_dbt_model_issues_when_missing_database(  # noqa: D
    dbt_metrics: Tuple[MetricNode, ...],
) -> None:
    objects = DbtTransformedObjects()
    # remove model database
    dbt_metrics[0].model.database = None

    issues = DbtMapToDataSourceDbtModel().run(dbt_metrics=dbt_metrics, objects=objects)
    assert (
        issues.has_blocking_issues
    ), f"DbtMapToDataSourceDbtModel didn't raise issues went it should have: {issues.to_pretty_json()}"
