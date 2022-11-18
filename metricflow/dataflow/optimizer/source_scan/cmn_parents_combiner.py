from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Generic, Optional, List, Sequence

from metricflow.dataflow.dataflow_plan import (
    SourceDataSetT,
    DataflowPlanNodeVisitor,
    MetricTimeDimensionTransformNode,
    SemiAdditiveJoinNode,
    JoinOverTimeRangeNode,
    ConstrainTimeRangeNode,
    CombineMetricsNode,
    FilterElementsNode,
    WriteToResultTableNode,
    WriteToResultDataframeNode,
    WhereConstraintNode,
    OrderByLimitNode,
    ComputeMetricsNode,
    AggregateMeasuresNode,
    JoinAggregatedMeasuresByGroupByColumnsNode,
    JoinToBaseOutputNode,
    ReadSqlSourceNode,
    BaseOutput,
    DataflowPlanNode,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CombineMetricsNodeParentCombinerOutput(Generic[SourceDataSetT]):  # noqa: D
    combined_node: Optional[BaseOutput[SourceDataSetT]] = None


class CombineMetricsNodeParentsCombiner(
    Generic[SourceDataSetT], DataflowPlanNodeVisitor[SourceDataSetT, CombineMetricsNodeParentCombinerOutput]
):
    """Combines parent branches of the CombineMetricsNode.

    TODO: Add better description.
    """

    def __init__(self, other_dag_root_node: BaseOutput[SourceDataSetT]) -> None:  # noqa: D
        self._node_in_other_dag_to_visit: DataflowPlanNode[SourceDataSetT] = other_dag_root_node

    def _process_parents(
        self, node: BaseOutput[SourceDataSetT]
    ) -> Optional[Sequence[CombineMetricsNodeParentCombinerOutput[SourceDataSetT]]]:  # noqa: D
        if len(node.parent_nodes) != len(self._node_in_other_dag_to_visit.parent_nodes):
            return None

        results_of_visiting_parent_nodes: List[CombineMetricsNodeParentCombinerOutput] = []

        for i, parent_node in enumerate(node.parent_nodes):
            position_before_recursion = self._node_in_other_dag_to_visit
            self._node_in_other_dag_to_visit = self._node_in_other_dag_to_visit.parent_nodes[i]
            results_of_visiting_parent_nodes.append(parent_node.accept(self))
            self._node_in_other_dag_to_visit = position_before_recursion

        return results_of_visiting_parent_nodes

    def _default_handler(  # noqa: D
        self, node: BaseOutput[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput[SourceDataSetT]:
        results_of_visiting_parent_nodes = self._process_parents(node)
        if results_of_visiting_parent_nodes is None or any(
            tuple(result.combined_node is None for result in results_of_visiting_parent_nodes)
        ):
            return CombineMetricsNodeParentCombinerOutput()

        # To keep the type checker happy, create a new list of that contains the non-None parents given the check above.
        new_parent_nodes: List[BaseOutput[SourceDataSetT]] = [
            result.combined_node for result in results_of_visiting_parent_nodes
            if result.combined_node is not None
        ]

        if self._node_in_other_dag_to_visit.functionally_identical(node):
            return CombineMetricsNodeParentCombinerOutput[SourceDataSetT](
                node.with_new_parents(tuple(new_parent_nodes))
            )

        return CombineMetricsNodeParentCombinerOutput()

    def visit_source_node(  # noqa: D
        self, node: ReadSqlSourceNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        return self._default_handler(node)

    def visit_join_to_base_output_node(  # noqa: D
        self, node: JoinToBaseOutputNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        return self._default_handler(node)

    def visit_join_aggregated_measures_by_groupby_columns_node(  # noqa: D
        self, node: JoinAggregatedMeasuresByGroupByColumnsNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        return self._default_handler(node)

    def visit_aggregate_measures_node(  # noqa: D
        self, node: AggregateMeasuresNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        results_of_visiting_parent_nodes = self._process_parents(node)
        if results_of_visiting_parent_nodes is None or any(
            tuple(result.combined_node is None for result in results_of_visiting_parent_nodes)
        ):
            return CombineMetricsNodeParentCombinerOutput()

        if not isinstance(self._node_in_other_dag_to_visit, AggregateMeasuresNode):
            return CombineMetricsNodeParentCombinerOutput()

        assert len(results_of_visiting_parent_nodes) == 1
        combined_parent_node = results_of_visiting_parent_nodes[0].combined_node
        assert combined_parent_node is not None
        return CombineMetricsNodeParentCombinerOutput(
            AggregateMeasuresNode(
                parent_node=combined_parent_node,
                metric_input_measure_specs=(
                    node.metric_input_measure_specs + self._node_in_other_dag_to_visit.metric_input_measure_specs
                ),
            )
        )

    def visit_compute_metrics_node(  # noqa: D
        self, node: ComputeMetricsNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        return CombineMetricsNodeParentCombinerOutput()

    def visit_order_by_limit_node(  # noqa: D
        self, node: OrderByLimitNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        return CombineMetricsNodeParentCombinerOutput()

    def visit_where_constraint_node(  # noqa: D
        self, node: WhereConstraintNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        return self._default_handler(node)

    def visit_write_to_result_dataframe_node(  # noqa: D
        self, node: WriteToResultDataframeNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        return CombineMetricsNodeParentCombinerOutput()

    def visit_write_to_result_table_node(  # noqa: D
        self, node: WriteToResultTableNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        return CombineMetricsNodeParentCombinerOutput()

    def visit_pass_elements_filter_node(  # noqa: D
        self, node: FilterElementsNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        results_of_visiting_parent_nodes = self._process_parents(node)
        if results_of_visiting_parent_nodes is None or any(
            tuple(result.combined_node is None for result in results_of_visiting_parent_nodes)
        ):
            return CombineMetricsNodeParentCombinerOutput()

        if not isinstance(self._node_in_other_dag_to_visit, FilterElementsNode):
            return CombineMetricsNodeParentCombinerOutput()

        assert len(results_of_visiting_parent_nodes) == 1
        combined_parent_node = results_of_visiting_parent_nodes[0].combined_node
        assert combined_parent_node is not None
        return CombineMetricsNodeParentCombinerOutput(
            FilterElementsNode(
                parent_node=combined_parent_node,
                include_specs=(node.include_specs + self._node_in_other_dag_to_visit.include_specs),
            )
        )

    def visit_combine_metrics_node(  # noqa: D
        self, node: CombineMetricsNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        return CombineMetricsNodeParentCombinerOutput()

    def visit_constrain_time_range_node(  # noqa: D
        self, node: ConstrainTimeRangeNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        return self._default_handler(node)

    def visit_join_over_time_range_node(  # noqa: D
        self, node: JoinOverTimeRangeNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        return self._default_handler(node)

    def visit_semi_additive_join_node(  # noqa: D
        self, node: SemiAdditiveJoinNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        return self._default_handler(node)

    def visit_metric_time_dimension_transform_node(  # noqa: D
        self, node: MetricTimeDimensionTransformNode[SourceDataSetT]
    ) -> CombineMetricsNodeParentCombinerOutput:
        return self._default_handler(node)
