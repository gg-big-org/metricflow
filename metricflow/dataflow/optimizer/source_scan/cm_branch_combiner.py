from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Generic, Optional, List, Sequence, Tuple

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
class ComputeMetricsBranchCombinerResult(Generic[SourceDataSetT]):  # noqa: D
    # Perhaps adding more metadata about how nodes got combined would be useful.
    combined_branch: Optional[BaseOutput[SourceDataSetT]] = None

    @property
    def combined(self) -> bool:
        """Returns true if this result indicates that the branch could be combined."""
        return self.combined_branch is not None

    @property
    def checked_combined_branch(self) -> BaseOutput[SourceDataSetT]:  # noqa: D
        assert self.combined_branch is not None
        return self.combined_branch


class ComputeMetricsBranchCombiner(
    Generic[SourceDataSetT], DataflowPlanNodeVisitor[SourceDataSetT, ComputeMetricsBranchCombinerResult]
):
    """Combines branches where the root notes are ComputeMetricsNodes.

    TODO: Add better description.
    """

    def __init__(self, left_branch_node: BaseOutput[SourceDataSetT]) -> None:  # noqa: D
        self._current_left_node: DataflowPlanNode[SourceDataSetT] = left_branch_node

    def _process_parents(
        self, current_right_node: BaseOutput[SourceDataSetT]
    ) -> Optional[Sequence[ComputeMetricsBranchCombinerResult[SourceDataSetT]]]:  # noqa: D
        # This means that the structure of the left and right DAGs are different, so there's no way to combine them
        if len(current_right_node.parent_nodes) != len(self._current_left_node.parent_nodes):
            return None

        results_of_visiting_parent_nodes: List[ComputeMetricsBranchCombinerResult] = []

        for i, right_node_parent_node in enumerate(current_right_node.parent_nodes):
            left_position_before_recursion = self._current_left_node
            self._current_left_node = self._current_left_node.parent_nodes[i]
            results_of_visiting_parent_nodes.append(right_node_parent_node.accept(self))
            self._current_left_node = left_position_before_recursion

        return results_of_visiting_parent_nodes

    def _default_handler(  # noqa: D
        self, current_right_node: BaseOutput[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult[SourceDataSetT]:
        results_of_visiting_parent_nodes = self._process_parents(current_right_node)
        if results_of_visiting_parent_nodes is None or any(
            tuple(result.combined_branch is None for result in results_of_visiting_parent_nodes)
        ):
            return ComputeMetricsBranchCombinerResult()

        # To keep the type checker happy, create a new list of that contains the non-None parents given the check above.
        new_parent_nodes: Tuple[BaseOutput[SourceDataSetT], ...] = tuple(
            result.combined_branch for result in results_of_visiting_parent_nodes if result.combined_branch is not None
        )

        # If the parent nodes were combined, and the left node is the same as the right node, then the left and right
        # nodes can be combined.
        if self._current_left_node.functionally_identical(current_right_node):
            return ComputeMetricsBranchCombinerResult[SourceDataSetT](
                current_right_node.with_new_parents(new_parent_nodes)
            )

        return ComputeMetricsBranchCombinerResult()

    def visit_source_node(  # noqa: D
        self, node: ReadSqlSourceNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        return self._default_handler(node)

    def visit_join_to_base_output_node(  # noqa: D
        self, node: JoinToBaseOutputNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        return self._default_handler(node)

    def visit_join_aggregated_measures_by_groupby_columns_node(  # noqa: D
        self, node: JoinAggregatedMeasuresByGroupByColumnsNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        return self._default_handler(node)

    def visit_aggregate_measures_node(  # noqa: D
        self, node: AggregateMeasuresNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        results_of_visiting_parent_nodes = self._process_parents(node)
        if results_of_visiting_parent_nodes is None or any(
            tuple(result.combined_branch is None for result in results_of_visiting_parent_nodes)
        ):
            return ComputeMetricsBranchCombinerResult()

        if not isinstance(self._current_left_node, AggregateMeasuresNode):
            return ComputeMetricsBranchCombinerResult()

        assert len(results_of_visiting_parent_nodes) == 1
        combined_parent_node = results_of_visiting_parent_nodes[0].combined_branch
        assert combined_parent_node is not None
        return ComputeMetricsBranchCombinerResult(
            AggregateMeasuresNode(
                parent_node=combined_parent_node,
                metric_input_measure_specs=(
                    node.metric_input_measure_specs + self._current_left_node.metric_input_measure_specs
                ),
            )
        )

    def visit_compute_metrics_node(  # noqa: D
        self, node: ComputeMetricsNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        return self._default_handler(node)

    def visit_order_by_limit_node(  # noqa: D
        self, node: OrderByLimitNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        return ComputeMetricsBranchCombinerResult()

    def visit_where_constraint_node(  # noqa: D
        self, node: WhereConstraintNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        return self._default_handler(node)

    def visit_write_to_result_dataframe_node(  # noqa: D
        self, node: WriteToResultDataframeNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        return ComputeMetricsBranchCombinerResult()

    def visit_write_to_result_table_node(  # noqa: D
        self, node: WriteToResultTableNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        return ComputeMetricsBranchCombinerResult()

    def visit_pass_elements_filter_node(  # noqa: D
        self, node: FilterElementsNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        results_of_visiting_parent_nodes = self._process_parents(node)
        if results_of_visiting_parent_nodes is None or any(
            tuple(result.combined_branch is None for result in results_of_visiting_parent_nodes)
        ):
            return ComputeMetricsBranchCombinerResult()

        if not isinstance(self._current_left_node, FilterElementsNode):
            return ComputeMetricsBranchCombinerResult()

        assert len(results_of_visiting_parent_nodes) == 1
        combined_parent_node = results_of_visiting_parent_nodes[0].combined_branch
        assert combined_parent_node is not None
        return ComputeMetricsBranchCombinerResult(
            FilterElementsNode(
                parent_node=combined_parent_node,
                include_specs=(node.include_specs + self._current_left_node.include_specs),
            )
        )

    def visit_combine_metrics_node(  # noqa: D
        self, node: CombineMetricsNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        return ComputeMetricsBranchCombinerResult()

    def visit_constrain_time_range_node(  # noqa: D
        self, node: ConstrainTimeRangeNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        return self._default_handler(node)

    def visit_join_over_time_range_node(  # noqa: D
        self, node: JoinOverTimeRangeNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        return self._default_handler(node)

    def visit_semi_additive_join_node(  # noqa: D
        self, node: SemiAdditiveJoinNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        return self._default_handler(node)

    def visit_metric_time_dimension_transform_node(  # noqa: D
        self, node: MetricTimeDimensionTransformNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        return self._default_handler(node)
