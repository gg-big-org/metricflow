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
        self._log_level = logging.ERROR

    def _log_visit_node_type(self, node: DataflowPlanNode[SourceDataSetT]) -> None:
        logger.log(level=self._log_level, msg=f"Visiting {node}")

    def _log_combine_failure(
        self,
        left_node: DataflowPlanNode[SourceDataSetT],
        right_node: DataflowPlanNode[SourceDataSetT],
        combine_failure_reason: Optional[str] = None,
    ) -> None:
        if combine_failure_reason is None:
            prefix = "Combined nodes:"
        else:
            prefix = f"Because {combine_failure_reason}, unable to combine nodes:"
        logger.log(level=self._log_level, msg=f"{prefix} left_node={left_node} right_node={right_node}")

    def _log_combine_success(
        self,
        left_node: DataflowPlanNode[SourceDataSetT],
        right_node: DataflowPlanNode[SourceDataSetT],
        combined_node: DataflowPlanNode[SourceDataSetT],
    ) -> None:
        logger.log(
            level=self._log_level,
            msg=f"Combined left_node={left_node} right_node={right_node} combined_node: {combined_node}",
        )

    def _process_parents(
        self, current_right_node: BaseOutput[SourceDataSetT]
    ) -> Sequence[ComputeMetricsBranchCombinerResult[SourceDataSetT]]:  # noqa: D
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
        # This means that the structure of the left and right DAGs are different, so there's no way to combine them
        if len(self._current_left_node.parent_nodes) != len(current_right_node.parent_nodes):
            self._log_combine_failure(
                left_node=self._current_left_node,
                right_node=current_right_node,
                combine_failure_reason="parent counts are unequal",
            )
            return ComputeMetricsBranchCombinerResult()

        results_of_visiting_parent_nodes = self._process_parents(current_right_node)
        if any(tuple(result.combined_branch is None for result in results_of_visiting_parent_nodes)):
            self._log_combine_failure(
                left_node=self._current_left_node,
                right_node=current_right_node,
                combine_failure_reason="not all parents could be combined",
            )
            return ComputeMetricsBranchCombinerResult()

        # To keep the type checker happy, create a new list of that contains the non-None parents given the check above.
        new_parent_nodes: Tuple[BaseOutput[SourceDataSetT], ...] = tuple(
            result.combined_branch for result in results_of_visiting_parent_nodes if result.combined_branch is not None
        )

        # If the parent nodes were combined, and the left node is the same as the right node, then the left and right
        # nodes can be combined.
        if self._current_left_node.functionally_identical(current_right_node):
            combined_node = current_right_node.with_new_parents(new_parent_nodes)
            self._log_combine_success(
                left_node=self._current_left_node, right_node=current_right_node, combined_node=combined_node
            )
            return ComputeMetricsBranchCombinerResult[SourceDataSetT](combined_node)

        self._log_combine_failure(
            left_node=self._current_left_node,
            right_node=current_right_node,
            combine_failure_reason="there are functional differences",
        )
        return ComputeMetricsBranchCombinerResult()

    def visit_source_node(  # noqa: D
        self, node: ReadSqlSourceNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        self._log_visit_node_type(node)
        return self._default_handler(node)

    def visit_join_to_base_output_node(  # noqa: D
        self, node: JoinToBaseOutputNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        self._log_visit_node_type(node)
        return self._default_handler(node)

    def visit_join_aggregated_measures_by_groupby_columns_node(  # noqa: D
        self, node: JoinAggregatedMeasuresByGroupByColumnsNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        self._log_visit_node_type(node)
        return self._default_handler(node)

    def visit_aggregate_measures_node(  # noqa: D
        self, node: AggregateMeasuresNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        self._log_visit_node_type(node)
        current_right_node = node

        if len(self._current_left_node.parent_nodes) != len(current_right_node.parent_nodes):
            self._log_combine_failure(
                left_node=self._current_left_node,
                right_node=current_right_node,
                combine_failure_reason="parent counts are unequal",
            )
            return ComputeMetricsBranchCombinerResult()

        results_of_visiting_parent_nodes = self._process_parents(current_right_node)
        if any(tuple(result.combined_branch is None for result in results_of_visiting_parent_nodes)):
            self._log_combine_failure(
                left_node=self._current_left_node,
                right_node=current_right_node,
                combine_failure_reason="not all parents could be combined",
            )
            return ComputeMetricsBranchCombinerResult()

        if not isinstance(self._current_left_node, current_right_node.__class__):
            self._log_combine_failure(
                left_node=self._current_left_node,
                right_node=current_right_node,
                combine_failure_reason=f"left node is not a {current_right_node.__class__.__name__}",
            )
            return ComputeMetricsBranchCombinerResult()

        assert len(results_of_visiting_parent_nodes) == 1
        combined_parent_node = results_of_visiting_parent_nodes[0].combined_branch
        assert combined_parent_node is not None

        combined_metric_input_measure_specs = (
            self._current_left_node.metric_input_measure_specs + current_right_node.metric_input_measure_specs
        )

        for spec in combined_metric_input_measure_specs:
            # Avoid combining branches if the AggregateMeasuresNode specifies a metric with an alias to avoid
            # collisions e.g. two metrics use the same alias for two different measures. This is not always the case,
            # so this could be improved later.
            if spec.alias is not None:
                self._log_combine_failure(
                    left_node=self._current_left_node,
                    right_node=current_right_node,
                    combine_failure_reason=f"Metric input measure spec {spec} has an alias",
                )
                return ComputeMetricsBranchCombinerResult()

        combined_node = AggregateMeasuresNode[SourceDataSetT](
            parent_node=combined_parent_node,
            metric_input_measure_specs=combined_metric_input_measure_specs,
        )
        self._log_combine_success(
            left_node=self._current_left_node,
            right_node=current_right_node,
            combined_node=combined_node,
        )
        return ComputeMetricsBranchCombinerResult(combined_node)

    def visit_compute_metrics_node(  # noqa: D
        self, node: ComputeMetricsNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        current_right_node = node
        self._log_visit_node_type(current_right_node)
        # This means that the structure of the left and right DAGs are different, so there's no way to combine them
        if len(self._current_left_node.parent_nodes) != len(current_right_node.parent_nodes):
            self._log_combine_failure(
                left_node=self._current_left_node,
                right_node=current_right_node,
                combine_failure_reason="parent counts are unequal",
            )
            return ComputeMetricsBranchCombinerResult()

        results_of_visiting_parent_nodes = self._process_parents(current_right_node)
        if any(tuple(result.combined_branch is None for result in results_of_visiting_parent_nodes)):
            self._log_combine_failure(
                left_node=self._current_left_node,
                right_node=current_right_node,
                combine_failure_reason="not all parents could be combined",
            )
            return ComputeMetricsBranchCombinerResult()

        if not isinstance(self._current_left_node, current_right_node.__class__):
            self._log_combine_failure(
                left_node=self._current_left_node,
                right_node=current_right_node,
                combine_failure_reason=f"left node is not a {current_right_node.__class__.__name__}",
            )
            return ComputeMetricsBranchCombinerResult()

        assert len(results_of_visiting_parent_nodes) == 1
        combined_parent_node = results_of_visiting_parent_nodes[0].combined_branch
        assert combined_parent_node is not None
        combined_node = ComputeMetricsNode[SourceDataSetT](
            parent_node=combined_parent_node,
            metric_specs=self._current_left_node.metric_specs + current_right_node.metric_specs,
        )
        self._log_combine_success(
            left_node=self._current_left_node,
            right_node=current_right_node,
            combined_node=combined_node,
        )
        return ComputeMetricsBranchCombinerResult(combined_node)

    def visit_order_by_limit_node(  # noqa: D
        self, node: OrderByLimitNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        self._log_visit_node_type(node)
        current_right_node = node
        self._log_combine_failure(
            left_node=self._current_left_node,
            right_node=current_right_node,
            combine_failure_reason=(
                f"right node is of type {current_right_node.__class__.__name__} which is not yet handled"
            ),
        )
        return ComputeMetricsBranchCombinerResult()

    def visit_where_constraint_node(  # noqa: D
        self, node: WhereConstraintNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        self._log_visit_node_type(node)
        return self._default_handler(node)

    def visit_write_to_result_dataframe_node(  # noqa: D
        self, node: WriteToResultDataframeNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        self._log_visit_node_type(node)
        current_right_node = node
        self._log_combine_failure(
            left_node=self._current_left_node,
            right_node=current_right_node,
            combine_failure_reason=(
                f"right node is of type {current_right_node.__class__.__name__} which is not yet handled"
            ),
        )
        return ComputeMetricsBranchCombinerResult()

    def visit_write_to_result_table_node(  # noqa: D
        self, node: WriteToResultTableNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        self._log_visit_node_type(node)
        current_right_node = node
        self._log_combine_failure(
            left_node=self._current_left_node,
            right_node=current_right_node,
            combine_failure_reason=(
                f"right node is of type {current_right_node.__class__.__name__} which is not yet handled"
            ),
        )
        return ComputeMetricsBranchCombinerResult()

    def visit_pass_elements_filter_node(  # noqa: D
        self, node: FilterElementsNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        self._log_visit_node_type(node)

        current_right_node = node
        if len(self._current_left_node.parent_nodes) != len(current_right_node.parent_nodes):
            self._log_combine_failure(
                left_node=self._current_left_node,
                right_node=current_right_node,
                combine_failure_reason="parent counts are unequal",
            )
            return ComputeMetricsBranchCombinerResult()
        results_of_visiting_parent_nodes = self._process_parents(node)
        if any(tuple(result.combined_branch is None for result in results_of_visiting_parent_nodes)):
            self._log_combine_failure(
                left_node=self._current_left_node,
                right_node=current_right_node,
                combine_failure_reason="not all parents could be combined",
            )
            return ComputeMetricsBranchCombinerResult()

        if not isinstance(self._current_left_node, current_right_node.__class__):
            self._log_combine_failure(
                left_node=self._current_left_node,
                right_node=current_right_node,
                combine_failure_reason=f"left node is not a {current_right_node.__class__.__name__}",
            )
            return ComputeMetricsBranchCombinerResult()

        assert len(results_of_visiting_parent_nodes) == 1
        combined_parent_node = results_of_visiting_parent_nodes[0].combined_branch
        assert combined_parent_node is not None
        combined_node = FilterElementsNode(
            parent_node=combined_parent_node,
            include_specs=(self._current_left_node.include_specs + current_right_node.include_specs),
        )
        self._log_combine_success(
            left_node=self._current_left_node,
            right_node=current_right_node,
            combined_node=combined_node,
        )
        return ComputeMetricsBranchCombinerResult(combined_node)

    def visit_combine_metrics_node(  # noqa: D
        self, node: CombineMetricsNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        self._log_visit_node_type(node)
        current_right_node = node
        self._log_combine_failure(
            left_node=self._current_left_node,
            right_node=current_right_node,
            combine_failure_reason=(
                f"right node is of type {current_right_node.__class__.__name__} which is not yet handled"
            ),
        )
        return ComputeMetricsBranchCombinerResult()

    def visit_constrain_time_range_node(  # noqa: D
        self, node: ConstrainTimeRangeNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        self._log_visit_node_type(node)
        return self._default_handler(node)

    def visit_join_over_time_range_node(  # noqa: D
        self, node: JoinOverTimeRangeNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        self._log_visit_node_type(node)
        return self._default_handler(node)

    def visit_semi_additive_join_node(  # noqa: D
        self, node: SemiAdditiveJoinNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        self._log_visit_node_type(node)
        return self._default_handler(node)

    def visit_metric_time_dimension_transform_node(  # noqa: D
        self, node: MetricTimeDimensionTransformNode[SourceDataSetT]
    ) -> ComputeMetricsBranchCombinerResult:
        self._log_visit_node_type(node)
        return self._default_handler(node)
