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
    DataflowPlanNode, SinkOutput,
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
            result.combined_branch for result in results_of_visiting_parent_nodes
            if result.combined_branch is not None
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


@dataclass(frozen=True)
class OptimizerResult(Generic[SourceDataSetT]):  # noqa: D
    base_output_node: Optional[BaseOutput[SourceDataSetT]] = None
    sink_node: Optional[SinkOutput[SourceDataSetT]] = None

    @property
    def optimized_with_base_output(self) -> bool:  # noqa: D
        return self.base_output_node is not None

    @property
    def checked_based_output_node(self) -> bool:  # noqa: D
        return self.base_output_node


class Optimizer(
    Generic[SourceDataSetT], DataflowPlanNodeVisitor[SourceDataSetT, OptimizerResult[SourceDataSetT]]
):
    def __init__(self, other_dag_root_node: BaseOutput[SourceDataSetT]) -> None:  # noqa: D
        self._node_in_other_dag_to_visit: DataflowPlanNode[SourceDataSetT] = other_dag_root_node

    def _process_parents(
        self, node: BaseOutput[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:  # noqa: D
        if len(node.parent_nodes) > 1:
            return OptimizerResult[SourceDataSetT]()
        parent_node = node.parent_nodes[0]
        return parent_node.accept(self)

    def visit_source_node(  # noqa: D
        self, node: ReadSqlSourceNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        return OptimizerResult[SourceDataSetT]()

    def visit_join_to_base_output_node(  # noqa: D
        self, node: JoinToBaseOutputNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        return OptimizerResult[SourceDataSetT]()

    def visit_join_aggregated_measures_by_groupby_columns_node(  # noqa: D
        self, node: JoinAggregatedMeasuresByGroupByColumnsNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        return OptimizerResult[SourceDataSetT]()

    def visit_aggregate_measures_node(  # noqa: D
        self, node: AggregateMeasuresNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        return OptimizerResult[SourceDataSetT]()

    def visit_compute_metrics_node(  # noqa: D
        self, node: ComputeMetricsNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        optimized_parent_result: OptimizerResult = node.parent_node.accept(self)
        if optimized_parent_result.optimized_with_base_output:
            return ComputeMetricsNode(
                parent_node=optimized_parent_result.base_output_node,
                metric_specs=node.metric_specs,
            )

        return node

    def visit_order_by_limit_node(  # noqa: D
        self, node: OrderByLimitNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        return OptimizerResult[SourceDataSetT]()

    def visit_where_constraint_node(  # noqa: D
        self, node: WhereConstraintNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        return OptimizerResult[SourceDataSetT]()

    def visit_write_to_result_dataframe_node(  # noqa: D
        self, node: WriteToResultDataframeNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        return OptimizerResult[SourceDataSetT]()

    def visit_write_to_result_table_node(  # noqa: D
        self, node: WriteToResultTableNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        return OptimizerResult[SourceDataSetT]()

    def visit_pass_elements_filter_node(  # noqa: D
        self, node: FilterElementsNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        return OptimizerResult[SourceDataSetT]()

    def visit_combine_metrics_node(  # noqa: D
        self, node: CombineMetricsNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:

        # The parent node of the CombineMetricsNode can be either ComputeMetricsNodes or CombineMetricsNodes
        optimized_parent_branch = []
        for parent_branch in node.parent_nodes:
            result: OptimizerResult = parent_branch.accept(self)

            assert result.sink_node is None, (
                f"Traversing the parents of of {node.__class__.__name__} should not have produced any "
                f"{SinkOutput.__class__.__name__} nodes"
            )

            if result.base_output_node:
                optimized_parent_branch.append(result.base_output_node)
            else:
                optimized_parent_branch.append(parent_branch)

        # Branches in this list can't be combined any further
        combined_parent_branches: List[BaseOutput[SourceDataSetT]] = []

        """
        <CombineMetricsNode>
            <ComputeMetricsNode>
                <AggregateMeasuresNode>
                </AggregateMeasuresNode>
            </ComputeMetricsNode>
            <ComputeMetricsNode>
                <AggregateMeasuresNode>
                </AggregateMeasuresNode>
            </ComputeMetricsNode>
        </CombineMetricsNode>
        """

        for optimized_parent_branch in optimized_parent_branch:
            new_combined_parent_branches: List[BaseOutput[SourceDataSetT]] = []
            if len(combined_parent_branches) == 0:
                combined_parent_branches.append(optimized_parent_branch)
                continue

            for combined_parent_node in combined_parent_branches:
                combiner = ComputeMetricsBranchCombiner(left_branch_node=combined_parent_node)
                combiner_result: ComputeMetricsBranchCombinerResult = optimized_parent_branch.accept(combiner)
                if combiner_result.combined:
                    new_combined_parent_branches.append(combiner_result.checked_combined_branch)
                else:
                    new_combined_parent_branches.append(optimized_parent_branch)

            combined_parent_branches = new_combined_parent_branches
        
        assert len(combined_parent_branches) > 0
        
        if len(combined_parent_branches) == 1:
            return OptimizerResult[SourceDataSetT](base_output_node=combined_parent_branches[0])
        
        return OptimizerResult[SourceDataSetT](
            base_output_node=CombineMetricsNode(
                parent_nodes=combined_parent_branches
            )
        )

    def visit_constrain_time_range_node(  # noqa: D
        self, node: ConstrainTimeRangeNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        return OptimizerResult[SourceDataSetT]()

    def visit_join_over_time_range_node(  # noqa: D
        self, node: JoinOverTimeRangeNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        return OptimizerResult[SourceDataSetT]()

    def visit_semi_additive_join_node(  # noqa: D
        self, node: SemiAdditiveJoinNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        return OptimizerResult[SourceDataSetT]()

    def visit_metric_time_dimension_transform_node(  # noqa: D
        self, node: MetricTimeDimensionTransformNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        return OptimizerResult[SourceDataSetT]()