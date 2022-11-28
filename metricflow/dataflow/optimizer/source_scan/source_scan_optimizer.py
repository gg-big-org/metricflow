import logging
from dataclasses import dataclass
from typing import Generic, List, Optional, Union

from metricflow.dag.id_generation import IdGeneratorRegistry, OPTIMIZED_DATAFLOW_PLAN_PREFIX
from metricflow.dataflow.dataflow_plan import (
    SourceDataSetT,
    DataflowPlanNodeVisitor,
    BaseOutput,
    ReadSqlSourceNode,
    JoinToBaseOutputNode,
    JoinAggregatedMeasuresByGroupByColumnsNode,
    AggregateMeasuresNode,
    ComputeMetricsNode,
    OrderByLimitNode,
    WhereConstraintNode,
    WriteToResultDataframeNode,
    WriteToResultTableNode,
    FilterElementsNode,
    CombineMetricsNode,
    SinkOutput,
    ConstrainTimeRangeNode,
    JoinOverTimeRangeNode,
    SemiAdditiveJoinNode,
    MetricTimeDimensionTransformNode,
    DataflowPlan,
    DataflowPlanNode,
)
from metricflow.dataflow.dataflow_plan_to_text import dataflow_dag_as_text
from metricflow.dataflow.optimizer.source_scan.cm_branch_combiner import (
    ComputeMetricsBranchCombiner,
    ComputeMetricsBranchCombinerResult,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class OptimizerResult(Generic[SourceDataSetT]):  # noqa: D
    base_output_node: Optional[BaseOutput[SourceDataSetT]] = None
    sink_node: Optional[SinkOutput[SourceDataSetT]] = None

    @property
    def is_base_output(self) -> bool:  # noqa: D
        return self.base_output_node is not None

    @property
    def checked_base_output_result(self) -> BaseOutput[SourceDataSetT]:  # noqa: D
        assert self.base_output_node, f"Expected the result of traversal to produce a {BaseOutput}"
        return self.base_output_node


class SourceScanOptimizer(
    Generic[SourceDataSetT], DataflowPlanNodeVisitor[SourceDataSetT, OptimizerResult[SourceDataSetT]]
):
    """Reduces the number of scans (read data) required in a dataflow plan.

    TODO: Add more details.
    """

    def __init__(self) -> None:  # noqa: D
        self._log_level = logging.ERROR

    def _log(self, message: str) -> None:
        logger.log(level=self._log_level, msg=message)

    def _log_visit_node_type(self, node: DataflowPlanNode[SourceDataSetT]) -> None:
        self._log(f"Visiting {node}")

    def _default_base_node_handler(
        self,
        node: Union[
            OrderByLimitNode[SourceDataSetT],
            WhereConstraintNode[SourceDataSetT],
        ],
    ) -> OptimizerResult[SourceDataSetT]:
        optimized_parent_result: OptimizerResult = node.parent_node.accept(self)
        return OptimizerResult(
            base_output_node=node.with_new_parents((optimized_parent_result.checked_base_output_result,))
        )

    def _default_sink_node_handler(
        self,
        node: Union[
            WriteToResultDataframeNode[SourceDataSetT],
            WriteToResultTableNode[SourceDataSetT],
        ],
    ) -> OptimizerResult[SourceDataSetT]:
        optimized_parent_result: OptimizerResult = node.parent_node.accept(self)
        return OptimizerResult(sink_node=node.with_new_parents((optimized_parent_result.checked_base_output_result,)))

    def visit_source_node(self, node: ReadSqlSourceNode[SourceDataSetT]) -> OptimizerResult[SourceDataSetT]:  # noqa: D
        self._log_visit_node_type(node)
        return OptimizerResult[SourceDataSetT]()

    def visit_join_to_base_output_node(  # noqa: D
        self, node: JoinToBaseOutputNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        self._log_visit_node_type(node)
        return OptimizerResult[SourceDataSetT]()

    def visit_join_aggregated_measures_by_groupby_columns_node(  # noqa: D
        self, node: JoinAggregatedMeasuresByGroupByColumnsNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        self._log_visit_node_type(node)
        return OptimizerResult[SourceDataSetT]()

    def visit_aggregate_measures_node(  # noqa: D
        self, node: AggregateMeasuresNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        self._log_visit_node_type(node)
        return OptimizerResult[SourceDataSetT]()

    def visit_compute_metrics_node(  # noqa: D
        self, node: ComputeMetricsNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        self._log_visit_node_type(node)
        optimized_parent_result: OptimizerResult = node.parent_node.accept(self)
        if optimized_parent_result.is_base_output:
            return OptimizerResult[SourceDataSetT](
                base_output_node=ComputeMetricsNode(
                    parent_node=optimized_parent_result.checked_base_output_result,
                    metric_specs=node.metric_specs,
                )
            )

        return OptimizerResult(base_output_node=node)

    def visit_order_by_limit_node(  # noqa: D
        self, node: OrderByLimitNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        self._log_visit_node_type(node)
        return self._default_base_node_handler(node)

    def visit_where_constraint_node(  # noqa: D
        self, node: WhereConstraintNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        self._log_visit_node_type(node)
        return self._default_base_node_handler(node)

    def visit_write_to_result_dataframe_node(  # noqa: D
        self, node: WriteToResultDataframeNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        self._log_visit_node_type(node)
        return self._default_sink_node_handler(node)

    def visit_write_to_result_table_node(  # noqa: D
        self, node: WriteToResultTableNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        self._log_visit_node_type(node)
        return self._default_sink_node_handler(node)

    def visit_pass_elements_filter_node(  # noqa: D
        self, node: FilterElementsNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        self._log_visit_node_type(node)
        return OptimizerResult[SourceDataSetT]()

    def visit_combine_metrics_node(  # noqa: D
        self, node: CombineMetricsNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        self._log_visit_node_type(node)
        # The parent node of the CombineMetricsNode can be either ComputeMetricsNodes or CombineMetricsNodes
        optimized_parent_branches = []

        self._log(f"{node.__class__.__name__} has {len(node.parent_nodes)} parent branches")

        for parent_branch in node.parent_nodes:
            result: OptimizerResult = parent_branch.accept(self)

            assert result.sink_node is None, (
                f"Traversing the parents of of {node.__class__.__name__} should not have produced any "
                f"{SinkOutput.__class__.__name__} nodes"
            )

            assert (
                result.base_output_node is not None
            ), f"Traversing the parents of a combine metrics node should always produce a BaseOutput. Got: {result}"
            optimized_parent_branches.append(result.base_output_node)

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

        self._log(f"After optimization, there are {len(optimized_parent_branches)} branches")

        # Branches in this list can't be combined any further
        combined_parent_branches: List[BaseOutput[SourceDataSetT]] = []
        for optimized_parent_branch in optimized_parent_branches:
            self._log(f"Pass")
            if len(combined_parent_branches) == 0:
                combined_parent_branches.append(optimized_parent_branch)
                continue

            new_combined_parent_branches: List[BaseOutput[SourceDataSetT]] = []
            for combined_parent_branch in combined_parent_branches:
                combiner = ComputeMetricsBranchCombiner(left_branch_node=combined_parent_branch)
                combiner_result: ComputeMetricsBranchCombinerResult = optimized_parent_branch.accept(combiner)
                if combiner_result.combined:
                    self._log(
                        f"Combined branch:\n\n"
                        f"{dataflow_dag_as_text(combined_parent_branch)}\n\n"
                        f"with branch:\n\n"
                        f"{dataflow_dag_as_text(optimized_parent_branch)}\n\n"
                    )
                    new_combined_parent_branches.append(combiner_result.checked_combined_branch)
                else:
                    self._log(
                        f"Couldn't combine branch:\n\n"
                        f"{dataflow_dag_as_text(combined_parent_branch)}\n\n"
                        f"with branch:\n\n"
                        f"{dataflow_dag_as_text(optimized_parent_branch)}\n\n"
                    )
                    new_combined_parent_branches.append(combined_parent_branch)
                    new_combined_parent_branches.append(optimized_parent_branch)
            combined_parent_branches = new_combined_parent_branches

        self._log(f"Got {len(combined_parent_branches)} branches after combination")
        assert len(combined_parent_branches) > 0

        if len(combined_parent_branches) == 1:
            return OptimizerResult[SourceDataSetT](base_output_node=combined_parent_branches[0])

        return OptimizerResult[SourceDataSetT](
            base_output_node=CombineMetricsNode(parent_nodes=combined_parent_branches)
        )

    def visit_constrain_time_range_node(  # noqa: D
        self, node: ConstrainTimeRangeNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        self._log_visit_node_type(node)
        return OptimizerResult[SourceDataSetT]()

    def visit_join_over_time_range_node(  # noqa: D
        self, node: JoinOverTimeRangeNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        self._log_visit_node_type(node)
        return OptimizerResult[SourceDataSetT]()

    def visit_semi_additive_join_node(  # noqa: D
        self, node: SemiAdditiveJoinNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        self._log_visit_node_type(node)
        return OptimizerResult[SourceDataSetT]()

    def visit_metric_time_dimension_transform_node(  # noqa: D
        self, node: MetricTimeDimensionTransformNode[SourceDataSetT]
    ) -> OptimizerResult[SourceDataSetT]:
        self._log_visit_node_type(node)
        return OptimizerResult[SourceDataSetT]()

    def optimize(self, dataflow_plan: DataflowPlan[SourceDataSetT]) -> DataflowPlan[SourceDataSetT]:  # noqa: D
        optimized_result: OptimizerResult[SourceDataSetT] = dataflow_plan.sink_output_node.accept(self)

        plan_id = IdGeneratorRegistry.for_class(self.__class__).create_id(OPTIMIZED_DATAFLOW_PLAN_PREFIX)
        self._log(f"Optimized plan ID is {plan_id}")
        if optimized_result.sink_node:
            return DataflowPlan[SourceDataSetT](
                plan_id=plan_id,
                sink_output_nodes=[optimized_result.sink_node],
            )
        self._log("Optimizer didn't produce a result, so returning the same plan")
        return DataflowPlan[SourceDataSetT](
            plan_id=plan_id,
            sink_output_nodes=[dataflow_plan.sink_output_node],
        )
