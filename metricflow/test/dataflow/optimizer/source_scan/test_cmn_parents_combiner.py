from __future__ import annotations

from _pytest.fixtures import FixtureRequest

from metricflow.dataflow.dataflow_plan import (
    DataflowPlan,
    WriteToResultDataframeNode,
    BaseOutput,
    SourceDataSetT,
)
from metricflow.dataflow.dataflow_plan_to_text import dataflow_plan_as_text
from metricflow.dataflow.optimizer.source_scan.cmn_parents_combiner import (
    CombineMetricsNodeParentsCombiner,
    CombineMetricsNodeParentCombinerOutput,
)
from metricflow.object_utils import random_id
from metricflow.test.dataflow_plan_to_svg import display_graph_if_requested
from metricflow.test.fixtures.model_fixtures import ConsistentIdObjectRepository
from metricflow.test.fixtures.setup_fixtures import MetricFlowTestSessionState
from metricflow.test.plan_utils import assert_plan_snapshot_text_equal


def make_dataflow_plan(node: BaseOutput[SourceDataSetT]) -> DataflowPlan[SourceDataSetT]:  # noqa: D
    return DataflowPlan[SourceDataSetT](
        plan_id=random_id(), sink_output_nodes=[WriteToResultDataframeNode[SourceDataSetT](node)]
    )


def test_node_combination(  # noqa: D
    request: FixtureRequest,
    mf_test_session_state: MetricFlowTestSessionState,
    consistent_id_object_repository: ConsistentIdObjectRepository,
) -> None:
    """Tests combining a single node."""

    source0 = consistent_id_object_repository.simple_model_read_nodes["bookings_source"]
    source1 = consistent_id_object_repository.simple_model_read_nodes["bookings_source"]
    combiner = CombineMetricsNodeParentsCombiner(source0)

    result: CombineMetricsNodeParentCombinerOutput = source1.accept(combiner)
    assert result.combined_node

    dataflow_plan = make_dataflow_plan(result.combined_node)
    assert_plan_snapshot_text_equal(
        request=request,
        mf_test_session_state=mf_test_session_state,
        plan=dataflow_plan,
        plan_snapshot_text=dataflow_plan_as_text(dataflow_plan),
    )

    display_graph_if_requested(
        request=request,
        mf_test_session_state=mf_test_session_state,
        dag_graph=dataflow_plan,
    )
