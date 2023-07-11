"""Test select node functionality."""

import pytest

from src.validator_node_api.select_node import select_median_contending_nodes
from src.validator_node_api.validator_types import NodeData


def get_node_obj(
    timestamp="2012-01-14T12:30:02Z", node_id="12345", calculated_value=0.0
) -> NodeData:
    """Placeholder until we turn this into a proper generator class for
    testing.
    """
    message_obj = {}
    message_obj["timestamp"] = timestamp
    message_obj["raw"] = [{}, {}, {}]
    message_obj["data_points"] = [0.0, 0.0, 0.0]
    message_obj["calculated_value"] = f"{calculated_value}"
    message_obj["feed"] = "TEST-TEST"
    message_obj["identity"] = {}
    message_obj["content_signature"] = ""
    message_obj["errors"] = []
    node = NodeData(message=message_obj)
    node.node_id = node_id
    return node


test_five_values = [
    get_node_obj(calculated_value=0.25245),
    get_node_obj(calculated_value=0.2525),
    get_node_obj(calculated_value=0.2531766798),
    get_node_obj(calculated_value=0.2535),
    get_node_obj(calculated_value=0.2545),
]

test_four_values = [
    get_node_obj(calculated_value=0.252171),
    get_node_obj(calculated_value=0.2522306465),
    get_node_obj(calculated_value=0.2523),
    get_node_obj(calculated_value=0.252093),
]

test_three_values = [
    get_node_obj(calculated_value=0.2467539516),
    get_node_obj(calculated_value=0.2468),
    get_node_obj(calculated_value=0.2467539516),
]

test_non_matching_values = [
    get_node_obj(calculated_value=0.3467539516),
    get_node_obj(calculated_value=0.2468),
    get_node_obj(calculated_value=0.1467539516),
    get_node_obj(calculated_value=0.0),
]

test_wide_range_values = [
    get_node_obj(calculated_value=0.3467539516),
    get_node_obj(calculated_value=0.2468),
    get_node_obj(calculated_value=0.1467539516),
]

median_tests = [
    (test_five_values, 0.2531766798, 1),
    (test_four_values, 0.2522, 2),
    (test_three_values, 0.2467539516, 2),
    (test_non_matching_values, 0.1968, 0),
    (test_wide_range_values, 0.2468, 1),
]


@pytest.mark.parametrize("nodes, expected_median, selected_len", median_tests)
def test_select_median(nodes, expected_median, selected_len):
    """Ensure that the select_median function works as anticipated."""
    median_value, nodes_selected = select_median_contending_nodes(nodes)
    assert median_value == expected_median
    assert len(nodes_selected) == selected_len
