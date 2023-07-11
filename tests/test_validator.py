"""Tests for validator functions in this repository."""

import datetime
from datetime import timezone
from typing import Final

import pytest
import time_machine

from src.validator_node_api.validation_algorithm import (
    check_node_timestamps,
    check_node_uniqueness,
)
from src.validator_node_api.validator_types import NodeData

UTC_TIME_FORMAT: Final[str] = "%Y-%m-%dT%H:%M:%SZ"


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


valid_objs = [
    get_node_obj(timestamp="2012-01-14T12:29:50Z"),
    get_node_obj(timestamp="2012-01-14T12:29:01Z"),
    get_node_obj(timestamp="2012-01-14T12:28:59Z"),
    get_node_obj(timestamp="2012-01-14T12:29:30Z"),
    get_node_obj(timestamp="2012-01-14T12:29:10Z"),
]

three_valid_objs = [
    get_node_obj(timestamp="2012-01-14T12:29:59Z"),
    get_node_obj(timestamp="2012-01-14T12:28:53Z"),
    get_node_obj(timestamp="2012-01-14T12:28:55Z"),
    get_node_obj(timestamp="2012-01-14T12:05:01Z"),
    get_node_obj(timestamp="2012-01-14T11:00:10Z"),
]

time_validity_tests = [(valid_objs, 5), (three_valid_objs, 3)]


@time_machine.travel(datetime.datetime(2012, 1, 14, 12, 30, 2, tzinfo=timezone.utc))
@pytest.mark.parametrize("nodes,valid_node_count", time_validity_tests)
def test_check_node_timestamps(nodes, valid_node_count):
    """Ensure the main function for the template repository returns
    None.
    """
    # Verify time is frozen and our date formatting works.
    assert datetime.datetime.now(timezone.utc) == datetime.datetime(
        2012, 1, 14, 12, 30, 2, tzinfo=timezone.utc
    )
    timestamp = datetime.datetime.strptime("2012-01-14T12:30:02Z", UTC_TIME_FORMAT)
    assert timestamp == datetime.datetime(2012, 1, 14, 12, 30, 2)
    # Validate the node count for our inputs.
    valid_nodes = check_node_timestamps(nodes)
    assert len(valid_nodes) == valid_node_count


unique_objs = [
    get_node_obj(node_id="badf00d"),
    get_node_obj(node_id="ba5eba11"),
    get_node_obj(node_id="cafef00d"),
]

one_unique_obj = [
    get_node_obj(node_id="cafef00d"),
    # Add timestamp to ensure complete uniqueness of object.
    get_node_obj(timestamp="2012-01-14T12:29:59Z", node_id="badf00d"),
    get_node_obj(timestamp="2012-01-14T12:29:58Z", node_id="badf00d"),
    get_node_obj(timestamp="2012-01-14T12:29:57Z", node_id="badf00d"),
    get_node_obj(timestamp="2012-01-14T12:29:56Z", node_id="badf00d"),
    get_node_obj(timestamp="2012-01-14T12:29:55Z", node_id="badf00d"),
]


unique_validity_tests = [
    (unique_objs, 3),
    (one_unique_obj, 1),
]


@pytest.mark.parametrize("nodes,valid_node_count", unique_validity_tests)
def test_uniqueness_checks(nodes, valid_node_count):
    """Ensure non-unique nodes are ejected from contention."""
    valid_nodes = check_node_uniqueness(nodes)
    assert len(valid_nodes) == valid_node_count
