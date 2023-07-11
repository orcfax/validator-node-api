"""Tests to help us understand that the helpers used in the validator
are working.
"""

import base64
import json

import pytest

from src.validator_node_api.helpers import (
    _select_from_db,
    _update_contended,
    create_base64_payload,
    orcfax_fraction,
    orcfax_round,
)

select_tests = [
    (
        "ADA-USD",
        2,
        "SELECT node_id, raw_data, date_time FROM (SELECT * from data_points WHERE FEED_ID = 'ADA-USD' ORDER BY ROWID DESC LIMIT 2) WHERE contended = FALSE;",
    ),
    (
        "BTC-ETH",
        4,
        "SELECT node_id, raw_data, date_time FROM (SELECT * from data_points WHERE FEED_ID = 'BTC-ETH' ORDER BY ROWID DESC LIMIT 4) WHERE contended = FALSE;",
    ),
]


@pytest.mark.parametrize("feed_id, nodes, result", select_tests)
def test_select_from_db(feed_id, nodes, result):
    """Brittle, and rudimentary test to make sure that the select string
    that we are generating in the select from db helper is accurate.
    This should be backed up with a more thorough database test at some
    point. Right now we are relying on this value being correct.
    """
    res = _select_from_db(feed_id, nodes)
    assert res.strip() == result


update_tests = [
    (
        "ADA-USD",
        3,
        "UPDATE data_points SET contended = TRUE FROM (SELECT * from data_points WHERE FEED_ID = 'ADA-USD' ORDER BY ROWID DESC LIMIT 3) AS alias WHERE data_points.id = alias.id;",
    ),
    (
        "BTC-ETH",
        5,
        "UPDATE data_points SET contended = TRUE FROM (SELECT * from data_points WHERE FEED_ID = 'BTC-ETH' ORDER BY ROWID DESC LIMIT 5) AS alias WHERE data_points.id = alias.id;",
    ),
]


@pytest.mark.parametrize("feed_id, nodes, result", update_tests)
def test_update_contenders(feed_id, nodes, result):
    """Brittle and rudimentary test to make sure that the update
    contenders statement remains accurate. This should be backed up with
    a more thorough database test at some point. Right now we are
    relying on this value being correct.
    """
    res = _update_contended(feed_id, nodes)
    assert res.strip() == result


def test_round():
    """Simple test to ensure that round isn't modified.

    NB. should also be covered in integration tests and other tests
    but the output is important.
    """
    assert orcfax_round(0.11111111116) == 0.1111111112
    assert orcfax_round(0.12345678989) == 0.1234567899
    assert orcfax_round(0.11) == 0.11
    assert orcfax_round(0.1234567) == 0.1234567
    assert orcfax_round(0.1) == 0.1


def test_fraction():
    """Simple test to ensure that fraction isn't modified.

    NB. should also be covered in integration tests and other tests
    but the output is important.
    """
    t1 = orcfax_fraction(0.1)
    assert t1 == (1, 10)
    assert t1[0] / t1[1] == 0.1

    t2 = orcfax_fraction(0.44)
    assert t2 == (11, 25)
    assert t2[0] / t2[1] == 0.44

    t3 = orcfax_fraction(0.0044)
    assert t3 == (11, 2500)
    assert t3[0] / t3[1] == 0.0044

    t4 = orcfax_fraction(1.342)
    assert t4 == (671, 500)
    assert t4[0] / t4[1] == 1.342

    t4 = orcfax_fraction(1.3421111111)
    assert t4 == (13421111111, 10000000000)
    assert t4[0] / t4[1] == 1.3421111111


def test_base64_encoding():
    """Rudimentary tests to make sure our base64 object creation works
    and is reversible.
    """

    t1 = {}
    res = json.loads(base64.b64decode(create_base64_payload(t1))) == t1
    assert res

    t2 = {
        "feed": "name",
        "value": 1,
        "test": "data",
    }
    res = json.loads(base64.b64decode(create_base64_payload(t2))) == t2
    assert res

    t3 = {
        "test": "data",
        "value": 1,
        "feed": "name",
    }
    res = json.loads(base64.b64decode(create_base64_payload(t3))) == t3
    assert res

    t4 = {
        "test": "data",
        "value_1": 1,
        "value_2": [1, 2, 3, "test", 4],
        "feed": "name",
    }
    res = json.loads(base64.b64decode(create_base64_payload(t4))) == t4
    assert res
