"""Tests specific to testing validator types.

The Pydantic classes are the first point in the code where we can
ensure correct data is supplied to the validator for eventual
validation.

Pydantic classes largely determines that the shape of the data is
correct and some of the data is of the correct data type.

We don't currently go deeper into the validation process with
Pydantic but it may be something worth investigating if we explore
Pydantic further.
"""

# pylint: disable=C0103

import json

import pydantic
import pytest

from src.validator_node_api import validator_types

node_data = validator_types.NodeData
cex_data = validator_types.MessageDataCEX
cnt_data = validator_types.MessageDataCNT


cex_good_message_tests = [
    # CEX message with three data points and three raw messages is valid.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}],
            "data_points": [1, 2, 3],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # CEX messages with four data points and four raw messages is valid.
    # CEX message with two data points and two raw messages is invalid.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}, {}],
            "data_points": [1, 1, 1, 1],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Ensure that the string type received from gofer works for the
    # data points. This may fail with some Pydantic float types so
    # ensure we don't use those by accident.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}, {}],
            "data_points": ["1", "1", "1", "1"],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
]


@pytest.mark.parametrize("message", cex_good_message_tests)
def test_good_cex_messages(message):
    """Ensure good messages are received correctly.

    NB. JSON dumps+load mirrors process of collection and receiving
    data.
    """
    msg_json = json.dumps(message)
    res = cex_data(**json.loads(msg_json))
    cex_data.model_validate(res)


cex_bad_message_tests = [
    # CEX message with two data points and three raw messages is invalid.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}],
            "data_points": [1, 1],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # CEX message with three data points and two raw messages is invalid.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}],
            "data_points": [1, 1, 1],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # CEX message with two data points and two raw messages is invalid.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}],
            "data_points": [1, 1],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Data point data types are invalid.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}],
            "data_points": [1, 1, 1, "abc"],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Data point data types are invalid.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}],
            "data_points": [1, 1, 1, []],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Data point data types are invalid.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}],
            "data_points": {},
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Raw data types are invalid.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}, []],
            "data_points": [1, 1, 1, 1],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Raw data types are invalid.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}, 1],
            "data_points": [1, 1, 1, "abc"],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Raw data types are invalid.
    (
        {
            "timestamp": "123",
            "raw": {},
            "data_points": [1, 1, 1, "abc"],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
]


@pytest.mark.parametrize("message", cex_bad_message_tests)
def test_bad_cex_messages(message):
    """Make sure that incorrectly formatted messages raise an
    exception.

    NB. JSON dumps+load mirrors process of collection and receiving
    data.
    """
    msg_json = json.dumps(message)
    with pytest.raises(pydantic.ValidationError):
        cex_data(**json.loads(msg_json))


cnt_good_message_tests = [
    # All data is valid.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}],
            "data_points": [[1], [1]],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    (
        {
            "timestamp": "123",
            "raw": [{}],
            "data_points": [[1], [1]],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    (
        {
            "timestamp": "123",
            "raw": [{}],
            "data_points": [[1, 2], [1, 2]],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
]


@pytest.mark.parametrize("message", cnt_good_message_tests)
def test_good_cnt_messages(message):
    """Make sure that good messages are parsed correctly.

    NB. JSON dumps+load mirrors process of collection and receiving
    data.
    """
    msg_json = json.dumps(message)
    cnt_data(**json.loads(msg_json))


cnt_bad_message_tests = [
    # Data points data type is incorrect.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}],
            "data_points": {},
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Data points count is incorrect.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}],
            "data_points": [],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Data points count is incorrect.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}],
            "data_points": [[]],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Data points count is incorrect.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}],
            "data_points": [[], []],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Data points count is incorrect.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}],
            "data_points": [[1]],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Data points count is incorrect.
    (
        {
            "timestamp": "123",
            "raw": [{}, {}, {}],
            "data_points": [[1], [1], [1]],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Raw data is incorrect length.
    (
        {
            "timestamp": "123",
            "raw": [],
            "data_points": [[1], [1]],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Raw data is incorrect type.
    (
        {
            "timestamp": "123",
            "raw": {},
            "data_points": [[1], [1]],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
    # Raw data is incorrect type.
    (
        {
            "timestamp": "123",
            "raw": 1,
            "data_points": [[1], [1]],
            "calculated_value": "123",
            "feed": "123",
            "identity": {},
            "content_signature": "123",
            "errors": None,
        }
    ),
]


@pytest.mark.parametrize("message", cnt_bad_message_tests)
def test_bad_cnt_messages(message):
    """Make sure that incorrect CNT messages raise an exception.

    NB. JSON dumps+load mirrors process of collection and receiving
    data.
    """
    msg_json = json.dumps(message)
    with pytest.raises(pydantic.ValidationError):
        cnt_data(**json.loads(msg_json))
