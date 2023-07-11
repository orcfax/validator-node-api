"""Tests for arkly functions in this repository."""

import contextvars

from src.validator_node_api import feeds
from src.validator_node_api.send_to_arkly import _retrieve_tx_id, make_metadata_tags
from src.validator_node_api.validator_types import NodeData


def test_make_tags(default_ctx: contextvars.Context):
    """Test that the output of test_make_tags is consistent unless
    actively changed.
    """

    feed_obj = feeds.FeedObj(
        feed_type=feeds.FEED_TYPE_CNT,
        identifier="ADA-USD",
        name="ADA-USD",
        pair_1="ADA",
        pair_2="USD",
        selected_node=None,
        prefix="CER",
    )
    node = NodeData
    node.validation_timestamp = "2024-01-01T18:20:00Z"
    feed_obj.selected_node = node

    datum = {}
    fact_statement = {}

    datum["feed_id"] = "CER/ADA-USD/123"
    datum["body"] = {}
    datum["body"]["numerator"] = 1
    datum["body"]["denominator"] = 2
    fact_statement["type"] = "fs_type"
    fact_statement["text"] = "the value of 123"
    fact_statement["description"] = "fs_description"

    tags = make_metadata_tags(
        ctx=default_ctx,
        feed_obj=feed_obj,
        datum=datum,
        fact_statement=fact_statement,
        fact_identifier="urn:orcfax:12345",
    )
    tag_list = tags["tags"]
    assert isinstance(tag_list, list)
    assert len(tag_list) > 0

    expected_keys = [
        "System Identifier",
        "System Name",
        "System Version",
        "Package Version",
        "Feed Name",
        "Feed Type",
        "Fact Datum URN",
        "Fact Datum Identifier",
        "Fact Description",
        "Fact Datum Value",
        "Fact Validation Date",
        "Source Organization",
    ]

    returned_keys = [list(item.values())[0] for item in tag_list]
    for key in expected_keys:
        assert key in returned_keys

    expected_values = [
        "urn:orcfax:system:00000000-0000-0000-0000-000000000000",
        "Orcfax Node",
        "Orcfax Node (0.0.0-dev)",
        "3",
        "CER/ADA-USD/123",
        "ADA-USD",
        "currentExchangeRate",
        "urn:orcfax:12345",
        "12345",
        "the value of 123",
        "0.5",
        "2024-01-01T18:20:00Z",
        "Orcfax",
        "1704133200",
        "1704067200",
        "1704067200",
        "1704067200",
        "1704067200",
        "1704132000",
    ]

    returned_values = [list(item.values())[1] for item in tag_list]
    for value in expected_values:
        assert value in returned_values


def test_retrieve_tx_id():
    """Ensure that that retrieving Tx ID from an Arkly return does as
    anticipated.
    """

    arkly_resp = {
        "transaction_id": "5IkyDmRO9LGUIXf_vyKUAGgVjJWgJZhrFUAMdM1h8Uk",
        "transaction_link": "https://arweave.app/tx/5IkyDmRO9LGUIXf_vyKUAGgVjJWgJZhrFUAMdM1h8Uk",
        "transaction_status": "PENDING",
        "wallet_balance": "1.003024386021",
    }

    tx_id = _retrieve_tx_id(arkly_resp)
    assert tx_id == "5IkyDmRO9LGUIXf_vyKUAGgVjJWgJZhrFUAMdM1h8Uk"
