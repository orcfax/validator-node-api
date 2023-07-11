"""Test functions associated with cer-feed handling."""

import contextvars
import json
from typing import Final

import pytest

from src.validator_node_api import config
from src.validator_node_api.api import load_cer_feeds
from src.validator_node_api.feeds import FeedObj, get_feeds_lookup, get_feeds_supported

EXAMPLE_CER_FEEDS: Final[
    str
] = """
{
    "meta": {
        "description": "active Orcfax CER feeds",
        "version": "2024.08.12.0001"
    },
    "feeds": [
        {
            "pair": "ADA-BTC",
            "label": "ADA-BTC",
            "interval": 3600,
            "deviation": 5,
            "source": "cex",
            "calculation": "median",
            "status": "showcase",
            "type": "CER"
        },
        {
            "pair": "ADA-DJED",
            "label": "ADA-DJED",
            "interval": 3600,
            "deviation": 5,
            "source": "dex",
            "calculation": "weighted mean",
            "status": "showcase",
            "type": "CER"
        },
        {
            "pair": "ADA-IUSD",
            "label": "ADA-iUSD",
            "interval": 3600,
            "deviation": 5,
            "source": "dex",
            "calculation": "weighted mean",
            "status": "showcase",
            "type": "CER"
        },
        {
            "pair": "IETH-ADA",
            "label": "iETH-ADA",
            "interval": 3600,
            "deviation": 5,
            "source": "cex",
            "calculation": "weighted mean",
            "status": "showcase",
            "type": "CER"
        }
    ]
}
"""


@pytest.mark.asyncio
async def test_load_cer_feeds():
    """Ensure we can read a feeds file and get consistent results from
    different functions. Focus is especially on the structure of the
    output as it is important for the consistency of the data published
    by the oracle.
    """

    config.CTX_FEEDS.set(json.loads(EXAMPLE_CER_FEEDS))
    ctx = contextvars.copy_context()
    feeds = await load_cer_feeds(ctx)
    assert len(feeds) == 4

    ids = [feed.identifier for feed in feeds]
    for item in (
        "ADA-BTC",
        "ADA-DJED",
        "ADA-IUSD",
        "IETH-ADA",
    ):  # guarantee we have values to iterate over.
        assert item in ids

    for item in feeds:
        assert item.prefix == "CER"
        assert item.selected_node is None
        if item.identifier == "ADA-BTC":
            assert item.feed_type == "CEX_PRICE_FEED"
            assert item.pair_1 == "ADA"
            assert item.pair_2 == "BTC"
        if item.identifier == "ADA-DJED":
            assert item.feed_type == "CNT_PRICE_FEED"
            assert item.pair_1 == "ADA"
            assert item.pair_2 == "DJED"
        if item.identifier == "ADA-IUSD":
            assert item.feed_type == "CNT_PRICE_FEED"
            assert item.pair_1 == "ADA"
            assert item.pair_2 == "iUSD"
            assert item.name == "ADA-iUSD"
        if item.identifier == "IETH-ADA":
            assert item.feed_type == "CEX_PRICE_FEED"
            assert item.pair_1 == "iETH"
            assert item.pair_2 == "ADA"
            assert item.name == "iETH-ADA"

    supported_feeds = get_feeds_supported(feeds)
    assert set(supported_feeds) == set(
        [
            "ADA-BTC",
            "ADA-DJED",
            "ADA-IUSD",
            "IETH-ADA",
            "ee4eed14-ffc2-11ed-9f67-67fb68ae3988",
        ]
    )

    feeds_lookup = get_feeds_lookup(feeds)
    expected = {
        "ADA-BTC": FeedObj(
            feed_type="CEX_PRICE_FEED",
            identifier="ADA-BTC",
            name="ADA-BTC",
            pair_1="ADA",
            pair_2="BTC",
            selected_node=None,
            prefix="CER",
        ),
        "ADA-DJED": FeedObj(
            feed_type="CNT_PRICE_FEED",
            identifier="ADA-DJED",
            name="ADA-DJED",
            pair_1="ADA",
            pair_2="DJED",
            selected_node=None,
            prefix="CER",
        ),
        "ADA-IUSD": FeedObj(
            feed_type="CNT_PRICE_FEED",
            identifier="ADA-IUSD",
            name="ADA-iUSD",
            pair_1="ADA",
            pair_2="iUSD",
            selected_node=None,
            prefix="CER",
        ),
        "IETH-ADA": FeedObj(
            feed_type="CEX_PRICE_FEED",
            identifier="IETH-ADA",
            name="iETH-ADA",
            pair_1="iETH",
            pair_2="ADA",
            selected_node=None,
            prefix="CER",
        ),
    }
    assert len(feeds_lookup.keys()) == 4  # guarantee we have values to iterate over.
    for key, value in feeds_lookup.items():
        assert expected[key] == value
