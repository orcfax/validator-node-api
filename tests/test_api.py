"""Test individual functions within the API module."""

import pytest

from src.validator_node_api import api


@pytest.mark.asyncio
async def test_diff():
    """Make sure diff function is reliable."""
    processed = [
        {
            "tx_md": {
                "id": "urn:orcfax:1000000",
                "src": "urn:arweave:send to Arkly feature is not currently enabled",
            },
            "datum": {
                "feed_id": "CER/ADA-USDM/3",
                "created_at": 2000000,
                "body": {"numerator": 37311, "denominator": 1000000},
            },
        },
        {
            "tx_md": {
                "id": "urn:orcfax:1000000",
                "src": "urn:arweave:send to Arkly feature is not currently enabled",
            },
            "datum": {
                "feed_id": "CER/SNEK-ADA/3",
                "created_at": 2000000,
                "body": {"numerator": 37311, "denominator": 1000000},
            },
        },
        {
            "tx_md": {
                "id": "urn:orcfax:1000000",
                "src": "urn:arweave:send to Arkly feature is not currently enabled",
            },
            "datum": {
                "feed_id": "CER/iETH-ADA/3",
                "created_at": 2000000,
                "body": {"numerator": 37311, "denominator": 1000000},
            },
        },
        {
            "tx_md": {
                "id": "urn:orcfax:1000000",
                "src": "urn:arweave:send to Arkly feature is not currently enabled",
            },
            "datum": {
                "feed_id": "CER/ADA-DJED/3",
                "created_at": 2000000,
                "body": {"numerator": 37311, "denominator": 1000000},
            },
        },
    ]
    requested = [
        "ADA-USDM",
        "SNEK-ADA",
        "IETH-ADA",
        "iBTC-ADA",
        "ADA-DJED",
        "BASE1-QUOTE1",
    ]
    diff = await api.diff_missing(processed=processed, requested=requested)
    assert set(diff) == set(["iBTC-ADA", "BASE1-QUOTE1"])
