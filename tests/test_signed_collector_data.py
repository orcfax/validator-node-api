"""Test signed collector data."""

import contextvars

import pytest

from src.validator_node_api import config
from src.validator_node_api.process_collector_data import verify_node_allowlisting
from src.validator_node_api.validator_types import NodeError

pytest_plugins = ("pytest_asyncio",)


@pytest.mark.asyncio
async def test_signed_collector_data():
    """Ensure signed collector data is checked correctly."""

    config.CTX_NOTARIES.set([])
    ctx = contextvars.copy_context()

    # Without the correct config we anticipate a failure.
    with pytest.raises(NodeError) as e_info:
        await verify_node_allowlisting(ctx=ctx, address="addr123")
    assert "not a participant" in str(e_info.value)

    # With the correct config, this should pass.
    config.CTX_NOTARIES.set(["addr123"])
    ctx = contextvars.copy_context()
    await verify_node_allowlisting(ctx=ctx, address="addr123")
