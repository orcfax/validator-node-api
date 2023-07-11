"""Functions associated with processing collector data."""

import contextvars
import json
import logging
import os
from typing import Tuple

import pydantic
from fastapi import FastAPI
from simple_sign import sign

try:
    import config
    from connection_managers import ConnectionManager
    from database_initialization import (
        store_and_retrieve_feed_id,
        store_and_retrieve_node_id,
        store_calculated_value,
        store_node_message,
    )
    from validator_types import (
        MessageDataCEX,
        MessageDataCNT,
        NodeData,
        NodeError,
        pydantic_isinstance,
    )
except ModuleNotFoundError:
    try:
        from src.validator_node_api import config
        from src.validator_node_api.connection_managers import ConnectionManager
        from src.validator_node_api.database_initialization import (
            store_and_retrieve_feed_id,
            store_and_retrieve_node_id,
            store_calculated_value,
            store_node_message,
        )
        from src.validator_node_api.validator_types import (
            MessageDataCEX,
            MessageDataCNT,
            NodeData,
            NodeError,
            pydantic_isinstance,
        )
    except ModuleNotFoundError:
        from validator_node_api import config
        from validator_node_api.connection_managers import ConnectionManager
        from validator_node_api.database_initialization import (
            store_and_retrieve_feed_id,
            store_and_retrieve_node_id,
            store_calculated_value,
            store_node_message,
        )
        from validator_node_api.validator_types import (
            MessageDataCEX,
            MessageDataCNT,
            NodeData,
            NodeError,
            pydantic_isinstance,
        )

logger = logging.getLogger(__name__)


async def verify_node_allowlisting(ctx: contextvars.Context, address: str):
    """Determines the existence of a node on a network whitelist."""

    # Legacy. Need to look at simple-sign's approach here again and then
    # rework the library.
    os.environ[sign.KNOWN_SIGNERS_CONFIG] = ",".join(ctx[config.CTX_NOTARIES])
    try:
        sign.signature_in_dapp_environment(address)
    except sign.UnknownSigningKey as err:
        raise NodeError(
            f"node '{address}' is not a participant on the Orcfax Network"
        ) from err


async def unwrap_signed_collector_data(
    ctx: contextvars.Context, data: str
) -> Tuple[NodeData, dict, str]:
    """Unwrap a signed message and return its contents.

    Unwrapped example:

    ```json
        {
            'verified': <bool>,
            'message': <NodeData>,
            'signing_address': <str>
        }
    ```

    """
    signed_data = sign.verify_signature(data)
    if not signed_data.get("verified", False):
        raise NodeError("collector message is not signed")
    signing_address = signed_data.get("signing_address")
    await verify_node_allowlisting(ctx, signing_address)
    logging.info("data is signed and verified. thank you '%s'", signing_address)
    data = signed_data.get("message", {})
    node_data = await _parse_node_data(data)
    return node_data, data, signing_address


async def _parse_node_data(data: str) -> NodeData:
    """Syntactic sugar for initializing a Pydantic BaseModel."""
    parsed_node_data = NodeData(**json.loads(data))
    if pydantic_isinstance(parsed_node_data.message, MessageDataCNT):
        logger.info("received CNT data from the collector")
    elif pydantic_isinstance(parsed_node_data.message, MessageDataCEX):
        logger.info("received CEX data from the collector")
    else:
        raise NodeError(
            f"message data from collector is not CNT or CEX: {parsed_node_data.message}",
        )
    return parsed_node_data


async def parse_collector_data(
    ctx: contextvars.Context, data: str
) -> Tuple[NodeData, dict, str]:
    """Parse the data received which should be a signed or unsigned
    dictionary. If signed we have access to more information and we
    have  more processing that we need to perform.

    NodeData and signing address are returned to be written to the
    database.

    NB. at some point, we will simply want to reject the unsigned data
    This function should make it easy enough for us to do that by
    raising `NodeError("...")`.
    """
    try:
        node_data = await _parse_node_data(data)
        return node_data, data, None
    except (pydantic.ValidationError,) as err:
        raise err
    except (
        json.decoder.JSONDecodeError,
        TypeError,
    ):
        # We have received a string from the collector that isn't a map.
        # Treat it as a signed message.
        try:
            return await unwrap_signed_collector_data(ctx, data)
        except (
            pydantic.ValidationError,
            TypeError,
            json.decoder.JSONDecodeError,
        ) as err:
            raise err
        except NodeError as err:
            raise err from NodeError


async def process_collector_data(
    app: FastAPI, data: str, node: str, manager: ConnectionManager
) -> None:
    """Process collector data supplied by the websocket receiver."""
    try:
        node_data, data, address = await parse_collector_data(app.state.ctx, data)
    except NodeError as err:
        raise err from NodeError
    message = node_data.message
    logger.info("new message for feed type: %s", message.feed)
    # Save the message into the database.
    await store_and_retrieve_node_id(
        ctx=app.state.ctx, lock=app.state.db_lock, node=node
    )
    await store_and_retrieve_feed_id(
        ctx=app.state.ctx, lock=app.state.db_lock, feed=message.feed
    )
    await store_node_message(
        ctx=app.state.ctx,
        lock=app.state.db_lock,
        node=node,
        address=address,
        feed=message.feed,
        raw=data,
    )
    await store_calculated_value(
        ctx=app.state.ctx, lock=app.state.db_lock, feed=message
    )
    await manager.broadcast(node, "OK")
