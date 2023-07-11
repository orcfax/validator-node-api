"""Orcfax validator API node."""

import asyncio
import contextvars
import json
import logging
import time
from contextlib import asynccontextmanager
from threading import Lock
from typing import Final
from uuid import uuid4

import apsw as sqlite  # pylint: disable=E0401     # cannot import module
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from pydantic import ValidationError

try:
    import config
    import connection_managers
    import feed_helper
    import feeds
    import sign_datum
    from connection_managers import ConnectionManager, ValidationConnectionManager
    from database_initialization import create_database, store_published_value
    from helpers import get_version
    from price_helpers import get_published_unpublished_price_pair
    from process_collector_data import process_collector_data
    from validator import retrieve_and_validate_price_feed_data
    from validator_types import NodeError
except ModuleNotFoundError:
    try:
        from src.validator_node_api import (
            config,
            connection_managers,
            feed_helper,
            feeds,
            sign_datum,
        )
        from src.validator_node_api.connection_managers import (
            ConnectionManager,
            ValidationConnectionManager,
        )
        from src.validator_node_api.database_initialization import (
            create_database,
            store_published_value,
        )
        from src.validator_node_api.helpers import get_version
        from src.validator_node_api.price_helpers import (
            get_published_unpublished_price_pair,
        )
        from src.validator_node_api.process_collector_data import process_collector_data
        from src.validator_node_api.validator import (
            retrieve_and_validate_price_feed_data,
        )
        from src.validator_node_api.validator_types import NodeError
    except ModuleNotFoundError:
        from validator_node_api import (
            config,
            connection_managers,
            feed_helper,
            feeds,
            sign_datum,
        )
        from validator_node_api.connection_managers import (
            ConnectionManager,
            ValidationConnectionManager,
        )
        from validator_node_api.database_initialization import (
            create_database,
            store_published_value,
        )
        from validator_node_api.helpers import get_version
        from validator_node_api.price_helpers import (
            get_published_unpublished_price_pair,
        )
        from validator_node_api.process_collector_data import process_collector_data
        from validator_node_api.validator import retrieve_and_validate_price_feed_data
        from validator_node_api.validator_types import NodeError

logger = logging.getLogger(__name__)


async def load_cer_feeds(ctx: contextvars.Context):
    """Load CER feeds, parse them, and return them to the application's
    state.
    """
    cer_feeds = await feed_helper.read_feeds_file(ctx[config.CTX_FEEDS])
    return feeds.cer_feeds_to_feed_obj(cer_feeds)


@asynccontextmanager
async def lifespan(app: FastAPI):  # pylint: disable=W0621     # re-defining name, `app`
    """Create objects required for the lifespan of the app."""
    app.state.ctx = config.read_config()
    connection = sqlite.Connection(app.state.ctx[config.CTX_DATABASE])
    create_database(connection)
    connection.close()
    app.state.db_lock = Lock()
    app.state.feeds = await load_cer_feeds(app.state.ctx)
    config.output_context_debug()
    yield


# Create the FastAPI application
app = FastAPI(lifespan=lifespan)
manager = ConnectionManager(logger)
validation_manager = ValidationConnectionManager(logger)

HTML: Final[
    str
] = """
<!DOCTYPE html>
<html>
    <head>
        <META NAME="robots" CONTENT="noindex,nofollow">
        <title>Orcfax validator node: {{ %version% }}</title>
    </head>
    <body>
        <code>Orcfax validator node: {{ %version% }}<code>
    </body>
</html>
"""


@app.get("/", status_code=200)
def home() -> HTMLResponse:
    """Provide a template homepage for the websocket. (Useful for
    testing).
    """
    return HTMLResponse(HTML.replace("{{ %version% }}", get_version()))


@app.websocket("/ws/node/{node}/")
async def ws_endpoint(websocket: WebSocket, node: str):
    """Web socket handler, receives and processes the requests from
    the incoming connections.
    """
    assert app.state.db_lock, "database lock hasn't been acquired" ""
    data = ""
    await manager.connect(websocket, node)
    while True:
        try:
            data = await websocket.receive_text()
            await process_collector_data(app, data, node, manager)
        except WebSocketDisconnect:
            manager.disconnect(websocket, node)
            # Break on disconnect to end the loop. The additional
            # exceptions below continue the loop unless we identify
            # a reason to exit that determined there will be no further
            # messages over a socket.
            break
        except NodeError as err:
            logger.error("receiving data: %s", err)
            await manager.broadcast(node, f"ERROR: {err}")
        except ValidationError as err:
            logger.error("validation: %s", err)
            await manager.broadcast(node, f"ERROR: {err}")
        except RuntimeError as err:
            # This will largely only be raised during testing due to
            # client incompatibilities with HTTPX and Starlette. The
            # error will block if we don't break the client manually.
            await manager.broadcast(node, f"ERROR: {err}")
            break
        except Exception as err:  # pylint: disable=W0718
            logger.error(
                "unhandled exception when receiving message from %s: (%s)", node, err
            )
            await manager.broadcast(node, f"ERROR: {err}")


async def generate_tx_data(ctx: contextvars.Context, feed_results: list) -> list[dict]:
    """Generate the data to go on-chain."""
    tx_data = []
    for broadcast_data in feed_results:
        if not broadcast_data:
            continue
        feed_name = broadcast_data["feed_id"]
        datum_object = broadcast_data.get("datum", {})
        tx_data.append(datum_object)
        published_value = broadcast_data.get("published_value", "")
        logger.info(
            "storing published value for '%s': %s",
            feed_name,
            published_value,
        )
        # Mark the value as published to provide a baseline for calculating
        # price deviation.
        await store_published_value(
            ctx=ctx,
            lock=app.state.db_lock,
            feed_id=feed_name,
            value=published_value,
        )
    return tx_data


async def fetch_validated_data(ctx: contextvars.Context, feed_objs: list) -> list[dict]:
    """Retrieve and validate data."""
    return await retrieve_and_validate_price_feed_data(
        ctx=ctx,
        feed_objs=feed_objs,
        db_path=app.state.ctx[config.CTX_DATABASE],
        supported_feeds=app.state.feeds,
    )


def _get_feed_objs(feed_ids: list) -> list:
    """Get feed objects for processing."""
    feed_objs = []
    for feed in feed_ids:
        obj = feeds.get_feeds_lookup(app.state.feeds).get(feed.upper())
        if not obj:
            continue
        if obj in feed_objs:
            continue
        feed_objs.append(obj)
    return feed_objs


async def retrieve_validated_feeds(
    ctx: contextvars.Context, feed_ids: list
) -> list[dict]:
    """Process a list of feeds and retrieve validated data."""
    # Datums are to be returned in an array so multiple datum can be
    # returned in a single request.
    feed_objs = _get_feed_objs(feed_ids=feed_ids)
    feed_results = await fetch_validated_data(ctx=ctx, feed_objs=feed_objs)
    return await generate_tx_data(ctx, feed_results)


async def diff_missing(processed: list, requested: list) -> list[str]:
    """Return diff of feeds sent vs. feeds not calculated."""
    recv = [feed["datum"]["feed_id"].split("/")[1].upper() for feed in processed]
    return list(set(requested) - set(recv))


async def create_validation_response(
    ctx: contextvars.Context, feed_ids: list[str]
) -> dict:
    """Create a velidation response object."""
    current_time = time.time()
    tx_data = await retrieve_validated_feeds(ctx=ctx, feed_ids=feed_ids)
    if len(tx_data) < len(feed_ids):
        # Insanity is trying the same thing over again and expecting
        # different.
        feeds_diff = await diff_missing(tx_data, feed_ids)
        logger.info("requesting missing feeds: %s", feeds_diff)
        await asyncio.sleep(10)
        tx_data = tx_data + await retrieve_validated_feeds(ctx=ctx, feed_ids=feeds_diff)
    logger.info(
        "-------- VALIDIATION AND PUBLISHING TIME TAKEN: %s seconds --------",
        time.time() - current_time,
    )
    resp = None
    if tx_data:
        logger.info("datums to be published: '%s'", len(tx_data))
        datums_formatted = {
            "feed_data": tx_data,
        }
        resp = {
            "ack": f"OK: '{len(tx_data)}' datums to be published...",
            "datum": sign_datum.sign_datum(ctx, datums_formatted),
        }
    return resp


@app.websocket("/ws/validate_on_demand/")
async def ws_validate_on_demand_endpoint(websocket: WebSocket):
    """Validate on demand receives a list of feeds to validate and
    returns the results to the datum listener per the standard
    validation web socket.

    A request object looks as follows:

    ```json
        {
            "feeds": [
                "ADA-USDM",
                "NOTNIKE-ADA",
                "SNEK-ADA"
            ]
        }
    ```

    The format of the request and output from this endpoint can still be
    discussed in more detail.

    """
    await validation_manager.connect(
        websocket=websocket, type_=connection_managers.BROADCAST_ACK, id_=uuid4()
    )
    request = await websocket.receive_text()
    requested = json.loads(request)["feeds"]
    supported = []
    for req in requested:
        feed = req.upper()
        for item in feeds.get_feeds_supported(app.state.feeds):
            if feed not in item:
                continue
            supported.append(item)
            break
    logger.info("returning: %s", supported)
    resp = await create_validation_response(ctx=app.state.ctx, feed_ids=supported)
    if not resp:
        logger.error(
            "validation_algorithm: response is `%s` unable to create a response", resp
        )
        await websocket.send_text(
            f"ERROR: validation response is: '{resp}' likely no feeds are available"
        )
        return
    while True:
        try:
            await validation_manager.broadcast(resp)
            break
        except WebSocketDisconnect:
            validation_manager.disconnect(websocket)
            break
        except NodeError as err:
            await websocket.send_text({"ERROR": f"{err}"})
            break


@app.websocket("/ws/validate/{feed_id}/")
async def ws_validate_endpoint(websocket: WebSocket, feed_id: str):
    """The validation endpoint is called when a fact statement is
    requested. The results are published to web sockets connected to
    the datum and block-explorer endpoints.

    Feed_id will be part of feeds.get_feeds_supported(...) and will
    resolve to all supported feeds, or an individual feed id.

    For custom feed requests there is the `validate_on_demand` endpoint
    that will take a custom list.
    """
    await validation_manager.connect(
        websocket=websocket, type_=connection_managers.BROADCAST_ACK, id_=uuid4()
    )
    _ = await websocket.receive_text()
    if feed_id not in feeds.get_feeds_supported(app.state.feeds):
        await websocket.send_text(f"ERROR: {feed_id} feed is not supported")
        validation_manager.disconnect(websocket)
        return
    feeds_to_validate = [
        feed
        for feed in feeds.get_feeds_supported(app.state.feeds)
        if feed != feeds.FEED_IDENTIFIER_ALL
    ]
    if feed_id != feeds.FEED_IDENTIFIER_ALL:
        feeds_to_validate = [feed_id]
    logger.info(
        "validation_algorithm: request for '%s' supported feeds...",
        len(feeds_to_validate),
    )
    resp = await create_validation_response(
        ctx=app.state.ctx, feed_ids=feeds_to_validate
    )
    if not resp:
        logger.error(
            "validation_algorithm: response is `%s` unable to create a response", resp
        )
        await websocket.send_text(
            f"ERROR: validation response is: '{resp}' likely no feeds are available"
        )
        return
    while True:
        try:
            await validation_manager.broadcast(resp)
            break
        except WebSocketDisconnect:
            validation_manager.disconnect(websocket)
            break
        except NodeError as err:
            await websocket.send_text({"ERROR": f"{err}"})
            break


@app.websocket("/ws/datum/{feed_id}/")
async def ws_datum_endpoint(websocket: WebSocket, feed_id: str):
    """COOP nodes can subscribe to a datum endpoint to receive
    the latest Datums generated by the validator endpoint."""
    await validation_manager.connect(
        websocket=websocket, type_=connection_managers.BROADCAST_DATUM, id_=uuid4()
    )
    # NB. specific feeds have no effect. A subscriber will receive the
    # output of all requests.
    if feed_id != feeds.FEED_IDENTIFIER_ALL:
        raise NotImplementedError(
            f"feed subscription for: '{feed_id}' is not yet supported"
        )
    logger.info("datum websocket waiting for: %s", feed_id)
    while True:
        try:
            # Connector may send a message enabling validation.
            _ = await websocket.receive_text()
            continue
        except WebSocketDisconnect:
            validation_manager.disconnect(websocket)
            break


@app.websocket("/ws/ping/")
async def ws_ping_endpoint(websocket: WebSocket):
    """COOP nodes can subscribe to a datum endpoint to receive
    the latest Datums generated by the validator endpoint."""
    await validation_manager.connect(
        websocket=websocket, type_=connection_managers.BROADCAST_ACK, id_=uuid4()
    )
    while True:
        try:
            msg = await websocket.receive_text()
            logger.info("received %s", msg)
            await validation_manager.send_ack()
            continue
        except WebSocketDisconnect:
            validation_manager.disconnect(websocket)
            break


@app.websocket("/ws/price_monitor/")
async def ws_price_monitor_endpoint(websocket: WebSocket):
    """A price monitor socket enables an external websocket connection
    to request the last two prices for a given feed to look for price
    deviations.

    This web-socket doesn't use the validation connection manager as it
    is an single-request message, e.g. for information, rather than
    asking the server to perform an action such as validation.

    Other single-request websockets may determine a need for a
    connection manager, but the model for now is to implement them
    as individual websockets without the additional harnesses.

    An example request message looks as follows:

    ```json
        {
            "feed_ids": ["ADA-USD"]
        }
    ```

    An example response:

    ```json
        {
            "error": null,
            "data": [{
                "ADA-USD": [0.256395, 0.256463]
            }]
        }
    ```

    If the response errors, simply:

    ```json
        {
            "error": "<error message>",
        }
    ```

    """
    logger.info("price monitor connected")
    await websocket.accept()
    while True:
        try:
            data = await websocket.receive_text()
            data = json.loads(data)
            try:
                values = get_published_unpublished_price_pair(
                    ctx=app.state.ctx,
                    feed_ids=data.get("feed_ids", []),
                )
                resp = {"error": None, "data": values}
            except AttributeError as err:
                resp = {"error": f"ensure the request was formatted correctly: {err}"}
            logger.info(resp)
            await websocket.send_text(json.dumps(resp))
            break
        except WebSocketDisconnect:
            break
