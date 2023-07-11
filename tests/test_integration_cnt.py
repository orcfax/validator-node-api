"""Integration testing for CNT feeds."""

# pylint: disable=R0914

import contextvars
import datetime
import hashlib
import json
import pathlib
from datetime import timezone
from typing import Final

import apsw as sqlite  # pylint: disable=E0401     # cannot import module
import httpx
import pytest
import time_machine
from httpx_ws import aconnect_ws
from httpx_ws.transport import ASGIWebSocketTransport

from src.validator_node_api import config, database_initialization, feeds
from src.validator_node_api.api import app

UTC_TIME_FORMAT: Final[str] = "%Y-%m-%dT%H:%M:%SZ"

node_1 = {
    "message": {
        "timestamp": "2024-02-01T10:28:51Z",
        "raw": [
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 123430501,
                "source": "MinSwap",
                "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
                "address": "addr1z8snz7c4974vzdpxu65ruphl3zjdvtxw8strf2c2tmqnxzf6g882n6sa2gxnk42heavu7uddl5jdl0ektf5f204mmc7s3ykuf9",
                "feed": "FACT-ADA",
                "utxo": "8ae1c8bd91f531117dd3f8476c3969dcf465ece5184e2c05469696b6bfa1d0fd#0",
                "token1_volume": 10802083.618122,
                "token2_volume": 402174.82063,
                "price": 0.037231226386296036,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 10802083618122,
                    "lovelace": 402174820630,
                },
            },
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 123430501,
                "source": "Spectrum",
                "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
                "address": "addr1x94ec3t25egvhqy2n265xfhq882jxhkknurfe9ny4rl9k6dj764lvrxdayh2ux30fl0ktuh27csgmpevdu89jlxppvrst84slu",
                "feed": "FACT-ADA",
                "utxo": "1e89f5a5afa158a62bc87330903dcb85a407b2f550d646889c6f142ba1d50327#0",
                "token1_volume": 31017.164283,
                "token2_volume": 1055.013148,
                "price": 0.034013849182797005,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 31017164283,
                    "lovelace": 1055013148,
                },
            },
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 123430501,
                "source": "SundaeSwap",
                "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
                "address": "addr1w9qzpelu9hn45pefc0xr4ac4kdxeswq7pndul2vuj59u8tqaxdznu",
                "feed": "FACT-ADA",
                "utxo": "d0be04207b2e01d96f0133b9d5e308f1365cbdb52f22f2a92eb20b874a03c8be#0",
                "token1_volume": 2832896.363213,
                "token2_volume": 105705.403956,
                "price": 0.03731354430350978,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 2832896363213,
                    "lovelace": 105705403956,
                },
            },
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 123430501,
                "source": "WingRiders",
                "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
                "address": "addr1z8nvjzjeydcn4atcd93aac8allvrpjn7pjr2qsweukpnayg6pp9snyy9v7uwarxd7dqc5k52egtc49y5w5h3nqqdy6qs2nzs8y",
                "feed": "FACT-ADA",
                "utxo": "bd691908fbc98615098f680fe87ee1459c87bfbf4dfe4bc1eb134ee9b6946ff8#0",
                "token1_volume": 34763090.206942,
                "token2_volume": 1298009.298239,
                "price": 0.037338720191791075,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 34763090206942,
                    "lovelace": 1298009298239,
                },
            },
        ],
        "data_points": [
            [10802083.618122, 34763090.206942, 2832896.363213, 31017.164283],
            [402174.82063, 1298009.298239, 105705.403956, 1055.013148],
        ],
        "calculated_value": "0.0373111416041889",
        "feed": "FACT-ADA",
        "identity": {
            "node_id": "b85af19e-7f08-4e39-a23b-ca1c9bb1f4cb",
            "location": {
                "ip": "37.4.251.132",
                "city": "Leipzig",
                "region": "Saxony",
                "country": "DE",
                "loc": "51.3396,12.3713",
                "org": "AS31334 Vodafone Deutschland GmbH",
                "postal": "04103",
                "timezone": "Europe/Berlin",
                "readme": "https://ipinfo.io/",
            },
        },
        "content_signature": "9cec908c8978197348a2eeea6fcca1b6594a3ad592d00600ed34d6c6e2c32040",
        "errors": [],
    },
    "node_id": "b85af19e-7f08-4e39-a23b-ca1c9bb1f4cb",
    "validation_timestamp": "2024-02-01T10:28:51Z",
}


node_3 = {
    "message": {
        "timestamp": "2024-02-01T10:28:51Z",
        "raw": [
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 123430501,
                "source": "MinSwap",
                "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
                "address": "addr1z8snz7c4974vzdpxu65ruphl3zjdvtxw8strf2c2tmqnxzf6g882n6sa2gxnk42heavu7uddl5jdl0ektf5f204mmc7s3ykuf9",
                "feed": "FACT-ADA",
                "utxo": "8ae1c8bd91f531117dd3f8476c3969dcf465ece5184e2c05469696b6bfa1d0fd#0",
                "token1_volume": 10802083.618122,
                "token2_volume": 402174.82063,
                "price": 0.037231226386296036,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 10802083618122,
                    "lovelace": 402174820630,
                },
            },
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 123430501,
                "source": "Spectrum",
                "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
                "address": "addr1x94ec3t25egvhqy2n265xfhq882jxhkknurfe9ny4rl9k6dj764lvrxdayh2ux30fl0ktuh27csgmpevdu89jlxppvrst84slu",
                "feed": "FACT-ADA",
                "utxo": "1e89f5a5afa158a62bc87330903dcb85a407b2f550d646889c6f142ba1d50327#0",
                "token1_volume": 31017.164283,
                "token2_volume": 1055.013148,
                "price": 0.034013849182797005,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 31017164283,
                    "lovelace": 1055013148,
                },
            },
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 123430501,
                "source": "SundaeSwap",
                "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
                "address": "addr1w9qzpelu9hn45pefc0xr4ac4kdxeswq7pndul2vuj59u8tqaxdznu",
                "feed": "FACT-ADA",
                "utxo": "d0be04207b2e01d96f0133b9d5e308f1365cbdb52f22f2a92eb20b874a03c8be#0",
                "token1_volume": 2832896.363213,
                "token2_volume": 105705.403956,
                "price": 0.03731354430350978,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 2832896363213,
                    "lovelace": 105705403956,
                },
            },
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 123430501,
                "source": "WingRiders",
                "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
                "address": "addr1z8nvjzjeydcn4atcd93aac8allvrpjn7pjr2qsweukpnayg6pp9snyy9v7uwarxd7dqc5k52egtc49y5w5h3nqqdy6qs2nzs8y",
                "feed": "FACT-ADA",
                "utxo": "bd691908fbc98615098f680fe87ee1459c87bfbf4dfe4bc1eb134ee9b6946ff8#0",
                "token1_volume": 34763090.206942,
                "token2_volume": 1298009.298239,
                "price": 0.037338720191791075,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 34763090206942,
                    "lovelace": 1298009298239,
                },
            },
        ],
        "data_points": [
            [10802083.618122, 34763090.206942, 2832896.363213, 31017.164283],
            [402174.82063, 1298009.298239, 105705.403956, 1055.013148],
        ],
        "calculated_value": "0.0373111416041889",
        "feed": "FACT-ADA",
        "identity": {
            "node_id": "595c74d8-1a64-402e-930a-8c2704f8c583",
            "location": {
                "ip": "37.4.251.132",
                "city": "Leipzig",
                "region": "Saxony",
                "country": "DE",
                "loc": "51.3396,12.3713",
                "org": "AS31334 Vodafone Deutschland GmbH",
                "postal": "04103",
                "timezone": "Europe/Berlin",
                "readme": "https://ipinfo.io/",
            },
        },
        "content_signature": "9cec908c8978197348a2eeea6fcca1b6594a3ad592d00600ed34d6c6e2c32040",
        "errors": [],
    },
    "node_id": "595c74d8-1a64-402e-930a-8c2704f8c583",
    "validation_timestamp": "2024-02-01T10:28:51Z",
}


node_2 = {
    "message": {
        "timestamp": "2024-02-01T10:28:51Z",
        "raw": [
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 123430501,
                "source": "MinSwap",
                "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
                "address": "addr1z8snz7c4974vzdpxu65ruphl3zjdvtxw8strf2c2tmqnxzf6g882n6sa2gxnk42heavu7uddl5jdl0ektf5f204mmc7s3ykuf9",
                "feed": "FACT-ADA",
                "utxo": "8ae1c8bd91f531117dd3f8476c3969dcf465ece5184e2c05469696b6bfa1d0fd#0",
                "token1_volume": 10802083.618122,
                "token2_volume": 402174.82063,
                "price": 0.037231226386296036,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 10802083618122,
                    "lovelace": 402174820630,
                },
            },
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 123430501,
                "source": "Spectrum",
                "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
                "address": "addr1x94ec3t25egvhqy2n265xfhq882jxhkknurfe9ny4rl9k6dj764lvrxdayh2ux30fl0ktuh27csgmpevdu89jlxppvrst84slu",
                "feed": "FACT-ADA",
                "utxo": "1e89f5a5afa158a62bc87330903dcb85a407b2f550d646889c6f142ba1d50327#0",
                "token1_volume": 31017.164283,
                "token2_volume": 1055.013148,
                "price": 0.034013849182797005,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 31017164283,
                    "lovelace": 1055013148,
                },
            },
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 123430501,
                "source": "SundaeSwap",
                "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
                "address": "addr1w9qzpelu9hn45pefc0xr4ac4kdxeswq7pndul2vuj59u8tqaxdznu",
                "feed": "FACT-ADA",
                "utxo": "d0be04207b2e01d96f0133b9d5e308f1365cbdb52f22f2a92eb20b874a03c8be#0",
                "token1_volume": 2832896.363213,
                "token2_volume": 105705.403956,
                "price": 0.03731354430350978,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 2832896363213,
                    "lovelace": 105705403956,
                },
            },
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 123430501,
                "source": "WingRiders",
                "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
                "address": "addr1z8nvjzjeydcn4atcd93aac8allvrpjn7pjr2qsweukpnayg6pp9snyy9v7uwarxd7dqc5k52egtc49y5w5h3nqqdy6qs2nzs8y",
                "feed": "FACT-ADA",
                "utxo": "bd691908fbc98615098f680fe87ee1459c87bfbf4dfe4bc1eb134ee9b6946ff8#0",
                "token1_volume": 34763090.206942,
                "token2_volume": 1298009.298239,
                "price": 0.037338720191791075,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 34763090206942,
                    "lovelace": 1298009298239,
                },
            },
        ],
        "data_points": [
            [10802083.618122, 34763090.206942, 2832896.363213, 31017.164283],
            [402174.82063, 1298009.298239, 105705.403956, 1055.013148],
        ],
        "calculated_value": "0.0373111416041889",
        "feed": "FACT-ADA",
        "identity": {
            "node_id": "06d0dcc2-29b1-4f5a-a754-89b1dbe2fa61",
            "location": {
                "ip": "37.4.251.132",
                "city": "Leipzig",
                "region": "Saxony",
                "country": "DE",
                "loc": "51.3396,12.3713",
                "org": "AS31334 Vodafone Deutschland GmbH",
                "postal": "04103",
                "timezone": "Europe/Berlin",
                "readme": "https://ipinfo.io/",
            },
        },
        "content_signature": "9cec908c8978197348a2eeea6fcca1b6594a3ad592d00600ed34d6c6e2c32040",
        "errors": [],
    },
    "node_id": "06d0dcc2-29b1-4f5a-a754-89b1dbe2fa61",
    "validation_timestamp": "2024-02-01T10:28:51Z",
}


ARBITRARY_VALIDATOR_TEST_SERVER: Final[str] = "ws://orcfax-validator"

VALIDATION_URI: Final[str] = f"/ws/validate/{'FACT-ADA'}/"
DATUM_URI: Final[str] = "/ws/datum/ee4eed14-ffc2-11ed-9f67-67fb68ae3988/"


@pytest.fixture(autouse=True)
def app_state(mocker, default_ctx):
    """Configure app state fixture across tests."""
    app.state.db_lock = mocker.patch(
        "threading.Lock", new_callable=mocker.PropertyMock()
    )
    app.state.feeds = [
        feeds.FeedObj(
            feed_type=feeds.FEED_TYPE_CNT,
            identifier="FACT-ADA",
            name="FACT-ADA",
            pair_1="FACT",
            pair_2="ADA",
            selected_node=None,
            prefix="CER",
        ),
    ]
    app.state.ctx = default_ctx


@pytest.mark.asyncio
async def test_basic_connection_failure():
    """Provides a basic test to make sure that we can connect to the
    websocket. The response will be a validation failure because we
    haven't sent a valid message.

    At time of writing the error looks as follows:

    ```text
        message.MessageDataCNT.timestamp
        Field required [type=missing, input_value={}, input_type=dict]
            For further information visit https://errors.pydantic.dev/2.7/v/missing
        message.raw
        Field required [type=missing, input_value={}, input_type=dict]
            For further information visit https://errors.pydantic.dev/2.7/v/missing
        message.data_points
        Field required [type=missing, input_value={}, input_type=dict]
            For further information visit https://errors.pydantic.dev/2.7/v/missing
        message.calculated_value
        Field required [type=missing, input_value={}, input_type=dict]
            For further information visit https://errors.pydantic.dev/2.7/v/missing
        message.feed
        Field required [type=missing, input_value={}, input_type=dict]
            For further information visit https://errors.pydantic.dev/2.7/v/missing
        message.identity
        Field required [type=missing, input_value={}, input_type=dict]
            For further information visit https://errors.pydantic.dev/2.7/v/missing
        message.content_signature
        Field required [type=missing, input_value={}, input_type=dict]
            For further information visit https://errors.pydantic.dev/2.7/v/missing' from node, data
    ```
    """

    errors = [
        "message.MessageDataCNT.timestamp",
        "message.MessageDataCNT.raw",
        "message.MessageDataCNT.data_points",
        "message.MessageDataCNT.calculated_value",
        "message.MessageDataCNT.feed",
        "message.MessageDataCNT.identity",
        "message.MessageDataCNT.content_signature",
    ]
    app.state.db_lock = True
    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as collector_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}/ws/node/12345/",
            collector_client,
        ) as websocket:
            await websocket.send_json({"message": {}})
            resp = await websocket.receive()
            text = resp.data
            assert "ERROR" in text
            assert "validation errors" in text
            for err in errors:
                assert err in text


def create_database(ctx: contextvars.Context):
    """Create database for storing test data."""
    try:
        pathlib.Path(ctx[config.CTX_DATABASE]).unlink()
    except FileNotFoundError:
        pass
    connection = sqlite.Connection(ctx[config.CTX_DATABASE])
    database_initialization._enable_best_practice(connection)
    database_initialization.create_database(connection)


@pytest.mark.asyncio
async def test_connection_success():
    """Test the transmission of a valid message."""
    assert not pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(app.state.ctx)
    assert pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as collector_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}/ws/node/12345/",
            collector_client,
        ) as websocket:
            await websocket.send_json(node_1)
            resp = await websocket.receive()
            text = resp.data
            assert "OK" in text


@pytest.mark.asyncio
async def test_store_and_validate_failure(mocker):
    """Store and validate node data.

    Test data is not patched to be current enough to validate and
    so should should fail validation.
    """
    assert not pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(app.state.ctx)
    assert pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    nodes = [
        {"node": "/ws/node/12345/", "data": node_1},
        {"node": "/ws/node/23456/", "data": node_2},
        {"node": "/ws/node/34567/", "data": node_3},
    ]
    for node in nodes:
        async with httpx.AsyncClient(
            transport=ASGIWebSocketTransport(app)
        ) as collector_client:
            async with aconnect_ws(
                f"{ARBITRARY_VALIDATOR_TEST_SERVER}{node.get('node')}",
                collector_client,
            ) as websocket:
                await websocket.send_json(node.get("data"))
                resp = await websocket.receive()
                text = resp.data
                assert "OK" in text
    # Legacy mock, allows previous tests to pass.
    mocker.patch(
        "src.validator_node_api.validation_algorithm.check_feed_type_cnt",
        return_value=False,
    )
    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as collector_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}{VALIDATION_URI}",
            collector_client,
        ) as websocket:
            await websocket.send_json({"test": "test"})
            resp = await websocket.receive()
            text = resp.data
            assert (
                "validation response is: 'None' likely no feeds are available" in text
            )


def recreate_content_signature(
    timestamp: str, data_points: list[list, list], node_id: str
):
    """Generate a content based signature token that enables a consumer
    to verify this data at a later date.
    """
    content_signature_input = [timestamp]
    for data_point in data_points:
        content_signature_input.append(data_point)
    content_signature_input.append(node_id)
    digest = hashlib.sha256()
    for token_input in content_signature_input:
        hash_data = f"{token_input}".encode()
        digest.update(hash_data)
    return f"{digest.hexdigest()}"


def get_utc_timestamp_past():
    """Get a formatted UTC timestamp a number of seconds into the past
    when a timestamp is needed for the node messages.
    """
    datetime_past = datetime.datetime.now(timezone.utc) - datetime.timedelta(0, 3)
    return datetime_past.strftime(UTC_TIME_FORMAT)


def fetch_data():
    """Simulates messages being retrieved and manipulate the static
    messages in this module and return datetime and content signatures
    dynamically so that fixtures can be easily swapped in and out.
    """
    resp = []
    for data in [node_1, node_2, node_3]:
        data["message"]["timestamp"] = get_utc_timestamp_past()
        sig = recreate_content_signature(
            data["message"]["timestamp"],
            data["message"]["data_points"],
            data["node_id"],
        )
        data["message"]["content_signature"] = sig
        resp.append(data)
    return resp


@time_machine.travel(datetime.datetime(2012, 1, 14, 12, 30, 00, tzinfo=timezone.utc))
@pytest.mark.asyncio
async def test_store_and_validate_success(mocker):
    """Store and validate node data.

    Test data is patched and updated with current (and predictable)
    information and so should validate correctly.
    """
    assert not pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(app.state.ctx)
    assert pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    nodes = fetch_data()
    node_requests = [
        {"node": f"/ws/node/{nodes[0]['node_id']}/", "data": nodes[0]},
        {"node": f"/ws/node/{nodes[1]['node_id']}/", "data": nodes[1]},
        {"node": f"/ws/node/{nodes[2]['node_id']}/", "data": nodes[2]},
    ]
    for request in node_requests:
        async with httpx.AsyncClient(
            transport=ASGIWebSocketTransport(app)
        ) as collector_client:
            async with aconnect_ws(
                f"{ARBITRARY_VALIDATOR_TEST_SERVER}{request.get('node')}",
                collector_client,
            ) as websocket:
                await websocket.send_json(request.get("data"))
                resp = await websocket.receive()
                text = resp.data
                assert "OK" in text
    # Legacy mock, allows previous tests to pass.
    mocker.patch(
        "src.validator_node_api.validation_algorithm.check_feed_type_cnt",
        return_value=False,
    )
    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as validation_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}{VALIDATION_URI}",
            validation_client,
        ) as validation_websocket:
            async with httpx.AsyncClient(
                transport=ASGIWebSocketTransport(app)
            ) as datum_client:
                async with aconnect_ws(
                    f"{ARBITRARY_VALIDATOR_TEST_SERVER}{DATUM_URI}", datum_client
                ) as datum_subscription:
                    await datum_subscription.send_json({"test": "test"})
                    await validation_websocket.send_json({"test": "test"})
                    resp = await validation_websocket.receive()
                    text = resp.data
                    assert "OK: '1' datums to be published..." in text
                    datum_resp = await datum_subscription.receive()
                    text = json.loads(datum_resp.data)
                    assert (
                        "urn:arweave:send to Arkly"
                        in text["feed_data"][0]["tx_md"]["src"]
                    )
                    datum = text["feed_data"][0]["datum"]
                    try:
                        datum["created_at"]
                    except KeyError:
                        assert False, "created_at field doesn't exist"
                    assert "CER/FACT-ADA/" in datum["feed_id"]
                    assert datum["body"] == {
                        "denominator": 1250000000,
                        "numerator": 46638927,
                    }
