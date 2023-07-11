"""Provide a means of testing the request of individual pairs from
the database.
"""

# pylint: disable=R0914

import contextvars
import datetime
import hashlib
import json
import pathlib
from datetime import timezone
from typing import Final
from uuid import uuid4

import apsw as sqlite  # pylint: disable=E0401     # cannot import module
import httpx
import pytest
import time_machine
from httpx_ws import aconnect_ws
from httpx_ws.transport import ASGIWebSocketTransport

from src.validator_node_api import config, database_initialization, feeds
from src.validator_node_api.api import _get_feed_objs, app

node_example = {
    "message": {
        "timestamp": "REPLACE-ME-TIMESTAMP",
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
                "feed": "BASE-REFERENCE",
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
                "feed": "BASE-REFERENCE",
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
                "feed": "BASE-REFERENCE",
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
                "feed": "BASE-REFERENCE",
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
        "feed": "REPLACE-ME-FEED-ID",
        "identity": {
            "node_id": "REPLACE-ME-NODE-ID",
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
        "content_signature": "REPLACE-ME-CONTENT-SIGNATURE",
        "errors": [],
    },
    "node_id": "REPLACE-ME-NODE-ID",
    "validation_timestamp": "",
}

UTC_TIME_FORMAT: Final[str] = "%Y-%m-%dT%H:%M:%SZ"

ARBITRARY_VALIDATOR_TEST_SERVER: Final[str] = "ws://orcfax-validator"

DATUM_URI: Final[str] = "/ws/datum/ee4eed14-ffc2-11ed-9f67-67fb68ae3988/"
VALIDATION_URI = "/ws/validate_on_demand/"


@pytest.fixture(autouse=True)
def app_state(mocker, default_ctx):
    """Configure app state fixture across tests."""
    app.state.db_lock = mocker.patch(
        "threading.Lock", new_callable=mocker.PropertyMock()
    )
    app.state.feeds = [
        feeds.FeedObj(
            feed_type=feeds.FEED_TYPE_CNT,
            identifier="IETH-ADA",
            name="iETH-ADA",
            pair_1="iETH",
            pair_2="ADA",
            selected_node=None,
            prefix="CER",
        ),
        feeds.FeedObj(
            feed_type=feeds.FEED_TYPE_CNT,
            identifier="ADA-USDM",
            name="ADA-USDM",
            pair_1="ADA",
            pair_2="USDM",
            selected_node=None,
            prefix="CER",
        ),
        feeds.FeedObj(
            feed_type=feeds.FEED_TYPE_CNT,
            identifier="SNEK-ADA",
            name="SNEK-ADA",
            pair_1="SNEK",
            pair_2="ADA",
            selected_node=None,
            prefix="CER",
        ),
        feeds.FeedObj(
            feed_type=feeds.FEED_TYPE_CNT,
            identifier="ADA-IUSD",
            name="ADA-iUSD",
            pair_1="ADA",
            pair_2="iUSD",
            selected_node=None,
            prefix="CER",
        ),
        feeds.FeedObj(
            feed_type=feeds.FEED_TYPE_CNT,
            identifier="ADA-DJED",
            name="ADA-DJED",
            pair_1="ADA",
            pair_2="DJED",
            selected_node=None,
            prefix="CER",
        ),
    ]
    app.state.ctx = default_ctx


def create_database(ctx: contextvars.Context):
    """Create database for storing test data."""
    connection = sqlite.Connection(ctx[config.CTX_DATABASE])
    database_initialization.create_database(connection)


def get_utc_timestamp_past():
    """Get a formatted UTC timestamp a number of seconds into the past
    when a timestamp is needed for the node messages.
    """
    datetime_past = datetime.datetime.now(timezone.utc) - datetime.timedelta(0, 3)
    return datetime_past.strftime(UTC_TIME_FORMAT)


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


def customize_node_message(feed_id: str, node_id: str) -> dict:
    """Customize a node message for testing purposes."""
    msg = node_example
    dp = msg["message"]["data_points"]
    ts = get_utc_timestamp_past()
    cs = recreate_content_signature(
        timestamp=ts,
        data_points=dp,
        node_id=node_id,
    )
    msg["message"]["feed"] = feed_id
    msg["message"]["content_signature"] = cs
    msg["message"]["identity"]["node_id"] = node_id
    msg["node_id"] = node_id
    msg["message"]["timestamp"] = ts
    return msg


@time_machine.travel(datetime.datetime(2003, 2, 14, 13, 40, tzinfo=timezone.utc))
@pytest.mark.asyncio
async def test_custom_pairs(mocker, tmp_path):
    """Test custom pairs.

    NB. as pairs are added to the config, if the config is used, then
    this is a good place to ensure their config will be picked up
    correctly, so if we add a new BASE-QUOTE pair, add to the
    """
    # ----- VALUES TO UPDATE FOR NEW PAIRS (BELOW) ----- #
    expected_results: Final[int] = 3
    test_feeds = ["ADA-USDM", "NOTNIKE-ADA", "SNEK-ADA", "ADA-DJED", "ADA-BTC"]
    # ----- VALUES TO UPDATE FOR NEW PAIRS (ABOVE) ----- #
    assert not pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(app.state.ctx)
    assert pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    for feed in test_feeds:
        for _ in range(3):
            node_id = uuid4()
            msg = customize_node_message(feed, str(node_id))
            node = {"node": f"/ws/node/{node_id}/", "data": msg}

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
    request_obj = {
        "feeds": test_feeds,
    }
    mocker.patch("uuid.uuid4", return_value="1000000")
    mocker.patch(
        "src.validator_node_api.create_datum_object.current_time_in_milliseconds",
        return_value=2000000,
    )
    tmp_dir = tmp_path
    mocker.patch("tempfile.gettempdir", return_value=str(tmp_dir))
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
                    await validation_websocket.send_json(request_obj)
                    resp = await validation_websocket.receive()
                    text = resp.data
                    assert (
                        f"'{expected_results}' datums to be published..." in text
                    ), f"not publishing '{expected_results}' datum, ensure NOTNIKE isn't being passed: {text}"
                    datum_resp = await datum_subscription.receive()
                    results = json.loads(datum_resp.data)
                    expected = {
                        "feed_data": [
                            {
                                "tx_md": {
                                    "id": "urn:orcfax:1000000",
                                    "src": "urn:arweave:send to Arkly feature is not currently enabled",
                                },
                                "datum": {
                                    "feed_id": "CER/ADA-USDM/3",
                                    "created_at": 2000000,
                                    "body": {
                                        "denominator": 1250000000,
                                        "numerator": 46638927,
                                    },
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
                                    "body": {
                                        "denominator": 1250000000,
                                        "numerator": 46638927,
                                    },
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
                                    "body": {
                                        "denominator": 1250000000,
                                        "numerator": 46638927,
                                    },
                                },
                            },
                        ]
                    }
                    assert len(results["feed_data"]) == expected_results
                    for res in results["feed_data"]:
                        assert res in expected["feed_data"]


@time_machine.travel(datetime.datetime(2003, 2, 14, 13, 40, 45, tzinfo=timezone.utc))
@pytest.mark.asyncio
async def test_custom_pairs_with_retry(mocker, tmp_path):
    """Test custom pairs. The test requires the first request for feed
    objects to return an empty list, invoking the retry mechanism. The
    response should be the same and the process transparent to the
    caller.
    """
    assert not pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(app.state.ctx)
    assert pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    test_feeds = ["ADA-USDM", "NOTNIKE-ADA", "ADA-iUSD", "iETH-ADA", "IETH-ADA"]
    for feed in test_feeds:
        for _ in range(3):
            node_id = uuid4()
            msg = customize_node_message(feed, str(node_id))
            node = {"node": f"/ws/node/{node_id}/", "data": msg}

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
    request_obj = {
        "feeds": test_feeds,
    }
    mocker.patch("uuid.uuid4", return_value="1000000")
    mocker.patch(
        "src.validator_node_api.create_datum_object.current_time_in_milliseconds",
        return_value=2000000,
    )
    feed_objs = _get_feed_objs(test_feeds)
    assert (
        len(feed_objs) == 3
    ), "too many feed objects, not correctly removing duplicate 'iETH-ADA'"
    mocker.patch(
        "src.validator_node_api.api._get_feed_objs", side_effect=[[], feed_objs]
    )
    tmp_dir = tmp_path
    mocker.patch("tempfile.gettempdir", return_value=str(tmp_dir))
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
                    await validation_websocket.send_json(request_obj)
                    resp = await validation_websocket.receive()
                    text = resp.data
                    assert (
                        "'3' datums to be published..." in text
                    ), f"not publishing '3' datum, ensure NOTNIKE isn't being passed: {text}"
                    datum_resp = await datum_subscription.receive()
                    results = json.loads(datum_resp.data)
                    expected = {
                        "feed_data": [
                            {
                                "tx_md": {
                                    "id": "urn:orcfax:1000000",
                                    "src": "urn:arweave:send to Arkly feature is not currently enabled",
                                },
                                "datum": {
                                    "feed_id": "CER/ADA-USDM/3",
                                    "created_at": 2000000,
                                    "body": {
                                        "denominator": 1250000000,
                                        "numerator": 46638927,
                                    },
                                },
                            },
                            {
                                "tx_md": {
                                    "id": "urn:orcfax:1000000",
                                    "src": "urn:arweave:send to Arkly feature is not currently enabled",
                                },
                                "datum": {
                                    "feed_id": "CER/ADA-iUSD/3",
                                    "created_at": 2000000,
                                    "body": {
                                        "denominator": 1250000000,
                                        "numerator": 46638927,
                                    },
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
                                    "body": {
                                        "denominator": 1250000000,
                                        "numerator": 46638927,
                                    },
                                },
                            },
                        ]
                    }
                    assert len(results["feed_data"]) == len(feed_objs)
                    for res in results["feed_data"]:
                        assert res in expected["feed_data"]
