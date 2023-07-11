"""Test specific issues discovered during the creation of this validator
effort.
"""

# pylint: disable=R0914

import contextvars
import copy
import datetime
import hashlib
import json
import os
import pathlib
import uuid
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

ARBITRARY_VALIDATOR_TEST_SERVER: Final[str] = "ws://orcfax-validator"

VALIDATION_ENDPOINT_ADA_BTC: Final[str] = "/ws/validate/ADA-BTC/"
VALIDATION_ENDPOINT_HOSKY_ADA: Final[str] = "/ws/validate/HOSKY-ADA/"

DATUM_ENDPOINT: Final[str] = "/ws/datum/ee4eed14-ffc2-11ed-9f67-67fb68ae3988/"


@pytest.fixture(autouse=True)
def app_state(mocker, default_ctx):
    """Configure app state fixture across tests."""
    app.state.db_lock = mocker.patch(
        "threading.Lock", new_callable=mocker.PropertyMock()
    )
    app.state.feeds = [
        feeds.FeedObj(
            feed_type=feeds.FEED_TYPE_CEX,
            identifier="ADA-BTC",
            name="ADA-BTC",
            pair_1="ADA",
            pair_2="BTC",
            selected_node=None,
            prefix="CER",
        ),
        feeds.FeedObj(
            feed_type=feeds.FEED_TYPE_CNT,
            identifier="HOSKY-ADA",
            name="HOSKY-ADA",
            pair_1="HOSKY",
            pair_2="ADA",
            selected_node=None,
            prefix="CER",
        ),
    ]
    app.state.ctx = default_ctx


def create_database(ctx: contextvars.Context):
    """Create database for storing test data."""
    connection = sqlite.Connection(ctx[config.CTX_DATABASE])
    database_initialization._enable_best_practice(connection)
    database_initialization.create_database(connection)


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


ADABTC: Final[dict] = {
    "message": {
        "timestamp": "2024-08-13T07:30:37Z",
        "raw": [
            {
                "response": {
                    "body": {
                        "ask": "0.00000573",
                        "bid": "0.00000571",
                        "high": "0.00000578",
                        "last": "0.00000567",
                        "low": "0.00000564",
                        "open": "0.00000569",
                        "open_24": "0.00000575",
                        "percent_change_24": "-1.39",
                        "side": "1",
                        "timestamp": "1723534235",
                        "volume": "99385.16089232",
                        "vwap": "0.00000570",
                    },
                    "headers": {
                        "Accept-Ranges": ["bytes"],
                        "Access-Control-Allow-Headers": [
                            "accept, origin, cache-control, x-requested-with, content-type"
                        ],
                        "Access-Control-Allow-Methods": ["GET, POST"],
                        "Access-Control-Allow-Origin": ["*"],
                        "Content-Length": ["274"],
                        "Content-Type": ["application/json"],
                        "Date": ["Tue, 13 Aug 2024 07:30:36 GMT"],
                        "Etag": ['"3013898159"'],
                        "Last-Modified": ["Tue, 13 Aug 2024 07:30:35 GMT"],
                        "Server": ["webserver"],
                        "Set-Cookie": [
                            "nlbi_99025=7hR6F8fMwX4VrlQd5Q12eAAAAAANTJRhZLXu/XyCEVwjOI8B; HttpOnly; path=/; Domain=.bitstamp.net",
                            "visid_incap_99025=cv4J72CiTa20kNmAsajYHZwLu2YAAAAAQUIPAAAAAAC/HOjJB0FzG7su0lbGO5iC; expires=Wed, 13 Aug 2025 01:53:04 GMT; HttpOnly; path=/; Domain=.bitstamp.net",
                            "incap_ses_963_99025=yFSaEy/1QF+qcKoZi0NdDZwLu2YAAAAA5FjToVm0bGpH7zOh0Kd5wQ==; path=/; Domain=.bitstamp.net",
                        ],
                        "X-Cdn": ["Imperva"],
                        "X-Iinfo": [
                            "1-4598029-4585369 2NNN RT(1723534236449 22) q(0 0 0 -1) r(2 2)"
                        ],
                    },
                },
                "request_url": "https://www.bitstamp.net/api/v2/ticker/adabtc",
                "request_timestamp": "2024-08-13T07:30:36Z",
                "collector": "bitstamp.tick_generic_jq.0.4.0-rc.4.b637b854f875a71de2ce18a57a8e576cff1d468e",
                "error": "",
            },
            {
                "response": {
                    "body": {
                        "data": [
                            [
                                "tADABTC",
                                5.71e-06,
                                1034538.65574546,
                                5.72e-06,
                                871799.77006543,
                                2e-08,
                                0.00351494,
                                5.71e-06,
                                1107510.60336035,
                                5.75e-06,
                                5.66e-06,
                            ]
                        ]
                    },
                    "headers": {
                        "Cf-Cache-Status": ["EXPIRED"],
                        "Cf-Ray": ["8b2700341f2e4097-SIN"],
                        "Content-Type": ["application/json; charset=utf-8"],
                        "Date": ["Tue, 13 Aug 2024 07:30:37 GMT"],
                        "Last-Modified": ["Tue, 13 Aug 2024 07:30:36 GMT"],
                        "Referrer-Policy": ["same-origin"],
                        "Server": ["cloudflare"],
                        "Strict-Transport-Security": [
                            "max-age=31536000; includeSubdomains;"
                        ],
                        "Vary": ["Accept-Encoding"],
                        "X-Content-Type-Options": ["nosniff"],
                        "X-Download-Options": ["noopen"],
                        "X-Frame-Options": ["sameorigin"],
                        "X-Permitted-Cross-Domain-Policies": ["none"],
                        "X-Xss-Protection": ["1; mode=block"],
                    },
                },
                "request_url": "https://api-pub.bitfinex.com/v2/tickers?symbols=tADABTC",
                "request_timestamp": "2024-08-13T07:30:37Z",
                "collector": "bitfinex_simple.tick_generic_jq.0.4.0-rc.4.b637b854f875a71de2ce18a57a8e576cff1d468e",
                "error": "",
            },
            {
                "response": {
                    "body": {
                        "error": [],
                        "result": {
                            "ADA/BTC": {
                                "a": ["0.000005720", "16698", "16698.000"],
                                "b": ["0.000005710", "33095", "33095.000"],
                                "c": ["0.000005710", "52.93040248"],
                                "h": ["0.000005710", "0.000005750"],
                                "l": ["0.000005670", "0.000005650"],
                                "o": "0.000005710",
                                "p": ["0.000005697", "0.000005682"],
                                "t": [35, 346],
                                "v": ["11635.16083424", "661855.63659119"],
                            }
                        },
                    },
                    "headers": {
                        "Cache-Control": ["max-age=1, public"],
                        "Cf-Cache-Status": ["EXPIRED"],
                        "Cf-Ray": ["8b270034196d3f58-SIN"],
                        "Content-Type": ["application/json"],
                        "Date": ["Tue, 13 Aug 2024 07:30:37 GMT"],
                        "Last-Modified": ["Tue, 13 Aug 2024 07:30:36 GMT"],
                        "Pvh7c9pe21-Pad": ["f_of5s$%O9ljtaX8^miVlB+tIctPgd#2-siin"],
                        "Referrer-Policy": ["strict-origin-when-cross-origin"],
                        "Server": ["cloudflare"],
                        "Set-Cookie": [
                            "__cf_bm=5LmnLxFC8LkmisN5H1jVOAH6MSmk1pjcLE4B82yAYuo-1723534237-1.0.1.1-MlwvpGtvC8B09Df.lsnifmfEtV9P.ILfeWqnte6YPBSE3aGLiAiL_.dvnPXj6Hb2SXYr21K37yImV2HMPsAhEg; path=/; expires=Tue, 13-Aug-24 08:00:37 GMT; domain=.kraken.com; HttpOnly; Secure; SameSite=None",
                            "_cfuvid=tW8aGzbv2qLqhwOFUsD9z.cMA1XZXuhUNG_fA4uC98w-1723534237042-0.0.1.1-604800000; path=/; domain=.kraken.com; HttpOnly; Secure; SameSite=None",
                        ],
                        "Strict-Transport-Security": [
                            "max-age=31536000; includeSubDomains; preload"
                        ],
                        "Vary": ["Accept-Encoding"],
                        "X-Content-Type-Options": ["nosniff"],
                        "X-Proxy": ["gateway"],
                        "X-Trace-Id": ["0ab0b98d01914aa55d1100c9872fb318"],
                    },
                },
                "request_url": "https://api.kraken.com/0/public/Ticker?pair=ADA/BTC",
                "request_timestamp": "2024-08-13T07:30:37Z",
                "collector": "kraken.tick_generic_jq.0.4.0-rc.4.b637b854f875a71de2ce18a57a8e576cff1d468e",
                "error": "",
            },
            {
                "response": {
                    "body": {
                        "data": [
                            {
                                "acc_trade_price": 0.0031355555279646,
                                "acc_trade_price_24h": 0.17746133,
                                "acc_trade_volume": 554.64242671,
                                "acc_trade_volume_24h": 31112.78173502,
                                "change": "FALL",
                                "change_price": 1.6e-07,
                                "change_rate": 0.0274914089,
                                "high_price": 5.66e-06,
                                "highest_52_week_date": "2023-12-14",
                                "highest_52_week_price": 1.592e-05,
                                "low_price": 5.65e-06,
                                "lowest_52_week_date": "2024-08-05",
                                "lowest_52_week_price": 5.52e-06,
                                "market": "BTC-ADA",
                                "opening_price": 5.65e-06,
                                "prev_closing_price": 5.82e-06,
                                "signed_change_price": -1.6e-07,
                                "signed_change_rate": -0.0274914089,
                                "timestamp": 1723534230160,
                                "trade_date": "20240813",
                                "trade_date_kst": "20240813",
                                "trade_price": 5.66e-06,
                                "trade_time": "072430",
                                "trade_time_kst": "162430",
                                "trade_timestamp": 1723533870712,
                                "trade_volume": 182.58170531,
                            }
                        ]
                    },
                    "headers": {
                        "Cache-Control": [
                            "no-cache, no-store, max-age=0, must-revalidate"
                        ],
                        "Content-Type": ["application/json;charset=UTF-8"],
                        "Date": ["Tue, 13 Aug 2024 07:30:37 GMT"],
                        "Etag": ['W/"0ed4e58812bf3997de08abcd515028c2b"'],
                        "Expires": ["0"],
                        "Limit-By-Ip": ["Yes"],
                        "Pragma": ["no-cache"],
                        "Remaining-Req": ["group=ticker; min=600; sec=9"],
                        "Vary": [
                            "origin,access-control-request-method,access-control-request-headers,accept-encoding"
                        ],
                    },
                },
                "request_url": "https://api.upbit.com/v1/ticker?markets=BTC-ADA",
                "request_timestamp": "2024-08-13T07:30:30Z",
                "collector": "upbit.tick_generic_jq.0.4.0-rc.4.b637b854f875a71de2ce18a57a8e576cff1d468e",
                "error": "",
            },
            {
                "response": {
                    "body": {
                        "data": [
                            {
                                "ask": "0.000005724",
                                "bid": "0.000005712",
                                "high": "0.000005759",
                                "last": "0.000005702",
                                "low": "0.000005659",
                                "open": "0.000005679",
                                "symbol": "ADABTC",
                                "timestamp": "2024-08-13T07:30:36.908Z",
                                "volume": "448",
                                "volumeQuote": "0.002546527",
                            }
                        ]
                    },
                    "headers": {
                        "Cf-Cache-Status": ["DYNAMIC"],
                        "Cf-Ray": ["8b2700341a91a039-SIN"],
                        "Content-Type": ["application/json"],
                        "Date": ["Tue, 13 Aug 2024 07:30:37 GMT"],
                        "Nel": [
                            '{"success_fraction":0,"report_to":"cf-nel","max_age":604800}'
                        ],
                        "Referrer-Policy": ["strict-origin-when-cross-origin"],
                        "Report-To": [
                            '{"endpoints":[{"url":"https:\\/\\/a.nel.cloudflare.com\\/report\\/v4?s=VBqN41mhIGNJ7HGPSIYsOqfb9YelzkZlZr4AqO59LzUMHCfwinFx8QH6K8OKBaRgRUKwXb3XPC6gd7RHRbY7l1uvCjBN0qYjnFo%2BdQbkteXfoORFhQvBj1cFoBkET5%2BI"}],"group":"cf-nel","max_age":604800}'
                        ],
                        "Request-Id": ["763ae11f23c9642560b9fe2cd84e8760"],
                        "Server": ["cloudflare"],
                    },
                },
                "request_url": "https://api.hitbtc.com/api/2/public/ticker?symbols=ADABTC",
                "request_timestamp": "2024-08-13T07:30:36Z",
                "collector": "hitbtc.tick_generic_jq.0.4.0-rc.4.b637b854f875a71de2ce18a57a8e576cff1d468e",
                "error": "",
            },
        ],
        "data_points": [
            "0.00000567",
            "0.00000571",
            "0.00000571",
            "0.00000566",
            "0.000005702",
        ],
        "calculated_value": "0.000005702",
        "feed": "ADA-BTC",
        "identity": {
            "node_id": "32cc2a07-d174-451d-93ce-ce3acd025564",
            "location": {
                "ip": "143.198.216.104",
                "city": "Singapore",
                "region": "Singapore",
                "country": "SG",
                "loc": "1.3215,103.6957",
                "org": "AS14061 DigitalOcean, LLC",
                "postal": "627753",
                "timezone": "Asia/Singapore",
                "readme": "https://ipinfo.io/",
            },
            "initialization": "2024-06-26T11:02:10Z",
            "validator_web_socket": "ws://",
        },
        "content_signature": "259a6b5b21557885a420756beebd562e7f3a7ef92d97ac3e30b4dc41892618eb",
        "errors": None,
    },
    "node_id": "32cc2a07-d174-451d-93ce-ce3acd025564",
    "validation_timestamp": "2024-08-13T07:30:37Z",
}


def fetch_data(feed: dict):
    """Simulates messages being retrieved and manipulate the static
    messages in this module and return datetime and content signatures
    dynamically so that fixtures can be easily swapped in and out.
    """
    resp = []
    for data in [copy.deepcopy(feed), copy.deepcopy(feed), copy.deepcopy(feed)]:
        id_ = str(uuid.uuid4())
        data["message"]["timestamp"] = get_utc_timestamp_past()
        data["node_id"] = id_
        data["message"]["identity"]["node_id"] = id_
        sig = recreate_content_signature(
            data["message"]["timestamp"],
            data["message"]["data_points"],
            data["node_id"],
        )
        data["message"]["content_signature"] = sig
        resp.append(data)
    return resp


@time_machine.travel(datetime.datetime(2015, 7, 12, 12, 30, 00, tzinfo=timezone.utc))
@pytest.mark.asyncio
async def test_validate_scientific_notation(mocker, tmp_path):
    """Tests the handling of scientific notation and resulting output
    in the validator.
    """
    assert not pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(app.state.ctx)
    assert pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    mocker.patch("tempfile.gettempdir", return_value=str(tmp_path))
    nodes = fetch_data(feed=ADABTC)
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

    os.environ["ORCFAX_ARWEAVE_WALLET"] = "disabled"

    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as validation_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}{VALIDATION_ENDPOINT_ADA_BTC}",
            validation_client,
        ) as validation_websocket:
            async with httpx.AsyncClient(
                transport=ASGIWebSocketTransport(app)
            ) as datum_client:
                async with aconnect_ws(
                    f"{ARBITRARY_VALIDATOR_TEST_SERVER}{DATUM_ENDPOINT}", datum_client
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
                    assert "CER/ADA-BTC/" in datum["feed_id"]
                    assert datum["body"] == {
                        "numerator": 2851,
                        "denominator": 500000000,
                    }


HOSKYADA: Final[dict] = {
    "message": {
        "timestamp": "2024-08-13T07:25:11Z",
        "raw": [
            {
                "token1_name": "484f534b59",
                "token1_decimals": 0,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 131967553,
                "source": "MinSwap",
                "collector": "cnt-collector-node/0.0.1a6",
                "address": "addr1z8snz7c4974vzdpxu65ruphl3zjdvtxw8strf2c2tmqnxz2j2c79gy9l76sdg0xwhd7r0c0kna0tycz4y5s6mlenh8pq0xmsha",
                "feed": "HOSKY-ADA",
                "utxo": "7702a4b95fcbc1dae47868270fcba185a6604eeb8f273703105b3186b4eec16d#0",
                "token1_volume": 3741652600266.0,
                "token2_volume": 94139.929485,
                "price": 2.5159986653573193e-08,
                "amounts": {
                    "a0028f350aaabe0545fdcb56b039bfb08e4bb4d8c4d7c3c7d481c235.484f534b59": 3741652600266,
                    "lovelace": 94139929485,
                },
            },
            {
                "token1_name": "484f534b59",
                "token1_decimals": 0,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 131967553,
                "source": "MinSwapV2",
                "collector": "cnt-collector-node/0.0.1a6",
                "address": "addr1z84q0denmyep98ph3tmzwsmw0j7zau9ljmsqx6a4rvaau66j2c79gy9l76sdg0xwhd7r0c0kna0tycz4y5s6mlenh8pq777e2a",
                "feed": "HOSKY-ADA",
                "utxo": "4e81b76a3a3b893c93a62f03b7a6bd20e4cea8a4a55eb0b14e137d2bf6b5bd8d#1",
                "token1_volume": 10515543526099.0,
                "token2_volume": 269764.515261,
                "price": 2.5653882235517294e-08,
                "amounts": {
                    "a0028f350aaabe0545fdcb56b039bfb08e4bb4d8c4d7c3c7d481c235.484f534b59": 10515543526099,
                    "lovelace": 269764515261,
                },
            },
            {
                "token1_name": "484f534b59",
                "token1_decimals": 0,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 131967553,
                "source": "SundaeSwapV3",
                "collector": "cnt-collector-node/0.0.1a6",
                "address": "addr1x8srqftqemf0mjlukfszd97ljuxdp44r372txfcr75wrz26rnxqnmtv3hdu2t6chcfhl2zzjh36a87nmd6dwsu3jenqsslnz7e",
                "feed": "HOSKY-ADA",
                "utxo": "f49feb784b8d0ea2f8a8ac19fa8f1a6cc0bc3dd1d500d82d574dd3aa103fe736#0",
                "token1_volume": 5528690758.0,
                "token2_volume": 162.791072,
                "price": 2.9444778000006927e-08,
                "amounts": {
                    "a0028f350aaabe0545fdcb56b039bfb08e4bb4d8c4d7c3c7d481c235.484f534b59": 5528690758,
                    "lovelace": 162791072,
                },
            },
            {
                "token1_name": "484f534b59",
                "token1_decimals": 0,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 131967553,
                "source": "WingRiders",
                "collector": "cnt-collector-node/0.0.1a6",
                "address": "addr1z8nvjzjeydcn4atcd93aac8allvrpjn7pjr2qsweukpnayvgedqwg3tvxxvhlgnrzujmpw9qful70s6tfga5gyadds4qsksxeq",
                "feed": "HOSKY-ADA",
                "utxo": "d1d6df2f374831c5c537446ce137bbfecbb71ab989467e78ace896b29cebd2c3#0",
                "token1_volume": 618634191895.0,
                "token2_volume": 15578.856528,
                "price": 2.5182663247692233e-08,
                "amounts": {
                    "a0028f350aaabe0545fdcb56b039bfb08e4bb4d8c4d7c3c7d481c235.484f534b59": 618634191895,
                    "lovelace": 15578856528,
                },
            },
            {
                "token1_name": "484f534b59",
                "token1_decimals": 0,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 131967553,
                "source": "SundaeSwap",
                "collector": "cnt-collector-node/0.0.1a6",
                "address": "addr1w9qzpelu9hn45pefc0xr4ac4kdxeswq7pndul2vuj59u8tqaxdznu",
                "feed": "HOSKY-ADA",
                "utxo": "4112afa73893d8d79db774ff08433096e1815dae27ad591e1728cccfe532c286#0",
                "token1_volume": 308654071167.0,
                "token2_volume": 7983.697923,
                "price": 2.5866167560382994e-08,
                "amounts": {
                    "a0028f350aaabe0545fdcb56b039bfb08e4bb4d8c4d7c3c7d481c235.484f534b59": 308654071167,
                    "lovelace": 7983697923,
                },
            },
            {
                "token1_name": "484f534b59",
                "token1_decimals": 0,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 131967553,
                "source": "Spectrum",
                "collector": "cnt-collector-node/0.0.1a6",
                "address": "addr1x8nz307k3sr60gu0e47cmajssy4fmld7u493a4xztjrll0aj764lvrxdayh2ux30fl0ktuh27csgmpevdu89jlxppvrswgxsta",
                "feed": "HOSKY-ADA",
                "utxo": "e73165c509583a98f2177bf7ceb11d8858a6d28fb5371e629f450d683dd33b59#0",
                "token1_volume": 35715257295.0,
                "token2_volume": 1273.047206,
                "price": 3.564435208977822e-08,
                "amounts": {
                    "a0028f350aaabe0545fdcb56b039bfb08e4bb4d8c4d7c3c7d481c235.484f534b59": 35715257295,
                    "lovelace": 1273047206,
                },
            },
        ],
        "data_points": [
            [
                3741652600266.0,
                10515543526099.0,
                5528690758.0,
                618634191895.0,
                308654071167.0,
                35715257295.0,
            ],
            [
                94139.929485,
                269764.515261,
                162.791072,
                15578.856528,
                7983.697923,
                1273.047206,
            ],
        ],
        "calculated_value": "2.5542478419089345e-08",
        "feed": "HOSKY-ADA",
        "identity": {
            "node_id": "1284744e-402d-4adf-acea-c92e6a3afb1f",
            "location": {
                "ip": "138.197.169.231",
                "city": "Toronto",
                "region": "Ontario",
                "country": "CA",
                "loc": "43.7064,-79.3986",
                "org": "AS14061 DigitalOcean, LLC",
                "postal": "M5A",
                "timezone": "America/Toronto",
                "readme": "https://ipinfo.io/",
            },
        },
        "content_signature": "d832dcd9ce3e9adf7ba90b3433f5d905ab9d8fc173e322a5ed3b18e0bac6102b",
        "errors": [],
    },
    "node_id": "1284744e-402d-4adf-acea-c92e6a3afb1f",
    "validation_timestamp": "2024-08-13T07:25:11Z",
}


@time_machine.travel(datetime.datetime(2018, 2, 19, 12, 55, 00, tzinfo=timezone.utc))
@pytest.mark.asyncio
async def test_small_numbers(mocker, tmp_path):
    """Tests the handling of very small numbers and resulting output
    in the validator.
    """
    assert not pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(app.state.ctx)
    assert pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    mocker.patch("tempfile.gettempdir", return_value=str(tmp_path))
    # Legacy mock, allows previous tests to pass.
    mocker.patch(
        "src.validator_node_api.validation_algorithm.check_feed_type_cnt",
        return_value=False,
    )
    nodes = fetch_data(feed=HOSKYADA)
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

    os.environ["ORCFAX_ARWEAVE_WALLET"] = "disabled"

    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as validation_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}{VALIDATION_ENDPOINT_HOSKY_ADA}",
            validation_client,
        ) as validation_websocket:
            async with httpx.AsyncClient(
                transport=ASGIWebSocketTransport(app)
            ) as datum_client:
                async with aconnect_ws(
                    f"{ARBITRARY_VALIDATOR_TEST_SERVER}{DATUM_ENDPOINT}", datum_client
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
                    assert "CER/HOSKY-ADA/" in datum["feed_id"]
                    assert datum["body"] == {"numerator": 51, "denominator": 2000000000}
