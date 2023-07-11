"""Test functions associated with retrieving block height for CNT
data.

Example good Ogmios response:

```json
    {
    "startTime": "2026-03-25T06:18:00.486837475Z",
    "lastKnownTip": {
        "slot": 182875371,
        "id": "5c35ededeea71cc317f40fc7b6e9b05d7a7a70d3b71290c8f666f32276484638",
        "height": 13204538
    },
    "lastTipUpdate": "2026-03-25T12:27:54.955983939Z",
    "networkSynchronization": 1.00000,
    "currentEra": "conway",
    "metrics": {
        "activeConnections": 0,
        "runtimeStats": {
        "cpuTime": 76705712584,
        "currentHeapSize": 451,
        "gcCpuTime": 63661437405,
        "maxHeapSize": 451
        },
        "sessionDurations": {
        "max": 0,
        "mean": 0,
        "min": 0
        },
        "totalConnections": 0,
        "totalMessages": 0,
        "totalUnrouted": 0
    },
    "connectionStatus": "connected",
    "currentEpoch": 620,
    "slotInEpoch": 398571,
    "version": "v6.14.0 (8d5799df)",
    "network": "mainnet"
    }
```

Example bad Ogmios response:

```json
    {
    "startTime": "2026-03-25T06:18:00.486837475Z",
    "lastKnownTip": "origin",
    "lastTipUpdate": null,
    "networkSynchronization": null,
    "currentEra": null,
    "metrics": {
        "activeConnections": 0,
        "runtimeStats": {
        "cpuTime": 168941376,
        "currentHeapSize": 175,
        "gcCpuTime": 69276375,
        "maxHeapSize": 176
        },
        "sessionDurations": {
        "max": 0,
        "mean": 0,
        "min": 0
        },
        "totalConnections": 0,
        "totalMessages": 0,
        "totalUnrouted": 0
    },
    "connectionStatus": "disconnected",
    "currentEpoch": null,
    "slotInEpoch": null,
    "version": "v6.14.0 (8d5799df)",
    "network": null
    }
```

"""

import contextvars
import pathlib
from dataclasses import dataclass

import apsw as sqlite  # pylint: disable=E0401     # cannot import module
import pytest
import pytest_mock

from src.validator_node_api import (
    config,
    database_initialization,
    node_helpers,
    validation_algorithm,
    validator_types,
)

node_data = {
    "message": {
        "timestamp": "2024-03-06T10:25:51Z",
        "raw": [
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 100000,
                "source": "MinSwap",
                "collector": "cnt-collector-node/0.0.1",
                "address": "addr1z8snz7c4974vzdpxu65ruphl3zjdvtxw8strf2c2tmqnxzf6g882n6sa2gxnk42heavu7uddl5jdl0ektf5f204mmc7s3ykuf9",
                "feed": "FACT-ADA",
                "utxo": "30d685d53d5077559ee6179e8321a12f562e8d2ec4216b8e3ac62275dc73dfda#0",
                "token1_volume": 7028455.498867,
                "token2_volume": 226645.040537,
                "price": 0.03224677748525769,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 7028455498867,
                    "lovelace": 226645040537,
                },
            },
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 100000,
                "source": "WingRiders",
                "collector": "cnt-collector-node/0.0.1",
                "address": "addr1z8nvjzjeydcn4atcd93aac8allvrpjn7pjr2qsweukpnayg6pp9snyy9v7uwarxd7dqc5k52egtc49y5w5h3nqqdy6qs2nzs8y",
                "feed": "FACT-ADA",
                "utxo": "3cc35204141e40541a610c739d7332fc247e6cc3c0f763a0e49fe48430793a9d#0",
                "token1_volume": 36703492.018977,
                "token2_volume": 1180727.237637,
                "price": 0.03216934337001292,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 36703492018977,
                    "lovelace": 1180727237637,
                },
            },
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 100000,
                "source": "SundaeSwap",
                "collector": "cnt-collector-node/0.0.1",
                "address": "addr1w9qzpelu9hn45pefc0xr4ac4kdxeswq7pndul2vuj59u8tqaxdznu",
                "feed": "FACT-ADA",
                "utxo": "8d84dccbf4fc608f412628c26d7e3fb072288a7223cfcd27206df9cdb735bb6c#0",
                "token1_volume": 4828647.426486,
                "token2_volume": 156524.764261,
                "price": 0.032415861096511935,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 4828647426486,
                    "lovelace": 156524764261,
                },
            },
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 100000,
                "source": "Spectrum",
                "collector": "cnt-collector-node/0.0.1",
                "address": "addr1x94ec3t25egvhqy2n265xfhq882jxhkknurfe9ny4rl9k6dj764lvrxdayh2ux30fl0ktuh27csgmpevdu89jlxppvrst84slu",
                "feed": "FACT-ADA",
                "utxo": "a481f02516c1e3badc2768714f5db2c20e52adc465f89d7d0e84bf6b15e027a6#1",
                "token1_volume": 30910.612626,
                "token2_volume": 1057.227437,
                "price": 0.0342027332098468,
                "amounts": {
                    "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 30910612626,
                    "lovelace": 1057227437,
                },
            },
        ],
        "data_points": [
            [7028455.498867, 36703492.018977, 4828647.426486, 30910.612626],
            [226645.040537, 1180727.237637, 156524.764261, 1057.227437],
        ],
        "calculated_value": "0.032",
        "feed": "FACT-ADA",
        "identity": {
            "node_id": "82ee9140-19ad-488c-98d3-90206c2fbac4",
            "location": {
                "ip": "37.4.251.103",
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
        "content_signature": "899cb8c5f2f0718d74a8d601ca8481512142d265766c4183a8f2b0bf30c2b436",
        "errors": [],
    },
    "node_id": "82ee9140-19ad-488c-98d3-90206c2fbac4",
    "validation_timestamp": "2024-03-06T10:25:51Z",
}


@pytest.fixture(autouse=True)
def clear_ogmios_cache():
    """Ensure the TTL cache is cleared for querying the ogmios
    endpoint.
    """
    yield
    node_helpers.ogmios_request.cache_clear()


def create_database(ctx: contextvars.Context):
    """Create database for storing test data."""
    try:
        pathlib.Path(ctx[config.CTX_DATABASE]).unlink()
    except FileNotFoundError:
        pass
    connection = sqlite.Connection(ctx[config.CTX_DATABASE])
    database_initialization._enable_best_practice(connection)
    database_initialization.create_database(connection)


@dataclass
class OgmiosMockResponse:
    status_code: int
    content: dict

    def json(self):
        """Return JSON to the caller."""
        return {
            "lastKnownTip": {
                "height": 100001,
            }
        }


@dataclass
class OgmiosMockResponseNegative:
    status_code: int
    content: dict

    def json(self):
        """Return JSON to the caller."""
        return {"error": "value"}


fallback_tests = [
    # Fallback works.
    ([OgmiosMockResponse(400, {}), OgmiosMockResponse(200, {})], 1, 100001),
    # Fallback works but we ultimately raise an exception.
    ([OgmiosMockResponse(400, {}), OgmiosMockResponse(400, {})], 0, 0),
    # We loop negative results twice because we have two defualt
    # endpoints in the tests, but we could also move these to a
    # separate test in future.
    ([OgmiosMockResponseNegative(200, {}), OgmiosMockResponseNegative(200, {})], 0, 0),
]


@pytest.mark.parametrize("side_effect, len_result, db_value", fallback_tests)
def test_slot_fallback(
    mocker: pytest_mock.plugin.MockerFixture,
    default_ctx: contextvars.Context,
    side_effect: list,
    len_result: int,
    db_value: int,
):
    """Ensure that the ogmios helper can fall back on additional
    endpoints configured in the session config.
    """

    assert not pathlib.Path(
        default_ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(default_ctx)
    assert pathlib.Path(
        default_ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    nodes = [validator_types.NodeData(**node_data)]
    mocker.patch("requests.get", side_effect=side_effect)
    # A moderately trivial test, we will just use an IF here for both
    # conditions unless the test gets more complicated.
    if len_result == 0:
        with pytest.raises(validator_types.NodeError):
            validation_algorithm.check_node_block_height(default_ctx, nodes)
        assert database_initialization.retrieve_block_height(default_ctx) == db_value
        return
    res = validation_algorithm.check_node_block_height(default_ctx, nodes)
    assert len(res) == len_result
    assert database_initialization.retrieve_block_height(default_ctx) == db_value


block_height_tests_good = [
    # Equivalent block-height.
    (100000),
    # +20 seconds.
    (100001),
    # +40 seconds.
    (100002),
    # +60 seconds.
    (100003),
    # +80 seconds.
    (100004),
]


@pytest.mark.parametrize("curr_block", block_height_tests_good)
def test_block_height_good(
    mocker: pytest_mock.plugin.MockerFixture,
    default_ctx: contextvars.Context,
    curr_block: int,
):
    """Provide some tests when the node message is valid."""
    assert not pathlib.Path(
        default_ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(default_ctx)
    assert pathlib.Path(
        default_ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    nodes = [validator_types.NodeData(**node_data)]
    assert config.BLOCK_HEIGHT_THRESHOLD == 4
    mocker.patch(
        "src.validator_node_api.validation_algorithm.get_current_block_height",
        return_value=curr_block,
    )
    res = validation_algorithm.check_node_block_height(default_ctx, nodes)
    assert len(res) > 0
    assert database_initialization.retrieve_block_height(default_ctx) == curr_block


block_height_tests_bad = [
    # Extremely low block height.
    (2, False),
    # +100 seconds.
    (100005, False),
    # +120 seconds.
    (100006, False),
    # Very large number.
    (9999999, False),
    # Negative number. Raises exception.
    (-1, True),
    # Zero. Raises exception.
    (0, True),
]


@pytest.mark.parametrize("curr_block, raises_exception", block_height_tests_bad)
def test_block_height_bad(
    mocker: pytest_mock.plugin.MockerFixture,
    default_ctx: contextvars.Context,
    curr_block: int,
    raises_exception: bool,
):
    """Provide some tests when the node message is invalid."""
    assert not pathlib.Path(
        default_ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(default_ctx)
    assert pathlib.Path(
        default_ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    prev_block_height = database_initialization.retrieve_block_height(default_ctx)
    nodes = [validator_types.NodeData(**node_data)]
    assert config.BLOCK_HEIGHT_THRESHOLD == 4
    mocker.patch(
        "src.validator_node_api.validation_algorithm.get_current_block_height",
        return_value=curr_block,
    )
    if raises_exception:
        with pytest.raises(validator_types.NodeError):
            validation_algorithm.check_node_block_height(default_ctx, nodes)
        return
    res = validation_algorithm.check_node_block_height(default_ctx, nodes)
    assert len(res) == 0
    assert (
        database_initialization.retrieve_block_height(default_ctx) != prev_block_height
    )
    assert database_initialization.retrieve_block_height(default_ctx) == curr_block


block_height_db_tests = [
    # Previous block is less than current block -- passes.
    (900, 100000, True),
    # Previous block is equal current block -- fails.
    (1000, 1000, False),
    # Previous block is greater than current block -- fails.
    (1001, 1000, False),
]


@pytest.mark.parametrize("prev_block, curr_block, passes", block_height_db_tests)
def test_block_height_db_test(
    mocker: pytest_mock.plugin.MockerFixture,
    default_ctx: contextvars.Context,
    prev_block: int,
    curr_block: int,
    passes: bool,
):
    """Ensure the validator behaves correctly when the DB and block
    height aren't aligned.
    """
    assert not pathlib.Path(
        default_ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(default_ctx)
    assert pathlib.Path(
        default_ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    nodes = [validator_types.NodeData(**node_data)]
    database_initialization.store_block_height(default_ctx, prev_block)
    mocker.patch(
        "src.validator_node_api.validation_algorithm.get_current_block_height",
        return_value=curr_block,
    )
    if not passes:
        with pytest.raises(validator_types.NodeError):
            validation_algorithm.check_node_block_height(default_ctx, nodes)
        return
    res = validation_algorithm.check_node_block_height(default_ctx, nodes)
    assert len(res) > 0
    assert database_initialization.retrieve_block_height(default_ctx) == curr_block
