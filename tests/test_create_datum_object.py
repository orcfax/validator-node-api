"""Ensure that the datum archival object is created correctly."""

import json

from src.validator_node_api import feeds
from src.validator_node_api.create_datum_object import create_datum_object
from src.validator_node_api.validator_types import NodeData

node_data = {
    "message": {
        "timestamp": "2024-03-06T10:25:51Z",
        "raw": [
            {
                "token1_name": "6f7263666178746f6b656e",
                "token1_decimals": 6,
                "token2_name": "lovelace",
                "token2_decimals": 6,
                "block_height": 118154425,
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
                "block_height": 118154437,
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
                "block_height": 118154437,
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
                "block_height": 118154451,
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


def test_create_datum_obj(mocker):
    """Test to ensure the datum object is created correctly."""
    feed_obj = feeds.FeedObj(
        feed_type=feeds.FEED_TYPE_CNT,
        identifier="FACT-ADA",
        name="FACT-ADA",
        pair_1="FACT",
        pair_2="ADA",
        selected_node=None,
        prefix="CER",
    )
    selected_node = NodeData(**node_data)
    feed_obj.selected_node = selected_node
    mocker.patch(
        "src.validator_node_api.create_datum_object.current_time_in_milliseconds",
        return_value=123,
    )
    mocker.patch(
        "src.validator_node_api.create_datum_object.human_timestamp",
        return_value="1970-01-01",
    )
    mocker.patch(
        "src.validator_node_api.helpers.get_utc_timestamp_now",
        return_value="1970-01-02",
    )
    datum_obj = create_datum_object(
        feed_obj=feed_obj, fact_identifier="urn:orcfax:12345"
    )
    assert datum_obj[0] == "fact-statement-datum-FACT-ADA-1970-01-02.json"
    datum_record = json.loads(json.dumps(datum_obj[1]))
    assert datum_record == {
        "@context": "https://schema.org",
        "type": "Message",
        "name": "CER/FACT-ADA/3",
        "identifier": "urn:orcfax:12345",
        "publisher": {
            "@type": "Organization",
            "name": "Orcfax",
            "url": "https://orcfax.io/",
        },
        "dateCreated": "1970-01-01",
        "messageAttachment": {
            "encoding": "application/json:base64",
            "text": "ewogICJmZWVkX2lkIjogIkNFUi9GQUNULUFEQS8zIiwKICAiY3JlYXRlZF9hdCI6IDEyMywKICAiYm9keSI6IHsKICAgICJudW1lcmF0b3IiOiA0LAogICAgImRlbm9taW5hdG9yIjogMTI1CiAgfQp9",
        },
    }
    assert datum_obj[2] == {
        "feed_id": "CER/FACT-ADA/3",
        "created_at": 123,
        "body": {"numerator": 4, "denominator": 125},
    }
    assert (
        datum_obj[2]["body"]["numerator"] / datum_obj[2]["body"]["denominator"] == 0.032
    )
