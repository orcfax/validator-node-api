"""Code to generate a message object for Orcfax."""

import base64
import json
import uuid
from collections import OrderedDict
from typing import Final

try:
    import config
    from helpers import _format_file_name_string, create_base64_payload
except ModuleNotFoundError:
    try:
        from src.validator_node_api import config
        from src.validator_node_api.helpers import (
            _format_file_name_string,
            create_base64_payload,
        )
    except ModuleNotFoundError:
        from validator_node_api import config
        from validator_node_api.helpers import (
            _format_file_name_string,
            create_base64_payload,
        )


CEX_BASED_ON: Final[OrderedDict] = {
    "@type": "MediaObject",
    "name": "Exchange data",
    "additionalType": "Central Exchange Data",
    "description": "the raw information received by an Orcfax collector from a central exchange (CEX) API",
}

DEX_BASED_ON: Final[OrderedDict] = {
    "@type": "MediaObject",
    "name": "Exchange data",
    "additionalType": "Decentralized Exchange Data",
    "description": "the on-chain liquidity pool data from a decentralized exchange (DEX) as read by an Orcfax collector-node",
}


def create_message_attachment(feed_data: dict) -> dict:
    """Create a message attachment object for the feed message object.

    The object looks as follows and needs to be reversible:

    ```json
            "messageAttachment": {
                "encoding": "application/json;base64",
                "text": "ICB7CiAgICAicmVzcG9===="
            }
    ```
    """

    data_to_encode = {}
    data_to_encode["request_url"] = feed_data["request_url"]
    data_to_encode["response"] = feed_data["response"]
    base64encoded = create_base64_payload(data_to_encode)

    attachment = {}
    attachment["encoding"] = "application/json;base64"
    attachment["text"] = base64encoded.decode()

    return attachment


def create_message_object(
    feed_id: str, collector: str, feed_data: dict
) -> tuple[str, str]:
    """Create a message object for the Orcfax package. The message
    object looks as follows:

    ```json
        {
            "@context": "https://schema.org",
            "type": "Message",
            "name": "ADA-USD",
            "sender": "https://api.kraken.com/0/public/Ticker?pair=ADAUSD",
            "recipient": "kraken-collector-0.0.0-dev",
            "identifier": "urn:orcfax:bafa8b5b-9ff8-473c-884e-d76218643776",
            "dateReceived": "2023-08-02T11:37:56Z",
            "messageAttachment": {
                "encoding": "application/json;base64",
                "text": "ICB7CiAgICAicmVzcG9===="
            }
        }
    ```

    NB. Construction of the object done below is pretty rudimentary.
    We should consider an object based approach where the object can
    serialize itself.

    Function returns fully-baked string to limit modification outside.
    """
    message_obj = OrderedDict()
    message_obj["@context"] = config.SCHEMA_ORG
    message_obj["type"] = "Message"
    message_obj["name"] = feed_id
    message_obj["isBasedOn"] = CEX_BASED_ON
    message_obj["sender"] = feed_data["request_url"]
    message_obj["recipient"] = feed_data["collector"].replace(" ", "-")
    message_obj["identifier"] = f"urn:orcfax:{uuid.uuid4()}"
    message_obj["dateReceived"] = feed_data["request_timestamp"]
    message_obj["messageAttachment"] = create_message_attachment(feed_data)
    message_timestamp = feed_data["request_timestamp"]
    message_name = _format_file_name_string(
        f"message-{feed_id}-{collector}-{message_timestamp}.json"
    )
    return (
        message_name,
        message_obj,
    )


def create_message_attachment_cnt(feed_data: dict) -> dict:
    """Encode the CNT data in a message attachment.

    The data looks as follows. We encode this as otherwise it doesn't
    fit within the schema.org graph format that has been adopted by
    Orcfax.

    ```json
        {
            "block_height": 112190031,
            "source": "MinSwap",
            "address": "addr1z8snz7c4974vzdpxu65ruphl3zjdvtxw8strf2c2tmqnxzf6g882n6sa2gxnk42heavu7uddl5jdl0ektf5f204mmc7s3ykuf9",
            "feed": "ADA-FACT",
            "utxo": "38ea812059d04ecc3a394f4d99282bafe340ad974441e3bb980efc412e5d6fc3#0",
            "price": 0.030169796954724024,
            "amounts": {
                "lovelace": 340428964611,
                "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 11283767176885,
            },
        }
    ```

    """

    base64encoded = base64.b64encode(json.dumps(feed_data).encode("utf-8"))
    attachment = {}
    attachment["encoding"] = "application/json;base64"
    attachment["text"] = base64encoded.decode()
    return attachment


def create_message_object_cnt(
    feed_id: str, collector: str, timestamp: str, feed_data: dict
) -> tuple[str, str]:
    """Create a message object for CNT feeds.

    NB. on first pass, the only substantial differences to the previous
    messages are sender, recipient, and the naming of the request_timestamp
    fields.

    The message attachment component is also different.

    This may change in future, but if not, we can merge these two functions
    once again.

    We might want to ask if we want to represent on-chain time more accurately
    using block-height.
    """

    message_obj = OrderedDict()
    message_obj["@context"] = config.SCHEMA_ORG
    message_obj["type"] = "Message"
    message_obj["name"] = feed_id
    message_obj["isBasedOn"] = DEX_BASED_ON
    message_obj["sender"] = (
        f"urn:cardano:address:{feed_data['source']}:{feed_data['address']}".lower()
    )
    message_obj["recipient"] = f"{feed_data['source']}-{feed_data['collector']}"

    message_obj["identifier"] = f"urn:orcfax:{uuid.uuid4()}"
    message_obj["dateReceived"] = timestamp

    message_obj["messageAttachment"] = create_message_attachment_cnt(feed_data)
    message_timestamp = timestamp
    message_name = _format_file_name_string(
        f"message-{feed_id}-{collector}-{message_timestamp}.json"
    )
    return (
        message_name,
        message_obj,
    )
