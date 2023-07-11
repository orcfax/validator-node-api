"""Code to generate a fact statement object for Orcfax."""

import uuid
from collections import OrderedDict
from typing import Union

try:
    import config
    import feeds
    import helpers
    from helpers import _format_file_name_string, get_version, orcfax_round
    from validator_types import MessageDataCEX, MessageDataCNT
except ModuleNotFoundError:
    try:
        from src.validator_node_api import config, feeds, helpers
        from src.validator_node_api.helpers import (
            _format_file_name_string,
            get_version,
            orcfax_round,
        )
        from src.validator_node_api.validator_types import (
            MessageDataCEX,
            MessageDataCNT,
        )
    except ModuleNotFoundError:
        from validator_node_api import config, feeds, helpers
        from validator_node_api.helpers import (
            _format_file_name_string,
            get_version,
            orcfax_round,
        )
        from validator_node_api.validator_types import MessageDataCEX, MessageDataCNT


def create_fact_statement_object(  # pylint: disable=R0913
    feed_obj: feeds.FeedObj,
    message: Union[MessageDataCEX | MessageDataCNT],
    message_objects: list[str],
    validation_file_name: str,
    validation_obj_identifier: str,
) -> OrderedDict:
    """Construct a fact statement object for storing with Arkly.

    Example:

    ```json
    {
        "@context": "https://schema.org",
        "type": "Claim",
        "description": [
            "ADA price in USD",
            "USD price in ADA"
        ],
        "text": [
            "The price of 1 ADA at 2023-08-24T09:36:09Z is 0.2673 USD",
            "The price of 1 USD at 2023-08-24T09:36:09Z is 3.7411148522259636 ADA"
        ],
        "about": {
            "@type": "MonetaryAmount",
            "additionalType": "CurrencyPair",
            "name": "ADA-USD|USD-ADA",
            "value": [
                0.2673,
                3.7411148522259636
            ]
        },
        "claimInterpreter": "Orcfax",
        "appearance": [
            "message-ADA-USD-kraken-collector-0.0.0-dev-2023-08-24T09-36-09Z.json",
            "message-ADA-USD-coinbase-collector-0.0.0-dev-2023-08-24T09-36-09Z.json",
            "message-ADA-USD-kucoin-collector-0.0.0-dev-2023-08-24T09-36-09Z.json"
        ],
        "isBasedOn": {
            "@type": "CreativeWork",
            "name": "validation-ADA-USD-2023-08-24T09-36-37Z.json",
            "creator": "Orcfax Validator Node: 0.0.0-dev",
            "identifier": "urn:orcfax:c9f38bee-3dc6-44f2-8875-7be231ecd66e",
            "license": "https://creativecommons.org/licenses/by/4.0/"
        }
    }
    ```
    """

    # pylint: disable=R0914

    fs_timestamp = helpers.get_utc_timestamp_now()

    label = f"{feed_obj.pair_1} price in {feed_obj.pair_2}"

    based_on = OrderedDict()
    based_on["@type"] = "CreativeWork"
    based_on["name"] = validation_file_name
    based_on["creator"] = f"Orcfax Validator Node: {get_version()}"
    based_on["identifier"] = validation_obj_identifier
    based_on["license"] = "https://creativecommons.org/licenses/by/4.0/"

    calculated_value = orcfax_round(float(message.calculated_value))
    orcfax_round(1 / float(message.calculated_value))

    about_obj = OrderedDict()
    about_obj["@type"] = "ExchangeRateSpecification"
    about_obj["currency"] = f"{feed_obj.pair_1}"

    cer_obj = OrderedDict()
    cer_obj["@type"] = "UnitPriceSpecification"
    cer_obj["price"] = calculated_value
    cer_obj["priceCurrency"] = f"{feed_obj.pair_2}"

    about_obj["currentExchangeRate"] = cer_obj

    fact_statement_obj = OrderedDict()
    fact_statement_obj["@context"] = config.SCHEMA_ORG
    fact_statement_obj["type"] = "Claim"
    fact_statement_obj["description"] = label
    fact_statement_obj["identifier"] = f"urn:orcfax:{uuid.uuid4()}"
    fact_statement_obj["dateCreated"] = f"{fs_timestamp}"

    fact_statement_obj["text"] = (
        f"The price of 1 {feed_obj.pair_1} at {fs_timestamp} is {calculated_value} {feed_obj.pair_2}"
    )

    fact_statement_obj["about"] = about_obj

    claim_interpreter = OrderedDict()
    claim_interpreter["@type"] = "Organization"
    claim_interpreter["name"] = "Orcfax"
    claim_interpreter["url"] = config.ORCFAX_URL

    fact_statement_obj["claimInterpreter"] = claim_interpreter

    fact_statement_obj["appearance"] = [
        message_obj[0] for message_obj in message_objects
    ]
    fact_statement_obj["isBasedOn"] = based_on

    fact_statement_file_name = _format_file_name_string(
        f"fact-statement-{message.feed}-{fs_timestamp}.json"
    )
    return fact_statement_file_name, fact_statement_obj
