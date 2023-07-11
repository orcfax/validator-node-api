"""Code to generate a fact statement datum object for Orcfax."""

import base64
import json
import logging
import time
from collections import OrderedDict
from dataclasses import asdict, dataclass
from datetime import datetime, timezone

from pydantic import validate_call

try:
    import config
    import feeds
    import helpers
    from helpers import _format_file_name_string, orcfax_fraction
except ModuleNotFoundError:
    try:
        from src.validator_node_api import config, feeds, helpers
        from src.validator_node_api.helpers import (
            _format_file_name_string,
            orcfax_fraction,
        )
    except ModuleNotFoundError:
        from validator_node_api import config, feeds, helpers
        from validator_node_api.helpers import _format_file_name_string, orcfax_fraction

logger = logging.getLogger(__name__)


@dataclass
class FactStatementBody:
    """Stores information about the fact statement."""

    numerator: int
    denominator: int


@dataclass
class FactStatement:
    """Contextualizes the fact statement."""

    feed_id: str
    created_at: int
    body: FactStatementBody


@validate_call(validate_return=True)
def create_datum(
    feed_id: str, created_at: int, numerator: int, denominator: int
) -> dict:
    """Create a fact statement object and return it."""
    body = FactStatementBody(numerator, denominator)
    fact_statement = FactStatement(feed_id, created_at, body)
    return asdict(fact_statement)


def current_time_in_milliseconds() -> int:
    """Return current time in milliseconds."""
    return int(time.time_ns() / 1000000)


def human_timestamp(timestamp: int) -> None:
    """Output a human readable version of a timestamp given in
    milliseconds.
    From validator nodes through to publication we need to be working in
    milliseconds.
    """
    timestamp = datetime.fromtimestamp(timestamp / 1000, tz=timezone.utc)
    return datetime.strftime(timestamp, format="%Y-%m-%dT%H:%M:%SZ")


def create_feed_id(feed_obj: feeds.FeedObj) -> str:
    """Create a feed identifier."""
    return f"{feed_obj.prefix}/{feed_obj.name}/{config.ORCFAX_SCHEMA_VERSION}"


def create_on_chain_datum(feed_obj: feeds.FeedObj, validation_time: int):
    """Create the object to be published on-chain.

    ```json
        {
            "feed_id": "pf:<src>:BASE-REFERENCE",
            "created_at": 1715258569905,
            "body": {
                "numerator": 1414213,
                "denominator": 1000000
            }
        }
    ```
    """
    published_feed_id = create_feed_id(feed_obj=feed_obj)
    value_as_numerator, value_as_denominator = orcfax_fraction(
        feed_obj.selected_node.message.calculated_value
    )
    published_numerator = value_as_numerator
    published_denominator = value_as_denominator
    published_validation_time = validation_time
    return create_datum(
        feed_id=published_feed_id,
        created_at=published_validation_time,
        numerator=published_numerator,
        denominator=published_denominator,
    )


def create_off_chain_record(
    feed_obj: feeds.FeedObj,
    datum_to_publish: dict,
    validation_time: int,
    fact_identifier: str,
):
    """ "Create the object to be recorder off-chain, e.g. in audit
    package.

    ```json
        {
            "@context": "https://schema.org",
            "type": "Message",
            "name": "CER/ADA-USD/3",
            "publisher": {
                "@type": "Organization",
                "name": "Orcfax",
                "url": "https://orcfax.io/"
            }
            "datePublished": "2024-05-15T16:01:10Z",
            "messageAttachment": {
                "encoding": "application/json;base64",
                "text": "ewogICAgImZlZWRfaWQiOiAicGY6ZGV4OkZBQ1QtQURBIiwKICAgICJjcmVhdGVkX2F0IjogMTcxNTcxNjgxODE2OCwKICAgICJib2R5IjogewogICAgICAgICJudW1lcmF0b3IiOiAzMjIwNiwKICAgICAgICAiZGVub21pbmF0b3IiOiA2CiAgICB9Cn0K"
                }
            }
        }
    ```

    """
    organization = OrderedDict()
    organization["@type"] = "Organization"
    organization["name"] = "Orcfax"
    organization["url"] = config.ORCFAX_URL

    datum = OrderedDict()
    datum["@context"] = config.SCHEMA_ORG
    datum["type"] = "Message"
    datum["name"] = create_feed_id(feed_obj=feed_obj)
    datum["identifier"] = fact_identifier
    datum["publisher"] = organization
    datum["dateCreated"] = human_timestamp(validation_time)
    datum["messageAttachment"] = {
        "encoding": "application/json:base64",
        "text": base64.b64encode(
            f"{json.dumps(datum_to_publish, indent=2)}".encode()
        ).decode(),
    }
    return datum


def create_datum_object(feed_obj: feeds.FeedObj, fact_identifier: str) -> tuple:
    """Create a datum for publication and an archival record for it for
    storage off-chain.
    """

    validation_time = current_time_in_milliseconds()
    datum_to_publish = create_on_chain_datum(
        feed_obj=feed_obj, validation_time=validation_time
    )
    datum_record_obj = create_off_chain_record(
        feed_obj=feed_obj,
        datum_to_publish=datum_to_publish,
        validation_time=validation_time,
        fact_identifier=fact_identifier,
    )
    datum_timestamp = helpers.get_utc_timestamp_now()
    datum_file_name = _format_file_name_string(
        f"fact-statement-datum-{feed_obj.name}-{datum_timestamp}.json"
    )
    return (
        datum_file_name,
        datum_record_obj,
        datum_to_publish,
    )
