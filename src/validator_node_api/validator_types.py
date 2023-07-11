"""Types associated with Orcfax nodes and Orcfax node validationn."""

from __future__ import annotations

import json
from collections import namedtuple
from typing import Final, NewType, Optional, Union

import pydantic
from pydantic import BaseModel, TypeAdapter, ValidationError

# Wraps a tuple that makes it a bit easier to pass around Orcfax
# message objects that will eventually be sent to Arweave.
OrcfaxArweaveMessageObj = namedtuple("OrcfaxArweaveMessageObj", ["file_name", "data"])


# CEX requires a minimum of three data sources, and so we will receive
# a single array of three values or more.
CEX_MIN_DATA_POINTS: Final[int] = 3
_CEXRawLen = NewType(
    "_CEXRawLen", pydantic.conlist(dict, min_length=CEX_MIN_DATA_POINTS)
)
_CEXDataPointType = NewType(
    "_CEXDataPointType",
    pydantic.conlist(item_type=float, min_length=CEX_MIN_DATA_POINTS),
)


class ArchiveError(Exception):
    """Exception to raise when there's a problem writing to Arweave."""


class NodeError(Exception):
    """Exception to raise to exit node validation early."""


class MessageDataCEX(BaseModel):
    """CEX Payload of the NodeData message.

    Alternatively, a similar but separate structure may be used in
    validation if we require greater flexibility on that side of things.

    This structure is used in:

        1. Receiving node data.
        2. Aiding validation.
        3. Outputting fact-statement structured data.

    It's a lot.

    Example:

    ```json
    {
      "timestamp": "2023-07-24 17:47:13.843477",
      "raw": [],
      "data_points": [
        0.303016,
        0.3033169776,
        0.3033
      ],
      "calculated_value": 0.30321099253333333,
      "feed": "ADA-USD",
      "identity": {
        "node_id": "d4b7d1a3-7ce6-4ab3-8ef7-6a5282e3e2b5",
        "location": {
          "ip": "170.64.189.192",
          "city": "Sydney",
          "region": "New South Wales",
          "country": "AU",
          "loc": "-33.9092,151.1940",
          "org": "AS14061 DigitalOcean, LLC",
          "postal": "2015",
          "timezone": "Australia/Sydney",
          "readme": "https://ipinfo.io/missingauth"
        }
      },
      "content_signature": "e9d624b602e41133e4a3e37fc506a38456deb20eb993bf4db56947f6bc438908",
      "errors": []
    }
    ```

    """

    timestamp: str
    raw: _CEXRawLen
    data_points: _CEXDataPointType
    calculated_value: str
    feed: str
    identity: dict
    content_signature: str
    errors: Optional[list[dict]] = None


# CNT requires a minimum of just one liquidity pool. Data is calculated
# by comparing a token count with a lovelace count, and so we will
# receive a list consisting of a maximum of two lists, with a minimum of
# one value (CNT count / Lovelace count) in each.
#
# NB. the bigger the LP is, the more stable the price is.
#
CNT_MIN_DATA_POINTS: Final[int] = 1
# Always 2 (1 x CNT count; 1 x lovelace count;), never less, never more.
# Yes, 2 seems obvious, but magic numbers don't need to be guessed.
CNT_PAIR_COUNT: Final[int] = 2
_CNTRawLen = NewType(
    "_CNTRawLen", pydantic.conlist(dict, min_length=CNT_MIN_DATA_POINTS)
)
_CNTDataPointType = NewType(
    "_CNTDataPointType",
    pydantic.conlist(
        item_type=pydantic.conlist(
            item_type=float,
            min_length=CNT_MIN_DATA_POINTS,
        ),
        min_length=CNT_PAIR_COUNT,
        max_length=CNT_PAIR_COUNT,
    ),
)


class MessageDataCNT(BaseModel):
    """CNT Payload of the NodeData message.

    Alternatively, a similar but separate structure may be used in
    validation if we require greater flexibility on that side of things.

    This structure is used in:

        1. Receiving node data.
        2. Aiding validation.
        3. Outputting fact-statement structured data.

    It's a lot.

    Example:

    ```json
    {
      "timestamp": "2023-07-24 17:47:13.843477",
      "raw": [],
      "data_points": [
         [
             634607.739536,
             751.733672
         ],
         [
             208064.794125,
             560.559279
         ]
      ],
      "calculated_value": 0.0000000,
      "feed": "BASE-QUOTE",
      "identity": {
        "node_id": "d4b7d1a3-7ce6-4ab3-8ef7-6a5282e3e2b5",
        "location": {
          "ip": "170.64.189.192",
          "city": "Sydney",
          "region": "New South Wales",
          "country": "AU",
          "loc": "-33.9092,151.1940",
          "org": "AS14061 DigitalOcean, LLC",
          "postal": "2015",
          "timezone": "Australia/Sydney",
          "readme": "https://ipinfo.io/missingauth"
        }
      },
      "content_signature": "e9d624b602e41133e4a3e37fc506a38456deb20eb993bf4db56947f6bc438908",
      "errors": []
    }
    ```

    """

    timestamp: str
    raw: _CNTRawLen
    data_points: _CNTDataPointType
    calculated_value: str
    feed: str
    identity: dict
    content_signature: str
    errors: Optional[list[dict]] = None


class NodeData(BaseModel):
    """A message that is received from the Node."""

    message: Union[MessageDataCEX | MessageDataCNT]
    node_id: Optional[str] = None
    validation_timestamp: Optional[str] = None

    @classmethod
    def __get_validators__(cls):
        # pylint: disable=C0202
        yield cls.validate_to_json

    @classmethod
    def validate_to_json(cls, value):
        """Parse the received node data to return a NodeData instance."""
        if isinstance(value, str):
            return cls(**json.loads(value))
        return value

    def __str__(self) -> str:
        """Prettify output for the caller."""
        return f"Node ID: {self.node_id} :: validation timestamp: {self.validation_timestamp}"


def pydantic_isinstance(obj, pydantic_type):
    """Drop-in function for isinstance using Pydantic capabilities.

    Provides a method of returning extra data about what data we've
    received in the validator.

    via. https://discuss.python.org/t/how-to-isinstance-a-typing-type-so-that-it-works-with-static-type-checkers/44150
    """
    try:
        TypeAdapter(pydantic_type).validate_python(obj)
        return True
    except ValidationError:
        return False
