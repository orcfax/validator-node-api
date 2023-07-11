"""Feeds supported by this validator."""

# pylint: disable=R0902

from dataclasses import dataclass
from typing import Final

try:
    import feed_helper
    from validator_types import NodeData
except ModuleNotFoundError:
    try:
        from src.validator_node_api import feed_helper
        from src.validator_node_api.validator_types import NodeData
    except ModuleNotFoundError:
        from validator_node_api import feed_helper
        from validator_node_api.validator_types import NodeData

# All feeds trigger
#
# NB. legacy and can potentially be removed. TBD.
FEED_IDENTIFIER_ALL: Final[str] = "ee4eed14-ffc2-11ed-9f67-67fb68ae3988"

# Feed types.
FEED_TYPE_CEX: Final[str] = "CEX_PRICE_FEED"
FEED_TYPE_CNT: Final[str] = "CNT_PRICE_FEED"


@dataclass
class FeedObj:
    # e.g. FIAT or CNT.
    feed_type: str
    # e.g. long-format feed identifier for the validator, e.g. `<NAME><UUID>`.
    # UPPER-CASE. Not used in content,
    # e.g. labelling, other naming within the package.
    identifier: str
    # e.g. "ADA-USD", "FACT-ADA" (BASE-REFERENCE).
    name: str
    # e.g. for ADA-USD: ADA.
    pair_1: str
    # e.g. for ADA-USD: USD.
    pair_2: str
    # node object selected by the validator.
    selected_node: NodeData
    # e.g. "cer" == currentExchangeRate.
    prefix: str = "CER"


def cer_feeds_to_feed_obj(feeds: list[feed_helper.FeedSpec]) -> list[FeedObj]:
    """Convert a feed specification to a form that can be used by this
    application.

    Example FeedSpec:

    ```py
        @dataclass
        class FeedSpec:
            pair: str
            label: str
            interval: int
            deviation: int
            source: str     # mapped to FEED_TYPE_CNT or FEED_TYPE_CEX
            calculation: str
            status: str
            type: str = "CER"
    ```

    """
    feeds_list = []
    for item in feeds:
        new_feed = FeedObj(
            feed_type=FEED_TYPE_CNT if item.source.lower() == "dex" else FEED_TYPE_CEX,
            identifier=item.pair.upper(),
            name=item.label,
            pair_1=item.label.split("-", 1)[0],
            pair_2=item.label.split("-", 1)[1],
            selected_node=None,
            prefix=item.type.upper(),
        )
        feeds_list.append(new_feed)
    return feeds_list


def get_feeds_supported(feeds: list[FeedObj]) -> list[str]:
    """Return a list of feed identiifers that are supported by the
    validator from the in-memory feeds-list.
    """
    return [FEED_IDENTIFIER_ALL] + [feed.identifier.upper() for feed in feeds]


def get_feeds_lookup(feeds: list[FeedObj]) -> dict[FeedObj]:
    """Return a dictionary of feed objects for lookup throughout the
    application.
    """
    feeds_dict = {}
    for feed in feeds:
        feeds_dict[feed.identifier.upper()] = feed
    return feeds_dict
