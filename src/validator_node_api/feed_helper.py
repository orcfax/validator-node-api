"""Helpers for processing feed specification data."""

# pylint: disable=E0611,R0902

import logging

from pydantic import TypeAdapter
from pydantic.dataclasses import dataclass

logger = logging.getLogger(__name__)


@dataclass
class FeedSpec:
    pair: str
    label: str
    interval: int
    deviation: int
    source: str
    calculation: str
    status: str
    type: str = "CER"


async def read_feeds_file(feed_dict: dict) -> list[FeedSpec]:
    """ "Read feed data into memory for use in the script."""
    feed_spec_adapter = TypeAdapter(FeedSpec)
    logger.info("cer-feeds version: %s", feed_dict["meta"]["version"])
    logger.info("number of feeds in feeds file: %s", len(feed_dict["feeds"]))
    feeds = []
    for item in feed_dict["feeds"]:
        feed_spec_obj = feed_spec_adapter.validate_python(item)
        feeds.append(feed_spec_obj)
    return feeds
