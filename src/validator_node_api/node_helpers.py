"""Cardano node helpers"""

import logging

import cachetools.func
import requests

try:
    import config
except ModuleNotFoundError:
    try:
        from src.validator_node_api import config
    except ModuleNotFoundError:
        from validator_node_api import config

logger = logging.getLogger(__name__)


class OgmiosException(Exception):
    """Ogmios exception to help control flow."""


@cachetools.func.ttl_cache(maxsize=1, ttl=config.NODES_TIME_THRESHOLD)
def ogmios_request(endpoint: str) -> int:
    """Perform an ogmios request and cache the result for the length
    of the length of time determining validity for a node message.
    """
    res = requests.get(endpoint, timeout=30)
    if res.status_code != 200:
        raise OgmiosException("unable to retrieve health status from ogmios")
    try:
        height = int(res.json()["lastKnownTip"]["height"])
    except (requests.exceptions.JSONDecodeError, KeyError) as err:
        raise OgmiosException("unable to retrieve health status from ogmios") from err
    return height


def check_ogmios_block_height(endpoints: list):
    """Retrieve ogmios block height from any of the configured endpoints."""
    height = 0
    for endpoint in endpoints:
        try:
            height = ogmios_request(endpoint)
            break
        except OgmiosException as err:
            logger.error(
                "ogmios error trying again if more endpoints are available: %s", err
            )
            continue
    return height
