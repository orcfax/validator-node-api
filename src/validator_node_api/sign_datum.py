"""Helpers for signing datum for sending to publish.

Befoere sending data over a boundary it should be signed by a known
node key so that it can be verified on the other end by a constitution.
"""

import contextvars
import json
import logging

from simple_sign.sign import sign_with_key

try:
    import config
except ModuleNotFoundError:
    try:
        from src.validator_node_api import config
    except ModuleNotFoundError:
        from validator_node_api import config

logger = logging.getLogger(__name__)


def sign_datum(ctx: contextvars.Context, datum: list) -> str:
    """Sign the datum with a configured key and return its CBOR."""

    signing_key = ctx[config.CTX_NODE_SIGNING_KEY]
    if signing_key == config.FEATURE_DISABLED:
        logger.warning("deprecation warning: not signing datum before publication")
        return json.dumps(datum)
    return sign_with_key(json.dumps(datum), signing_key)
