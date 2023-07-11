"""Helpers for the price monitoring websocket."""

import contextvars
import logging

import apsw as sqlite  # pylint: disable=E0401     # cannot import module

try:
    import config
    import database_initialization
except ModuleNotFoundError:
    try:
        from src.validator_node_api import config, database_initialization
    except ModuleNotFoundError:
        from validator_node_api import config, database_initialization

logger = logging.getLogger(__name__)


def _select_last_price_status(connection: sqlite.Connection, feed_id: str) -> bool:
    """Select the last price value in the price monitoring table."""
    published_test = connection.execute(
        f"select published from price_monitoring where UPPER(feed_id) = '{feed_id.upper()}' order by ROWID DESC limit 1"
    )
    for value in published_test:
        # We're safe to access the zeroth index as we have at least one
        # result entering this loop.
        if value[0] == "true":
            return True
    return False


def _select_last_price(
    connection: sqlite.Connection, feed_id: str, published: bool
) -> float:
    """Select last price from the database with a given published status."""
    published = f"{published}".lower()
    row = connection.execute(
        f"SELECT value from price_monitoring where UPPER(feed_id) = '{feed_id.upper()}' AND published = '{published}' order by ROWID DESC limit 1;"
    )
    for value in row:
        return value[0]
    return None


def retrieve_published_unpublished_price_pair(
    connection: sqlite.Connection, feed_id: str
):
    """Connect to the validator database and retrieve the last published
    and last unpublished value for a given feed_id.

    if last_published is the last value return []. If there is no last
    unpublished price, return [].
    """
    logger.info("selecting last published and unpublished prices for: %s", feed_id)
    last_published = _select_last_price_status(connection, feed_id)
    if last_published:
        # The last published price is on-chain and so there is no
        # change in value to be recorded.
        logger.info("no new prices to publish, last price is on-chain (%s)", feed_id)
        return {feed_id: []}
    last_published_price = _select_last_price(connection, feed_id, True)
    last_unpublished_price = _select_last_price(connection, feed_id, False)
    logger.info("%s %s (%s)", last_published_price, last_unpublished_price, feed_id)
    if not last_unpublished_price or not last_published_price:
        # There are no values for the agent to compare.
        logger.info(
            "no price-pair to return (last_published: '%s') (last unpublished: '%s') (%s)",
            last_published_price,
            last_unpublished_price,
            feed_id,
        )
        return {feed_id: []}
    return {feed_id: [last_published_price, last_unpublished_price]}


def get_published_unpublished_price_pair(
    ctx: contextvars.Context, feed_ids: list[str]
) -> dict:
    """Return the last two values from the price monitoring table for a
    given feed_id.

    Function wraps _select_prices_from_the_database to promote testing
    where mocking the `apsw` connection is a pain.

    Response should look as follows:

    ```json
        {
            "feed_delta_pairs": [
                {
                    "ADA-USD": [0.1, 0.2]
                }
            ]
        }
    ```
    """
    connection = sqlite.Connection(
        ctx[config.CTX_DATABASE], flags=sqlite.SQLITE_OPEN_READONLY
    )
    database_initialization._enable_best_practice(connection)
    res = []
    for feed_id in feed_ids:
        res.append(retrieve_published_unpublished_price_pair(connection, feed_id))
    return res
