"""Library functions for the validator node module."""

import contextvars
import logging
from threading import Lock
from typing import Final

import apsw as sqlite  # pylint: disable=E0401     # cannot import module
import apsw.bestpractice

try:
    import config
    import helpers
    from validator_types import NodeData
except ModuleNotFoundError:
    try:
        from src.validator_node_api import config, helpers
        from src.validator_node_api.validator_types import NodeData
    except ModuleNotFoundError:
        from validator_node_api import config, helpers
        from validator_node_api.validator_types import NodeData


logger = logging.getLogger(__name__)

NULL_ADDRESS: Final[str] = "addrNULL_badf00d404ca5"

CREATE_NODES_TABLE: Final[
    str
] = """
CREATE TABLE IF NOT EXISTS nodes (
    id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL,
    node_id CHAR(56) NOT NULL,
    date_time timestamp
);
"""


CREATE_FEEDS_TABLE: Final[
    str
] = """
CREATE TABLE IF NOT EXISTS feeds (
    id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL,
    name CHAR(56) NOT NULL,
    description TEXT,
    date_time timestamp
);
"""

CREATE_DATA_POINTS_TABLE: Final[
    str
] = """
CREATE TABLE IF NOT EXISTS data_points (
    id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL,
    feed_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    address TEXT NOT NULL,
    raw_data TEXT,
    date_time timestamp,
    contended INTEGER DEFAULT FALSE
);
"""

CREATE_PRICE_MONITORING_TABLE: Final[
    str
] = """
CREATE TABLE IF NOT EXISTS price_monitoring (
    feed_id TEXT NOT NULL,
    value REAL NOT NULL,
    published BOOL DEFAULT "false" NOT NULL,
    date_time timestamp
);
"""

CREATE_TABLE_NODE_STATUS: Final[
    str
] = """
CREATE TABLE IF NOT EXISTS node_status (
    ogmios_block_height INTEGER NOT NULL,
    date_time timestamp
);
"""

CREATE_INDICES: Final[
    str
] = """
    CREATE UNIQUE INDEX IF NOT EXISTS nodes_node_id ON nodes(node_id);
    CREATE UNIQUE INDEX IF NOT EXISTS feeds_name ON feeds(name);
    CREATE INDEX IF NOT EXISTS data_points_feed_id ON data_points(feed_id);
    CREATE INDEX IF NOT EXISTS data_points_node_id ON data_points(node_id);
    CREATE INDEX IF NOT EXISTS data_points_address ON data_points(address);
    CREATE INDEX IF NOT EXISTS data_points_date_time ON data_points(date_time);
    CREATE INDEX IF NOT EXISTS price_monitoring_feed_id ON price_monitoring(feed_id);
"""


def _enable_best_practice(connection: sqlite.Connection):
    """Enable aspw best practice."""
    apsw.bestpractice.connection_wal(connection)
    apsw.bestpractice.connection_busy_timeout(connection)
    apsw.bestpractice.connection_enable_foreign_keys(connection)
    apsw.bestpractice.connection_dqs(connection)
    apsw.bestpractice.library_logging()


def create_database(connection: sqlite.Connection) -> None:
    """Create the tables in the database."""
    connection.execute(CREATE_NODES_TABLE.strip())
    connection.execute(CREATE_FEEDS_TABLE.strip())
    connection.execute(CREATE_DATA_POINTS_TABLE.strip())
    connection.execute(CREATE_PRICE_MONITORING_TABLE.strip())
    connection.execute(CREATE_TABLE_NODE_STATUS.strip())
    connection.execute(CREATE_INDICES.strip())


async def store_and_retrieve_node_id(
    ctx: contextvars.Context, lock: Lock, node: str
) -> int:
    """
    Return the node_id from the database
    Create the node if it does not exist
    :param lock: Database lock
    :param node: The node_id
    :return: node_id
    """
    connection = sqlite.Connection(ctx[config.CTX_DATABASE])
    _enable_best_practice(connection)
    row = connection.execute(f"SELECT id FROM nodes WHERE node_id = '{node}'")
    node_id = None
    try:
        node_id = list(row)[0][0]
        logger.info("returning existing node_id: '%s'", node_id)
    except IndexError:
        lock.acquire(blocking=True)
        connection.execute(
            "INSERT INTO nodes(node_id, date_time) VALUES(?, ?)",
            (node, helpers.get_utc_timestamp_now()),
        )
        lock.release()
        node_id = connection.last_insert_rowid()
        logger.info("returning new node_id: '%s'", node_id)
    connection.close()
    return node_id


def _return_feed_description(feed: str):
    """Return a description from supplied node data."""
    description = f"The {feed.split('-')[0]} / {feed.split('-')[1]} price feed"
    return description


async def store_and_retrieve_feed_id(
    ctx: contextvars.Context, lock: Lock, feed: str
) -> int:
    """
    Return the node_id from the database
    Create the node if it does not exist
    :param lock: Database lock
    :param feed: The feed name
    :return: feed_id
    """
    connection = sqlite.Connection(ctx[config.CTX_DATABASE])
    _enable_best_practice(connection)
    row = connection.execute(f"SELECT id FROM feeds WHERE name = '{feed}'")
    feed_id = None
    try:
        feed_id = list(row)[0][0]
        logger.info("returning existing feed_id: '%s'", feed_id)
    except IndexError:
        lock.acquire(blocking=True)
        connection.execute(
            "INSERT INTO feeds(name, description, date_time) VALUES(?, ?, ?)",
            (feed, _return_feed_description(feed), helpers.get_utc_timestamp_now()),
        )
        lock.release()
        feed_id = connection.last_insert_rowid()
        logger.info("returning new feed_id: '%s'", feed_id)
    connection.close()
    return feed_id


def _store_node_message(
    connection: sqlite.Connection, node: str, address: str, feed: str, raw: str
) -> None:
    """Wrapper for the sqlite insert to enable ease of testing with an
    in-memory database.

    NB. if we can successfully mock out sqlite.Connection we can remove
    this. On first blush I wasn't able to do this, but will likely come
    back to it.
    """

    connection.execute(
        "INSERT INTO data_points(feed_id, node_id, address, raw_data, date_time) VALUES(?, ?, ?, ?, ?);",
        (feed, node, address, str(raw), helpers.get_utc_timestamp_now()),
    )


async def store_node_message(  # pylint: disable=R0913, R0917
    ctx: contextvars.Context, lock: Lock, node: str, address: str, feed: str, raw: str
) -> None:
    """Return the node_id from the database

    :param lock: Database lock
    :param node: The node id from the node.
    :param address: The address that signed the node message.
    :param feed: The feed_id from the node.
    :param raw: Raw message dictionary from the node.
    :return: None
    """
    if not address:
        logger.warning("address is blank and so data must come from a non-signing node")
        address = NULL_ADDRESS
    connection = sqlite.Connection(
        ctx[config.CTX_DATABASE],
        flags=sqlite.SQLITE_OPEN_NOMUTEX | sqlite.SQLITE_OPEN_READWRITE,
    )
    _enable_best_practice(connection)
    lock.acquire(blocking=True)
    _store_node_message(connection, node, address, feed, raw)
    lock.release()
    connection.close()


async def store_calculated_value(
    ctx: contextvars.Context, lock: Lock, feed: NodeData
) -> None:
    """Store a calculated value from the received node data to enable
    the identification of value deviations in price feeds.

    Proposed algorithm:

        1. Retrieve last value in the database.
        2. If the new value and previous values differ, INSERT.
        3. If no values exist, INSERT.

    This then enables a third-party tool to read from the database and
    compare the last two values. If they differ by 1%, the tool can
    request a new value is put on-chain.
    """
    connection = sqlite.Connection(ctx[config.CTX_DATABASE])
    _enable_best_practice(connection)
    lock.acquire(blocking=True)
    feed_id = feed.feed
    value = helpers.orcfax_round(float(feed.calculated_value))
    row = connection.execute(
        f"SELECT value FROM price_monitoring "
        f"WHERE feed_id = '{feed_id}' "
        f"ORDER BY ROWID DESC LIMIT 1"
    )
    try:
        last_row_value = float(list(row)[0][0])
        if value != last_row_value:
            logger.info(
                "new value '%s' is different from previous value, adding to price_monitoring table: '%s'",
                value,
                last_row_value,
            )
            _store_unpublished_value(connection, feed_id, value)
    except IndexError:
        logger.info(
            "price_monitoring table contains no values, inserting '%s': '%s' for the first time",
            feed_id,
            value,
        )
        _store_unpublished_value(connection, feed_id, value)
    lock.release()
    connection.close()


def _store_unpublished_value(connection: sqlite.Connection, feed_id: str, value: float):
    """Store an initial unpublished value in the database."""
    connection.execute(
        "INSERT INTO price_monitoring(feed_id, value, date_time) VALUES (?, ?, ?);",
        (feed_id, value, helpers.get_utc_timestamp_now()),
    )


def _store_published_value(connection: sqlite.Connection, feed_id: str, value: float):
    """Store a published value in the database."""
    connection.execute(
        "INSERT INTO price_monitoring(feed_id, value, published, date_time) VALUES (?, ?, ?, ?);",
        (feed_id, value, "true", helpers.get_utc_timestamp_now()),
    )


async def store_published_value(
    ctx: contextvars.Context, lock: Lock, feed_id: str, value: float
):
    """Store a published feed value to the database."""
    connection = sqlite.Connection(ctx[config.CTX_DATABASE])
    _enable_best_practice(connection)
    lock.acquire(blocking=True)
    _store_published_value(connection, feed_id, value)
    lock.release()
    connection.close()


def _store_block_height(connection: sqlite.Connection, block_height: int):
    """Store block height in the database."""
    connection.execute(
        "INSERT INTO node_status(ogmios_block_height, date_time) VALUES (?, ?);",
        (block_height, helpers.get_utc_timestamp_now()),
    )


def store_block_height(ctx: contextvars.Context, block_height: int):
    """Store block height in the database."""
    connection = sqlite.Connection(ctx[config.CTX_DATABASE])
    _enable_best_practice(connection)
    _store_block_height(connection, block_height)
    connection.close()


def retrieve_block_height(ctx: contextvars.Context):
    """Retrieve block height from the database."""
    connection = sqlite.Connection(ctx[config.CTX_DATABASE])
    res = 0
    value = connection.execute(
        "SELECT ogmios_block_height from node_status order by ogmios_block_height desc limit 1",
    )
    try:
        res = value.fetchone()[0]
    except TypeError:
        # Database has not been initialized yet.
        pass
    connection.close()
    return res
