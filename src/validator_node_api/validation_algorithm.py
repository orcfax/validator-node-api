"""All functions associated with validation are brought together in
this module to make them easier to audit and to modify. Validate
sources is the central runner for this component.

NB. Logger messages in this module are largely all set to "INFO" and
are appended with `VALIDATION_ALGORITHM` to help searching in the logs
for the validation procedure for auditing purposes. We may still
customize logger so that this is easier to work with.
"""

import contextvars
import json
import logging
from datetime import datetime, timezone
from statistics import median
from typing import Final

import pydantic

try:
    import config
    import database_initialization
    import feeds
    import node_helpers
    import validator_types
    from helpers import orcfax_round, recreate_content_signature
except ModuleNotFoundError:
    try:
        from src.validator_node_api import (
            config,
            database_initialization,
            feeds,
            node_helpers,
            validator_types,
        )
        from src.validator_node_api.helpers import (
            orcfax_round,
            recreate_content_signature,
        )
    except ModuleNotFoundError:
        from validator_node_api import (
            config,
            database_initialization,
            feeds,
            node_helpers,
            validator_types,
        )
        from validator_node_api.helpers import orcfax_round, recreate_content_signature


logger = logging.getLogger(__name__)


VALIDATION_ALGORITHM: Final[str] = ":: validation_algorithm"


def calculate_value_from_data_points(data_points: list[float]) -> float:
    """Provide a method of calculating a value from the given data
    points.

    From orcfax-collector-node:

    Current wisdom is to return the median from the three values
    returned by the node. Outliers will be removed when all nodes
    have collected their data and returned a median.
    """
    return median(data_points)


def calculate_cnt_average(node: validator_types.NodeData) -> float:
    """Calculate CNT average based on the CNT collector algorithm.

    - Token volume is converted to a floating point according to its
      number of decimals.
    - Dex Price is determined by dividing token[0] by token[1].
    - Dex Price is validated against the already retrieved price.
    - Total volume of tokens (on all DEXes) is generated cumulatively by
      adding all token volumes.
    - Average price is then determined by dividing total volume of
      token[0] by total volume of token[1].
    """
    feed = node.message.feed

    # Prep this calculation.
    raw_data = node.message.raw

    # Cumulative counts.
    token1_amount = 0
    token2_amount = 0

    # Cumulatively total token amounts to calculate liquidity.
    for item in raw_data:
        token1_amount += item.get("token1_volume")
        token2_amount += item.get("token2_volume")
        real_amount_token1 = item.get("token1_volume")
        real_amount_token2 = item.get("token2_volume")
        price = real_amount_token2 / real_amount_token1
        if price != item.get("price"):
            err = f"price is wrong! calculated: '{price}', received: '{item.get('price')}' ({feed})"
            logger.error(err)
            raise validator_types.NodeError(err)
    avg_price = token2_amount / token1_amount
    return avg_price


def calculate_feed_value(
    feed_obj: feeds.FeedObj, node: validator_types.NodeData
) -> float:
    """Given a value for a token-pair returned by a feed, ensure that
    the calculated value is accurate to its algorithm.
    """
    if feed_obj.feed_type == feeds.FEED_TYPE_CNT:
        return orcfax_round(calculate_cnt_average(node))
    # validate price pair.
    return orcfax_round(calculate_value_from_data_points(node.message.data_points))


def validate_number_data_points_cnt(node: validator_types.NodeData) -> bool:
    """Validate the number of CNT data points."""
    return (
        # Raw data is greater or equal to min data points for CNT.
        len(node.message.raw) >= validator_types.CNT_MIN_DATA_POINTS
        # Data points length contains CNT data points and Lovelace data points.
        and len(node.message.data_points) == validator_types.CNT_PAIR_COUNT
        # CNT data points greater than or equal to min expected.
        and len(node.message.data_points[0]) >= validator_types.CNT_MIN_DATA_POINTS
        # Lovelace data points greater than or equal to min expected.
        and len(node.message.data_points[1]) >= validator_types.CNT_MIN_DATA_POINTS
        # CNT and Lovelace data points are equal in length.
        and len(node.message.data_points[0]) == len(node.message.data_points[1])
        # Raw messagess equal no. CNT data points.
        and len(node.message.raw) == len(node.message.data_points[0])
        # Raw messagess equal no. Lovelace data points.
        and len(node.message.raw) == len(node.message.data_points[1])
    )


def validate_number_data_points_cex(node: validator_types.NodeData) -> bool:
    """Validate the number of price pair data points."""
    return (
        # Raw messagess greater or equal to min data points for CEX.
        len(node.message.raw) >= validator_types.CEX_MIN_DATA_POINTS
        # Data points greater or equal to min data points for CEX.
        and len(node.message.data_points) >= validator_types.CEX_MIN_DATA_POINTS
        # Raw messagess equal to length of all data points, e.g. 1 per data source.
        and len(node.message.raw) == len(node.message.data_points)
    )


def validate_number_of_data_points(
    feed_obj: feeds.FeedObj, node: validator_types.NodeData
) -> bool:
    """Validate the number of data points for the two feed types.

    Data points and "raw" messages go hand-in-hand.

    CEX:

        - min 3 data points, there must be as many raw messages as
          data points, e.g. 3 data points, 3 raw messages; 5 data
          points, 5 raw messages.

    CNT:

        - Two data points from each liquidity pool (LP), i.e. a count
          of CNT tokens and a count of Lovelace. The values
          are used to workout the CNT price. Each raw message provides
          two data points.

    """
    if feed_obj.feed_type == feeds.FEED_TYPE_CNT:
        return validate_number_data_points_cnt(node)
    return validate_number_data_points_cex(node)


def validate_calculated_value(
    feed_obj: feeds.FeedObj, node: validator_types.NodeData
) -> None:
    """Validate the calculated value."""
    calculated_value = calculate_feed_value(feed_obj, node)
    node_calculated = orcfax_round(float(node.message.calculated_value))
    logger.debug(
        "calculated values: %s (%s), %s (%s) %s",
        calculated_value,
        type(calculated_value),
        node.message.calculated_value,
        type(node_calculated),
        feed_obj.feed_type,
    )
    if calculated_value != node_calculated:
        raise validator_types.NodeError(
            f"calculated values '{calculated_value}' don't match '{node.message.calculated_value}' {(feed_obj.name)}"
        )
    # Update calculated value so that it matches the code's rounding
    # parameters, e.g. if six decimal places, this value is guaranteed
    # to be six decimal places.
    node.message.calculated_value = node_calculated
    return node


def validate_node_content(
    feed_obj: feeds.FeedObj,
    node: validator_types.NodeData,
    supported_feeds: list[feeds.FeedObj],
) -> bool:
    """Given valid sources, validate the content to ensure it matches
    the expected content and content signature provided.
    """

    logger.info(
        "validating feed name: %s, %s (%s)",
        node.message.feed,
        feed_obj.name,
        feed_obj.feed_type,
    )

    # Validate the feed name to make sure it's supported.
    supported_feed_names = [feed.name for feed in supported_feeds]
    if node.message.feed not in supported_feed_names:
        raise validator_types.NodeError(
            f"feed name '{node.message.feed}' not supported: '{supported_feed_names}'"
        )

    if not validate_number_of_data_points(feed_obj, node):
        raise validator_types.NodeError(
            f"data point validation failed: '{feed_obj.feed_type}': "
            f"raw: '{len(node.message.raw)}'; "
            f"data length: '{len(node.message.data_points)}' "
            f"data: {node.message.data_points}"
        )

    content_signature_to_validate = recreate_content_signature(
        node.message.timestamp,
        node.message.data_points,
        node.message.identity.get("node_id", "badf00d"),
    )

    if content_signature_to_validate != node.message.content_signature:
        raise validator_types.NodeError(
            f"content signature validation failed: '{content_signature_to_validate}' was calculated, expected '{node.message.content_signature}' ({feed_obj.name})"
        )

    node = validate_calculated_value(feed_obj, node)

    return node


def check_content_validity(
    feed_obj: feeds.FeedObj,
    nodes: list[validator_types.NodeData],
    supported_feeds: list[feeds.FeedObj],
) -> list[validator_types.NodeData]:
    """Ensure that node content is valid."""
    valid_nodes = []
    for node in nodes:
        try:
            validate_node_content(feed_obj, node, supported_feeds)
        except validator_types.NodeError as err:
            logger.error(
                "node: '%s' didn't validate: %s %s",
                node.node_id,
                err,
                VALIDATION_ALGORITHM,
            )
            continue
        valid_nodes.append(node)
    return valid_nodes


def check_node_errors(
    ctx: contextvars.Context,
    nodes: list[validator_types.NodeData],
) -> list[validator_types.NodeData]:
    """If there are node errors and too few data points eject the node.
    If there are enough raw values and data points then the node is
    reporting on an acceptable number of sources."""
    valid_nodes = []
    for node in nodes:
        if node.message.errors and (
            len(node.message.raw) < ctx[config.CTX_NODES_CONSENSUS_NUMBER]
            or len(node.message.data_points) < ctx[config.CTX_NODES_CONSENSUS_NUMBER]
        ):
            logger.info(
                "node: '%s' received errors: %s, ejecting %s",
                node.node_id,
                node.message.errors,
                VALIDATION_ALGORITHM,
            )
            continue
        valid_nodes.append(node)
    return valid_nodes


def check_node_uniqueness(
    nodes: list[validator_types.NodeData],
) -> list[validator_types.NodeData]:
    """Ensure that valid nodes are all unique."""
    valid_nodes = []
    invalid_nodes = []
    ids = []
    for node in nodes:
        if node.node_id in ids:
            logger.info(
                "node: '%s' is not unique, adding to invalid nodes %s",
                node.node_id,
                VALIDATION_ALGORITHM,
            )
            invalid_nodes.append(node.node_id)
            continue
        ids.append(node.node_id)

    for node in nodes:
        if node.node_id in invalid_nodes:
            logger.info("ejecting invalid node: %s %s", node, VALIDATION_ALGORITHM)
            continue
        valid_nodes.append(node)
    return valid_nodes


def check_node_timestamps(
    nodes: list[validator_types.NodeData],
) -> list[validator_types.NodeData]:
    """Ensure timestamps are all within a given threshold from now."""
    valid_nodes = []
    validation_timestamp = datetime.now(timezone.utc)
    for node in nodes:
        timestamp = datetime.strptime(
            node.message.timestamp, config.UTC_TIME_FORMAT
        ).replace(tzinfo=timezone.utc)
        delta = timestamp - validation_timestamp
        # Make sure that time isn't in the future.
        if delta.total_seconds() >= 0:
            logger.info(
                "node '%s' timestamp delta '%s' is > 0 (in the future) and so is invalid, ejecting %s",
                node.node_id,
                delta.total_seconds(),
                VALIDATION_ALGORITHM,
            )
            continue
        logger.info(
            "time delta node id '%s': %s %s",
            node.node_id,
            (-(delta.total_seconds())),
            VALIDATION_ALGORITHM,
        )
        # Ensure that the time delta is within a certain number of seconds
        # in the past.
        if -delta.total_seconds() >= config.NODES_TIME_THRESHOLD:
            logger.info(
                "node '%s' timestamp delta '%s' is > '%s' and so is invalid, ejecting %s",
                node.node_id,
                delta.total_seconds(),
                config.NODES_TIME_THRESHOLD,
                VALIDATION_ALGORITHM,
            )
            continue
        node.validation_timestamp = (
            f"{validation_timestamp.strftime(config.UTC_TIME_FORMAT)}"
        )
        valid_nodes.append(node)
    return valid_nodes


def get_current_block_height(ctx: contextvars.Context) -> int:
    """Retrieve current block height from Ogmios and validate it against
    null.
    """
    endpoints = ctx[config.CTX_OGMIOS]
    block_height = node_helpers.check_ogmios_block_height(endpoints)
    if block_height == 0:
        raise validator_types.NodeError(
            "problem retrieving block height or ogmios has not been initialized"
        )
    return block_height


def check_node_block_height(
    ctx: contextvars.Context,
    nodes: list[validator_types.NodeData],
) -> list[validator_types.NodeData]:
    """Check CNT block height against currently known Ogmios height."""
    valid_nodes = []
    current_block_height = get_current_block_height(ctx)
    logger.debug("current block height: %s", current_block_height)
    previous_block_height = database_initialization.retrieve_block_height(ctx)
    if current_block_height <= previous_block_height:
        raise validator_types.NodeError(
            f"check Cardano node status: block height '{current_block_height}' hasn't changed and hasn't been updated in the database, previous: '{previous_block_height}'",
        )
    logger.debug("storing height before checking node data")
    database_initialization.store_block_height(ctx, current_block_height)
    for node in nodes:
        valid = True
        for raw in node.message.raw:
            msg_block_height = int(raw["block_height"])
            if msg_block_height <= 0:
                raise validator_types.NodeError("message block height is zero")
            if not current_block_height >= msg_block_height:
                valid = False
                break
            calculated = current_block_height - msg_block_height
            logger.debug("message block height: %s", msg_block_height)
            logger.debug(
                "threshold: '%s', calculated: '%s'",
                config.BLOCK_HEIGHT_THRESHOLD,
                calculated,
            )
            if calculated > config.BLOCK_HEIGHT_THRESHOLD:
                # Number of blocks since message is too high, fail
                # validation.
                valid = False
                break
        if not valid:
            logger.debug("rejecting node because of block height: %s", node)
            continue
        valid_nodes.append(node)
    return valid_nodes


def parse_node_messages(
    sources: list[validator_types.NodeData],
) -> list[validator_types.NodeData]:
    """Parse node messages and return only valid ones."""
    valid_nodes = []
    for source in sources:
        # Retrieve the node id and raw data.
        node_id = source[0]
        raw_data = json.loads(source[1])
        # Node data is wrapped in a message key by the sender.
        try:
            message_data = validator_types.MessageDataCEX(**raw_data["message"])
        except pydantic.ValidationError:
            try:
                message_data = validator_types.MessageDataCNT(**raw_data["message"])
            except pydantic.ValidationError as err:
                logger.info(
                    "cannot parse message data from node: '%s': %s, ejecting %s",
                    node_id,
                    err,
                    VALIDATION_ALGORITHM,
                )
        node_data = validator_types.NodeData(message=message_data)
        node_data.node_id = node_id
        valid_nodes.append(node_data)
    return valid_nodes


def check_consensus_validity(
    ctx: contextvars.Context, nodes: list[validator_types.NodeData]
) -> None:
    """Ensure that our expected consensus number is still being
    reached after validation.
    """
    feed = nodes[0].message.feed
    if len(nodes) < ctx[config.CTX_NODES_CONSENSUS_NUMBER]:
        raise validator_types.NodeError(
            f"not enough nodes to reach consensus: '{len(nodes)}' expected: '{ctx[config.CTX_NODES_CONSENSUS_NUMBER]}' {VALIDATION_ALGORITHM} ({feed})"
        )


def check_feed_type_cnt(feed_obj: feeds.FeedObj):
    """Helper method allowing us to disabled block height checks.

    We might remove this another time, or rely on more debug flags but
    this allows us to test new code with minimally invasive changes to
    existing tests.
    """
    return feed_obj.feed_type == feeds.FEED_TYPE_CNT


def validate_sources(
    ctx: contextvars.Context,
    feed_obj: feeds.FeedObj,
    sources: list[tuple],
    supported_feeds: list[feeds.FeedObj],
) -> list[tuple]:
    """Validation of data sent from collector nodes.

    Ensure that all nodes in the source list are the following:

        * Can be parsed.
        * Within a valid time threshold, e.g. within 80 seconds in the past.
        * Are unique, nodes with 2+ entries are removed from contention.
        * Returned zero errors.
        * Have valid content signatures.

    A NodeError is returned if we do not have number of nodes matching
    a given consensus number, e.g. fewer than three nodes.

    NB. to consider, outlier detection in the given node calculated
    values.
    """
    logger.info("validating %s potential nodes %s", len(sources), VALIDATION_ALGORITHM)
    valid_nodes = parse_node_messages(sources)
    check_consensus_validity(ctx, valid_nodes)
    if check_feed_type_cnt(feed_obj):
        valid_nodes = check_node_block_height(ctx, valid_nodes)
    valid_nodes = check_node_timestamps(valid_nodes)
    check_consensus_validity(ctx, valid_nodes)
    valid_nodes = check_node_uniqueness(valid_nodes)
    check_consensus_validity(ctx, valid_nodes)
    valid_nodes = check_node_errors(ctx, valid_nodes)
    check_consensus_validity(ctx, valid_nodes)
    valid_nodes = check_content_validity(feed_obj, valid_nodes, supported_feeds)
    check_consensus_validity(ctx, valid_nodes)
    logger.info(
        "validation returning '%s' valid nodes %s",
        len(valid_nodes),
        VALIDATION_ALGORITHM,
    )
    return valid_nodes
