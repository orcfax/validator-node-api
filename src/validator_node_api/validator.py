"""(MOCK) Validator code for Orcfax federated feeds.

This code produces rudimentary validation of feed data and selects a
node at random for publication.

This code is meant to run at a given heartbeat.

Inputs:
    * Feed data from orcfax nodes (websocket/database).

Outputs:
    * Block explorer notification (web-socket push).
    * Datum for publication by COOP (web-socket push).
    * Arkly package (POST to api.arkly.io).
"""

import asyncio
import contextvars
import logging
import uuid
from typing import Union

import apsw as sqlite  # pylint: disable=E0401

try:
    import config
    import database_initialization
    import feeds
    from create_datum_object import create_datum_object
    from create_fact_statement_object import create_fact_statement_object
    from create_message_object import create_message_object, create_message_object_cnt
    from create_publication_object import create_publication_object
    from create_validation_object import create_validation_object
    from create_version_object import create_version_object
    from helpers import _select_from_db, _update_contended
    from select_node import select_node_from_valid_sources
    from send_to_arkly import make_metadata_tags, save_to_disk_and_send_to_arkly
    from validation_algorithm import validate_sources
    from validator_types import (
        ArchiveError,
        NodeData,
        NodeError,
        OrcfaxArweaveMessageObj,
    )
except ModuleNotFoundError:
    try:
        from src.validator_node_api import config, database_initialization, feeds
        from src.validator_node_api.create_datum_object import create_datum_object
        from src.validator_node_api.create_fact_statement_object import (
            create_fact_statement_object,
        )
        from src.validator_node_api.create_message_object import (
            create_message_object,
            create_message_object_cnt,
        )
        from src.validator_node_api.create_publication_object import (
            create_publication_object,
        )
        from src.validator_node_api.create_validation_object import (
            create_validation_object,
        )
        from src.validator_node_api.create_version_object import create_version_object
        from src.validator_node_api.helpers import _select_from_db, _update_contended
        from src.validator_node_api.select_node import select_node_from_valid_sources
        from src.validator_node_api.send_to_arkly import (
            make_metadata_tags,
            save_to_disk_and_send_to_arkly,
        )
        from src.validator_node_api.validation_algorithm import validate_sources
        from src.validator_node_api.validator_types import (
            ArchiveError,
            NodeData,
            NodeError,
            OrcfaxArweaveMessageObj,
        )
    except ModuleNotFoundError:
        from validator_node_api import config, database_initialization, feeds
        from validator_node_api.create_datum_object import create_datum_object
        from validator_node_api.create_fact_statement_object import (
            create_fact_statement_object,
        )
        from validator_node_api.create_message_object import (
            create_message_object,
            create_message_object_cnt,
        )
        from validator_node_api.create_publication_object import (
            create_publication_object,
        )
        from validator_node_api.create_validation_object import create_validation_object
        from validator_node_api.create_version_object import create_version_object
        from validator_node_api.helpers import _select_from_db, _update_contended
        from validator_node_api.select_node import select_node_from_valid_sources
        from validator_node_api.send_to_arkly import (
            make_metadata_tags,
            save_to_disk_and_send_to_arkly,
        )
        from validator_node_api.validation_algorithm import validate_sources
        from validator_node_api.validator_types import (
            ArchiveError,
            NodeData,
            NodeError,
            OrcfaxArweaveMessageObj,
        )


logger = logging.getLogger(__name__)


def connect_to_source(ctx: contextvars.Context, feed_id: str, db_path: str):
    """Connect to the validator-node web-socket and return the latest
    data to be validated.

    NB. This clearly doesn't connect to the web-socket yet so needs to
    be added.

    The database functionality below works as follows:

        * Lock the DB.
        * Select the last n-rows only and only if not previously
          contended.
        * If contended, return 0 rows.
        * If not-contended they become our candidates for validation
          and are forwarded to that process.
        * Once contenders are selected, update the database to mark
          those rows as contended.
        * Unlock the DB.

    When the database is locked incoming feeds will be temporarily
    blocked. This has been tested as being okay in the interim.

    NB. It goes without saying, we need to improve on this as the
    solution scales and more feeds are added.
    """

    connection = sqlite.Connection(db_path, flags=sqlite.SQLITE_OPEN_READWRITE)
    database_initialization._enable_best_practice(connection)
    select_tx = _select_from_db(feed_id, ctx[config.CTX_NODES_NUMBER])
    update_tx = _update_contended(feed_id, ctx[config.CTX_NODES_NUMBER])

    sources = []
    with connection:
        source_data = connection.execute(select_tx)
        # ensure in-memory data is converted to a list before it is
        # overwritten by the update_tx. NB. Requires much better unit
        # testing.
        sources = list(source_data)
        connection.execute(update_tx)

    logger.info("selected %s sources from the database", len(sources))
    return sources


def create_broadcast_data(
    feed_obj: feeds.FeedObj,
    datum: dict,
    published_value: float,
) -> dict:
    """Provider a testable wrapper for the generation of broadcast
    data.
    """
    broadcast_data = {}
    broadcast_data["feed_id"] = feed_obj.name
    broadcast_data["datum"] = datum
    broadcast_data["published_value"] = published_value
    return broadcast_data


def create_message_objects_cnt(feed_obj: feeds.FeedObj) -> list[dict]:
    """Creates the message objects required for CNT objects."""
    message_objects = []
    timestamp = feed_obj.selected_node.message.timestamp
    for item in feed_obj.selected_node.message.raw:
        collector = item["source"]
        logger.info("packaging data for: %s", collector)
        message_file_name, message_data = create_message_object_cnt(
            feed_id=feed_obj.name,
            collector=collector,
            timestamp=timestamp,
            feed_data=item,
        )
        message_objects.append(OrcfaxArweaveMessageObj(message_file_name, message_data))
    return message_objects


def create_message_objects_fiat(feed_obj: feeds.FeedObj) -> list[dict]:
    """Creates the message objects required for FIAT objects."""
    message_objects = []
    for item in feed_obj.selected_node.message.raw:
        collector = item["collector"]
        logger.info("packaging data for: %s", collector)
        message_file_name, message_data = create_message_object(
            feed_id=feed_obj.name,
            collector=collector,
            feed_data=item,
        )
        message_objects.append(OrcfaxArweaveMessageObj(message_file_name, message_data))
    return message_objects


def create_message_objects(feed_obj: feeds.FeedObj) -> list[dict]:
    """Wraps the creation of the message objects to be output to the
    validation package.
    """

    # If CNT follow a different path to match the different data type.
    if feed_obj.feed_type == feeds.FEED_TYPE_CNT:
        return create_message_objects_cnt(feed_obj)

    # Create message objects from the raw data output by the FIAT
    # collectors.
    return create_message_objects_fiat(feed_obj)


async def package_data_and_extract_broadcast_data(
    ctx: contextvars.Context,
    selected_node: NodeData,
    feed_obj: feeds.FeedObj,
) -> dict:
    """Packages the data from Orcfax to be pushed to Arkly and return
    the Datum that will be published on-chain.

    There are five objects created in total:

        1) Datum object (fact statement summary)
        2) Fact statement object.
        3) Message objects.
        4) Validation object.

    The fact-statement object is a composites of the message
    and validation objects, and link to those.

    The datum is a composite of the message objects and summarizes that
    information.
    """

    # pylint: disable=R0914     # too many local variables

    # prepare to refactor this function by ensuring our data is consistent.
    assert selected_node == feed_obj.selected_node

    # Orcfax objects are written to disk, message objects are needed
    # to tie message data into the fact statement object.
    message_objects = create_message_objects(feed_obj)

    orcfax_objects = []
    orcfax_objects = orcfax_objects + message_objects

    ### DATUM ##########################################################
    ### DATUM ##########################################################
    ### DATUM ##########################################################

    # Create a fact statement datum object.
    fact_identifier = f"urn:orcfax:{uuid.uuid4()}"
    (
        datum_file_name,
        datum_record_obj,
        datum_for_publication,
    ) = create_datum_object(
        feed_obj=feed_obj,
        fact_identifier=fact_identifier,
    )
    orcfax_objects.append(OrcfaxArweaveMessageObj(datum_file_name, datum_record_obj))

    ### DATUM ##########################################################
    ### DATUM ##########################################################
    ### DATUM ##########################################################

    # Create a validation object.
    (
        validation_file_name,
        validation_data,
        validation_obj_identifier,
    ) = create_validation_object(
        feed_obj=feed_obj,
        validated_node=selected_node,
    )
    orcfax_objects.append(
        OrcfaxArweaveMessageObj(validation_file_name, validation_data)
    )

    # Create a fact statement object.
    fact_statement_file_name, fact_statement_data = create_fact_statement_object(
        feed_obj=feed_obj,
        message=selected_node.message,
        message_objects=message_objects,
        validation_file_name=validation_file_name,
        validation_obj_identifier=validation_obj_identifier,
    )

    orcfax_objects.append(
        OrcfaxArweaveMessageObj(fact_statement_file_name, fact_statement_data)
    )

    version_file_name, version_data = create_version_object()
    orcfax_objects.append(OrcfaxArweaveMessageObj(version_file_name, version_data))

    ### TAGS ##########################################################
    ### TAGS ##########################################################
    ### TAGS ##########################################################

    # Generate metadata tags. These tags are important for Arkly, for
    # Bag-Info.txt, and the Orcfax Explorer.
    tags = make_metadata_tags(
        ctx=ctx,
        feed_obj=feed_obj,
        datum=datum_for_publication,
        fact_statement=fact_statement_data,
        fact_identifier=fact_identifier,
    )

    ### TAGS ##########################################################
    ### TAGS ##########################################################
    ### TAGS ##########################################################

    # NB: Pushing the data to Arkly via here is perhaps the one thing
    # outside of the bounds of this section of code.
    #
    # Websocket:    Datum.
    # Websocket:    Explorer.
    # REST API:     Arkly.
    #
    # This may need a further interface in-between the API and validator
    # to do more of the heavy lifting here.
    #
    storage_id = await save_to_disk_and_send_to_arkly(
        ctx=ctx,
        feed_obj=feed_obj,
        selected_node=selected_node,
        orcfax_objects=orcfax_objects,
        tags=tags,
    )

    ### CREATE TX METADATA AND DATUM
    ### CREATE TX METADATA AND DATUM
    ### CREATE TX METADATA AND DATUM

    publication_data = create_publication_object(
        fact_identifier=fact_identifier,
        storage_id=storage_id,
        datum_for_publication=datum_for_publication,
    )

    # Broadcast data provides the data needed for the API to respond to
    # various read-only websockets providing information about Orcfax's
    # operation.
    broadcast_data = create_broadcast_data(
        feed_obj=feed_obj,
        datum=publication_data,
        published_value=selected_node.message.calculated_value,
    )

    return broadcast_data


async def validate_and_return_results(
    ctx: contextvars.Context,
    feed_obj: feeds.FeedObj,
    sources: list[tuple],
    supported_feeds: list[feeds.FeedObj],
) -> Union[dict | None]:
    """Wrap validation and return functions to enable async processing
    of results. If there are any errors `None` is returned which must
    be handled upstream.
    """

    try:
        sources = validate_sources(
            ctx=ctx,
            feed_obj=feed_obj,
            sources=sources,
            supported_feeds=supported_feeds,
        )

        # Validation complete, select a node and package the data.
        selected_node_obj = select_node_from_valid_sources(ctx, sources)
        selected_node = selected_node_obj.selected_node
        logger.info("selected node ID: %s", selected_node.node_id)

        feed_obj.selected_node = selected_node

        # Package the data.
        broadcast_data = await package_data_and_extract_broadcast_data(
            ctx=ctx,
            selected_node=selected_node,
            feed_obj=feed_obj,
        )
        # Return broadcast data to the API.
        return broadcast_data
    except (NodeError, IndexError) as err:
        logger.error("error processing: %s (%s) ", err, feed_obj.name)
        return None
    except ArchiveError as err:
        logger.error("%s", err)
        return None


async def retrieve_and_validate_price_feed_data(
    ctx: contextvars.Context,
    feed_objs: list[feeds.FeedObj],
    db_path: str,
    supported_feeds: list[feeds.FeedObj],
) -> dict:
    """Validate price feeds.

    Currently only validates the baseline ADA-USD data that we have
    been working on and will be replaced once we have validator nodes.

    Returns data that can the be broadcast to the various read-only
    websocket endpoints of Orcfax such as COOP and the Fact Explorer.
    Data includes the Datum and Fact Statement Objects.
    """

    sources = []
    for feed_obj in feed_objs:
        source = connect_to_source(
            ctx=ctx,
            feed_id=feed_obj.name,
            db_path=db_path,
        )
        if not source:
            logger.error(
                "nodes available for '%s' contention is: %s", feed_obj.name, len(source)
            )
        else:
            sources.append((feed_obj, source, supported_feeds))

    if not sources:
        logger.error(
            "no nodes available for selection for any requested feed: %s", len(sources)
        )
        return []

    res = await asyncio.gather(
        *[
            validate_and_return_results(ctx, feed_obj, source, supported)
            for feed_obj, source, supported in sources
        ]
    )

    return res
