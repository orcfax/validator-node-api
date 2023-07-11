"""Helper functions for the validator-api code."""

import base64
import datetime
import hashlib
import json
from datetime import timezone
from fractions import Fraction
from importlib.metadata import PackageNotFoundError, version

import numpy as np
from pydantic import validate_call

try:
    import config
except ModuleNotFoundError:
    try:
        from src.validator_node_api import config
    except ModuleNotFoundError:
        from validator_node_api import config


def get_utc_timestamp_now():
    """Get a formatted UTC timestamp for 'now' that can be used when
    a timestamp is needed.
    """
    return datetime.datetime.now(timezone.utc).strftime(config.UTC_TIME_FORMAT)


def format_float(num):
    """Override Python's handling of floats and automatic conversion to
    scientific notation.
    """
    return f"{np.format_float_positional(num, trim='-')}"


def _format_file_name_string(file_name: str) -> str:
    """Remove special characters from potential file names."""
    return file_name.replace(":", "-").replace(" ", "-")


def _select_from_db(feed_id: str, nodes_number: int):
    """Select statement to select rows from the database that match a
    feed_id and that are the only ones in contention for selection, i.e.
    they are the last n-values and haven't previously been contended.

    Example:

    ```sql
        SELECT node_id, raw_data, date_time
        FROM
            (
                SELECT * FROM data_points
                WHERE feed_id = 'ADA-USD'
                ORDER BY ROWID DESC
                LIMIT 5
            )
        WHERE contended == FALSE;
    ```
    """

    select_tx = (
        f"SELECT node_id, raw_data, date_time "
        f"FROM (SELECT * from data_points WHERE FEED_ID = '{feed_id}' "
        f"ORDER BY ROWID DESC "
        f"LIMIT {nodes_number}) "
        f"WHERE contended = FALSE;"
    )

    return select_tx


def _update_contended(feed_id: str, nodes_number: int):
    """Update statement to set the first five rows of the database to be
    contended.

    NB. in time, this could probably just be updated to a full-on
    delete statement, i,e, DELETE FROM.

    Example;

    ```sql
        BEGIN;
        UPDATE data_points
        SET contended = TRUE
        FROM
            (
                SELECT * from data_points
                WHERE FEED_ID = 'ADA-USD'
                ORDER BY ROWID DESC
                LIMIT 5
            )
        AS alias WHERE data_points.id = alias.id;
        COMMIT;
    ```
    """

    update_tx = (
        "UPDATE data_points "
        "SET contended = TRUE "
        f"FROM (SELECT * from data_points WHERE FEED_ID = '{feed_id}' "
        "ORDER BY ROWID DESC "
        f"LIMIT {nodes_number}) "
        "AS alias "
        "WHERE data_points.id = alias.id;"
    )
    return update_tx


def recreate_content_signature(timestamp: str, data_points: str, node_id: str) -> str:
    """Returns a SHA256 hash for the values in the given list.

    The hash is used in the datum and verifiable by accessing this
    information in the validation data in the Arkly package.

    From the collector node, the `content_signature` is generated as
    follows:

    ```python
        content_signature_input = [
            # message.timestamp
            # message.data_points
            # message.identity.node_id (UUID component)
        ]
    ```

    """
    content_signature_input = [
        timestamp,
    ]
    for data in data_points:
        if isinstance(data, list):
            content_signature_input.append(data)
        else:
            content_signature_input.append(format_float(data))
    content_signature_input.append(
        node_id,
    )
    digest = hashlib.sha256()
    for token_input in content_signature_input:
        digest.update(f"{token_input}".encode())
    return f"{digest.hexdigest()}"


@validate_call
def orcfax_round(value: float) -> float:
    """Round floating point numbers consistently and in a centralized
    way. If a number needs to be rounded, it should be done via this
    function. If the rounding function changes it should be changed
    in here.
    """
    return round(value, config.DECIMAL_PLACES)


@validate_call
def orcfax_fraction(value) -> tuple[int, int]:
    """Return a consistent numerator/denominator for a decimal.

    A string or floating point number is accepted and converted to
    string either way for the conversion by fraction.

    :return: tuple(int (numerator), int (denominator))
    """
    fraction = Fraction(f"{value}")
    return fraction.numerator, fraction.denominator


def create_base64_payload(data_to_encode: dict) -> str:
    """Create a base64 object for an Orcfax message attachment."""
    return base64.b64encode(json.dumps(data_to_encode).encode("utf-8"))


def get_version():
    """Return package version to the calling code.

    Version is set to a default value if it isn't picked up by importlib
    as anticipated, i.e. if the code hasn't been installed or isn't
    being run as a package correctly.
    """
    __version__ = "0.0.0-dev"
    try:
        __version__ = version("validator-node-api")
    except PackageNotFoundError:
        # package is not installed
        pass
    return __version__


def _software_version_string():
    """Return a software version for Bagging and User-Agent needs."""
    return f"{config.SOURCE_SYSTEM_NAME} ({get_version()})"
