"""Tests features of datum creation in the validator.

The datum is responsible for various other parts of the Orcfax process,
for example, controlling the timestamp that arrives on-chain. This needs
to be extremely fault-tolerant.
"""

import datetime
from datetime import timezone

import time_machine

from src.validator_node_api.create_datum_object import current_time_in_milliseconds


@time_machine.travel(datetime.datetime(2012, 1, 14, 12, 30, tzinfo=timezone.utc))
def test_current_time_in_ms():
    """Ensure that current time is reported correctly."""
    res = current_time_in_milliseconds()
    assert res == 1326544200000
    res_milliseconds = res / 1000
    assert res_milliseconds == 1326544200
    # From timestamp will only work if the timestamp is in seconds so
    # we also make sure a ValueError isn't thrown if parsing fails.
    assert (
        datetime.datetime.strftime(
            datetime.datetime.fromtimestamp(res_milliseconds, tz=timezone.utc),
            format="%Y-%m-%dT%H:%M:%SZ",
        )
        == "2012-01-14T12:30:00Z"
    )
