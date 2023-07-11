"""Test datetime handlers."""

# pylint: disable=R0917

from datetime import datetime, timezone

import pytest

from src.validator_node_api.config import UTC_TIME_FORMAT
from src.validator_node_api.datetime_handlers import (
    generate_epoch_timestamps,
    get_start_of_week_timestamp,
)

# pylint: disable=R0913

date_tests = [
    # Sun, 1st January.
    (
        "2012-01-01T12:20:50Z",
        {
            "Unix-Time": 1325420450,
            "Epoch Year": 1325376000,
            "Epoch Month": 1325376000,
            "Epoch Week": 1324857600,
            "Epoch Day": 1325376000,
            "Epoch Hour": 1325419200,
        },
        "2012-01-01T00:00:00Z",
        "2012-01-01T00:00:00Z",
        "2011-12-26T00:00:00Z",
        "2012-01-01T00:00:00Z",
        "2012-01-01T12:00:00Z",
    ),
    # Mon, 24th June.
    (
        "2024-06-24T12:20:00Z",
        {
            "Unix-Time": 1719231600,
            "Epoch Year": 1704067200,
            "Epoch Month": 1717200000,
            "Epoch Week": 1719187200,
            "Epoch Day": 1719187200,
            "Epoch Hour": 1719230400,
        },
        "2024-01-01T00:00:00Z",
        "2024-06-01T00:00:00Z",
        "2024-06-24T00:00:00Z",
        "2024-06-24T00:00:00Z",
        "2024-06-24T12:00:00Z",
    ),
    # Sun, 23rd June.
    (
        "2024-06-23T13:00:01Z",
        {
            "Unix-Time": 1719147601,
            "Epoch Year": 1704067200,
            "Epoch Month": 1717200000,
            "Epoch Week": 1718582400,
            "Epoch Day": 1719100800,
            "Epoch Hour": 1719147600,
        },
        "2024-01-01T00:00:00Z",
        "2024-06-01T00:00:00Z",
        "2024-06-17T00:00:00Z",
        "2024-06-23T00:00:00Z",
        "2024-06-23T13:00:00Z",
    ),
    # Thu, 1st January.
    (
        "1970-01-08T00:00:00Z",
        {
            "Unix-Time": 604800,
            "Epoch Year": 0,
            "Epoch Month": 0,
            "Epoch Week": 345600,
            "Epoch Day": 604800,
            "Epoch Hour": 604800,
        },
        "1970-01-01T00:00:00Z",
        "1970-01-01T00:00:00Z",
        "1970-01-05T00:00:00Z",
        "1970-01-08T00:00:00Z",
        "1970-01-08T00:00:00Z",
    ),
    # Thu, 1st January..
    (
        "1970-01-01T01:00:00Z",
        {
            "Unix-Time": 3600,
            "Epoch Year": 0,
            "Epoch Month": 0,
            "Epoch Week": -259200,
            "Epoch Day": 0,
            "Epoch Hour": 3600,
        },
        "1970-01-01T00:00:00Z",
        "1970-01-01T00:00:00Z",
        "1969-12-29T00:00:00Z",
        "1970-01-01T00:00:00Z",
        "1970-01-01T01:00:00Z",
    ),
    # Tue, 25th June.
    (
        "2024-06-25T12:20:00Z",
        {
            "Unix-Time": 1719318000,
            "Epoch Year": 1704067200,
            "Epoch Month": 1717200000,
            "Epoch Week": 1719187200,
            "Epoch Day": 1719273600,
            "Epoch Hour": 1719316800,
        },
        "2024-01-01T00:00:00Z",
        "2024-06-01T00:00:00Z",
        "2024-06-24T00:00:00Z",
        "2024-06-25T00:00:00Z",
        "2024-06-25T12:00:00Z",
    ),
    # Wed, 26th June.
    (
        "2024-06-26T07:30:40Z",
        {
            "Unix-Time": 1719387040,
            "Epoch Year": 1704067200,
            "Epoch Month": 1717200000,
            "Epoch Week": 1719187200,
            "Epoch Day": 1719360000,
            "Epoch Hour": 1719385200,
        },
        "2024-01-01T00:00:00Z",
        "2024-06-01T00:00:00Z",
        "2024-06-24T00:00:00Z",
        "2024-06-26T00:00:00Z",
        "2024-06-26T07:00:00Z",
    ),
]


@pytest.mark.parametrize(
    "date, expected, precision_year, precision_month, precision_week, precision_day, precision_hour",
    date_tests,
)
def test_epoch_timestamps(
    date,
    expected,
    precision_year,
    precision_month,
    precision_week,
    precision_day,
    precision_hour,
):
    """Ensure that the epoch timestamps are returned as expected."""

    res = generate_epoch_timestamps(date)
    assert res == expected

    # For developer ergonomics, make the translation abundantly clear.
    timestamp_year = datetime.fromtimestamp(res["Epoch Year"], tz=timezone.utc)
    assert timestamp_year.strftime(UTC_TIME_FORMAT) == precision_year

    timestamp_month = datetime.fromtimestamp(res["Epoch Month"], tz=timezone.utc)
    assert timestamp_month.strftime(UTC_TIME_FORMAT) == precision_month
    assert (
        timestamp_month.day == 1
    ), "day at beginning of the month is not the first of the month"

    timestamp_week = datetime.fromtimestamp(res["Epoch Week"], tz=timezone.utc)
    assert timestamp_week.strftime(UTC_TIME_FORMAT) == precision_week
    assert timestamp_week.weekday() == 0, "weekday is not a Monday"

    timestamp_day = datetime.fromtimestamp(res["Epoch Day"], tz=timezone.utc)
    assert timestamp_day.strftime(UTC_TIME_FORMAT) == precision_day

    timestamp_hours = datetime.fromtimestamp(res["Epoch Hour"], tz=timezone.utc)
    assert timestamp_hours.strftime(UTC_TIME_FORMAT) == precision_hour


def test_get_start_of_week():
    """Ensure get start of week function works as expected."""
    date = datetime.strptime("2024-06-25T12:20:00Z", UTC_TIME_FORMAT).replace(
        tzinfo=timezone.utc
    )
    start_of_week = get_start_of_week_timestamp(date)
    assert start_of_week == 1719187200
    assert (
        datetime.fromtimestamp(start_of_week, timezone.utc).strftime(UTC_TIME_FORMAT)
        == "2024-06-24T00:00:00Z"
    )

    date = datetime.strptime("1970-01-08T01:00:00Z", UTC_TIME_FORMAT).replace(
        tzinfo=timezone.utc
    )
    start_of_week = get_start_of_week_timestamp(date)
    assert start_of_week == 345600
    assert (
        datetime.fromtimestamp(start_of_week, timezone.utc).strftime(UTC_TIME_FORMAT)
        == "1970-01-05T00:00:00Z"
    )
