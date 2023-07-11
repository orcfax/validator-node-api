"""Datetime epoch handlers."""

from datetime import datetime, timedelta, timezone

try:
    from src.validator_node_api.config import UTC_TIME_FORMAT
except ModuleNotFoundError:
    try:
        from validator_node_api.config import UTC_TIME_FORMAT
    except ModuleNotFoundError:
        from config import UTC_TIME_FORMAT


def get_start_of_week_timestamp(date: datetime):
    """Return a start of week timestamp in seconds from a given datetime
    object.

    NB. assumption is that a week begins on a Monday.
    """
    start_of_week = date - timedelta(days=date.weekday())
    start_of_week = start_of_week.replace(hour=0, minute=0, second=0, microsecond=0)
    return int(start_of_week.timestamp())


def get_granular_timestamp(
    year: int = 1970, month: int = 1, day: int = 1, hour: int = 0
):
    """Return a UTC timestamp with differing granularity.

    Default return is '0'.
    """
    return int(datetime(year, month, day, hour, tzinfo=timezone.utc).timestamp())


def generate_epoch_timestamps(date_string: str) -> dict:
    """Generate a structure describing current Linux epoch values, e.g.
    for a given time (UTC is expected), generate:

    ```json
        {
            "Epoch Year": epoch_year,
            "Epoch Month": epoch_month,
            "Epoch Week": epoch_week,
            "Epoch Day": epoch_day,
            "Epoch Hour": epoch_hour
        }
    ```

    ArweaveTeam recommends seconds for the timestamp:

        * https://github.com/ArweaveTeam/arweave-standards/blob/65c781b285c14837f7bd391c6880030c0e367abc/best-practices/BP-105.md

    """
    date = datetime.strptime(date_string, UTC_TIME_FORMAT).replace(tzinfo=timezone.utc)
    unix_timestamp = int(date.replace(tzinfo=timezone.utc).timestamp())

    epoch_year = get_granular_timestamp(date.year)
    epoch_month = get_granular_timestamp(date.year, date.month)
    epoch_week = get_start_of_week_timestamp(date)
    epoch_day = get_granular_timestamp(date.year, date.month, date.day)
    epoch_hour = get_granular_timestamp(date.year, date.month, date.day, date.hour)
    return {
        "Unix-Time": unix_timestamp,
        "Epoch Year": epoch_year,
        "Epoch Month": epoch_month,
        "Epoch Week": epoch_week,
        "Epoch Day": epoch_day,
        "Epoch Hour": epoch_hour,
    }
