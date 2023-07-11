"""Test database functions across the codebase."""

import base64
import datetime
import sqlite3
from datetime import timezone
from typing import Final

import apsw as sqlite  # pylint: disable=E0401  # cannot import apsw.
import pytest
import time_machine

from src.validator_node_api import database_initialization as db_functions
from src.validator_node_api import helpers, price_helpers, validation_algorithm

# Published value and one more recent value.
INSERTS_ONE: Final[str] = [
    (False, "ADA-USD", 1.0),
    (False, "ADA-USD", 2.0),
    (True, "ADA-USD", 3.0),
    (False, "ADA-USD", 4.0),
]

# Published value and three more recent values.
INSERTS_TWO: Final[str] = [
    (True, "ADA-USD", 1.0),
    (False, "BTC-USD", 2.0),
    (False, "ADA-USD", 3.0),
    (False, "ADA-USD", 4.0),
]

# Latest value already published.
INSERTS_THREE: Final[str] = [
    (False, "ADA-USD", 1.0),
    (False, "ADA-USD", 2.0),
    (False, "ADA-USD", 3.0),
    (True, "ADA-USD", 4.0),
]

# No results matching ADA-USD.
INSERTS_FOUR: Final[str] = [
    (False, "ETH-USD", 1.0),
    (False, "BTC-USD", 2.0),
    (False, "ETH-USD", 3.0),
    (False, "BTC-USD", 4.0),
]

# ALGORAND-USD.
INSERTS_FIVE: Final[str] = [
    (False, "ALGO-USD", 1.0),
    (True, "ALGO-USD", 2.0),
    (False, "ALGO-USD", 3.0),
    (False, "ALGO-USD", 4.0),
    (False, "ALGO-USD", 5.0),
]

# Reverse the size of the floats to ensure that no other sort is
# happening when selecting from the database.
INSERTS_SIX: Final[str] = [
    (False, "ALGO-USD", 5.0),
    (True, "ALGO-USD", 4.0),
    (False, "ALGO-USD", 3.0),
    (False, "ALGO-USD", 2.0),
    (False, "ALGO-USD", 1.0),
]

# Last published is not ALGO and shouldn't affect an ALGO-USD selection.
INSERTS_SEVEN: Final[str] = [
    (False, "ALGO-USD", 5.0),
    (True, "ALGO-USD", 4.0),
    (False, "ALGO-USD", 3.0),
    (False, "ALGO-USD", 2.0),
    (True, "ADA-USD", 1.0),
]

# No published value and only unpublished values. There is no anchor
# value and so no result should be returned. NB. this is a theoretical
# scenario likely only to occur immediately after feed genesis.
INSERTS_EIGHT: Final[str] = [
    (False, "AR-USD", 5.0),
    (False, "AR-USD", 4.0),
    (False, "AR-USD", 3.0),
    (False, "AR-USD", 2.0),
    (False, "AR-USD", 1.0),
]

price_monitor_tests = [
    ("ADA-USD", INSERTS_ONE, {"ADA-USD": [3.0, 4.0]}),
    ("ADA-USD", INSERTS_TWO, {"ADA-USD": [1.0, 4.0]}),
    ("ADA-USD", INSERTS_THREE, {"ADA-USD": []}),
    ("ADA-USD", INSERTS_FOUR, {"ADA-USD": []}),
    ("ALGO-USD", INSERTS_FIVE, {"ALGO-USD": [2.0, 5.0]}),
    ("ALGO-USD", INSERTS_SIX, {"ALGO-USD": [4.0, 1.0]}),
    ("ALGO-USD", INSERTS_SEVEN, {"ALGO-USD": [4.0, 2.0]}),
    ("AR-USD", INSERTS_EIGHT, {"AR-USD": []}),
]


@pytest.mark.parametrize("feed_id,values,expected_result", price_monitor_tests)
def test_nothing(feed_id, values, expected_result):
    """Test the database return for the price monitoring feed to ensure
    that the values are returned correctly.
    """
    connection = sqlite.Connection(":memory:")
    db_functions._enable_best_practice(connection)
    connection.execute(db_functions.CREATE_PRICE_MONITORING_TABLE)
    # pylint: disable=W0212
    for value in values:
        if value[0] is False:
            db_functions._store_unpublished_value(connection, value[1], value[2])
            continue
        db_functions._store_published_value(connection, value[1], value[2])
    res = price_helpers.retrieve_published_unpublished_price_pair(connection, feed_id)
    connection.close()
    assert res == expected_result


def test_apsw_equivalence():
    """Ensure that apsw equivalence is asserted before switching the
    validator code's default from the standard sqlite3 library.

    The data we're insertig from the collector nodes is also highly
    irregular. This test acts as a control and helps us to monitor any
    interface changes that might affect us.
    """
    connection = sqlite.Connection(":memory:")
    db_functions._enable_best_practice(connection)
    data = {"data": "data 'data'"}  # test data requires sqlite bindings to be escaped.
    # apsw: sqlite.
    connection.execute("create table bad_data(value)")
    connection.execute("insert into bad_data(value) values(?)", (str(data),))
    rows = connection.execute("select * from bad_data;")
    rows = list(rows)
    assert len(rows) == 1
    apsw_value = None
    for row in rows:
        apsw_value = row[0]
    connection.close()
    # default: sqlite3
    db_conn = sqlite3.connect(":memory:")
    db_cur = db_conn.cursor()
    db_cur.execute("create table bad_data(value)")
    db_cur.execute(
        "INSERT INTO bad_data(value) VALUES(?)",  # noqa: E501
        (str(data),),
    )
    db_conn.commit()
    select = db_cur.execute("select * from bad_data;")
    res = select.fetchall()
    assert len(res) == 1
    db_conn.close()
    assert apsw_value == res[0][0]


# An example response from a collector node demonstrating a SQL write
# error.
RAW_DATA = "eyJtZXNzYWdlIjp7InRpbWVzdGFtcCI6IjIwMjMtMDgtMzBUMTc6MjQ6MDZaIiwicmF3IjpbeyJyZXNwb25zZSI6eyJEYXRlIjoiV2VkLCAzMCBBdWcgMjAyMyAxNzoyNDowNiBHTVQiLCJDb250ZW50LVR5cGUiOiJhcHBsaWNhdGlvbi9qc29uIiwiVHJhbnNmZXItRW5jb2RpbmciOiJjaHVua2VkIiwiQ29ubmVjdGlvbiI6ImtlZXAtYWxpdmUiLCJjYWNoZS1jb250cm9sIjoicHVibGljLCBtYXgtYWdlPTEiLCJ4LXRyYWNlLWlkIjoiMGE1MDEwMjQwMThhNDc3OTQ3YmMwMDE4Mzc4NzcyMTgiLCJjb250ZW50LWVuY29kaW5nIjoiZ3ppcCIsInN0cmljdC10cmFuc3BvcnQtc2VjdXJpdHkiOiJtYXgtYWdlPTMxNTM2MDAwOyBpbmNsdWRlU3ViRG9tYWluczsgcHJlbG9hZCIsIngtcHJveHkiOiJnYXRld2F5IiwiUmVmZXJyZXItUG9saWN5Ijoic3RyaWN0LW9yaWdpbi13aGVuLWNyb3NzLW9yaWdpbiIsIkxhc3QtTW9kaWZpZWQiOiJXZWQsIDMwIEF1ZyAyMDIzIDE3OjI0OjA1IEdNVCIsIkNGLUNhY2hlLVN0YXR1cyI6IkhJVCIsIkFnZSI6IjEiLCJTZXQtQ29va2llIjoiX19jZl9ibT12d3hOZFRtR3pydzg1c2x2a2FMaTlNZlBlcnJEOXlVcURXd0pVWHZmS2xzLTE2OTM0MTYyNDYtMC1BWDBZOHQySlkwZUZOdnh5S1R2ZWZXWGN3eXcvYmZDL3pxQi9yNXhqeXhpN1NuVnMySUppSDAvU1pPaU96bUpwOEx1Z0s3ckQ3RlFzbmZ4OGk0dFNHU3M9OyBwYXRoPS87IGV4cGlyZXM9V2VkLCAzMC1BdWctMjMgMTc6NTQ6MDYgR01UOyBkb21haW49LmtyYWtlbi5jb207IEh0dHBPbmx5OyBTZWN1cmU7IFNhbWVTaXRlPU5vbmUsIF9fY2ZydWlkPWY2MmU5ODgzY2FhZTU3NDRiOGQwMDcyMzIyYTEyMGU0NTExOWU1ODQtMTY5MzQxNjI0NjsgcGF0aD0vOyBkb21haW49LmtyYWtlbi5jb207IEh0dHBPbmx5OyBTZWN1cmU7IFNhbWVTaXRlPU5vbmUiLCJWYXJ5IjoiQWNjZXB0LUVuY29kaW5nIiwiWC1Db250ZW50LVR5cGUtT3B0aW9ucyI6Im5vc25pZmYiLCJTZXJ2ZXIiOiJjbG91ZGZsYXJlIiwiQ0YtUkFZIjoiN2ZlZWI5YjIyODUwNDE4OS1MSFIiLCJlcnJvciI6W10sInJlc3VsdCI6eyJBREFVU0QiOnsiYSI6WyIwLjI2NDE5MSIsIjI3NDUiLCIyNzQ1LjAwMCJdLCJiIjpbIjAuMjY0MDg0IiwiMTMwOSIsIjEzMDkuMDAwIl0sImMiOlsiMC4yNjQyMDAiLCIxNjY2LjQ4NDc0Nzg3Il0sInYiOlsiNTM5NzY2MC40NDYzMTc3MiIsIjYzMjY1NjQuMDI3MDQ2NTMiXSwicCI6WyIwLjI2NDM3OCIsIjAuMjY1OTY2Il0sInQiOlsxNzc3LDI0NDhdLCJsIjpbIjAuMjYwODE2IiwiMC4yNjA4MTYiXSwiaCI6WyIwLjI3Mjg1OCIsIjAuMjc4NjY2Il0sIm8iOiIwLjI3MjY2MyJ9fX0sInJlcXVlc3RfdXJsIjoiaHR0cHM6Ly9hcGkua3Jha2VuLmNvbS8wL3B1YmxpYy9UaWNrZXI/cGFpcj1BREFVU0QiLCJyZXF1ZXN0X3RpbWVzdGFtcCI6IjIwMjMtMDgtMzBUMTc6MjQ6MDZaIiwiY29sbGVjdG9yIjoia3Jha2VuLWNvbGxlY3Rvci0xLjAuMCIsImVycm9yIjpudWxsfSx7InJlc3BvbnNlIjp7IkRhdGUiOiJXZWQsIDMwIEF1ZyAyMDIzIDE3OjI0OjA2IEdNVCIsIkNvbnRlbnQtVHlwZSI6ImFwcGxpY2F0aW9uL2pzb247IGNoYXJzZXQ9dXRmLTgiLCJUcmFuc2Zlci1FbmNvZGluZyI6ImNodW5rZWQiLCJDb25uZWN0aW9uIjoia2VlcC1hbGl2ZSIsIkNhY2hlLUNvbnRyb2wiOiJtYXgtYWdlPTMwLCBwdWJsaWMsIHMtbWF4YWdlPTMwIiwiQ29udGVudC1EaXNwb3NpdGlvbiI6ImF0dGFjaG1lbnQ7IGZpbGVuYW1lPXJlc3BvbnNlLmpzb24iLCJDb250ZW50LUVuY29kaW5nIjoiZ3ppcCIsIkNvbnRlbnQtU2VjdXJpdHktUG9saWN5IjoiZGVmYXVsdC1zcmMgJ3NlbGYnIGh0dHBzOi8vd3d3LmNvaW5iYXNlLmNvbTsgY2hpbGQtc3JjICdzZWxmJyBodHRwczovL3d3dy5jb2luYmFzZS5jb20gaHR0cHM6Ly9mYXN0Lndpc3RpYS5uZXQgaHR0cHM6Ly8qLm9ubGluZS1tZXRyaXgubmV0IGh0dHBzOi8vKi53cHN0bi5jb20gaHR0cHM6Ly9uZXR2ZXJpZnkuY29tIGh0dHBzOi8vcGxhdGZvcm0udHdpdHRlci5jb20gaHR0cHM6Ly93d3cuZ29vZ2xlLmNvbS9yZWNhcHRjaGEvIGh0dHBzOi8vcmVjYXB0Y2hhLm5ldC9yZWNhcHRjaGEvIGh0dHBzOi8vY2RuLnBsYWlkLmNvbS9saW5rLyBodHRwczovLyouZG91YmxlY2xpY2submV0LyBibG9iOjsgY29ubmVjdC1zcmMgJ3NlbGYnIGh0dHBzOi8vd3d3LmNvaW5iYXNlLmNvbSBodHRwczovL2FwaS5jb2luYmFzZS5jb20gaHR0cHM6Ly8qLm9ubGluZS1tZXRyaXgubmV0IGh0dHBzOi8vYXBpLmNsb3VkaW5hcnkuY29tIGh0dHBzOi8vb3R0OS53cHN0bi5jb20vbGl2ZSBodHRwczovL2FwaS5hbXBsaXR1ZGUuY29tLyBodHRwczovL2FwaTIuYW1wbGl0dWRlLmNvbS8gaHR0cHM6Ly9kMzkwN20yY3FsYWRibi5jbG91ZGZyb250Lm5ldC8gaHR0cHM6Ly9leGNlcHRpb25zLmNvaW5iYXNlLmNvbSBodHRwczovL2Fzc2V0cy5jb2luYmFzZS5jb20vIGh0dHBzOi8vc2Vzc2lvbnMuY29pbmJhc2UuY29tLyBodHRwczovL2R5bmFtaWMtYXNzZXRzLmNvaW5iYXNlLmNvbS8gaHR0cHM6Ly9ldmVudHMtc2VydmljZS5jb2luYmFzZS5jb20vYW1wIHN0YXRpYy5jb2luYmFzZS5jb20gd3NzOi8vd3MuY29pbmJhc2UuY29tIHdzczovL3dzLmNvaW5iYXNlLmNvbTo0NDMgaHR0cHM6Ly93d3cuY29pbmJhc2UuY29tL2FwaTsgZm9udC1zcmMgJ3NlbGYnIGh0dHBzOi8vd3d3LmNvaW5iYXNlLmNvbSBodHRwczovL2Fzc2V0cy5jb2luYmFzZS5jb20vIGh0dHBzOi8vY2FyZC5jb2luYmFzZS5jb20vIHN0YXRpYy5jb2luYmFzZS5jb207IGltZy1zcmMgJ3NlbGYnIGRhdGE6IGh0dHBzOi8vd3d3LmNvaW5iYXNlLmNvbSBodHRwczovL2ltYWdlcy5jb2luYmFzZS5jb20gaHR0cHM6Ly9kMzkwN20yY3FsYWRibi5jbG91ZGZyb250Lm5ldC8gaHR0cHM6Ly9zdGF0aWMtYXNzZXRzLmNvaW5iYXNlLmNvbS8gaHR0cHM6Ly9keW5hbWljLWFzc2V0cy5jb2luYmFzZS5jb20vIGh0dHBzOi8vZXhjZXB0aW9ucy5jb2luYmFzZS5jb20gaHR0cHM6Ly9jb2luYmFzZS11cGxvYWRzLnMzLmFtYXpvbmF3cy5jb20gaHR0cHM6Ly9zMy5hbWF6b25hd3MuY29tL2FwcC1wdWJsaWMvIGh0dHBzOi8vbWFwcy5nc3RhdGljLmNvbSBodHRwczovL3NzbC5nb29nbGUtYW5hbHl0aWNzLmNvbSBodHRwczovL3d3dy5nb29nbGUuY29tIGh0dHBzOi8vbWFwcy5nb29nbGVhcGlzLmNvbSBodHRwczovL2NzaS5nc3RhdGljLmNvbSBodHRwczovL3d3dy5nb29nbGUtYW5hbHl0aWNzLmNvbSBodHRwczovL3Jlcy5jbG91ZGluYXJ5LmNvbSBodHRwczovL3NlY3VyZS5ncmF2YXRhci5jb20gaHR0cHM6Ly9pMi53cC5jb20gaHR0cHM6Ly8qLm9ubGluZS1tZXRyaXgubmV0IGh0dHBzOi8vYXNzZXRzLmNvaW5iYXNlLmNvbS8gaHR0cHM6Ly9oZXhhZ29uLWFuYWx5dGljcy5jb20gaHR0cHM6Ly9jYi1icmFuZC5zMy5hbWF6b25hd3MuY29tIGh0dHBzOi8vZ29vZ2xlYWRzLmcuZG91YmxlY2xpY2submV0IGh0dHBzOi8vc3RhdHMuZy5kb3VibGVjbGljay5uZXQvci9jb2xsZWN0IGh0dHBzOi8vY2FyZC5jb2luYmFzZS5jb20vIGJsb2I6IHN0YXRpYy5jb2luYmFzZS5jb20gaHR0cHM6Ly93d3cuZmFjZWJvb2suY29tL3RyOyBtZWRpYS1zcmMgJ3NlbGYnIGh0dHBzOi8vd3d3LmNvaW5iYXNlLmNvbSBibG9iOjsgb2JqZWN0LXNyYyAnc2VsZicgZGF0YTogYmxvYjogaHR0cHM6Ly93d3cuY29pbmJhc2UuY29tIGh0dHBzOi8vY2RuLnNpZnRzY2llbmNlLmNvbSBodHRwczovLyoub25saW5lLW1ldHJpeC5uZXQgaHR0cHM6Ly93d3cuZ3N0YXRpYy5jb20gaHR0cHM6Ly93d3cuZ29vZ2xlLmNvbS9yZWNhcHRjaGEvYXBpLyBodHRwczovL3JlY2FwdGNoYS5uZXQvcmVjYXB0Y2hhLzsgc2NyaXB0LXNyYyAnc2VsZicgJ3Vuc2FmZS1pbmxpbmUnICd1bnNhZmUtZXZhbCcgaHR0cHM6Ly93d3cuY29pbmJhc2UuY29tIGh0dHBzOi8vZmFzdC53aXN0aWEuY29tL2Fzc2V0cy9leHRlcm5hbC9FLXYxLmpzIGh0dHBzOi8vY2RuLnNpZnRzY2llbmNlLmNvbSBodHRwczovLyouZ29vZ2xlLWFuYWx5dGljcy5jb20gaHR0cHM6Ly93d3cuZ29vZ2xlLmNvbSBodHRwczovL3d3dy5nc3RhdGljLmNvbSBodHRwczovLyoub25saW5lLW1ldHJpeC5uZXQgaHR0cHM6Ly9jb2RlLmpxdWVyeS5jb20gaHR0cHM6Ly9jaGFydC5nb29nbGVhcGlzLmNvbSBodHRwczovL21hcHMuZ29vZ2xlYXBpcy5jb20gaHR0cHM6Ly9tYXBzLmdzdGF0aWMuY29tIGh0dHBzOi8vbmV0dmVyaWZ5LmNvbSBodHRwczovL2FqYXguY2xvdWRmbGFyZS5jb20gaHR0cHM6Ly9jZG4ucGxhaWQuY29tL2xpbmsvdjIvc3RhYmxlLyBodHRwczovL3d3dy5nb29nbGV0YWdtYW5hZ2VyLmNvbS9ndGFnL2pzIGh0dHBzOi8vd3d3Lmdvb2dsZXRhZ21hbmFnZXIuY29tL2d0bS5qcyBodHRwczovL3d3dy5nb29nbGVhZHNlcnZpY2VzLmNvbSBodHRwczovL2dvb2dsZWFkcy5nLmRvdWJsZWNsaWNrLm5ldCBodHRwczovL3JlY2FwdGNoYS5uZXQgaHR0cHM6Ly9hc3NldHMuY29pbmJhc2UuY29tLyBodHRwczovL2NhcmQuY29pbmJhc2UuY29tLyBzdGF0aWMuY29pbmJhc2UuY29tOyBzdHlsZS1zcmMgJ3NlbGYnICd1bnNhZmUtaW5saW5lJyBodHRwczovL3d3dy5jb2luYmFzZS5jb20gaHR0cHM6Ly9hc3NldHMuY29pbmJhc2UuY29tLyBodHRwczovL2NhcmQuY29pbmJhc2UuY29tLyBzdGF0aWMuY29pbmJhc2UuY29tOyByZXBvcnQtdXJpIC9jc3AtcmVwb3J0IiwiRXRhZyI6IlcvXCJiMzVjZmY0NjM1NDIyNDllNjgxNTkxMzg2YTMzN2RlY1wiIiwiRXhwZWN0LUN0IjoiZW5mb3JjZSwgbWF4LWFnZT04NjQwMCwgcmVwb3J0LXVyaT1cImh0dHBzOi8vY29pbmJhc2UucmVwb3J0LXVyaS5pby9yL2RlZmF1bHQvY3QvcmVwb3J0T25seVwiIiwiUmVmZXJyZXItUG9saWN5Ijoic3RyaWN0LW9yaWdpbi13aGVuLWNyb3NzLW9yaWdpbiIsIlN0cmljdC1UcmFuc3BvcnQtU2VjdXJpdHkiOiJtYXgtYWdlPTMxNTM2MDAwOyBpbmNsdWRlU3ViRG9tYWluczsgcHJlbG9hZCIsIlRyYWNlLUlkIjoiMzMxMDA5NjI3Mzg5NjMzODUxMSIsIlZhcnkiOiJPcmlnaW4sQWNjZXB0LUVuY29kaW5nIiwiWC1Db250ZW50LVR5cGUtT3B0aW9ucyI6Im5vc25pZmYiLCJYLURvd25sb2FkLU9wdGlvbnMiOiJub29wZW4iLCJYLUZyYW1lLU9wdGlvbnMiOiJERU5ZIiwiWC1QZXJtaXR0ZWQtQ3Jvc3MtRG9tYWluLVBvbGljaWVzIjoibm9uZSIsIlgtUG93ZXJlZC1CeSI6IlByb29mLW9mLVdvcmsiLCJYLVJlcXVlc3QtSWQiOiI4YzY4YTA4OS1mY2NlLTQzZmYtOTJjNi0xZTY0NWI4M2ZlZTEiLCJYLVhzcy1Qcm90ZWN0aW9uIjoiMTsgbW9kZT1ibG9jayIsIkNGLUNhY2hlLVN0YXR1cyI6IkhJVCIsIlNldC1Db29raWUiOiJfX2NmX2JtPVFUZVRkZ1FacFhzSFJ5WTNMM1hSRVZ5UmkyYlFBOHZkQ2FhVXhVVHloeEktMTY5MzQxNjI0Ni0wLUFjZER3WGE1YXozak9zMWpUQ1RHM1FFU2lncFAwcUtzWWp2QjBtU0d3cEJ3bFM3TGxSemY4RlBmajJZTk83UDVENmxVUmt0WUYzWVFpTTRjTFhtSUVNYz07IHBhdGg9LzsgZXhwaXJlcz1XZWQsIDMwLUF1Zy0yMyAxNzo1NDowNiBHTVQ7IGRvbWFpbj0uY29pbmJhc2UuY29tOyBIdHRwT25seTsgU2VjdXJlOyBTYW1lU2l0ZT1Ob25lIiwiU2VydmVyIjoiY2xvdWRmbGFyZSIsIkNGLVJBWSI6IjdmZWViOWIzNWRmNDM1ZGEtTEhSIiwiZGF0YSI6eyJiYXNlIjoiQURBIiwiY3VycmVuY3kiOiJVU0QiLCJhbW91bnQiOiIwLjI2NDE1In19LCJyZXF1ZXN0X3VybCI6Imh0dHBzOi8vYXBpLmNvaW5iYXNlLmNvbS92Mi9wcmljZXMvQURBLVVTRC9zcG90IiwicmVxdWVzdF90aW1lc3RhbXAiOiIyMDIzLTA4LTMwVDE3OjI0OjA2WiIsImNvbGxlY3RvciI6ImNvaW5iYXNlLWNvbGxlY3Rvci0xLjAuMCIsImVycm9yIjpudWxsfSx7InJlc3BvbnNlIjp7IkRhdGUiOiJXZWQsIDMwIEF1ZyAyMDIzIDE3OjI0OjA2IEdNVCIsIkNvbnRlbnQtVHlwZSI6ImFwcGxpY2F0aW9uL2pzb24iLCJUcmFuc2Zlci1FbmNvZGluZyI6ImNodW5rZWQiLCJDb25uZWN0aW9uIjoia2VlcC1hbGl2ZSIsIlNldC1Db29raWUiOiJBV1NBTEI9OXRoM0lXd0JPcVA2SWxpb2dJNEVkV0VCN1J1ZnptZUhFRFVFZFNZUVNOZ1NERXJYaGpDMkUyTWhNS0NTUUtMME1mYVZlNVJUNmZtUGQvdVI0SU5xWmJFK2JrT2E2Y0xMN1R4NkZ1TTQ5dzh6dlhRK3hmWEZmb1J6NFhadDsgRXhwaXJlcz1XZWQsIDA2IFNlcCAyMDIzIDE3OjI0OjA2IEdNVDsgUGF0aD0vLCBBV1NBTEJDT1JTPTl0aDNJV3dCT3FQNklsaW9nSTRFZFdFQjdSdWZ6bWVIRURVRWRTWVFTTmdTREVyWGhqQzJFMk1oTUtDU1FLTDBNZmFWZTVSVDZmbVBkL3VSNElOcVpiRStia09hNmNMTDdUeDZGdU00OXc4enZYUSt4ZlhGZm9SejRYWnQ7IEV4cGlyZXM9V2VkLCAwNiBTZXAgMjAyMyAxNzoyNDowNiBHTVQ7IFBhdGg9LzsgU2FtZVNpdGU9Tm9uZTsgU2VjdXJlLCBfX2NmX2JtPXFDVk83eUVlZVRkZFZUZEJDaGhvOHZOR3Nka00zVzdobnBxRXN6X2tDRjAtMTY5MzQxNjI0Ni0wLUFRNGNtY1RJcTVCcGFaRUducnp2ZGl6ejF5RVp4ZjJGbW9SSGZlSDNNOVBpenpub3A2WFdqRWtlOFk4cGhFeVdjRTN4cjA1OEZRaEdqOVhWYS9CZStzaz07IHBhdGg9LzsgZXhwaXJlcz1XZWQsIDMwLUF1Zy0yMyAxNzo1NDowNiBHTVQ7IGRvbWFpbj0ua3Vjb2luLmNvbTsgSHR0cE9ubHk7IFNlY3VyZTsgU2FtZVNpdGU9Tm9uZSwgX19jZnJ1aWQ9OTQ3MzViNjE3NTk1OWQyOTUxN2Q0MDU5OWFiN2UyNWFkZmQwNDYwOS0xNjkzNDE2MjQ2OyBwYXRoPS87IGRvbWFpbj0ua3Vjb2luLmNvbTsgSHR0cE9ubHk7IFNlY3VyZTsgU2FtZVNpdGU9Tm9uZSIsIkNhY2hlLUNvbnRyb2wiOiJwdWJsaWMsbWF4LWFnZT0xLHN0YWxlLWlmLWVycm9yPTIwIiwiV2ViLVRhZyI6ImNhY2hlIiwiWC1DYWNoZS1TdGF0dXMiOiJFWFBJUkVEIiwiQ0YtQ2FjaGUtU3RhdHVzIjoiRFlOQU1JQyIsIlNlcnZlciI6ImNsb3VkZmxhcmUiLCJDRi1SQVkiOiI3ZmVlYjliNTliNWQyNTA4LUxIUiIsIkNvbnRlbnQtRW5jb2RpbmciOiJnemlwIiwiY29kZSI6IjIwMDAwMCIsImRhdGEiOnsiQURBIjoiMC4yNjQxMTYxNjYyMDAwMDAwIn19LCJyZXF1ZXN0X3VybCI6Imh0dHBzOi8vYXBpLmt1Y29pbi5jb20vYXBpL3YxL3ByaWNlcz9iYXNlPVVTRCZjdXJyZW5jaWVzPUFEQSIsInJlcXVlc3RfdGltZXN0YW1wIjoiMjAyMy0wOC0zMFQxNzoyNDowNloiLCJjb2xsZWN0b3IiOiJrdWNvaW4tY29sbGVjdG9yLTEuMC4wIiwiZXJyb3IiOm51bGx9XSwiZGF0YV9wb2ludHMiOlswLjI2NDIsMC4yNjQxNSwwLjI2NDExNjE2NjJdLCJjYWxjdWxhdGVkX3ZhbHVlIjoiMC4yNjQxNSIsImZlZWQiOiJBREEtVVNEIiwiaWRlbnRpdHkiOnsibm9kZV9pZCI6ImMwMzE1YzBiLTVmMDctNDdjNy1iZGZiLTNmZjA4MTc2Yzc0YyIsImxvY2F0aW9uIjp7ImlwIjoiMTY3LjcxLjEzNy43IiwiY2l0eSI6IkxvbmRvbiIsInJlZ2lvbiI6IkVuZ2xhbmQiLCJjb3VudHJ5IjoiR0IiLCJsb2MiOiI1MS41MDg1LC0wLjEyNTciLCJvcmciOiJBUzE0MDYxIERpZ2l0YWxPY2VhbiwgTExDIiwicG9zdGFsIjoiRUMxQSIsInRpbWV6b25lIjoiRXVyb3BlL0xvbmRvbiIsInJlYWRtZSI6Imh0dHBzOi8vaXBpbmZvLmlvL21pc3NpbmdhdXRoIn19LCJjb250ZW50X3NpZ25hdHVyZSI6IjVhZWY3NTRmYjIyOGE4ODEzZjI4YWM2YjNlZWQ2YWU5MmRmMDJjOWU1YzE3MDZiMDhiNjg1YTQ1MWEyMWY0NDYiLCJlcnJvcnMiOltdfX0="

COINBASE_SECURITY_POLICY: Final[str] = (
    "default-src 'self' https://www.coinbase.com; child-src 'self' https://www.coinbase.com https://fast.wistia.net https://*.online-metrix.net https://*.wpstn.com https://netverify.com https://platform.twitter.com https://www.google.com/recaptcha/ https://recaptcha.net/recaptcha/ https://cdn.plaid.com/link/ https://*.doubleclick.net/ blob:; connect-src 'self' https://www.coinbase.com https://api.coinbase.com https://*.online-metrix.net https://api.cloudinary.com https://ott9.wpstn.com/live https://api.amplitude.com/ https://api2.amplitude.com/ https://d3907m2cqladbn.cloudfront.net/ https://exceptions.coinbase.com https://assets.coinbase.com/ https://sessions.coinbase.com/ https://dynamic-assets.coinbase.com/ https://events-service.coinbase.com/amp static.coinbase.com wss://ws.coinbase.com wss://ws.coinbase.com:443 https://www.coinbase.com/api; font-src 'self' https://www.coinbase.com https://assets.coinbase.com/ https://card.coinbase.com/ static.coinbase.com; img-src 'self' data: https://www.coinbase.com https://images.coinbase.com https://d3907m2cqladbn.cloudfront.net/ https://static-assets.coinbase.com/ https://dynamic-assets.coinbase.com/ https://exceptions.coinbase.com https://coinbase-uploads.s3.amazonaws.com https://s3.amazonaws.com/app-public/ https://maps.gstatic.com https://ssl.google-analytics.com https://www.google.com https://maps.googleapis.com https://csi.gstatic.com https://www.google-analytics.com https://res.cloudinary.com https://secure.gravatar.com https://i2.wp.com https://*.online-metrix.net https://assets.coinbase.com/ https://hexagon-analytics.com https://cb-brand.s3.amazonaws.com https://googleads.g.doubleclick.net https://stats.g.doubleclick.net/r/collect https://card.coinbase.com/ blob: static.coinbase.com https://www.facebook.com/tr; media-src 'self' https://www.coinbase.com blob:; object-src 'self' data: blob: https://www.coinbase.com https://cdn.siftscience.com https://*.online-metrix.net https://www.gstatic.com https://www.google.com/recaptcha/api/ https://recaptcha.net/recaptcha/; script-src 'self' 'unsafe-inline' 'unsafe-eval' https://www.coinbase.com https://fast.wistia.com/assets/external/E-v1.js https://cdn.siftscience.com https://*.google-analytics.com https://www.google.com https://www.gstatic.com https://*.online-metrix.net https://code.jquery.com https://chart.googleapis.com https://maps.googleapis.com https://maps.gstatic.com https://netverify.com https://ajax.cloudflare.com https://cdn.plaid.com/link/v2/stable/ https://www.googletagmanager.com/gtag/js https://www.googletagmanager.com/gtm.js https://www.googleadservices.com https://googleads.g.doubleclick.net https://recaptcha.net https://assets.coinbase.com/ https://card.coinbase.com/ static.coinbase.com; style-src 'self' 'unsafe-inline' https://www.coinbase.com https://assets.coinbase.com/ https://card.coinbase.com/ static.coinbase.com; report-uri /csp-report"
)


@time_machine.travel(datetime.datetime(2012, 1, 14, 12, 30, 00, tzinfo=timezone.utc))
def test_store_node_message():
    """Ensure the store node test function works as anticipated and we
    can retrieve data.
    """
    connection = sqlite.Connection(":memory:")
    db_functions._enable_best_practice(connection)
    connection.execute(db_functions.CREATE_DATA_POINTS_TABLE)
    # pylint: disable=W0212
    db_functions._store_node_message(
        connection=connection,
        node="node_id_value",
        address="addr1234",
        feed="feed_id_value",
        raw="raw_data_value",
    )
    rows = connection.execute("select * from data_points;")
    rows = list(rows)
    assert len(rows) == 1
    assert rows[0] == (
        1,
        "feed_id_value",
        "node_id_value",
        "addr1234",
        "raw_data_value",
        "2012-01-14T12:30:00Z",
        0,
    )

    node_id_value = "c0315c0b-5f07-47c7-bdfb-3ff08176c74c"
    feed_id_value = "ADA-USD"
    # pylint: disable=W0212
    db_functions._store_node_message(
        connection=connection,
        node=node_id_value,
        address="addr1234",
        feed=feed_id_value,
        raw=base64.b64decode(RAW_DATA).decode(),
    )
    tx_select = helpers._select_from_db("ADA-USD", 1)
    rows = connection.execute(tx_select)
    rows = list(rows)
    # Provide some integration testing.
    valid_list = validation_algorithm.parse_node_messages(rows)
    assert len(valid_list) == 1
    # Simulates how the data is accessed later in the application,
    # however unit tests are still required for that.
    node_data = valid_list[0]
    assert node_data.message.timestamp == "2023-08-30T17:24:06Z"
    assert len(node_data.message.raw) == 3
    # The test below for Content-Security-Policy is a way to make sure
    # that some of the more complex data output from the collector
    # nodes is written to the database correctly and that it is
    # possible to read it back okay.
    assert (
        node_data.message.raw[1]["response"]["Content-Security-Policy"]
        == COINBASE_SECURITY_POLICY
    )
    signature = helpers.recreate_content_signature(
        node_data.message.timestamp,
        node_data.message.data_points,
        node_data.node_id,
    )
    assert node_data.message.content_signature == signature
