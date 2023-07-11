"""Test variants of the outputs from the Orcfax Chronicle Collector."""

import contextvars
import datetime
import hashlib
import json
import pathlib
from datetime import timezone
from pathlib import Path
from typing import Final

import apsw as sqlite  # pylint: disable=E0401     # cannot import module
import httpx
import pytest
import time_machine
from httpx_ws import aconnect_ws
from httpx_ws.transport import ASGIWebSocketTransport

from src.validator_node_api import config, database_initialization, feeds
from src.validator_node_api.api import app

# pylint: disable=R0914

UTC_TIME_FORMAT: Final[str] = "%Y-%m-%dT%H:%M:%SZ"


GLOBAL_ERRORS_ONE = """{
        "message": {
            "timestamp": "",
            "raw": null,
            "data_points": null,
            "calculated_value": "",
            "feed": "",
            "identity": {
                "node_id": "744c17d4-e171-4dd9-9012-fd082c7128bc",
                "location": {
                    "ip": "37.4.251.132",
                    "city": "Leipzig",
                    "region": "Saxony",
                    "country": "DE",
                    "loc": "51.3396,12.3713",
                    "org": "AS31334 Vodafone Deutschland GmbH",
                    "postal": "04103",
                    "timezone": "Europe/Berlin",
                    "readme": "https://ipinfo.io/"
                },
                "initialization": "2024-01-30T08:41:53Z",
                "validator_web_socket": "ws://xx"
            },
            "content_signature": "83d8b0a4889b34315c306971937d4e7ff35fa993397c2173768ce6456169fe18",
            "errors": [
                {
                    "GLOBAL": "not enough values to calculate median, want 3, got 1"
                }
            ]
        },
        "node_id": "744c17d4-e171-4dd9-9012-fd082c7128bc",
        "validation_timestamp": "2024-01-30T09:18:36Z"
}
"""

ARBITRARY_VALIDATOR_TEST_SERVER: Final[str] = "ws://orcfax-validator"

VALIDATION_URI: Final[str] = "/ws/validate/ADA-USD/"
DATUM_URI: Final[str] = "/ws/datum/ee4eed14-ffc2-11ed-9f67-67fb68ae3988/"


@pytest.fixture(autouse=True)
def app_state(mocker, default_ctx):
    """Configure app state fixture across tests."""
    app.state.db_lock = mocker.patch(
        "threading.Lock", new_callable=mocker.PropertyMock()
    )
    app.state.feeds = [
        feeds.FeedObj(
            feed_type=feeds.FEED_TYPE_CEX,
            identifier="ADA-USD",
            name="ADA-USD",
            pair_1="ADA",
            pair_2="USD",
            selected_node=None,
            prefix="CER",
        )
    ]
    app.state.ctx = default_ctx


@time_machine.travel(datetime.datetime(2012, 1, 14, 12, 30, tzinfo=timezone.utc))
@pytest.mark.asyncio
async def test_global_errors_fail():
    """When invalid messages are received by the new collector we want
    to make sure that they do not make it through the websocket endpoint.
    """
    node = json.loads(GLOBAL_ERRORS_ONE)
    node_requests = [
        {"node": f"/ws/node/{node['node_id']}/", "data": node},
    ]
    for request in node_requests:
        async with httpx.AsyncClient(
            transport=ASGIWebSocketTransport(app)
        ) as collector_client:
            async with aconnect_ws(
                f"{ARBITRARY_VALIDATOR_TEST_SERVER}{request.get('node')}",
                collector_client,
            ) as websocket:
                await websocket.send_json(request.get("data"))
                resp = await websocket.receive()
                text = resp.data
                res = text.replace("\n", " ").replace("  ", " ")
                assert "Input should be a valid list" in res


TOO_FEW_DATA_POINTS = """
{
    "message": {
      "timestamp": "2024-01-30T09:19:35Z",
      "raw": [
        {
          "response": "ewogICJDYWNoZS1Db250cm9sIjogWwogICAgIm1heC1hZ2U9MSwgcHVibGljIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uIgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVHVlLCAzMCBKYW4gMjAyNCAwOToxOTozMyBHTVQiCiAgXSwKICAiRXRhZyI6IFsKICAgICJcIjM4NzY3MTU3MzFcIiIKICBdLAogICJFeHBpcmVzIjogWwogICAgIlR1ZSwgMzAgSmFuIDIwMjQgMDk6MTk6MzQgR01UIgogIF0sCiAgIkxhc3QtTW9kaWZpZWQiOiBbCiAgICAiVHVlLCAzMCBKYW4gMjAyNCAwOToxOTozMiBHTVQiCiAgXSwKICAiU2V0LUNvb2tpZSI6IFsKICAgICJ2aXNpZF9pbmNhcF85OTAyNT1xZ1ZzWUgxRVJ1cUNScHJzcTBlSCtDVy91R1VBQUFBQVFVSVBBQUFBQUFENk9BOFdET3NVemVESUhXTitDR1ptOyBleHBpcmVzPVR1ZSwgMjggSmFuIDIwMjUgMjI6NTc6MjAgR01UOyBIdHRwT25seTsgcGF0aD0vOyBEb21haW49LmJpdHN0YW1wLm5ldCIsCiAgICAiaW5jYXBfc2VzXzgwNzdfOTkwMjU9NGNxUEZTU3VaUitXZGNKbU4wWVhjQ1cvdUdVQUFBQUFjb1c4TXlaNTMyUDc1bFJ3QlFiUWlnPT07IHBhdGg9LzsgRG9tYWluPS5iaXRzdGFtcC5uZXQiCiAgXSwKICAiWC1DZG4iOiBbCiAgICAiSW1wZXJ2YSIKICBdLAogICJYLUlpbmZvIjogWwogICAgIjEyLTEzNDYxNzEzNi0xMzQ2MTA5NDQgMkNOTiBSVCgxNzA2NjA2MzczMTc5IDc1KSBxKDAgMCAwIC0xKSByKDAgMCkiCiAgXQp9",
          "request_url": "https://www.bitstamp.net/api/v2/ticker/adausd",
          "request_timestamp": "2024-01-30T09:19:34Z",
          "collector": "bitstamp.tick_generic_jq..",
          "error": ""
        },
        {
          "response": "ewogICJBY2NlcHQtUmFuZ2VzIjogWwogICAgImJ5dGVzIgogIF0sCiAgIkFjY2Vzcy1Db250cm9sLUFsbG93LUhlYWRlcnMiOiBbCiAgICAiQ29udGVudC1UeXBlLCBBY2NlcHQsIGNiLXNlc3Npb24sIGNiLWZwLCBjYi1mb3JtLWZhY3RvciIKICBdLAogICJBY2Nlc3MtQ29udHJvbC1BbGxvdy1NZXRob2RzIjogWwogICAgIkdFVCxQT1NULERFTEVURSxQVVQiCiAgXSwKICAiQWNjZXNzLUNvbnRyb2wtQWxsb3ctT3JpZ2luIjogWwogICAgIioiCiAgXSwKICAiQWNjZXNzLUNvbnRyb2wtRXhwb3NlLUhlYWRlcnMiOiBbCiAgICAiY2ItYmVmb3JlLCBjYi1hZnRlciwgY2ItZ2RwciIKICBdLAogICJBY2Nlc3MtQ29udHJvbC1NYXgtQWdlIjogWwogICAgIjcyMDAiCiAgXSwKICAiQ2FjaGUtQ29udHJvbCI6IFsKICAgICJwdWJsaWMsIG1heC1hZ2U9MSwgbXVzdC1yZXZhbGlkYXRlIgogIF0sCiAgIkNmLUNhY2hlLVN0YXR1cyI6IFsKICAgICJISVQiCiAgXSwKICAiQ2YtUmF5IjogWwogICAgIjg0ZDhhMjRkZWJkMzQ1MjgtVFhMIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uOyBjaGFyc2V0PXV0Zi04IgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVHVlLCAzMCBKYW4gMjAyNCAwOToxOTozNCBHTVQiCiAgXSwKICAiRXRhZyI6IFsKICAgICJXL1wiODktNXl3aDE1Y3dka29NNVd4dm9Rb1lLWW1jdW9rXCIiCiAgXSwKICAiU2VydmVyIjogWwogICAgImNsb3VkZmxhcmUiCiAgXSwKICAiU2V0LUNvb2tpZSI6IFsKICAgICJfX2NmX2JtPWZxcXhXOHZLOXBjOWVEazEzeGNKYkE0MkJpWlVJUUpmNmFINm5HVW1lcTgtMTcwNjYwNjM3NC0xLUFjd242eXRuOVFnRzVrdW5xbjRmdXNVUnhSY3dtcW9XbG9hSEZMY0hGZEF2V05FTllPeGFYc3JZL0t3eGJ1T2pzQndabWIwd25UeTNMdGJDZUExQTQ1cz07IHBhdGg9LzsgZXhwaXJlcz1UdWUsIDMwLUphbi0yNCAwOTo0OTozNCBHTVQ7IGRvbWFpbj0ucHJvLmNvaW5iYXNlLmNvbTsgSHR0cE9ubHk7IFNlY3VyZTsgU2FtZVNpdGU9Tm9uZSIKICBdLAogICJTdHJpY3QtVHJhbnNwb3J0LVNlY3VyaXR5IjogWwogICAgIm1heC1hZ2U9MTU1NTIwMDA7IGluY2x1ZGVTdWJEb21haW5zIgogIF0sCiAgIlZhcnkiOiBbCiAgICAiQWNjZXB0LUVuY29kaW5nIgogIF0sCiAgIlgtQ29udGVudC1UeXBlLU9wdGlvbnMiOiBbCiAgICAibm9zbmlmZiIKICBdLAogICJYLURucy1QcmVmZXRjaC1Db250cm9sIjogWwogICAgIm9mZiIKICBdLAogICJYLURvd25sb2FkLU9wdGlvbnMiOiBbCiAgICAibm9vcGVuIgogIF0sCiAgIlgtRnJhbWUtT3B0aW9ucyI6IFsKICAgICJTQU1FT1JJR0lOIgogIF0sCiAgIlgtWHNzLVByb3RlY3Rpb24iOiBbCiAgICAiMTsgbW9kZT1ibG9jayIKICBdCn0=",
          "request_url": "https://api.pro.coinbase.com/products/ADA-USD/ticker",
          "request_timestamp": "2024-01-30T09:19:24Z",
          "collector": "coinbase.tick_generic_jq..",
          "error": ""
        }
      ],
      "data_points": [
        "0.99975",
        "0.99969"
      ],
      "calculated_value": "0.99975",
      "feed": "ADA-USD",
      "identity": {
        "node_id": "744c17d4-e171-4dd9-9012-fd082c7128bc",
        "location": {
          "ip": "37.4.251.132",
          "city": "Leipzig",
          "region": "Saxony",
          "country": "DE",
          "loc": "51.3396,12.3713",
          "org": "AS31334 Vodafone Deutschland GmbH",
          "postal": "04103",
          "timezone": "Europe/Berlin",
          "readme": "https://ipinfo.io/"
        },
        "initialization": "2024-01-30T08:41:53Z",
        "validator_web_socket": "ws://xx"
      },
      "content_signature": "c1b1f5ecc8eec9dcec9134fb9e3eba2cb123de6775685bec2674e2749a8d6dec",
      "errors": [
        {
          "ADA-USD": "bitfinex_simple: price is nil and cannot be converted"
        },
        {
          "ADA-USD": "kucoin: price is nil and cannot be converted"
        },
        {
          "ADA-USD": "okx: price is nil and cannot be converted"
        },
        {
          "ADA-USD": "upbit: price is nil and cannot be converted"
        }
      ]
    },
    "node_id": "744c17d4-e171-4dd9-9012-fd082c7128bc",
    "validation_timestamp": "2024-01-30T09:19:35Z"
  }
"""


@pytest.mark.asyncio
async def test_multiple_errors_only_two_messages():
    """We may receive multiple errors from the collector and without
    enough data-points for triangulation. We do not want to write these
    to to the database if Pydantic can do some of the work for us.
    """
    node = json.loads(TOO_FEW_DATA_POINTS)
    node_requests = [
        {"node": f"/ws/node/{node['node_id']}/", "data": node},
    ]
    for request in node_requests:
        async with httpx.AsyncClient(
            transport=ASGIWebSocketTransport(app)
        ) as collector_client:
            async with aconnect_ws(
                f"{ARBITRARY_VALIDATOR_TEST_SERVER}{request.get('node')}",
                collector_client,
            ) as websocket:
                await websocket.send_json(request.get("data"))
                resp = await websocket.receive()
                text = resp.data
                res = text.replace("\n", " ").replace("  ", " ")
                expected_err = (
                    "List should have at least 3 items after validation, not 2"
                )
                assert expected_err in res


MULTIPLE_ERRORS_ONE = """
{
    "message": {
      "timestamp": "2024-01-30T09:19:35Z",
      "raw": [
        {
          "response": "ewogICJDYWNoZS1Db250cm9sIjogWwogICAgIm1heC1hZ2U9MSwgcHVibGljIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uIgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVHVlLCAzMCBKYW4gMjAyNCAwOToxOTozMyBHTVQiCiAgXSwKICAiRXRhZyI6IFsKICAgICJcIjM4NzY3MTU3MzFcIiIKICBdLAogICJFeHBpcmVzIjogWwogICAgIlR1ZSwgMzAgSmFuIDIwMjQgMDk6MTk6MzQgR01UIgogIF0sCiAgIkxhc3QtTW9kaWZpZWQiOiBbCiAgICAiVHVlLCAzMCBKYW4gMjAyNCAwOToxOTozMiBHTVQiCiAgXSwKICAiU2V0LUNvb2tpZSI6IFsKICAgICJ2aXNpZF9pbmNhcF85OTAyNT1xZ1ZzWUgxRVJ1cUNScHJzcTBlSCtDVy91R1VBQUFBQVFVSVBBQUFBQUFENk9BOFdET3NVemVESUhXTitDR1ptOyBleHBpcmVzPVR1ZSwgMjggSmFuIDIwMjUgMjI6NTc6MjAgR01UOyBIdHRwT25seTsgcGF0aD0vOyBEb21haW49LmJpdHN0YW1wLm5ldCIsCiAgICAiaW5jYXBfc2VzXzgwNzdfOTkwMjU9NGNxUEZTU3VaUitXZGNKbU4wWVhjQ1cvdUdVQUFBQUFjb1c4TXlaNTMyUDc1bFJ3QlFiUWlnPT07IHBhdGg9LzsgRG9tYWluPS5iaXRzdGFtcC5uZXQiCiAgXSwKICAiWC1DZG4iOiBbCiAgICAiSW1wZXJ2YSIKICBdLAogICJYLUlpbmZvIjogWwogICAgIjEyLTEzNDYxNzEzNi0xMzQ2MTA5NDQgMkNOTiBSVCgxNzA2NjA2MzczMTc5IDc1KSBxKDAgMCAwIC0xKSByKDAgMCkiCiAgXQp9",
          "request_url": "https://www.bitstamp.net/api/v2/ticker/adausd",
          "request_timestamp": "2024-01-30T09:19:34Z",
          "collector": "bitstamp.tick_generic_jq..",
          "error": ""
        },
        {
          "response": "ewogICJBY2NlcHQtUmFuZ2VzIjogWwogICAgImJ5dGVzIgogIF0sCiAgIkFjY2Vzcy1Db250cm9sLUFsbG93LUhlYWRlcnMiOiBbCiAgICAiQ29udGVudC1UeXBlLCBBY2NlcHQsIGNiLXNlc3Npb24sIGNiLWZwLCBjYi1mb3JtLWZhY3RvciIKICBdLAogICJBY2Nlc3MtQ29udHJvbC1BbGxvdy1NZXRob2RzIjogWwogICAgIkdFVCxQT1NULERFTEVURSxQVVQiCiAgXSwKICAiQWNjZXNzLUNvbnRyb2wtQWxsb3ctT3JpZ2luIjogWwogICAgIioiCiAgXSwKICAiQWNjZXNzLUNvbnRyb2wtRXhwb3NlLUhlYWRlcnMiOiBbCiAgICAiY2ItYmVmb3JlLCBjYi1hZnRlciwgY2ItZ2RwciIKICBdLAogICJBY2Nlc3MtQ29udHJvbC1NYXgtQWdlIjogWwogICAgIjcyMDAiCiAgXSwKICAiQ2FjaGUtQ29udHJvbCI6IFsKICAgICJwdWJsaWMsIG1heC1hZ2U9MSwgbXVzdC1yZXZhbGlkYXRlIgogIF0sCiAgIkNmLUNhY2hlLVN0YXR1cyI6IFsKICAgICJISVQiCiAgXSwKICAiQ2YtUmF5IjogWwogICAgIjg0ZDhhMjRkZWJkMzQ1MjgtVFhMIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uOyBjaGFyc2V0PXV0Zi04IgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVHVlLCAzMCBKYW4gMjAyNCAwOToxOTozNCBHTVQiCiAgXSwKICAiRXRhZyI6IFsKICAgICJXL1wiODktNXl3aDE1Y3dka29NNVd4dm9Rb1lLWW1jdW9rXCIiCiAgXSwKICAiU2VydmVyIjogWwogICAgImNsb3VkZmxhcmUiCiAgXSwKICAiU2V0LUNvb2tpZSI6IFsKICAgICJfX2NmX2JtPWZxcXhXOHZLOXBjOWVEazEzeGNKYkE0MkJpWlVJUUpmNmFINm5HVW1lcTgtMTcwNjYwNjM3NC0xLUFjd242eXRuOVFnRzVrdW5xbjRmdXNVUnhSY3dtcW9XbG9hSEZMY0hGZEF2V05FTllPeGFYc3JZL0t3eGJ1T2pzQndabWIwd25UeTNMdGJDZUExQTQ1cz07IHBhdGg9LzsgZXhwaXJlcz1UdWUsIDMwLUphbi0yNCAwOTo0OTozNCBHTVQ7IGRvbWFpbj0ucHJvLmNvaW5iYXNlLmNvbTsgSHR0cE9ubHk7IFNlY3VyZTsgU2FtZVNpdGU9Tm9uZSIKICBdLAogICJTdHJpY3QtVHJhbnNwb3J0LVNlY3VyaXR5IjogWwogICAgIm1heC1hZ2U9MTU1NTIwMDA7IGluY2x1ZGVTdWJEb21haW5zIgogIF0sCiAgIlZhcnkiOiBbCiAgICAiQWNjZXB0LUVuY29kaW5nIgogIF0sCiAgIlgtQ29udGVudC1UeXBlLU9wdGlvbnMiOiBbCiAgICAibm9zbmlmZiIKICBdLAogICJYLURucy1QcmVmZXRjaC1Db250cm9sIjogWwogICAgIm9mZiIKICBdLAogICJYLURvd25sb2FkLU9wdGlvbnMiOiBbCiAgICAibm9vcGVuIgogIF0sCiAgIlgtRnJhbWUtT3B0aW9ucyI6IFsKICAgICJTQU1FT1JJR0lOIgogIF0sCiAgIlgtWHNzLVByb3RlY3Rpb24iOiBbCiAgICAiMTsgbW9kZT1ibG9jayIKICBdCn0=",
          "request_url": "https://api.pro.coinbase.com/products/ADA-USD/ticker",
          "request_timestamp": "2024-01-30T09:19:24Z",
          "collector": "coinbase.tick_generic_jq..",
          "error": ""
        },
        {
          "response": "ewogICJBY2Nlc3MtQ29udHJvbC1FeHBvc2UtSGVhZGVycyI6IFsKICAgICJ4LXRyYWNlLWlkIgogIF0sCiAgIkNhY2hlLUNvbnRyb2wiOiBbCiAgICAicHVibGljLCBtYXgtYWdlPTEiCiAgXSwKICAiQ2YtQ2FjaGUtU3RhdHVzIjogWwogICAgIkhJVCIKICBdLAogICJDZi1SYXkiOiBbCiAgICAiODRkOGEyNGUyODhlNDUyZS1UWEwiCiAgXSwKICAiQ29udGVudC1UeXBlIjogWwogICAgImFwcGxpY2F0aW9uL2pzb24iCiAgXSwKICAiRGF0ZSI6IFsKICAgICJUdWUsIDMwIEphbiAyMDI0IDA5OjE5OjM0IEdNVCIKICBdLAogICJMYXN0LU1vZGlmaWVkIjogWwogICAgIlR1ZSwgMzAgSmFuIDIwMjQgMDk6MTk6MzMgR01UIgogIF0sCiAgIlJlZmVycmVyLVBvbGljeSI6IFsKICAgICJzdHJpY3Qtb3JpZ2luLXdoZW4tY3Jvc3Mtb3JpZ2luIgogIF0sCiAgIlNlcnZlciI6IFsKICAgICJjbG91ZGZsYXJlIgogIF0sCiAgIlNldC1Db29raWUiOiBbCiAgICAiX19jZl9ibT1BY2NmemY5YjZOWmIwTGRIb2VaOVRpRHNJNW1IVjZkQ0RWaTA2YnZzQUNrLTE3MDY2MDYzNzQtMS1BZHJTeXEyYkVzRHlQM0tXOGJGR3pWeDVNaWVYUmFzZHBaeHpaUlA1Rm14MkdqTmc2K0V2NkExYm03Yys5UUErSHh0bGFFcy94WnJ5OXI2cDF0cmNUR1k9OyBwYXRoPS87IGV4cGlyZXM9VHVlLCAzMC1KYW4tMjQgMDk6NDk6MzQgR01UOyBkb21haW49LmtyYWtlbi5jb207IEh0dHBPbmx5OyBTZWN1cmU7IFNhbWVTaXRlPU5vbmUiLAogICAgIl9fY2ZydWlkPTY3ZDYxZGQ4OTMyMTcwZjNlMzcwNWUyZTcwZjcyMjU5MDlkMWI1YjYtMTcwNjYwNjM3NDsgcGF0aD0vOyBkb21haW49LmtyYWtlbi5jb207IEh0dHBPbmx5OyBTZWN1cmU7IFNhbWVTaXRlPU5vbmUiCiAgXSwKICAiU3RyaWN0LVRyYW5zcG9ydC1TZWN1cml0eSI6IFsKICAgICJtYXgtYWdlPTMxNTM2MDAwOyBpbmNsdWRlU3ViRG9tYWluczsgcHJlbG9hZCIKICBdLAogICJWYXJ5IjogWwogICAgIm9yaWdpbiwgQWNjZXB0LUVuY29kaW5nIgogIF0sCiAgIldyMXZlcmU4MjNtbGktUGFkIjogWwogICAgIlgyKkQqSFk5KlRpIUtpLi1XMmQrOEM5KmwzcVh3UHxwbnZpQlIiCiAgXSwKICAiWC1Db250ZW50LVR5cGUtT3B0aW9ucyI6IFsKICAgICJub3NuaWZmIgogIF0sCiAgIlgtUHJveHkiOiBbCiAgICAiZ2F0ZXdheSIKICBdLAogICJYLVRyYWNlLUlkIjogWwogICAgIjBhYjBiOWZkMDE4ZDU5YWFhYTdhMDAyMWZjOTRkYzE4IgogIF0KfQ==",
          "request_url": "https://api.kraken.com/0/public/Ticker?pair=ADA-USD",
          "request_timestamp": "2024-01-30T09:19:34Z",
          "collector": "kraken.tick_generic_jq..",
          "error": ""
        }
      ],
      "data_points": [
        "0.99975",
        "0.99969",
        "0.99987"
      ],
      "calculated_value": "0.99975",
      "feed": "ADA-USD",
      "identity": {
        "node_id": "cff30a78-2b21-4d19-879b-9fac608ec35d",
        "location": {
          "ip": "37.4.251.132",
          "city": "Leipzig",
          "region": "Saxony",
          "country": "DE",
          "loc": "51.3396,12.3713",
          "org": "AS31334 Vodafone Deutschland GmbH",
          "postal": "04103",
          "timezone": "Europe/Berlin",
          "readme": "https://ipinfo.io/"
        },
        "initialization": "2024-01-30T08:41:53Z",
        "validator_web_socket": "ws://xx"
      },
      "content_signature": "c1b1f5ecc8eec9dcec9134fb9e3eba2cb123de6775685bec2674e2749a8d6dec",
      "errors": [
        {
          "ADA/USD": "bitfinex_simple: price is nil and cannot be converted"
        },
        {
          "ADA/USD": "kucoin: price is nil and cannot be converted"
        },
        {
          "ADA/USD": "okx: price is nil and cannot be converted"
        },
        {
          "ADA/USD": "upbit: price is nil and cannot be converted"
        }
      ]
    },
    "node_id": "cff30a78-2b21-4d19-879b-9fac608ec35d",
    "validation_timestamp": "2024-01-30T09:19:35Z"
  }
"""

MULTIPLE_ERRORS_TWO = """
{
    "message": {
      "timestamp": "2024-01-30T09:19:35Z",
      "raw": [
        {
          "response": "ewogICJDYWNoZS1Db250cm9sIjogWwogICAgIm1heC1hZ2U9MSwgcHVibGljIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uIgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVHVlLCAzMCBKYW4gMjAyNCAwOToxOTozMyBHTVQiCiAgXSwKICAiRXRhZyI6IFsKICAgICJcIjM4NzY3MTU3MzFcIiIKICBdLAogICJFeHBpcmVzIjogWwogICAgIlR1ZSwgMzAgSmFuIDIwMjQgMDk6MTk6MzQgR01UIgogIF0sCiAgIkxhc3QtTW9kaWZpZWQiOiBbCiAgICAiVHVlLCAzMCBKYW4gMjAyNCAwOToxOTozMiBHTVQiCiAgXSwKICAiU2V0LUNvb2tpZSI6IFsKICAgICJ2aXNpZF9pbmNhcF85OTAyNT1xZ1ZzWUgxRVJ1cUNScHJzcTBlSCtDVy91R1VBQUFBQVFVSVBBQUFBQUFENk9BOFdET3NVemVESUhXTitDR1ptOyBleHBpcmVzPVR1ZSwgMjggSmFuIDIwMjUgMjI6NTc6MjAgR01UOyBIdHRwT25seTsgcGF0aD0vOyBEb21haW49LmJpdHN0YW1wLm5ldCIsCiAgICAiaW5jYXBfc2VzXzgwNzdfOTkwMjU9NGNxUEZTU3VaUitXZGNKbU4wWVhjQ1cvdUdVQUFBQUFjb1c4TXlaNTMyUDc1bFJ3QlFiUWlnPT07IHBhdGg9LzsgRG9tYWluPS5iaXRzdGFtcC5uZXQiCiAgXSwKICAiWC1DZG4iOiBbCiAgICAiSW1wZXJ2YSIKICBdLAogICJYLUlpbmZvIjogWwogICAgIjEyLTEzNDYxNzEzNi0xMzQ2MTA5NDQgMkNOTiBSVCgxNzA2NjA2MzczMTc5IDc1KSBxKDAgMCAwIC0xKSByKDAgMCkiCiAgXQp9",
          "request_url": "https://www.bitstamp.net/api/v2/ticker/adausd",
          "request_timestamp": "2024-01-30T09:19:34Z",
          "collector": "bitstamp.tick_generic_jq..",
          "error": ""
        },
        {
          "response": "ewogICJBY2NlcHQtUmFuZ2VzIjogWwogICAgImJ5dGVzIgogIF0sCiAgIkFjY2Vzcy1Db250cm9sLUFsbG93LUhlYWRlcnMiOiBbCiAgICAiQ29udGVudC1UeXBlLCBBY2NlcHQsIGNiLXNlc3Npb24sIGNiLWZwLCBjYi1mb3JtLWZhY3RvciIKICBdLAogICJBY2Nlc3MtQ29udHJvbC1BbGxvdy1NZXRob2RzIjogWwogICAgIkdFVCxQT1NULERFTEVURSxQVVQiCiAgXSwKICAiQWNjZXNzLUNvbnRyb2wtQWxsb3ctT3JpZ2luIjogWwogICAgIioiCiAgXSwKICAiQWNjZXNzLUNvbnRyb2wtRXhwb3NlLUhlYWRlcnMiOiBbCiAgICAiY2ItYmVmb3JlLCBjYi1hZnRlciwgY2ItZ2RwciIKICBdLAogICJBY2Nlc3MtQ29udHJvbC1NYXgtQWdlIjogWwogICAgIjcyMDAiCiAgXSwKICAiQ2FjaGUtQ29udHJvbCI6IFsKICAgICJwdWJsaWMsIG1heC1hZ2U9MSwgbXVzdC1yZXZhbGlkYXRlIgogIF0sCiAgIkNmLUNhY2hlLVN0YXR1cyI6IFsKICAgICJISVQiCiAgXSwKICAiQ2YtUmF5IjogWwogICAgIjg0ZDhhMjRkZWJkMzQ1MjgtVFhMIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uOyBjaGFyc2V0PXV0Zi04IgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVHVlLCAzMCBKYW4gMjAyNCAwOToxOTozNCBHTVQiCiAgXSwKICAiRXRhZyI6IFsKICAgICJXL1wiODktNXl3aDE1Y3dka29NNVd4dm9Rb1lLWW1jdW9rXCIiCiAgXSwKICAiU2VydmVyIjogWwogICAgImNsb3VkZmxhcmUiCiAgXSwKICAiU2V0LUNvb2tpZSI6IFsKICAgICJfX2NmX2JtPWZxcXhXOHZLOXBjOWVEazEzeGNKYkE0MkJpWlVJUUpmNmFINm5HVW1lcTgtMTcwNjYwNjM3NC0xLUFjd242eXRuOVFnRzVrdW5xbjRmdXNVUnhSY3dtcW9XbG9hSEZMY0hGZEF2V05FTllPeGFYc3JZL0t3eGJ1T2pzQndabWIwd25UeTNMdGJDZUExQTQ1cz07IHBhdGg9LzsgZXhwaXJlcz1UdWUsIDMwLUphbi0yNCAwOTo0OTozNCBHTVQ7IGRvbWFpbj0ucHJvLmNvaW5iYXNlLmNvbTsgSHR0cE9ubHk7IFNlY3VyZTsgU2FtZVNpdGU9Tm9uZSIKICBdLAogICJTdHJpY3QtVHJhbnNwb3J0LVNlY3VyaXR5IjogWwogICAgIm1heC1hZ2U9MTU1NTIwMDA7IGluY2x1ZGVTdWJEb21haW5zIgogIF0sCiAgIlZhcnkiOiBbCiAgICAiQWNjZXB0LUVuY29kaW5nIgogIF0sCiAgIlgtQ29udGVudC1UeXBlLU9wdGlvbnMiOiBbCiAgICAibm9zbmlmZiIKICBdLAogICJYLURucy1QcmVmZXRjaC1Db250cm9sIjogWwogICAgIm9mZiIKICBdLAogICJYLURvd25sb2FkLU9wdGlvbnMiOiBbCiAgICAibm9vcGVuIgogIF0sCiAgIlgtRnJhbWUtT3B0aW9ucyI6IFsKICAgICJTQU1FT1JJR0lOIgogIF0sCiAgIlgtWHNzLVByb3RlY3Rpb24iOiBbCiAgICAiMTsgbW9kZT1ibG9jayIKICBdCn0=",
          "request_url": "https://api.pro.coinbase.com/products/ADA-USD/ticker",
          "request_timestamp": "2024-01-30T09:19:24Z",
          "collector": "coinbase.tick_generic_jq..",
          "error": ""
        },
        {
          "response": "ewogICJBY2Nlc3MtQ29udHJvbC1FeHBvc2UtSGVhZGVycyI6IFsKICAgICJ4LXRyYWNlLWlkIgogIF0sCiAgIkNhY2hlLUNvbnRyb2wiOiBbCiAgICAicHVibGljLCBtYXgtYWdlPTEiCiAgXSwKICAiQ2YtQ2FjaGUtU3RhdHVzIjogWwogICAgIkhJVCIKICBdLAogICJDZi1SYXkiOiBbCiAgICAiODRkOGEyNGUyODhlNDUyZS1UWEwiCiAgXSwKICAiQ29udGVudC1UeXBlIjogWwogICAgImFwcGxpY2F0aW9uL2pzb24iCiAgXSwKICAiRGF0ZSI6IFsKICAgICJUdWUsIDMwIEphbiAyMDI0IDA5OjE5OjM0IEdNVCIKICBdLAogICJMYXN0LU1vZGlmaWVkIjogWwogICAgIlR1ZSwgMzAgSmFuIDIwMjQgMDk6MTk6MzMgR01UIgogIF0sCiAgIlJlZmVycmVyLVBvbGljeSI6IFsKICAgICJzdHJpY3Qtb3JpZ2luLXdoZW4tY3Jvc3Mtb3JpZ2luIgogIF0sCiAgIlNlcnZlciI6IFsKICAgICJjbG91ZGZsYXJlIgogIF0sCiAgIlNldC1Db29raWUiOiBbCiAgICAiX19jZl9ibT1BY2NmemY5YjZOWmIwTGRIb2VaOVRpRHNJNW1IVjZkQ0RWaTA2YnZzQUNrLTE3MDY2MDYzNzQtMS1BZHJTeXEyYkVzRHlQM0tXOGJGR3pWeDVNaWVYUmFzZHBaeHpaUlA1Rm14MkdqTmc2K0V2NkExYm03Yys5UUErSHh0bGFFcy94WnJ5OXI2cDF0cmNUR1k9OyBwYXRoPS87IGV4cGlyZXM9VHVlLCAzMC1KYW4tMjQgMDk6NDk6MzQgR01UOyBkb21haW49LmtyYWtlbi5jb207IEh0dHBPbmx5OyBTZWN1cmU7IFNhbWVTaXRlPU5vbmUiLAogICAgIl9fY2ZydWlkPTY3ZDYxZGQ4OTMyMTcwZjNlMzcwNWUyZTcwZjcyMjU5MDlkMWI1YjYtMTcwNjYwNjM3NDsgcGF0aD0vOyBkb21haW49LmtyYWtlbi5jb207IEh0dHBPbmx5OyBTZWN1cmU7IFNhbWVTaXRlPU5vbmUiCiAgXSwKICAiU3RyaWN0LVRyYW5zcG9ydC1TZWN1cml0eSI6IFsKICAgICJtYXgtYWdlPTMxNTM2MDAwOyBpbmNsdWRlU3ViRG9tYWluczsgcHJlbG9hZCIKICBdLAogICJWYXJ5IjogWwogICAgIm9yaWdpbiwgQWNjZXB0LUVuY29kaW5nIgogIF0sCiAgIldyMXZlcmU4MjNtbGktUGFkIjogWwogICAgIlgyKkQqSFk5KlRpIUtpLi1XMmQrOEM5KmwzcVh3UHxwbnZpQlIiCiAgXSwKICAiWC1Db250ZW50LVR5cGUtT3B0aW9ucyI6IFsKICAgICJub3NuaWZmIgogIF0sCiAgIlgtUHJveHkiOiBbCiAgICAiZ2F0ZXdheSIKICBdLAogICJYLVRyYWNlLUlkIjogWwogICAgIjBhYjBiOWZkMDE4ZDU5YWFhYTdhMDAyMWZjOTRkYzE4IgogIF0KfQ==",
          "request_url": "https://api.kraken.com/0/public/Ticker?pair=ADA-USD",
          "request_timestamp": "2024-01-30T09:19:34Z",
          "collector": "kraken.tick_generic_jq..",
          "error": ""
        }
      ],
      "data_points": [
        "0.99975",
        "0.99969",
        "0.99987"
      ],
      "calculated_value": "0.99975",
      "feed": "ADA-USD",
      "identity": {
        "node_id": "95f000c2-3025-4627-865b-fddfc1d5fff9",
        "location": {
          "ip": "37.4.251.132",
          "city": "Leipzig",
          "region": "Saxony",
          "country": "DE",
          "loc": "51.3396,12.3713",
          "org": "AS31334 Vodafone Deutschland GmbH",
          "postal": "04103",
          "timezone": "Europe/Berlin",
          "readme": "https://ipinfo.io/"
        },
        "initialization": "2024-01-30T08:41:53Z",
        "validator_web_socket": "ws://xx"
      },
      "content_signature": "c1b1f5ecc8eec9dcec9134fb9e3eba2cb123de6775685bec2674e2749a8d6dec",
      "errors": [
        {
          "ADA/USD": "bitfinex_simple: price is nil and cannot be converted"
        },
        {
          "ADA/USD": "kucoin: price is nil and cannot be converted"
        },
        {
          "ADA/USD": "okx: price is nil and cannot be converted"
        },
        {
          "ADA/USD": "upbit: price is nil and cannot be converted"
        }
      ]
    },
    "node_id": "95f000c2-3025-4627-865b-fddfc1d5fff9",
    "validation_timestamp": "2024-01-30T09:19:35Z"
  }
"""

MULTIPLE_ERRORS_THREE = """
{
    "message": {
      "timestamp": "2024-01-30T09:19:35Z",
      "raw": [
        {
          "response": "ewogICJDYWNoZS1Db250cm9sIjogWwogICAgIm1heC1hZ2U9MSwgcHVibGljIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uIgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVHVlLCAzMCBKYW4gMjAyNCAwOToxOTozMyBHTVQiCiAgXSwKICAiRXRhZyI6IFsKICAgICJcIjM4NzY3MTU3MzFcIiIKICBdLAogICJFeHBpcmVzIjogWwogICAgIlR1ZSwgMzAgSmFuIDIwMjQgMDk6MTk6MzQgR01UIgogIF0sCiAgIkxhc3QtTW9kaWZpZWQiOiBbCiAgICAiVHVlLCAzMCBKYW4gMjAyNCAwOToxOTozMiBHTVQiCiAgXSwKICAiU2V0LUNvb2tpZSI6IFsKICAgICJ2aXNpZF9pbmNhcF85OTAyNT1xZ1ZzWUgxRVJ1cUNScHJzcTBlSCtDVy91R1VBQUFBQVFVSVBBQUFBQUFENk9BOFdET3NVemVESUhXTitDR1ptOyBleHBpcmVzPVR1ZSwgMjggSmFuIDIwMjUgMjI6NTc6MjAgR01UOyBIdHRwT25seTsgcGF0aD0vOyBEb21haW49LmJpdHN0YW1wLm5ldCIsCiAgICAiaW5jYXBfc2VzXzgwNzdfOTkwMjU9NGNxUEZTU3VaUitXZGNKbU4wWVhjQ1cvdUdVQUFBQUFjb1c4TXlaNTMyUDc1bFJ3QlFiUWlnPT07IHBhdGg9LzsgRG9tYWluPS5iaXRzdGFtcC5uZXQiCiAgXSwKICAiWC1DZG4iOiBbCiAgICAiSW1wZXJ2YSIKICBdLAogICJYLUlpbmZvIjogWwogICAgIjEyLTEzNDYxNzEzNi0xMzQ2MTA5NDQgMkNOTiBSVCgxNzA2NjA2MzczMTc5IDc1KSBxKDAgMCAwIC0xKSByKDAgMCkiCiAgXQp9",
          "request_url": "https://www.bitstamp.net/api/v2/ticker/adausd",
          "request_timestamp": "2024-01-30T09:19:34Z",
          "collector": "bitstamp.tick_generic_jq..",
          "error": ""
        },
        {
          "response": "ewogICJBY2NlcHQtUmFuZ2VzIjogWwogICAgImJ5dGVzIgogIF0sCiAgIkFjY2Vzcy1Db250cm9sLUFsbG93LUhlYWRlcnMiOiBbCiAgICAiQ29udGVudC1UeXBlLCBBY2NlcHQsIGNiLXNlc3Npb24sIGNiLWZwLCBjYi1mb3JtLWZhY3RvciIKICBdLAogICJBY2Nlc3MtQ29udHJvbC1BbGxvdy1NZXRob2RzIjogWwogICAgIkdFVCxQT1NULERFTEVURSxQVVQiCiAgXSwKICAiQWNjZXNzLUNvbnRyb2wtQWxsb3ctT3JpZ2luIjogWwogICAgIioiCiAgXSwKICAiQWNjZXNzLUNvbnRyb2wtRXhwb3NlLUhlYWRlcnMiOiBbCiAgICAiY2ItYmVmb3JlLCBjYi1hZnRlciwgY2ItZ2RwciIKICBdLAogICJBY2Nlc3MtQ29udHJvbC1NYXgtQWdlIjogWwogICAgIjcyMDAiCiAgXSwKICAiQ2FjaGUtQ29udHJvbCI6IFsKICAgICJwdWJsaWMsIG1heC1hZ2U9MSwgbXVzdC1yZXZhbGlkYXRlIgogIF0sCiAgIkNmLUNhY2hlLVN0YXR1cyI6IFsKICAgICJISVQiCiAgXSwKICAiQ2YtUmF5IjogWwogICAgIjg0ZDhhMjRkZWJkMzQ1MjgtVFhMIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uOyBjaGFyc2V0PXV0Zi04IgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVHVlLCAzMCBKYW4gMjAyNCAwOToxOTozNCBHTVQiCiAgXSwKICAiRXRhZyI6IFsKICAgICJXL1wiODktNXl3aDE1Y3dka29NNVd4dm9Rb1lLWW1jdW9rXCIiCiAgXSwKICAiU2VydmVyIjogWwogICAgImNsb3VkZmxhcmUiCiAgXSwKICAiU2V0LUNvb2tpZSI6IFsKICAgICJfX2NmX2JtPWZxcXhXOHZLOXBjOWVEazEzeGNKYkE0MkJpWlVJUUpmNmFINm5HVW1lcTgtMTcwNjYwNjM3NC0xLUFjd242eXRuOVFnRzVrdW5xbjRmdXNVUnhSY3dtcW9XbG9hSEZMY0hGZEF2V05FTllPeGFYc3JZL0t3eGJ1T2pzQndabWIwd25UeTNMdGJDZUExQTQ1cz07IHBhdGg9LzsgZXhwaXJlcz1UdWUsIDMwLUphbi0yNCAwOTo0OTozNCBHTVQ7IGRvbWFpbj0ucHJvLmNvaW5iYXNlLmNvbTsgSHR0cE9ubHk7IFNlY3VyZTsgU2FtZVNpdGU9Tm9uZSIKICBdLAogICJTdHJpY3QtVHJhbnNwb3J0LVNlY3VyaXR5IjogWwogICAgIm1heC1hZ2U9MTU1NTIwMDA7IGluY2x1ZGVTdWJEb21haW5zIgogIF0sCiAgIlZhcnkiOiBbCiAgICAiQWNjZXB0LUVuY29kaW5nIgogIF0sCiAgIlgtQ29udGVudC1UeXBlLU9wdGlvbnMiOiBbCiAgICAibm9zbmlmZiIKICBdLAogICJYLURucy1QcmVmZXRjaC1Db250cm9sIjogWwogICAgIm9mZiIKICBdLAogICJYLURvd25sb2FkLU9wdGlvbnMiOiBbCiAgICAibm9vcGVuIgogIF0sCiAgIlgtRnJhbWUtT3B0aW9ucyI6IFsKICAgICJTQU1FT1JJR0lOIgogIF0sCiAgIlgtWHNzLVByb3RlY3Rpb24iOiBbCiAgICAiMTsgbW9kZT1ibG9jayIKICBdCn0=",
          "request_url": "https://api.pro.coinbase.com/products/ADA-USD/ticker",
          "request_timestamp": "2024-01-30T09:19:24Z",
          "collector": "coinbase.tick_generic_jq..",
          "error": ""
        },
        {
          "response": "ewogICJBY2Nlc3MtQ29udHJvbC1FeHBvc2UtSGVhZGVycyI6IFsKICAgICJ4LXRyYWNlLWlkIgogIF0sCiAgIkNhY2hlLUNvbnRyb2wiOiBbCiAgICAicHVibGljLCBtYXgtYWdlPTEiCiAgXSwKICAiQ2YtQ2FjaGUtU3RhdHVzIjogWwogICAgIkhJVCIKICBdLAogICJDZi1SYXkiOiBbCiAgICAiODRkOGEyNGUyODhlNDUyZS1UWEwiCiAgXSwKICAiQ29udGVudC1UeXBlIjogWwogICAgImFwcGxpY2F0aW9uL2pzb24iCiAgXSwKICAiRGF0ZSI6IFsKICAgICJUdWUsIDMwIEphbiAyMDI0IDA5OjE5OjM0IEdNVCIKICBdLAogICJMYXN0LU1vZGlmaWVkIjogWwogICAgIlR1ZSwgMzAgSmFuIDIwMjQgMDk6MTk6MzMgR01UIgogIF0sCiAgIlJlZmVycmVyLVBvbGljeSI6IFsKICAgICJzdHJpY3Qtb3JpZ2luLXdoZW4tY3Jvc3Mtb3JpZ2luIgogIF0sCiAgIlNlcnZlciI6IFsKICAgICJjbG91ZGZsYXJlIgogIF0sCiAgIlNldC1Db29raWUiOiBbCiAgICAiX19jZl9ibT1BY2NmemY5YjZOWmIwTGRIb2VaOVRpRHNJNW1IVjZkQ0RWaTA2YnZzQUNrLTE3MDY2MDYzNzQtMS1BZHJTeXEyYkVzRHlQM0tXOGJGR3pWeDVNaWVYUmFzZHBaeHpaUlA1Rm14MkdqTmc2K0V2NkExYm03Yys5UUErSHh0bGFFcy94WnJ5OXI2cDF0cmNUR1k9OyBwYXRoPS87IGV4cGlyZXM9VHVlLCAzMC1KYW4tMjQgMDk6NDk6MzQgR01UOyBkb21haW49LmtyYWtlbi5jb207IEh0dHBPbmx5OyBTZWN1cmU7IFNhbWVTaXRlPU5vbmUiLAogICAgIl9fY2ZydWlkPTY3ZDYxZGQ4OTMyMTcwZjNlMzcwNWUyZTcwZjcyMjU5MDlkMWI1YjYtMTcwNjYwNjM3NDsgcGF0aD0vOyBkb21haW49LmtyYWtlbi5jb207IEh0dHBPbmx5OyBTZWN1cmU7IFNhbWVTaXRlPU5vbmUiCiAgXSwKICAiU3RyaWN0LVRyYW5zcG9ydC1TZWN1cml0eSI6IFsKICAgICJtYXgtYWdlPTMxNTM2MDAwOyBpbmNsdWRlU3ViRG9tYWluczsgcHJlbG9hZCIKICBdLAogICJWYXJ5IjogWwogICAgIm9yaWdpbiwgQWNjZXB0LUVuY29kaW5nIgogIF0sCiAgIldyMXZlcmU4MjNtbGktUGFkIjogWwogICAgIlgyKkQqSFk5KlRpIUtpLi1XMmQrOEM5KmwzcVh3UHxwbnZpQlIiCiAgXSwKICAiWC1Db250ZW50LVR5cGUtT3B0aW9ucyI6IFsKICAgICJub3NuaWZmIgogIF0sCiAgIlgtUHJveHkiOiBbCiAgICAiZ2F0ZXdheSIKICBdLAogICJYLVRyYWNlLUlkIjogWwogICAgIjBhYjBiOWZkMDE4ZDU5YWFhYTdhMDAyMWZjOTRkYzE4IgogIF0KfQ==",
          "request_url": "https://api.kraken.com/0/public/Ticker?pair=ADA-USD",
          "request_timestamp": "2024-01-30T09:19:34Z",
          "collector": "kraken.tick_generic_jq..",
          "error": ""
        }
      ],
      "data_points": [
        "0.99975",
        "0.99969",
        "0.99987"
      ],
      "calculated_value": "0.99975",
      "feed": "ADA-USD",
      "identity": {
        "node_id": "81972d40-233f-433c-8f34-58fdf3e99b92",
        "location": {
          "ip": "37.4.251.132",
          "city": "Leipzig",
          "region": "Saxony",
          "country": "DE",
          "loc": "51.3396,12.3713",
          "org": "AS31334 Vodafone Deutschland GmbH",
          "postal": "04103",
          "timezone": "Europe/Berlin",
          "readme": "https://ipinfo.io/"
        },
        "initialization": "2024-01-30T08:41:53Z",
        "validator_web_socket": "ws://xx"
      },
      "content_signature": "c1b1f5ecc8eec9dcec9134fb9e3eba2cb123de6775685bec2674e2749a8d6dec",
      "errors": [
        {
          "ADA/USD": "bitfinex_simple: price is nil and cannot be converted"
        },
        {
          "ADA/USD": "kucoin: price is nil and cannot be converted"
        },
        {
          "ADA/USD": "okx: price is nil and cannot be converted"
        },
        {
          "ADA/USD": "upbit: price is nil and cannot be converted"
        }
      ]
    },
    "node_id": "81972d40-233f-433c-8f34-58fdf3e99b92",
    "validation_timestamp": "2024-01-30T09:19:35Z"
  }
"""


def create_database(ctx: contextvars.Context):
    """Create database for storing test data."""
    connection = sqlite.Connection(ctx[config.CTX_DATABASE])
    database_initialization._enable_best_practice(connection)
    database_initialization.create_database(connection)


def recreate_content_signature(
    timestamp: str, data_points: list[list, list], node_id: str
):
    """Generate a content based signature token that enables a consumer
    to verify this data at a later date.
    """
    content_signature_input = [timestamp]
    for data_point in data_points:
        content_signature_input.append(data_point)
    content_signature_input.append(node_id)
    digest = hashlib.sha256()
    for token_input in content_signature_input:
        hash_data = f"{token_input}".encode()
        digest.update(hash_data)
    return f"{digest.hexdigest()}"


def get_utc_timestamp_past():
    """Get a formatted UTC timestamp a number of seconds into the past
    when a timestamp is needed for the node messages.
    """
    datetime_past = datetime.datetime.now(timezone.utc) - datetime.timedelta(0, 3)
    return datetime_past.strftime(UTC_TIME_FORMAT)


def fetch_data():
    """Simulates messages being retrieved and manipulate the static
    messages in this module and return datetime and content signatures
    dynamically so that fixtures can be easily swapped in and out.
    """
    resp = []
    for data in [
        json.loads(MULTIPLE_ERRORS_ONE),
        json.loads(MULTIPLE_ERRORS_TWO),
        json.loads(MULTIPLE_ERRORS_THREE),
    ]:
        data["message"]["timestamp"] = get_utc_timestamp_past()
        sig = recreate_content_signature(
            data["message"]["timestamp"],
            data["message"]["data_points"],
            data["node_id"],
        )
        data["message"]["content_signature"] = sig
        resp.append(data)
    return resp


@time_machine.travel(datetime.datetime(2012, 1, 14, 12, 30, tzinfo=timezone.utc))
@pytest.mark.asyncio
async def test_multiple_errors(mocker, tmp_path):
    """We may receive multiple errors from the new collectors but with
    enough to still pass validation. The result should document the
    valid messages but we don't need to document anything else.
    """
    fact_dir_str = "fact-ADA-USD-2012-01-14T12-29-57Z"
    file_objs = [
        "fact-statement-ADA-USD-2012-01-14T12-30-00Z.json",
        "fact-statement-datum-ADA-USD-2012-01-14T12-30-00Z.json",
        "message-ADA-USD-kraken.tick_generic_jq..-2024-01-30T09-19-34Z.json",
        "message-ADA-USD-coinbase.tick_generic_jq..-2024-01-30T09-19-24Z.json",
        "message-ADA-USD-bitstamp.tick_generic_jq..-2024-01-30T09-19-34Z.json",
        "validation-ADA-USD-2012-01-14T12-30-00Z.json",
        "version-orcfax-price-feed-schema-v3.json",
    ]
    assert not pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(app.state.ctx)
    assert pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    nodes = fetch_data()
    node_requests = [
        {"node": f"/ws/node/{nodes[0]['node_id']}/", "data": nodes[0]},
        {"node": f"/ws/node/{nodes[1]['node_id']}/", "data": nodes[1]},
        {"node": f"/ws/node/{nodes[2]['node_id']}/", "data": nodes[2]},
    ]

    for request in node_requests:
        async with httpx.AsyncClient(
            transport=ASGIWebSocketTransport(app)
        ) as collector_client:
            async with aconnect_ws(
                f"{ARBITRARY_VALIDATOR_TEST_SERVER}{request.get('node')}",
                collector_client,
            ) as websocket:
                await websocket.send_json(request.get("data"))
                resp = await websocket.receive()
                text = resp.data
                assert "OK" in text

    tmp_dir = tmp_path
    mocker.patch("tempfile.gettempdir", return_value=str(tmp_dir))

    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as validation_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}{VALIDATION_URI}",
            validation_client,
        ) as validation_websocket:
            async with httpx.AsyncClient(
                transport=ASGIWebSocketTransport(app)
            ) as datum_client:
                async with aconnect_ws(
                    f"{ARBITRARY_VALIDATOR_TEST_SERVER}{DATUM_URI}", datum_client
                ) as datum_subscription:
                    await datum_subscription.send_json({"test": "test"})
                    await validation_websocket.send_json({"test": "test"})
                    resp = await validation_websocket.receive()
                    text = resp.data
                    assert "OK: '1' datums to be published..." in text
                    datum_resp = await datum_subscription.receive()
                    text = json.loads(datum_resp.data)
                    assert (
                        "urn:arweave:send to Arkly"
                        in text["feed_data"][0]["tx_md"]["src"]
                    )
                    datum = text["feed_data"][0]["datum"]
                    try:
                        datum["created_at"]
                    except KeyError:
                        assert False, "created_at field doesn't exist"
                    assert "CER/ADA-USD/" in datum["feed_id"]
                    assert datum["body"] == {"numerator": 3999, "denominator": 4000}

    # We can predict the output directory accurately and so the files
    # output can be ispected and further interrogated if we decide.
    fact_dir = tmp_path / Path("fact_statements") / Path(fact_dir_str)
    dir_listing_generator = fact_dir.iterdir()
    dir_listing = [dir_.name for dir_ in dir_listing_generator]
    assert len(dir_listing) == len(file_objs)
    for file_name in dir_listing:
        assert file_name in file_objs
