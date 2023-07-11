"""Integration testing for FIAT feeds."""

# pylint: disable=R0914

import contextvars
import datetime
import hashlib
import json
import pathlib
from datetime import timezone
from typing import Final

import apsw as sqlite  # pylint: disable=E0401     # cannot import module
import httpx
import pytest
import time_machine
from httpx_ws import aconnect_ws
from httpx_ws.transport import ASGIWebSocketTransport

from src.validator_node_api import config, database_initialization, feeds
from src.validator_node_api.api import app

UTC_TIME_FORMAT: Final[str] = "%Y-%m-%dT%H:%M:%SZ"

node_1 = {
    "message": {
        "timestamp": "2024-02-01T11:30:53Z",
        "raw": [
            {
                "response": "ewogICJDYWNoZS1Db250cm9sIjogWwogICAgIm1heC1hZ2U9MSwgcHVibGljIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uIgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo1MiBHTVQiCiAgXSwKICAiRXRhZyI6IFsKICAgICJcIjI3NTc3MjI1MzFcIiIKICBdLAogICJFeHBpcmVzIjogWwogICAgIlRodSwgMDEgRmViIDIwMjQgMTE6MzA6NTMgR01UIgogIF0sCiAgIkxhc3QtTW9kaWZpZWQiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo1MCBHTVQiCiAgXSwKICAiU2V0LUNvb2tpZSI6IFsKICAgICJubGJpXzk5MDI1PW9YY0RIejVyRWp0YXhiYWY1UTEyZUFBQUFBQjl1TGMxSlNnZ2EzTXFGM1QySUwxbjsgcGF0aD0vOyBEb21haW49LmJpdHN0YW1wLm5ldCIsCiAgICAidmlzaWRfaW5jYXBfOTkwMjU9eVUzbklxYlhUUU9vRU5pbUpVK3Q0dWFBdTJVQUFBQUFRVUlQQUFBQUFBQWY0WUVuazJIRzhjbnpsd1JIZzdxcjsgZXhwaXJlcz1GcmksIDMxIEphbiAyMDI1IDAwOjM5OjAzIEdNVDsgSHR0cE9ubHk7IHBhdGg9LzsgRG9tYWluPS5iaXRzdGFtcC5uZXQiLAogICAgImluY2FwX3Nlc180NzJfOTkwMjU9LzJWK1BYU3pXQ0pONkFLYkV1T01CdXlBdTJVQUFBQUFOWGVVNm1mTnJOS2hlR2MwMUJldDRnPT07IHBhdGg9LzsgRG9tYWluPS5iaXRzdGFtcC5uZXQiCiAgXSwKICAiWC1DZG4iOiBbCiAgICAiSW1wZXJ2YSIKICBdLAogICJYLUlpbmZvIjogWwogICAgIjAtMTgyNDI0OC0xODE5NDgyIDJWTk4gUlQoMTcwNjc4NzA1MjQ2NCA4NykgcSgwIDAgMCAwKSByKDAgMCkiCiAgXQp9",
                "request_url": "https://www.bitstamp.net/api/v2/ticker/adausd",
                "request_timestamp": "2024-02-01T11:30:52Z",
                "collector": "bitstamp.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
            {
                "response": "ewogICJBY2NlcHQtUmFuZ2VzIjogWwogICAgImJ5dGVzIgogIF0sCiAgIkFjY2Vzcy1Db250cm9sLUFsbG93LUhlYWRlcnMiOiBbCiAgICAiQ29udGVudC1UeXBlLCBBY2NlcHQsIGNiLXNlc3Npb24sIGNiLWZwLCBjYi1mb3JtLWZhY3RvciIKICBdLAogICJBY2Nlc3MtQ29udHJvbC1BbGxvdy1NZXRob2RzIjogWwogICAgIkdFVCxQT1NULERFTEVURSxQVVQiCiAgXSwKICAiQWNjZXNzLUNvbnRyb2wtQWxsb3ctT3JpZ2luIjogWwogICAgIioiCiAgXSwKICAiQWNjZXNzLUNvbnRyb2wtRXhwb3NlLUhlYWRlcnMiOiBbCiAgICAiY2ItYmVmb3JlLCBjYi1hZnRlciwgY2ItZ2RwciIKICBdLAogICJBY2Nlc3MtQ29udHJvbC1NYXgtQWdlIjogWwogICAgIjcyMDAiCiAgXSwKICAiQ2FjaGUtQ29udHJvbCI6IFsKICAgICJwdWJsaWMsIG1heC1hZ2U9MSwgbXVzdC1yZXZhbGlkYXRlIgogIF0sCiAgIkNmLUNhY2hlLVN0YXR1cyI6IFsKICAgICJISVQiCiAgXSwKICAiQ2YtUmF5IjogWwogICAgIjg0ZTlkZDY4YmM2YzI2ODEtVFhMIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uOyBjaGFyc2V0PXV0Zi04IgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo1MyBHTVQiCiAgXSwKICAiRXRhZyI6IFsKICAgICJXL1wiODUtc3ZjTnN1QWs2N2lES1RIZ2hWN1BncG1XZTl3XCIiCiAgXSwKICAiU2VydmVyIjogWwogICAgImNsb3VkZmxhcmUiCiAgXSwKICAiU2V0LUNvb2tpZSI6IFsKICAgICJfX2NmX2JtPUpUUGhiNGl6empYTXBsRDU5WDNaZXo4QjNGMXFSTFZUSUYzM3M3TkFxLmctMTcwNjc4NzA1My0xLUFReUNoa2VlakwzeXpoUHlHQStleHJTMXNISTdVNGdNaERUcFhBNERwRUI0NFYzZlFvWkFCeGNONzdja2xhN3BaTURNcGdDL1dMSzBEM3RTSFc1Q3pxcz07IHBhdGg9LzsgZXhwaXJlcz1UaHUsIDAxLUZlYi0yNCAxMjowMDo1MyBHTVQ7IGRvbWFpbj0ucHJvLmNvaW5iYXNlLmNvbTsgSHR0cE9ubHk7IFNlY3VyZTsgU2FtZVNpdGU9Tm9uZSIKICBdLAogICJTdHJpY3QtVHJhbnNwb3J0LVNlY3VyaXR5IjogWwogICAgIm1heC1hZ2U9MTU1NTIwMDA7IGluY2x1ZGVTdWJEb21haW5zIgogIF0sCiAgIlZhcnkiOiBbCiAgICAiQWNjZXB0LUVuY29kaW5nIgogIF0sCiAgIlgtQ29udGVudC1UeXBlLU9wdGlvbnMiOiBbCiAgICAibm9zbmlmZiIKICBdLAogICJYLURucy1QcmVmZXRjaC1Db250cm9sIjogWwogICAgIm9mZiIKICBdLAogICJYLURvd25sb2FkLU9wdGlvbnMiOiBbCiAgICAibm9vcGVuIgogIF0sCiAgIlgtRnJhbWUtT3B0aW9ucyI6IFsKICAgICJTQU1FT1JJR0lOIgogIF0sCiAgIlgtWHNzLVByb3RlY3Rpb24iOiBbCiAgICAiMTsgbW9kZT1ibG9jayIKICBdCn0=",
                "request_url": "https://api.pro.coinbase.com/products/ADA-USD/ticker",
                "request_timestamp": "2024-02-01T11:30:36Z",
                "collector": "coinbase.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
            {
                "response": "ewogICJBY2Nlc3MtQ29udHJvbC1FeHBvc2UtSGVhZGVycyI6IFsKICAgICJ4LXRyYWNlLWlkIgogIF0sCiAgIkNhY2hlLUNvbnRyb2wiOiBbCiAgICAibWF4LWFnZT0xLCBwdWJsaWMiCiAgXSwKICAiQ2YtQ2FjaGUtU3RhdHVzIjogWwogICAgIkVYUElSRUQiCiAgXSwKICAiQ2YtUmF5IjogWwogICAgIjg0ZTlkZDY4Y2NkMzM0NzktV0FXIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uIgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo1MyBHTVQiCiAgXSwKICAiTGFzdC1Nb2RpZmllZCI6IFsKICAgICJUaHUsIDAxIEZlYiAyMDI0IDExOjMwOjQ2IEdNVCIKICBdLAogICJReHBzNHV2Ny1QYWQiOiBbCiAgICAiN0ZMRFVvTkdTTCNCeVguUFYtRlkrd1JCbDUqLnRhbjZ6ayIKICBdLAogICJSZWZlcnJlci1Qb2xpY3kiOiBbCiAgICAic3RyaWN0LW9yaWdpbi13aGVuLWNyb3NzLW9yaWdpbiIKICBdLAogICJTZXJ2ZXIiOiBbCiAgICAiY2xvdWRmbGFyZSIKICBdLAogICJTZXQtQ29va2llIjogWwogICAgIl9fY2ZfYm09WnJyU19YMTVqckRsZ3RDZzVmT2lIaXJyd1F0bEtLTTBRbHk0SmNtZW5RVS0xNzA2Nzg3MDUzLTEtQWJaTFR6OFQrK3UrZ2Nnb2tvZHcxQjY1UFFqc1pqQlpJQ0MrbFRQME94RnBWYmF2SE5jb1Q2T2RkZERkbm9BRExFTm5xS1JGQUNTVkFBdVhXNk4xOHRzPTsgcGF0aD0vOyBleHBpcmVzPVRodSwgMDEtRmViLTI0IDEyOjAwOjUzIEdNVDsgZG9tYWluPS5rcmFrZW4uY29tOyBIdHRwT25seTsgU2VjdXJlOyBTYW1lU2l0ZT1Ob25lIiwKICAgICJfX2NmcnVpZD01ZTM3MjM2Y2FhZTJjNzU4YzA1YTNkOWFkNzYyM2I1MTVhN2ZjMDgzLTE3MDY3ODcwNTM7IHBhdGg9LzsgZG9tYWluPS5rcmFrZW4uY29tOyBIdHRwT25seTsgU2VjdXJlOyBTYW1lU2l0ZT1Ob25lIgogIF0sCiAgIlN0cmljdC1UcmFuc3BvcnQtU2VjdXJpdHkiOiBbCiAgICAibWF4LWFnZT0zMTUzNjAwMDsgaW5jbHVkZVN1YkRvbWFpbnM7IHByZWxvYWQiCiAgXSwKICAiVmFyeSI6IFsKICAgICJvcmlnaW4sIEFjY2VwdC1FbmNvZGluZyIKICBdLAogICJYLUNvbnRlbnQtVHlwZS1PcHRpb25zIjogWwogICAgIm5vc25pZmYiCiAgXSwKICAiWC1Qcm94eSI6IFsKICAgICJnYXRld2F5IgogIF0sCiAgIlgtVHJhY2UtSWQiOiBbCiAgICAiMGFiMGI5ZWYwMThkNjQ2ZjlkZTMwMDJiNjYzNDc3MTgiCiAgXQp9",
                "request_url": "https://api.kraken.com/0/public/Ticker?pair=ADA/USD",
                "request_timestamp": "2024-02-01T11:30:53Z",
                "collector": "kraken.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
            {
                "response": "ewogICJBZ2UiOiBbCiAgICAiNiIKICBdLAogICJDZi1DYWNoZS1TdGF0dXMiOiBbCiAgICAiSElUIgogIF0sCiAgIkNmLVJheSI6IFsKICAgICI4NGU5ZGQ2OGVkZjhiZmI5LVdBVyIKICBdLAogICJDb250ZW50LVR5cGUiOiBbCiAgICAiYXBwbGljYXRpb24vanNvbjsgY2hhcnNldD11dGYtOCIKICBdLAogICJEYXRlIjogWwogICAgIlRodSwgMDEgRmViIDIwMjQgMTE6MzA6NTIgR01UIgogIF0sCiAgIkxhc3QtTW9kaWZpZWQiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo0NiBHTVQiCiAgXSwKICAiUmVmZXJyZXItUG9saWN5IjogWwogICAgInNhbWUtb3JpZ2luIgogIF0sCiAgIlNlcnZlciI6IFsKICAgICJjbG91ZGZsYXJlIgogIF0sCiAgIlN0cmljdC1UcmFuc3BvcnQtU2VjdXJpdHkiOiBbCiAgICAibWF4LWFnZT0zMTUzNjAwMDsgaW5jbHVkZVN1YmRvbWFpbnM7IgogIF0sCiAgIlZhcnkiOiBbCiAgICAiQWNjZXB0LUVuY29kaW5nIgogIF0sCiAgIlgtQ29udGVudC1UeXBlLU9wdGlvbnMiOiBbCiAgICAibm9zbmlmZiIKICBdLAogICJYLURvd25sb2FkLU9wdGlvbnMiOiBbCiAgICAibm9vcGVuIgogIF0sCiAgIlgtRnJhbWUtT3B0aW9ucyI6IFsKICAgICJzYW1lb3JpZ2luIgogIF0sCiAgIlgtUGVybWl0dGVkLUNyb3NzLURvbWFpbi1Qb2xpY2llcyI6IFsKICAgICJub25lIgogIF0sCiAgIlgtWHNzLVByb3RlY3Rpb24iOiBbCiAgICAiMTsgbW9kZT1ibG9jayIKICBdCn0=",
                "request_url": "https://api-pub.bitfinex.com/v2/tickers?symbols=tADAUSD",
                "request_timestamp": "2024-02-01T11:30:53Z",
                "collector": "bitfinex_simple.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
            {
                "response": "ewogICJDZi1DYWNoZS1TdGF0dXMiOiBbCiAgICAiRFlOQU1JQyIKICBdLAogICJDZi1SYXkiOiBbCiAgICAiODRlOWRkNjhhODlmNjkzZC1GUkEiCiAgXSwKICAiQ29udGVudC1UeXBlIjogWwogICAgImFwcGxpY2F0aW9uL2pzb24iCiAgXSwKICAiRGF0ZSI6IFsKICAgICJUaHUsIDAxIEZlYiAyMDI0IDExOjMwOjUyIEdNVCIKICBdLAogICJOZWwiOiBbCiAgICAie1wic3VjY2Vzc19mcmFjdGlvblwiOjAsXCJyZXBvcnRfdG9cIjpcImNmLW5lbFwiLFwibWF4X2FnZVwiOjYwNDgwMH0iCiAgXSwKICAiUmVmZXJyZXItUG9saWN5IjogWwogICAgInN0cmljdC1vcmlnaW4td2hlbi1jcm9zcy1vcmlnaW4iCiAgXSwKICAiUmVwb3J0LVRvIjogWwogICAgIntcImVuZHBvaW50c1wiOlt7XCJ1cmxcIjpcImh0dHBzOlxcL1xcL2EubmVsLmNsb3VkZmxhcmUuY29tXFwvcmVwb3J0XFwvdjM/cz14NTRlaTdoTDdvUFRjNDFpNWpJUENsZTlkZ2NObGEzM0V5T2VrbVg0a0xKWlREZjRWMWVac2U5UnRncERlVlZyRzdiYXprVXkyM3ZRcHlYbG5GSGVjOUlKck1HVSUyRkZHcjNYJTJCbENHUk5ydzFHTVQ2djBsOWJlYmxoR216MmZpRTRidzFLaVY0MGR4MEJNam9TXCJ9XSxcImdyb3VwXCI6XCJjZi1uZWxcIixcIm1heF9hZ2VcIjo2MDQ4MDB9IgogIF0sCiAgIlJlcXVlc3QtSWQiOiBbCiAgICAiMTY4MmQwMjUwNDk0Y2U3NTI4NDU3MjVlODUwOTRlZjMiCiAgXSwKICAiU2VydmVyIjogWwogICAgImNsb3VkZmxhcmUiCiAgXQp9",
                "request_url": "https://api.hitbtc.com/api/2/public/ticker?symbols=ADAUSD",
                "request_timestamp": "2024-02-01T11:30:52Z",
                "collector": "hitbtc.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
        ],
        "data_points": ["0.4898", "0.49", "0.489679", "0.49067", "0.4903278"],
        "calculated_value": "0.49",
        "feed": "ADA-USD",
        "identity": {
            "node_id": "7f846caa-fcf7-4d9f-9f4e-3246fcce5378",
            "location": {
                "ip": "37.4.251.132",
                "city": "Leipzig",
                "region": "Saxony",
                "country": "DE",
                "loc": "51.3396,12.3713",
                "org": "AS31334 Vodafone Deutschland GmbH",
                "postal": "04103",
                "timezone": "Europe/Berlin",
                "readme": "https://ipinfo.io/",
            },
            "initialization": "2024-02-01T10:22:38Z",
            "validator_web_socket": "ws://",
        },
        "content_signature": "2c6f2967b9546cb969921b2c02285800a07eefffd02ccb7aad8a454b7271f0d6",
        "errors": None,
    },
    "node_id": "7f846caa-fcf7-4d9f-9f4e-3246fcce5378",
    "validation_timestamp": "2024-02-01T11:30:53Z",
}


node_2 = {
    "message": {
        "timestamp": "2024-02-01T11:30:53Z",
        "raw": [
            {
                "response": "ewogICJDYWNoZS1Db250cm9sIjogWwogICAgIm1heC1hZ2U9MSwgcHVibGljIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uIgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo1MiBHTVQiCiAgXSwKICAiRXRhZyI6IFsKICAgICJcIjI3NTc3MjI1MzFcIiIKICBdLAogICJFeHBpcmVzIjogWwogICAgIlRodSwgMDEgRmViIDIwMjQgMTE6MzA6NTMgR01UIgogIF0sCiAgIkxhc3QtTW9kaWZpZWQiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo1MCBHTVQiCiAgXSwKICAiU2V0LUNvb2tpZSI6IFsKICAgICJubGJpXzk5MDI1PW9YY0RIejVyRWp0YXhiYWY1UTEyZUFBQUFBQjl1TGMxSlNnZ2EzTXFGM1QySUwxbjsgcGF0aD0vOyBEb21haW49LmJpdHN0YW1wLm5ldCIsCiAgICAidmlzaWRfaW5jYXBfOTkwMjU9eVUzbklxYlhUUU9vRU5pbUpVK3Q0dWFBdTJVQUFBQUFRVUlQQUFBQUFBQWY0WUVuazJIRzhjbnpsd1JIZzdxcjsgZXhwaXJlcz1GcmksIDMxIEphbiAyMDI1IDAwOjM5OjAzIEdNVDsgSHR0cE9ubHk7IHBhdGg9LzsgRG9tYWluPS5iaXRzdGFtcC5uZXQiLAogICAgImluY2FwX3Nlc180NzJfOTkwMjU9LzJWK1BYU3pXQ0pONkFLYkV1T01CdXlBdTJVQUFBQUFOWGVVNm1mTnJOS2hlR2MwMUJldDRnPT07IHBhdGg9LzsgRG9tYWluPS5iaXRzdGFtcC5uZXQiCiAgXSwKICAiWC1DZG4iOiBbCiAgICAiSW1wZXJ2YSIKICBdLAogICJYLUlpbmZvIjogWwogICAgIjAtMTgyNDI0OC0xODE5NDgyIDJWTk4gUlQoMTcwNjc4NzA1MjQ2NCA4NykgcSgwIDAgMCAwKSByKDAgMCkiCiAgXQp9",
                "request_url": "https://www.bitstamp.net/api/v2/ticker/adausd",
                "request_timestamp": "2024-02-01T11:30:52Z",
                "collector": "bitstamp.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
            {
                "response": "ewogICJBY2NlcHQtUmFuZ2VzIjogWwogICAgImJ5dGVzIgogIF0sCiAgIkFjY2Vzcy1Db250cm9sLUFsbG93LUhlYWRlcnMiOiBbCiAgICAiQ29udGVudC1UeXBlLCBBY2NlcHQsIGNiLXNlc3Npb24sIGNiLWZwLCBjYi1mb3JtLWZhY3RvciIKICBdLAogICJBY2Nlc3MtQ29udHJvbC1BbGxvdy1NZXRob2RzIjogWwogICAgIkdFVCxQT1NULERFTEVURSxQVVQiCiAgXSwKICAiQWNjZXNzLUNvbnRyb2wtQWxsb3ctT3JpZ2luIjogWwogICAgIioiCiAgXSwKICAiQWNjZXNzLUNvbnRyb2wtRXhwb3NlLUhlYWRlcnMiOiBbCiAgICAiY2ItYmVmb3JlLCBjYi1hZnRlciwgY2ItZ2RwciIKICBdLAogICJBY2Nlc3MtQ29udHJvbC1NYXgtQWdlIjogWwogICAgIjcyMDAiCiAgXSwKICAiQ2FjaGUtQ29udHJvbCI6IFsKICAgICJwdWJsaWMsIG1heC1hZ2U9MSwgbXVzdC1yZXZhbGlkYXRlIgogIF0sCiAgIkNmLUNhY2hlLVN0YXR1cyI6IFsKICAgICJISVQiCiAgXSwKICAiQ2YtUmF5IjogWwogICAgIjg0ZTlkZDY4YmM2YzI2ODEtVFhMIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uOyBjaGFyc2V0PXV0Zi04IgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo1MyBHTVQiCiAgXSwKICAiRXRhZyI6IFsKICAgICJXL1wiODUtc3ZjTnN1QWs2N2lES1RIZ2hWN1BncG1XZTl3XCIiCiAgXSwKICAiU2VydmVyIjogWwogICAgImNsb3VkZmxhcmUiCiAgXSwKICAiU2V0LUNvb2tpZSI6IFsKICAgICJfX2NmX2JtPUpUUGhiNGl6empYTXBsRDU5WDNaZXo4QjNGMXFSTFZUSUYzM3M3TkFxLmctMTcwNjc4NzA1My0xLUFReUNoa2VlakwzeXpoUHlHQStleHJTMXNISTdVNGdNaERUcFhBNERwRUI0NFYzZlFvWkFCeGNONzdja2xhN3BaTURNcGdDL1dMSzBEM3RTSFc1Q3pxcz07IHBhdGg9LzsgZXhwaXJlcz1UaHUsIDAxLUZlYi0yNCAxMjowMDo1MyBHTVQ7IGRvbWFpbj0ucHJvLmNvaW5iYXNlLmNvbTsgSHR0cE9ubHk7IFNlY3VyZTsgU2FtZVNpdGU9Tm9uZSIKICBdLAogICJTdHJpY3QtVHJhbnNwb3J0LVNlY3VyaXR5IjogWwogICAgIm1heC1hZ2U9MTU1NTIwMDA7IGluY2x1ZGVTdWJEb21haW5zIgogIF0sCiAgIlZhcnkiOiBbCiAgICAiQWNjZXB0LUVuY29kaW5nIgogIF0sCiAgIlgtQ29udGVudC1UeXBlLU9wdGlvbnMiOiBbCiAgICAibm9zbmlmZiIKICBdLAogICJYLURucy1QcmVmZXRjaC1Db250cm9sIjogWwogICAgIm9mZiIKICBdLAogICJYLURvd25sb2FkLU9wdGlvbnMiOiBbCiAgICAibm9vcGVuIgogIF0sCiAgIlgtRnJhbWUtT3B0aW9ucyI6IFsKICAgICJTQU1FT1JJR0lOIgogIF0sCiAgIlgtWHNzLVByb3RlY3Rpb24iOiBbCiAgICAiMTsgbW9kZT1ibG9jayIKICBdCn0=",
                "request_url": "https://api.pro.coinbase.com/products/ADA-USD/ticker",
                "request_timestamp": "2024-02-01T11:30:36Z",
                "collector": "coinbase.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
            {
                "response": "ewogICJBY2Nlc3MtQ29udHJvbC1FeHBvc2UtSGVhZGVycyI6IFsKICAgICJ4LXRyYWNlLWlkIgogIF0sCiAgIkNhY2hlLUNvbnRyb2wiOiBbCiAgICAibWF4LWFnZT0xLCBwdWJsaWMiCiAgXSwKICAiQ2YtQ2FjaGUtU3RhdHVzIjogWwogICAgIkVYUElSRUQiCiAgXSwKICAiQ2YtUmF5IjogWwogICAgIjg0ZTlkZDY4Y2NkMzM0NzktV0FXIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uIgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo1MyBHTVQiCiAgXSwKICAiTGFzdC1Nb2RpZmllZCI6IFsKICAgICJUaHUsIDAxIEZlYiAyMDI0IDExOjMwOjQ2IEdNVCIKICBdLAogICJReHBzNHV2Ny1QYWQiOiBbCiAgICAiN0ZMRFVvTkdTTCNCeVguUFYtRlkrd1JCbDUqLnRhbjZ6ayIKICBdLAogICJSZWZlcnJlci1Qb2xpY3kiOiBbCiAgICAic3RyaWN0LW9yaWdpbi13aGVuLWNyb3NzLW9yaWdpbiIKICBdLAogICJTZXJ2ZXIiOiBbCiAgICAiY2xvdWRmbGFyZSIKICBdLAogICJTZXQtQ29va2llIjogWwogICAgIl9fY2ZfYm09WnJyU19YMTVqckRsZ3RDZzVmT2lIaXJyd1F0bEtLTTBRbHk0SmNtZW5RVS0xNzA2Nzg3MDUzLTEtQWJaTFR6OFQrK3UrZ2Nnb2tvZHcxQjY1UFFqc1pqQlpJQ0MrbFRQME94RnBWYmF2SE5jb1Q2T2RkZERkbm9BRExFTm5xS1JGQUNTVkFBdVhXNk4xOHRzPTsgcGF0aD0vOyBleHBpcmVzPVRodSwgMDEtRmViLTI0IDEyOjAwOjUzIEdNVDsgZG9tYWluPS5rcmFrZW4uY29tOyBIdHRwT25seTsgU2VjdXJlOyBTYW1lU2l0ZT1Ob25lIiwKICAgICJfX2NmcnVpZD01ZTM3MjM2Y2FhZTJjNzU4YzA1YTNkOWFkNzYyM2I1MTVhN2ZjMDgzLTE3MDY3ODcwNTM7IHBhdGg9LzsgZG9tYWluPS5rcmFrZW4uY29tOyBIdHRwT25seTsgU2VjdXJlOyBTYW1lU2l0ZT1Ob25lIgogIF0sCiAgIlN0cmljdC1UcmFuc3BvcnQtU2VjdXJpdHkiOiBbCiAgICAibWF4LWFnZT0zMTUzNjAwMDsgaW5jbHVkZVN1YkRvbWFpbnM7IHByZWxvYWQiCiAgXSwKICAiVmFyeSI6IFsKICAgICJvcmlnaW4sIEFjY2VwdC1FbmNvZGluZyIKICBdLAogICJYLUNvbnRlbnQtVHlwZS1PcHRpb25zIjogWwogICAgIm5vc25pZmYiCiAgXSwKICAiWC1Qcm94eSI6IFsKICAgICJnYXRld2F5IgogIF0sCiAgIlgtVHJhY2UtSWQiOiBbCiAgICAiMGFiMGI5ZWYwMThkNjQ2ZjlkZTMwMDJiNjYzNDc3MTgiCiAgXQp9",
                "request_url": "https://api.kraken.com/0/public/Ticker?pair=ADA/USD",
                "request_timestamp": "2024-02-01T11:30:53Z",
                "collector": "kraken.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
            {
                "response": "ewogICJBZ2UiOiBbCiAgICAiNiIKICBdLAogICJDZi1DYWNoZS1TdGF0dXMiOiBbCiAgICAiSElUIgogIF0sCiAgIkNmLVJheSI6IFsKICAgICI4NGU5ZGQ2OGVkZjhiZmI5LVdBVyIKICBdLAogICJDb250ZW50LVR5cGUiOiBbCiAgICAiYXBwbGljYXRpb24vanNvbjsgY2hhcnNldD11dGYtOCIKICBdLAogICJEYXRlIjogWwogICAgIlRodSwgMDEgRmViIDIwMjQgMTE6MzA6NTIgR01UIgogIF0sCiAgIkxhc3QtTW9kaWZpZWQiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo0NiBHTVQiCiAgXSwKICAiUmVmZXJyZXItUG9saWN5IjogWwogICAgInNhbWUtb3JpZ2luIgogIF0sCiAgIlNlcnZlciI6IFsKICAgICJjbG91ZGZsYXJlIgogIF0sCiAgIlN0cmljdC1UcmFuc3BvcnQtU2VjdXJpdHkiOiBbCiAgICAibWF4LWFnZT0zMTUzNjAwMDsgaW5jbHVkZVN1YmRvbWFpbnM7IgogIF0sCiAgIlZhcnkiOiBbCiAgICAiQWNjZXB0LUVuY29kaW5nIgogIF0sCiAgIlgtQ29udGVudC1UeXBlLU9wdGlvbnMiOiBbCiAgICAibm9zbmlmZiIKICBdLAogICJYLURvd25sb2FkLU9wdGlvbnMiOiBbCiAgICAibm9vcGVuIgogIF0sCiAgIlgtRnJhbWUtT3B0aW9ucyI6IFsKICAgICJzYW1lb3JpZ2luIgogIF0sCiAgIlgtUGVybWl0dGVkLUNyb3NzLURvbWFpbi1Qb2xpY2llcyI6IFsKICAgICJub25lIgogIF0sCiAgIlgtWHNzLVByb3RlY3Rpb24iOiBbCiAgICAiMTsgbW9kZT1ibG9jayIKICBdCn0=",
                "request_url": "https://api-pub.bitfinex.com/v2/tickers?symbols=tADAUSD",
                "request_timestamp": "2024-02-01T11:30:53Z",
                "collector": "bitfinex_simple.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
            {
                "response": "ewogICJDZi1DYWNoZS1TdGF0dXMiOiBbCiAgICAiRFlOQU1JQyIKICBdLAogICJDZi1SYXkiOiBbCiAgICAiODRlOWRkNjhhODlmNjkzZC1GUkEiCiAgXSwKICAiQ29udGVudC1UeXBlIjogWwogICAgImFwcGxpY2F0aW9uL2pzb24iCiAgXSwKICAiRGF0ZSI6IFsKICAgICJUaHUsIDAxIEZlYiAyMDI0IDExOjMwOjUyIEdNVCIKICBdLAogICJOZWwiOiBbCiAgICAie1wic3VjY2Vzc19mcmFjdGlvblwiOjAsXCJyZXBvcnRfdG9cIjpcImNmLW5lbFwiLFwibWF4X2FnZVwiOjYwNDgwMH0iCiAgXSwKICAiUmVmZXJyZXItUG9saWN5IjogWwogICAgInN0cmljdC1vcmlnaW4td2hlbi1jcm9zcy1vcmlnaW4iCiAgXSwKICAiUmVwb3J0LVRvIjogWwogICAgIntcImVuZHBvaW50c1wiOlt7XCJ1cmxcIjpcImh0dHBzOlxcL1xcL2EubmVsLmNsb3VkZmxhcmUuY29tXFwvcmVwb3J0XFwvdjM/cz14NTRlaTdoTDdvUFRjNDFpNWpJUENsZTlkZ2NObGEzM0V5T2VrbVg0a0xKWlREZjRWMWVac2U5UnRncERlVlZyRzdiYXprVXkyM3ZRcHlYbG5GSGVjOUlKck1HVSUyRkZHcjNYJTJCbENHUk5ydzFHTVQ2djBsOWJlYmxoR216MmZpRTRidzFLaVY0MGR4MEJNam9TXCJ9XSxcImdyb3VwXCI6XCJjZi1uZWxcIixcIm1heF9hZ2VcIjo2MDQ4MDB9IgogIF0sCiAgIlJlcXVlc3QtSWQiOiBbCiAgICAiMTY4MmQwMjUwNDk0Y2U3NTI4NDU3MjVlODUwOTRlZjMiCiAgXSwKICAiU2VydmVyIjogWwogICAgImNsb3VkZmxhcmUiCiAgXQp9",
                "request_url": "https://api.hitbtc.com/api/2/public/ticker?symbols=ADAUSD",
                "request_timestamp": "2024-02-01T11:30:52Z",
                "collector": "hitbtc.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
        ],
        "data_points": ["0.4898", "0.49", "0.489679", "0.49067", "0.4903278"],
        "calculated_value": "0.49",
        "feed": "ADA-USD",
        "identity": {
            "node_id": "6af99996-e737-4594-bd2f-48f2f069c630",
            "location": {
                "ip": "37.4.251.132",
                "city": "Leipzig",
                "region": "Saxony",
                "country": "DE",
                "loc": "51.3396,12.3713",
                "org": "AS31334 Vodafone Deutschland GmbH",
                "postal": "04103",
                "timezone": "Europe/Berlin",
                "readme": "https://ipinfo.io/",
            },
            "initialization": "2024-02-01T10:22:38Z",
            "validator_web_socket": "ws://",
        },
        "content_signature": "2c6f2967b9546cb969921b2c02285800a07eefffd02ccb7aad8a454b7271f0d6",
        "errors": [],
    },
    "node_id": "6af99996-e737-4594-bd2f-48f2f069c630",
    "validation_timestamp": "2024-02-01T11:30:53Z",
}


node_3 = {
    "message": {
        "timestamp": "2024-02-01T11:30:53Z",
        "raw": [
            {
                "response": "ewogICJDYWNoZS1Db250cm9sIjogWwogICAgIm1heC1hZ2U9MSwgcHVibGljIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uIgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo1MiBHTVQiCiAgXSwKICAiRXRhZyI6IFsKICAgICJcIjI3NTc3MjI1MzFcIiIKICBdLAogICJFeHBpcmVzIjogWwogICAgIlRodSwgMDEgRmViIDIwMjQgMTE6MzA6NTMgR01UIgogIF0sCiAgIkxhc3QtTW9kaWZpZWQiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo1MCBHTVQiCiAgXSwKICAiU2V0LUNvb2tpZSI6IFsKICAgICJubGJpXzk5MDI1PW9YY0RIejVyRWp0YXhiYWY1UTEyZUFBQUFBQjl1TGMxSlNnZ2EzTXFGM1QySUwxbjsgcGF0aD0vOyBEb21haW49LmJpdHN0YW1wLm5ldCIsCiAgICAidmlzaWRfaW5jYXBfOTkwMjU9eVUzbklxYlhUUU9vRU5pbUpVK3Q0dWFBdTJVQUFBQUFRVUlQQUFBQUFBQWY0WUVuazJIRzhjbnpsd1JIZzdxcjsgZXhwaXJlcz1GcmksIDMxIEphbiAyMDI1IDAwOjM5OjAzIEdNVDsgSHR0cE9ubHk7IHBhdGg9LzsgRG9tYWluPS5iaXRzdGFtcC5uZXQiLAogICAgImluY2FwX3Nlc180NzJfOTkwMjU9LzJWK1BYU3pXQ0pONkFLYkV1T01CdXlBdTJVQUFBQUFOWGVVNm1mTnJOS2hlR2MwMUJldDRnPT07IHBhdGg9LzsgRG9tYWluPS5iaXRzdGFtcC5uZXQiCiAgXSwKICAiWC1DZG4iOiBbCiAgICAiSW1wZXJ2YSIKICBdLAogICJYLUlpbmZvIjogWwogICAgIjAtMTgyNDI0OC0xODE5NDgyIDJWTk4gUlQoMTcwNjc4NzA1MjQ2NCA4NykgcSgwIDAgMCAwKSByKDAgMCkiCiAgXQp9",
                "request_url": "https://www.bitstamp.net/api/v2/ticker/adausd",
                "request_timestamp": "2024-02-01T11:30:52Z",
                "collector": "bitstamp.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
            {
                "response": "ewogICJBY2NlcHQtUmFuZ2VzIjogWwogICAgImJ5dGVzIgogIF0sCiAgIkFjY2Vzcy1Db250cm9sLUFsbG93LUhlYWRlcnMiOiBbCiAgICAiQ29udGVudC1UeXBlLCBBY2NlcHQsIGNiLXNlc3Npb24sIGNiLWZwLCBjYi1mb3JtLWZhY3RvciIKICBdLAogICJBY2Nlc3MtQ29udHJvbC1BbGxvdy1NZXRob2RzIjogWwogICAgIkdFVCxQT1NULERFTEVURSxQVVQiCiAgXSwKICAiQWNjZXNzLUNvbnRyb2wtQWxsb3ctT3JpZ2luIjogWwogICAgIioiCiAgXSwKICAiQWNjZXNzLUNvbnRyb2wtRXhwb3NlLUhlYWRlcnMiOiBbCiAgICAiY2ItYmVmb3JlLCBjYi1hZnRlciwgY2ItZ2RwciIKICBdLAogICJBY2Nlc3MtQ29udHJvbC1NYXgtQWdlIjogWwogICAgIjcyMDAiCiAgXSwKICAiQ2FjaGUtQ29udHJvbCI6IFsKICAgICJwdWJsaWMsIG1heC1hZ2U9MSwgbXVzdC1yZXZhbGlkYXRlIgogIF0sCiAgIkNmLUNhY2hlLVN0YXR1cyI6IFsKICAgICJISVQiCiAgXSwKICAiQ2YtUmF5IjogWwogICAgIjg0ZTlkZDY4YmM2YzI2ODEtVFhMIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uOyBjaGFyc2V0PXV0Zi04IgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo1MyBHTVQiCiAgXSwKICAiRXRhZyI6IFsKICAgICJXL1wiODUtc3ZjTnN1QWs2N2lES1RIZ2hWN1BncG1XZTl3XCIiCiAgXSwKICAiU2VydmVyIjogWwogICAgImNsb3VkZmxhcmUiCiAgXSwKICAiU2V0LUNvb2tpZSI6IFsKICAgICJfX2NmX2JtPUpUUGhiNGl6empYTXBsRDU5WDNaZXo4QjNGMXFSTFZUSUYzM3M3TkFxLmctMTcwNjc4NzA1My0xLUFReUNoa2VlakwzeXpoUHlHQStleHJTMXNISTdVNGdNaERUcFhBNERwRUI0NFYzZlFvWkFCeGNONzdja2xhN3BaTURNcGdDL1dMSzBEM3RTSFc1Q3pxcz07IHBhdGg9LzsgZXhwaXJlcz1UaHUsIDAxLUZlYi0yNCAxMjowMDo1MyBHTVQ7IGRvbWFpbj0ucHJvLmNvaW5iYXNlLmNvbTsgSHR0cE9ubHk7IFNlY3VyZTsgU2FtZVNpdGU9Tm9uZSIKICBdLAogICJTdHJpY3QtVHJhbnNwb3J0LVNlY3VyaXR5IjogWwogICAgIm1heC1hZ2U9MTU1NTIwMDA7IGluY2x1ZGVTdWJEb21haW5zIgogIF0sCiAgIlZhcnkiOiBbCiAgICAiQWNjZXB0LUVuY29kaW5nIgogIF0sCiAgIlgtQ29udGVudC1UeXBlLU9wdGlvbnMiOiBbCiAgICAibm9zbmlmZiIKICBdLAogICJYLURucy1QcmVmZXRjaC1Db250cm9sIjogWwogICAgIm9mZiIKICBdLAogICJYLURvd25sb2FkLU9wdGlvbnMiOiBbCiAgICAibm9vcGVuIgogIF0sCiAgIlgtRnJhbWUtT3B0aW9ucyI6IFsKICAgICJTQU1FT1JJR0lOIgogIF0sCiAgIlgtWHNzLVByb3RlY3Rpb24iOiBbCiAgICAiMTsgbW9kZT1ibG9jayIKICBdCn0=",
                "request_url": "https://api.pro.coinbase.com/products/ADA-USD/ticker",
                "request_timestamp": "2024-02-01T11:30:36Z",
                "collector": "coinbase.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
            {
                "response": "ewogICJBY2Nlc3MtQ29udHJvbC1FeHBvc2UtSGVhZGVycyI6IFsKICAgICJ4LXRyYWNlLWlkIgogIF0sCiAgIkNhY2hlLUNvbnRyb2wiOiBbCiAgICAibWF4LWFnZT0xLCBwdWJsaWMiCiAgXSwKICAiQ2YtQ2FjaGUtU3RhdHVzIjogWwogICAgIkVYUElSRUQiCiAgXSwKICAiQ2YtUmF5IjogWwogICAgIjg0ZTlkZDY4Y2NkMzM0NzktV0FXIgogIF0sCiAgIkNvbnRlbnQtVHlwZSI6IFsKICAgICJhcHBsaWNhdGlvbi9qc29uIgogIF0sCiAgIkRhdGUiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo1MyBHTVQiCiAgXSwKICAiTGFzdC1Nb2RpZmllZCI6IFsKICAgICJUaHUsIDAxIEZlYiAyMDI0IDExOjMwOjQ2IEdNVCIKICBdLAogICJReHBzNHV2Ny1QYWQiOiBbCiAgICAiN0ZMRFVvTkdTTCNCeVguUFYtRlkrd1JCbDUqLnRhbjZ6ayIKICBdLAogICJSZWZlcnJlci1Qb2xpY3kiOiBbCiAgICAic3RyaWN0LW9yaWdpbi13aGVuLWNyb3NzLW9yaWdpbiIKICBdLAogICJTZXJ2ZXIiOiBbCiAgICAiY2xvdWRmbGFyZSIKICBdLAogICJTZXQtQ29va2llIjogWwogICAgIl9fY2ZfYm09WnJyU19YMTVqckRsZ3RDZzVmT2lIaXJyd1F0bEtLTTBRbHk0SmNtZW5RVS0xNzA2Nzg3MDUzLTEtQWJaTFR6OFQrK3UrZ2Nnb2tvZHcxQjY1UFFqc1pqQlpJQ0MrbFRQME94RnBWYmF2SE5jb1Q2T2RkZERkbm9BRExFTm5xS1JGQUNTVkFBdVhXNk4xOHRzPTsgcGF0aD0vOyBleHBpcmVzPVRodSwgMDEtRmViLTI0IDEyOjAwOjUzIEdNVDsgZG9tYWluPS5rcmFrZW4uY29tOyBIdHRwT25seTsgU2VjdXJlOyBTYW1lU2l0ZT1Ob25lIiwKICAgICJfX2NmcnVpZD01ZTM3MjM2Y2FhZTJjNzU4YzA1YTNkOWFkNzYyM2I1MTVhN2ZjMDgzLTE3MDY3ODcwNTM7IHBhdGg9LzsgZG9tYWluPS5rcmFrZW4uY29tOyBIdHRwT25seTsgU2VjdXJlOyBTYW1lU2l0ZT1Ob25lIgogIF0sCiAgIlN0cmljdC1UcmFuc3BvcnQtU2VjdXJpdHkiOiBbCiAgICAibWF4LWFnZT0zMTUzNjAwMDsgaW5jbHVkZVN1YkRvbWFpbnM7IHByZWxvYWQiCiAgXSwKICAiVmFyeSI6IFsKICAgICJvcmlnaW4sIEFjY2VwdC1FbmNvZGluZyIKICBdLAogICJYLUNvbnRlbnQtVHlwZS1PcHRpb25zIjogWwogICAgIm5vc25pZmYiCiAgXSwKICAiWC1Qcm94eSI6IFsKICAgICJnYXRld2F5IgogIF0sCiAgIlgtVHJhY2UtSWQiOiBbCiAgICAiMGFiMGI5ZWYwMThkNjQ2ZjlkZTMwMDJiNjYzNDc3MTgiCiAgXQp9",
                "request_url": "https://api.kraken.com/0/public/Ticker?pair=ADA/USD",
                "request_timestamp": "2024-02-01T11:30:53Z",
                "collector": "kraken.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
            {
                "response": "ewogICJBZ2UiOiBbCiAgICAiNiIKICBdLAogICJDZi1DYWNoZS1TdGF0dXMiOiBbCiAgICAiSElUIgogIF0sCiAgIkNmLVJheSI6IFsKICAgICI4NGU5ZGQ2OGVkZjhiZmI5LVdBVyIKICBdLAogICJDb250ZW50LVR5cGUiOiBbCiAgICAiYXBwbGljYXRpb24vanNvbjsgY2hhcnNldD11dGYtOCIKICBdLAogICJEYXRlIjogWwogICAgIlRodSwgMDEgRmViIDIwMjQgMTE6MzA6NTIgR01UIgogIF0sCiAgIkxhc3QtTW9kaWZpZWQiOiBbCiAgICAiVGh1LCAwMSBGZWIgMjAyNCAxMTozMDo0NiBHTVQiCiAgXSwKICAiUmVmZXJyZXItUG9saWN5IjogWwogICAgInNhbWUtb3JpZ2luIgogIF0sCiAgIlNlcnZlciI6IFsKICAgICJjbG91ZGZsYXJlIgogIF0sCiAgIlN0cmljdC1UcmFuc3BvcnQtU2VjdXJpdHkiOiBbCiAgICAibWF4LWFnZT0zMTUzNjAwMDsgaW5jbHVkZVN1YmRvbWFpbnM7IgogIF0sCiAgIlZhcnkiOiBbCiAgICAiQWNjZXB0LUVuY29kaW5nIgogIF0sCiAgIlgtQ29udGVudC1UeXBlLU9wdGlvbnMiOiBbCiAgICAibm9zbmlmZiIKICBdLAogICJYLURvd25sb2FkLU9wdGlvbnMiOiBbCiAgICAibm9vcGVuIgogIF0sCiAgIlgtRnJhbWUtT3B0aW9ucyI6IFsKICAgICJzYW1lb3JpZ2luIgogIF0sCiAgIlgtUGVybWl0dGVkLUNyb3NzLURvbWFpbi1Qb2xpY2llcyI6IFsKICAgICJub25lIgogIF0sCiAgIlgtWHNzLVByb3RlY3Rpb24iOiBbCiAgICAiMTsgbW9kZT1ibG9jayIKICBdCn0=",
                "request_url": "https://api-pub.bitfinex.com/v2/tickers?symbols=tADAUSD",
                "request_timestamp": "2024-02-01T11:30:53Z",
                "collector": "bitfinex_simple.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
            {
                "response": "ewogICJDZi1DYWNoZS1TdGF0dXMiOiBbCiAgICAiRFlOQU1JQyIKICBdLAogICJDZi1SYXkiOiBbCiAgICAiODRlOWRkNjhhODlmNjkzZC1GUkEiCiAgXSwKICAiQ29udGVudC1UeXBlIjogWwogICAgImFwcGxpY2F0aW9uL2pzb24iCiAgXSwKICAiRGF0ZSI6IFsKICAgICJUaHUsIDAxIEZlYiAyMDI0IDExOjMwOjUyIEdNVCIKICBdLAogICJOZWwiOiBbCiAgICAie1wic3VjY2Vzc19mcmFjdGlvblwiOjAsXCJyZXBvcnRfdG9cIjpcImNmLW5lbFwiLFwibWF4X2FnZVwiOjYwNDgwMH0iCiAgXSwKICAiUmVmZXJyZXItUG9saWN5IjogWwogICAgInN0cmljdC1vcmlnaW4td2hlbi1jcm9zcy1vcmlnaW4iCiAgXSwKICAiUmVwb3J0LVRvIjogWwogICAgIntcImVuZHBvaW50c1wiOlt7XCJ1cmxcIjpcImh0dHBzOlxcL1xcL2EubmVsLmNsb3VkZmxhcmUuY29tXFwvcmVwb3J0XFwvdjM/cz14NTRlaTdoTDdvUFRjNDFpNWpJUENsZTlkZ2NObGEzM0V5T2VrbVg0a0xKWlREZjRWMWVac2U5UnRncERlVlZyRzdiYXprVXkyM3ZRcHlYbG5GSGVjOUlKck1HVSUyRkZHcjNYJTJCbENHUk5ydzFHTVQ2djBsOWJlYmxoR216MmZpRTRidzFLaVY0MGR4MEJNam9TXCJ9XSxcImdyb3VwXCI6XCJjZi1uZWxcIixcIm1heF9hZ2VcIjo2MDQ4MDB9IgogIF0sCiAgIlJlcXVlc3QtSWQiOiBbCiAgICAiMTY4MmQwMjUwNDk0Y2U3NTI4NDU3MjVlODUwOTRlZjMiCiAgXSwKICAiU2VydmVyIjogWwogICAgImNsb3VkZmxhcmUiCiAgXQp9",
                "request_url": "https://api.hitbtc.com/api/2/public/ticker?symbols=ADAUSD",
                "request_timestamp": "2024-02-01T11:30:52Z",
                "collector": "hitbtc.tick_generic_jq.0.0.1-rc.1.9f7bf6c55e8ba21c0320447c364150afddee83e0",
                "error": "",
            },
        ],
        "data_points": ["0.4898", "0.49", "0.489679", "0.49067", "0.4903278"],
        "calculated_value": "0.49",
        "feed": "ADA-USD",
        "identity": {
            "node_id": "595b6b28-db0f-4a71-a9b5-cba2c361ff16",
            "location": {
                "ip": "37.4.251.132",
                "city": "Leipzig",
                "region": "Saxony",
                "country": "DE",
                "loc": "51.3396,12.3713",
                "org": "AS31334 Vodafone Deutschland GmbH",
                "postal": "04103",
                "timezone": "Europe/Berlin",
                "readme": "https://ipinfo.io/",
            },
            "initialization": "2024-02-01T10:22:38Z",
            "validator_web_socket": "ws://",
        },
        "content_signature": "2c6f2967b9546cb969921b2c02285800a07eefffd02ccb7aad8a454b7271f0d6",
        "errors": None,
    },
    "node_id": "595b6b28-db0f-4a71-a9b5-cba2c361ff16",
    "validation_timestamp": "2024-02-01T11:30:53Z",
}

ARBITRARY_VALIDATOR_TEST_SERVER: Final[str] = "ws://orcfax-validator"

VALIDATION_ENDPOINT: Final[str] = "/ws/validate/ADA-USD/"
DATUM_ENDPOINT: Final[str] = "/ws/datum/ee4eed14-ffc2-11ed-9f67-67fb68ae3988/"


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


@pytest.mark.asyncio
async def test_basic_connection_failure():
    """Provides a basic test to make sure that we can connect to the
    websocket. The response will be a validation failure because we
    haven't sent a valid message.

    At time of writing the error looks as follows:

    ```text
        message.MessageDataCEX.timestamp
        Field required [type=missing, input_value={}, input_type=dict]
            For further information visit https://errors.pydantic.dev/2.7/v/missing
        message.raw
        Field required [type=missing, input_value={}, input_type=dict]
            For further information visit https://errors.pydantic.dev/2.7/v/missing
        message.data_points
        Field required [type=missing, input_value={}, input_type=dict]
            For further information visit https://errors.pydantic.dev/2.7/v/missing
        message.calculated_value
        Field required [type=missing, input_value={}, input_type=dict]
            For further information visit https://errors.pydantic.dev/2.7/v/missing
        message.feed
        Field required [type=missing, input_value={}, input_type=dict]
            For further information visit https://errors.pydantic.dev/2.7/v/missing
        message.identity
        Field required [type=missing, input_value={}, input_type=dict]
            For further information visit https://errors.pydantic.dev/2.7/v/missing
        message.content_signature
        Field required [type=missing, input_value={}, input_type=dict]
            For further information visit https://errors.pydantic.dev/2.7/v/missing' from node, data
    ```
    """

    errors = [
        "message.MessageDataCEX.timestamp",
        "message.MessageDataCEX.raw",
        "message.MessageDataCEX.data_points",
        "message.MessageDataCEX.calculated_value",
        "message.MessageDataCEX.feed",
        "message.MessageDataCEX.identity",
        "message.MessageDataCEX.content_signature",
    ]

    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as collector_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}/ws/node/12345/",
            collector_client,
        ) as websocket:
            await websocket.send_json({"message": {}})
            resp = await websocket.receive()
            text = resp.data
            assert "ERROR" in text
            assert "validation errors" in text
            for err in errors:
                assert err in text


def create_database(ctx: contextvars.Context):
    """Create database for storing test data."""
    try:
        pathlib.Path(ctx[config.CTX_DATABASE]).unlink()
    except FileNotFoundError:
        pass
    connection = sqlite.Connection(ctx[config.CTX_DATABASE])
    database_initialization.create_database(connection)
    database_initialization._enable_best_practice(connection)


@pytest.mark.asyncio
async def test_connection_success():
    """Test the transmission of a valid message."""
    assert not pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(app.state.ctx)
    assert pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as collector_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}/ws/node/12345/",
            collector_client,
        ) as websocket:
            await websocket.send_json(node_1)
            resp = await websocket.receive()
            text = resp.data
            assert "OK" in text


@time_machine.travel(datetime.datetime(2012, 1, 15, 12, 30, 00, tzinfo=timezone.utc))
@pytest.mark.asyncio
async def test_store_and_validate_failure(mocker, tmp_path):
    """Store and validate node data.

    Test data is not patched to be current enough to validate and
    so should should fail validation.
    """
    assert not pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(app.state.ctx)
    assert pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    mocker.patch("tempfile.gettempdir", return_value=str(tmp_path))
    nodes = fetch_data()
    node_requests = [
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
    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as validation_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}{VALIDATION_ENDPOINT}",
            validation_client,
        ) as validation_websocket:
            await validation_websocket.send_json({"test": "test"})
            resp = await validation_websocket.receive()
            text = resp.data
            assert (
                "validation response is: 'None' likely no feeds are available" in text
            )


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
    for data in [node_1, node_2, node_3]:
        data["message"]["timestamp"] = get_utc_timestamp_past()
        sig = recreate_content_signature(
            data["message"]["timestamp"],
            data["message"]["data_points"],
            data["node_id"],
        )
        data["message"]["content_signature"] = sig
        resp.append(data)
    return resp


@time_machine.travel(datetime.datetime(2012, 1, 14, 12, 30, 00, tzinfo=timezone.utc))
@pytest.mark.asyncio
async def test_store_and_validate_success(mocker, tmp_path):
    """Store and validate node data.

    Test data is patched and updated with current (and predictable)
    information and so should validate correctly.
    """
    assert not pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "db should be created each new test"
    create_database(app.state.ctx)
    assert pathlib.Path(
        app.state.ctx[config.CTX_DATABASE]
    ).exists(), "validation database is not being patched correctly"
    mocker.patch("tempfile.gettempdir", return_value=str(tmp_path))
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
    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as validation_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}{VALIDATION_ENDPOINT}",
            validation_client,
        ) as validation_websocket:
            async with httpx.AsyncClient(
                transport=ASGIWebSocketTransport(app)
            ) as datum_client:
                async with aconnect_ws(
                    f"{ARBITRARY_VALIDATOR_TEST_SERVER}{DATUM_ENDPOINT}", datum_client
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
                    assert datum["body"] == {"numerator": 49, "denominator": 100}
