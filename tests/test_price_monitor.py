"""Orcfax price-monitor testing."""

import contextvars
import copy
import datetime
import hashlib
import pathlib
from datetime import timezone
from typing import Final

import apsw as sqlite
import httpx
import pytest
import time_machine
from httpx_ws import aconnect_ws
from httpx_ws.transport import ASGIWebSocketTransport

from src.validator_node_api import config, database_initialization, feeds, price_helpers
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

cnt_raw = [
    {
        "token1_name": "6f7263666178746f6b656e",
        "token1_decimals": 6,
        "token2_name": "lovelace",
        "token2_decimals": 6,
        "block_height": 123430501,
        "source": "MinSwap",
        "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
        "address": "addr1z8snz7c4974vzdpxu65ruphl3zjdvtxw8strf2c2tmqnxzf6g882n6sa2gxnk42heavu7uddl5jdl0ektf5f204mmc7s3ykuf9",
        "feed": "FACT-ADA",
        "utxo": "8ae1c8bd91f531117dd3f8476c3969dcf465ece5184e2c05469696b6bfa1d0fd#0",
        "token1_volume": 10802083.618122,
        "token2_volume": 402174.82063,
        "price": 0.037231226386296036,
        "amounts": {
            "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 10802083618122,
            "lovelace": 402174820630,
        },
    },
    {
        "token1_name": "6f7263666178746f6b656e",
        "token1_decimals": 6,
        "token2_name": "lovelace",
        "token2_decimals": 6,
        "block_height": 123430501,
        "source": "Spectrum",
        "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
        "address": "addr1x94ec3t25egvhqy2n265xfhq882jxhkknurfe9ny4rl9k6dj764lvrxdayh2ux30fl0ktuh27csgmpevdu89jlxppvrst84slu",
        "feed": "FACT-ADA",
        "utxo": "1e89f5a5afa158a62bc87330903dcb85a407b2f550d646889c6f142ba1d50327#0",
        "token1_volume": 31017.164283,
        "token2_volume": 1055.013148,
        "price": 0.034013849182797005,
        "amounts": {
            "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 31017164283,
            "lovelace": 1055013148,
        },
    },
    {
        "token1_name": "6f7263666178746f6b656e",
        "token1_decimals": 6,
        "token2_name": "lovelace",
        "token2_decimals": 6,
        "block_height": 123430501,
        "source": "SundaeSwap",
        "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
        "address": "addr1w9qzpelu9hn45pefc0xr4ac4kdxeswq7pndul2vuj59u8tqaxdznu",
        "feed": "FACT-ADA",
        "utxo": "d0be04207b2e01d96f0133b9d5e308f1365cbdb52f22f2a92eb20b874a03c8be#0",
        "token1_volume": 2832896.363213,
        "token2_volume": 105705.403956,
        "price": 0.03731354430350978,
        "amounts": {
            "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 2832896363213,
            "lovelace": 105705403956,
        },
    },
    {
        "token1_name": "6f7263666178746f6b656e",
        "token1_decimals": 6,
        "token2_name": "lovelace",
        "token2_decimals": 6,
        "block_height": 123430501,
        "source": "WingRiders",
        "collector": "cnt-collector-node/0.1.dev24+gff0b71d.d20240503",
        "address": "addr1z8nvjzjeydcn4atcd93aac8allvrpjn7pjr2qsweukpnayg6pp9snyy9v7uwarxd7dqc5k52egtc49y5w5h3nqqdy6qs2nzs8y",
        "feed": "FACT-ADA",
        "utxo": "bd691908fbc98615098f680fe87ee1459c87bfbf4dfe4bc1eb134ee9b6946ff8#0",
        "token1_volume": 34763090.206942,
        "token2_volume": 1298009.298239,
        "price": 0.037338720191791075,
        "amounts": {
            "a3931691f5c4e65d01c429e473d0dd24c51afdb6daf88e632a6c1e51.6f7263666178746f6b656e": 34763090206942,
            "lovelace": 1298009298239,
        },
    },
]

ARBITRARY_VALIDATOR_TEST_SERVER: Final[str] = "ws://orcfax-validator"

ADA_USD_FEED_ID: Final[str] = "ADA-USD"
FACT_ADA_FEED_ID: Final[str] = "FACT-ADA"


@pytest.fixture(autouse=True)
def enable_feed(mocker):
    """Enable the ADA-USD feed for the purposes of testing."""
    mocker.patch(
        "src.validator_node_api.send_to_arkly.save_package_to_disk",
        return_value=(None, None),
    )
    mocker.patch(
        "src.validator_node_api.validator.create_message_objects_fiat",
        return_value=[],
    )
    mocker.patch(
        "src.validator_node_api.validator.create_message_objects_cnt",
        return_value=[],
    )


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
        ),
        feeds.FeedObj(
            feed_type=feeds.FEED_TYPE_CNT,
            identifier="FACT-ADA",
            name="FACT-ADA",
            pair_1="FACT",
            pair_2="ADA",
            selected_node=None,
            prefix="CER",
        ),
    ]
    app.state.ctx = default_ctx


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


def get_utc_timestamp_past(time_delta):
    """Get a formatted UTC timestamp a number of seconds into the past
    when a timestamp is needed for the node messages.
    """
    datetime_past = datetime.datetime.now(timezone.utc) - datetime.timedelta(
        0, time_delta
    )
    return datetime_past.strftime(UTC_TIME_FORMAT)


def fetch_data(time_delta, value=None):
    """Simulates messages being retrieved and manipulate the static
    messages in this module and return datetime and content signatures
    dynamically so that fixtures can be easily swapped in and out.
    """
    resp = []
    for data in [copy.deepcopy(node_1), copy.deepcopy(node_2), copy.deepcopy(node_3)]:
        data["message"]["timestamp"] = get_utc_timestamp_past(time_delta)
        if value:
            data["message"]["data_points"] = [value, value, value]
            data["message"]["calculated_value"] = f"{value}"
        sig = recreate_content_signature(
            data["message"]["timestamp"],
            data["message"]["data_points"],
            data["node_id"],
        )
        data["message"]["content_signature"] = sig
        resp.append(data)
    return resp


def fetch_data_cnt(time_delta, value=None):
    """Modify the node data to match a CNT feed."""
    resp = []
    for data in [copy.deepcopy(node_1), copy.deepcopy(node_2), copy.deepcopy(node_3)]:
        data["message"]["timestamp"] = get_utc_timestamp_past(time_delta=time_delta)
        data["message"]["feed"] = "FACT-ADA"
        data["message"]["raw"] = cnt_raw
        data["message"]["data_points"] = [
            [10802083.618122, 34763090.206942, 2832896.363213, 31017.164283],
            [402174.82063, 1298009.298239, 105705.403956, 1055.013148],
        ]
        data["message"]["calculated_value"] = "0.0373111416041889"
        if value:
            data["message"]["data_points"] = [
                [6, 6, 6, 6],
                [4, 4, 4, 4],
            ]
            data["message"]["calculated_value"] = "2.245"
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
async def test_price_monitor_fiat(mocker, tmp_path):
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
    nodes = fetch_data(time_delta=10)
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
    validation_uri = f"/ws/validate/{ADA_USD_FEED_ID}/"
    price_monitor_values = price_helpers.get_published_unpublished_price_pair(
        app.state.ctx,
        [ADA_USD_FEED_ID],
    )
    assert price_monitor_values == [
        {ADA_USD_FEED_ID: []}
    ], f"there should be no values to compare: {price_monitor_values}"
    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as validation_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}{validation_uri}",
            validation_client,
        ) as validation_websocket:
            await validation_websocket.send_json({"test": "test"})
            _ = await validation_websocket.receive()
    price_monitor_values = price_helpers.get_published_unpublished_price_pair(
        app.state.ctx,
        [ADA_USD_FEED_ID],
    )
    assert price_monitor_values == [
        {ADA_USD_FEED_ID: []}
    ], f"there should be no values to compare: {price_monitor_values}"
    nodes = fetch_data(value=1, time_delta=3)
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
    price_monitor_values = price_helpers.get_published_unpublished_price_pair(
        app.state.ctx,
        [ADA_USD_FEED_ID],
    )
    expected = [0.49, 1.0]
    assert price_monitor_values == [
        {ADA_USD_FEED_ID: expected}
    ], f"expecting two values to compare '{expected}': {price_monitor_values}"
    # If the price feed monitor requests further data there should be
    # no prices to compare as the latest is on-chain.
    mocker.patch(
        "src.validator_node_api.validation_algorithm.validate_node_content",
        return_value=True,
    )
    mocker.patch(
        "src.validator_node_api.validator.create_validation_object",
        return_value=("", "", ""),
    )

    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as validation_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}{validation_uri}",
            validation_client,
        ) as validation_websocket:
            await validation_websocket.send_json({"test": "test"})
            _ = await validation_websocket.receive()

    price_monitor_values = price_helpers.get_published_unpublished_price_pair(
        app.state.ctx,
        [ADA_USD_FEED_ID],
    )
    assert price_monitor_values == [
        {ADA_USD_FEED_ID: []}
    ], f"there should be no values to compare: {price_monitor_values}"


@time_machine.travel(datetime.datetime(2012, 1, 14, 12, 30, 00, tzinfo=timezone.utc))
@pytest.mark.asyncio
async def test_price_monitor_cnt(mocker, tmp_path):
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
    # Legacy mock, allows previous tests to pass.
    mocker.patch(
        "src.validator_node_api.validation_algorithm.check_feed_type_cnt",
        return_value=False,
    )
    nodes = fetch_data_cnt(time_delta=10)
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
    validation_uri = f"/ws/validate/{FACT_ADA_FEED_ID}/"
    price_monitor_values = price_helpers.get_published_unpublished_price_pair(
        app.state.ctx,
        [FACT_ADA_FEED_ID],
    )

    assert price_monitor_values == [
        {FACT_ADA_FEED_ID: []}
    ], f"there should be no values to compare: {price_monitor_values}"

    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as validation_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}{validation_uri}",
            validation_client,
        ) as validation_websocket:
            await validation_websocket.send_json({"test": "test"})
            _ = await validation_websocket.receive()

    price_monitor_values = price_helpers.get_published_unpublished_price_pair(
        app.state.ctx,
        [FACT_ADA_FEED_ID],
    )
    assert price_monitor_values == [
        {FACT_ADA_FEED_ID: []}
    ], f"there should be no values to compare: {price_monitor_values}"
    nodes = fetch_data_cnt(value=True, time_delta=1)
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

    price_monitor_values = price_helpers.get_published_unpublished_price_pair(
        app.state.ctx,
        [FACT_ADA_FEED_ID],
    )
    expected = [0.0373111416, 2.245]
    assert price_monitor_values == [
        {FACT_ADA_FEED_ID: expected}
    ], f"expecting two values to compare '{expected}': {price_monitor_values}"
    # If the price feed monitor requests further data there should be
    # no prices to compare as the latest is on-chain.
    mocker.patch(
        "src.validator_node_api.validation_algorithm.validate_node_content",
        return_value=True,
    )
    mocker.patch(
        "src.validator_node_api.validator.create_validation_object",
        return_value=("", "", ""),
    )
    async with httpx.AsyncClient(
        transport=ASGIWebSocketTransport(app)
    ) as validation_client:
        async with aconnect_ws(
            f"{ARBITRARY_VALIDATOR_TEST_SERVER}{validation_uri}",
            validation_client,
        ) as validation_websocket:
            await validation_websocket.send_json({"test": "test"})
            _ = await validation_websocket.receive()

    price_monitor_values = price_helpers.get_published_unpublished_price_pair(
        app.state.ctx,
        [FACT_ADA_FEED_ID],
    )
    assert price_monitor_values == [
        {FACT_ADA_FEED_ID: []}
    ], f"there should be no values to compare: {price_monitor_values}"
