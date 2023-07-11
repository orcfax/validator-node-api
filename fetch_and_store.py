"""Send sample JSON to a websocket."""

import asyncio
import json
import os
import ssl
import sys
import time
from typing import Final

import certifi
import requests
import websockets

from generic_args import parse_args

VALIDATOR_URI: Final[str] = "wss://127.0.0.1:8001/ws/node"


def fetch_data():
    """Fetch data from a list of nodes IP addresses, the nodes must have
    their REST endpoints enabled.

    Example endpoint: `"http://0.0.0.0:8000/fetch",`
    """
    node_endpoints = [
        # node-endpoint,
        # node-endpoint,
    ]
    responses = []
    for node_endpoint in node_endpoints:
        resp = requests.get(
            node_endpoint, headers={"accept": "application/json"}, timeout=30
        )
        responses.append(resp.text)
    return responses


async def secure_local() -> ssl.SSLContext:
    """Use a local certificate/public-key to connect to a validator
    server.
    """
    pem_file = os.environ.get("LOCAL_CERT", "validator.pem")
    if not os.path.exists(pem_file):
        print("ensure that the pem file exists:", pem_file, file=sys.stderr)
        sys.exit(1)
    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ssl_context.load_verify_locations(pem_file)
    await fetch_and_store(local=False, secure=False, local_secure=ssl_context)


async def fetch_and_store(
    local: bool = False,
    secure: bool = False,
    local_secure: ssl.SSLContext = None,
):
    """Fetch results from http endpoints and send them to the validator."""

    data_to_send = fetch_data()

    for item in data_to_send:
        data = json.loads(item)
        id_ = data["message"]["identity"]["node_id"]
        timestamp = data["message"]["timestamp"]
        print(f"Sending message from id: {id_} with timestamp: {timestamp}")
        validator_connection = f"{VALIDATOR_URI}/{id_}/"

        if secure:
            cert = ssl.create_default_context(cafile=certifi.where())
        elif local:
            cert = None
        elif local_secure:
            cert = local_secure
        else:
            print(
                "no connection method specified. use `--help` for more information",
                file=sys.stderr,
            )
            sys.exit(1)
        # pylint: disable=E1101     # no member, websockets.connect.
        async with websockets.connect(validator_connection, ssl=cert) as websocket:
            await websocket.send(item)
            msg = await websocket.recv()
            print(msg)
            time.sleep(1)
            continue


async def main():
    """Primary entry point of this script."""
    args = parse_args(
        "send validation request",
        "send a validation request to the node server (default remote over ssl)",
    )
    if args.local:
        await fetch_and_store(local=True)
    elif args.secure_local:
        # use a local certificate to connect to the validator (local).
        await secure_local()
    else:
        # use a certificate authority to connect to the validator (remote).
        await fetch_and_store(secure=True)


if __name__ == "__main__":
    asyncio.run(main())
