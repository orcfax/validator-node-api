"""Wait for an messages sent by the validator node.

Examples:

    * `python wait_for_validator_messages.py --secure-local --ping`
    * `python wait_for_validator_messages.py --secure-local --datum`
    * `python wait_for_validator_messages.py --secure-local --explorer`
    * `python wait_for_validator_messages.py --secure-local --monitor`

NB. the script is configured to localhost. This can be configured
locally and hidden from `git` using `make hide-config`.
"""

import asyncio
import json
import os
import ssl
import sys
from typing import Final

import certifi
import websockets

from generic_args import get_parser

DATUM_URI: Final[str] = (
    "wss://127.0.0.1:8001/ws/datum/ADAUSD-ee4eed14-ffc2-11ed-9f67-67fb68ae3988/"
)
EXPLORER_URI: Final[str] = "wss://127.0.0.1:8001/ws/fact_explorer/"
MONITOR_URI: Final[str] = "wss://127.0.0.1:8001/ws/monitor/"
PING_URI: Final[str] = "wss://127.0.0.1:8001/ws/ping/"
PRICE_URI: Final[str] = "wss://127.0.0.1:8001/ws/price_monitor/"


async def secure_local(uri=None) -> ssl.SSLContext:
    """Use a local certificate/public-key to connect to a validator
    server.
    """
    pem_file = os.environ.get("LOCAL_CERT", "validator.pem")
    if not os.path.exists(pem_file):
        print("ensure that the pem file exists:", pem_file, file=sys.stderr)
        sys.exit(1)
    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ssl_context.load_verify_locations(pem_file)
    await wait_for_message(
        local=False,
        secure=False,
        local_secure=ssl_context,
        uri=uri,
    )


def get_uri(
    datum: bool = False,
    explorer: bool = False,
    monitor: bool = False,
    ping: bool = False,
    price: bool = False,
) -> str:
    """Return a connection string for this script."""
    validator_connection = None
    if datum:
        validator_connection = DATUM_URI
    elif explorer:
        validator_connection = EXPLORER_URI
    elif monitor:
        validator_connection = MONITOR_URI
    elif ping:
        validator_connection = PING_URI
    elif price:
        validator_connection = PRICE_URI
    return validator_connection


def get_connection(
    local,
    secure,
    local_secure,
):
    """Return a connection type for this script."""
    cert = None
    if secure:
        cert = ssl.create_default_context(cafile=certifi.where())
    elif local_secure:
        cert = local_secure
    elif local:
        cert = None
    else:
        print(
            "no connection method specified. use `--help` for more information",
            file=sys.stderr,
        )
        sys.exit(1)
    return cert


# pylint: disable=R0913
async def wait_for_message(
    local: bool = False,
    secure: bool = False,
    local_secure: ssl.SSLContext = None,
    uri=None,
):
    """Wait for an explorer message to be pushed to the listening
    websocket."""

    validator_connection = uri
    if not validator_connection:
        print("select message type for this script, see '--help' for more information")
        sys.exit(1)
    print(f"connecting to {validator_connection}", file=sys.stderr)
    msg_to_send = "PING"
    if validator_connection == PRICE_URI:
        # default n-values for the price_monitor endpoint is 2. Testing
        # 4 helps us to ensure the route works while we implement better
        # unit tests.
        msg_to_send = json.dumps({"feed_id": "ADA-USD", "n_values": 4})
    cert = get_connection(local=local, secure=secure, local_secure=local_secure)
    # pylint: disable=E1101
    async with websockets.connect(validator_connection, ssl=cert) as websocket:
        await websocket.send(msg_to_send)
        if uri not in (PING_URI, PRICE_URI):
            while True:
                msg = await websocket.recv()
                data = json.loads(msg)
                print(json.dumps(data, indent=2))
        else:
            msg = await websocket.recv()
            print(msg)


async def main():
    """Primary entry point of this script."""
    parser = get_parser(
        "wait for validator messages",
        "receive various different message outputs from the validation server (default remote over ssl)",
    )

    parser.add_argument(
        "--datum",
        help="(message) wait for a datum message",
        required=False,
        action="store_true",
    )

    parser.add_argument(
        "--explorer",
        help="(message) wait for an explorer message",
        required=False,
        action="store_true",
    )

    parser.add_argument(
        "--monitor",
        help="(message) wait for a monitor message",
        required=False,
        action="store_true",
    )

    parser.add_argument(
        "--ping",
        help="(message) ping the server",
        required=False,
        action="store_true",
    )

    parser.add_argument(
        "--price",
        help="(message) request prices for a given feed (default: ADA-USD)",
        required=False,
        action="store_true",
    )

    args = parser.parse_args()

    uri = get_uri(
        datum=args.datum,
        explorer=args.explorer,
        monitor=args.monitor,
        ping=args.ping,
        price=args.price,
    )

    if args.local:
        await wait_for_message(
            local=True,
            uri=uri,
        )
    elif args.secure_local:
        # use a local certificate to connect to the validator (local).
        await secure_local(uri=uri)
    else:
        # use a certificate authority to connect to the validator (remote).
        await wait_for_message(secure=True, uri=uri)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nexiting...")
        sys.exit()
