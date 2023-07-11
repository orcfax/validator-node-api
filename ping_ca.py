"""Provide a mechanism to ping the server to see if everything is
working as expected.

ping_ca.py allows you to connect to a web-socket signed by a certificate
authority.

For more information about how the certifi procedure works see:

    * https://stackoverflow.com/a/59209977/21120938

"""

import asyncio
import logging
import ssl
import time
from typing import Final

import certifi
import websockets

# Set up logging
logging.basicConfig(
    format="%(asctime)-15s %(levelname)s :: %(filename)s:%(lineno)s:%(funcName)s() :: %(message)s",  # noqa: E501
    datefmt="%Y-%m-%d %H:%M:%S",
    level="INFO",
    handlers=[
        logging.StreamHandler(),
    ],
)

logging.Formatter.converter = time.gmtime


logger = logging.getLogger(__name__)

PING_URI: Final[str] = ""


async def ping():
    """Ping the server."""
    validator_connection = f"{PING_URI}"
    # pylint: disable=E1101
    async with websockets.connect(
        validator_connection, ssl=ssl.create_default_context(cafile=certifi.where())
    ) as websocket:
        await websocket.send("PING")
        msg = await websocket.recv()
        logger.info(msg)


async def main():
    """Primary entry point of this script."""
    await ping()


if __name__ == "__main__":
    asyncio.run(main())
