"""Connection managers for the validation API."""

import json
from dataclasses import dataclass
from typing import Final

from fastapi import WebSocket

BROADCAST_DATUM: Final[str] = "coop"
BROADCAST_ACK: Final[str] = "ack"


def _retrieve_client_details(websocket: WebSocket) -> str:
    """Reliably retrieve some details about the connecting websocket."""
    return f"{websocket.client.host} ({websocket.headers.get('user-agent')}) {websocket.path_params}"


class ConnectionManager:
    """ConnectionManager for the validator node api."""

    def __init__(self, logger):
        self.active_connections: list[WebSocket] = {}
        self.logger = logger

    async def connect(self, websocket: WebSocket, node: str):
        """Handle opening of connection to Websocket."""
        await websocket.accept()
        self.logger.info(f"collection connection manager: new connection from {node}")
        self.active_connections[node] = websocket
        # Provide some information about active connections in the
        # limited node, federated Orcfax environment.
        for idx, connection in enumerate(self.active_connections.values()):
            self.logger.info(
                "collection connection manager: connection '%s' (%s)",
                idx,
                _retrieve_client_details(connection),
            )

    def disconnect(self, websocket: WebSocket, node: str):
        """Handle disconnect from Websocket."""
        try:
            self.active_connections.pop(node)
            self.logger.info(
                "collection connection manager: closed connection from: '%s' '%s'",
                node,
                websocket,
            )
        except KeyError:
            self.logger.info("node: '%s' not listed in active connections", node)

    async def broadcast(self, node: str, message: str):
        """Handle broadcast of message to open connection."""
        self.logger.info(
            "collection connection manager: new message for: '%s'",
            node,
        )
        self.logger.info("message: %s", message)
        try:
            connection = self.active_connections[node]
        except KeyError as err:
            self.logger.info("node: '%s' not in connections: %s", node, err)
            return
        try:
            await connection.send_text(message)
        except RuntimeError as err:
            # E.g. RuntimeError: Unexpected ASGI message: 'websocket.send',
            #    after sending 'websocket.close' or response already completed.
            self.logger.error(
                "collection connection manager '%s' (connections: '%s'): %s",
                node,
                len(self.active_connections),
                err,
            )


@dataclass
class BroadcastWebSocket:
    ws: WebSocket  # pylint: disable=C0103
    type_: str
    id_: str


class ValidationConnectionManager:
    """Handle broadcast events for agents connecting to monitor validation
    requests.
    """

    def __init__(self, logger):
        self.active_connections: list[BroadcastWebSocket] = []
        self.logger = logger

    async def connect(self, websocket: WebSocket, type_: str, id_: str):
        """Handle opening of connection to Websocket."""
        await websocket.accept()
        self.logger.info(
            "validation connection manager: new '%s' connection from '%s' %s",
            type_,
            id_,
            _retrieve_client_details(websocket),
        )
        bs = BroadcastWebSocket(websocket, type_, id_)  # pylint: disable=C0103
        self.active_connections.append(bs)
        for idx, connection in enumerate(self.active_connections):
            self.logger.info(
                "collection connection manager: connection '%s' (%s)",
                idx,
                connection,
            )

    def disconnect(self, websocket: WebSocket):
        """Handle disconnect from Websocket."""
        self.logger.info(
            f"validation connection manager: closed connection from {websocket}"
        )
        for connection in self.active_connections:
            if connection.ws == websocket:
                self.active_connections.remove(connection)
                break

    async def broadcast(self, message: dict):
        """Handle broadcast of message to open connection."""
        for connection in self.active_connections:
            try:
                if connection.type_ == BROADCAST_ACK:
                    await connection.ws.send_text(message.get("ack", "OK"))
                if connection.type_ == BROADCAST_DATUM:
                    await connection.ws.send_text(message.get("datum", "OK"))
            except RuntimeError as err:
                self.logger.error(
                    "validation connection manager: connection '%s' may be closed but hasn't been removed from connection manager: %s",
                    connection,
                    err,
                )

    async def send_ack(self):
        """Helper function to acknowledge a ping."""
        for connection in self.active_connections:
            if not connection.type_ == BROADCAST_ACK:
                return
            await connection.ws.send_text(
                json.dumps(
                    {
                        "success": "you have successfully pinged the validator! But the princess is in another castle!!"
                    }
                )
            )
