"""WebSocket Connection Manager & Real-Time Event Dispatcher"""
import logging
from typing import Any, Dict, List, Optional, Set
from fastapi import WebSocket

logger = logging.getLogger("streamline.websockets.manager")


class ConnectionManager:
    """Manages active WebSocket client connections, session tracking,

    room-level broadcast distribution, and real-time event dissemination.
    """

    def __init__(self):
        # room_id -> set of active WebSockets
        self.active_rooms: Dict[int, Set[WebSocket]] = {}
        # websocket -> metadata {user_id, username, room_id}
        self.socket_meta: Dict[WebSocket, Dict[str, Any]] = {}
        # user_id -> set of WebSockets (for multi-tab / multi-device support)
        self.user_sockets: Dict[int, Set[WebSocket]] = {}

    async def connect(
        self,
        websocket: WebSocket,
        room_id: int,
        user_id: int,
        username: str,
    ) -> None:
        """Register newly connected WebSocket client session."""
        await websocket.accept()

        if room_id not in self.active_rooms:
            self.active_rooms[room_id] = set()
        self.active_rooms[room_id].add(websocket)

        if user_id not in self.user_sockets:
            self.user_sockets[user_id] = set()
        self.user_sockets[user_id].add(websocket)

        self.socket_meta[websocket] = {
            "room_id": room_id,
            "user_id": user_id,
            "username": username,
        }

        logger.info(
            "WebSocket connected: user '%s' (id=%d) in room %d. Active in room: %d",
            username,
            user_id,
            room_id,
            len(self.active_rooms[room_id]),
        )

    def disconnect(self, websocket: WebSocket) -> Optional[Dict[str, Any]]:
        """Unregister a disconnected WebSocket client and return session metadata."""
        meta = self.socket_meta.pop(websocket, None)
        if not meta:
            return None

        room_id = meta["room_id"]
        user_id = meta["user_id"]

        if room_id in self.active_rooms:
            self.active_rooms[room_id].discard(websocket)
            if not self.active_rooms[room_id]:
                del self.active_rooms[room_id]

        if user_id in self.user_sockets:
            self.user_sockets[user_id].discard(websocket)
            if not self.user_sockets[user_id]:
                del self.user_sockets[user_id]

        logger.info(
            "WebSocket disconnected: user '%s' (id=%d) from room %d",
            meta.get("username"),
            user_id,
            room_id,
        )
        return meta

    def is_user_connected(self, user_id: int) -> bool:
        """Check if user has any active WebSocket sessions."""
        return bool(self.user_sockets.get(user_id))

    async def send_personal_message(
        self,
        websocket: WebSocket,
        message: Dict[str, Any],
    ) -> None:
        """Send a direct JSON message to a single connected client."""
        try:
            await websocket.send_json(message)
        except Exception as e:
            logger.warning("Failed to send personal WS message: %s", e)

    async def broadcast_to_room(
        self,
        room_id: int,
        message: Dict[str, Any],
        exclude: Optional[WebSocket] = None,
    ) -> None:
        """Broadcast a JSON event payload to all active clients in a chat room."""
        sockets = self.active_rooms.get(room_id, set()).copy()
        dead_sockets: List[WebSocket] = []

        for socket in sockets:
            if socket == exclude:
                continue
            try:
                await socket.send_json(message)
            except Exception as e:
                logger.warning("Error broadcasting to socket in room %d: %s", room_id, e)
                dead_sockets.append(socket)

        for dead_socket in dead_sockets:
            self.disconnect(dead_socket)

    def get_room_participants(self, room_id: int) -> List[Dict[str, Any]]:
        """Return unique list of active users connected to a specific room."""
        sockets = self.active_rooms.get(room_id, set())
        users_map = {}
        for s in sockets:
            meta = self.socket_meta.get(s)
            if meta:
                users_map[meta["user_id"]] = {
                    "user_id": meta["user_id"],
                    "username": meta["username"],
                }
        return list(users_map.values())


connection_manager = ConnectionManager()
