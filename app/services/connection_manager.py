from typing import Dict
from fastapi import WebSocket

class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[int, WebSocket] = {}

    async def connect(self, user_id: int, websocket: WebSocket):
        """Register a new connection - websocket should already be accepted"""
        self.active_connections[user_id] = websocket
        online_users = list(self.active_connections.keys())
        print(f"✅ User {user_id} connected (online users: {online_users})")

    # ... rest of your methods stay the same
    def disconnect(self, user_id: int):
        """Remove a disconnected user"""
        if user_id in self.active_connections:
            self.active_connections.pop(user_id, None)
            online_users = list(self.active_connections.keys())
            print(f"❌ User {user_id} disconnected (online users: {online_users})")

    def is_online(self, user_id: int) -> bool:
        """Check if user is online"""
        return user_id in self.active_connections

    async def send_personal_message(self, message: str, user_id: int) -> bool:
        """Send a message to a single connected user"""
        websocket = self.active_connections.get(user_id)
        if websocket:
            try:
                print(f"📤 Sending to user {user_id}: {message}")
                await websocket.send_text(message)
                return True
            except Exception as e:
                print(f"⚠️ Failed to send to user {user_id}: {e}")
                self.disconnect(user_id)
                return False
        else:
            print(f"⚠️ User {user_id} not connected")
            return False

    async def broadcast(self, message: str, exclude_user: int = None) -> int:
        """Send a message to ALL connected users"""
        if not self.active_connections:
            print("⚠️ No active users to broadcast to")
            return 0

        success_count = 0
        failed_users = []
        
        for uid, websocket in list(self.active_connections.items()):
            if exclude_user and uid == exclude_user:
                continue
                
            try:
                print(f"📤 Broadcasting to user {uid}: {message}")
                await websocket.send_text(message)
                success_count += 1
            except Exception as e:
                print(f"⚠️ Failed to broadcast to user {uid}: {e}")
                failed_users.append(uid)
        
        # Clean up failed connections
        for uid in failed_users:
            self.disconnect(uid)
        
        print(f"📊 Broadcast result: {success_count} successful")
        return success_count

    def get_online_users(self) -> list[int]:
        """Get list of all online user IDs"""
        return list(self.active_connections.keys())

connection_manager = ConnectionManager()