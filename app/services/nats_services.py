import json
import asyncio
from nats.aio.client import Client as NATS
from sqlalchemy import text
from app.services.connection_manager import connection_manager
from app.core.database import AsyncSessionLocal
from app.services.message_service import MessageService

nats_client = NATS()
nats_enabled = False

async def init_nats():
    """Initialize NATS connection and subscriptions with fallback"""
    global nats_enabled
    try:
        # Try to connect with timeout
        await asyncio.wait_for(
            nats_client.connect("nats://127.0.0.1:4222"), 
            timeout=5.0
        )
        print("✅ NATS client connected")

        # Subscribe to different message types
        await nats_client.subscribe("chat.broadcast", cb=handle_broadcast)
        await nats_client.subscribe("chat.direct", cb=handle_direct_message)
        await nats_client.subscribe("chat.system", cb=handle_system_message)
        print("✅ NATS subscriptions active")
        nats_enabled = True
        
    except (asyncio.TimeoutError, Exception) as e:
        print(f"⚠️ NATS connection failed: {e}")
        print("🔄 Running in LOCAL-ONLY mode (no NATS)")
        nats_enabled = False
        # Don't raise - continue without NATS

async def handle_broadcast(msg):
    """Handle broadcast messages from NATS"""
    try:
        message_data = json.loads(msg.data.decode())
        content = message_data.get("content", "")
        sender_info = message_data.get("sender", "Unknown")
        message_type = message_data.get("type", "broadcast")
        
        # Forward to all connected WebSocket clients
        broadcast_text = f"[NATS {message_type.title()}] {content}"
        delivered_count = await connection_manager.broadcast(broadcast_text)
        
        print(f"📡 NATS broadcast from {sender_info} delivered to {delivered_count} clients")
        
        # Save to database for offline users
        async with AsyncSessionLocal() as db:
            # Get all users except sender (if sender_id exists)
            sender_id = message_data.get("sender_id")
            if sender_id:
                result = await db.execute(
                    text("SELECT id FROM users WHERE id != :sender_id"), 
                    {"sender_id": sender_id}
                )
            else:
                result = await db.execute(text("SELECT id FROM users"))
            
            user_rows = result.fetchall()
            
            # Save message for offline users
            for (uid,) in user_rows:
                if not connection_manager.is_online(uid):
                    await MessageService.save_message(
                        db, 
                        sender_id=sender_id, 
                        receiver_id=uid,
                        content=f"[NATS Broadcast] {content}"
                    )
            
            await db.commit()
        
    except Exception as e:
        print(f"❌ Error handling NATS broadcast: {e}")

async def handle_direct_message(msg):
    """Handle direct messages from NATS"""
    try:
        message_data = json.loads(msg.data.decode())
        content = message_data.get("content", "")
        receiver_id = message_data.get("receiver_id")
        sender_info = message_data.get("sender", "Unknown")
        sender_id = message_data.get("sender_id")
        
        if receiver_id:
            # Try to deliver immediately
            if connection_manager.is_online(receiver_id):
                success = await connection_manager.send_personal_message(
                    f"[NATS Direct from {sender_info}] {content}", 
                    receiver_id
                )
                
                if success:
                    print(f"📧 NATS direct message delivered to user {receiver_id}")
                    
                    # Mark as delivered in database
                    async with AsyncSessionLocal() as db:
                        # Find the pending message and mark as delivered
                        msg = await MessageService.save_message(
                            db, sender_id=sender_id, receiver_id=receiver_id, content=content
                        )
                        await MessageService.mark_as_delivered(db, msg)
                        await db.commit()
                else:
                    print(f"⚠️ Failed to deliver NATS message to user {receiver_id}")
            else:
                # Save for later delivery
                async with AsyncSessionLocal() as db:
                    await MessageService.save_message(
                        db, sender_id=sender_id, receiver_id=receiver_id, 
                        content=f"[NATS Direct] {content}"
                    )
                    await db.commit()
                print(f"📬 NATS message queued for offline user {receiver_id}")
                
    except Exception as e:
        print(f"❌ Error handling NATS direct message: {e}")

async def handle_system_message(msg):
    """Handle system messages from NATS"""
    try:
        message_data = json.loads(msg.data.decode())
        content = message_data.get("content", "")
        
        # System messages go to all users
        delivered_count = await connection_manager.broadcast(f"[SYSTEM] {content}")
        print(f"🔔 System message delivered to {delivered_count} clients")
        
    except Exception as e:
        print(f"❌ Error handling NATS system message: {e}")

async def publish_broadcast(message: str, sender_info: str = "Server", sender_id: int = None):
    """Publish broadcast message to NATS with fallback"""
    global nats_enabled
    
    if nats_enabled and nats_client.is_connected:
        try:
            message_data = {
                "content": message,
                "sender": sender_info,
                "sender_id": sender_id,
                "type": "broadcast"
            }
            await nats_client.publish("chat.broadcast", json.dumps(message_data).encode())
            print(f"📡 Published broadcast to NATS from {sender_info}")
            return True
        except Exception as e:
            print(f"❌ Failed to publish broadcast: {e}")
            nats_enabled = False
    
    # Fallback to local broadcasting
    print(f"🔄 Using local broadcast fallback for: {message}")
    delivered = await connection_manager.broadcast(f"[Local Broadcast from {sender_info}] {message}")
    print(f"📡 Local broadcast delivered to {delivered} clients")
    return False

async def publish_direct_message(content: str, receiver_id: int, sender_info: str = "Server", sender_id: int = None):
    """Publish direct message to NATS with fallback"""
    global nats_enabled
    
    if nats_enabled and nats_client.is_connected:
        try:
            message_data = {
                "content": content,
                "receiver_id": receiver_id,
                "sender": sender_info,
                "sender_id": sender_id,
                "type": "direct"
            }
            await nats_client.publish("chat.direct", json.dumps(message_data).encode())
            print(f"📧 Published direct message to NATS for user {receiver_id}")
            return True
        except Exception as e:
            print(f"❌ Failed to publish direct message: {e}")
            nats_enabled = False
    
    # Fallback to local delivery
    print(f"🔄 Using local direct message fallback")
    success = await connection_manager.send_personal_message(
        f"[Local Direct from {sender_info}] {content}", 
        receiver_id
    )
    return False

async def publish_system_message(message: str):
    """Publish system-wide message to NATS"""
    if nats_client.is_connected:
        try:
            message_data = {
                "content": message,
                "type": "system"
            }
            await nats_client.publish("chat.system", json.dumps(message_data).encode())
            print(f"🔔 Published system message to NATS")
        except Exception as e:
            print(f"❌ Failed to publish system message: {e}")
    else:
        print("❌ NATS not connected - cannot publish")

async def close_nats():
    """Close NATS connection gracefully"""
    if nats_client.is_connected:
        await nats_client.close()
        print("✅ NATS connection closed")