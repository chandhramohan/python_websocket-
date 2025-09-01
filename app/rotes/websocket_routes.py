from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from sqlalchemy import text
from app.core.database import AsyncSessionLocal
from app.services.connection_manager import connection_manager
from app.services.message_service import MessageService
from app.services.nats_services import publish_broadcast, publish_direct_message

router = APIRouter()

@router.websocket("/ws/{user_id}")
async def websocket_endpoint(websocket: WebSocket, user_id: int):
    await websocket.accept()

    async with AsyncSessionLocal() as db:
        # Validate user exists
        result = await db.execute(text("SELECT username FROM users WHERE id = :user_id"), 
                                  {"user_id": user_id})
        user_row = result.fetchone()
        if not user_row:
            await websocket.send_text(f"❌ User ID {user_id} not found")
            await websocket.close()
            return
        username = user_row[0]

    # Register connection
    await connection_manager.connect(user_id, websocket)
    print(f"🎯 User {user_id} ({username}) connected")

    try:
        # Deliver offline messages
        async with AsyncSessionLocal() as db:
            pending_msgs = await MessageService.get_pending_messages(db, user_id)
            for msg in pending_msgs:
                sender_name = "Server" if msg.sender_id is None else f"User {msg.sender_id}"
                text_msg = f"[Offline - {sender_name}] {msg.content}"
                success = await connection_manager.send_personal_message(text_msg, user_id)
                if success:
                    await MessageService.mark_as_delivered(db, msg)
            await db.commit()

        # Send welcome message
        await connection_manager.send_personal_message(
            f"🎉 Welcome {username}! Commands:\n"
            "• Direct message: receiver_id:message\n"
            "• Broadcast: broadcast:message\n"
            "• NATS Direct: nats:receiver_id:message", 
            user_id
        )

        while True:
            data = await websocket.receive_text()
            if ":" not in data:
                await connection_manager.send_personal_message(
                    "❌ Invalid format. Use:\n"
                    "• Direct message: 'user_id:message'\n"
                    "• Broadcast: 'broadcast:message'\n"
                    "• NATS Direct: 'nats:user_id:message'", 
                    user_id
                )
                continue

            # Parse command
            parts = data.split(":", 2)
            if len(parts) < 2:
                await connection_manager.send_personal_message("❌ Invalid message format", user_id)
                continue
            
            command = parts[0].lower().strip()
            content = parts[-1].strip()
            
            if not content:
                await connection_manager.send_personal_message("❌ Empty message not allowed", user_id)
                continue

            async with AsyncSessionLocal() as db:
                if command == "broadcast":
                    # 🚀 NATS-powered broadcast
                    await publish_broadcast(content, sender_info=username)
                    
                    # Still save to DB for offline users
                    result = await db.execute(text("SELECT id FROM users WHERE id != :uid"), 
                                              {"uid": user_id})
                    users = result.fetchall()
                    for (uid,) in users:
                        await MessageService.save_message(db, sender_id=user_id, receiver_id=uid,
                                                          content=f"[Broadcast] {content}")
                    await db.commit()

                    await connection_manager.send_personal_message(
                        "✅ Broadcast published via NATS", user_id
                    )
                
                elif command == "nats":
                    # 🚀 NATS-powered direct message
                    if len(parts) != 3:
                        await connection_manager.send_personal_message(
                            "❌ NATS format: 'nats:receiver_id:message'", user_id
                        )
                        continue
                    
                    try:
                        receiver_id = int(parts[1])
                        result = await db.execute(text("SELECT username FROM users WHERE id = :uid"), 
                                                  {"uid": receiver_id})
                        receiver_row = result.fetchone()
                        if not receiver_row:
                            await connection_manager.send_personal_message(f"❌ User {receiver_id} does not exist", user_id)
                            continue
                        
                        # Publish via NATS
                        await publish_direct_message(content, receiver_id, sender_info=username)
                        
                        # Save to DB
                        await MessageService.save_message(db, sender_id=user_id, receiver_id=receiver_id, content=content)
                        await db.commit()
                        
                        await connection_manager.send_personal_message(
                            f"✅ NATS direct message sent to user {receiver_id}", user_id
                        )
                        
                    except ValueError:
                        await connection_manager.send_personal_message(
                            "❌ Invalid receiver ID for NATS message", user_id
                        )
                
                else:
                    # Traditional direct message (local WebSocket only)
                    try:
                        receiver_id = int(command)
                        result = await db.execute(text("SELECT username FROM users WHERE id = :uid"), 
                                                  {"uid": receiver_id})
                        receiver_row = result.fetchone()
                        if not receiver_row:
                            await connection_manager.send_personal_message(f"❌ User {receiver_id} does not exist", user_id)
                            continue
                        receiver_name = receiver_row[0]

                        msg = await MessageService.save_message(db, sender_id=user_id,
                                                                receiver_id=receiver_id, content=content)
                        if connection_manager.is_online(receiver_id):
                            success = await connection_manager.send_personal_message(f"[{username}] {content}", receiver_id)
                            if success:
                                await MessageService.mark_as_delivered(db, msg)
                                await db.commit()
                                await connection_manager.send_personal_message(
                                    f"✅ Local message delivered to {receiver_name}", user_id
                                )
                            else:
                                await db.commit()
                                await connection_manager.send_personal_message(
                                    f"⚠️ Failed to deliver to {receiver_name}", user_id
                                )
                        else:
                            await db.commit()
                            await connection_manager.send_personal_message(
                                f"📬 Message queued for offline user {receiver_name}", user_id
                            )
                    except ValueError:
                        await connection_manager.send_personal_message(
                            "❌ Invalid receiver ID. Format: 'user_id:message'", user_id
                        )

    except WebSocketDisconnect:
        print(f"❌ User {user_id} ({username}) disconnected")
    finally:
        connection_manager.disconnect(user_id)
