from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from sqlalchemy import text
from app.core.database import AsyncSessionLocal
from app.services.connection_manager import connection_manager
from app.services.message_service import MessageService
from app.services.nats_services import publish_broadcast, publish_direct_message, publish_multi_user_message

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

        # Send enhanced welcome message
        await connection_manager.send_personal_message(
            f"🎉 Welcome {username}! Commands:\n"
            "• Direct message: receiver_id:message\n"
            "• Broadcast: broadcast:message\n"
            "• Multi-user: multi:1,2,3:message (select specific users)\n"
            "• NATS Direct: nats:receiver_id:message\n"
            "• NATS Multi: natsmulti:1,2,3:message\n"
            "• List users: listusers", 
            user_id
        )

        while True:
            data = await websocket.receive_text()
            
            # Handle special commands first
            if data.lower().strip() == "listusers":
                async with AsyncSessionLocal() as db:
                    result = await db.execute(text("SELECT id, username FROM users ORDER BY id"))
                    users = result.fetchall()
                    user_list = "\n".join([f"   {uid}: {uname}" for uid, uname in users])
                    online_users = connection_manager.get_online_users()
                    online_status = "\n".join([f"   User {uid}: {'🟢 Online' if uid in online_users else '🔴 Offline'}" for uid, _ in users])
                    
                    await connection_manager.send_personal_message(
                        f"📋 Available Users:\n{user_list}\n\n📊 Status:\n{online_status}", 
                        user_id
                    )
                continue
            
            if ":" not in data:
                await connection_manager.send_personal_message(
                    "❌ Invalid format. Use:\n"
                    "• Direct: 'user_id:message'\n"
                    "• Broadcast: 'broadcast:message'\n"
                    "• Multi-user: 'multi:1,2,3:message'\n"
                    "• NATS Direct: 'nats:user_id:message'\n"
                    "• NATS Multi: 'natsmulti:1,2,3:message'\n"
                    "• List users: 'listusers'", 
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
                    # 🚀 NATS-powered broadcast to ALL users
                    await publish_broadcast(content, sender_info=username, sender_id=user_id)
                    
                    # Still save to DB for offline users
                    result = await db.execute(text("SELECT id FROM users WHERE id != :uid"), 
                                              {"uid": user_id})
                    users = result.fetchall()
                    for (uid,) in users:
                        await MessageService.save_message(db, sender_id=user_id, receiver_id=uid,
                                                          content=f"[Broadcast] {content}")
                    await db.commit()

                    await connection_manager.send_personal_message(
                        f"✅ Broadcast sent to all users via NATS", user_id
                    )
                
                elif command == "multi":
                    # 🎯 Multi-user targeting (Local WebSocket)
                    if len(parts) != 3:
                        await connection_manager.send_personal_message(
                            "❌ Multi format: 'multi:1,2,3:message' (comma-separated user IDs)", user_id
                        )
                        continue
                    
                    try:
                        # Parse target user IDs
                        target_ids_str = parts[1].strip()
                        target_ids = [int(x.strip()) for x in target_ids_str.split(",") if x.strip()]
                        
                        if not target_ids:
                            await connection_manager.send_personal_message("❌ No valid user IDs provided", user_id)
                            continue
                        
                        if user_id in target_ids:
                            await connection_manager.send_personal_message("❌ Cannot send message to yourself", user_id)
                            continue
                        
                        # Validate all target users exist
                        placeholders = ",".join([":id" + str(i) for i in range(len(target_ids))])
                        params = {f"id{i}": target_ids[i] for i in range(len(target_ids))}
                        
                        result = await db.execute(
                            text(f"SELECT id, username FROM users WHERE id IN ({placeholders})"),
                            params
                        )
                        valid_users = result.fetchall()
                        valid_ids = [uid for uid, _ in valid_users]
                        invalid_ids = [uid for uid in target_ids if uid not in valid_ids]
                        
                        if invalid_ids:
                            await connection_manager.send_personal_message(
                                f"❌ Invalid user IDs: {invalid_ids}", user_id
                            )
                            continue
                        
                        # Send to target users
                        delivered_count = 0
                        queued_count = 0
                        
                        for target_id in valid_ids:
                            # Save message to database
                            msg = await MessageService.save_message(
                                db, sender_id=user_id, receiver_id=target_id, 
                                content=f"[Multi-cast] {content}"
                            )
                            
                            # Try immediate delivery
                            if connection_manager.is_online(target_id):
                                success = await connection_manager.send_personal_message(
                                    f"[Multi-cast from {username}] {content}", target_id
                                )
                                if success:
                                    await MessageService.mark_as_delivered(db, msg)
                                    delivered_count += 1
                                else:
                                    queued_count += 1
                            else:
                                queued_count += 1
                        
                        await db.commit()
                        
                        # Get usernames for confirmation
                        target_names = [uname for uid, uname in valid_users]
                        await connection_manager.send_personal_message(
                            f"✅ Multi-cast sent to: {', '.join(target_names)}\n"
                            f"📊 Delivered: {delivered_count}, Queued: {queued_count}", 
                            user_id
                        )
                        
                    except ValueError as e:
                        await connection_manager.send_personal_message(
                            "❌ Invalid user ID format. Use: multi:1,2,3:message", user_id
                        )
                
                elif command == "natsmulti":
                    # 🚀 NATS-powered multi-user targeting
                    if len(parts) != 3:
                        await connection_manager.send_personal_message(
                            "❌ NATS Multi format: 'natsmulti:1,2,3:message'", user_id
                        )
                        continue
                    
                    try:
                        target_ids_str = parts[1].strip()
                        target_ids = [int(x.strip()) for x in target_ids_str.split(",") if x.strip()]
                        
                        if not target_ids:
                            await connection_manager.send_personal_message("❌ No valid user IDs provided", user_id)
                            continue
                        
                        if user_id in target_ids:
                            target_ids.remove(user_id)  # Remove sender from targets
                        
                        # Validate users exist
                        placeholders = ",".join([":id" + str(i) for i in range(len(target_ids))])
                        params = {f"id{i}": target_ids[i] for i in range(len(target_ids))}
                        
                        result = await db.execute(
                            text(f"SELECT id, username FROM users WHERE id IN ({placeholders})"),
                            params
                        )
                        valid_users = result.fetchall()
                        valid_ids = [uid for uid, _ in valid_users]
                        
                        if not valid_ids:
                            await connection_manager.send_personal_message("❌ No valid target users found", user_id)
                            continue
                        
                        # Publish via NATS for each user
                        success_count = 0
                        for target_id in valid_ids:
                            success = await publish_multi_user_message(
                                content, target_id, sender_info=username, sender_id=user_id
                            )
                            if success:
                                success_count += 1
                            
                            # Also save to database
                            await MessageService.save_message(
                                db, sender_id=user_id, receiver_id=target_id, 
                                content=f"[NATS Multi] {content}"
                            )
                        
                        await db.commit()
                        
                        target_names = [uname for uid, uname in valid_users if uid in valid_ids]
                        await connection_manager.send_personal_message(
                            f"✅ NATS multi-cast sent to: {', '.join(target_names)}\n"
                            f"📊 NATS Success: {success_count}/{len(valid_ids)}", 
                            user_id
                        )
                        
                    except ValueError:
                        await connection_manager.send_personal_message(
                            "❌ Invalid format. Use: natsmulti:1,2,3:message", user_id
                        )
                
                elif command == "nats":
                    # 🚀 NATS-powered direct message (existing functionality)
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
                        await publish_direct_message(content, receiver_id, sender_info=username, sender_id=user_id)
                        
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
                    # Traditional direct message (existing functionality)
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