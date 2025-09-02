import uvicorn
import asyncio
from fastapi import FastAPI
from sqlalchemy import text
from app.rotes import routes, websocket_routes
from app.core.database import engine, Base, AsyncSessionLocal
from app.services.connection_manager import connection_manager
from app.models.message import Message, MessageStatus
from app.services.nats_services import (
    init_nats, publish_broadcast, publish_multi_user_message, 
    publish_targeted_server_message
)

app = FastAPI(title="Chat WebSocket App - Enhanced Multi-User")

# Include HTTP and WebSocket routes
app.include_router(routes.router, prefix="/api", tags=["http"])
app.include_router(websocket_routes.router, tags=["websocket"])

# -----------------------------
# Enhanced server broadcast loop with multi-user targeting
# -----------------------------
async def show_admin_menu():
    """Display admin menu options"""
    print("\n" + "="*50)
    print("🎛️  SERVER ADMIN CONSOLE")
    print("="*50)
    print("Commands:")
    print("  all:message          - Broadcast to ALL users")
    print("  multi:1,2,3:message  - Send to specific users (comma-separated IDs)")
    print("  users                - List all users and their status")
    print("  online               - Show online users only")
    print("  help                 - Show this menu")
    print("  quit                 - Exit server")
    print("="*50)

async def show_users_status():
    """Show all users and their online/offline status"""
    try:
        async with AsyncSessionLocal() as db:
            result = await db.execute(text("SELECT id, username FROM users ORDER BY id"))
            users = result.fetchall()
            
            if not users:
                print("📋 No users found in database")
                return
            
            online_users = connection_manager.get_online_users()
            
            print("\n📋 All Users Status:")
            print("-" * 40)
            for user_id, username in users:
                status = "🟢 Online" if user_id in online_users else "🔴 Offline"
                print(f"   {user_id:2d}: {username:15s} {status}")
            print("-" * 40)
            print(f"Total: {len(users)} users | Online: {len(online_users)}")
            
    except Exception as e:
        print(f"❌ Error fetching users: {e}")

async def show_online_users():
    """Show only online users"""
    try:
        online_users = connection_manager.get_online_users()
        
        if not online_users:
            print("📋 No users currently online")
            return
        
        async with AsyncSessionLocal() as db:
            # Get usernames for online users
            placeholders = ",".join([f":id{i}" for i in range(len(online_users))])
            params = {f"id{i}": online_users[i] for i in range(len(online_users))}
            
            result = await db.execute(
                text(f"SELECT id, username FROM users WHERE id IN ({placeholders}) ORDER BY id"),
                params
            )
            online_user_data = result.fetchall()
            
            print("\n🟢 Online Users:")
            print("-" * 30)
            for user_id, username in online_user_data:
                print(f"   {user_id:2d}: {username}")
            print("-" * 30)
            print(f"Total online: {len(online_users)}")
            
    except Exception as e:
        print(f"❌ Error fetching online users: {e}")

async def server_input_loop():
    """Enhanced server admin broadcast with multi-user targeting"""
    # Show initial menu
    await show_admin_menu()
    
    while True:
        try:
            print("\n🎛️  Admin Command: ", end="")
            command = await asyncio.to_thread(input)
            command = command.strip()
            
            if not command:
                continue
            
            # Handle special commands
            if command.lower() == "quit":
                print("👋 Shutting down server...")
                break
            elif command.lower() == "help":
                await show_admin_menu()
                continue
            elif command.lower() == "users":
                await show_users_status()
                continue
            elif command.lower() == "online":
                await show_online_users()
                continue
            
            # Parse message commands
            if ":" not in command:
                print("❌ Invalid format. Use 'help' to see commands.")
                continue
            
            parts = command.split(":", 2)
            if len(parts) < 2:
                print("❌ Invalid format. Use 'help' to see commands.")
                continue
            
            command_type = parts[0].lower().strip()
            message_content = parts[-1].strip()
            
            if not message_content:
                print("❌ Empty message not allowed")
                continue
            
            # Handle different command types
            if command_type == "all":
                # Broadcast to all users
                print(f"📡 Broadcasting to all users: {message_content}")
                nats_success = await publish_broadcast(message_content, sender_info="Server Admin")
                
                if not nats_success:
                    # Fallback: save to database for offline users
                    async with AsyncSessionLocal() as db:
                        result = await db.execute(text("SELECT id FROM users ORDER BY id"))
                        user_rows = result.fetchall()
                        
                        if user_rows:
                            for (uid,) in user_rows:
                                msg = Message(
                                    sender_id=None,  # server message
                                    receiver_id=uid,
                                    content=f"[Admin Broadcast] {message_content}",
                                    status=MessageStatus.pending
                                )
                                db.add(msg)
                            await db.commit()
                            print(f"💾 Saved broadcast to database for {len(user_rows)} users")
                        else:
                            print("⚠️ No users found in database")
                else:
                    print("✅ Broadcast sent successfully via NATS")
            
            elif command_type == "multi":
                # Multi-user targeting
                if len(parts) != 3:
                    print("❌ Multi format: 'multi:1,2,3:message' (comma-separated user IDs)")
                    continue
                
                try:
                    target_ids_str = parts[1].strip()
                    target_ids = [int(x.strip()) for x in target_ids_str.split(",") if x.strip()]
                    
                    if not target_ids:
                        print("❌ No valid user IDs provided")
                        continue
                    
                    # Validate target users exist
                    async with AsyncSessionLocal() as db:
                        placeholders = ",".join([f":id{i}" for i in range(len(target_ids))])
                        params = {f"id{i}": target_ids[i] for i in range(len(target_ids))}
                        
                        result = await db.execute(
                            text(f"SELECT id, username FROM users WHERE id IN ({placeholders})"),
                            params
                        )
                        valid_users = result.fetchall()
                        valid_ids = [uid for uid, _ in valid_users]
                        invalid_ids = [uid for uid in target_ids if uid not in valid_ids]
                        
                        if invalid_ids:
                            print(f"❌ Invalid user IDs: {invalid_ids}")
                            continue
                        
                        if not valid_ids:
                            print("❌ No valid target users found")
                            continue
                        
                        # Get target usernames for display
                        target_names = [uname for uid, uname in valid_users]
                        print(f"🎯 Sending to: {', '.join(target_names)} (IDs: {valid_ids})")
                        
                        # Try NATS first
                        nats_success = await publish_multi_user_message(
                            message_content, valid_ids, sender_info="Server Admin"
                        )
                        
                        # Also save to database for offline users
                        delivered_count = 0
                        queued_count = 0
                        
                        for target_id in valid_ids:
                            msg = Message(
                                sender_id=None,  # server message
                                receiver_id=target_id,
                                content=f"[Admin Multi] {message_content}",
                                status=MessageStatus.pending
                            )
                            db.add(msg)
                            
                            # Check if delivered immediately
                            if connection_manager.is_online(target_id):
                                delivered_count += 1
                            else:
                                queued_count += 1
                        
                        await db.commit()
                        
                        if nats_success:
                            print(f"✅ Multi-user message sent via NATS")
                        else:
                            print(f"⚠️ NATS failed, using local delivery")
                        
                        print(f"📊 Status: {delivered_count} delivered immediately, {queued_count} queued")
                
                except ValueError:
                    print("❌ Invalid user ID format. Use comma-separated numbers: 1,2,3")
                except Exception as e:
                    print(f"❌ Error sending multi-user message: {e}")
            
            else:
                print(f"❌ Unknown command: {command_type}")
                print("Use 'help' to see available commands")

        except KeyboardInterrupt:
            print("\n👋 Server shutdown requested")
            break
        except Exception as e:
            print(f"❌ Server input error: {e}")

# -----------------------------
# Startup event
# -----------------------------
@app.on_event("startup")
async def startup_event():
    print("🚀 Starting Enhanced Multi-User Chat Server...")
    
    # Initialize NATS (optional)
    try:
        await init_nats()
        print("✅ NATS connected and subscribed")
    except Exception as e:
        print(f"⚠️ NATS unavailable, continuing in local mode: {e}")
    
    # Create database tables
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    print("✅ Database tables created")
    
    # Create sample users if none exist
    async with AsyncSessionLocal() as db:
        result = await db.execute(text("SELECT COUNT(*) FROM users"))
        user_count = result.scalar()
        
        if user_count == 0:
            print("📝 Creating sample users...")
            await db.execute(text("""
                INSERT INTO users (username) VALUES 
                ('alice'), ('bob'), ('charlie'), ('diana'), ('eve')
            """))
            await db.commit()
            
            # Show created users
            result = await db.execute(text("SELECT id, username FROM users ORDER BY id"))
            users = result.fetchall()
            print("✅ Sample users created:")
            for user_id, username in users:
                print(f"   User {user_id}: {username}")
        else:
            # Show existing users
            result = await db.execute(text("SELECT id, username FROM users ORDER BY id"))
            users = result.fetchall()
            print("📋 Existing users:")
            for user_id, username in users:
                print(f"   User {user_id}: {username}")
    
    # Start server admin console
    asyncio.create_task(server_input_loop())
    print("🚀 Server ready! Enhanced multi-user messaging active.")
    print("💡 Use the admin console to send targeted messages!")

@app.on_event("shutdown")
async def shutdown_event():
    """Clean shutdown"""
    print("🛑 Server shutting down...")
    try:
        from app.services.nats_services import close_nats
        await close_nats()
        print("✅ NATS connection closed")
    except Exception as e:
        print(f"⚠️ Error closing NATS: {e}")
    
    print("👋 Server shutdown complete")

if __name__ == "__main__":
    try:
        uvicorn.run(
            "app.main:app",
            host="127.0.0.1",
            port=8000,
            reload=True
        )
    except KeyboardInterrupt:
        print("\n👋 Server stopped by user")
    except Exception as e:
        print(f"❌ Server error: {e}")