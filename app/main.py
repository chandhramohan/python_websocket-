import uvicorn
import asyncio
from fastapi import FastAPI
from sqlalchemy import text
from app.rotes import routes, websocket_routes
from app.core.database import engine, Base, AsyncSessionLocal
from app.services.connection_manager import connection_manager
from app.models.message import Message, MessageStatus
from app.services.nats_services import init_nats, publish_broadcast

app = FastAPI(title="Chat WebSocket App")

# Include HTTP and WebSocket routes
app.include_router(routes.router, prefix="/api", tags=["http"])
app.include_router(websocket_routes.router, tags=["websocket"])

# -----------------------------
# Server broadcast loop - now uses NATS with fallback
# -----------------------------
async def server_input_loop():
    """Server admin broadcast using NATS with fallback"""
    while True:
        try:
            msg_text = await asyncio.to_thread(input, "Enter message to broadcast: ")
            if not msg_text.strip():
                continue

            # Try NATS first, fallback to local if needed
            nats_success = await publish_broadcast(msg_text, sender_info="Server Admin")
            
            if not nats_success:
                # If NATS failed, also save to database for offline users
                async with AsyncSessionLocal() as db:
                    result = await db.execute(text("SELECT id FROM users ORDER BY id"))
                    user_rows = result.fetchall()
                    
                    if user_rows:
                        for (uid,) in user_rows:
                            msg = Message(
                                sender_id=None,  # server message
                                receiver_id=uid,
                                content=msg_text,
                                status=MessageStatus.pending
                            )
                            db.add(msg)
                        await db.commit()
                        print(f"💾 Saved broadcast to database for {len(user_rows)} users")

        except Exception as e:
            print(f"❌ Broadcast error: {e}")

# -----------------------------
# Startup event
# -----------------------------
@app.on_event("startup")
async def startup_event():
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
                ('alice'), ('bob'), ('charlie'), ('diana')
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
    
    # Start server broadcast loop
    asyncio.create_task(server_input_loop())
    print("🚀 Server ready! NATS-powered messaging active.")

if __name__ == "__main__":
    uvicorn.run(
        "app.main:app",
        host="127.0.0.1",
        port=8000,
        reload=True
    )