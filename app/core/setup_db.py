
import asyncio
import aiohttp

async def setup_database():
    """Create initial users for testing"""
    base_url = "http://127.0.0.1:8000/api"
    
    test_users = [
        {"username": "alice"},
        {"username": "bob"}, 
        {"username": "charlie"},
        {"username": "diana"}
    ]
    
    print("🚀 Setting up test users...")
    
    async with aiohttp.ClientSession() as session:
        for user_data in test_users:
            try:
                async with session.post(f"{base_url}/users", json=user_data) as response:
                    if response.status == 200:
                        user = await response.json()
                        print(f"✅ Created: {user}")
                    elif response.status == 400:
                        print(f"ℹ️ User {user_data['username']} already exists")
                    else:
                        text = await response.text()
                        print(f"❌ Failed to create {user_data['username']}: {text}")
            except Exception as e:
                print(f"❌ Error creating {user_data['username']}: {e}")
    
    # Show all users
    try:
        async with session.get(f"{base_url}/users") as response:
            if response.status == 200:
                users = await response.json()
                print("\n📋 All Users:")
                for user in users:
                    print(f"   {user['id']}: {user['username']}")
            else:
                print("❌ Failed to fetch users")
    except Exception as e:
        print(f"❌ Error fetching users: {e}")

if __name__ == "__main__":
    print("Make sure your server is running first!")
    asyncio.run(setup_database())

# ===================================
# Testing Instructions
# ===================================
"""
TESTING STEPS:

1. Start your server:
   python app/main.py

2. Set up test users (optional - server creates them automatically):
   python setup_db.py

3. Test offline message scenario:
   
   Step A: Start client 1
   python enhanced_client.py
   # Select user ID 1 (alice)
   
   Step B: Send broadcast while user 2 is offline
   [alice] > broadcast:Hello offline users!
   
   Step C: Start client 2 
   python enhanced_client.py  
   # Select user ID 2 (bob)
   # bob should receive the offline broadcast message
   
   Step D: Test direct messages
   [alice] > 2:Direct message to bob
   [bob] > 1:Reply to alice

4. Test real-time broadcasting:
   - Have both clients connected
   - Send broadcast from one client
   - Other client should receive immediately

Your database should now have users with proper IDs that match your client connections!
"""