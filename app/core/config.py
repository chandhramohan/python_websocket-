class Settings:
    DATABASE_URL = "mysql+aiomysql://chatuser:MyNewPass1432!@localhost/chatdb"

settings = Settings()

# ===================================
# app/core/database.py (Fixed version)
# ===================================
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
from sqlalchemy.orm import declarative_base
from app.core.config import settings

# Use the settings from config
engine = create_async_engine(settings.DATABASE_URL, echo=True, future=True)
AsyncSessionLocal = async_sessionmaker(bind=engine, expire_on_commit=False)

Base = declarative_base()

async def get_db():
    async with AsyncSessionLocal() as session:
        yield session