# app/models/user.py

from sqlalchemy import Column, Integer, String
from app.core.database import Base

class User(Base):
    __tablename__ = "users"

    id = Column(Integer, primary_key=True, index=True, autoincrement=True)
    username = Column(String(50), unique=True, nullable=False)

    def __repr__(self):
        return f"<User(id={self.id}, username={self.username})>"
