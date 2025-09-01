from sqlalchemy import Column, Integer, Text, ForeignKey, Enum, TIMESTAMP
from sqlalchemy.sql import func
from app.core.database import Base
import enum

class MessageStatus(enum.Enum):
    pending = "pending"
    delivered = "delivered"

class Message(Base):
    __tablename__ = "messages"

    id = Column(Integer, primary_key=True, index=True, autoincrement=True)
    sender_id = Column(Integer, ForeignKey("users.id", ondelete="CASCADE"), nullable=True)
    receiver_id = Column(Integer, ForeignKey("users.id", ondelete="CASCADE"))
    content = Column(Text, nullable=False)
    status = Column(Enum(MessageStatus), default=MessageStatus.pending)
    created_at = Column(TIMESTAMP, server_default=func.now())
    delivered_at = Column(TIMESTAMP, nullable=True)
