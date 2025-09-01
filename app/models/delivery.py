# app/models/delivery.py
from sqlalchemy import Column, Integer, ForeignKey, Enum
from app.core.database import Base
import enum

class DeliveryStatus(str, enum.Enum):
    pending = "pending"
    delivered = "delivered"

class Delivery(Base):
    __tablename__ = "deliveries"

    id = Column(Integer, primary_key=True, index=True)
    message_id = Column(Integer, ForeignKey("messages.id"))
    user_id = Column(Integer, index=True)
    status = Column(Enum(DeliveryStatus), default=DeliveryStatus.pending)
