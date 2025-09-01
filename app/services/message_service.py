from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from app.models.message import Message, MessageStatus
from datetime import datetime

class MessageService:
    @staticmethod
    async def save_message(db: AsyncSession, sender_id: int, receiver_id: int, content: str):
        msg = Message(
            sender_id=sender_id,
            receiver_id=receiver_id,
            content=content,
            status=MessageStatus.pending
        )
        db.add(msg)
        await db.commit()
        await db.refresh(msg)
        return msg

    @staticmethod
    async def mark_as_delivered(db: AsyncSession, message: Message):
        message.status = MessageStatus.delivered
        message.delivered_at = datetime.utcnow()
        db.add(message)
        # Don't commit here - let caller handle transaction

    @staticmethod
    async def get_pending_messages(db: AsyncSession, user_id: int):
        result = await db.execute(
            select(Message).where(
                Message.receiver_id == user_id,
                Message.status == MessageStatus.pending
            ).order_by(Message.created_at)  # Deliver in chronological order
        )
        return result.scalars().all()