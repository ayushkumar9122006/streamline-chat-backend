"""Kafka Consumer Worker with Exponential Backoff Retry and DLQ Routing"""
import asyncio
import json
import logging
from typing import Any, Dict, Optional
from aiokafka import AIOKafkaConsumer

from app.core.database import AsyncSessionLocal
from app.kafka.config import (
    BOOTSTRAP_SERVERS,
    CONSUMER_GROUP,
    MAX_RETRIES,
    RETRY_BACKOFF_SECONDS,
    TOPIC_WORKSPACE_MESSAGES,
)
from app.kafka.dlq import dlq_handler
from app.models.domain import DeliveryStatus, Message

logger = logging.getLogger("streamline.kafka.consumer")


class KafkaConsumerWorker:
    """Consumes real-time events from `workspace-messages`, persists chat messages

    atomically to PostgreSQL, and routes persistent failures to `workspace-messages-dlq`.
    """

    def __init__(
        self,
        bootstrap_servers: str = BOOTSTRAP_SERVERS,
        group_id: str = CONSUMER_GROUP,
        topic: str = TOPIC_WORKSPACE_MESSAGES,
        session_factory=AsyncSessionLocal,
    ):
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.topic = topic
        self.session_factory = session_factory
        self.consumer: Optional[AIOKafkaConsumer] = None
        self._running = False
        self._task: Optional[asyncio.Task] = None
        self.processed_count = 0

    async def start(self) -> None:
        """Start consumer background loop."""
        try:
            self.consumer = AIOKafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.group_id,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                auto_offset_reset="earliest",
                enable_auto_commit=False,
            )
            await self.consumer.start()
            self._running = True
            self._task = asyncio.create_task(self._consume_loop())
            logger.info(
                "Kafka Consumer started for topic '%s' in group '%s'",
                self.topic,
                self.group_id,
            )
        except Exception as e:
            logger.warning(
                "Could not connect Kafka Consumer to %s (%s). Running in standby mode.",
                self.bootstrap_servers,
                str(e),
            )
            self._running = False

    async def stop(self) -> None:
        """Gracefully shut down the consumer worker."""
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self.consumer:
            try:
                await self.consumer.stop()
                logger.info("Kafka Consumer stopped.")
            except Exception as e:
                logger.warning("Error stopping Kafka consumer: %s", e)

    async def _consume_loop(self) -> None:
        """Continuous consumption loop processing messages with manual commit."""
        while self._running and self.consumer:
            try:
                msg = await self.consumer.getone()
                payload = msg.value
                room_id = int(msg.key.decode("utf-8")) if msg.key else payload.get("room_id")

                await self.process_message(payload, room_id=room_id)
                await self.consumer.commit()
                self.processed_count += 1
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Unexpected error in Kafka consumer loop: %s", e)
                await asyncio.sleep(0.5)

    async def process_message(
        self,
        payload: Dict[str, Any],
        room_id: Optional[int] = None,
    ) -> Optional[Message]:
        """Atomically persist message with retry and DLQ routing.

        If message persistence to PostgreSQL fails after maximum retries,
        the failed payload is routed to the Dead Letter Queue.
        """
        target_room_id = room_id or payload.get("room_id")
        sender_id = payload.get("sender_id")
        content = payload.get("content")

        last_exception = None
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                async with self.session_factory() as session:
                    db_message = Message(
                        room_id=target_room_id,
                        sender_id=sender_id,
                        content=content,
                        delivery_status=DeliveryStatus.DELIVERED.value,
                    )
                    session.add(db_message)
                    await session.commit()
                    await session.refresh(db_message)
                    logger.debug(
                        "Successfully persisted message id=%d to DB on attempt %d",
                        db_message.id,
                        attempt,
                    )
                    return db_message
            except Exception as exc:
                last_exception = exc
                logger.warning(
                    "Persistence attempt %d/%d failed for room %s sender %s: %s",
                    attempt,
                    MAX_RETRIES,
                    target_room_id,
                    sender_id,
                    str(exc),
                )
                if attempt < MAX_RETRIES:
                    backoff = RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1))
                    await asyncio.sleep(backoff)

        # Max retries exceeded -> Safely route payload to Dead Letter Queue
        logger.error(
            "Max retries (%d) exceeded for payload. Routing to Dead Letter Queue.",
            MAX_RETRIES,
        )
        await dlq_handler.route_to_dlq(
            failed_payload=payload,
            error=last_exception or Exception("Unknown DB persistence failure"),
            retry_count=MAX_RETRIES,
            room_id=target_room_id,
        )
        return None


kafka_consumer = KafkaConsumerWorker()
