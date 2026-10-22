"""Dead Letter Queue (DLQ) Error Handler for Unprocessable Messages"""
from datetime import datetime, timezone
import logging
from typing import Any, Dict, Optional
from app.kafka.config import TOPIC_WORKSPACE_MESSAGES, TOPIC_WORKSPACE_MESSAGES_DLQ

logger = logging.getLogger("streamline.kafka.dlq")


class DeadLetterQueueHandler:
    """Safely captures failed message payloads and routes them to a Dead Letter Queue (DLQ)

    topic to prevent poison-pill message loops or consumer deadlocks.
    """

    def __init__(self, producer_service=None):
        self.producer_service = producer_service
        self.dlq_audit_log = []

    def set_producer(self, producer_service) -> None:
        self.producer_service = producer_service

    async def route_to_dlq(
        self,
        failed_payload: Dict[str, Any],
        error: Exception,
        retry_count: int,
        room_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Construct Dead Letter Queue record and publish to the DLQ topic."""
        dlq_record = {
            "failed_payload": failed_payload,
            "error_type": type(error).__name__,
            "error_message": str(error),
            "retry_attempts": retry_count,
            "original_topic": TOPIC_WORKSPACE_MESSAGES,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

        logger.error(
            "Routing poison payload to DLQ [%s] after %d retries. Error: %s",
            TOPIC_WORKSPACE_MESSAGES_DLQ,
            retry_count,
            str(error),
        )

        self.dlq_audit_log.append(dlq_record)

        if self.producer_service:
            key_str = str(room_id) if room_id is not None else "dlq-error"
            await self.producer_service.publish_raw(
                topic=TOPIC_WORKSPACE_MESSAGES_DLQ,
                key=key_str.encode("utf-8"),
                payload=dlq_record,
            )

        return dlq_record


dlq_handler = DeadLetterQueueHandler()
