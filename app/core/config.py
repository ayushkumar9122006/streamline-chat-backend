"""StreamLine Configuration Module"""
from typing import List, Optional
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    PROJECT_NAME: str = "StreamLine"
    PROJECT_DESCRIPTION: str = "Enterprise-Grade Event-Driven Real-Time Chat Engine"
    VERSION: str = "1.0.0"
    API_V1_STR: str = "/api/v1"

    # Security & JWT
    SECRET_KEY: str = "streamline_enterprise_super_secret_jwt_key_2026_production"
    ALGORITHM: str = "HS256"
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 60 * 24  # 24 hours

    # Database (PostgreSQL with asyncpg)
    DATABASE_URL: str = "postgresql+asyncpg://streamline:streamline_secret@db:5432/streamline_db"
    DATABASE_POOL_SIZE: int = 20
    DATABASE_MAX_OVERFLOW: int = 10

    # Redis Cache & Presence
    REDIS_URL: str = "redis://redis:6379/0"
    PRESENCE_TTL_SECONDS: int = 60
    TYPING_TTL_SECONDS: int = 5

    # Apache Kafka Broker & Topics
    KAFKA_BOOTSTRAP_SERVERS: str = "kafka:9092"
    KAFKA_TOPIC_MESSAGES: str = "workspace-messages"
    KAFKA_TOPIC_DLQ: str = "workspace-messages-dlq"
    KAFKA_CONSUMER_GROUP: str = "streamline-message-consumers"
    KAFKA_MAX_RETRIES: int = 3
    KAFKA_RETRY_BACKOFF_SECONDS: float = 0.5

    # CORS
    CORS_ORIGINS: List[str] = ["*"]

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=True,
        extra="allow",
    )


settings = Settings()
