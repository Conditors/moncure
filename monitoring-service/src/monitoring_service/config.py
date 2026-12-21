from functools import lru_cache
from typing import Self

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import URL


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_prefix="MONITORING_",
        case_sensitive=False,
        extra="ignore",
    )

    postgres_db: str = Field(min_length=1)
    postgres_user: str = Field(min_length=1)
    postgres_port: int = Field(gt=0, le=65535)
    postgres_password: SecretStr
    postgres_host: str

    db_pool_size: int = Field(gt=0, le=10)
    db_max_overflow: int = Field(ge=0, le=10)
    db_pool_timeout: int = Field(gt=0, le=60)


    rabbitmq_host: str
    rabbitmq_port: int = Field(gt=0, le=65535)
    rabbitmq_user: str = Field(min_length=1)
    rabbitmq_password: SecretStr
    rabbitmq_vhost: str = Field(min_length=1)

    outbox_batch_size: int = Field(default=10, gt=0)
    outbox_poll_interval_seconds: float = Field(default=1.0, gt=0)
    max_retry_attempts: int = Field(default=3, gt=0)

    import_collection_timeout_seconds: int = Field(default=900, gt=0)
    collection_batch_timeout_seconds: int = Field(default=900, gt=0)

    scheduled_refresh_min_interval_seconds: int = Field(default=3600, gt=0)
    breaker_condition_change_interval_seconds: int = Field(default=900, gt=0)

    max_scheduler_limit: int = Field(default=60, gt=0)
    max_competitor_limit: int = Field(default=50, gt=0)
    max_unfinished_collection_job_limit: int = Field(default=100, gt=0)
    scheduler_product_fetch_limit: int = Field(default=100, gt=0)
    scheduler_interval_seconds: int = Field(default=10, gt=0)

    @model_validator(mode="after")
    def validate_scheduler_capacity(self) -> Self:
        if self.max_competitor_limit > min(
            self.max_scheduler_limit, self.max_unfinished_collection_job_limit
        ):
            raise ValueError("Scheduler budgets must fit the maximum competitor count")
        return self

    @property
    def postgres_url(self) -> URL:
        return URL.create(
            drivername="postgresql+asyncpg",
            username=self.postgres_user,
            password=self.postgres_password.get_secret_value(),
            host=self.postgres_host,
            port=self.postgres_port,
            database=self.postgres_db,
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
