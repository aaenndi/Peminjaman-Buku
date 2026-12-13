from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_b_db_path: str = "/data/app_b.db"
    service_auth_token: str = "demo-service-token-g02-local-only"

    demo_operator_b_username: str = "petugas1"
    demo_operator_b_password: str = "demo-operator-b-123"
    auth_secret_key: str = "demo-jwt-secret-g02-local-only"

    rabbitmq_url: str = "amqp://eai_user:eai_demo_pass@rabbitmq:5672/"
    rabbitmq_mgmt_url: str = "http://rabbitmq:15672"
    rabbitmq_default_user: str = "eai_user"
    rabbitmq_default_pass: str = "eai_demo_pass"
    rabbitmq_command_queue: str = "loan.reserve_copy.command"
    rabbitmq_retry_queue: str = "loan.reserve_copy.retry"
    rabbitmq_failed_queue: str = "loan.reserve_copy.failed"
    rabbitmq_max_retries: int = 3
    rabbitmq_retry_delay_ms: int = 3000

    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_topic_reservation_status: str = "reservation.status.changed"

    outbox_poll_interval_seconds: float = 1.0
    grpc_bind_addr: str = "0.0.0.0:50051"


@lru_cache
def get_settings() -> Settings:
    return Settings()
