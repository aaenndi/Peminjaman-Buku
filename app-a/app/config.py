from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_a_db_path: str = "/data/app_a.db"
    app_a_replay_db_path: str = "/data/app_a_replay_demo.db"

    app_b_base_url: str = "http://app-b:8002"
    app_b_grpc_target: str = "app-b:50051"
    service_auth_token: str = "demo-service-token-g02-local-only"

    demo_user_a_username: str = "mahasiswa1"
    demo_user_a_password: str = "demo-user-a-123"
    auth_secret_key: str = "demo-jwt-secret-g02-local-only"

    rabbitmq_url: str = "amqp://eai_user:eai_demo_pass@rabbitmq:5672/"
    rabbitmq_command_queue: str = "loan.reserve_copy.command"

    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_topic_reservation_status: str = "reservation.status.changed"
    kafka_consumer_group_a: str = "app-a-reservation-readmodel"

    rest_timeout_seconds: float = 3.0
    grpc_deadline_seconds: float = 2.0
    outbox_poll_interval_seconds: float = 1.0


@lru_cache
def get_settings() -> Settings:
    return Settings()
