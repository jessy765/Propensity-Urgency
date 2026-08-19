"""Runtime settings for the SGS Banking Filter API."""

import os
from functools import lru_cache


class Settings:
    """Environment-driven config used by db, services, and API layers."""

    app_name: str = os.getenv("APP_NAME", "SGS Banking Filter API")
    app_version: str = os.getenv("APP_VERSION", "1.0.0")
    api_prefix: str = os.getenv("API_PREFIX", "/api/v1")

    # Oracle / Alchemy serving layer (gold)
    database_url: str = os.getenv("DATABASE_URL", "")
    oracle_user: str = os.getenv("ORACLE_USER", "")
    oracle_password: str = os.getenv("ORACLE_PASSWORD", "")
    oracle_host: str = os.getenv("ORACLE_HOST", "localhost")
    oracle_port: str = os.getenv("ORACLE_PORT", "1521")
    oracle_service: str = os.getenv("ORACLE_SERVICE", "ALCHEMY")
    alchemy_schema: str = os.getenv("ALCHEMY_SCHEMA", "ALCHEMY_COMPANY")

    # External systems
    sdp_base_url: str = os.getenv("SDP_BASE_URL", "").rstrip("/")
    sdp_timeout_seconds: float = float(os.getenv("SDP_TIMEOUT_SECONDS", "15"))
    a2a_base_url: str = os.getenv("A2A_BASE_URL", "").rstrip("/")
    a2a_timeout_seconds: float = float(os.getenv("A2A_TIMEOUT_SECONDS", "15"))
    protegrity_base_url: str = os.getenv("PROTEGRITY_BASE_URL", "").rstrip("/")
    protegrity_timeout_seconds: float = float(os.getenv("PROTEGRITY_TIMEOUT_SECONDS", "10"))
    alchemy_base_url: str = os.getenv("ALCHEMY_BASE_URL", "").rstrip("/")

    http_verify_ssl: bool = os.getenv("HTTP_VERIFY_SSL", "true").lower() == "true"

    @property
    def sqlalchemy_url(self) -> str:
        """Build a SQLAlchemy URL. Falls back to local SQLite so the API can start."""
        if self.database_url:
            return self.database_url
        if self.oracle_user and self.oracle_password:
            return (
                f"oracle+oracledb://{self.oracle_user}:{self.oracle_password}"
                f"@{self.oracle_host}:{self.oracle_port}/?service_name={self.oracle_service}"
            )
        return "sqlite:///./sgs_local.db"

    @property
    def is_sqlite(self) -> bool:
        return self.sqlalchemy_url.startswith("sqlite")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
