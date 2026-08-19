"""Alchemy gold-layer client (Oracle serving + optional HTTP API)."""

from __future__ import annotations

import logging
from typing import Any, Optional

import httpx
from sqlalchemy.orm import Session

from config import settings
from repositories.data_repository import DataRepository

logger = logging.getLogger(__name__)


class AlchemyService:
    """Read gold tables in ALCHEMY_COMPANY, with an optional HTTP fallback."""

    def __init__(self, db: Optional[Session] = None, client: Optional[httpx.Client] = None) -> None:
        self.db = db
        self.data_repo = DataRepository(db) if db is not None else None
        self.base_url = settings.alchemy_base_url
        self.client = client or httpx.Client(timeout=15.0, verify=settings.http_verify_ssl)

    def get_prospect_coverage(self, prospect_id: str) -> Optional[list[dict[str, Any]]]:
        if self.base_url:
            response = self.client.get(
                f"{self.base_url}/prospect-coverage",
                params={"prospect_id": prospect_id},
            )
            response.raise_for_status()
            return response.json()
        if self.data_repo is None:
            return None
        schema = settings.alchemy_schema
        table = "PROSPECT_COVERAGE" if settings.is_sqlite else f"{schema}.PROSPECT_COVERAGE"
        return self.data_repo.fetch_all(
            f"SELECT * FROM {table} WHERE PROSPECT_ID = :prospect_id",
            {"prospect_id": prospect_id},
        )

    def ping(self) -> bool:
        if self.data_repo is not None:
            return self.data_repo.ping()
        if not self.base_url:
            return False
        try:
            response = self.client.get(f"{self.base_url}/health")
            return response.status_code < 500
        except httpx.HTTPError as exc:
            logger.warning("Alchemy ping failed: %s", exc)
            return False
