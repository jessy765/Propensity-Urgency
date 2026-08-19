"""Generic data service wrapping DataRepository."""

from __future__ import annotations

from typing import Any, Optional

from sqlalchemy.orm import Session

from repositories.data_repository import DataRepository


class DataService:
    """Thin business layer for ad-hoc reads used by health and admin APIs."""

    def __init__(self, db: Session) -> None:
        self.repo = DataRepository(db)

    def query(self, sql: str, params: Optional[dict[str, Any]] = None) -> list[dict[str, Any]]:
        return self.repo.fetch_all(sql, params)

    def ping(self) -> bool:
        return self.repo.ping()
