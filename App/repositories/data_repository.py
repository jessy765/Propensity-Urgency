"""Generic data access helpers used by services that need raw table reads."""

from __future__ import annotations

import logging
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)


class DataRepository:
    """Run parameterized SQL and return row dictionaries."""

    def __init__(self, db: Session) -> None:
        self.db = db

    def fetch_all(self, sql: str, params: Optional[dict[str, Any]] = None) -> list[dict[str, Any]]:
        logger.debug("DataRepository.fetch_all sql=%s", sql)
        result = self.db.execute(text(sql), params or {})
        columns = list(result.keys())
        return [dict(zip(columns, row)) for row in result.fetchall()]

    def fetch_one(self, sql: str, params: Optional[dict[str, Any]] = None) -> Optional[dict[str, Any]]:
        rows = self.fetch_all(sql, params)
        return rows[0] if rows else None

    def execute(self, sql: str, params: Optional[dict[str, Any]] = None) -> int:
        result = self.db.execute(text(sql), params or {})
        self.db.commit()
        return result.rowcount or 0

    def ping(self) -> bool:
        try:
            self.db.execute(text("SELECT 1"))
            return True
        except Exception as exc:
            logger.warning("Database ping failed: %s", exc)
            return False
