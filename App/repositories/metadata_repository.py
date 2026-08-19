"""Metadata lookups for tables and columns in the Alchemy schema."""

from __future__ import annotations

import logging
from typing import Any

from sqlalchemy import inspect
from sqlalchemy.orm import Session

from config import settings
from db.database import engine

logger = logging.getLogger(__name__)


class MetadataRepository:
    """Describe tables used by the banker / RM serving layer."""

    def __init__(self, db: Session) -> None:
        self.db = db
        self.inspector = inspect(engine)

    def list_tables(self) -> list[str]:
        schema = None if settings.is_sqlite else settings.alchemy_schema
        tables = self.inspector.get_table_names(schema=schema)
        logger.info("MetadataRepository.list_tables count=%d", len(tables))
        return sorted(tables)

    def get_table_columns(self, table_name: str) -> list[dict[str, Any]]:
        schema = None if settings.is_sqlite else settings.alchemy_schema
        columns = self.inspector.get_columns(table_name, schema=schema)
        return [
            {
                "name": col["name"],
                "type": str(col["type"]),
                "nullable": col.get("nullable", True),
                "default": str(col.get("default")) if col.get("default") is not None else None,
            }
            for col in columns
        ]

    def get_table_metadata(self, table_name: str) -> dict[str, Any]:
        return {
            "schema": None if settings.is_sqlite else settings.alchemy_schema,
            "table_name": table_name,
            "columns": self.get_table_columns(table_name),
        }
