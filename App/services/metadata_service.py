"""Metadata service for Alchemy table / column discovery."""

from __future__ import annotations

from typing import Any

from sqlalchemy.orm import Session

from repositories.metadata_repository import MetadataRepository


KNOWN_TABLES = ("PROSPECT_COVERAGE", "RM_PROFILE")


class MetadataService:
    def __init__(self, db: Session) -> None:
        self.repo = MetadataRepository(db)

    def list_tables(self) -> list[str]:
        tables = self.repo.list_tables()
        return tables or list(KNOWN_TABLES)

    def get_table(self, table_name: str) -> dict[str, Any]:
        return self.repo.get_table_metadata(table_name.upper())
