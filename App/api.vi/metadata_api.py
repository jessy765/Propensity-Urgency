"""Alchemy table metadata API."""

from fastapi import Depends
from sqlalchemy.orm import Session

from base import create_router, ok
from db.session import get_db
from services.metadata_service import MetadataService

router = create_router("/metadata", ["metadata"])


@router.get("/tables")
def list_tables(db: Session = Depends(get_db)) -> dict:
    return ok(MetadataService(db).list_tables())


@router.get("/tables/{table_name}")
def get_table(table_name: str, db: Session = Depends(get_db)) -> dict:
    return ok(MetadataService(db).get_table(table_name))
