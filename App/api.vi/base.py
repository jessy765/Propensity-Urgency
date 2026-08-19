"""Shared API helpers: response envelope and router factory."""

from __future__ import annotations

from typing import Any, Optional

from fastapi import APIRouter, HTTPException, status
from pydantic import BaseModel

from config import settings


class APIEnvelope(BaseModel):
    success: bool = True
    message: str = "ok"
    data: Any = None
    error: Optional[str] = None


def create_router(prefix: str, tags: list[str]) -> APIRouter:
    return APIRouter(prefix=f"{settings.api_prefix}{prefix}", tags=tags)


def ok(data: Any = None, message: str = "ok") -> dict[str, Any]:
    return APIEnvelope(success=True, message=message, data=data).model_dump()


def not_found(detail: str) -> None:
    raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=detail)


def bad_request(detail: str) -> None:
    raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=detail)
