"""Protegrity protect / unprotect for PII fields returned by the API."""

from __future__ import annotations

import logging
from typing import Any, Optional

import httpx

from config import settings

logger = logging.getLogger(__name__)

PII_FIELDS = ("rm_email", "me_email", "rm_name", "me_name")


class ProtegrityService:
    """Tokenize and detokenize sensitive banker / prospect fields."""

    def __init__(self, client: Optional[httpx.Client] = None) -> None:
        self.base_url = settings.protegrity_base_url
        self.client = client or httpx.Client(
            timeout=settings.protegrity_timeout_seconds,
            verify=settings.http_verify_ssl,
        )

    def _call(self, operation: str, data_element: str, value: str) -> str:
        if not self.base_url:
            return value
        url = f"{self.base_url}/{operation}"
        response = self.client.post(
            url,
            json={"data_element": data_element, "value": value},
        )
        response.raise_for_status()
        body = response.json()
        return body.get("value", value)

    def protect(self, data_element: str, value: Optional[str]) -> Optional[str]:
        if value is None or value == "":
            return value
        return self._call("protect", data_element, value)

    def unprotect(self, data_element: str, value: Optional[str]) -> Optional[str]:
        if value is None or value == "":
            return value
        return self._call("unprotect", data_element, value)

    def protect_record(self, record: dict[str, Any]) -> dict[str, Any]:
        protected = dict(record)
        for field in PII_FIELDS:
            if field in protected and protected[field]:
                protected[field] = self.protect(field, str(protected[field]))
        return protected

    def ping(self) -> bool:
        if not self.base_url:
            return True
        try:
            response = self.client.get(f"{self.base_url}/health")
            return response.status_code < 500
        except httpx.HTTPError as exc:
            logger.warning("Protegrity ping failed: %s", exc)
            return False
