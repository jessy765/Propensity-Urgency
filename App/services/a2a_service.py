"""Application-to-application (A2A) gateway client."""

from __future__ import annotations

import logging
from typing import Any, Optional

import httpx

from config import settings

logger = logging.getLogger(__name__)


class A2AService:
    """Call downstream SGS agents and partner APIs through the A2A gateway."""

    def __init__(self, client: Optional[httpx.Client] = None) -> None:
        self.base_url = settings.a2a_base_url
        self.client = client or httpx.Client(
            timeout=settings.a2a_timeout_seconds,
            verify=settings.http_verify_ssl,
        )

    def invoke(self, agent: str, payload: dict[str, Any]) -> dict[str, Any]:
        if not self.base_url:
            raise RuntimeError("A2A_BASE_URL is not configured")
        url = f"{self.base_url}/agents/{agent}/invoke"
        logger.info("A2A invoke agent=%s", agent)
        response = self.client.post(url, json=payload)
        response.raise_for_status()
        return response.json()

    def notify_rm_assignment(self, prospect_id: str, rm_cai_id: str) -> dict[str, Any]:
        return self.invoke(
            "rm-assignment",
            {"prospect_id": prospect_id, "rm_cai_id": rm_cai_id, "source": "sgs-filter-api"},
        )

    def ping(self) -> bool:
        if not self.base_url:
            return False
        try:
            response = self.client.get(f"{self.base_url}/health")
            return response.status_code < 500
        except httpx.HTTPError as exc:
            logger.warning("A2A ping failed: %s", exc)
            return False
