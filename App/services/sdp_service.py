"""HTTP client for Salesforce / SDI SDP coverage and company views."""

from __future__ import annotations

import logging
from typing import Any, Optional

import httpx

from config import settings

logger = logging.getLogger(__name__)


class SdpService:
    """Read company, coverage, and industry data from SDP."""

    def __init__(self, client: Optional[httpx.Client] = None) -> None:
        self.base_url = settings.sdp_base_url
        self.client = client or httpx.Client(
            timeout=settings.sdp_timeout_seconds,
            verify=settings.http_verify_ssl,
        )

    def _get(self, path: str, params: Optional[dict[str, Any]] = None) -> Any:
        if not self.base_url:
            logger.warning("SDP_BASE_URL is not configured")
            return None
        url = f"{self.base_url}{path}"
        response = self.client.get(url, params=params)
        response.raise_for_status()
        return response.json()

    def get_company_profile(self, family_gci: str) -> Optional[dict[str, Any]]:
        return self._get("/company-profile", {"family_gci": family_gci})

    def get_coverage(self, family_gci: str) -> Optional[dict[str, Any]]:
        return self._get("/coverage", {"family_gci": family_gci, "primary_ind": "Y"})

    def get_industry(self, family_gci: str, naics_type: str = "RISK") -> Optional[dict[str, Any]]:
        return self._get(
            "/industry",
            {"family_gci": family_gci, "naics_type": naics_type, "indicator_flag": "Y"},
        )

    def get_client_book(self, rm_cai_id: str) -> Optional[list[dict[str, Any]]]:
        """Clients currently covered by an RM (lifecycle CLI)."""
        return self._get("/coverage/clients", {"rm_cai_id": rm_cai_id, "lifecycle": "CLI"})

    def ping(self) -> bool:
        if not self.base_url:
            return False
        try:
            response = self.client.get(f"{self.base_url}/health")
            return response.status_code < 500
        except httpx.HTTPError as exc:
            logger.warning("SDP ping failed: %s", exc)
            return False
