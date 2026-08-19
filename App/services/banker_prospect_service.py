"""Banker-prospect business logic: RM book, fitment detail, optional SDP scores."""

from __future__ import annotations

import logging
from typing import Any, Optional

from sqlalchemy.orm import Session

from repositories.banker_prospect_repository import BankerProspectRepository
from services.protegrity_service import ProtegrityService
from services.sdp_service import SdpService

logger = logging.getLogger(__name__)


class BankerProspectService:
    """Assemble the banker view of a prospect: fitment + RM profile + PII handling."""

    def __init__(
        self,
        db: Session,
        protegrity: Optional[ProtegrityService] = None,
        sdp: Optional[SdpService] = None,
    ) -> None:
        self.repo = BankerProspectRepository(db)
        self.protegrity = protegrity or ProtegrityService()
        self.sdp = sdp or SdpService()

    def list_prospects_for_banker(
        self,
        rm_cai_id: str,
        fitment_category: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
        protect_pii: bool = True,
    ) -> dict[str, Any]:
        rm_profile = self.repo.get_rm_profile(rm_cai_id)
        rows = self.repo.list_by_rm(rm_cai_id, fitment_category, limit, offset)
        if protect_pii:
            rm_profile = self.protegrity.protect_record(rm_profile) if rm_profile else None
            rows = [self.protegrity.protect_record(row) for row in rows]
        return {
            "rm_cai_id": rm_cai_id,
            "rm_profile": rm_profile,
            "count": self.repo.count_by_rm(rm_cai_id),
            "items": rows,
        }

    def get_prospect_for_banker(
        self,
        prospect_id: str,
        rm_cai_id: Optional[str] = None,
        protect_pii: bool = True,
    ) -> dict[str, Any]:
        recommendations = self.repo.list_by_prospect(prospect_id)
        if rm_cai_id:
            recommendations = [row for row in recommendations if row.get("rm_cai_id") == rm_cai_id]
        if not recommendations:
            return {}
        if protect_pii:
            recommendations = [self.protegrity.protect_record(row) for row in recommendations]
        selected = recommendations[0]
        scores = self._optional_sdp_scores(prospect_id)
        return {
            "prospect_id": prospect_id,
            "selected_fitment": selected,
            "recommendations": recommendations,
            "scores": scores,
        }

    def get_fitment(self, prospect_id: str, rm_cai_id: str, protect_pii: bool = True) -> dict[str, Any]:
        row = self.repo.get_fitment(prospect_id, rm_cai_id)
        if not row:
            return {}
        if protect_pii:
            row = self.protegrity.protect_record(row)
        return row

    def _optional_sdp_scores(self, prospect_id: str) -> Optional[dict[str, Any]]:
        """Propensity / urgency live on SGS_LEAD_PROFILE; pull via SDP when configured."""
        try:
            profile = self.sdp.get_company_profile(prospect_id)
        except Exception as exc:
            logger.warning("SDP score lookup failed for %s: %s", prospect_id, exc)
            return None
        if not isinstance(profile, dict):
            return None
        return {
            "propensity_score": profile.get("propensity_score"),
            "urgency_score": profile.get("urgency_score"),
            "overall_score": profile.get("overall_score"),
            "business_value_score": profile.get("business_value_score"),
        }
