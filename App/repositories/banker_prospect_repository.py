"""Banker-prospect data access against Alchemy PROSPECT_COVERAGE + RM_PROFILE."""

from __future__ import annotations

import logging
from typing import Any, Optional

from sqlalchemy import Select, func, select
from sqlalchemy.orm import Session

from db.database import ProspectCoverage, RmProfile

logger = logging.getLogger(__name__)

ACTIVE_VALUES = ("Y", "YES", "1", "TRUE", "ACTIVE")


def _coverage_to_dict(row: ProspectCoverage) -> dict[str, Any]:
    return {
        "fitment_id": row.fitment_id,
        "prospect_id": row.prospect_id,
        "rm_cai_id": row.rm_cai_id,
        "rm_name": row.rm_name,
        "me_cai_id": row.me_cai_id,
        "me_name": row.me_name,
        "capability_category": row.rm_1_capability_category,
        "geographic_category": row.rm_3_geographic_category,
        "capacity_category": row.rm_17_capacity_category,
        "gearing_delta": float(row.rm_17_gearing_delta) if row.rm_17_gearing_delta is not None else None,
        "final_fitment_category": row.rm_7_final_fitment_category,
        "similar_clients": row.rm_1_similar_clients,
        "similar_clients_count": row.rm_1_similar_clients_count,
        "similar_prospects": row.rm_1_similar_prospects,
        "similar_prospects_count": row.rm_1_similar_prospects_count,
        "is_active": row.is_active,
        "year_month": row.year_month,
        "hive_sys_dt": row.hive_sys_dt.isoformat() if row.hive_sys_dt else None,
        "gold_load_dt": row.gold_load_dt.isoformat() if row.gold_load_dt else None,
    }


def _rm_to_dict(row: RmProfile) -> dict[str, Any]:
    return {
        "profile_id": row.profile_id,
        "rm_cai_id": row.rm_cai_id,
        "rm_name": row.rm_name,
        "rm_email": row.rm_email,
        "me_cai_id": row.me_cai_id,
        "me_name": row.me_name,
        "rm_region": row.rm_region,
        "rm_city": row.rm_city,
        "rm_state": row.rm_state,
        "rm_msa_code": row.rm_msa_code,
        "rm_msa_name": row.rm_msa_name,
        "rm_market": row.rm_market,
        "rm_status": row.rm_status,
        "is_active": row.is_active,
    }


class BankerProspectRepository:
    """Read RM-prospect fitment rows for the banker (RM) UI."""

    def __init__(self, db: Session) -> None:
        self.db = db

    def _active_filter(self, stmt: Select) -> Select:
        return stmt.where(
            func.upper(func.coalesce(ProspectCoverage.is_active, "Y")).in_(ACTIVE_VALUES)
        )

    def list_by_rm(
        self,
        rm_cai_id: str,
        fitment_category: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        stmt = select(ProspectCoverage).where(ProspectCoverage.rm_cai_id == rm_cai_id)
        stmt = self._active_filter(stmt)
        if fitment_category:
            stmt = stmt.where(ProspectCoverage.rm_7_final_fitment_category == fitment_category)
        stmt = (
            stmt.order_by(
                ProspectCoverage.rm_17_gearing_delta.asc().nullslast(),
                ProspectCoverage.hive_sys_dt.desc().nullslast(),
            )
            .offset(offset)
            .limit(limit)
        )
        rows = self.db.execute(stmt).scalars().all()
        logger.info("BankerProspectRepository.list_by_rm rm=%s count=%d", rm_cai_id, len(rows))
        return [_coverage_to_dict(row) for row in rows]

    def list_by_prospect(self, prospect_id: str) -> list[dict[str, Any]]:
        stmt = select(ProspectCoverage).where(ProspectCoverage.prospect_id == prospect_id)
        stmt = self._active_filter(stmt)
        stmt = stmt.order_by(
            ProspectCoverage.rm_17_gearing_delta.asc().nullslast(),
            ProspectCoverage.hive_sys_dt.desc().nullslast(),
        )
        rows = self.db.execute(stmt).scalars().all()
        return [_coverage_to_dict(row) for row in rows]

    def get_fitment(self, prospect_id: str, rm_cai_id: str) -> Optional[dict[str, Any]]:
        stmt = (
            select(ProspectCoverage)
            .where(
                ProspectCoverage.prospect_id == prospect_id,
                ProspectCoverage.rm_cai_id == rm_cai_id,
            )
            .order_by(ProspectCoverage.hive_sys_dt.desc().nullslast())
            .limit(1)
        )
        row = self.db.execute(stmt).scalars().first()
        return _coverage_to_dict(row) if row else None

    def get_rm_profile(self, rm_cai_id: str) -> Optional[dict[str, Any]]:
        stmt = (
            select(RmProfile)
            .where(RmProfile.rm_cai_id == rm_cai_id)
            .order_by(RmProfile.hive_sys_dt.desc().nullslast())
            .limit(1)
        )
        row = self.db.execute(stmt).scalars().first()
        return _rm_to_dict(row) if row else None

    def count_by_rm(self, rm_cai_id: str) -> int:
        stmt = select(func.count()).select_from(ProspectCoverage).where(
            ProspectCoverage.rm_cai_id == rm_cai_id
        )
        stmt = self._active_filter(stmt)
        return int(self.db.execute(stmt).scalar_one())
