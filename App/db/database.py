"""SQLAlchemy engine and ORM models for the Alchemy serving layer.

Tables match RM Recommendation Oracle DDL:
    ALCHEMY_COMPANY.PROSPECT_COVERAGE
    ALCHEMY_COMPANY.RM_PROFILE
"""

from datetime import datetime
from typing import Optional

from sqlalchemy import DateTime, Integer, Numeric, String, Text, create_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from config import settings


class Base(DeclarativeBase):
    """Declarative base for all ORM models."""


def _table_args() -> dict:
    if settings.is_sqlite:
        return {}
    return {"schema": settings.alchemy_schema}


engine = create_engine(
    settings.sqlalchemy_url,
    pool_pre_ping=True,
    future=True,
    echo=False,
)


class ProspectCoverage(Base):
    """RM-to-prospect fitment row served to bankers (Oracle gold)."""

    __tablename__ = "PROSPECT_COVERAGE"
    __table_args__ = _table_args()

    fitment_id: Mapped[str] = mapped_column("FITMENT_ID", String(36), primary_key=True)
    prospect_id: Mapped[str] = mapped_column("PROSPECT_ID", String(255), index=True)
    rm_cai_id: Mapped[Optional[str]] = mapped_column("RM_CAI_ID", String(255), index=True)
    rm_name: Mapped[Optional[str]] = mapped_column("RM_NAME", String(255))
    me_cai_id: Mapped[Optional[str]] = mapped_column("ME_CAI_ID", String(255), index=True)
    me_name: Mapped[Optional[str]] = mapped_column("ME_NAME", String(255))
    rm_1_capability_category: Mapped[Optional[str]] = mapped_column(
        "RM_1_CAPABILITY_CATEGORY", String(50)
    )
    rm_3_geographic_category: Mapped[Optional[str]] = mapped_column(
        "RM_3_GEOGRAPHIC_CATEGORY", String(50)
    )
    rm_17_capacity_category: Mapped[Optional[str]] = mapped_column(
        "RM_17_CAPACITY_CATEGORY", String(50)
    )
    rm_17_gearing_delta: Mapped[Optional[float]] = mapped_column("RM_17_GEARING_DELTA", Numeric)
    rm_7_final_fitment_category: Mapped[Optional[str]] = mapped_column(
        "RM_7_FINAL_FITMENT_CATEGORY", String(255)
    )
    rm_1_similar_clients: Mapped[Optional[str]] = mapped_column("RM_1_SIMILAR_CLIENTS", Text)
    rm_1_similar_clients_count: Mapped[Optional[int]] = mapped_column(
        "RM_1_SIMILAR_CLIENTS_COUNT", Integer
    )
    rm_1_similar_prospects: Mapped[Optional[str]] = mapped_column("RM_1_SIMILAR_PROSPECTS", Text)
    rm_1_similar_prospects_count: Mapped[Optional[int]] = mapped_column(
        "RM_1_SIMILAR_PROSPECTS_COUNT", Integer
    )
    is_active: Mapped[Optional[str]] = mapped_column("IS_ACTIVE", String(255))
    year_month: Mapped[Optional[str]] = mapped_column("YEAR_MONTH", String(7))
    gold_load_dt: Mapped[Optional[datetime]] = mapped_column("GOLD_LOAD_DT", DateTime)
    oracle_load_dt: Mapped[Optional[datetime]] = mapped_column("ORACLE_LOAD_DT", DateTime)
    hive_sor_dt: Mapped[Optional[datetime]] = mapped_column("HIVE_SOR_DT", DateTime)
    hive_sys_dt: Mapped[Optional[datetime]] = mapped_column("HIVE_SYS_DT", DateTime)


class RmProfile(Base):
    """Relationship Manager profile from Alchemy."""

    __tablename__ = "RM_PROFILE"
    __table_args__ = _table_args()

    profile_id: Mapped[int] = mapped_column("PROFILE_ID", Integer, primary_key=True)
    rm_cai_id: Mapped[Optional[str]] = mapped_column("RM_CAI_ID", String(255), index=True)
    rm_name: Mapped[Optional[str]] = mapped_column("RM_NAME", String(255))
    rm_email: Mapped[Optional[str]] = mapped_column("RM_EMAIL", String(255))
    rm_job_desc: Mapped[Optional[str]] = mapped_column("RM_JOB_DESC", Text)
    me_cai_id: Mapped[Optional[str]] = mapped_column("ME_CAI_ID", String(255), index=True)
    me_name: Mapped[Optional[str]] = mapped_column("ME_NAME", String(255))
    me_email: Mapped[Optional[str]] = mapped_column("ME_EMAIL", String(255))
    manager_job_desc: Mapped[Optional[str]] = mapped_column("MANAGER_JOB_DESC", Text)
    rm_region: Mapped[Optional[str]] = mapped_column("RM_REGION", String(255))
    rm_city: Mapped[Optional[str]] = mapped_column("RM_CITY", String(255))
    rm_state: Mapped[Optional[str]] = mapped_column("RM_STATE", String(255))
    rm_zip_code: Mapped[Optional[str]] = mapped_column("RM_ZIP_CODE", String(255))
    rm_msa_code: Mapped[Optional[str]] = mapped_column("RM_MSA_CODE", String(255))
    rm_msa_name: Mapped[Optional[str]] = mapped_column("RM_MSA_NAME", String(255))
    rm_market: Mapped[Optional[str]] = mapped_column("RM_MARKET", String(255))
    rm_status: Mapped[Optional[str]] = mapped_column("RM_STATUS", String(255))
    is_active: Mapped[Optional[str]] = mapped_column("IS_ACTIVE", String(10))
    hive_sor_dt: Mapped[Optional[datetime]] = mapped_column("HIVE_SOR_DT", DateTime)
    hive_sys_dt: Mapped[Optional[datetime]] = mapped_column("HIVE_SYS_DT", DateTime)
