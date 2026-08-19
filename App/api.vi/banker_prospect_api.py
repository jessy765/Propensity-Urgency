"""Banker-prospect API: RM book of recommended prospects and fitment detail."""

from typing import Optional

from fastapi import Depends, Query
from sqlalchemy.orm import Session

from base import create_router, not_found, ok
from db.session import get_db
from services.banker_prospect_service import BankerProspectService

router = create_router("/banker-prospects", ["banker-prospect"])


def _service(db: Session) -> BankerProspectService:
    return BankerProspectService(db)


@router.get("")
def list_banker_prospects(
    rm_cai_id: str = Query(..., description="Banker / RM CAI id"),
    fitment_category: Optional[str] = Query(
        None, description="Ideal Fit | Good Fit | Other RM"
    ),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
    protect_pii: bool = Query(True),
    db: Session = Depends(get_db),
) -> dict:
    data = _service(db).list_prospects_for_banker(
        rm_cai_id=rm_cai_id,
        fitment_category=fitment_category,
        limit=limit,
        offset=offset,
        protect_pii=protect_pii,
    )
    return ok(data)


@router.get("/{prospect_id}")
def get_banker_prospect(
    prospect_id: str,
    rm_cai_id: Optional[str] = Query(None),
    protect_pii: bool = Query(True),
    db: Session = Depends(get_db),
) -> dict:
    data = _service(db).get_prospect_for_banker(
        prospect_id=prospect_id,
        rm_cai_id=rm_cai_id,
        protect_pii=protect_pii,
    )
    if not data:
        not_found(f"No fitment found for prospect_id={prospect_id}")
    return ok(data)


@router.get("/{prospect_id}/fitment/{rm_cai_id}")
def get_fitment(
    prospect_id: str,
    rm_cai_id: str,
    protect_pii: bool = Query(True),
    db: Session = Depends(get_db),
) -> dict:
    data = _service(db).get_fitment(prospect_id, rm_cai_id, protect_pii=protect_pii)
    if not data:
        not_found(f"No fitment for prospect_id={prospect_id} rm_cai_id={rm_cai_id}")
    return ok(data)
