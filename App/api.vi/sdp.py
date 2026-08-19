"""SDP proxy API."""

from fastapi import Query

from base import create_router, not_found, ok
from services.sdp_service import SdpService

router = create_router("/sdp", ["sdp"])


def _sdp() -> SdpService:
    return SdpService()


@router.get("/company-profile/{family_gci}")
def get_company_profile(family_gci: str) -> dict:
    data = _sdp().get_company_profile(family_gci)
    if data is None:
        not_found(f"SDP company profile not found or SDP_BASE_URL not set: {family_gci}")
    return ok(data)


@router.get("/coverage/{family_gci}")
def get_coverage(family_gci: str) -> dict:
    data = _sdp().get_coverage(family_gci)
    if data is None:
        not_found(f"SDP coverage not found or SDP_BASE_URL not set: {family_gci}")
    return ok(data)


@router.get("/industry/{family_gci}")
def get_industry(family_gci: str, naics_type: str = Query("RISK")) -> dict:
    data = _sdp().get_industry(family_gci, naics_type=naics_type)
    if data is None:
        not_found(f"SDP industry not found or SDP_BASE_URL not set: {family_gci}")
    return ok(data)


@router.get("/clients")
def get_client_book(rm_cai_id: str = Query(..., description="RM CAI id")) -> dict:
    data = _sdp().get_client_book(rm_cai_id)
    if data is None:
        not_found("SDP client book not available or SDP_BASE_URL not set")
    return ok(data)
