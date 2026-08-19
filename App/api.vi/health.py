"""Health and readiness endpoints."""

from fastapi import APIRouter, Depends
from sqlalchemy.orm import Session

from base import ok
from config import settings
from db.session import get_db
from services.a2a_service import A2AService
from services.alchemy_service import AlchemyService
from services.data_service import DataService
from services.protegrity_service import ProtegrityService
from services.sdp_service import SdpService

router = APIRouter(tags=["health"])


@router.get("/health")
def health() -> dict:
    return ok(
        {
            "status": "UP",
            "app": settings.app_name,
            "version": settings.app_version,
        }
    )


@router.get("/health/ready")
def ready(db: Session = Depends(get_db)) -> dict:
    checks = {
        "database": DataService(db).ping(),
        "alchemy": AlchemyService(db).ping(),
        "sdp": SdpService().ping(),
        "a2a": A2AService().ping(),
        "protegrity": ProtegrityService().ping(),
    }
    all_ok = checks["database"]
    return ok(
        {
            "status": "READY" if all_ok else "DEGRADED",
            "checks": checks,
        }
    )
