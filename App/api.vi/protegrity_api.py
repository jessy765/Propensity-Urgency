"""Protegrity protect / unprotect API."""

from pydantic import BaseModel, Field

from base import create_router, bad_request, ok
from services.protegrity_service import ProtegrityService

router = create_router("/protegrity", ["protegrity"])


class ProtectRequest(BaseModel):
    data_element: str = Field(..., examples=["rm_email"])
    value: str


@router.post("/protect")
def protect(body: ProtectRequest) -> dict:
    if not body.value:
        bad_request("value is required")
    return ok({"value": ProtegrityService().protect(body.data_element, body.value)})


@router.post("/unprotect")
def unprotect(body: ProtectRequest) -> dict:
    if not body.value:
        bad_request("value is required")
    return ok({"value": ProtegrityService().unprotect(body.data_element, body.value)})
