"""A2A gateway API."""

from typing import Any

from fastapi import Body

from base import create_router, ok
from services.a2a_service import A2AService

router = create_router("/a2a", ["a2a"])


@router.post("/agents/{agent}/invoke")
def invoke_agent(agent: str, payload: dict[str, Any] = Body(default_factory=dict)) -> dict:
    result = A2AService().invoke(agent, payload)
    return ok(result)


@router.post("/rm-assignment")
def notify_rm_assignment(prospect_id: str, rm_cai_id: str) -> dict:
    result = A2AService().notify_rm_assignment(prospect_id, rm_cai_id)
    return ok(result)
