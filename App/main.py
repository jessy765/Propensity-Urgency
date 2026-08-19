"""FastAPI entry point for the SGS Banking Filter API.

Run from the App folder:

    pip install -r requirements.txt
    uvicorn main:app --reload --app-dir App

Or from the repo root:

    uvicorn main:app --reload --app-dir App
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

APP_DIR = Path(__file__).resolve().parent
API_DIR = APP_DIR / "api.vi"
for path in (APP_DIR, API_DIR):
    path_str = str(path)
    if path_str not in sys.path:
        sys.path.insert(0, path_str)

from config import settings  # noqa: E402
from db.session import init_db  # noqa: E402

from a2a_api import router as a2a_router  # noqa: E402
from banker_prospect_api import router as banker_prospect_router  # noqa: E402
from health import router as health_router  # noqa: E402
from metadata_api import router as metadata_router  # noqa: E402
from protegrity_api import router as protegrity_router  # noqa: E402
from sdp import router as sdp_router  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s - %(message)s",
)

app = FastAPI(
    title=settings.app_name,
    version=settings.app_version,
    description=(
        "Serving layer for SGS banker-prospect fitment, SDP, Alchemy, "
        "A2A, Protegrity, and metadata."
    ),
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(health_router)
app.include_router(banker_prospect_router)
app.include_router(sdp_router)
app.include_router(a2a_router)
app.include_router(metadata_router)
app.include_router(protegrity_router)


@app.on_event("startup")
def on_startup() -> None:
    logging.getLogger(__name__).info("Starting %s", settings.app_name)
    init_db()
