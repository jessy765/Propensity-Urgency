"""Session factory and FastAPI dependency for database access."""

import logging
from collections.abc import Generator

from sqlalchemy.orm import Session, sessionmaker

from db.database import Base, engine

logger = logging.getLogger(__name__)

SessionLocal = sessionmaker(
    bind=engine,
    autoflush=False,
    autocommit=False,
    expire_on_commit=False,
    future=True,
)


def get_db() -> Generator[Session, None, None]:
    """Yield a SQLAlchemy session and always close it."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def init_db() -> None:
    """Create tables when running against the local SQLite fallback."""
    logger.info("Initializing database metadata on %s", engine.url)
    Base.metadata.create_all(bind=engine)
