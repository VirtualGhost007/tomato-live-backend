"""Database engine/session plus the process-wide write lock.

Concurrency model (single deployable, one uvicorn worker):
- Every state-changing critical section (order creation, status
  transitions, dispatch, offer accept, webhook processing) runs under
  ``write_lock`` and inside a DB transaction, so two parallel requests
  can never interleave a check-then-write.
- The DB adds its own guarantees on top: a unique constraint on
  (customer_id, idempotency_key), a partial unique index allowing only
  one PENDING offer per order, the payment event id as primary key,
  and conditional UPDATEs (``WHERE rider_id IS NULL``) when assigning.
  Those constraints are what keep the invariants true even if the app
  is later scaled to multiple workers against Postgres.
"""
from __future__ import annotations

import threading
from collections.abc import Iterator

from sqlalchemy import create_engine, event
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker
from sqlalchemy.pool import NullPool

from .config import settings

write_lock = threading.RLock()


def _normalise_url(url: str) -> str:
    # Render/Heroku style URLs.
    if url.startswith("postgres://"):
        return "postgresql+psycopg://" + url[len("postgres://"):]
    if url.startswith("postgresql://"):
        return "postgresql+psycopg://" + url[len("postgresql://"):]
    return url


DATABASE_URL = _normalise_url(settings.database_url)
_is_sqlite = DATABASE_URL.startswith("sqlite")

if _is_sqlite:
    # NullPool: a fresh cheap local connection per session. The
    # default QueuePool (5+10) starves FastAPI's 40-thread pool
    # under simulator load — requests would wait out the 30s pool
    # timeout. WAL + busy_timeout handle concurrent access.
    engine = create_engine(
        DATABASE_URL,
        connect_args={"check_same_thread": False, "timeout": 30},
        poolclass=NullPool,
        future=True,
    )
else:
    engine = create_engine(
        DATABASE_URL,
        pool_size=20,
        max_overflow=20,
        pool_timeout=10,
        pool_pre_ping=True,
        future=True,
    )

if _is_sqlite:

    @event.listens_for(engine, "connect")
    def _sqlite_pragmas(dbapi_connection, _record):  # noqa: ANN001
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA journal_mode=WAL")
        # NORMAL is the recommended WAL pairing: commits stay durable
        # across app crashes without an fsync per transaction, which
        # matters at hundreds of writes per minute.
        cursor.execute("PRAGMA synchronous=NORMAL")
        cursor.execute("PRAGMA busy_timeout=10000")
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA cache_size=-8000")
        cursor.close()


SessionLocal = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


class Base(DeclarativeBase):
    pass


def init_db() -> None:
    from . import models  # noqa: F401  (register tables)

    Base.metadata.create_all(bind=engine)


def get_db() -> Iterator[Session]:
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
