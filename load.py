"""
load.py
-------
Writes validated LogRecords to PostgreSQL via SQLAlchemy 2.x.

Two tables are managed:
  • sensor_metrics      – successfully validated records (batch upsert)
  • dead_letter_queue   – rejected / unrecoverable records

Connection parameters are read from environment variables so the same
image works in Docker Compose (dev) and Kubernetes (prod).
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from typing import List, Optional

from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    Float,
    Integer,
    String,
    Text,
    UniqueConstraint,
    create_engine,
    text,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from transform import LogRecord, PipelineState

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Database URL helper
# ---------------------------------------------------------------------------

def _db_url() -> str:
    """
    Build the PostgreSQL connection URL from environment variables.

    Environment variables (with defaults for local Docker Compose):
      POSTGRES_HOST     default: localhost
      POSTGRES_PORT     default: 5432
      POSTGRES_DB       default: etl_db
      POSTGRES_USER     default: etl_user
      POSTGRES_PASSWORD default: etl_pass
    """
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db   = os.getenv("POSTGRES_DB",   "etl_db")
    user = os.getenv("POSTGRES_USER", "etl_user")
    pw   = os.getenv("POSTGRES_PASSWORD", "etl_pass")
    return f"postgresql+psycopg2://{user}:{pw}@{host}:{port}/{db}"


# ---------------------------------------------------------------------------
# ORM models
# ---------------------------------------------------------------------------

class Base(DeclarativeBase):
    pass


class SensorMetric(Base):
    """One validated sensor reading."""

    __tablename__ = "sensor_metrics"
    __table_args__ = (
        UniqueConstraint("timestamp", "metric_name", name="uq_sensor_ts_metric"),
    )

    id:          int      = Column(BigInteger, primary_key=True, autoincrement=True)
    timestamp:   datetime = Column(DateTime(timezone=True), nullable=False, index=True)
    metric_name: str      = Column(String(128), nullable=False, index=True)
    value:       float    = Column(Float, nullable=False)
    status:      str      = Column(String(16), nullable=False)
    loaded_at:   datetime = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )


class DeadLetterRecord(Base):
    """Record that failed validation after all retries."""

    __tablename__ = "dead_letter_queue"

    id:          int      = Column(BigInteger, primary_key=True, autoincrement=True)
    raw_text:    str      = Column(Text,       nullable=False)
    reason:      str      = Column(Text,       nullable=False)
    retry_count: int      = Column(Integer,    nullable=False, default=0)
    failed_at:   datetime = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )


# ---------------------------------------------------------------------------
# Engine / session factory (lazy singleton)
# ---------------------------------------------------------------------------

_engine      = None
_SessionLocal = None


def get_engine():
    global _engine
    if _engine is None:
        url = _db_url()
        _engine = create_engine(
            url,
            pool_size=5,
            max_overflow=10,
            pool_pre_ping=True,       # detect stale connections
            echo=os.getenv("SQLALCHEMY_ECHO", "0") == "1",
        )
        logger.info("load | engine created | url=%s", url.split("@")[-1])  # hide creds
    return _engine


def get_session_factory() -> sessionmaker:
    global _SessionLocal
    if _SessionLocal is None:
        _SessionLocal = sessionmaker(bind=get_engine(), expire_on_commit=False)
    return _SessionLocal


def init_db() -> None:
    """Create tables if they don't exist (idempotent)."""
    Base.metadata.create_all(get_engine())
    logger.info("load | schema initialised")


# ---------------------------------------------------------------------------
# Batch upsert helpers
# ---------------------------------------------------------------------------

def _upsert_sensor_metrics(session: Session, records: List[LogRecord]) -> int:
    """
    Batch-upsert validated records using PostgreSQL ON CONFLICT DO UPDATE.
    Returns the number of rows inserted/updated.
    """
    if not records:
        return 0

    rows = [
        {
            "timestamp":   datetime.fromisoformat(r.timestamp.replace("Z", "+00:00")),
            "metric_name": r.metric_name,
            "value":       r.value,
            "status":      r.status,
            "loaded_at":   datetime.now(timezone.utc),
        }
        for r in records
    ]

    stmt = pg_insert(SensorMetric).values(rows)
    stmt = stmt.on_conflict_do_update(
        constraint="uq_sensor_ts_metric",
        set_={
            "value":     stmt.excluded.value,
            "status":    stmt.excluded.status,
            "loaded_at": stmt.excluded.loaded_at,
        },
    )
    session.execute(stmt)
    logger.info("load | upserted %d sensor_metric rows", len(rows))
    return len(rows)


def _insert_dead_letters(session: Session, states: List[PipelineState]) -> int:
    """Bulk-insert dead-letter records (append-only, no upsert needed)."""
    if not states:
        return 0

    dlq_rows = [
        DeadLetterRecord(
            raw_text=s.raw_text,
            reason=s.dead_letter_reason,
            retry_count=s.retry_count,
            failed_at=datetime.now(timezone.utc),
        )
        for s in states
    ]
    session.bulk_save_objects(dlq_rows)
    logger.warning("load | inserted %d dead-letter records", len(dlq_rows))
    return len(dlq_rows)


# ---------------------------------------------------------------------------
# Public load interface
# ---------------------------------------------------------------------------

def load(pipeline_states: List[PipelineState]) -> dict:
    """
    Persist the results of the transform step.

    Parameters
    ----------
    pipeline_states : List[PipelineState]
        Final states returned by `transform()` for each raw record.

    Returns
    -------
    dict
        Summary counters: {"loaded": int, "dead_lettered": int}
    """
    valid_records: List[LogRecord]    = []
    dead_states:   List[PipelineState] = []

    for state in pipeline_states:
        if state.validated_record is not None:
            valid_records.append(state.validated_record)
        elif state.dead_letter:
            dead_states.append(state)

    session_factory = get_session_factory()
    with session_factory() as session:
        try:
            loaded       = _upsert_sensor_metrics(session, valid_records)
            dead_lettered = _insert_dead_letters(session, dead_states)
            session.commit()
        except Exception:
            session.rollback()
            logger.exception("load | transaction rolled back")
            raise

    summary = {"loaded": loaded, "dead_lettered": dead_lettered}
    logger.info("load | summary=%s", summary)
    return summary
