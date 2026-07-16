"""SQLite engine + session helpers for the demo (prod swaps to Postgres)."""
from __future__ import annotations

from collections.abc import Iterator

from sqlalchemy import text
from sqlmodel import Session, SQLModel, create_engine

from app.settings import settings

_connect_args = {"check_same_thread": False} if settings.database_url.startswith("sqlite") else {}
engine = create_engine(settings.database_url, echo=False, connect_args=_connect_args)


def init_db() -> None:
    import app.models  # noqa: F401  (register tables)
    SQLModel.metadata.create_all(engine)
    _sqlite_add_missing_columns()


def _sqlite_add_missing_columns() -> None:
    if not settings.database_url.startswith("sqlite"):
        return
    with engine.connect() as conn:
        rows = conn.execute(text("PRAGMA table_info(flow)")).fetchall()
        cols = {r[1] for r in rows}
        if "owner_email" not in cols:
            conn.execute(text("ALTER TABLE flow ADD COLUMN owner_email VARCHAR"))
            conn.commit()


def get_session() -> Iterator[Session]:
    with Session(engine) as session:
        yield session
