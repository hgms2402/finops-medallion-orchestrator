"""PostgreSQL Data Warehouse connection and bulk upsert utilities."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Iterable, Iterator, Sequence, Any

import psycopg2
from psycopg2.extensions import connection as PgConnection
from psycopg2.extras import execute_values

from src.config import DatabaseConfig


@contextmanager
def get_dw_connection(db_config: DatabaseConfig) -> Iterator[PgConnection]:
    """Open a transactional connection to the analytical PostgreSQL DW."""
    conn = psycopg2.connect(db_config.dsn)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def bulk_upsert(
    conn: PgConnection,
    sql: str,
    rows: Sequence[Sequence[Any]],
    page_size: int = 500,
) -> int:
    """Execute a parameterized bulk UPSERT using psycopg2.extras.execute_values."""
    if not rows:
        return 0
    with conn.cursor() as cur:
        execute_values(cur, sql, rows, page_size=page_size)
    return len(rows)


def fetch_all_dicts(
    conn: PgConnection,
    sql: str,
    params: Iterable[Any] | None = None,
) -> list[dict[str, Any]]:
    """Run a SELECT query and return rows as dictionaries."""
    with conn.cursor() as cur:
        cur.execute(sql, tuple(params) if params is not None else None)
        columns = [desc[0] for desc in cur.description]
        return [dict(zip(columns, row)) for row in cur.fetchall()]
