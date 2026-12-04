"""Database helpers for IER. PostgreSQL helpers are shared with SDI; the DuckDB mart is IER's own file."""
import contextlib

import duckdb

from sdi.db import pg, pg_exec, pg_query, run_sql_file   # noqa: F401  (re-exported for the IER modules)
from . import config


@contextlib.contextmanager
def mart(read_only=False):
    """Open the IER DuckDB data-mart file (created automatically the first time)."""
    config.MART_FILE.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(config.MART_FILE), read_only=read_only)
    try:
        yield con
    finally:
        con.close()
