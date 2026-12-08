"""Database helpers for the enterprise layer.

ent_mart.duckdb is the enterprise file. The three mart files are ATTACHED read-only as the schemas
sdi, ier and tcc, so one SQL statement can read all three marts (cross-mart joins) without copying files.
"""
import contextlib

import duckdb

from sdi.db import pg, pg_exec, pg_query, pg_insert_many, run_sql_file   # noqa: F401  (re-exported)
from . import config


@contextlib.contextmanager
def ent(read_only=False, attach=True):
    """Open the enterprise DuckDB file; with attach=True the three marts are visible as sdi.*, ier.*, tcc.*"""
    config.MART_FILE.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(config.MART_FILE), read_only=read_only)
    try:
        if attach:
            for alias, path in config.SOURCE_MARTS.items():
                con.execute(f"ATTACH '{path}' AS {alias} (READ_ONLY)")
        yield con
    finally:
        con.close()


def run_duck_file(con, path):
    """Run a .sql file (several statements) on DuckDB."""
    con.execute(open(path, encoding="utf-8").read())
