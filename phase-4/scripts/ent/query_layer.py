"""Optimised multi-fact (cross-mart) queries.

Every file in sql/ent/queries answers one business question twice:
  raw        -> joins the facts of the three mart files directly (each mart has its own surrogate keys, so the
                join goes through the natural keys: warehouse ID, GTIN-14, shipment ID, date)
  optimised  -> reads the enterprise tables, where the facts are already re-keyed to the conformed dimensions
                and pre-joined to a common grain (drill-across done once per master run)
Both are run 3 times (after one warm-up run); every timing goes to monitoring.ent_query_log (Grafana).
The two answers are also compared, so the optimisation is proven not to change the result.
"""
import datetime as dt
import re
import time
import uuid

from . import config
from .db import ent, pg

QUERY_DIR = config.SQL_DIR / "queries"
REPEATS = 3


def parse_query_file(path):
    text = open(path, encoding="utf-8").read()
    meta = dict(re.findall(r"^--\s*(name|widget|question):\s*(.+)$", text, flags=re.M))
    parts = re.split(r"^--\s*@(raw|optimised)\s*$", text, flags=re.M)
    variants = {parts[i]: parts[i + 1].strip().rstrip(";") for i in range(1, len(parts) - 1, 2)}
    return meta.get("name", path.stem), meta.get("widget", ""), variants


def same_result(a, b):
    """Compare two results (rounded) – the optimised query must give the raw answer."""
    norm = lambda rows: sorted(tuple(round(float(v), 0) if isinstance(v, (int, float)) and v is not None else v
                                     for v in r) for r in rows)
    return norm(a) == norm(b)


def run_queries():
    run_id = "ent-" + uuid.uuid4().hex[:6]
    logs, results = [], {}
    with ent(read_only=True) as con:
        for path in sorted(QUERY_DIR.glob("*.sql")):
            name, widget, variants = parse_query_file(path)
            answers = {}
            for variant, sql in variants.items():
                try:
                    answers[variant] = con.execute(sql).fetchall()      # warm-up run (not logged)
                except Exception:
                    answers[variant] = None
                times = []
                for _ in range(REPEATS):
                    started, t0 = dt.datetime.now(), time.perf_counter()
                    try:
                        rows = con.execute(sql).fetchall()
                        status, err, n = "success", None, len(rows)
                    except Exception as e:          # a failing query is logged, not fatal
                        status, err, n = "failed", str(e)[:500], 0
                    ms = (time.perf_counter() - t0) * 1000
                    logs.append((run_id, name, widget, variant, started, round(ms, 3), n, status, err))
                    times.append(ms)
                results[f"{name} [{variant}]"] = f"{status}, {n} rows, median {sorted(times)[1]:.1f} ms"
            if answers.get("raw") is not None and answers.get("optimised") is not None:
                results[f"{name} [same answer]"] = same_result(answers["raw"], answers["optimised"])
    with pg() as conn, conn.cursor() as cur:
        cur.executemany("""INSERT INTO monitoring.ent_query_log (run_id, query_name, widget, variant, started_at,
                           duration_ms, rows_returned, status, error_message) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                        logs)
    for k, v in results.items():
        print(f"[query] {k}: {v}")
    return results


def show(query_file, variant="optimised"):
    """Handy for testing: print the result of one query file as a table."""
    _, _, variants = parse_query_file(QUERY_DIR / query_file)
    with ent(read_only=True) as con:
        print(con.execute(variants[variant]).df().to_string(index=False))


if __name__ == "__main__":
    run_queries()
