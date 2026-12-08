"""IER analytical query layer + query optimisation + query metrics (same method as Phase 1).

build_summary_tables(): rebuilds the summary tables (sql/ier/02_summary_tables.sql)
run_queries():          runs every query in sql/ier/queries twice – 'raw' (big snapshot fact) and
                        'summary' (small pre-aggregated table) – 3 times each, and logs the times
                        in monitoring.ier_query_log (the IER Grafana query dashboard reads it).
"""
import time
import uuid
import datetime as dt

from sdi.query_layer import parse_query_file
from . import config
from .db import mart, pg

QUERY_DIR = config.SQL_DIR / "queries"
SUMMARY_TABLES = ("agg_stock_daily", "agg_stock_month", "agg_stock_position", "agg_expiry_lots", "agg_fefo_month",
                  "agg_inbound_month", "agg_ier_alerts")
REPEATS = 3


def build_summary_tables():
    t0 = time.perf_counter()
    with mart() as con:
        con.execute(open(config.SQL_DIR / "02_summary_tables.sql", encoding="utf-8").read())
        sizes = {t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in SUMMARY_TABLES}
    print(f"[summary tables] rebuilt in {time.perf_counter() - t0:.2f}s:", sizes)
    return sizes


def run_queries():
    run_id = "ier-" + uuid.uuid4().hex[:6]
    logs, results = [], {}
    with mart(read_only=True) as con:
        for path in sorted(QUERY_DIR.glob("*.sql")):
            name, widget, variants = parse_query_file(path)
            for variant, sql in variants.items():
                try:
                    con.execute(sql).fetchall()     # warm-up run (not logged)
                except Exception:
                    pass
                times = []
                for _ in range(REPEATS):
                    started, t0 = dt.datetime.now(), time.perf_counter()
                    try:
                        rows = con.execute(sql).fetchall()
                        status, err, n = "success", None, len(rows)
                    except Exception as e:      # a failing query is logged, not fatal
                        status, err, n = "failed", str(e)[:500], 0
                    ms = (time.perf_counter() - t0) * 1000
                    logs.append((run_id, name, widget, variant, started, round(ms, 2), n, status, err))
                    times.append(ms)
                results[f"{name} [{variant}]"] = f"{status}, {n} rows, median {sorted(times)[len(times) // 2]:.1f} ms"
    with pg() as conn, conn.cursor() as cur:
        cur.executemany("""INSERT INTO monitoring.ier_query_log (run_id, query_name, widget, variant, started_at,
                           duration_ms, rows_returned, status, error_message) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                        logs)
    for k, v in results.items():
        print(f"[query] {k}: {v}")
    return results


def show(query_file, variant="summary"):
    """Handy for testing: print the result of one query file as a table."""
    _, _, variants = parse_query_file(QUERY_DIR / query_file)
    with mart(read_only=True) as con:
        print(con.execute(variants[variant]).df().to_string(index=False))


if __name__ == "__main__":
    build_summary_tables()
    run_queries()
