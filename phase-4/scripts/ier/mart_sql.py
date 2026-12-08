"""Run SQL on the IER data mart from the command line (read-only). Same tool as Phase 1 (sdi.mart_sql),
pointed at the IER DuckDB file; live queries are logged for the IER Grafana query dashboard.

Examples (inside Docker):
  docker compose exec airflow-scheduler python -m ier.mart_sql check                 <- health check
  docker compose exec airflow-scheduler python -m ier.mart_sql "SELECT COUNT(*) FROM fact_inventory_snapshot"
  docker compose exec airflow-scheduler python -m ier.mart_sql /opt/airflow/sql/ier/queries/i2_near_expiry_risk_matrix.sql
  docker compose exec -it airflow-scheduler python -m ier.mart_sql shell             <- type queries live (demo)
"""
import sys

from sdi import mart_sql as base
from .db import mart, pg

CHECKS = {
    "Row counts": """SELECT 'fact_inventory_snapshot' AS table_name, COUNT(*) AS rows FROM fact_inventory_snapshot UNION ALL
                     SELECT 'fact_replenishment', COUNT(*) FROM fact_replenishment UNION ALL
                     SELECT 'dim_date', COUNT(*) FROM dim_date UNION ALL SELECT 'dim_medicine', COUNT(*) FROM dim_medicine UNION ALL
                     SELECT 'dim_warehouse', COUNT(*) FROM dim_warehouse UNION ALL SELECT 'dim_batch', COUNT(*) FROM dim_batch""",
    "Date range per fact": """SELECT 'fact_inventory_snapshot' AS fact, MIN(date_key) AS first_day, MAX(date_key) AS last_day
                              FROM fact_inventory_snapshot UNION ALL
                              SELECT 'fact_replenishment', MIN(delivery_date_key), MAX(delivery_date_key) FROM fact_replenishment""",
    "Rows per load batch": """SELECT 'fact_inventory_snapshot' AS fact, load_batch_id, COUNT(*) AS fact_rows FROM fact_inventory_snapshot
                              GROUP BY ALL UNION ALL SELECT 'fact_replenishment', load_batch_id, COUNT(*) FROM fact_replenishment
                              GROUP BY ALL ORDER BY 1, 2""",
    "Unknown (-1) keys in facts (should be 0)": """SELECT
        (SELECT COUNT(*) FROM fact_inventory_snapshot WHERE -1 IN (warehouse_key, medicine_key, batch_key)) AS snapshot_unknown,
        (SELECT COUNT(*) FROM fact_replenishment WHERE -1 IN (warehouse_key, medicine_key, batch_key)) AS replenishment_unknown""",
    "Stock status today (summary table)": """SELECT stock_status, COUNT(*) AS warehouse_medicines, SUM(stock_on_hand) AS packs,
                                                    SUM(suggested_order_qty) AS suggested_order FROM agg_stock_position
                                             GROUP BY 1 ORDER BY 1""",
    "SCD Type 2 history (warehouse capacity)": """SELECT warehouse_id, warehouse_key, capacity_packs, row_effective_from,
                                                          row_effective_to, is_current FROM dim_warehouse
        WHERE warehouse_id IN (SELECT warehouse_id FROM dim_warehouse GROUP BY 1 HAVING COUNT(*) > 1) ORDER BY 1, 2""",
}


def log_live_query(sql, ms, status, err, rows=0, title=None):
    """Save a live query in monitoring.ier_query_log (variant 'live') for the IER Grafana query dashboard."""
    name = "Live: " + (title or " ".join(sql.split()))[:70]
    try:
        with pg() as conn, conn.cursor() as cur:
            cur.execute("""INSERT INTO monitoring.ier_query_log (run_id, query_name, widget, variant, started_at,
                           duration_ms, rows_returned, status, error_message)
                           VALUES (%s, %s, 'live query', 'live', now(), %s, %s, %s, %s)""",
                        (base.SESSION, name, round(ms, 2), rows, status, err))
    except Exception as e:
        print("(not logged:", e, ")")


# point the Phase 1 tool at the IER mart and the IER log table
base.mart = mart
base.CHECKS = CHECKS
base.log_live_query = log_live_query
base.SHELL_HELP = base.SHELL_HELP.replace("SDI data mart", "IER data mart").replace("'Query Performance'",
                                                                                    "'IER 4 - Query Performance'")

if __name__ == "__main__":
    base.main(" ".join(sys.argv[1:]) or "check")
