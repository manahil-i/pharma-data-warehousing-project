"""Run SQL on the ENTERPRISE file from the command line (read-only). The three marts are attached too, so you can
type cross-mart SQL live: sdi.fact_sales, ier.fact_inventory_snapshot, tcc.fact_cold_chain_reading ...

Examples (inside Docker):
  docker compose exec airflow-scheduler python -m ent.mart_sql check                 <- health check
  docker compose exec airflow-scheduler python -m ent.mart_sql "SELECT * FROM agg_ent_latest"
  docker compose exec -it airflow-scheduler python -m ent.mart_sql shell             <- type queries live (demo)
"""
import contextlib
import sys

from sdi import mart_sql as base
from .db import ent, pg

CHECKS = {
    "Constellation: rows per fact": """
        SELECT 'fact_sales_daily (SDI)' AS fact, COUNT(*) AS fact_rows FROM fact_sales_daily UNION ALL
        SELECT 'fact_hospital_demand_monthly (SDI)', COUNT(*) FROM fact_hospital_demand_monthly UNION ALL
        SELECT 'fact_inventory_daily (IER)', COUNT(*) FROM fact_inventory_daily UNION ALL
        SELECT 'fact_inbound_line (IER + TCC)', COUNT(*) FROM fact_inbound_line UNION ALL
        SELECT 'fact_cold_chain_daily (TCC)', COUNT(*) FROM fact_cold_chain_daily UNION ALL
        SELECT 'fact_inventory_360 (all, Power BI)', COUNT(*) FROM fact_inventory_360""",
    "Conformed dimensions": """
        SELECT 'dim_date' AS dim, COUNT(*) AS dim_rows FROM dim_date UNION ALL
        SELECT 'dim_warehouse', COUNT(*) FROM dim_warehouse UNION ALL SELECT 'dim_medicine', COUNT(*) FROM dim_medicine
        UNION ALL SELECT 'dim_storage', COUNT(*) FROM dim_storage UNION ALL SELECT 'dim_location', COUNT(*) FROM dim_location""",
    "Unknown (-1) keys in the 360 fact (should be 0)": """
        SELECT COUNT(*) AS rows_with_unknown_key FROM fact_inventory_360 WHERE -1 IN (warehouse_key, medicine_key)""",
    "Every mart up to (the enterprise uses the latest COMMON day)": """
        SELECT (SELECT MAX(date_key) FROM sdi.fact_sales) AS sales_up_to,
               (SELECT MAX(date_key) FROM ier.fact_inventory_snapshot) AS stock_up_to,
               (SELECT MAX(date_key) FROM fact_cold_chain_daily) AS room_sensors_up_to,
               (SELECT MAX(date_key) FROM fact_inventory_360) AS enterprise_as_of""",
    "Warehouses on the latest day": """
        SELECT warehouse_short, stock_value, out_of_stock, reorder_now, ok, overstock, near_expiry_value, days_of_cover
        FROM agg_ent_latest ORDER BY 1""",
    "Top 5 actions on the latest day": """
        SELECT priority, warehouse_short, med_name, stock_status, recommended_action, action_qty
        FROM agg_ent_actions ORDER BY action_priority, action_qty DESC LIMIT 5""",
    "SCD Type 2 history (warehouse capacity)": """
        SELECT warehouse_id, warehouse_key, capacity_packs, row_effective_from, row_effective_to, is_current
        FROM dim_warehouse WHERE warehouse_id IN (SELECT warehouse_id FROM dim_warehouse GROUP BY 1 HAVING COUNT(*) > 1)
        ORDER BY 1, 2""",
}


@contextlib.contextmanager
def mart(read_only=True):
    with ent(read_only=True) as con:
        yield con


def log_live_query(sql, ms, status, err, rows=0, title=None):
    """Save a live query in monitoring.ent_query_log (variant 'live') for the Grafana dashboard."""
    name = "Live: " + (title or " ".join(sql.split()))[:70]
    try:
        with pg() as conn, conn.cursor() as cur:
            cur.execute("""INSERT INTO monitoring.ent_query_log (run_id, query_name, widget, variant, started_at,
                           duration_ms, rows_returned, status, error_message)
                           VALUES (%s, %s, 'live query', 'live', now(), %s, %s, %s, %s)""",
                        (base.SESSION, name, round(ms, 2), rows, status, err))
    except Exception as e:
        print("(not logged:", e, ")")


# point the Phase 1 tool at the enterprise file and the enterprise log table
base.mart = mart
base.CHECKS = CHECKS
base.log_live_query = log_live_query
base.SHELL_HELP = base.SHELL_HELP.replace("SDI data mart", "enterprise constellation (sdi.*, ier.*, tcc.* attached)")

if __name__ == "__main__":
    base.main(" ".join(sys.argv[1:]) or "check")
