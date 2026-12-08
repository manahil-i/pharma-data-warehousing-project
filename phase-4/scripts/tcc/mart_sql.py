"""Run SQL on the TCC data mart from the command line (read-only). Same tool as Phase 1 (sdi.mart_sql),
pointed at the TCC DuckDB file; live queries are logged for the TCC Grafana query dashboard.

Examples (inside Docker):
  docker compose exec airflow-scheduler python -m tcc.mart_sql check                 <- health check
  docker compose exec airflow-scheduler python -m tcc.mart_sql "SELECT COUNT(*) FROM fact_cold_chain_reading"
  docker compose exec airflow-scheduler python -m tcc.mart_sql /opt/airflow/sql/tcc/queries/t3_carrier_otif_freight.sql
  docker compose exec -it airflow-scheduler python -m tcc.mart_sql shell             <- type queries live (demo)
"""
import sys

from sdi import mart_sql as base
from .db import mart, pg

CHECKS = {
    "Row counts": """SELECT 'fact_cold_chain_reading' AS table_name, COUNT(*) AS rows FROM fact_cold_chain_reading UNION ALL
                     SELECT 'dim_date', COUNT(*) FROM dim_date UNION ALL SELECT 'dim_time', COUNT(*) FROM dim_time UNION ALL
                     SELECT 'dim_medicine', COUNT(*) FROM dim_medicine UNION ALL SELECT 'dim_warehouse', COUNT(*) FROM dim_warehouse UNION ALL
                     SELECT 'dim_device', COUNT(*) FROM dim_device UNION ALL SELECT 'dim_vehicle', COUNT(*) FROM dim_vehicle UNION ALL
                     SELECT 'dim_shipment', COUNT(*) FROM dim_shipment UNION ALL
                     SELECT 'dim_reading_profile', COUNT(*) FROM dim_reading_profile""",
    "Readings per load batch": """SELECT load_batch_id, MIN(event_ts) AS first_reading, MAX(event_ts) AS last_reading,
                                         COUNT(*) AS readings FROM fact_cold_chain_reading GROUP BY ALL ORDER BY 1""",
    "Unknown (-1) keys in the fact (should be 0)": """SELECT COUNT(*) AS readings_with_unknown_key FROM fact_cold_chain_reading
        WHERE -1 IN (device_key, warehouse_key, vehicle_key, shipment_key, medicine_key, profile_key)""",
    "Out-of-range readings (dynamic range check)": """SELECT dv.location_type, COUNT(*) AS readings, SUM(f.out_of_range) AS out_of_range,
                                         ROUND(100.0 * (1 - SUM(f.out_of_range) / COUNT(*)), 2) AS in_range_pct,
                                         ROUND(SUM(f.out_of_range_minutes) / 60.0, 1) AS hours_out_of_range,
                                         SUM(f.shock_alert) AS shock_alerts
                                  FROM fact_cold_chain_reading f JOIN dim_device dv USING (device_key) GROUP BY 1 ORDER BY 1""",
    "Latest excursion events": """SELECT monitored_area, warehouse_short, shipment_id, start_ts, hours_out_of_range, peak_temp_c,
                                         allowed_range, severity FROM agg_excursion_events ORDER BY start_ts DESC LIMIT 5""",
    "SCD Type 2 history (warehouse capacity)": """SELECT warehouse_id, warehouse_key, capacity_packs, row_effective_from,
                                                          row_effective_to, is_current FROM dim_warehouse
        WHERE warehouse_id IN (SELECT warehouse_id FROM dim_warehouse GROUP BY 1 HAVING COUNT(*) > 1) ORDER BY 1, 2""",
}


def log_live_query(sql, ms, status, err, rows=0, title=None):
    """Save a live query in monitoring.tcc_query_log (variant 'live') for the TCC Grafana query dashboard."""
    name = "Live: " + (title or " ".join(sql.split()))[:70]
    try:
        with pg() as conn, conn.cursor() as cur:
            cur.execute("""INSERT INTO monitoring.tcc_query_log (run_id, query_name, widget, variant, started_at,
                           duration_ms, rows_returned, status, error_message)
                           VALUES (%s, %s, 'live query', 'live', now(), %s, %s, %s, %s)""",
                        (base.SESSION, name, round(ms, 2), rows, status, err))
    except Exception as e:
        print("(not logged:", e, ")")


# point the Phase 1 tool at the TCC mart and the TCC log table
base.mart = mart
base.CHECKS = CHECKS
base.log_live_query = log_live_query
base.SHELL_HELP = base.SHELL_HELP.replace("SDI data mart", "TCC data mart").replace("'Query Performance'",
                                                                                    "'TCC 4 - Query Performance'")

if __name__ == "__main__":
    base.main(" ".join(sys.argv[1:]) or "check")
