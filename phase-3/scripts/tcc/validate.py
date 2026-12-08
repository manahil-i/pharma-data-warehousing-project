"""TCC validation layer: check staged rows before they enter the data mart.

Each rule is a SQL condition. Rows that break a rule get dq_status = 'rejected' and the reason;
all other rows of the batch become 'valid'. Counts per rule go to monitoring.tcc_dq_log.
Master data is validated first, because deliveries check their medicine (GTIN) against it.
(The temperature RANGE check is not a rejection: a reading outside the allowed range is real and must be
reported. That check runs while streaming (tcc/ingest.py) and again in the mart (fact columns temp_breach ...).
Only physically impossible values – e.g. 999 C from a broken probe – are rejected here.)
"""
from .db import pg

N, D, T = "staging.is_num", "staging.is_date", "staging.is_ts"   # helper functions (see sql files)
blank = lambda c: f"COALESCE({c}, '') = ''"
negative = lambda c: f"(CASE WHEN {N}({c}) THEN {c}::NUMERIC < 0 ELSE TRUE END)"
outside = lambda c, lo, hi: f"(CASE WHEN {N}({c}) THEN {c}::NUMERIC NOT BETWEEN {lo} AND {hi} ELSE TRUE END)"
unknown_medicine = "gtin14 NOT IN (SELECT gtin14 FROM staging.tcc_master_data WHERE dq_status = 'valid')"


def duplicate(table, *keys):
    """Same key already loaded in an earlier batch, or earlier in this same batch."""
    same = " AND ".join(f"o.{k} = t.{k}" for k in keys)
    return f"""EXISTS (SELECT 1 FROM staging.{table} o WHERE {same}
               AND ((o.dq_status = 'valid' AND o.batch_id < t.batch_id)
                    OR (o.batch_id = t.batch_id AND o.ctid < t.ctid)))"""


RULES = {
    "tcc_master_data": [
        ("missing_gtin", blank("gtin14")),
        ("invalid_temperature_range", f"(CASE WHEN {N}(storage_min_temp_c) AND {N}(storage_max_temp_c) "
                                      "THEN storage_min_temp_c::NUMERIC >= storage_max_temp_c::NUMERIC ELSE TRUE END)"),
    ],
    "tcc_delivery": [
        ("missing_shipment_id", blank("shipment_id")),
        ("missing_carrier", blank("carrier_id")),
        ("invalid_dispatch_date", f"NOT {D}(dispatch_date)"),
        ("invalid_delivery_date", f"NOT {D}(actual_delivery_date)"),
        ("delivered_before_dispatch", f"(CASE WHEN {D}(dispatch_date) AND {D}(actual_delivery_date) "
                                      "THEN actual_delivery_date::DATE < dispatch_date::DATE ELSE FALSE END)"),
        ("negative_freight_cost", negative("freight_cost_usd")),
        ("unknown_medicine", unknown_medicine),
        ("duplicate_shipment_line", duplicate("tcc_delivery", "shipment_id", "shipment_line_number")),
    ],
    "tcc_warehouse": [
        ("missing_snapshot_id", blank("inventory_snapshot_id")),
        ("missing_warehouse_id", blank("warehouse_id")),
        ("invalid_snapshot_date", f"NOT {D}(snapshot_date)"),
        ("duplicate_snapshot", duplicate("tcc_warehouse", "inventory_snapshot_id")),
    ],
    "tcc_iot": [
        ("missing_reading_id", blank("sensor_reading_id")),
        ("missing_device_id", blank("device_id")),
        ("invalid_event_time", f"NOT {T}(event_timestamp_utc)"),
        ("impossible_temperature", outside("temperature_c", -30, 60)),      # broken probe, not a real excursion
        ("impossible_humidity", outside("relative_humidity_pct", 0, 100)),
        ("no_location", f"{blank('storage_zone_id')} AND {blank('shipment_id')}"),
        ("duplicate_reading", duplicate("tcc_iot", "sensor_reading_id")),
    ],
}
ORDER = ["tcc_master_data", "tcc_delivery", "tcc_warehouse", "tcc_iot"]
INDEXES = {   # keep the duplicate / lookup checks fast
    "tcc_master_data": "CREATE INDEX IF NOT EXISTS ix_tcc_master_gtin ON staging.tcc_master_data (gtin14)",
    "tcc_delivery": "CREATE INDEX IF NOT EXISTS ix_tcc_delivery_key ON staging.tcc_delivery (shipment_id, shipment_line_number)",
    "tcc_warehouse": "CREATE INDEX IF NOT EXISTS ix_tcc_snapshot_id ON staging.tcc_warehouse (inventory_snapshot_id)",
    "tcc_iot": "CREATE INDEX IF NOT EXISTS ix_tcc_reading_id ON staging.tcc_iot (sensor_reading_id)",
}


def validate_staging():
    """Airflow task: validate every TCC batch with status 'ingested'."""
    summary = []
    with pg() as conn, conn.cursor() as cur:
        for table, sql in INDEXES.items():
            cur.execute("SELECT to_regclass(%s)", (f"staging.{table}",))
            if cur.fetchone()[0]:
                cur.execute(sql)
        for table in ORDER:
            cur.execute("""SELECT batch_id FROM monitoring.etl_batches
                           WHERE staging_table = %s AND status = 'ingested' ORDER BY batch_id""", (table,))
            for (batch_id,) in cur.fetchall():
                rejected = 0
                for rule, cond in RULES[table]:
                    cur.execute(f"""UPDATE staging.{table} t
                                    SET dq_status = 'rejected', dq_reason = COALESCE(dq_reason || '; ', '') || %s
                                    WHERE t.batch_id = %s AND ({cond})""", (rule, batch_id))
                    rejected += cur.rowcount
                    cur.execute("""INSERT INTO monitoring.tcc_dq_log (batch_id, staging_table, rule_name, failed_rows)
                                   VALUES (%s, %s, %s, %s)""", (batch_id, table, rule, cur.rowcount))
                cur.execute(f"UPDATE staging.{table} SET dq_status = 'valid' WHERE batch_id = %s AND dq_status = 'pending'",
                            (batch_id,))
                valid = cur.rowcount
                cur.execute("UPDATE monitoring.etl_batches SET status = 'validated', validated_at = now() WHERE batch_id = %s",
                            (batch_id,))
                summary.append(dict(table=table, batch_id=batch_id, valid=valid, rejected_rule_hits=rejected))
                print(f"[validate] {table} batch {batch_id}: {valid:,} valid, {rejected} rule failures")
    return summary
