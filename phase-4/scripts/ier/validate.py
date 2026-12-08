"""IER validation layer: check staged rows before they enter the data mart.

Each rule is a SQL condition. Rows that break a rule get dq_status = 'rejected' and the reason;
all other rows of the batch become 'valid'. Counts per rule go to monitoring.ier_dq_log.
Master data is validated first, because the other files check their medicine (GTIN) against it.
"""
from .db import pg

N, D = "staging.is_num", "staging.is_date"     # helper functions (sql/postgres/01_staging_and_monitoring.sql)
blank = lambda c: f"COALESCE({c}, '') = ''"
not_pos = lambda c: f"(CASE WHEN {N}({c}) THEN {c}::NUMERIC <= 0 ELSE TRUE END)"
negative = lambda c: f"(CASE WHEN {N}({c}) THEN {c}::NUMERIC < 0 ELSE TRUE END)"
unknown_medicine = "gtin14 NOT IN (SELECT gtin14 FROM staging.ier_master_data WHERE dq_status = 'valid')"


def duplicate(table, *keys):
    """Same key already loaded in an earlier batch, or earlier in this same batch."""
    same = " AND ".join(f"o.{k} = t.{k}" for k in keys)
    return f"""EXISTS (SELECT 1 FROM staging.{table} o WHERE {same}
               AND ((o.dq_status = 'valid' AND o.batch_id < t.batch_id)
                    OR (o.batch_id = t.batch_id AND o.ctid < t.ctid)))"""


RULES = {
    "ier_master_data": [
        ("missing_gtin", blank("gtin14")),
        ("non_positive_manufacturing_cost", not_pos("unit_manufacturing_cost_usd")),
        ("non_positive_lead_time", not_pos("manufacturing_lead_time_days")),
    ],
    "ier_manufacturing": [
        ("missing_batch_id", blank("production_batch_id")),
        ("invalid_expiry_date", f"NOT {D}(expiry_date)"),
        ("invalid_completion_date", f"NOT {D}(actual_completion_date)"),
        ("negative_released_qty", negative("released_quantity_packs")),
        ("expiry_before_production", f"{D}(expiry_date) AND {D}(actual_completion_date) "
                                     "AND expiry_date::DATE <= actual_completion_date::DATE"),
        ("unknown_medicine", unknown_medicine),
    ],
    "ier_delivery": [
        ("missing_shipment_id", blank("shipment_id")),
        ("missing_warehouse_id", blank("destination_warehouse_id")),
        ("invalid_dispatch_date", f"NOT {D}(dispatch_date)"),
        ("invalid_delivery_date", f"NOT {D}(actual_delivery_date)"),
        ("negative_received_qty", negative("received_quantity_packs")),
        ("unknown_medicine", unknown_medicine),
        ("duplicate_shipment_line", duplicate("ier_delivery", "shipment_id", "shipment_line_number")),
    ],
    "ier_warehouse": [
        ("missing_snapshot_id", blank("inventory_snapshot_id")),
        ("missing_warehouse_id", blank("warehouse_id")),
        ("invalid_snapshot_date", f"NOT {D}(snapshot_date)"),
        ("negative_closing_qty", negative("closing_quantity_packs")),
        ("unknown_medicine", unknown_medicine),
        ("duplicate_snapshot", duplicate("ier_warehouse", "inventory_snapshot_id")),
    ],
}
ORDER = ["ier_master_data", "ier_manufacturing", "ier_delivery", "ier_warehouse"]
INDEXES = {   # keep the duplicate / lookup checks fast
    "ier_master_data": "CREATE INDEX IF NOT EXISTS ix_ier_master_gtin ON staging.ier_master_data (gtin14)",
    "ier_delivery": "CREATE INDEX IF NOT EXISTS ix_ier_delivery_key ON staging.ier_delivery (shipment_id, shipment_line_number)",
    "ier_warehouse": "CREATE INDEX IF NOT EXISTS ix_ier_snapshot_id ON staging.ier_warehouse (inventory_snapshot_id)",
}


def validate_staging():
    """Airflow task: validate every IER batch with status 'ingested'."""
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
                    cur.execute("""INSERT INTO monitoring.ier_dq_log (batch_id, staging_table, rule_name, failed_rows)
                                   VALUES (%s, %s, %s, %s)""", (batch_id, table, rule, cur.rowcount))
                cur.execute(f"UPDATE staging.{table} SET dq_status = 'valid' WHERE batch_id = %s AND dq_status = 'pending'",
                            (batch_id,))
                valid = cur.rowcount
                cur.execute("UPDATE monitoring.etl_batches SET status = 'validated', validated_at = now() WHERE batch_id = %s",
                            (batch_id,))
                summary.append(dict(table=table, batch_id=batch_id, valid=valid, rejected_rule_hits=rejected))
                print(f"[validate] {table} batch {batch_id}: {valid:,} valid, {rejected} rule failures")
    return summary
