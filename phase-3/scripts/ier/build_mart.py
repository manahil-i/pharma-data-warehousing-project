"""IER transformation & dimensional modelling: PostgreSQL staging (staging.ier_*) -> DuckDB star schema.

load_dimensions(): DimMedicine and DimWarehouse (conformed with SDI, SCD Type 2), DimBatch (Type 1)
load_facts():      FactInventorySnapshot (daily periodic snapshot) and FactReplenishment (shipment lines)
partition_snapshots(): writes the snapshot fact as Parquet files, one folder per month (partitioning)
New data is ADDED (incremental load) – the mart is never emptied, so history is kept.
The generic helpers (read staging, SCD merge) are re-used from the Phase 1 code.
"""
import datetime as dt
import shutil

import pandas as pd

from sdi import reference as ref
from sdi.build_mart import validated_batches, read_staging, mark_loaded, merge_dimension, is_empty
from . import config
from .db import mart, pg

START_OF_HISTORY = dt.date(2023, 1, 1)

UNKNOWN_ROWS = {   # the 'Unknown' (-1) member of every dimension: facts never lose a row
    "dim_medicine": "(-1, 'UNKNOWN', 'UNKNOWN', 'Unknown', 'Unknown', 'Unknown', 'N/A', 'Unknown', 'Unknown', "
                    "'Unknown', 'Unknown', 'Unknown', 'N', 'N', 0, 'Unknown', 0, 0, 0, 0, 0, "
                    "DATE '2023-01-01', DATE '9999-12-31', 'Y')",
    "dim_warehouse": "(-1, 'UNKNOWN', 'N/A', 'Unknown', 'UNK', 'Unknown', 'Unknown', 'N', NULL, 'Unknown', "
                     "'Unknown', 'NA', DATE '2023-01-01', DATE '9999-12-31', 'Y')",
    "dim_batch": "(-1, 'UNKNOWN', 'N/A', 'UNKNOWN', 'N/A', 'Unknown', 'Unknown', NULL, NULL, NULL, NULL, NULL, "
                 "'Unknown', 'Unknown', 'N', NULL, NULL, NULL, 'None')",
}


def ensure_mart(con):
    """Create the tables, the 'Unknown' (-1) rows and the calendar (same calendar as SDI)."""
    con.execute(open(config.SQL_DIR / "01_create_mart.sql", encoding="utf-8").read())
    for table, values in UNKNOWN_ROWS.items():
        key = table.replace("dim_", "") + "_key"
        if con.execute(f"SELECT COUNT(*) FROM {table} WHERE {key} = -1").fetchone()[0] == 0:
            con.execute(f"INSERT INTO {table} VALUES {values}")
    if con.execute("SELECT COUNT(*) FROM dim_date").fetchone()[0] == 0:
        cal = pd.DataFrame(ref.calendar_rows(config.CALENDAR_START, config.CALENDAR_END), columns=ref.DATE_COLUMNS)
        con.register("cal_df", cal)
        con.execute(f"INSERT INTO dim_date SELECT {', '.join(ref.DATE_COLUMNS)} FROM cal_df")
        con.unregister("cal_df")


def all_valid(table, columns):
    """Every valid row of a staging table (used for small look-ups such as plant names)."""
    with pg() as conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s)", (f"staging.{table}",))
        if cur.fetchone()[0] is None:
            return pd.DataFrame(columns=columns)
        cur.execute(f"SELECT DISTINCT {', '.join(columns)} FROM staging.{table} WHERE dq_status = 'valid'")
        return pd.DataFrame(cur.fetchall(), columns=columns)


# =============================================================== dimensions
def build_dim_medicine(con, batches):
    """Conformed with SDI (same columns and rules) + 5 planning attributes from the master file."""
    cols = ["gtin14", "internal_sku", "generic_name", "therapeutic_class", "disease_category", "icd10_category",
            "dosage_form", "strength", "route_of_administration", "pack_size", "base_unit_of_measure",
            "prescription_class", "controlled_medicine_flag", "cold_chain_flag", "shelf_life_months",
            "recommended_retail_price_usd", "unit_manufacturing_cost_usd", "manufacturing_lead_time_days",
            "safety_stock_days", "reorder_review_cycle_days", "minimum_remaining_shelf_life_days", "effective_from_date"]
    m = read_staging("ier_master_data", batches, cols)
    if m.empty:
        return {}
    m = m.sort_values("batch_id").groupby("gtin14", as_index=False).tail(1)
    inc = pd.DataFrame({
        "gtin14": m.gtin14, "internal_sku": m.internal_sku, "med_name": m.generic_name.str.strip(),
        "med_class": m.therapeutic_class.str.strip(), "disease_cat": m.disease_category.str.strip(),
        "icd10_code": m.icd10_category, "therapy_type": m.disease_category.map(ref.THERAPY_TYPE).fillna("Unknown"),
        "dosage_strength": m.dosage_form + " " + m.strength, "admin_route": m.route_of_administration,
        "pack_size": m.pack_size + " " + m.base_unit_of_measure, "presc_class": m.prescription_class,
        "legal_control": m.controlled_medicine_flag, "cold_chain": m.cold_chain_flag,
        "shelf_life": m.shelf_life_months.astype(int),
        "price_tier": m.recommended_retail_price_usd.astype(float).map(ref.price_tier),
        "unit_cost": m.unit_manufacturing_cost_usd.astype(float).round(2),
        "lead_time_days": m.manufacturing_lead_time_days.astype(int),
        "safety_stock_days": m.safety_stock_days.astype(int),
        "review_cycle_days": m.reorder_review_cycle_days.astype(int),
        "min_shelf_life_days": m.minimum_remaining_shelf_life_days.astype(int),
        "eff_from": pd.to_datetime(m.effective_from_date).dt.date})
    if is_empty(con, "dim_medicine", "medicine_key"):      # first versions must cover all history
        inc["eff_from"] = START_OF_HISTORY
    type2 = ["presc_class", "legal_control"]
    type1 = [c for c in inc.columns if c not in type2 + ["gtin14", "eff_from"]]
    return merge_dimension(con, "dim_medicine", "medicine_key", "gtin14", inc, type1, type2, "seq_medicine")


def build_dim_warehouse(con, wh):
    """One row per warehouse. Capacity is SCD Type 2: when a warehouse is extended, the old row is
    closed and a new version starts on the first snapshot date that shows the new capacity."""
    if wh.empty:
        return {}
    places = all_valid("ier_delivery", ["destination_warehouse_id", "destination_city", "destination_state"])
    city = {r[0]: (r[1], r[2]) for r in places.itertuples(index=False)}
    empty = is_empty(con, "dim_warehouse", "warehouse_key")
    rows = []
    for wid, g in wh.sort_values(["snapshot_date", "batch_id"]).groupby("warehouse_id"):
        name = g.warehouse_name.iloc[-1]
        cap = int(float(g.warehouse_total_capacity_packs.iloc[-1]))
        first_seen = g[g.warehouse_total_capacity_packs.astype(float) == cap].snapshot_date.min()
        rows.append(dict(warehouse_id=wid, warehouse_gln=g.warehouse_gln.iloc[-1], warehouse_name=name,
                         warehouse_short=ref.WAREHOUSE_SHORT.get(name, name[:6].upper()),
                         warehouse_region=ref.warehouse_region(name),
                         warehouse_type="Cold Chain Hub" if "Cold Chain" in name else "Distribution Center",
                         cold_chain_capable="Y" if (g.storage_condition == "2-8 C").any() else "N",
                         capacity_packs=cap, capacity_band=ref.band3(cap, *ref.CAPACITY_BANDS[:2], ref.CAPACITY_BANDS[2]),
                         city=city.get(wid, ("Unknown", "NA"))[0], state=city.get(wid, ("Unknown", "NA"))[1],
                         eff_from=START_OF_HISTORY if empty else dt.date.fromisoformat(first_seen)))
    inc = pd.DataFrame(rows)
    type2 = ["capacity_packs", "capacity_band"]
    type1 = [c for c in inc.columns if c not in type2 + ["warehouse_id", "eff_from"]]
    return merge_dimension(con, "dim_warehouse", "warehouse_key", "warehouse_id", inc, type1, type2, "seq_warehouse")


def build_dim_batch(con, batches):
    cols = ["production_batch_id", "manufacturing_order_id", "gtin14", "plant_id", "manufacturing_priority",
            "order_date", "actual_completion_date", "batch_release_date", "expiry_date", "batch_status",
            "quality_test_status", "deviation_flag", "released_quantity_packs", "yield_pct", "delay_days", "delay_reason"]
    b = read_staging("ier_manufacturing", batches, cols)
    if b.empty:
        return {}
    b = b.sort_values("batch_id").groupby("production_batch_id", as_index=False).tail(1)
    plants = all_valid("ier_delivery", ["origin_plant_id", "origin_plant_name"]).drop_duplicates("origin_plant_id")
    plant_name = dict(zip(plants.origin_plant_id, plants.origin_plant_name))
    done, expiry = pd.to_datetime(b.actual_completion_date), pd.to_datetime(b.expiry_date)
    inc = pd.DataFrame({
        "production_batch_id": b.production_batch_id, "manufacturing_order_id": b.manufacturing_order_id,
        "gtin14": b.gtin14, "plant_id": b.plant_id, "plant_name": b.plant_id.map(plant_name).fillna(b.plant_id),
        "priority": b.manufacturing_priority, "order_date": pd.to_datetime(b.order_date).dt.date,
        "completion_date": done.dt.date, "release_date": pd.to_datetime(b.batch_release_date).dt.date,
        "expiry_date": expiry.dt.date, "shelf_life_days": (expiry - done).dt.days,
        "batch_status": b.batch_status, "quality_status": b.quality_test_status, "deviation_flag": b.deviation_flag,
        "released_qty": b.released_quantity_packs.astype(int), "yield_pct": b.yield_pct.astype(float),
        "delay_days": b.delay_days.astype(int), "delay_reason": b.delay_reason.replace("", "None"),
        "eff_from": START_OF_HISTORY})
    type1 = [c for c in inc.columns if c not in ("production_batch_id", "eff_from")]
    return merge_dimension(con, "dim_batch", "batch_key", "production_batch_id", inc, type1, [], "seq_batch", scd2=False)


WAREHOUSE_COLS = ["inventory_snapshot_id", "snapshot_date", "warehouse_lot_id", "production_batch_id", "gtin14",
                  "warehouse_id", "warehouse_gln", "warehouse_name", "storage_zone_id", "storage_condition",
                  "days_to_expiry", "inventory_status", "opening_quantity_packs", "received_quantity_packs",
                  "available_quantity_packs", "reserved_quantity_packs", "quarantine_quantity_packs",
                  "shipped_quantity_packs", "transfer_in_quantity_packs", "transfer_out_quantity_packs",
                  "damaged_quantity_packs", "expired_quantity_packs", "closing_quantity_packs", "stockout_flag",
                  "near_expiry_flag", "fefo_compliance_flag", "warehouse_total_capacity_packs"]
DELIVERY_COLS = ["shipment_id", "shipment_line_number", "production_batch_id", "gtin14", "destination_warehouse_id",
                 "carrier_name", "transport_mode", "dispatch_date", "promised_delivery_date", "actual_delivery_date",
                 "shipped_quantity_packs", "received_quantity_packs", "damaged_quantity_packs", "short_quantity_packs",
                 "on_time_delivery_flag", "in_full_delivery_flag", "otif_flag", "freight_cost_usd"]


def load_dimensions():
    """Airflow task: update DimMedicine, DimWarehouse and DimBatch from the validated staging batches."""
    master_b, mfg_b = validated_batches("ier_master_data"), validated_batches("ier_manufacturing")
    wh = read_staging("ier_warehouse", validated_batches("ier_warehouse"), WAREHOUSE_COLS)
    out = {}
    with mart() as con:
        ensure_mart(con)
        con.execute("BEGIN TRANSACTION")     # all dimensions change together, or (on error) not at all
        out["dim_medicine"] = build_dim_medicine(con, master_b)
        out["dim_warehouse"] = build_dim_warehouse(con, wh)
        out["dim_batch"] = build_dim_batch(con, mfg_b)
        con.execute("COMMIT")
    mark_loaded(master_b + mfg_b)          # these two files feed dimensions only
    print("[dimensions]", out)
    return out


# =============================================================== facts
FACT_SNAPSHOT_SQL = """
INSERT OR REPLACE INTO fact_inventory_snapshot
SELECT CAST(strftime(w.snapshot_date, '%Y%m%d') AS INTEGER),
       COALESCE(wh.warehouse_key, -1), COALESCE(m.medicine_key, -1), COALESCE(b.batch_key, -1),
       w.warehouse_lot_id, w.storage_zone_id, w.inventory_status,
       CASE WHEN w.days_to_expiry <= 0   THEN '1 Expired'
            WHEN w.days_to_expiry <= 30  THEN '2 0-30 days'
            WHEN w.days_to_expiry <= 60  THEN '3 31-60 days'
            WHEN w.days_to_expiry <= 90  THEN '4 61-90 days'
            WHEN w.days_to_expiry <= 180 THEN '5 91-180 days'
            ELSE '6 Over 180 days' END,
       w.opening, w.received, w.available, w.reserved, w.quarantine, w.shipped, w.transfer_in, w.transfer_out,
       w.damaged, w.expired, w.closing, ROUND(w.closing * COALESCE(m.unit_cost, 0), 2), w.days_to_expiry,
       w.stockout_flag, w.near_expiry_flag, w.fefo_flag,
       CASE WHEN w.shipped > 0 THEN 'Y' ELSE 'N' END,
       w.batch_id
FROM w
-- SCD Type 2: use the dimension version that was valid on the snapshot date
LEFT JOIN dim_medicine m   ON m.gtin14 = w.gtin14
                          AND w.snapshot_date BETWEEN m.row_effective_from AND m.row_effective_to
LEFT JOIN dim_warehouse wh ON wh.warehouse_id = w.warehouse_id
                          AND w.snapshot_date BETWEEN wh.row_effective_from AND wh.row_effective_to
LEFT JOIN dim_batch b      ON b.production_batch_id = w.production_batch_id
ORDER BY 1
"""

FACT_REPLENISHMENT_SQL = """
INSERT OR REPLACE INTO fact_replenishment
SELECT CAST(strftime(r.dispatch, '%Y%m%d') AS INTEGER), CAST(strftime(r.promised, '%Y%m%d') AS INTEGER),
       CAST(strftime(r.delivered, '%Y%m%d') AS INTEGER),
       COALESCE(wh.warehouse_key, -1), COALESCE(m.medicine_key, -1), COALESCE(b.batch_key, -1),
       r.shipment_id, r.line_no, r.carrier_name, r.transport_mode,
       r.shipped, r.received, r.damaged, r.short,
       date_diff('day', r.dispatch, r.delivered),
       GREATEST(0, date_diff('day', r.promised, r.delivered)),
       date_diff('day', b.order_date, r.delivered),
       r.on_time, r.in_full, r.otif, r.freight, r.batch_id
FROM r
LEFT JOIN dim_medicine m   ON m.gtin14 = r.gtin14 AND r.delivered BETWEEN m.row_effective_from AND m.row_effective_to
LEFT JOIN dim_warehouse wh ON wh.warehouse_id = r.warehouse_id
                          AND r.delivered BETWEEN wh.row_effective_from AND wh.row_effective_to
LEFT JOIN dim_batch b      ON b.production_batch_id = r.production_batch_id
ORDER BY 1
"""


def load_facts():
    """Airflow task: add the validated warehouse snapshots and shipment lines to the two fact tables."""
    wh_b, del_b = validated_batches("ier_warehouse"), validated_batches("ier_delivery")
    wh = read_staging("ier_warehouse", wh_b, WAREHOUSE_COLS)
    dl = read_staging("ier_delivery", del_b, DELIVERY_COLS)
    out = {}
    with mart() as con:
        ensure_mart(con)
        con.execute("BEGIN TRANSACTION")     # both facts load together, or (on error) not at all -> safe to retry
        if not wh.empty:
            con.register("wh_df", wh)
            con.execute("""CREATE OR REPLACE TEMP TABLE w AS SELECT
                CAST(snapshot_date AS DATE) AS snapshot_date, warehouse_lot_id, production_batch_id, gtin14,
                warehouse_id, storage_zone_id, inventory_status, CAST(days_to_expiry AS INTEGER) AS days_to_expiry,
                CAST(opening_quantity_packs AS INTEGER) AS opening, CAST(received_quantity_packs AS INTEGER) AS received,
                CAST(available_quantity_packs AS INTEGER) AS available, CAST(reserved_quantity_packs AS INTEGER) AS reserved,
                CAST(quarantine_quantity_packs AS INTEGER) AS quarantine, CAST(shipped_quantity_packs AS INTEGER) AS shipped,
                CAST(transfer_in_quantity_packs AS INTEGER) AS transfer_in,
                CAST(transfer_out_quantity_packs AS INTEGER) AS transfer_out,
                CAST(damaged_quantity_packs AS INTEGER) AS damaged, CAST(expired_quantity_packs AS INTEGER) AS expired,
                CAST(closing_quantity_packs AS INTEGER) AS closing, stockout_flag, near_expiry_flag,
                fefo_compliance_flag AS fefo_flag, CAST(batch_id AS INTEGER) AS batch_id FROM wh_df""")
            con.unregister("wh_df")
            before = con.execute("SELECT COUNT(*) FROM fact_inventory_snapshot").fetchone()[0]
            con.execute(FACT_SNAPSHOT_SQL)
            out["fact_inventory_snapshot"] = dict(
                source_rows=len(wh), new_fact_rows=con.execute("SELECT COUNT(*) FROM fact_inventory_snapshot").fetchone()[0] - before)
        if not dl.empty:
            con.register("dl_df", dl)
            con.execute("""CREATE OR REPLACE TEMP TABLE r AS SELECT
                shipment_id, CAST(shipment_line_number AS TINYINT) AS line_no, production_batch_id, gtin14,
                destination_warehouse_id AS warehouse_id, carrier_name, transport_mode,
                CAST(dispatch_date AS DATE) AS dispatch, CAST(promised_delivery_date AS DATE) AS promised,
                CAST(actual_delivery_date AS DATE) AS delivered,
                CAST(shipped_quantity_packs AS INTEGER) AS shipped, CAST(received_quantity_packs AS INTEGER) AS received,
                CAST(damaged_quantity_packs AS INTEGER) AS damaged, CAST(short_quantity_packs AS INTEGER) AS short,
                on_time_delivery_flag AS on_time, in_full_delivery_flag AS in_full, otif_flag AS otif,
                CAST(freight_cost_usd AS DECIMAL(12,2)) AS freight, CAST(batch_id AS INTEGER) AS batch_id FROM dl_df""")
            con.unregister("dl_df")
            before = con.execute("SELECT COUNT(*) FROM fact_replenishment").fetchone()[0]
            con.execute(FACT_REPLENISHMENT_SQL)
            out["fact_replenishment"] = dict(
                source_rows=len(dl), new_fact_rows=con.execute("SELECT COUNT(*) FROM fact_replenishment").fetchone()[0] - before)
        con.execute("COMMIT")
    mark_loaded(wh_b + del_b)
    print("[facts]", out)
    return out


def partition_snapshots():
    """Airflow task: write the snapshot fact as Parquet, one folder per month (snapshot_month=2025-12/...).
    A query that filters one month then reads only that folder (partition pruning)."""
    target = config.SNAPSHOT_PARQUET
    if target.exists():
        shutil.rmtree(target)
    with mart(read_only=True) as con:
        con.execute(f"""COPY (SELECT f.*, d.year_month AS snapshot_month
                              FROM fact_inventory_snapshot f JOIN dim_date d USING (date_key))
                        TO '{target.as_posix()}' (FORMAT PARQUET, PARTITION_BY (snapshot_month))""")
    months = sorted(p.name for p in target.iterdir() if p.is_dir())
    print(f"[partitions] {len(months)} monthly folders in {target}: {months[0]} .. {months[-1]}")
    return len(months)
