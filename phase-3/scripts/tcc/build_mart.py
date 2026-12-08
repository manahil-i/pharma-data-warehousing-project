"""TCC transformation & dimensional modelling: PostgreSQL staging (staging.tcc_*) -> DuckDB star schema.

ONE fact table (fact_cold_chain_reading, one row per IoT sensor reading) and 9 dimensions.
load_dimensions():   DimMedicine + DimWarehouse (conformed with SDI / IER), DimVehicle, DimShipment, DimDevice
                     (DimDate, DimTime and the junk DimReadingProfile are filled once when the mart is created)
load_facts():        adds the new sensor readings, works out the allowed range of every reading (dynamic range
                     validation), the excursion in degrees and how long each reading lasted (exposure minutes)
partition_readings(): writes the fact as Parquet files, one folder per month (partitioning)
New data is ADDED (incremental load) – the mart is never emptied, so history is kept.
The generic helpers (read staging, SCD merge) are re-used from the Phase 1 code.
"""
import datetime as dt
import itertools
import shutil

import pandas as pd

from sdi import reference as ref
from sdi.build_mart import validated_batches, read_staging, mark_loaded, merge_dimension, is_empty
from . import config
from .db import mart, pg

START_OF_HISTORY = dt.date(2023, 1, 1)

# 'Unknown' (-1) members: a fact row never loses a reading. Member 0 = 'not in transit' (warehouse-room readings).
MEMBERS = {
    "dim_medicine": [dict(medicine_key=-1, gtin14="UNKNOWN", internal_sku="UNKNOWN", med_name="Unknown"),
                     dict(medicine_key=0, gtin14="N/A", internal_sku="N/A", med_name="Not linked (warehouse room)")],
    "dim_warehouse": [dict(warehouse_key=-1, warehouse_id="UNKNOWN", warehouse_name="Unknown", warehouse_short="UNK")],
    "dim_device": [dict(device_key=-1, device_id="UNKNOWN", location_type="Unknown", monitored_area="Unknown")],
    "dim_vehicle": [dict(vehicle_key=-1, vehicle_id="UNKNOWN", carrier_name="Unknown", vehicle_type="Unknown"),
                    dict(vehicle_key=0, vehicle_id="NONE", carrier_id="N/A", carrier_name="Not in transit",
                         transport_mode="Warehouse storage", vehicle_type="Warehouse room", temperature_controlled="Y")],
    "dim_shipment": [dict(shipment_key=-1, shipment_id="UNKNOWN", carrier_name="Unknown", journey_status="Unknown"),
                     dict(shipment_key=0, shipment_id="NONE", carrier_name="Not in transit",
                          main_medicine="Not linked (warehouse room)", journey_status="Not in transit (warehouse room)")],
}
SCD2_DATES = {"dim_medicine", "dim_warehouse"}


def sql_value(v):
    return "'" + str(v).replace("'", "''") + "'" if isinstance(v, str) else str(v)


def ensure_mart(con):
    """Create the tables, the -1 / 0 member rows, the calendar, the 24 hours and the junk dimension."""
    con.execute(open(config.SQL_DIR / "01_create_mart.sql", encoding="utf-8").read())
    for c, t in (("excursion_event_id", "VARCHAR(50)"), ("excursion_start_ts", "TIMESTAMP")):   # marts made before these existed
        con.execute(f"ALTER TABLE fact_cold_chain_reading ADD COLUMN IF NOT EXISTS {c} {t}")
    for table, rows in MEMBERS.items():
        for row in rows:
            key, value = next(iter(row.items()))
            if con.execute(f"SELECT COUNT(*) FROM {table} WHERE {key} = {value}").fetchone()[0] == 0:
                if table in SCD2_DATES:
                    row = dict(row, row_effective_from="2023-01-01", row_effective_to="9999-12-31", is_current="Y")
                con.execute(f"INSERT INTO {table} ({', '.join(row)}) VALUES ({', '.join(sql_value(v) for v in row.values())})")
    if con.execute("SELECT COUNT(*) FROM dim_date").fetchone()[0] == 0:
        cal = pd.DataFrame(ref.calendar_rows(config.CALENDAR_START, config.CALENDAR_END), columns=ref.DATE_COLUMNS)
        con.register("cal_df", cal)
        con.execute(f"INSERT INTO dim_date SELECT {', '.join(ref.DATE_COLUMNS)} FROM cal_df")
        con.unregister("cal_df")
    if con.execute("SELECT COUNT(*) FROM dim_time").fetchone()[0] == 0:
        for h in range(24):
            part = "1 Night (00-06)" if h < 6 else "2 Morning (06-12)" if h < 12 else "3 Afternoon (12-18)" if h < 18 \
                else "4 Evening (18-24)"
            shift = "Day shift (06-18)" if 6 <= h < 18 else "Night shift (18-06)"
            con.execute("INSERT INTO dim_time VALUES (?, ?, ?, ?)", [h, f"{h:02d}:00", part, shift])
    if con.execute("SELECT COUNT(*) FROM dim_reading_profile").fetchone()[0] == 0:
        combos = itertools.product(["Normal", "Warning", "Critical"], ["Valid", "Suspect"], ["N", "Y"], ["N", "Y"])
        for k, (sev, qual, door, late) in enumerate(combos, 1):
            label = " · ".join([sev, qual] + (["door open"] if door == "Y" else []) + (["late"] if late == "Y" else []))
            con.execute("INSERT INTO dim_reading_profile VALUES (?, ?, ?, ?, ?, ?)", [k, sev, qual, door, late, label])


def pg_frame(sql, params=None):
    """Run a query on the staging database and return a DataFrame (numbers as float, dates as dates)."""
    with pg() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [c.name for c in cur.description]
        df = pd.DataFrame(cur.fetchall(), columns=cols)
    for c in df.columns:
        if df[c].map(lambda v: v.__class__.__name__ == "Decimal").any():
            df[c] = df[c].astype(float)
    return df


def table_exists(table):
    with pg() as conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s)", (f"staging.{table}",))
        return cur.fetchone()[0] is not None


# =============================================================== dimensions
def build_dim_medicine(con, batches):
    """Conformed with SDI and IER: same columns, same transformation rules."""
    cols = ["gtin14", "internal_sku", "generic_name", "therapeutic_class", "disease_category", "icd10_category",
            "dosage_form", "strength", "route_of_administration", "pack_size", "base_unit_of_measure",
            "prescription_class", "controlled_medicine_flag", "cold_chain_flag", "shelf_life_months",
            "recommended_retail_price_usd", "unit_manufacturing_cost_usd", "manufacturing_lead_time_days",
            "safety_stock_days", "reorder_review_cycle_days", "minimum_remaining_shelf_life_days", "effective_from_date"]
    m = read_staging("tcc_master_data", batches, cols)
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


def build_dim_warehouse(con, batches):
    """Conformed with IER: one row per warehouse, capacity is SCD Type 2 (a new version starts on the first
    snapshot date that shows the new capacity)."""
    if not batches:
        return {}
    ids = ",".join(map(str, batches))
    wh = pg_frame(f"""
        WITH w AS (SELECT warehouse_id, warehouse_name, warehouse_gln, snapshot_date::DATE AS d, batch_id,
                          warehouse_total_capacity_packs::NUMERIC::INTEGER AS cap
                   FROM staging.tcc_warehouse WHERE dq_status = 'valid' AND batch_id IN ({ids})),
             latest AS (SELECT DISTINCT ON (warehouse_id) warehouse_id, warehouse_name, warehouse_gln, cap
                        FROM w ORDER BY warehouse_id, d DESC, batch_id DESC)
        SELECT l.*, (SELECT MIN(d) FROM w WHERE w.warehouse_id = l.warehouse_id AND w.cap = l.cap) AS first_seen,
               EXISTS (SELECT 1 FROM staging.tcc_warehouse a WHERE a.warehouse_id = l.warehouse_id
                       AND a.storage_condition = '2-8 C' AND a.dq_status = 'valid') AS cold
        FROM latest l""")
    if wh.empty:
        return {}
    places = pg_frame("""SELECT DISTINCT destination_warehouse_id, destination_city, destination_state
                         FROM staging.tcc_delivery WHERE dq_status = 'valid'""") if table_exists("tcc_delivery") \
        else pd.DataFrame(columns=["destination_warehouse_id", "destination_city", "destination_state"])
    city = {r[0]: (r[1], r[2]) for r in places.itertuples(index=False)}
    empty = is_empty(con, "dim_warehouse", "warehouse_key")
    rows = []
    for r in wh.itertuples(index=False):
        rows.append(dict(warehouse_id=r.warehouse_id, warehouse_gln=r.warehouse_gln, warehouse_name=r.warehouse_name,
                         warehouse_short=ref.WAREHOUSE_SHORT.get(r.warehouse_name, r.warehouse_name[:6].upper()),
                         warehouse_region=ref.warehouse_region(r.warehouse_name),
                         warehouse_type="Cold Chain Hub" if "Cold Chain" in r.warehouse_name else "Distribution Center",
                         cold_chain_capable="Y" if r.cold else "N", capacity_packs=int(r.cap),
                         capacity_band=ref.band3(int(r.cap), *ref.CAPACITY_BANDS[:2], ref.CAPACITY_BANDS[2]),
                         city=city.get(r.warehouse_id, ("Unknown", "NA"))[0],
                         state=city.get(r.warehouse_id, ("Unknown", "NA"))[1],
                         eff_from=START_OF_HISTORY if empty else r.first_seen))
    inc = pd.DataFrame(rows)
    type2 = ["capacity_packs", "capacity_band"]
    type1 = [c for c in inc.columns if c not in type2 + ["warehouse_id", "eff_from"]]
    return merge_dimension(con, "dim_warehouse", "warehouse_key", "warehouse_id", inc, type1, type2, "seq_warehouse")


MODE_CODE = {"Road": ("ROAD", "Standard truck", "N"), "Refrigerated road": ("REEF", "Refrigerated truck (reefer)", "Y"),
             "Air": ("AIR", "Air cargo", "N")}


def vehicle_id(carrier_id, mode):
    return f"{carrier_id}-{MODE_CODE.get(mode, (mode[:4].upper(),))[0]}"


def build_dim_vehicle(con):
    """A vehicle = the carrier's vehicle type (carrier x transport mode); the data has no truck numbers."""
    if not table_exists("tcc_delivery"):
        return {}
    v = pg_frame("""SELECT DISTINCT carrier_id, carrier_name, transport_mode FROM staging.tcc_delivery
                    WHERE dq_status = 'valid'""")
    if v.empty:
        return {}
    inc = pd.DataFrame({
        "vehicle_id": [vehicle_id(c, m) for c, m in zip(v.carrier_id, v.transport_mode)],
        "carrier_id": v.carrier_id, "carrier_name": v.carrier_name, "transport_mode": v.transport_mode,
        "vehicle_type": v.transport_mode.map(lambda m: MODE_CODE.get(m, ("", m, "N"))[1]),
        "temperature_controlled": v.transport_mode.map(lambda m: MODE_CODE.get(m, ("", "", "N"))[2]),
        "eff_from": START_OF_HISTORY}).drop_duplicates("vehicle_id")
    type1 = [c for c in inc.columns if c not in ("vehicle_id", "eff_from")]
    return merge_dimension(con, "dim_vehicle", "vehicle_key", "vehicle_id", inc, type1, [], "seq_vehicle", scd2=False)


SHIPMENT_SQL = """
WITH d AS (SELECT * FROM staging.tcc_delivery WHERE dq_status = 'valid'),
m AS (SELECT DISTINCT ON (gtin14) gtin14, generic_name, storage_min_temp_c::NUMERIC AS mn,
             storage_max_temp_c::NUMERIC AS mx, max_humidity_pct::NUMERIC AS hm
      FROM staging.tcc_master_data WHERE dq_status = 'valid' ORDER BY gtin14, batch_id DESC),
lots AS ({lots}),
main AS (SELECT DISTINCT ON (shipment_id) shipment_id, gtin14 FROM d
         ORDER BY shipment_id, shipped_quantity_packs::INTEGER DESC, shipment_line_number::INTEGER)
SELECT d.shipment_id, MIN(d.sscc18) AS sscc18, MIN(d.origin_plant_name) AS origin_plant,
       MIN(d.destination_warehouse_id) AS destination_warehouse_id, MIN(d.carrier_id) AS carrier_id,
       MIN(d.carrier_name) AS carrier_name, MIN(d.transport_mode) AS transport_mode,
       MIN(main.gtin14) AS main_medicine_gtin, MIN(mm.generic_name) AS main_medicine,
       COUNT(DISTINCT d.gtin14) AS medicines_on_board, COUNT(*) AS line_count,
       STRING_AGG(DISTINCT d.production_batch_id, ', ') AS batch_ids, STRING_AGG(DISTINCT lots.lot, ', ') AS lot_ids,
       MIN(d.dispatch_date::DATE) AS dispatch_date, MIN(d.promised_delivery_date::DATE) AS promised_date,
       MAX(d.actual_delivery_date::DATE) AS delivery_date, MIN(lots.stocked) AS stocked_date,
       MAX(d.distance_miles::NUMERIC) AS distance_miles, MAX(d.transit_hours::NUMERIC) AS transit_hours,
       GREATEST(0, MAX(d.actual_delivery_date::DATE) - MIN(d.promised_delivery_date::DATE)) AS delay_days,
       MAX(lots.dts) AS dock_to_stock_hours,
       SUM(d.shipped_quantity_packs::NUMERIC) AS shipped_packs, SUM(d.received_quantity_packs::NUMERIC) AS received_packs,
       SUM(d.damaged_quantity_packs::NUMERIC) AS damaged_packs, SUM(d.short_quantity_packs::NUMERIC) AS short_packs,
       ROUND(SUM(d.freight_cost_usd::NUMERIC), 2) AS freight_cost_usd,
       CASE WHEN BOOL_AND(d.on_time_delivery_flag = 'Y') THEN 'Y' ELSE 'N' END AS on_time,
       CASE WHEN BOOL_AND(d.in_full_delivery_flag = 'Y') THEN 'Y' ELSE 'N' END AS in_full,
       CASE WHEN BOOL_AND(d.otif_flag = 'Y') THEN 'Y' ELSE 'N' END AS otif,
       COALESCE(STRING_AGG(DISTINCT NULLIF(NULLIF(d.delivery_exception_reason, ''), 'None'), '; '), 'None') AS exception_reason,
       MAX(d.cold_chain_required_flag) AS cold_chain_required,
       MAX(m.mn) AS min_allowed_c, MIN(m.mx) AS max_allowed_c, MIN(m.hm) AS max_humidity_pct
FROM d
LEFT JOIN m ON m.gtin14 = d.gtin14
LEFT JOIN main ON main.shipment_id = d.shipment_id
LEFT JOIN m mm ON mm.gtin14 = main.gtin14
LEFT JOIN lots ON lots.inbound_shipment_id = d.shipment_id AND lots.inbound_shipment_line_number = d.shipment_line_number
GROUP BY d.shipment_id
"""
LOTS_SQL = """SELECT inbound_shipment_id, inbound_shipment_line_number, MIN(warehouse_lot_id) AS lot,
                     MIN(snapshot_date::DATE) AS stocked,
                     MAX(CASE WHEN staging.is_num(dock_to_stock_hours) THEN dock_to_stock_hours::NUMERIC END) AS dts
              FROM staging.tcc_warehouse
              WHERE dq_status = 'valid' AND COALESCE(received_quantity_packs, '0') NOT IN ('0', '')
              GROUP BY 1, 2"""
NO_LOTS_SQL = "SELECT ''::TEXT AS inbound_shipment_id, ''::TEXT AS inbound_shipment_line_number, ''::TEXT AS lot, " \
              "NULL::DATE AS stocked, NULL::NUMERIC AS dts WHERE FALSE"


def build_dim_shipment(con):
    """One row per shipment = the traceability chain (plant -> batch -> carrier -> warehouse -> lot) and the
    delivery performance. Re-built from all valid delivery lines each run (about 1,000 rows) and merged as
    SCD Type 1, so a shipment's row is completed when its lot shows up in the warehouse file later."""
    if not (table_exists("tcc_delivery") and table_exists("tcc_master_data")):
        return {}
    s = pg_frame(SHIPMENT_SQL.format(lots=LOTS_SQL if table_exists("tcc_warehouse") else NO_LOTS_SQL))
    if s.empty:
        return {}
    s["vehicle_id"] = [vehicle_id(c, m) for c, m in zip(s.carrier_id, s.transport_mode)]
    s["journey_status"] = s.stocked_date.map(lambda d: "Delivered – in stock" if pd.notna(d) and d is not None
                                             else "Delivered – not in stock yet")
    s["eff_from"] = START_OF_HISTORY
    s = s.drop(columns=["carrier_id", "transport_mode"])
    for c in ("dispatch_date", "promised_date", "delivery_date", "stocked_date"):
        s[c] = pd.to_datetime(s[c])
    type1 = [c for c in s.columns if c not in ("shipment_id", "eff_from")]
    return merge_dimension(con, "dim_shipment", "shipment_key", "shipment_id", s, type1, [], "seq_shipment", scd2=False)


def build_dim_device(con, batches):
    """One row per IoT logger. Room loggers get the range of their room type, shipment loggers the range of
    the medicine on board (taken from DimShipment)."""
    if not batches:
        return {}
    ids = ",".join(map(str, batches))
    d = pg_frame(f"""SELECT device_id, MIN(device_type) AS device_type, MIN(asset_type) AS asset_type,
                            MIN(NULLIF(warehouse_id, '')) AS warehouse_id, MIN(NULLIF(storage_zone_id, '')) AS zone,
                            MIN(NULLIF(shipment_id, '')) AS shipment_id, MIN(source_stream) AS source_stream,
                            MIN(event_timestamp_utc)::DATE AS first_reading_date,
                            MIN(storage_min_temp_c::NUMERIC) AS lo, MIN(storage_max_temp_c::NUMERIC) AS hi,
                            MIN(max_humidity_pct::NUMERIC) AS hm
                     FROM staging.tcc_iot WHERE dq_status = 'valid' AND batch_id IN ({ids}) GROUP BY device_id""")
    if d.empty:
        return {}
    ship = dict((r[0], r[1:]) for r in con.execute(
        "SELECT shipment_id, destination_warehouse_id, min_allowed_c, max_allowed_c, max_humidity_pct, "
        "cold_chain_required FROM dim_shipment WHERE shipment_key > 0").fetchall())
    rows = []
    for r in d.itertuples(index=False):
        if r.zone:                                            # warehouse room logger
            kind = "COLD" if "COLD" in r.zone else "AMB"
            lo, hi, hm = config.ROOM_LIMITS[kind]
            room_no = int(r.zone.rsplit("-", 1)[-1])
            rows.append(dict(device_id=r.device_id, device_type=r.device_type, location_type="Warehouse room",
                             warehouse_id=r.warehouse_id, storage_zone_id=r.zone,
                             monitored_area=f"{r.warehouse_id} {'Cold' if kind == 'COLD' else 'Ambient'} room {room_no}",
                             room_type="Cold room (2-8 °C)" if kind == "COLD" else "Ambient room (15-25 °C)",
                             lo=lo, hi=hi, hm=hm, source_stream=r.source_stream, first_reading_date=r.first_reading_date))
        else:                                                 # shipment logger
            dest, lo, hi, hm, cold = ship.get(r.shipment_id, (None, r.lo, r.hi, r.hm, None))
            cold_trip = (lo is not None and float(lo) < 10)
            rows.append(dict(device_id=r.device_id, device_type=r.device_type, location_type="In transit",
                             warehouse_id=dest or "Unknown", storage_zone_id="N/A", monitored_area=f"Shipment {r.shipment_id}",
                             room_type="Cold-chain shipment" if cold_trip else "Ambient shipment",
                             lo=lo, hi=hi, hm=hm, source_stream=r.source_stream, first_reading_date=r.first_reading_date))
    inc = pd.DataFrame(rows)
    inc["allowed_range"] = inc.lo.map("{:.0f}".format) + "-" + inc.hi.map("{:.0f}".format) + " °C"
    inc = inc.rename(columns={"lo": "min_allowed_c", "hi": "max_allowed_c", "hm": "max_humidity_pct"})
    inc["eff_from"] = START_OF_HISTORY
    keep_first = ["first_reading_date"]                       # never overwritten by a later batch
    type1 = [c for c in inc.columns if c not in ["device_id", "eff_from"] + keep_first]
    return merge_dimension(con, "dim_device", "device_key", "device_id", inc, type1, keep_first, "seq_device", scd2=False)


def load_dimensions():
    """Airflow task: update the dimensions from the validated staging batches."""
    master_b, del_b, wh_b = (validated_batches(t) for t in ("tcc_master_data", "tcc_delivery", "tcc_warehouse"))
    iot_b = validated_batches("tcc_iot")
    out = {}
    with mart() as con:
        ensure_mart(con)
        con.execute("BEGIN TRANSACTION")     # all dimensions change together, or (on error) not at all
        out["dim_medicine"] = build_dim_medicine(con, master_b)
        out["dim_warehouse"] = build_dim_warehouse(con, wh_b)
        if del_b or wh_b or master_b:        # delivery lines / lots / medicine ranges changed -> refresh trips
            out["dim_vehicle"] = build_dim_vehicle(con)
            out["dim_shipment"] = build_dim_shipment(con)
        out["dim_device"] = build_dim_device(con, iot_b)
        con.execute("COMMIT")
    mark_loaded(master_b + del_b + wh_b)     # these three files feed dimensions only
    print("[dimensions]", out)
    return out


# =============================================================== fact
IOT_COLS = ["sensor_reading_id", "device_id", "shipment_id", "warehouse_id", "storage_zone_id", "event_timestamp_utc",
            "temperature_c", "relative_humidity_pct", "shock_g", "battery_level_pct", "signal_strength_dbm",
            "data_latency_seconds", "storage_min_temp_c", "storage_max_temp_c", "max_humidity_pct",
            "door_open_flag", "alert_severity", "reading_quality", "late_arrival_flag"]

FACT_SQL = """
INSERT OR REPLACE INTO fact_cold_chain_reading
WITH x AS (
    SELECT r.*, dv.device_key, s.shipment_key, s.main_medicine_gtin, v.vehicle_key,
           COALESCE(NULLIF(r.warehouse_id, ''), s.destination_warehouse_id, dv.warehouse_id) AS wh_id,
           -- dynamic range: the room's range for room loggers, the medicine's range for shipments
           CASE WHEN r.shipment_id <> '' THEN COALESCE(s.min_allowed_c, r.dev_lo) ELSE COALESCE(dv.min_allowed_c, r.dev_lo) END AS lo,
           CASE WHEN r.shipment_id <> '' THEN COALESCE(s.max_allowed_c, r.dev_hi) ELSE COALESCE(dv.max_allowed_c, r.dev_hi) END AS hi,
           CASE WHEN r.shipment_id <> '' THEN COALESCE(s.max_humidity_pct, r.dev_hm) ELSE COALESCE(dv.max_humidity_pct, r.dev_hm) END AS hm
    FROM r
    LEFT JOIN dim_device dv  ON dv.device_id = r.device_id
    LEFT JOIN dim_shipment s ON s.shipment_id = r.shipment_id AND r.shipment_id <> ''
    LEFT JOIN dim_vehicle v  ON v.vehicle_id = s.vehicle_id
)
SELECT CAST(strftime(x.ts, '%Y%m%d') AS INTEGER), CAST(hour(x.ts) AS TINYINT),
       COALESCE(x.device_key, -1), COALESCE(wh.warehouse_key, -1),
       CASE WHEN x.shipment_id = '' THEN 0 ELSE COALESCE(x.vehicle_key, -1) END,
       CASE WHEN x.shipment_id = '' THEN 0 ELSE COALESCE(x.shipment_key, -1) END,
       CASE WHEN x.shipment_id = '' THEN 0 ELSE COALESCE(m.medicine_key, -1) END,
       COALESCE(p.profile_key, -1),
       x.sensor_reading_id, x.ts, x.temp, x.hum, x.shock, x.battery, x.signal, x.latency,
       x.lo, x.hi, x.hm,
       ROUND(GREATEST(x.temp - x.hi, x.lo - x.temp, 0), 2),
       CASE WHEN x.temp NOT BETWEEN x.lo AND x.hi THEN 1 ELSE 0 END,
       CASE WHEN x.hum > x.hm THEN 1 ELSE 0 END,
       CASE WHEN x.temp NOT BETWEEN x.lo AND x.hi OR x.hum > x.hm THEN 1 ELSE 0 END,
       CASE WHEN x.shock >= {shock} THEN 1 ELSE 0 END,
       NULL, NULL, x.batch_id, NULL, NULL
FROM x
-- SCD Type 2: use the warehouse / medicine version that was valid on the day of the reading
LEFT JOIN dim_warehouse wh ON wh.warehouse_id = x.wh_id
                          AND CAST(x.ts AS DATE) BETWEEN wh.row_effective_from AND wh.row_effective_to
LEFT JOIN dim_medicine m   ON m.gtin14 = x.main_medicine_gtin
                          AND CAST(x.ts AS DATE) BETWEEN m.row_effective_from AND m.row_effective_to
LEFT JOIN dim_reading_profile p ON p.alert_severity = x.severity AND p.reading_quality = x.quality
                               AND p.door_open = x.door AND p.late_arrival = x.late
ORDER BY x.ts
"""

# every reading "lasts" until the same logger's next reading (max 3 hours) -> exposure minutes add up correctly
MINUTES_SQL = """
UPDATE fact_cold_chain_reading f
SET minutes_covered = g.mins, out_of_range_minutes = f.out_of_range * g.mins
FROM (SELECT sensor_reading_id,
             LEAST(COALESCE(date_diff('minute', event_ts, LEAD(event_ts) OVER (PARTITION BY device_key ORDER BY event_ts)),
                            CASE WHEN shipment_key = 0 THEN {gap} ELSE 30 END), {gap}) AS mins
      FROM fact_cold_chain_reading
      WHERE device_key IN (SELECT DISTINCT device_key FROM fact_cold_chain_reading WHERE load_batch_id IN ({ids}))) g
WHERE f.sensor_reading_id = g.sensor_reading_id
"""


# back-to-back out-of-range readings of one logger = ONE excursion event (id = logger @ first reading time)
EVENTS_SQL = """
UPDATE fact_cold_chain_reading f
SET excursion_event_id = e.event_id, excursion_start_ts = e.start_ts
FROM (SELECT sensor_reading_id, start_ts, dev || '@' || strftime(start_ts, '%Y-%m-%dT%H:%M') AS event_id
      FROM (SELECT g.*, MIN(event_ts) OVER (PARTITION BY device_key, grp) AS start_ts
            FROM (SELECT f.sensor_reading_id, f.device_key, f.event_ts, f.out_of_range, d.device_id AS dev,
                         SUM(CASE WHEN f.out_of_range = 1 AND COALESCE(f.prev, 0) = 0 THEN 1 ELSE 0 END)
                             OVER (PARTITION BY f.device_key ORDER BY f.event_ts ROWS UNBOUNDED PRECEDING) AS grp
                  FROM (SELECT *, LAG(out_of_range) OVER (PARTITION BY device_key ORDER BY event_ts) AS prev
                        FROM fact_cold_chain_reading
                        WHERE device_key IN (SELECT DISTINCT device_key FROM fact_cold_chain_reading
                                             WHERE load_batch_id IN ({ids}))) f
                  JOIN dim_device d USING (device_key)) g
            WHERE g.out_of_range = 1) x) e
WHERE f.sensor_reading_id = e.sensor_reading_id
"""


def load_facts():
    """Airflow task: add the validated sensor readings to fact_cold_chain_reading."""
    iot_b = validated_batches("tcc_iot")
    out = {}
    if not iot_b:
        print("[facts] no new sensor readings")
        return out
    with mart() as con:
        ensure_mart(con)
        con.execute("BEGIN TRANSACTION")     # the whole load happens, or (on error) nothing -> safe to retry
        for b in iot_b:                       # one stream file at a time keeps memory low
            df = read_staging("tcc_iot", [b], IOT_COLS)
            if df.empty:
                continue
            con.register("iot_df", df)
            con.execute("""CREATE OR REPLACE TEMP TABLE r AS SELECT
                sensor_reading_id, device_id, shipment_id, warehouse_id,
                CAST(replace(replace(event_timestamp_utc, 'T', ' '), 'Z', '') AS TIMESTAMP) AS ts,
                CAST(temperature_c AS DECIMAL(5,2)) AS temp, CAST(relative_humidity_pct AS DECIMAL(5,2)) AS hum,
                CAST(shock_g AS DECIMAL(6,3)) AS shock, TRY_CAST(battery_level_pct AS DECIMAL(5,1)) AS battery,
                TRY_CAST(signal_strength_dbm AS SMALLINT) AS signal, TRY_CAST(data_latency_seconds AS INTEGER) AS latency,
                TRY_CAST(storage_min_temp_c AS DECIMAL(5,1)) AS dev_lo, TRY_CAST(storage_max_temp_c AS DECIMAL(5,1)) AS dev_hi,
                TRY_CAST(max_humidity_pct AS DECIMAL(5,1)) AS dev_hm,
                COALESCE(NULLIF(alert_severity, ''), 'Normal') AS severity,
                COALESCE(NULLIF(reading_quality, ''), 'Valid') AS quality,
                COALESCE(NULLIF(door_open_flag, ''), 'N') AS door, COALESCE(NULLIF(late_arrival_flag, ''), 'N') AS late,
                CAST(batch_id AS INTEGER) AS batch_id FROM iot_df""")
            con.unregister("iot_df")
            before = con.execute("SELECT COUNT(*) FROM fact_cold_chain_reading").fetchone()[0]
            con.execute(FACT_SQL.format(shock=config.SHOCK_ALERT_G))
            out[f"batch {b}"] = dict(source_rows=len(df),
                                     new_fact_rows=con.execute("SELECT COUNT(*) FROM fact_cold_chain_reading").fetchone()[0] - before)
        con.execute(MINUTES_SQL.format(gap=config.MAX_GAP_MINUTES, ids=",".join(map(str, iot_b))))
        con.execute(EVENTS_SQL.format(ids=",".join(map(str, iot_b))))
        con.execute("COMMIT")
    mark_loaded(iot_b)
    print("[facts]", out)
    return out


def partition_readings():
    """Airflow task: write the fact as Parquet, one folder per month (reading_month=2025-12/...).
    A query that filters one month then reads only that folder (partition pruning)."""
    target = config.READING_PARQUET
    if target.exists():
        shutil.rmtree(target)
    with mart(read_only=True) as con:
        if con.execute("SELECT COUNT(*) FROM fact_cold_chain_reading").fetchone()[0] == 0:
            return 0
        con.execute(f"""COPY (SELECT f.*, d.year_month AS reading_month
                              FROM fact_cold_chain_reading f JOIN dim_date d USING (date_key))
                        TO '{target.as_posix()}' (FORMAT PARQUET, PARTITION_BY (reading_month))""")
    months = sorted(p.name for p in target.iterdir() if p.is_dir())
    print(f"[partitions] {len(months)} monthly folders in {target}: {months[0]} .. {months[-1]}")
    return len(months)
