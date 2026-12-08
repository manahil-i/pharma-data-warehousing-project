"""TCC data oversampling generator – creates NEW months of IoT sensor readings, deliveries and warehouse snapshots.

Refresh n creates 3 new months after the last real month (Dec 2025):
    refresh 1 -> Jan-Mar 2026, refresh 2 -> Apr-Jun 2026, refresh 3 -> Jul-Sep 2026 ...

How it works (explain this in the generator part of your report):
1. Deliveries and warehouse snapshots are made EXACTLY like the Phase 2 (IER) generator does (same code, same
   random seed), so the IER and TCC marts see the same new shipments and lots – important for Phase 4.
2. Sensor readings: every new month copies the real readings of the same month of 2025 –
   room loggers (every 3 hours) and the loggers of the shipments copied in step 1 – so seasonal patterns stay.
3. Times move forward by whole years (2025 -> 2026). Shipment loggers and shipments get the suffix '-G1'
   (copy 1 year later), the same rule the IER generator uses for shipments. Reading IDs continue in a new block.
4. Small random noise (+-0.15 C) is added to normal temperatures, without pushing any reading across a limit,
   so the new data is not a perfect copy.
5. A story for the demo, so the dashboards visibly change:
     refresh 1: a cold room fails – WH002 Cold room 1 warms to 9-13 C for 12 hours on 17 Feb 2026;
     refresh 2: a refrigerated truck breaks down – one shipment's temperature rises above its limit for 5 hours.
   Refresh 2 also extends warehouse WH003 (SCD Type 2 on capacity, same as the IER generator).
6. Data-quality test: a few broken rows are added on purpose (missing device, impossible 999.9 C, humidity 140%,
   bad time, duplicate reading IDs, a duplicate shipment line, a delivery before its dispatch, a snapshot with no
   warehouse / a bad date) so you can show the stream check and the validation rules catching them.

Output (in data/tcc/landing, picked up automatically by the tcc_pipeline DAG):
    03_manufacturer_delivery_data_refresh{n}.csv        -> batch ingestion
    04_warehouse_data_refresh{n}.csv                    -> batch ingestion
    07_iot_streaming_data_refresh{n}_2026-01.csv (x3)   -> streaming ingestion, one month per pipeline run
and statistics for your report in data/tcc/generated/refresh{n}_stats.json

Run:  python -m tcc.generate_data --refresh 1     (or trigger the Airflow DAG tcc_generate_data)
"""
import argparse
import json
import os
import datetime as dt

import numpy as np
import pandas as pd

from ier.generate_data import make_refresh, shift_years, new_id
from . import config

SOURCE_YEAR = 2025
IOT_FILE = "07_iot_streaming_data.csv"
COLD_ROOM_FAILURE = dict(device="IOT-WH002-COLD-01", day="2026-02-17",
                         temps={"06": 9.4, "09": 11.2, "12": 12.6, "15": 10.1})     # refresh 1 story
REEFER_FAILURE_HOURS = 5                                                            # refresh 2 story


def limits_of(df):
    return df.StorageMinTempC.astype(float), df.StorageMaxTempC.astype(float), df.MaxHumidityPct.astype(float)


def set_flags(df):
    """Breach flags and alert level of (changed) readings, with the same rules the pipeline uses."""
    lo, hi, hm = limits_of(df)
    t, h, s = df.TemperatureC.astype(float), df.RelativeHumidityPct.astype(float), df.ShockG.astype(float)
    exc = np.maximum(np.maximum(t - hi, lo - t), 0)
    tb, hb, sb = exc > 0, h > hm, s >= config.SHOCK_ALERT_G
    df["TemperatureBreachFlag"] = np.where(tb, "Y", "N")
    df["HumidityBreachFlag"] = np.where(hb, "Y", "N")
    df["ThresholdBreachFlag"] = np.where(tb | hb | sb, "Y", "N")
    critical = (exc > config.CRITICAL_EXCURSION_C) | (s >= 3.5)
    df["AlertSeverity"] = np.where(critical, "Critical", np.where(tb | hb | sb, "Warning", "Normal"))
    return df


def make_iot(months, d_new, rng, n):
    src = pd.read_csv(config.SOURCE / IOT_FILE, dtype=str, keep_default_na=False)
    src_dlv = pd.read_csv(config.SOURCE / "03_manufacturer_delivery_data.csv", dtype=str, keep_default_na=False)
    parts, stats = {}, []
    for month in months:
        years = month.year - SOURCE_YEAR
        key = f"{SOURCE_YEAR}-{month.month:02d}"
        rooms = src[(src.AssetType == "WarehouseZone") & (src.EventTimestampUTC.str[:7] == key)]
        trips = set(src_dlv[src_dlv.DispatchDate.str[:7] == key].ShipmentID)
        ships = src[(src.AssetType == "Shipment") & src.ShipmentID.isin(trips)]
        p = pd.concat([rooms, ships], ignore_index=True)
        p["years"] = years
        p["month"] = str(month)[:7]                 # a trip belongs to the month it left (one file per month)
        parts[month] = p
        stats.append(dict(month=str(month), source_month=key, room_readings=len(rooms), shipment_readings=len(ships),
                          shipments_with_logger=len(set(ships.ShipmentID))))
    allp = pd.concat(parts.values(), ignore_index=True)
    # ---- move times forward, new IDs
    for c in ("EventTimestampUTC", "IngestionTimestampUTC"):
        allp[c] = [shift_years(t, y) for t, y in zip(allp[c], allp.years)]
    is_ship = allp.AssetType == "Shipment"
    allp.loc[is_ship, "ShipmentID"] = [new_id(t, y) for t, y in zip(allp.ShipmentID[is_ship], allp.years[is_ship])]
    allp.loc[is_ship, "DeviceID"] = [new_id(t, y) for t, y in zip(allp.DeviceID[is_ship], allp.years[is_ship])]
    start = 1_000_000_000 + n * 10_000_000
    allp = allp.sort_values(["EventTimestampUTC", "DeviceID"], ignore_index=True)
    allp["SensorReadingID"] = [f"IOTR-{i:010d}" for i in range(start, start + len(allp))]
    # ---- small noise on temperatures that stays on the same side of every limit
    lo, hi, _ = limits_of(allp)
    t = allp.TemperatureC.astype(float)
    noisy = (t + rng.normal(0, 0.15, len(allp))).round(2)
    same_side = ((t >= lo) & (t <= hi)) == ((noisy >= lo) & (noisy <= hi))
    allp["TemperatureC"] = np.where(same_side, noisy, t).astype(str)
    allp["SourceStream"] = np.where(is_ship, "mqtt/pharma/transport/telemetry", "mqtt/pharma/warehouse/environment")
    story = None
    # ---- the demo story
    if n == 1:
        f = COLD_ROOM_FAILURE
        for hh, temp in f["temps"].items():
            idx = allp.index[(allp.DeviceID == f["device"]) & (allp.EventTimestampUTC.str[:13] == f"{f['day']}T{hh}")]
            allp.loc[idx, "TemperatureC"] = str(temp)
        rows = (allp.DeviceID == f["device"]) & (allp.EventTimestampUTC.str[:10] == f["day"])
        allp.loc[rows] = set_flags(allp.loc[rows].copy())
        story = dict(type="cold room failure", device=f["device"], day=f["day"], readings_out_of_range=len(f["temps"]))
    elif n >= 2:
        reefer = d_new[d_new.TransportMode == "Refrigerated road"].ShipmentID
        cand = allp[is_ship & allp.ShipmentID.isin(set(reefer))].groupby("ShipmentID").size()
        cand = cand[cand >= REEFER_FAILURE_HOURS * 2 + 4]
        if len(cand):
            sid = sorted(cand.index)[len(cand) // 2]
            idx = allp.index[allp.ShipmentID == sid]
            hit = idx[len(idx) // 2 - REEFER_FAILURE_HOURS: len(idx) // 2 + REEFER_FAILURE_HOURS]   # ~5 hours (30-min readings)
            hi_lim = float(allp.loc[hit[0], "StorageMaxTempC"])
            allp.loc[hit, "TemperatureC"] = np.round(hi_lim + rng.uniform(1.0, 4.0, len(hit)), 2).astype(str)
            allp.loc[idx] = set_flags(allp.loc[idx].copy())
            d_new.loc[d_new.ShipmentID == sid, "TemperatureExcursionFlag"] = "Y"
            story = dict(type="refrigerated truck breakdown", shipment_id=sid, readings_out_of_range=len(hit),
                         limit_c=hi_lim, from_time=allp.loc[hit[0], "EventTimestampUTC"],
                         to_time=allp.loc[hit[-1], "EventTimestampUTC"])
    return allp, stats, story


def inject_bad_rows(iot, d, w, rng):
    """A few broken rows on purpose, to prove the stream check and the validation rules work."""
    pick = iot.sample(n=8, random_state=int(rng.integers(1e9))).copy()
    kinds = ["missing_device"] * 2 + ["bad_time"] + ["impossible_temperature"] * 2 + ["impossible_humidity"] + \
            ["duplicate_reading"] * 2
    fresh = 9_900_000_000 + int(rng.integers(1e6))
    for k, ((idx, _), kind) in enumerate(zip(pick.iterrows(), kinds)):
        if kind != "duplicate_reading":
            pick.at[idx, "SensorReadingID"] = f"IOTR-{fresh + k:010d}"
        if kind == "missing_device":
            pick.at[idx, "DeviceID"] = ""
        elif kind == "bad_time":
            pick.at[idx, "EventTimestampUTC"] = pick.at[idx, "EventTimestampUTC"][:8] + "30T10:00:00Z" \
                if pick.at[idx, "EventTimestampUTC"][5:7] == "02" else pick.at[idx, "EventTimestampUTC"][:5] + "13-01T10:00:00Z"
        elif kind == "impossible_temperature":
            pick.at[idx, "TemperatureC"] = "999.9"
        elif kind == "impossible_humidity":
            pick.at[idx, "RelativeHumidityPct"] = "140.0"
    iot = pd.concat([iot, pick], ignore_index=True)
    dup = d.sample(n=1, random_state=int(rng.integers(1e9))).copy()             # same shipment line twice
    early = d.sample(n=1, random_state=int(rng.integers(1e9))).copy()           # delivered before it left
    early["ShipmentID"] = early.ShipmentID + "-X"
    early["ActualDeliveryDate"] = (pd.to_datetime(early.DispatchDate) - pd.Timedelta(days=2)).dt.strftime("%Y-%m-%d")
    d = pd.concat([d, dup, early], ignore_index=True)
    bad_w = w.sample(n=2, random_state=int(rng.integers(1e9))).copy()
    bad_w.iloc[0, bad_w.columns.get_loc("WarehouseID")] = ""
    bad_w.iloc[1, bad_w.columns.get_loc("SnapshotDate")] = "2026-02-30"
    bad_w["InventorySnapshotID"] = [f"INV-8{i:08d}" for i in rng.choice(10**8, 2, replace=False)]
    w = pd.concat([w, bad_w], ignore_index=True)
    return iot, d, w, {"iot": {k: kinds.count(k) for k in sorted(set(kinds))},
                       "deliveries": {"duplicate_shipment_line": 1, "delivered_before_dispatch": 1},
                       "warehouse": {"missing_warehouse_id": 1, "invalid_snapshot_date": 1}}


def write(df, path):
    tmp = path.with_suffix(".part")                 # write under a temporary name, then rename
    df.to_csv(tmp, index=False)
    os.replace(tmp, path)


def generate(refresh=1, seed=None):
    """Create TCC refresh files in data/tcc/landing. Returns the statistics dictionary."""
    refresh = int(refresh)
    seed = seed if seed is not None else 2000 + refresh            # same seed as the IER generator
    rng = np.random.default_rng(seed)
    config.LANDING.mkdir(parents=True, exist_ok=True)
    config.GENERATED.mkdir(parents=True, exist_ok=True)
    out = make_refresh(refresh, rng)                                 # identical deliveries / snapshots to IER
    w, d = out["w"], out["d"]
    iot, month_stats, story = make_iot(out["months"], d, np.random.default_rng(seed + 500), refresh)
    clean = dict(deliveries=len(d), warehouse_snapshots=len(w), sensor_readings=len(iot))
    iot, d, w, bad = inject_bad_rows(iot, d, w, np.random.default_rng(seed + 900))
    written = {}
    p = config.LANDING / f"03_manufacturer_delivery_data_refresh{refresh}.csv"
    write(d, p); written[p.name] = len(d)
    p = config.LANDING / f"04_warehouse_data_refresh{refresh}.csv"
    write(w, p); written[p.name] = len(w)
    for month in sorted(iot.month.unique()):
        part = iot[iot.month == month].drop(columns=["month", "years"])
        p = config.LANDING / f"07_iot_streaming_data_refresh{refresh}_{month}.csv"
        write(part, p); written[p.name] = len(part)
    stats = dict(
        refresh=refresh, months=[str(x) for x in out["months"]],
        created_at=dt.datetime.now().isoformat(timespec="seconds"),
        method="copy of the same calendar month of 2025, times moved forward by whole years; deliveries and "
               "warehouse snapshots identical to the IER generator (same code and seed)",
        parameters=dict(seed=seed, temperature_noise_c=0.15, micro_batch=config.STREAM_MICRO_BATCH),
        per_month=month_stats, rows_written=written, clean_rows=clean, injected_bad_rows=bad, demo_story=story,
        scd_change=out["scd"],
        readings_out_of_range=int((iot.ThresholdBreachFlag == "Y").sum()),
    )
    with open(config.GENERATED / f"refresh{refresh}_stats.json", "w") as fh:
        json.dump(stats, fh, indent=2, default=str)
    print(f"[generator] TCC refresh {refresh}: {written} for {stats['months'][0]} .. {stats['months'][-1]} "
          f"written to {config.LANDING}")
    return stats


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Generate refresh data for the TCC pipeline")
    ap.add_argument("--refresh", type=int, default=1, help="refresh number (1 = Jan-Mar 2026, 2 = Apr-Jun 2026 ...)")
    ap.add_argument("--seed", type=int, default=None, help="random seed (default 2000 + refresh)")
    a = ap.parse_args()
    generate(a.refresh, a.seed)
