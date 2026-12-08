"""IER data oversampling generator – creates NEW months of warehouse, delivery and manufacturing data.

Refresh n creates 3 new months after the last real month (Dec 2025):
    refresh 1 -> Jan-Mar 2026, refresh 2 -> Apr-Jun 2026, refresh 3 -> Jul-Sep 2026 ...

How it works (explain this in the generator part of your report):
1. Same calendar month of 2025: every new month copies the real rows of the same month of 2025
   (warehouse snapshots, shipments dispatched, batches produced), so seasonality is kept.
2. Dates move forward by whole years (2025 -> 2026). Days-to-expiry stays the same, because the
   expiry date moves by the same amount.
3. Volume trend: all pack quantities of a lot (or shipment / batch) are multiplied by one random
   factor around 1 + VOLUME_GROWTH, so each lot's daily story (receive, pick, ship) stays consistent.
   Available = closing - reserved - quarantine is re-computed so the stock balance still adds up.
4. New IDs: copied lots, shipments, batches and orders get the suffix '-G1' (copy 1 year later) or
   '-G2' (2 years later). The same lot keeps the same new ID in every refresh, so a lot that spans
   two refreshes continues. Snapshot IDs continue after the highest real ID (one block per refresh).
5. SCD demo: from refresh 2 the Southern Distribution Center (WH003) is extended from 900,000 to
   1,000,000 packs. Warehouse capacity is SCD Type 2, so the mart keeps both versions.
6. Data-quality test: a few broken rows are added on purpose (negative stock, missing warehouse,
   bad date, duplicate IDs, expiry before production) so you can show validation catching them.

Output (in data/ier/landing, picked up automatically by the ier_pipeline DAG):
    02_manufacturing_data_refresh{n}.csv           -> batch ingestion
    03_manufacturer_delivery_data_refresh{n}.csv   -> batch ingestion
    04_warehouse_data_refresh{n}_stream.csv        -> streaming ingestion (daily snapshots)
and statistics for your report in data/ier/generated/refresh{n}_stats.json

Run:  python -m ier.generate_data --refresh 1     (or trigger the Airflow DAG ier_generate_data)
"""
import argparse
import calendar
import json
import os
import datetime as dt

import numpy as np
import pandas as pd

from sdi.generate_data import refresh_months
from . import config

VOLUME_GROWTH = 0.04        # +4% more packs than the same month last year (same as Phase 1)
SOURCE_YEAR = 2025
SCD_WAREHOUSE, SCD_NEW_CAPACITY = "WH003", 1_000_000
FILES = {"mfg": "02_manufacturing_data.csv", "dlv": "03_manufacturer_delivery_data.csv", "wh": "04_warehouse_data.csv"}

WH_DATES = ["SnapshotDate", "BatchExpiryDate"]
WH_QTY = ["OpeningQuantityPacks", "ReceivedQuantityPacks", "PutawayQuantityPacks", "QuarantineQuantityPacks",
          "AvailableQuantityPacks", "ReservedQuantityPacks", "PickedQuantityPacks", "ShippedQuantityPacks",
          "TransferInQuantityPacks", "TransferOutQuantityPacks", "DamagedQuantityPacks", "ExpiredQuantityPacks",
          "ClosingQuantityPacks"]
MFG_DATES = ["OrderDate", "PlannedStartDate", "PlannedCompletionDate", "ActualStartDate", "ActualCompletionDate",
             "QualitySampleDate", "BatchReleaseDate", "ExpiryDate", "RecordCreatedTimestampUTC"]
MFG_QTY = ["ActualQuantityPacks", "RejectedQuantityPacks", "ReleasedQuantityPacks"]
DLV_DATES = ["DispatchDate", "PromisedDeliveryDate", "ActualDeliveryDate"]
DLV_QTY = ["ShippedQuantityPacks", "ReceivedQuantityPacks", "DamagedQuantityPacks", "ShortQuantityPacks"]


def shift_years(text, years):
    """'2025-02-14' (or '2025-02-14T06:00:00Z') -> same day `years` later (29 Feb -> 28 Feb)."""
    if not text:
        return text
    y, m, d = int(text[:4]) + years, int(text[5:7]), int(text[8:10])
    d = min(d, calendar.monthrange(y, m)[1])
    return f"{y:04d}-{m:02d}-{d:02d}" + text[10:]


def new_id(old, years):
    return f"{old}-G{years}" if old else old


def scale(df, cols, factor):
    for c in cols:
        df[c] = np.round(df[c].astype(float) * factor).astype(int)


def make_refresh(n, rng):
    months = refresh_months(n)
    src = {k: pd.read_csv(config.SOURCE / f, dtype=str, keep_default_na=False) for k, f in FILES.items()}
    wh_parts, dlv_parts, month_stats = [], [], []
    for month in months:
        years = month.year - SOURCE_YEAR
        key = f"{SOURCE_YEAR}-{month.month:02d}"
        # ---- warehouse snapshots of the same month of 2025
        w = src["wh"][src["wh"].SnapshotDate.str[:7] == key].copy()
        w["years"] = years
        wh_parts.append(w)
        # ---- shipments dispatched in the same month of 2025
        d = src["dlv"][src["dlv"].DispatchDate.str[:7] == key].copy()
        d["years"] = years
        dlv_parts.append(d)
        month_stats.append(dict(month=str(month), source_month=key, snapshot_rows=len(w), shipment_lines=len(d)))
    w, d = pd.concat(wh_parts, ignore_index=True), pd.concat(dlv_parts, ignore_index=True)

    # ---- warehouse: one growth factor per lot keeps each lot's daily movements consistent
    lot_factor = {lot: rng.normal(1 + VOLUME_GROWTH, 0.05) for lot in sorted(w.WarehouseLotID.unique())}
    real_closing = int(w.ClosingQuantityPacks.astype(int).sum())
    f = w.WarehouseLotID.map(lot_factor).values
    scale(w, WH_QTY, f)
    w["AvailableQuantityPacks"] = np.maximum(0, w.ClosingQuantityPacks - w.ReservedQuantityPacks - w.QuarantineQuantityPacks)
    for c in WH_DATES:
        w[c] = [shift_years(t, y) for t, y in zip(w[c], w.years)]
    for c in ["WarehouseLotID", "InboundShipmentID", "ProductionBatchID"]:
        w[c] = [new_id(t, y) for t, y in zip(w[c], w.years)]
    max_inv = src["wh"].InventorySnapshotID.str[4:].astype(int).max()
    start = max_inv + n * 1_000_000
    w["InventorySnapshotID"] = [f"INV-{i:09d}" for i in range(start, start + len(w))]
    scd = None
    if n >= 2:                                   # SCD Type 2 demo: the warehouse is extended
        w.loc[w.WarehouseID == SCD_WAREHOUSE, "WarehouseTotalCapacityPacks"] = SCD_NEW_CAPACITY
        scd = dict(warehouse_id=SCD_WAREHOUSE, old_capacity=900_000, new_capacity=SCD_NEW_CAPACITY,
                   from_date=str(months[0]))
    w["SourceSystem"] = "IER_GENERATOR"

    # ---- deliveries
    scale(d, DLV_QTY, rng.normal(1 + VOLUME_GROWTH, 0.05, size=len(d)))
    d["ShortQuantityPacks"] = np.maximum(0, d.ShippedQuantityPacks - d.ReceivedQuantityPacks - d.DamagedQuantityPacks)
    for c in DLV_DATES:
        d[c] = [shift_years(t, y) for t, y in zip(d[c], d.years)]
    for c in ["ShipmentID", "ManufacturingOrderID", "ProductionBatchID"]:
        d[c] = [new_id(t, y) for t, y in zip(d[c], d.years)]
    d["FreightCostUSD"] = np.round(d.ShippedQuantityPacks * d.FreightCostPerPackUSD.astype(float), 2)
    d["SourceSystem"] = "IER_GENERATOR"

    # ---- manufacturing: every batch the new snapshots / shipments use + batches finished in these months
    used = {(b.rsplit("-G", 1)[0], int(b.rsplit("-G", 1)[1])) for b in pd.concat([w.ProductionBatchID, d.ProductionBatchID])}
    finished = src["mfg"][src["mfg"].ActualCompletionDate.str[:7].isin([f"{SOURCE_YEAR}-{m.month:02d}" for m in months])]
    used |= {(b, months[0].year - SOURCE_YEAR) for b in finished.ProductionBatchID}
    rows = []
    for old, years in sorted(used):
        r = src["mfg"][src["mfg"].ProductionBatchID == old]
        if len(r):
            r = r.copy()
            r["years"] = years
            rows.append(r)
    m = pd.concat(rows, ignore_index=True)
    scale(m, MFG_QTY, rng.normal(1 + VOLUME_GROWTH, 0.02, size=len(m)))
    m["RejectedQuantityPacks"] = np.maximum(0, m.ActualQuantityPacks - m.ReleasedQuantityPacks)
    for c in MFG_DATES:
        m[c] = [shift_years(t, y) for t, y in zip(m[c], m.years)]
    for c in ["ManufacturingOrderID", "ProductionBatchID"]:
        m[c] = [new_id(t, y) for t, y in zip(m[c], m.years)]
    m["SourceSystem"] = "IER_GENERATOR"

    return dict(w=w.drop(columns="years"), d=d.drop(columns="years"), m=m.drop(columns="years"),
                months=months, month_stats=month_stats, scd=scd, real_closing=real_closing)


def inject_bad_rows(out, rng):
    """A few broken rows on purpose, to prove the data-quality checks work."""
    w, d, m = out["w"], out["d"], out["m"]
    bad_w = w.sample(n=8, random_state=int(rng.integers(1e9))).copy()
    kinds = ["negative_closing"] * 3 + ["missing_warehouse"] * 2 + ["bad_date"] * 1 + ["duplicate_id"] * 2
    for (idx, _), kind in zip(bad_w.iterrows(), kinds):
        if kind == "negative_closing":
            bad_w.at[idx, "ClosingQuantityPacks"] = -50
        elif kind == "missing_warehouse":
            bad_w.at[idx, "WarehouseID"] = ""
        elif kind == "bad_date":
            bad_w.at[idx, "SnapshotDate"] = "2026-02-30"
    fresh = [k != "duplicate_id" for k in kinds]       # only the 'duplicate_id' rows keep a used ID
    bad_w.loc[fresh, "InventorySnapshotID"] = [f"INV-9{i:08d}" for i in rng.choice(10**8, sum(fresh), replace=False)]
    out["w"] = pd.concat([w, bad_w], ignore_index=True).sort_values(["SnapshotDate", "InventorySnapshotID"],
                                                                  ignore_index=True)
    bad_d = d.sample(n=2, random_state=int(rng.integers(1e9))).copy()
    bad_d.iloc[0, bad_d.columns.get_loc("ReceivedQuantityPacks")] = -10    # negative received
    out["d"] = pd.concat([d, bad_d], ignore_index=True)                    # 2nd row = duplicate shipment line
    bad_m = m.sample(n=2, random_state=int(rng.integers(1e9))).copy()
    bad_m.iloc[0, bad_m.columns.get_loc("ExpiryDate")] = bad_m.iloc[0]["OrderDate"]   # expiry before production
    bad_m.iloc[1, bad_m.columns.get_loc("ProductionBatchID")] = ""                     # missing batch ID
    out["m"] = pd.concat([m, bad_m], ignore_index=True)
    return {"warehouse": {k: kinds.count(k) for k in set(kinds)},
            "deliveries": {"negative_received": 1, "duplicate_shipment_line": 1},
            "manufacturing": {"expiry_before_production": 1, "missing_batch_id": 1}}


def generate(refresh=1, seed=None):
    """Create IER refresh files in data/ier/landing. Returns the statistics dictionary."""
    refresh = int(refresh)
    rng = np.random.default_rng(seed if seed is not None else 2000 + refresh)
    config.LANDING.mkdir(parents=True, exist_ok=True)
    config.GENERATED.mkdir(parents=True, exist_ok=True)
    out = make_refresh(refresh, rng)
    clean = {k: len(out[k]) for k in ("w", "d", "m")}
    gen_closing = int(out["w"].ClosingQuantityPacks.sum())
    bad = inject_bad_rows(out, rng)
    paths = {"m": config.LANDING / f"02_manufacturing_data_refresh{refresh}.csv",
             "d": config.LANDING / f"03_manufacturer_delivery_data_refresh{refresh}.csv",
             "w": config.LANDING / f"04_warehouse_data_refresh{refresh}{config.STREAM_MARKER}.csv"}
    for k in ("m", "d", "w"):          # write under a temporary name, then rename: never a half-written file
        tmp = paths[k].with_suffix(".part")
        out[k].to_csv(tmp, index=False)
        os.replace(tmp, paths[k])
    stats = dict(
        refresh=refresh, months=[str(x) for x in out["months"]],
        created_at=dt.datetime.now().isoformat(timespec="seconds"),
        method="copy of the same calendar month of 2025, dates moved forward by whole years, "
               "quantities x random growth factor per lot / shipment / batch",
        parameters=dict(volume_growth=VOLUME_GROWTH, seed=seed if seed is not None else 2000 + refresh),
        per_month=out["month_stats"],
        rows_written={paths[k].name: len(out[k]) for k in ("m", "d", "w")},
        clean_rows=dict(manufacturing=clean["m"], deliveries=clean["d"], warehouse_snapshots=clean["w"]),
        injected_bad_rows=bad,
        closing_packs=dict(real_2025_same_months=out["real_closing"], generated=gen_closing,
                           change_pct=round(100 * (gen_closing / out["real_closing"] - 1), 1)),
        scd_change=out["scd"],
    )
    with open(config.GENERATED / f"refresh{refresh}_stats.json", "w") as fh:
        json.dump(stats, fh, indent=2)
    print(f"[generator] IER refresh {refresh}: {stats['rows_written']} for {stats['months'][0]} .. "
          f"{stats['months'][-1]} written to {config.LANDING}")
    return stats


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Generate refresh data for the IER pipeline")
    ap.add_argument("--refresh", type=int, default=1, help="refresh number (1 = Jan-Mar 2026, 2 = Apr-Jun 2026 ...)")
    ap.add_argument("--seed", type=int, default=None, help="random seed (default 2000 + refresh)")
    a = ap.parse_args()
    generate(a.refresh, a.seed)
