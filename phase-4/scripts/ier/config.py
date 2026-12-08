"""Settings for Phase 2: the IER (Inventory, Expiry & Replenishment) data mart.

IER runs next to the Phase 1 SDI pipeline in the same Docker containers, but it has its OWN
landing folder, staging tables, monitoring tables, DuckDB file and Power BI schema. So the two
pipelines never block each other, and Phase 1 keeps working exactly as before.
Shared with SDI: the PostgreSQL connection, the calendar and the original source folder.
"""
import os
from pathlib import Path

from sdi import config as sdi

# ---------------------------------------------------------------- folders
HOME = sdi.HOME
DATA = HOME / "data" / "ier"
LANDING = DATA / "landing"        # drop IER CSV files here -> the ier_pipeline picks them up
ARCHIVE = DATA / "archive"        # files move here after a successful load
FAILED = DATA / "failed"          # files move here if loading fails
GENERATED = DATA / "generated"    # generator statistics (for your report)
SOURCE = sdi.SOURCE               # data/source: the ORIGINAL CSV files (01, 02, 03, 04 needed here)
SQL_DIR = HOME / "sql" / "ier"
MART_FILE = Path(os.getenv("IER_MART_FILE", str(HOME / "mart" / "ier_mart.duckdb")))
SNAPSHOT_PARQUET = HOME / "mart" / "ier_snapshots"   # snapshot fact, partitioned by month (Parquet)

# ---------------------------------------------------------------- PostgreSQL (same database as SDI)
PG = sdi.PG
BI_SCHEMA = "bi_ier"              # Power BI reads this schema

# ---------------------------------------------------------------- which file goes to which staging table
FILE_TABLES = {
    "01_master_data": "ier_master_data",
    "02_manufacturing_data": "ier_manufacturing",
    "03_manufacturer_delivery_data": "ier_delivery",
    "04_warehouse_data": "ier_warehouse",
}
STREAM_MARKER = "_stream"          # files with this in the name are ingested as a stream

# ---------------------------------------------------------------- streaming simulation
STREAM_MICRO_BATCH = int(os.getenv("IER_STREAM_MICRO_BATCH", "500"))
STREAM_PAUSE_SEC = float(os.getenv("IER_STREAM_PAUSE_SEC", "0.5"))

# ---------------------------------------------------------------- business rules (also in the Excel design)
NEAR_EXPIRY_DAYS = 90              # stock that expires within 90 days is "near expiry"
OVERSTOCK_DAYS = 180               # more than 180 days of cover = overstock
FEFO_TARGET_PCT = 96.0             # FEFO compliance below this is an alert
ONTIME_TARGET_PCT = 90.0           # inbound on-time delivery below this is an alert
CALENDAR_START, CALENDAR_END = sdi.CALENDAR_START, sdi.CALENDAR_END
