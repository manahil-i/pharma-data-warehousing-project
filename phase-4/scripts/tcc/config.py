"""Settings for Phase 3: the TCC (Traceability & Cold Chain) data mart.

TCC runs next to the Phase 1 (SDI) and Phase 2 (IER) pipelines in the same Docker containers, but it has
its OWN landing folder, staging tables, monitoring tables, DuckDB file and Power BI schema, so the
pipelines never block each other.
Shared with SDI / IER: the PostgreSQL connection, the calendar and the original source folder.
"""
import os
from pathlib import Path

from sdi import config as sdi

# ---------------------------------------------------------------- folders
HOME = sdi.HOME
DATA = HOME / "data" / "tcc"
LANDING = DATA / "landing"        # drop TCC CSV files here -> the tcc_pipeline picks them up
ARCHIVE = DATA / "archive"        # files move here after a successful load
FAILED = DATA / "failed"          # files move here if loading fails
GENERATED = DATA / "generated"    # generator statistics (for your report)
SOURCE = sdi.SOURCE               # data/source: the ORIGINAL CSV files (01, 03, 04, 07 needed here)
SQL_DIR = HOME / "sql" / "tcc"
MART_FILE = Path(os.getenv("TCC_MART_FILE", str(HOME / "mart" / "tcc_mart.duckdb")))
READING_PARQUET = HOME / "mart" / "tcc_readings"   # sensor-reading fact, partitioned by month (Parquet)

# ---------------------------------------------------------------- PostgreSQL (same database as SDI and IER)
PG = sdi.PG
BI_SCHEMA = "bi_tcc"              # Power BI reads this schema

# ---------------------------------------------------------------- which file goes to which staging table
FILE_TABLES = {
    "01_master_data": "tcc_master_data",
    "03_manufacturer_delivery_data": "tcc_delivery",
    "04_warehouse_data": "tcc_warehouse",
    "07_iot_streaming_data": "tcc_iot",
}
STREAM_PREFIX = "07_iot"           # IoT sensor files are ALWAYS streamed (micro-batches)
STREAM_FILES_PER_RUN = int(os.getenv("TCC_STREAM_FILES_PER_RUN", "1"))   # IoT files streamed per run (Phase 4: more)

# ---------------------------------------------------------------- streaming simulation
STREAM_MICRO_BATCH = int(os.getenv("TCC_STREAM_MICRO_BATCH", "1000"))   # sensor readings per micro-batch
STREAM_PAUSE_SEC = float(os.getenv("TCC_STREAM_PAUSE_SEC", "0.2"))       # pause between micro-batches

# ---------------------------------------------------------------- business rules (also in the Excel design)
# Allowed ranges ("dynamic range validation"): a warehouse room uses the range of its room type,
# a shipment uses the range of the medicine it carries (from the master data file).
ROOM_LIMITS = {"COLD": (2, 8, 75), "AMB": (15, 25, 65)}   # min C, max C, max humidity %
SHOCK_ALERT_G = 2.5               # a knock of 2.5 g or more is a handling alert
CRITICAL_EXCURSION_C = 2.0        # more than 2 C outside the range = critical
MAX_GAP_MINUTES = 180             # one reading "covers" the time until the next one (max 3 hours)
OTIF_TARGET_PCT = 95.0            # carriers below this OTIF are flagged
IN_RANGE_TARGET_PCT = 99.5        # readings inside the allowed range (target)
CALENDAR_START, CALENDAR_END = sdi.CALENDAR_START, sdi.CALENDAR_END
