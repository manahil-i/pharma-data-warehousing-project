"""Settings for Phase 4: the Enterprise Fact Constellation (ENT).

Phase 4 does NOT copy data again from the CSV files. It reads the three finished data marts
(SDI = Phase 1, IER = Phase 2, TCC = Phase 3), conforms their dimensions on natural keys and
writes one enterprise DuckDB file with all the facts side by side (a fact constellation).
"""
import os
from pathlib import Path

from sdi import config as sdi
from ier import config as ier
from tcc import config as tcc

# ---------------------------------------------------------------- files
HOME = sdi.HOME
MART_FILE = Path(os.getenv("ENT_MART_FILE", str(HOME / "mart" / "ent_mart.duckdb")))
SQL_DIR = HOME / "sql" / "ent"
SOURCE_MARTS = {"sdi": sdi.MART_FILE, "ier": ier.MART_FILE, "tcc": tcc.MART_FILE}
LANDING = {"sdi": sdi.LANDING, "ier": ier.LANDING, "tcc": tcc.LANDING}
MART_DAGS = {"sdi": "sdi_pipeline", "ier": "ier_pipeline", "tcc": "tcc_pipeline"}

# ---------------------------------------------------------------- PostgreSQL
PG = sdi.PG
BI_SCHEMA = "bi_ent"               # Power BI (Enterprise 360) reads this schema

# ---------------------------------------------------------------- business rules (same as Phase 2)
OUTFLOW_WINDOW_DAYS = 30           # daily outflow = average of the last 30 days
TRACK_DAYS = 90                    # a warehouse x medicine pair is "stocked" if it held stock in the last 90 days
OVERSTOCK_DAYS = 180               # more than 180 days of cover = overstock
NEAR_EXPIRY_DAYS = 90

# ---------------------------------------------------------------- service levels (SLA) and retries
SLA_MINUTES = int(os.getenv("ENT_SLA_MINUTES", "15"))          # new data must reach bi_ent within 15 minutes
TASK_SLA_MINUTES = int(os.getenv("ENT_TASK_SLA_MINUTES", "10"))  # each master-DAG task must finish within 10 min
RETRIES = 3
RETRY_DELAY_SEC = 30               # 30 s, 60 s, 120 s (exponential back-off), never more than 5 min

# ---------------------------------------------------------------- real-time simulator
SIM_DIR = HOME / "data" / "sim"    # generated refreshes wait here (outbox) before they are streamed
SIM_DAYS_PER_TICK = int(os.getenv("ENT_SIM_DAYS_PER_TICK", "7"))       # 1 tick = 7 business days
SIM_TICK_SECONDS = float(os.getenv("ENT_SIM_TICK_SECONDS", "45"))      # 1 tick every 45 s of real time
