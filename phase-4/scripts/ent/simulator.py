"""Phase 4 – multi-threaded real-time simulator (can run 24/7).

How it works
1. PREPARE: the three Phase 1–3 generators create the next 3-month refresh into an OUTBOX
   (data/sim/outbox/refresh_N/{sdi,ier,tcc}) instead of the landing folders – same code and seeds,
   so the numbers are the ones tested in Phases 1–3.
2. STREAM: five producer threads – one per source system – replay the refresh on a SIMULATED CLOCK.
   Every tick (default 45 s of real time) the clock moves forward 7 days and each thread writes the rows
   of its source whose business date falls in those 7 days into the landing folders:
      manufacturing  -> 01 master data         (SDI + IER + TCC) at the start of the refresh (SCD 2 change)
                        02 batches            (IER)            by batch release date
      shipments      -> 03 shipment lines      (IER + TCC)      by dispatch date (advance shipping notice)
      warehouse      -> 04 lot snapshots       (IER + TCC)      by snapshot date
      sales          -> 05 pharmacy sales      (SDI, streamed)  by sale time
                        06 hospital demand     (SDI)            at the end of each month
      iot            -> 07 sensor readings     (TCC, streamed)  by event time
   A threading.Barrier keeps the five threads on the same simulated day. Files are written as *.part and
   renamed to *.csv only when ALL threads have finished the tick, so a pipeline never sees half a week.
3. The master DAG (enterprise_master) picks the files up, runs the three mart pipelines and rebuilds the
   enterprise layer. Every file is logged in monitoring.ent_simulator_log (Grafana).

Run:   python -m ent.simulator                    -> next refresh, once
       python -m ent.simulator --continuous       -> refresh after refresh, 24/7 (stop: create data/sim/STOP)
       python -m ent.simulator --refresh 2 --days-per-tick 7 --tick-seconds 30
"""
import argparse
import datetime as dt
import math
import os
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

import pandas as pd

from sdi import config as sdi_cfg, generate_data as sdi_gen
from ier import config as ier_cfg, generate_data as ier_gen
from tcc import config as tcc_cfg, generate_data as tcc_gen
from . import config, generate_master
from .db import pg, pg_query

# thread name -> list of (outbox folder, file prefix, date column, target mart, landing name, when available)
SOURCES = {
    "manufacturing": [("master", "01_master_data", None, m, "01_master_data", "first") for m in ("sdi", "ier", "tcc")]
                     + [("ier", "02_manufacturing_data", "BatchReleaseDate", "ier", "02_manufacturing_data", "day")],
    "shipments":     [("ier", "03_manufacturer_delivery_data", "DispatchDate", "ier", "03_manufacturer_delivery_data", "day"),
                      ("tcc", "03_manufacturer_delivery_data", "DispatchDate", "tcc", "03_manufacturer_delivery_data", "day")],
    "warehouse":     [("ier", "04_warehouse_data", "SnapshotDate", "ier", "04_warehouse_data", "day"),
                      ("tcc", "04_warehouse_data", "SnapshotDate", "tcc", "04_warehouse_data", "day")],
    "sales":         [("sdi", "05_pharmacy_sales_data", "SalesTimestampUTC", "sdi", "05_pharmacy_sales_data", "day"),
                      ("sdi", "06_hospital_demand_data", "DemandMonth", "sdi", "06_hospital_demand_data", "month_end")],
    "iot":           [("tcc", "07_iot_streaming_data", "EventTimestampUTC", "tcc", "07_iot_streaming_data", "day")],
}
STREAM_MARKER = {"sdi": sdi_cfg.STREAM_MARKER, "ier": ier_cfg.STREAM_MARKER}   # SDI 05 / IER 04 are micro-batched
STREAMED = {("sdi", "05_pharmacy_sales_data"), ("ier", "04_warehouse_data")}   # (TCC streams every 07 file itself)
GENERATORS = {"sdi": (sdi_cfg, sdi_gen), "ier": (ier_cfg, ier_gen), "tcc": (tcc_cfg, tcc_gen)}
STOP_FILE = config.SIM_DIR / "STOP"


def log(msg):
    print(f"[simulator {dt.datetime.now():%H:%M:%S}] {msg}", flush=True)


# ------------------------------------------------------------------ 1. prepare (generate into the outbox)
@contextmanager
def landing_redirected(cfg, folder):
    """The generators write to config.LANDING – point it at the outbox for a moment."""
    old = cfg.LANDING
    cfg.LANDING = folder
    try:
        yield
    finally:
        cfg.LANDING = old


def next_refresh():
    try:
        done = pg_query("SELECT COALESCE(MAX(refresh), 0) FROM monitoring.ent_simulator_runs WHERE status = 'finished'")
        return int(done[0][0]) + 1
    except Exception:
        return 1


def prepare(refresh):
    """Generate refresh N for all three marts into data/sim/outbox/refresh_N (skipped if it is already there)."""
    box = config.SIM_DIR / "outbox" / f"refresh_{refresh}"
    for mart, (cfg, gen) in GENERATORS.items():
        folder = box / mart
        if folder.exists() and any(folder.glob("*.csv")):
            continue
        folder.mkdir(parents=True, exist_ok=True)
        with landing_redirected(cfg, folder):
            gen.generate(refresh)
    if not (box / "master").exists() or not any((box / "master").glob("*.csv")):
        generate_master.generate(refresh, box / "master")          # 01: master-data change (SCD Type 2)
    return box


# ------------------------------------------------------------------ 2. stream (5 producer threads)
def available_date(values, mode):
    d = pd.to_datetime(values.astype(str).str[:10], errors="coerce")
    if mode == "month_end":                      # a month of hospital demand is known when the month is over
        d = d + pd.offsets.MonthEnd(0)
    return d


class Producer(threading.Thread):
    """One source system. Splits its rows into ticks and writes one file per tick and target."""

    def __init__(self, name, specs, box, sim, barrier):
        super().__init__(name=name, daemon=True)
        self.specs, self.box, self.sim, self.barrier = specs, box, sim, barrier
        self.error = None

    def load(self):
        parts = []
        for folder, prefix, col, mart, out_name, mode in self.specs:
            files = sorted((self.box / folder).glob(f"{prefix}*.csv"))        # e.g. one IoT file per month
            if not files:
                continue
            df = pd.concat([pd.read_csv(f, dtype=str, keep_default_na=False) for f in files], ignore_index=True)
            if mode == "first":                                              # master data: at the start
                tick = pd.Series(1, index=df.index)
            else:
                days = (available_date(df[col], mode) - pd.Timestamp(self.sim.start)).dt.days
                tick = (days // self.sim.days_per_tick + 1).fillna(1)        # unreadable date -> first tick
            df["_tick"] = tick.clip(1, self.sim.ticks).astype(int)          # before / after the window -> first / last
            parts.append((mart, out_name, df))
        return parts

    def run(self):
        try:
            parts = self.load()
        except Exception as e:                      # never leave the other threads waiting at the barrier
            self.error = e
            parts = []
        for t in range(1, self.sim.ticks + 1):
            self.barrier.wait()                     # -> tick t starts for every thread at the same time
            t0 = time.perf_counter()
            for mart, out_name, df in parts:
                rows = df[df._tick == t].drop(columns="_tick")
                if rows.empty:
                    continue
                marker = STREAM_MARKER.get(mart, "") if (mart, out_name) in STREAMED else ""
                name = f"{out_name}_sim{self.sim.refresh}_t{t:02d}{marker}.csv"
                part = config.LANDING[mart] / (name + ".part")
                rows.to_csv(part, index=False)
                self.sim.pending.append((part, config.LANDING[mart] / name))
                self.sim.record(t, self.name, out_name, mart, name, len(rows), (time.perf_counter() - t0) * 1000)
            self.barrier.wait()                     # -> every thread has finished tick t


class Simulation:
    def __init__(self, refresh, days_per_tick, tick_seconds):
        self.refresh, self.days_per_tick, self.tick_seconds = refresh, days_per_tick, tick_seconds
        months = sdi_gen.refresh_months(refresh)
        self.start = months[0]
        end = (pd.Timestamp(months[-1]) + pd.offsets.MonthEnd(0)).date()
        self.end = end
        self.ticks = math.ceil(((end - self.start).days + 1) / days_per_tick)
        self.run_id = f"sim{refresh}-{uuid.uuid4().hex[:6]}"
        self.pending, self.lock, self.logs = [], threading.Lock(), []
        self.months = ", ".join(str(m)[:7] for m in months)

    def window(self, t):
        a = self.start + dt.timedelta(days=(t - 1) * self.days_per_tick)
        return a, min(self.end, a + dt.timedelta(days=self.days_per_tick - 1))

    def record(self, tick, thread, source, mart, file_name, rows, ms):
        a, b = self.window(tick)
        with self.lock:
            self.logs.append((self.run_id, self.refresh, tick, thread, source, a, b, mart, file_name, rows, round(ms, 1)))

    def flush_logs(self, tick):
        with self.lock:
            logs, self.logs = self.logs, []
        with pg() as conn, conn.cursor() as cur:
            cur.executemany("""INSERT INTO monitoring.ent_simulator_log (sim_run_id, refresh, tick, thread_name, source,
                               sim_from, sim_to, target_mart, file_name, rows_written, duration_ms)
                               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""", logs)
            cur.execute("UPDATE monitoring.ent_simulator_runs SET ticks_done = %s WHERE sim_run_id = %s",
                        (tick, self.run_id))
        return sum(r[9] for r in logs)

    def publish_tick(self):
        """Rename every *.part of this tick to *.csv – in source order (02, 03, 04, 05, 06, 07)."""
        with self.lock:
            pending, self.pending = sorted(self.pending, key=lambda p: p[1].name), []
        for part, final in pending:
            os.replace(part, final)
        return len(pending)

    def run(self):
        for folder in config.LANDING.values():
            folder.mkdir(parents=True, exist_ok=True)
        box = prepare(self.refresh)
        with pg() as conn, conn.cursor() as cur:
            cur.execute("""INSERT INTO monitoring.ent_simulator_runs (sim_run_id, refresh, months, days_per_tick,
                           tick_seconds, threads, ticks_planned, status) VALUES (%s,%s,%s,%s,%s,%s,%s,'running')""",
                        (self.run_id, self.refresh, self.months, self.days_per_tick, self.tick_seconds,
                         len(SOURCES), self.ticks))
        barrier = threading.Barrier(len(SOURCES) + 1)        # 5 producers + this coordinator
        producers = [Producer(name, specs, box, self, barrier) for name, specs in SOURCES.items()]
        for p in producers:
            p.start()
        log(f"refresh {self.refresh} ({self.months}): {self.ticks} ticks of {self.days_per_tick} days, "
            f"one every {self.tick_seconds:.0f} s, {len(producers)} threads")
        status = "finished"
        try:
            for t in range(1, self.ticks + 1):
                started = time.perf_counter()
                barrier.wait()                              # start tick t
                barrier.wait()                              # all producers done
                files = self.publish_tick()
                rows = self.flush_logs(t)
                a, b = self.window(t)
                log(f"tick {t}/{self.ticks}: {a} .. {b} -> {files} files, {rows:,} rows")
                if STOP_FILE.exists():
                    status = "stopped"
                    barrier.abort()
                    break
                if t < self.ticks:
                    time.sleep(max(0.0, self.tick_seconds - (time.perf_counter() - started)))
        except threading.BrokenBarrierError:
            status = "stopped" if STOP_FILE.exists() else "failed"
        errors = [f"{p.name}: {p.error}" for p in producers if p.error]
        if errors:
            status = "failed"
            log("errors: " + "; ".join(errors))
        with pg() as conn, conn.cursor() as cur:
            cur.execute("UPDATE monitoring.ent_simulator_runs SET status = %s, finished_at = now() WHERE sim_run_id = %s",
                        (status, self.run_id))
        log(f"refresh {self.refresh} {status}")
        return status


def simulate(refresh=None, days_per_tick=None, tick_seconds=None, continuous=False, max_refreshes=None):
    """Entry point for the DAG, the API and the command line."""
    from .build_enterprise import setup_enterprise
    setup_enterprise()
    refresh = int(refresh or 0) or next_refresh()
    done = 0
    while True:
        status = Simulation(refresh, int(days_per_tick or config.SIM_DAYS_PER_TICK),
                            float(tick_seconds if tick_seconds is not None else config.SIM_TICK_SECONDS)).run()
        done += 1
        if not continuous or status != "finished" or STOP_FILE.exists() or (max_refreshes and done >= max_refreshes):
            return status
        refresh += 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Multi-threaded real-time simulator (Phase 4)")
    ap.add_argument("--refresh", type=int, default=0, help="refresh to stream (default: the next one)")
    ap.add_argument("--days-per-tick", type=int, default=config.SIM_DAYS_PER_TICK)
    ap.add_argument("--tick-seconds", type=float, default=config.SIM_TICK_SECONDS)
    ap.add_argument("--continuous", action="store_true", help="keep going, refresh after refresh (24/7)")
    a = ap.parse_args()
    if STOP_FILE.exists():
        STOP_FILE.unlink()
    simulate(a.refresh, a.days_per_tick, a.tick_seconds, a.continuous)
