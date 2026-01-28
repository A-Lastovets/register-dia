#!/usr/bin/env python3
"""Міграція unified_reestr_no_number.csv -> PostgreSQL vehicle_no_number.

Мапує лише ті поля CSV, які є в vehicle_no_number:
  N_REG_NEW -> plate, n_reg_new_to_latin -> plate_latin,
  BRAND -> make, MODEL -> model, MAKE_YEAR -> year, D_REG -> d_reg,
  COLOR -> color, KIND -> kind, BODY -> body, FUEL -> fuel,
  CAPACITY -> capacity, OWN_WEIGHT -> own_weight, TOTAL_WEIGHT -> total_weight,
  VIN -> vin.
Решта (PERSON, REG_ADDR_KOATUU, OPER_*, DEP_*, PURPOSE) — пропускаються.
id — автоінкремент (SERIAL); tags — NULL.

Запуск: python scripts/migrate_no_number_to_postgres.py [--truncate] [--resume] [--retry N]
  --truncate  очистити vehicle_no_number перед вставкою (RESTART IDENTITY).
  --resume    продовжити з checkpoint (пропустити вже оброблені рядки, без truncate).
  --retry N   при помилці записати checkpoint і автоматично перезапустити до N разів з --resume.

При помилці: логи в migrate_no_number.log, точка падіння в migrate_no_number_checkpoint.json.
При успіху checkpoint видаляється.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import sys
import traceback
from datetime import date, datetime, timezone
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

CSV_PATH = ROOT / "unified_reestr_no_number.csv"
LOG_PATH = ROOT / "migrate_no_number.log"
CHECKPOINT_PATH = ROOT / "migrate_no_number_checkpoint.json"
DELIM = ";"
ENCODING = "utf-8-sig"
BATCH = 5_000

# Максимальні довжини VARCHAR у vehicle_no_number
LENS = {
    "plate": 20, "make": 50, "model": 50, "vin": 50, "year": 50,
    "color": 30, "kind": 50, "body": 50, "fuel": 50, "capacity": 50,
    "own_weight": 50, "total_weight": 50, "plate_latin": 20,
}


def _setup_logging() -> logging.Logger:
    log = logging.getLogger("migrate_no_number")
    log.setLevel(logging.DEBUG)
    log.handlers.clear()
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    fh = logging.FileHandler(LOG_PATH, encoding="utf-8")
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(fmt)
    log.addHandler(fh)
    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(fmt)
    log.addHandler(ch)
    return log


def _strip(s: str | None) -> str:
    if s is None:
        return ""
    t = str(s).strip()
    return "" if t.upper() == "NULL" else t


def _trunc(key: str, val: str) -> str:
    m = LENS.get(key)
    if m and len(val) > m:
        return val[:m]
    return val


def parse_d_reg(s: str) -> date | None:
    """D_REG: DD.MM.YY, DD.MM.YYYY або YYYY-MM-DD."""
    s = _strip(s)
    if not s:
        return None
    if "-" in s and "." not in s:
        parts = s.split("-")
        if len(parts) == 3:
            try:
                y, m, d = int(parts[0]), int(parts[1]), int(parts[2])
                return date(y, m, d)
            except ValueError:
                pass
        return None
    parts = s.split(".")
    if len(parts) != 3:
        return None
    try:
        d, m, y = int(parts[0]), int(parts[1]), int(parts[2])
        if y < 100:
            y += 2000
        return date(y, m, d)
    except ValueError:
        return None


def _count_csv_rows() -> int:
    """Кількість рядків даних у CSV (без заголовка)."""
    with open(CSV_PATH, "r", encoding=ENCODING, newline="") as f:
        r = csv.reader(f, delimiter=DELIM)
        next(r, None)
        return sum(1 for _ in r)


def _read_checkpoint() -> int | None:
    """Повертає last_completed_rows з checkpoint або None."""
    if not CHECKPOINT_PATH.exists():
        return None
    try:
        with open(CHECKPOINT_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        return int(data.get("last_completed_rows", 0)) or None
    except Exception:
        return None


def _write_checkpoint(last_completed_rows: int, error: str, log: logging.Logger) -> None:
    data = {
        "last_completed_rows": last_completed_rows,
        "error": error,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
    with open(CHECKPOINT_PATH, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    log.error("Checkpoint written: %s", CHECKPOINT_PATH)


def _run_migration(
    log: logging.Logger,
    truncate: bool,
    skip: int,
    progress: dict[str, int],
) -> int:
    """Повертає скопійовано за цей запуск. Оновлює progress['total_processed'] після кожного commit."""
    progress["total_processed"] = skip
    db = os.getenv("POSTGRES_DB2", "cars")
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        dbname=db,
    )
    sql = """
    INSERT INTO public.vehicle_no_number (
        plate, make, model, vin, "year", d_reg, color, kind, body,
        fuel, capacity, own_weight, total_weight, plate_latin, tags
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    try:
        with conn.cursor() as cur:
            if truncate:
                cur.execute("TRUNCATE TABLE public.vehicle_no_number RESTART IDENTITY")
                conn.commit()
                log.info("TRUNCATE vehicle_no_number RESTART IDENTITY done.")
            elif skip:
                log.info("Resume: пропуск перших %d рядків", skip)

            with open(CSV_PATH, "r", encoding=ENCODING, newline="") as f:
                r = csv.DictReader(f, delimiter=DELIM)
                header = r.fieldnames or []
                if "VIN" not in header:
                    raise RuntimeError("CSV must contain VIN (and expected canonical columns).")

                batch: list[tuple] = []
                copied = 0
                seen = 0
                for row in r:
                    if seen < skip:
                        seen += 1
                        continue
                    seen += 1
                    plate = _trunc("plate", _strip(row.get("N_REG_NEW", "")))
                    make = _trunc("make", _strip(row.get("BRAND", "")))
                    model = _trunc("model", _strip(row.get("MODEL", "")))
                    vin = _trunc("vin", _strip(row.get("VIN", "")))
                    year = _trunc("year", _strip(row.get("MAKE_YEAR", "")))
                    d_reg = parse_d_reg(row.get("D_REG", ""))
                    color = _trunc("color", _strip(row.get("COLOR", "")))
                    kind = _trunc("kind", _strip(row.get("KIND", "")))
                    body = _trunc("body", _strip(row.get("BODY", "")))
                    fuel = _trunc("fuel", _strip(row.get("FUEL", "")))
                    capacity = _trunc("capacity", _strip(row.get("CAPACITY", "")))
                    own_weight = _trunc("own_weight", _strip(row.get("OWN_WEIGHT", "")))
                    total_weight = _trunc("total_weight", _strip(row.get("TOTAL_WEIGHT", "")))
                    plate_latin = _trunc("plate_latin", _strip(row.get("n_reg_new_to_latin", "")))

                    batch.append((
                        plate or None, make or None, model or None, vin or None,
                        year or None, d_reg, color or None, kind or None, body or None,
                        fuel or None, capacity or None, own_weight or None, total_weight or None,
                        plate_latin or None, None,
                    ))
                    if len(batch) >= BATCH:
                        cur.executemany(sql, batch)
                        conn.commit()
                        copied += len(batch)
                        progress["total_processed"] = skip + copied
                        log.info("  ... %d rows inserted (total processed %d)", copied, progress["total_processed"])
                        batch = []

                if batch:
                    cur.executemany(sql, batch)
                    conn.commit()
                    copied += len(batch)
                    progress["total_processed"] = skip + copied

        with conn.cursor() as cur2:
            cur2.execute("SELECT COUNT(*) FROM public.vehicle_no_number")
            total_in_pg = cur2.fetchone()[0]

        source_count = _count_csv_rows()
        log.info("Migration finished successfully.")
        log.info("---")
        log.info("Source (CSV):       %d записів", source_count)
        log.info("Пропущено (resume): %d", skip)
        log.info("Скопійовано:        %d записів", copied)
        log.info("Всього в Postgres:  %d", total_in_pg)
        print(flush=True)
        print("  Джерело (CSV):        ", source_count, "записів")
        print("  Пропущено (resume):   ", skip)
        print("  Скопійовано:          ", copied, "записів")
        print("  Всього в Postgres:    ", total_in_pg, "записів")
        print(flush=True)
        return copied
    finally:
        conn.close()


def main() -> None:
    ap = argparse.ArgumentParser(
        description="Migrate unified_reestr_no_number.csv -> vehicle_no_number"
    )
    ap.add_argument("--truncate", action="store_true", help="TRUNCATE vehicle_no_number before insert")
    ap.add_argument("--resume", action="store_true", help="Resume from checkpoint (skip processed rows)")
    ap.add_argument("--retry", type=int, default=0, metavar="N", help="On error, retry up to N times (resume)")
    args = ap.parse_args()

    log = _setup_logging()

    if not CSV_PATH.exists():
        log.error("Missing: %s", CSV_PATH)
        sys.exit(1)

    log.info("Source CSV: %s", CSV_PATH)
    source_count = _count_csv_rows()
    log.info("Rows in source (CSV): %d", source_count)

    truncate = args.truncate
    skip = 0
    if args.resume or args.retry:
        prev = _read_checkpoint()
        if prev is not None:
            skip = prev
            truncate = False
            log.info("Resume from checkpoint: skip %d rows", skip)
        elif args.resume:
            log.warning("No checkpoint found, starting from 0")

    progress: dict[str, int] = {"total_processed": skip}
    for attempt in range(args.retry + 1):
        try:
            _run_migration(log, truncate=truncate, skip=skip, progress=progress)
            if CHECKPOINT_PATH.exists():
                CHECKPOINT_PATH.unlink()
                log.info("Checkpoint removed (success).")
            return
        except Exception as e:
            log.error("Migration failed: %s", e)
            log.debug(traceback.format_exc())
            total = progress.get("total_processed", skip)
            _write_checkpoint(total, traceback.format_exc(), log)
            print(f"\n  Точка падіння збережена: {CHECKPOINT_PATH}", flush=True)
            if attempt < args.retry:
                skip = total
                truncate = False
                progress["total_processed"] = skip
                log.info("Retry %d/%d: resume from %d rows", attempt + 2, args.retry + 1, skip)
            else:
                sys.exit(1)
