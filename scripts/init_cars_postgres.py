#!/usr/bin/env python3
"""Створити таблиці vehicle та vehicle_no_number у PostgreSQL (БД cars).
vehicle — з номером, vehicle_no_number — записи без номера (аналог buffer_no_number).
Залежності: pip install -r requirements-postgres.txt"""

from __future__ import annotations

import os
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

VEHICLE_COLS = """
    id           SERIAL PRIMARY KEY,
    plate        VARCHAR(20),
    make         VARCHAR(50),
    model        VARCHAR(50),
    vin          VARCHAR(50),
    "year"       VARCHAR(50),
    d_reg        DATE,
    color        VARCHAR(30),
    kind         VARCHAR(50),
    body         VARCHAR(50),
    fuel         VARCHAR(50),
    capacity     VARCHAR(50),
    own_weight   VARCHAR(50),
    total_weight VARCHAR(50),
    plate_latin  VARCHAR(20),
    tags         TEXT
"""

DDL = [
    f"CREATE TABLE IF NOT EXISTS public.vehicle ({VEHICLE_COLS});",
    "CREATE INDEX IF NOT EXISTS idx_vehicle_plate ON public.vehicle(plate);",
    "CREATE INDEX IF NOT EXISTS idx_vehicle_vin ON public.vehicle(vin);",
    "CREATE INDEX IF NOT EXISTS idx_vehicle_d_reg ON public.vehicle(d_reg);",
    f"CREATE TABLE IF NOT EXISTS public.vehicle_no_number ({VEHICLE_COLS});",
    "CREATE INDEX IF NOT EXISTS idx_vehicle_no_number_vin ON public.vehicle_no_number(vin);",
    "CREATE INDEX IF NOT EXISTS idx_vehicle_no_number_d_reg ON public.vehicle_no_number(d_reg);",
]


def main() -> None:
    db = os.getenv("POSTGRES_DB2", "cars")
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        dbname=db,
    )
    try:
        with conn.cursor() as cur:
            for sql in DDL:
                cur.execute(sql)
        conn.commit()
        print("Таблиці vehicle та vehicle_no_number створені/перевірені в БД " + db, flush=True)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
