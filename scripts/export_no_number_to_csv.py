#!/usr/bin/env python3
"""Експорт таблиці buffer_no_number (без номера, з VIN) у CSV."""

from __future__ import annotations

import csv
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BUFFER_DB = ROOT / "unified_reestr.db"
OUTPUT_CSV = ROOT / "unified_reestr_no_number.csv"

CANONICAL = (
    "PERSON", "REG_ADDR_KOATUU", "OPER_CODE", "OPER_NAME", "D_REG", "DEP_CODE", "DEP",
    "BRAND", "MODEL", "MAKE_YEAR", "COLOR", "KIND", "BODY", "PURPOSE", "FUEL",
    "CAPACITY", "OWN_WEIGHT", "TOTAL_WEIGHT", "N_REG_NEW", "n_reg_new_to_latin", "VIN",
)

DELIM = ";"
ENCODING = "utf-8-sig"
CHUNK = 50_000


def main() -> None:
    if not BUFFER_DB.exists():
        print(f"Missing: {BUFFER_DB}", file=sys.stderr)
        sys.exit(1)

    cols = ", ".join(f'"{c}"' for c in CANONICAL)
    sql = f"SELECT {cols} FROM buffer_no_number"

    print(f"Exporting buffer_no_number -> {OUTPUT_CSV.name}...", flush=True)
    n = 0
    with sqlite3.connect(BUFFER_DB) as con:
        if con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='buffer_no_number'").fetchone() is None:
            print("Table buffer_no_number not found. Run init_buffer_db + merge first.", file=sys.stderr)
            sys.exit(1)
        cur = con.execute(sql)
        with open(OUTPUT_CSV, "w", encoding=ENCODING, newline="") as f:
            w = csv.writer(f, delimiter=DELIM)
            w.writerow(CANONICAL)
            for row in cur:
                w.writerow(row)
                n += 1
                if n % CHUNK == 0:
                    print(f"  ... {n} rows", flush=True)
    print(f"Done: {n} rows -> {OUTPUT_CSV}", flush=True)


if __name__ == "__main__":
    main()
