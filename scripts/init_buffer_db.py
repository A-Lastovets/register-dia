#!/usr/bin/env python3
"""Створити unified_reestr.db: buffer (реєстр по номерах) + buffer_no_number (без номера, з VIN).
Дедуплікація лише по N_REG_NEW. Записи без номера але з VIN — у окрему таблицю. Запусти раз перед merge."""

from __future__ import annotations

import sqlite3
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DB_PATH = ROOT / "unified_reestr.db"

CANONICAL = (
    "PERSON", "REG_ADDR_KOATUU", "OPER_CODE", "OPER_NAME", "D_REG", "DEP_CODE", "DEP",
    "BRAND", "MODEL", "MAKE_YEAR", "COLOR", "KIND", "BODY", "PURPOSE", "FUEL",
    "CAPACITY", "OWN_WEIGHT", "TOTAL_WEIGHT", "N_REG_NEW", "n_reg_new_to_latin", "VIN",
)


def main() -> None:
    cols = ", ".join(f'"{c}" TEXT' for c in CANONICAL)
    create_buffer = f"CREATE TABLE IF NOT EXISTS buffer ({cols});"
    create_no_num = f"CREATE TABLE IF NOT EXISTS buffer_no_number ({cols});"
    idx_n = "CREATE INDEX IF NOT EXISTS idx_buffer_n_reg ON buffer(N_REG_NEW);"
    idx_no = "CREATE INDEX IF NOT EXISTS idx_buffer_no_number_vin ON buffer_no_number(VIN);"

    with sqlite3.connect(DB_PATH) as con:
        con.execute(create_buffer)
        con.execute(create_no_num)
        con.execute(idx_n)
        con.execute(idx_no)
        # Прибрати VIN unique індекс, якщо лишився з попередньої схеми
        try:
            con.execute("DROP INDEX IF EXISTS idx_buffer_vin_unique;")
        except sqlite3.OperationalError:
            pass
    print(f"DB ready: {DB_PATH}", flush=True)


if __name__ == "__main__":
    main()
