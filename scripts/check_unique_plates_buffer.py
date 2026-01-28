#!/usr/bin/env python3
"""Перевірка унікальності N_REG_NEW (номери) у buffer (unified_reestr.db).

Порівнює COUNT(*) з COUNT(DISTINCT N_REG_NEW). Якщо рівні — усі номери унікальні.
Якщо ні — виводить кількість дублікатів і до 20 прикладів номерів з повтореннями.

Запуск: python scripts/check_unique_plates_buffer.py
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BUFFER_DB = ROOT / "unified_reestr.db"


def main() -> None:
    if not BUFFER_DB.exists():
        print(f"Немає: {BUFFER_DB}", file=sys.stderr)
        sys.exit(1)

    with sqlite3.connect(BUFFER_DB) as con:
        total = con.execute('SELECT COUNT(*) FROM buffer').fetchone()[0]
        distinct = con.execute('SELECT COUNT(DISTINCT "N_REG_NEW") FROM buffer').fetchone()[0]

    print(f"buffer: всього рядків      {total}")
    print(f"buffer: унікальних N_REG_NEW  {distinct}")
    print()

    if total == distinct:
        print("Усі номери (N_REG_NEW) унікальні.")
        return

    dup_count = total - distinct
    print(f"Є дублікати: на {dup_count} рядків більше, ніж унікальних номерів.")
    print()

    with sqlite3.connect(BUFFER_DB) as con:
        rows = con.execute("""
            SELECT "N_REG_NEW", COUNT(*) AS cnt
            FROM buffer
            GROUP BY "N_REG_NEW"
            HAVING cnt > 1
            ORDER BY cnt DESC
            LIMIT 20
        """).fetchall()

    print("Приклади номерів з повтореннями (до 20):")
    print("  N_REG_NEW          cnt")
    print("  " + "-" * 24)
    for plate, cnt in rows:
        plate_s = (plate or "(NULL)")[:20]
        print(f"  {plate_s:<20} {cnt}")


if __name__ == "__main__":
    main()
