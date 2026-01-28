#!/usr/bin/env python3
"""Обробити один CSV із files/ та злити в unified_reestr.db (SQLite).
Змінюй FILE_TO_PARSE і запускай для кожного файлу окремо.
Дедуплікація лише по номерах (N_REG_NEW): найновіший за D_REG. Свіжі авто — у buffer.
Записи без номера (NULL/пусто), але з VIN — не в buffer; виносяться в окрему таблицю buffer_no_number."""

from __future__ import annotations

import csv
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FILES_DIR = ROOT / "files"
BUFFER_DB = ROOT / "unified_reestr.db"

# Змінюй на наступний файл і запускай скрипт для кожного.
FILE_TO_PARSE = FILES_DIR / "tz_opendata_z01012013_po31122013.csv"

CANONICAL = (
    "PERSON", "REG_ADDR_KOATUU", "OPER_CODE", "OPER_NAME", "D_REG", "DEP_CODE", "DEP",
    "BRAND", "MODEL", "MAKE_YEAR", "COLOR", "KIND", "BODY", "PURPOSE", "FUEL",
    "CAPACITY", "OWN_WEIGHT", "TOTAL_WEIGHT", "N_REG_NEW", "n_reg_new_to_latin", "VIN",
)
N_REG_NEW_IDX = CANONICAL.index("N_REG_NEW")
D_REG_IDX = CANONICAL.index("D_REG")

# Кожній канонічній колонці — можливі назви у вихідних файлах (lowercase 2013–2018, UPPERCASE 2019+).
SOURCE_ALIASES: dict[str, tuple[str, ...]] = {
    "PERSON": ("PERSON", "person"),
    "REG_ADDR_KOATUU": ("REG_ADDR_KOATUU", "reg_addr_koatuu"),
    "OPER_CODE": ("OPER_CODE", "oper_code"),
    "OPER_NAME": ("OPER_NAME", "oper_name"),
    "D_REG": ("D_REG", "d_reg"),
    "DEP_CODE": ("DEP_CODE", "dep_code"),
    "DEP": ("DEP", "dep"),
    "BRAND": ("BRAND", "brand"),
    "MODEL": ("MODEL", "model"),
    "MAKE_YEAR": ("MAKE_YEAR", "make_year"),
    "COLOR": ("COLOR", "color"),
    "KIND": ("KIND", "kind"),
    "BODY": ("BODY", "body"),
    "PURPOSE": ("PURPOSE", "purpose"),
    "FUEL": ("FUEL", "fuel"),
    "CAPACITY": ("CAPACITY", "capacity"),
    "OWN_WEIGHT": ("OWN_WEIGHT", "own_weight"),
    "TOTAL_WEIGHT": ("TOTAL_WEIGHT", "total_weight"),
    "N_REG_NEW": ("N_REG_NEW", "n_reg_new"),
    "VIN": ("VIN",),
}

# Кирилиця → латиниця (одні літери). n_reg_new_to_latin обчислюється, не з джерела.
_CYR2LAT = (
    ("А", "A"), ("Б", "B"), ("В", "B"), ("Г", "G"), ("Ґ", "G"), ("Д", "D"),
    ("Е", "E"), ("Є", "E"), ("Ж", "Z"), ("З", "Z"), ("И", "Y"), ("І", "I"),
    ("Ї", "I"), ("Й", "J"), ("К", "K"), ("Л", "L"), ("М", "M"), ("Н", "H"),
    ("О", "O"), ("П", "P"), ("Р", "P"), ("С", "C"), ("Т", "T"), ("У", "Y"),
    ("Ф", "F"), ("Х", "X"), ("Ц", "C"), ("Ч", "C"), ("Ш", "S"), ("Щ", "W"),
    ("Ь", ""), ("Ю", "U"), ("Я", "IA"),
    ("а", "a"), ("б", "b"), ("в", "b"), ("г", "g"), ("ґ", "g"), ("д", "d"),
    ("е", "e"), ("є", "e"), ("ж", "z"), ("з", "z"), ("и", "y"), ("і", "i"),
    ("ї", "i"), ("й", "j"), ("к", "k"), ("л", "l"), ("м", "m"), ("н", "h"),
    ("о", "o"), ("п", "p"), ("р", "p"), ("с", "c"), ("т", "t"), ("у", "y"),
    ("ф", "f"), ("х", "x"), ("ц", "c"), ("ч", "c"), ("ш", "s"), ("щ", "w"),
    ("ь", ""), ("ю", "u"), ("я", "ia"),
)
CYRILLIC_TO_LATIN = dict(_CYR2LAT)

ENCODING = "utf-8-sig"
DELIM = ";"


def n_reg_new_to_latin(s: str) -> str:
    """Конвертує N_REG_NEW у латиницю. Результат — великі."""
    out = []
    for c in s:
        if c in CYRILLIC_TO_LATIN:
            out.append(CYRILLIC_TO_LATIN[c])
        elif c.isascii() and (c.isalnum() or c in " -"):
            out.append(c)
        else:
            out.append(c)
    return "".join(out).upper()


def parse_d_reg(s: str) -> tuple[int, int, int]:
    """Парсить D_REG: DD.MM.YY, DD.MM.YYYY або YYYY-MM-DD. Повертає (year, month, day)."""
    s = (s or "").strip()
    if not s:
        return (0, 0, 0)
    # YYYY-MM-DD (наприклад 2013-02-20)
    if "-" in s and "." not in s:
        parts = s.split("-")
        if len(parts) == 3:
            try:
                y, m, d = int(parts[0]), int(parts[1]), int(parts[2])
                return (y, m, d)
            except ValueError:
                pass
        return (0, 0, 0)
    # DD.MM.YY або DD.MM.YYYY
    parts = s.split(".")
    if len(parts) != 3:
        return (0, 0, 0)
    try:
        d, m, y = int(parts[0]), int(parts[1]), int(parts[2])
        if y < 100:
            y += 2000
        return (y, m, d)
    except ValueError:
        return (0, 0, 0)


def _col_map(header: list[str]) -> dict[str, int | None]:
    """Побудувати маппінг: canonical -> індекс у файлі (або None якщо немає)."""
    col_index = {c: i for i, c in enumerate(header)}
    m: dict[str, int | None] = {}
    for canon in CANONICAL:
        if canon == "n_reg_new_to_latin":
            continue
        idx = None
        for alias in SOURCE_ALIASES.get(canon, (canon,)):
            if alias in col_index:
                idx = col_index[alias]
                break
        m[canon] = idx
    return m


def _row_to_canonical(row: list[str], m: dict[str, int | None], i_n: int) -> list[str]:
    """Зібрати рядок у порядку CANONICAL з конвертацією n_reg_new_to_latin."""
    out = []
    for c in CANONICAL:
        if c == "n_reg_new_to_latin":
            out.append(n_reg_new_to_latin(row[i_n] or ""))
        else:
            idx = m.get(c)
            out.append(row[idx] if idx is not None and idx < len(row) else "")
    return out


def _row_to_canonical_null(row: list[str], m: dict[str, int | None]) -> list[str]:
    """Рядок без номера (NULL/пусто), з VIN: N_REG_NEW='NULL', n_reg_new_to_latin=''."""
    out = []
    for c in CANONICAL:
        if c == "N_REG_NEW":
            out.append("NULL")
        elif c == "n_reg_new_to_latin":
            out.append("")
        else:
            idx = m.get(c)
            out.append(row[idx] if idx is not None and idx < len(row) else "")
    return out


def _is_no_number(s: str) -> bool:
    """Номер відсутній: пусто або текст 'NULL'."""
    t = (s or "").strip()
    return not t or t.upper() == "NULL"


def _ensure_db() -> None:
    """Створити БД, buffer і buffer_no_number, якщо ще немає."""
    if BUFFER_DB.exists():
        return
    cols = ", ".join(f'"{c}" TEXT' for c in CANONICAL)
    with sqlite3.connect(BUFFER_DB) as con:
        con.execute(f"CREATE TABLE IF NOT EXISTS buffer ({cols});")
        con.execute(f"CREATE TABLE IF NOT EXISTS buffer_no_number ({cols});")
        con.execute("CREATE INDEX IF NOT EXISTS idx_buffer_n_reg ON buffer(N_REG_NEW);")
        con.execute("CREATE INDEX IF NOT EXISTS idx_buffer_no_number_vin ON buffer_no_number(VIN);")
    print(f"Created {BUFFER_DB}", flush=True)


def main() -> None:
    path = FILE_TO_PARSE
    if not path.exists():
        print(f"Missing: {path}", file=sys.stderr)
        sys.exit(1)
    print(f"Processing: {path.name}", flush=True)
    _ensure_db()

    with open(path, "r", encoding=ENCODING, newline="") as f:
        r = csv.reader(f, delimiter=DELIM)
        header = next(r)
        m = _col_map(header)
        i_n = m.get("N_REG_NEW")
        i_d = m.get("D_REG")
        if i_n is None or i_d is None:
            print("No N_REG_NEW or D_REG in file", file=sys.stderr)
            sys.exit(1)

    i_vin = m.get("VIN")
    need_vin = i_vin is not None
    max_i = max(i_n, i_d, i_vin if need_vin else 0)

    # Індекс buffer: лише n_reg -> дата (записи з номером)
    buffer_index: dict[str, tuple[int, int, int]] = {}
    if BUFFER_DB.exists():
        print("Loading buffer index from DB...", flush=True)
        with sqlite3.connect(BUFFER_DB) as con:
            con.row_factory = sqlite3.Row
            for row in con.execute("SELECT N_REG_NEW, D_REG FROM buffer"):
                nr = (row["N_REG_NEW"] or "").strip()
                if _is_no_number(nr):
                    continue
                dt = parse_d_reg(row["D_REG"] or "")
                prev = buffer_index.get(nr)
                if prev is None or dt > prev:
                    buffer_index[nr] = dt
        print(f"  {len(buffer_index)} unique N_REG_NEW in buffer", flush=True)

    # Прохід 1: max дата по N_REG_NEW у межах файлу (дедуплікація лише по номерах)
    print("Pass 1: newest D_REG per N_REG_NEW in file...", flush=True)
    max_date: dict[str, tuple[int, int, int]] = {}
    total = 0
    with open(path, "r", encoding=ENCODING, newline="") as f:
        r = csv.reader(f, delimiter=DELIM)
        next(r)
        for row in r:
            if len(row) <= max_i:
                continue
            total += 1
            n_reg = (row[i_n] or "").strip()
            if _is_no_number(n_reg):
                continue
            dt = parse_d_reg(row[i_d] or "")
            if dt <= (0, 0, 0):
                continue
            prev = max_date.get(n_reg)
            if prev is None or dt > prev:
                max_date[n_reg] = dt
            if total % 500_000 == 0 and total:
                print(f"  ... {total} rows scanned", flush=True)
    print(f"  {total} rows, {len(max_date)} unique N_REG_NEW", flush=True)

    # Прохід 2: buffer — лише з номером (insert/update); buffer_no_number — без номера, з VIN
    print("Pass 2: buffer + buffer_no_number...", flush=True)
    written: set[str] = set()
    n_new, n_updated, n_no_num = 0, 0, 0
    cols = ", ".join(f'"{c}"' for c in CANONICAL)
    placeholders = ", ".join("?" for _ in CANONICAL)
    insert_sql = f'INSERT INTO buffer ({cols}) VALUES ({placeholders})'
    insert_no_sql = f'INSERT INTO buffer_no_number ({cols}) VALUES ({placeholders})'
    set_clause = ", ".join(f'"{c}" = ?' for c in CANONICAL)
    update_sql = f"UPDATE buffer SET {set_clause} WHERE N_REG_NEW = ?"
    BATCH = 50_000

    with sqlite3.connect(BUFFER_DB) as con:
        with open(path, "r", encoding=ENCODING, newline="") as f:
            r = csv.reader(f, delimiter=DELIM)
            next(r)
            batch_insert: list[tuple[str, ...]] = []
            batch_update: list[tuple[str, ...]] = []
            batch_no: list[tuple[str, ...]] = []
            for row in r:
                if len(row) <= max_i:
                    continue
                n_reg = (row[i_n] or "").strip()
                vin = (row[i_vin] if need_vin and i_vin < len(row) else "") or ""
                vin = vin.strip()
                dt = parse_d_reg(row[i_d] or "")

                if _is_no_number(n_reg):
                    # Без номера: лише якщо є VIN — у buffer_no_number
                    if not vin:
                        continue
                    n_no_num += 1
                    out = _row_to_canonical_null(row, m)
                    batch_no.append(tuple(out))
                    if n_no_num % 50_000 == 0 and n_no_num:
                        print(f"  ... +{n_no_num} no-number+VIN", flush=True)
                    if len(batch_no) >= BATCH:
                        con.executemany(insert_no_sql, batch_no)
                        batch_no.clear()
                    continue

                # З номером — у buffer, дедуплікація по N_REG_NEW
                if dt != max_date.get(n_reg) or n_reg in written:
                    continue
                written.add(n_reg)
                buf_date = buffer_index.get(n_reg)
                if buf_date is None:
                    n_new += 1
                    out = _row_to_canonical(row, m, i_n)
                    batch_insert.append(tuple(out))
                elif dt > buf_date:
                    n_updated += 1
                    buffer_index[n_reg] = dt
                    out = _row_to_canonical(row, m, i_n)
                    batch_update.append(tuple(out + [n_reg]))
                else:
                    continue
                if (n_new + n_updated) % 500_000 == 0 and (n_new + n_updated):
                    print(f"  ... +{n_new} new, +{n_updated} updated", flush=True)
                if len(batch_insert) >= BATCH:
                    con.executemany(insert_sql, batch_insert)
                    batch_insert.clear()
                if len(batch_update) >= BATCH:
                    con.executemany(update_sql, batch_update)
                    batch_update.clear()
            if batch_insert:
                con.executemany(insert_sql, batch_insert)
            if batch_update:
                con.executemany(update_sql, batch_update)
            if batch_no:
                con.executemany(insert_no_sql, batch_no)

            n_buf = con.execute("SELECT COUNT(*) FROM buffer").fetchone()[0]
            n_no = con.execute("SELECT COUNT(*) FROM buffer_no_number").fetchone()[0]

    print(f"Done: +{n_new} new, +{n_updated} updated (buffer), +{n_no_num} no-number+VIN (buffer_no_number) -> {BUFFER_DB}", flush=True)
    print(f"Total: {n_buf} in buffer, {n_no} in buffer_no_number", flush=True)


if __name__ == "__main__":
    main()
