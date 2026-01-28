#!/usr/bin/env python3
"""Аналіз заголовків (колонок) CSV реєстру ТЗ ДІЯ з files/.
Читає лише перший рядок кожного файлу — швидко навіть для файлів 500+ МБ."""

from __future__ import annotations

import csv
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FILES_DIR = ROOT / "files"
ENCODINGS = ("utf-8-sig", "utf-8", "cp1251", "cp1252")


def _first_line(path: Path, max_read: int = 2**20) -> tuple[str, str] | None:
    """Прочитати перший рядок (до \\n або EOF). Повертає (line, encoding) або None.
    Читає по chunk до першого \\n, щоб не обрізати UTF-8 на межі буфера."""
    chunk_size = 65536
    chunks: list[bytes] = []
    n = 0
    with open(path, "rb") as f:
        while n < max_read:
            blob = f.read(chunk_size)
            if not blob:
                break
            chunks.append(blob)
            n += len(blob)
            if b"\n" in blob:
                break
    head = b"".join(chunks)
    if not head:
        return None
    idx = head.find(b"\n")
    if idx >= 0:
        head = head[: idx + 1]
    for enc in ENCODINGS:
        try:
            s = head.decode(enc)
            line = s.rstrip("\r\n")
            return (line, enc)
        except UnicodeDecodeError:
            continue
    return None


def _detect_delimiter(line: str) -> str:
    """Визначити роздільник: ';' або ',' за кількістю входжень."""
    sc = line.count(";")
    cc = line.count(",")
    return ";" if sc >= cc else ","


def get_headers(path: Path) -> tuple[list[str], str, str] | None:
    """Повернути (cols, delimiter, encoding) або None при помилці."""
    out = _first_line(path)
    if not out:
        return None
    line, enc = out
    delim = _detect_delimiter(line)
    try:
        row = next(csv.reader([line], delimiter=delim))
        return (row, delim, enc)
    except Exception:
        return None


def main() -> None:
    csv_files = sorted(
        p
        for p in FILES_DIR.iterdir()
        if p.suffix.lower() in (".csv", ".ßsv") and p.is_file()
    )
    if not csv_files:
        print("No CSV files in files/.")
        sys.exit(1)

    results: dict[str, tuple[list[str], str, str]] = {}
    for p in csv_files:
        name = p.name
        r = get_headers(p)
        if r is None:
            print(f"  [ERROR] {name}", file=sys.stderr)
            continue
        results[name] = r
        cols, d, e = r
        print(f"  {name}: {len(cols)} cols, delim={d!r}, enc={e}")

    # Зібрати всі унікальні назви колонок
    all_columns: set[str] = set()
    for cols, _, _ in results.values():
        all_columns.update(cols)

    # Матриця: файл -> набір колонок
    by_file: dict[str, set[str]] = {n: set(c) for n, (c, _, _) in results.items()}

    # Канонічні (уніфіковані) назви — UPPERCASE; lowercase мапляться на них
    CANONICAL = (
        "PERSON", "REG_ADDR_KOATUU", "OPER_CODE", "OPER_NAME", "D_REG", "DEP_CODE", "DEP",
        "BRAND", "MODEL", "MAKE_YEAR", "COLOR", "KIND", "BODY", "PURPOSE", "FUEL",
        "CAPACITY", "OWN_WEIGHT", "TOTAL_WEIGHT", "N_REG_NEW", "VIN",
    )
    report_path = ROOT / "column_analysis_report.txt"
    with open(report_path, "w", encoding="utf-8") as f:
        f.write("=== Аналіз колонок реєстру ТЗ ДІЯ ===\n\n")

        f.write("--- Підсумок ---\n")
        f.write("  • Усі файли: delimiter=';', encoding=utf-8-sig.\n")
        by_year: dict[str, list[str]] = {}
        for name in sorted(results):
            cols = results[name][0]
            n, has_vin = len(cols), "VIN" in cols or "vin" in [x.lower() for x in cols]
            key = f"{n} cols, VIN={'так' if has_vin else 'ні'}"
            by_year.setdefault(key, []).append(name)
        for key in sorted(by_year):
            f.write(f"  • {key}: {by_year[key]}\n")
        f.write("\n")

        f.write("--- Уніфікована схема (канонічні колонки для єдиного CSV) ---\n")
        f.write("  Рекомендований порядок 20 полів. 2013–2018: lower_case; 2019+ (вкл. 2019–2020): UPPERCASE.\n")
        f.write("  VIN є лише у 2021+, reestrTZ, 2025.\n\n")
        for i, c in enumerate(CANONICAL, 1):
            opt = " (опційно — не в усіх роках)" if c == "VIN" else ""
            f.write(f"  {i:2}. {c}{opt}\n")
        f.write("\n  Відповідність: body→BODY, brand→BRAND, d_reg→D_REG, dep→DEP, dep_code→DEP_CODE,\n")
        f.write("  make_year→MAKE_YEAR, n_reg_new→N_REG_NEW, oper_code→OPER_CODE, oper_name→OPER_NAME,\n")
        f.write("  own_weight→OWN_WEIGHT, person→PERSON, purpose→PURPOSE, reg_addr_koatuu→REG_ADDR_KOATUU,\n")
        f.write("  total_weight→TOTAL_WEIGHT, capacity→CAPACITY, color→COLOR, fuel→FUEL, kind→KIND, model→MODEL.\n\n")

        f.write("--- Файли ---\n")
        for name, (cols, delim, enc) in results.items():
            f.write(f"  {name}: {len(cols)} колонок, delimiter={delim!r}, encoding={enc}\n")
        f.write("\n")

        f.write("--- Усі знайдені назви колонок (сирі) ---\n")
        for c in sorted(all_columns):
            f.write(f"  {c}\n")
        f.write("\n")

        f.write("--- По файлах: присутність колонок ---\n")
        for name in sorted(results):
            cols = list(results[name][0])
            f.write(f"\n[{name}] ({len(cols)} колонок)\n")
            for col in sorted(cols):
                f.write(f"  + {col}\n")
            only_others = all_columns - by_file[name]
            if only_others:
                f.write("  [немає в цьому файлі]:\n")
                for col in sorted(only_others):
                    f.write(f"    - {col}\n")

        f.write("\n--- Колонки, що відрізняються (є не в усіх файлах) ---\n")
        in_all = set(all_columns)
        for name, cols_set in by_file.items():
            in_all &= cols_set
        only_some = all_columns - in_all
        for col in sorted(only_some):
            present = [n for n, s in by_file.items() if col in s]
            absent = [n for n in by_file if n not in present]
            f.write(f"  {col}\n")
            f.write(f"    є: {present}\n")
            f.write(f"    немає: {absent}\n")

    print(f"\nReport saved: {report_path}")

    # CSV: rows = files, columns = unified fields, values = 1/0
    matrix_path = ROOT / "column_matrix.csv"
    unified = sorted(all_columns)
    with open(matrix_path, "w", encoding="utf-8", newline="") as out:
        w = csv.writer(out, delimiter=";")
        w.writerow(["file"] + unified)
        for name in sorted(results):
            row = [name] + ["1" if c in by_file[name] else "0" for c in unified]
            w.writerow(row)
    print(f"Matrix saved: {matrix_path}")

    schema_path = ROOT / "unified_schema.csv"
    with open(schema_path, "w", encoding="utf-8", newline="") as out:
        w = csv.writer(out, delimiter=";")
        w.writerow(CANONICAL)
    print(f"Unified schema (20 cols): {schema_path}")


if __name__ == "__main__":
    main()
