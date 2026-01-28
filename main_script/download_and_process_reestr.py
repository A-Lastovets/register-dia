#!/usr/bin/env python3
"""Завантаження та обробка реєстру транспортних засобів з data.gov.ua.

Скрипт завантажує файл реєстру з URL, обробляє CSV/BSV файли та записує дані
напряму в PostgreSQL з перевіркою унікальності.

Режими роботи:
  --url URL     - завантажити та обробити конкретний URL (ручний запуск)
  --daemon      - запуск у режимі daemon з автоматичним scheduler (5 числа кожного місяця)
  --once        - одноразовий запуск з URL з .env (для тестування)
  --resume      - продовжити з checkpoint (пропустити вже оброблені рядки)
  --retry N     - при помилці записати checkpoint і автоматично перезапустити до N разів з --resume

Логіка обробки:
  - Записи з номером (N_REG_NEW) -> таблиця vehicle (з перевіркою унікальності по plate + d_reg)
  - Записи без номера, але з VIN -> таблиця vehicle_no_number
  - Перевірка унікальності: якщо запис існує і нова дата новіша -> UPDATE, інакше -> INSERT
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import shutil
import sys
import tempfile
import time
import traceback
import zipfile
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Optional, Tuple

import psycopg2
import requests
import schedule
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

LOG_DIR = ROOT / "logs"
LOG_DIR.mkdir(exist_ok=True)
LOG_PATH = LOG_DIR / "download_and_process_reestr.log"

TMP_DIR = ROOT / "tmp"
TMP_DIR.mkdir(exist_ok=True)

CHECKPOINT_PATH = ROOT / "reestr_process_checkpoint.json"

BATCH = 50_000

CANONICAL = (
    "PERSON", "REG_ADDR_KOATUU", "OPER_CODE", "OPER_NAME", "D_REG", "DEP_CODE", "DEP",
    "BRAND", "MODEL", "MAKE_YEAR", "COLOR", "KIND", "BODY", "PURPOSE", "FUEL",
    "CAPACITY", "OWN_WEIGHT", "TOTAL_WEIGHT", "N_REG_NEW", "n_reg_new_to_latin", "VIN",
)

# Кожній канонічній колонці — можливі назви у вихідних файлах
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

# Кирилиця → латиниця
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

# Максимальні довжини VARCHAR у vehicle
LENS = {
    "plate": 20, "make": 50, "model": 50, "vin": 50, "year": 50,
    "color": 30, "kind": 50, "body": 50, "fuel": 50, "capacity": 50,
    "own_weight": 50, "total_weight": 50, "plate_latin": 20,
}


def _setup_logging() -> logging.Logger:
    """Налаштувати логування."""
    log = logging.getLogger("reestr_processor")
    log.setLevel(logging.DEBUG)
    log.handlers.clear()
    
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    
    # Файловий handler
    fh = logging.FileHandler(LOG_PATH, encoding="utf-8")
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(fmt)
    log.addHandler(fh)
    
    # Консольний handler
    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(fmt)
    log.addHandler(ch)
    
    return log


def _strip(s: str | None) -> str:
    """Очистити рядок від пробілів та NULL."""
    if s is None:
        return ""
    t = str(s).strip()
    return "" if t.upper() == "NULL" else t


def _trunc(key: str, val: str) -> str:
    """Обрізати значення до максимальної довжини."""
    m = LENS.get(key)
    if m and len(val) > m:
        return val[:m]
    return val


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
    # YYYY-MM-DD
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


def parse_d_reg_to_date(s: str) -> date | None:
    """Парсить D_REG у date об'єкт."""
    y, m, d = parse_d_reg(s)
    if (y, m, d) <= (0, 0, 0):
        return None
    try:
        return date(y, m, d)
    except ValueError:
        return None


def _col_map(header: list[str]) -> dict[str, int | None]:
    """Побудувати маппінг: canonical -> індекс у файлі."""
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


def _is_no_number(s: str) -> bool:
    """Номер відсутній: пусто або текст 'NULL'."""
    t = (s or "").strip()
    return not t or t.upper() == "NULL"


def _row_to_vehicle_tuple(row: list[str], m: dict[str, int | None], i_n: int) -> tuple:
    """Конвертувати рядок у tuple для таблиці vehicle."""
    def g(k: str) -> str:
        idx = m.get(k)
        return _strip(row[idx] if idx is not None and idx < len(row) else "") if idx is not None else ""
    
    plate = _trunc("plate", g("N_REG_NEW"))
    make = _trunc("make", g("BRAND"))
    model = _trunc("model", g("MODEL"))
    vin = _trunc("vin", g("VIN"))
    year = _trunc("year", g("MAKE_YEAR"))
    d_reg = parse_d_reg_to_date(g("D_REG"))
    color = _trunc("color", g("COLOR"))
    kind = _trunc("kind", g("KIND"))
    body = _trunc("body", g("BODY"))
    fuel = _trunc("fuel", g("FUEL"))
    capacity = _trunc("capacity", g("CAPACITY"))
    own_weight = _trunc("own_weight", g("OWN_WEIGHT"))
    total_weight = _trunc("total_weight", g("TOTAL_WEIGHT"))
    plate_latin = _trunc("plate_latin", n_reg_new_to_latin(g("N_REG_NEW")))
    
    return (
        plate or None, make or None, model or None, vin or None,
        year or None, d_reg, color or None, kind or None, body or None,
        fuel or None, capacity or None, own_weight or None, total_weight or None,
        plate_latin or None, None,  # tags = None
    )


def _row_to_vehicle_no_number_tuple(row: list[str], m: dict[str, int | None]) -> tuple:
    """Конвертувати рядок у tuple для таблиці vehicle_no_number."""
    def g(k: str) -> str:
        idx = m.get(k)
        return _strip(row[idx] if idx is not None and idx < len(row) else "") if idx is not None else ""
    
    make = _trunc("make", g("BRAND"))
    model = _trunc("model", g("MODEL"))
    vin = _trunc("vin", g("VIN"))
    year = _trunc("year", g("MAKE_YEAR"))
    d_reg = parse_d_reg_to_date(g("D_REG"))
    color = _trunc("color", g("COLOR"))
    kind = _trunc("kind", g("KIND"))
    body = _trunc("body", g("BODY"))
    fuel = _trunc("fuel", g("FUEL"))
    capacity = _trunc("capacity", g("CAPACITY"))
    own_weight = _trunc("own_weight", g("OWN_WEIGHT"))
    total_weight = _trunc("total_weight", g("TOTAL_WEIGHT"))
    
    return (
        None,  # plate = None
        make or None, model or None, vin or None,
        year or None, d_reg, color or None, kind or None, body or None,
        fuel or None, capacity or None, own_weight or None, total_weight or None,
        None,  # plate_latin = None
        None,  # tags = None
    )


def download_file(url: str, log: logging.Logger, max_retries: int = 3, retry_delay: int = 5) -> Tuple[Path, Path | None, str, int]:
    """Завантажити файл з URL з повторними спробами.
    
    Args:
        url: URL для завантаження
        log: Logger для запису логів
        max_retries: Максимальна кількість спроб (за замовчуванням 3)
        retry_delay: Затримка між спробами в секундах (за замовчуванням 5)
    
    Returns:
        Tuple[Path, Path | None]: (шлях до CSV файлу, шлях до extract директорії або None)
    
    Raises:
        Exception: Якщо всі спроби невдалі
    """
    log.info(f"=" * 60)
    log.info(f"Початок завантаження файлу з URL: {url}")
    log.info(f"Максимальна кількість спроб: {max_retries}")
    log.info(f"=" * 60)
    
    last_exception = None
    
    for attempt in range(1, max_retries + 1):
        zip_path = None
        extract_dir = None
        download_successful = False
        
        try:
            log.info(f"Спроба {attempt}/{max_retries}: завантаження файлу...")
            
            # Завантаження з детальним логуванням
            log.debug(f"Відправка HTTP запиту до {url}")
            start_time = time.time()
            
            response = requests.get(url, stream=True, timeout=300)
            response.raise_for_status()
            
            download_time = time.time() - start_time
            file_size = int(response.headers.get("content-length", 0))
            log.info(f"HTTP відповідь отримано: статус {response.status_code}, розмір: {file_size / 1024 / 1024:.2f} MB (за {download_time:.2f} сек)")
            
            # Визначити тип файлу
            content_type = response.headers.get("content-type", "").lower()
            is_zip = url.lower().endswith(".zip") or "zip" in content_type
            log.info(f"Тип файлу: {'ZIP архів' if is_zip else 'CSV файл'}")
            
            if is_zip:
                # Завантажити ZIP у тимчасовий файл
                zip_path = TMP_DIR / f"reestr_{datetime.now().strftime('%Y%m%d_%H%M%S')}.zip"
                log.info(f"Завантаження ZIP у файл: {zip_path.name}")
                
                bytes_downloaded = 0
                with open(zip_path, "wb") as f:
                    for chunk in response.iter_content(chunk_size=8192):
                        f.write(chunk)
                        bytes_downloaded += len(chunk)
                        if bytes_downloaded % (10 * 1024 * 1024) == 0:  # Кожні 10 MB
                            log.debug(f"Завантажено: {bytes_downloaded / 1024 / 1024:.2f} MB")
                
                zip_size = zip_path.stat().st_size
                log.info(f"ZIP файл завантажено успішно: {zip_path.name}, розмір: {zip_size / 1024 / 1024:.2f} MB")
                
                # Розпакувати ZIP
                extract_dir = TMP_DIR / f"extract_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
                extract_dir.mkdir(exist_ok=True)
                log.info(f"Розпакування ZIP в директорію: {extract_dir.name}")
                
                extract_start = time.time()
                with zipfile.ZipFile(zip_path, "r") as zip_ref:
                    file_list = zip_ref.namelist()
                    log.debug(f"Файлів в архіві: {len(file_list)}")
                    zip_ref.extractall(extract_dir)
                
                extract_time = time.time() - extract_start
                log.info(f"ZIP розпаковано успішно за {extract_time:.2f} сек")
                
                # Знайти CSV/BSV файл
                csv_files = list(extract_dir.glob("*.csv")) + list(extract_dir.glob("*.bsv"))
                if not csv_files:
                    raise ValueError(f"CSV/BSV файл не знайдено в ZIP архіві. Знайдено файлів: {len(list(extract_dir.glob('*')))}")
                
                csv_path = csv_files[0]
                csv_size = csv_path.stat().st_size
                download_date = datetime.now(timezone.utc).isoformat()
                log.info(f"Знайдено CSV/BSV файл: {csv_path.name}, розмір: {csv_size / 1024 / 1024:.2f} MB")
                
                # Видалити ZIP після розпакування
                zip_path.unlink()
                zip_path = None
                log.debug("ZIP файл видалено після розпакування")
                
                log.info(f"✓ Спроба {attempt}/{max_retries} успішна!")
                download_successful = True
                # Не видаляти extract_dir при успішному завантаженні - він потрібен для обробки
                return csv_path, extract_dir, download_date, csv_size
            else:
                # Завантажити CSV напряму
                csv_path = TMP_DIR / f"reestr_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
                log.info(f"Завантаження CSV у файл: {csv_path.name}")
                
                bytes_downloaded = 0
                with open(csv_path, "wb") as f:
                    for chunk in response.iter_content(chunk_size=8192):
                        f.write(chunk)
                        bytes_downloaded += len(chunk)
                        if bytes_downloaded % (10 * 1024 * 1024) == 0:  # Кожні 10 MB
                            log.debug(f"Завантажено: {bytes_downloaded / 1024 / 1024:.2f} MB")
                
                csv_size = csv_path.stat().st_size
                download_date = datetime.now(timezone.utc).isoformat()
                log.info(f"CSV файл завантажено успішно: {csv_path.name}, розмір: {csv_size / 1024 / 1024:.2f} MB")
                
                log.info(f"✓ Спроба {attempt}/{max_retries} успішна!")
                download_successful = True
                return csv_path, None, download_date, csv_size
                
        except requests.exceptions.RequestException as e:
            last_exception = e
            log.error(f"✗ Спроба {attempt}/{max_retries} невдала: помилка HTTP запиту")
            log.error(f"  Тип помилки: {type(e).__name__}")
            log.error(f"  Деталі: {str(e)}")
            if hasattr(e, 'response') and e.response is not None:
                log.error(f"  HTTP статус: {e.response.status_code}")
                log.error(f"  URL: {e.response.url}")
        except zipfile.BadZipFile as e:
            last_exception = e
            log.error(f"✗ Спроба {attempt}/{max_retries} невдала: помилка ZIP архіву")
            log.error(f"  Тип помилки: {type(e).__name__}")
            log.error(f"  Деталі: {str(e)}")
        except ValueError as e:
            last_exception = e
            log.error(f"✗ Спроба {attempt}/{max_retries} невдала: помилка валідації")
            log.error(f"  Тип помилки: {type(e).__name__}")
            log.error(f"  Деталі: {str(e)}")
        except Exception as e:
            last_exception = e
            log.error(f"✗ Спроба {attempt}/{max_retries} невдала: неочікувана помилка")
            log.error(f"  Тип помилки: {type(e).__name__}")
            log.error(f"  Деталі: {str(e)}")
            log.debug(f"  Traceback:", exc_info=True)
        finally:
            # Очищення при помилці (тільки якщо не було успішного завантаження)
            if not download_successful:
                # Видалити тільки якщо була помилка
                if zip_path and zip_path.exists():
                    try:
                        zip_path.unlink()
                        log.debug(f"Видалено тимчасовий ZIP файл: {zip_path.name}")
                    except Exception as cleanup_error:
                        log.warning(f"Не вдалося видалити ZIP файл: {cleanup_error}")
                
                if extract_dir and extract_dir.exists():
                    try:
                        shutil.rmtree(extract_dir)
                        log.debug(f"Видалено тимчасову директорію: {extract_dir.name}")
                    except Exception as cleanup_error:
                        log.warning(f"Не вдалося видалити extract директорію: {cleanup_error}")
        
        # Якщо не остання спроба, зачекати перед наступною
        if attempt < max_retries:
            log.info(f"Очікування {retry_delay} секунд перед наступною спробою...")
            time.sleep(retry_delay)
    
    # Всі спроби невдалі
    log.error("=" * 60)
    log.error(f"ВСІ СПРОБИ ({max_retries}) НЕВДАЛІ!")
    log.error(f"Остання помилка: {type(last_exception).__name__}: {str(last_exception)}")
    log.error("=" * 60)
    raise last_exception


def get_postgres_connection():
    """Отримати підключення до PostgreSQL."""
    conn_params = {
        "host": os.getenv("POSTGRES_HOST"),
        "port": os.getenv("POSTGRES_PORT", "5432"),
        "user": os.getenv("POSTGRES_USER"),
        "password": os.getenv("POSTGRES_PASSWORD"),
        "dbname": os.getenv("POSTGRES_DB2", "cars"),
    }
    
    # Додати SSL параметри якщо вказано
    sslmode = os.getenv("POSTGRES_SSLMODE")
    if sslmode:
        conn_params["sslmode"] = sslmode
    
    return psycopg2.connect(**conn_params)


def ensure_tables_exist(log: logging.Logger) -> None:
    """Перевірити та створити таблиці vehicle та vehicle_no_number якщо їх немає."""
    log.info("Перевірка наявності таблиць vehicle та vehicle_no_number...")
    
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
        "CREATE INDEX IF NOT EXISTS idx_vehicle_plate_latin ON public.vehicle(plate_latin);",
        "CREATE INDEX IF NOT EXISTS idx_vehicle_vin ON public.vehicle(vin);",
        "CREATE INDEX IF NOT EXISTS idx_vehicle_d_reg ON public.vehicle(d_reg);",
        f"CREATE TABLE IF NOT EXISTS public.vehicle_no_number ({VEHICLE_COLS});",
        "CREATE INDEX IF NOT EXISTS idx_vehicle_no_number_vin ON public.vehicle_no_number(vin);",
        "CREATE INDEX IF NOT EXISTS idx_vehicle_no_number_d_reg ON public.vehicle_no_number(d_reg);",
    ]
    
    pg_conn = None
    try:
        pg_conn = get_postgres_connection()
        with pg_conn.cursor() as cur:
            for sql in DDL:
                cur.execute(sql)
        pg_conn.commit()
        log.info("✓ Таблиці vehicle та vehicle_no_number перевірені/створені")
    except Exception as e:
        log.error(f"✗ Помилка створення таблиць: {e}")
        raise
    finally:
        if pg_conn:
            pg_conn.close()


def load_existing_plates(pg_conn, log: logging.Logger) -> dict[str, date]:
    """Завантажити існуючі номери з датами з vehicle."""
    log.info("Завантаження існуючих номерів з БД...")
    existing: dict[str, date] = {}
    
    try:
        with pg_conn.cursor() as cur:
            cur.execute("SELECT plate, d_reg FROM public.vehicle WHERE plate IS NOT NULL")
            for row in cur.fetchall():
                plate, d_reg = row
                if plate and d_reg:
                    existing[plate] = d_reg
        log.info(f"Завантажено {len(existing)} існуючих номерів")
    except Exception as e:
        log.warning(f"Помилка завантаження існуючих номерів: {e}")
    
    return existing


def _read_checkpoint() -> dict | None:
    """Прочитати checkpoint з файлу."""
    if not CHECKPOINT_PATH.exists():
        return None
    try:
        with open(CHECKPOINT_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data
    except Exception:
        return None


def _get_current_date_key() -> str:
    """Отримати ключ дати для поточного місяця (YYYY-MM).
    
    Використовує UTC для уникнення проблем з часовими поясами в контейнері.
    """
    return datetime.now(timezone.utc).strftime("%Y-%m")


def _read_checkpoint_for_date(date_key: str | None = None) -> dict | None:
    """Прочитати checkpoint для конкретної дати (місяця).
    
    Args:
        date_key: Ключ дати у форматі YYYY-MM. Якщо None, використовується поточна дата.
    
    Returns:
        Checkpoint дані для вказаної дати або None
    """
    if date_key is None:
        date_key = _get_current_date_key()
    
    checkpoint_data = _read_checkpoint()
    if checkpoint_data is None:
        return None
    
    # Новий формат: { "history": { "YYYY-MM": {...}, ... }, "current": {...} }
    if "history" in checkpoint_data:
        return checkpoint_data["history"].get(date_key)
    
    # Старий формат (для сумісності): якщо є last_completed_rows, це помилка
    if "last_completed_rows" in checkpoint_data and checkpoint_data.get("error"):
        # Це старий формат з помилкою - повернути для поточної дати
        if date_key == _get_current_date_key():
            return checkpoint_data
        return None
    
    return None


def _write_checkpoint(
    last_completed_rows: int,
    file_path: str,
    error: str | None,
    stats: dict[str, int],
    log: logging.Logger,
    success: bool = False,
    file_size: int | None = None,
    download_date: str | None = None
) -> None:
    """Записати checkpoint (при помилці або успішному завершенні).
    
    Args:
        last_completed_rows: Кількість оброблених рядків
        file_path: Шлях до файлу
        error: Помилка (None якщо успіх)
        stats: Статистика обробки
        log: Logger
        success: True якщо успішне завершення
        file_size: Розмір файлу в байтах
        download_date: Дата завантаження файлу (ISO format)
    """
    date_key = _get_current_date_key()
    now = datetime.now(timezone.utc)
    
    # Прочитати існуючий checkpoint
    checkpoint_data = _read_checkpoint() or {}
    
    # Ініціалізувати структуру якщо потрібно
    if "history" not in checkpoint_data:
        checkpoint_data["history"] = {}
    
    # Отримати розмір файлу якщо не передано
    if file_size is None:
        try:
            file_path_obj = Path(file_path)
            if file_path_obj.exists():
                file_size = file_path_obj.stat().st_size
        except Exception:
            file_size = None
    
    # Створити блок для поточної дати з окремими масивами для таблиць
    block_data = {
        "date": date_key,
        "processed_at": now.isoformat(),
        "last_completed_rows": last_completed_rows,
        "file_path": file_path,
        "file_size_bytes": file_size,
        "file_size_mb": round(file_size / 1024 / 1024, 2) if file_size else None,
        "download_date": download_date or now.isoformat(),
        "total_rows_in_file": stats.get("total_rows", 0),
        "vehicle": {
            "new": stats.get("vehicle_new", 0),
            "updated": stats.get("vehicle_updated", 0),
            "skipped": stats.get("vehicle_skipped", 0),
            "total_in_db": stats.get("vehicle_total", 0),
        },
        "vehicle_no_number": {
            "added": stats.get("vehicle_no_number", 0),
            "total_in_db": stats.get("vehicle_no_number_total", 0),
        },
        "success": success,
    }
    
    if error:
        block_data["error"] = error
        block_data["failed_at"] = now.isoformat()
        log.error("Checkpoint записано (помилка): %s", CHECKPOINT_PATH)
        log.error("  Дата: %s", date_key)
        log.error("  Оброблено рядків: %d", last_completed_rows)
        log.error("  Файл: %s", file_path)
        if file_size:
            log.error("  Розмір файлу: %.2f MB", file_size / 1024 / 1024)
        if download_date:
            log.error("  Дата завантаження: %s", download_date)
        log.error("  Статистика vehicle: +%d нових, +%d оновлених, %d пропущено", 
                 stats.get("vehicle_new", 0), 
                 stats.get("vehicle_updated", 0),
                 stats.get("vehicle_skipped", 0))
        log.error("  Статистика vehicle_no_number: +%d додано", 
                 stats.get("vehicle_no_number", 0))
    else:
        block_data["completed_at"] = now.isoformat()
        log.info("Checkpoint записано (успіх): %s", CHECKPOINT_PATH)
        log.info("  Дата: %s", date_key)
        log.info("  Оброблено рядків: %d", last_completed_rows)
        if file_size:
            log.info("  Розмір файлу: %.2f MB", file_size / 1024 / 1024)
        if download_date:
            log.info("  Дата завантаження: %s", download_date)
        log.info("  Статистика vehicle: +%d нових, +%d оновлених, %d пропущено", 
                 stats.get("vehicle_new", 0), 
                 stats.get("vehicle_updated", 0),
                 stats.get("vehicle_skipped", 0))
        log.info("  Статистика vehicle_no_number: +%d додано", 
                 stats.get("vehicle_no_number", 0))
    
    # Зберегти блок для поточної дати
    checkpoint_data["history"][date_key] = block_data
    
    # Зберегти як поточний (для сумісності з resume)
    if not success:
        checkpoint_data["current"] = block_data
    
    # Записати файл
    with open(CHECKPOINT_PATH, "w", encoding="utf-8") as f:
        json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)


def process_file(file_path: Path, log: logging.Logger, skip_rows: int = 0, file_size: int | None = None, download_date: str | None = None) -> dict[str, int]:
    """Обробити CSV файл та записати дані в Postgres."""
    log.info("=" * 60)
    log.info(f"Початок обробки файлу: {file_path.name}")
    
    # Перевірити чи файл існує
    if not file_path.exists():
        raise FileNotFoundError(f"Файл не знайдено: {file_path}")
    
    # Отримати розмір файлу якщо не передано
    if file_size is None:
        file_size = file_path.stat().st_size
    
    log.info(f"Розмір файлу: {file_size / 1024 / 1024:.2f} MB")
    log.info(f"Повний шлях: {file_path}")
    log.info("=" * 60)
    
    pg_conn = None
    stats = {
        "total_rows": 0,
        "vehicle_new": 0,
        "vehicle_updated": 0,
        "vehicle_skipped": 0,
        "vehicle_no_number": 0,
    }
    
    try:
        # Перевірити та створити таблиці якщо потрібно
        ensure_tables_exist(log)
        
        # Підключення до БД
        log.info("Підключення до PostgreSQL...")
        pg_conn = get_postgres_connection()
        log.info("✓ Підключення до PostgreSQL встановлено")
        
        # Завантажити існуючі номери
        existing_plates = load_existing_plates(pg_conn, log)
        
        # Прохід 1: прочитати заголовок та знайти індекси колонок
        log.info("Читання заголовка файлу...")
        with open(file_path, "r", encoding=ENCODING, newline="") as f:
            r = csv.reader(f, delimiter=DELIM)
            header = next(r)
            log.info(f"Знайдено колонок у заголовку: {len(header)}")
            log.debug(f"Перші 10 колонок: {header[:10]}")
            
            m = _col_map(header)
            i_n = m.get("N_REG_NEW")
            i_d = m.get("D_REG")
            i_vin = m.get("VIN")
            
            if i_n is None or i_d is None:
                raise ValueError("Не знайдено колонки N_REG_NEW або D_REG у файлі")
            
            log.info(f"✓ Колонки знайдено: N_REG_NEW (індекс {i_n}), D_REG (індекс {i_d})")
            if i_vin is not None:
                log.info(f"✓ Колонка VIN знайдена (індекс {i_vin})")
            else:
                log.warning("⚠ Колонка VIN не знайдена")
            
            need_vin = i_vin is not None
            max_i = max(i_n, i_d, i_vin if need_vin else 0)
        
        # Прохід 2: знайти максимальну дату для кожного номера у файлі
        # Примітка: при resume ми все одно скануємо весь файл для знаходження max_date
        # бо нам потрібна повна картина для правильної дедуплікації
        log.info("-" * 60)
        log.info("ПРОХІД 1: Знаходження найновіших дат для кожного номера...")
        log.info("-" * 60)
        
        max_date_in_file: dict[str, tuple[int, int, int]] = {}
        total = 0
        skipped_no_number = 0
        skipped_invalid_date = 0
        start_time = time.time()
        
        with open(file_path, "r", encoding=ENCODING, newline="") as f:
            r = csv.reader(f, delimiter=DELIM)
            next(r)  # Пропустити заголовок
            
            for row in r:
                if len(row) <= max_i:
                    continue
                total += 1
                n_reg = (row[i_n] or "").strip()
                if _is_no_number(n_reg):
                    skipped_no_number += 1
                    continue
                dt = parse_d_reg(row[i_d] or "")
                if dt <= (0, 0, 0):
                    skipped_invalid_date += 1
                    continue
                prev = max_date_in_file.get(n_reg)
                if prev is None or dt > prev:
                    max_date_in_file[n_reg] = dt
                if total % 500_000 == 0:
                    elapsed = time.time() - start_time
                    rate = total / elapsed if elapsed > 0 else 0
                    log.info(f"  Проскановано: {total:,} рядків ({rate:.0f} рядків/сек)")
        
        elapsed = time.time() - start_time
        stats["total_rows"] = total
        log.info(f"✓ Прохід 1 завершено за {elapsed:.2f} сек")
        log.info(f"  Всього рядків: {total:,}")
        log.info(f"  Пропущено без номера: {skipped_no_number:,}")
        log.info(f"  Пропущено з невалідною датою: {skipped_invalid_date:,}")
        log.info(f"  Унікальних номерів: {len(max_date_in_file):,}")
        
        # Прохід 3: обробка та запис у БД
        log.info("-" * 60)
        log.info("ПРОХІД 2: Обробка та запис у БД...")
        log.info("-" * 60)
        
        insert_vehicle_sql = """
            INSERT INTO public.vehicle (
                plate, make, model, vin, "year", d_reg, color, kind, body,
                fuel, capacity, own_weight, total_weight, plate_latin, tags
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        
        update_vehicle_sql = """
            UPDATE public.vehicle SET
                make = %s, model = %s, vin = %s, "year" = %s, d_reg = %s,
                color = %s, kind = %s, body = %s, fuel = %s, capacity = %s,
                own_weight = %s, total_weight = %s, plate_latin = %s, tags = %s
            WHERE plate = %s
        """
        
        insert_no_number_sql = """
            INSERT INTO public.vehicle_no_number (
                plate, make, model, vin, "year", d_reg, color, kind, body,
                fuel, capacity, own_weight, total_weight, plate_latin, tags
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        
        batch_insert: list[tuple] = []
        batch_update: list[tuple] = []
        batch_no_number: list[tuple] = []
        written: set[str] = set()
        
        with open(file_path, "r", encoding=ENCODING, newline="") as f:
            r = csv.reader(f, delimiter=DELIM)
            next(r)  # Пропустити заголовок
            
            # Пропустити вже оброблені рядки
            rows_processed = 0
            for _ in range(skip_rows):
                try:
                    next(r)
                    rows_processed += 1
                except StopIteration:
                    break
            
            if skip_rows > 0:
                log.info(f"  ⚠ Пропущено {rows_processed:,} рядків (resume з checkpoint)")
            
            with pg_conn.cursor() as cur:
                for row in r:
                    rows_processed += 1
                    if len(row) <= max_i:
                        continue
                    
                    n_reg = (row[i_n] or "").strip()
                    vin = (row[i_vin] if need_vin and i_vin < len(row) else "") or ""
                    vin = vin.strip()
                    dt = parse_d_reg(row[i_d] or "")
                    
                    if _is_no_number(n_reg):
                        # Без номера: лише якщо є VIN -> vehicle_no_number
                        if not vin:
                            continue
                        stats["vehicle_no_number"] += 1
                        out = _row_to_vehicle_no_number_tuple(row, m)
                        batch_no_number.append(out)
                        
                        if len(batch_no_number) >= BATCH:
                            batch_start = time.time()
                            cur.executemany(insert_no_number_sql, batch_no_number)
                            pg_conn.commit()
                            batch_time = time.time() - batch_start
                            log.info(f"  Batch INSERT (no_number): {len(batch_no_number):,} записів за {batch_time:.2f} сек")
                            batch_no_number.clear()
                        continue
                    
                    # З номером -> vehicle
                    # Перевірити чи це найновіша дата для цього номера у файлі
                    if dt != max_date_in_file.get(n_reg) or n_reg in written:
                        continue
                    written.add(n_reg)
                    
                    dt_date = parse_d_reg_to_date(row[i_d] or "")
                    if not dt_date:
                        continue
                    
                    existing_date = existing_plates.get(n_reg)
                    
                    if existing_date is None:
                        # Новий запис
                        stats["vehicle_new"] += 1
                        out = _row_to_vehicle_tuple(row, m, i_n)
                        batch_insert.append(out)
                    elif dt_date > existing_date:
                        # Оновити існуючий запис
                        stats["vehicle_updated"] += 1
                        out = _row_to_vehicle_tuple(row, m, i_n)
                        # UPDATE: всі поля крім plate, потім plate для WHERE
                        batch_update.append((out[1], out[2], out[3], out[4], out[5], out[6], out[7], out[8], out[9], out[10], out[11], out[12], out[13], out[14], n_reg))
                    else:
                        # Стара дата, пропустити
                        stats["vehicle_skipped"] += 1
                        continue
                    
                    # Виконати batch операції
                    if len(batch_insert) >= BATCH:
                        batch_start = time.time()
                        cur.executemany(insert_vehicle_sql, batch_insert)
                        pg_conn.commit()
                        batch_time = time.time() - batch_start
                        log.info(f"  Batch INSERT: {len(batch_insert):,} записів за {batch_time:.2f} сек ({len(batch_insert)/batch_time:.0f} записів/сек)")
                        batch_insert.clear()
                    
                    if len(batch_update) >= BATCH:
                        batch_start = time.time()
                        cur.executemany(update_vehicle_sql, batch_update)
                        pg_conn.commit()
                        batch_time = time.time() - batch_start
                        log.info(f"  Batch UPDATE: {len(batch_update):,} записів за {batch_time:.2f} сек ({len(batch_update)/batch_time:.0f} записів/сек)")
                        batch_update.clear()
                    
                    # Періодичний вивід статистики та оновлення прогресу
                    if (stats['vehicle_new'] + stats['vehicle_updated']) % 100_000 == 0 and (stats['vehicle_new'] + stats['vehicle_updated']) > 0:
                        log.info(f"  Прогрес: оброблено {rows_processed:,} рядків, +{stats['vehicle_new']:,} нових, +{stats['vehicle_updated']:,} оновлених, {stats['vehicle_skipped']:,} пропущено")
                
                # Виконати залишкові batch операції
                if batch_insert:
                    log.info(f"  Виконання фінального batch INSERT: {len(batch_insert):,} записів...")
                    batch_start = time.time()
                    cur.executemany(insert_vehicle_sql, batch_insert)
                    pg_conn.commit()
                    batch_time = time.time() - batch_start
                    log.info(f"  ✓ Фінальний batch INSERT виконано за {batch_time:.2f} сек")
                
                if batch_update:
                    log.info(f"  Виконання фінального batch UPDATE: {len(batch_update):,} записів...")
                    batch_start = time.time()
                    cur.executemany(update_vehicle_sql, batch_update)
                    pg_conn.commit()
                    batch_time = time.time() - batch_start
                    log.info(f"  ✓ Фінальний batch UPDATE виконано за {batch_time:.2f} сек")
                
                if batch_no_number:
                    log.info(f"  Виконання фінального batch INSERT (no_number): {len(batch_no_number):,} записів...")
                    batch_start = time.time()
                    cur.executemany(insert_no_number_sql, batch_no_number)
                    pg_conn.commit()
                    batch_time = time.time() - batch_start
                    log.info(f"  ✓ Фінальний batch INSERT (no_number) виконано за {batch_time:.2f} сек")
        
        # Отримати фінальну статистику
        log.info("Отримання фінальної статистики з БД...")
        with pg_conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM public.vehicle")
            stats["vehicle_total"] = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM public.vehicle_no_number")
            stats["vehicle_no_number_total"] = cur.fetchone()[0]
        
        log.info("=" * 60)
        log.info("✓ ОБРОБКА ЗАВЕРШЕНА УСПІШНО")
        log.info("=" * 60)
        log.info("СТАТИСТИКА:")
        log.info(f"  Всього рядків у файлі: {stats['total_rows']:,}")
        log.info(f"  vehicle:")
        log.info(f"    +{stats['vehicle_new']:,} нових записів")
        log.info(f"    +{stats['vehicle_updated']:,} оновлених записів")
        log.info(f"    {stats['vehicle_skipped']:,} пропущено (старіші дати)")
        log.info(f"    Всього в БД: {stats['vehicle_total']:,}")
        log.info(f"  vehicle_no_number:")
        log.info(f"    +{stats['vehicle_no_number']:,} додано без номерів (з VIN)")
        log.info(f"    Всього в БД: {stats['vehicle_no_number_total']:,}")
        log.info("=" * 60)
        
        # Записати checkpoint при успішному завершенні
        try:
            rows_processed = rows_processed if 'rows_processed' in locals() else skip_rows
            _write_checkpoint(
                rows_processed,
                str(file_path),
                None,  # Немає помилки
                stats,
                log,
                success=True,
                file_size=file_size if 'file_size' in locals() else None,
                download_date=download_date if 'download_date' in locals() else None
            )
        except Exception as checkpoint_error:
            log.warning(f"Не вдалося зберегти checkpoint: {checkpoint_error}")
        
    except Exception as e:
        log.error("=" * 60)
        log.error("✗ ПОМИЛКА ПІД ЧАС ОБРОБКИ ФАЙЛУ")
        log.error("=" * 60)
        log.error(f"Тип помилки: {type(e).__name__}")
        log.error(f"Деталі: {str(e)}")
        log.error("Traceback:", exc_info=True)
        
        # Записати checkpoint при помилці
        try:
            rows_processed = rows_processed if 'rows_processed' in locals() else skip_rows
            _write_checkpoint(
                rows_processed,
                str(file_path),
                traceback.format_exc(),
                stats,
                log,
                success=False,
                file_size=file_size,
                download_date=download_date
            )
            log.error(f"Checkpoint збережено: оброблено {rows_processed:,} рядків")
        except Exception as checkpoint_error:
            log.warning(f"Не вдалося зберегти checkpoint: {checkpoint_error}")
        
        raise
    finally:
        if pg_conn:
            pg_conn.close()
            log.debug("З'єднання з PostgreSQL закрито")
    
    return stats


def cleanup_temp_files(file_path: Path, extract_dir: Path | None, log: logging.Logger):
    """Видалити тимчасові файли.
    
    Args:
        file_path: Шлях до CSV файлу
        extract_dir: Шлях до extract директорії (якщо був ZIP) або None
        log: Logger
    """
    try:
        # Видалити CSV файл
        if file_path.exists():
            file_path.unlink()
            log.debug(f"Видалено файл: {file_path.name}")
        
        # Видалити extract директорію (якщо був ZIP)
        if extract_dir and extract_dir.exists():
            shutil.rmtree(extract_dir)
            log.info(f"Видалено директорію: {extract_dir.name}")
        
        log.info("Тимчасові файли видалено")
    except Exception as e:
        log.warning(f"Помилка видалення тимчасових файлів: {e}")


def process_reestr(url: str, log: logging.Logger, skip_rows: int = 0, remove_checkpoint_on_success: bool = True):
    """Завантажити та обробити реєстр з URL.
    
    Args:
        url: URL для завантаження
        log: Logger
        skip_rows: Кількість рядків для пропуску (resume з checkpoint)
        remove_checkpoint_on_success: Видалити checkpoint при успішному завершенні
    """
    file_path = None
    extract_dir = None
    download_date = None
    file_size = None
    process_start_time = time.time()
    operation_successful = False
    
    try:
        # Якщо resume, перевірити чи файл існує в checkpoint
        checkpoint_data = None
        current_date_key = _get_current_date_key()
        
        if skip_rows > 0:
            checkpoint_data = _read_checkpoint_for_date(current_date_key)
            if checkpoint_data is None:
                old_checkpoint = _read_checkpoint()
                if old_checkpoint and "current" in old_checkpoint:
                    checkpoint_data = old_checkpoint["current"]
            
            if checkpoint_data and checkpoint_data.get("file_path"):
                checkpoint_file = Path(checkpoint_data["file_path"])
                if checkpoint_file.exists():
                    log.info(f"Використання файлу з checkpoint: {checkpoint_file.name}")
                    file_path = checkpoint_file
                    extract_dir = checkpoint_file.parent if checkpoint_file.parent.name.startswith("extract_") else None
                    # Використати дані з checkpoint
                    download_date = checkpoint_data.get("download_date")
                    file_size = checkpoint_data.get("file_size_bytes")
                else:
                    log.warning(f"Файл з checkpoint не знайдено, завантаження нового...")
                    file_path, extract_dir, download_date, file_size = download_file(url, log)
            else:
                file_path, extract_dir, download_date, file_size = download_file(url, log)
        else:
            file_path, extract_dir, download_date, file_size = download_file(url, log)
        
        # Перевірити чи файл існує перед обробкою
        if not file_path.exists():
            raise FileNotFoundError(f"Файл не знайдено після завантаження: {file_path}")
        
        log.debug(f"Файл підтверджено: {file_path} (існує: {file_path.exists()})")
        if extract_dir:
            log.debug(f"Extract директорія: {extract_dir} (існує: {extract_dir.exists()})")
        
        stats = process_file(file_path, log, skip_rows=skip_rows, file_size=file_size, download_date=download_date)
        
        # Операція успішна
        operation_successful = True
        
        # Checkpoint вже записано в process_file при успішному завершенні
        # Видаляємо тільки "current" якщо це не остання спроба retry
        if remove_checkpoint_on_success:
            checkpoint_data = _read_checkpoint()
            if checkpoint_data and "current" in checkpoint_data:
                del checkpoint_data["current"]
                with open(CHECKPOINT_PATH, "w", encoding="utf-8") as f:
                    json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                log.debug("Поле 'current' видалено з checkpoint (успішне завершення)")
        
        total_time = time.time() - process_start_time
        log.info("=" * 60)
        log.info(f"✓ ВСЯ ОПЕРАЦІЯ ЗАВЕРШЕНА УСПІШНО")
        log.info(f"Загальний час виконання: {total_time:.2f} сек ({total_time/60:.2f} хв)")
        log.info("=" * 60)
        
        return stats
    except Exception as e:
        total_time = time.time() - process_start_time
        log.error("=" * 60)
        log.error(f"✗ ОПЕРАЦІЯ ЗАВЕРШИЛАСЯ ПОМИЛКОЮ")
        log.error(f"Час до помилки: {total_time:.2f} сек")
        log.error("=" * 60)
        raise
    finally:
        # Видалити тимчасові файли тільки після успішного завершення обробки
        # НЕ видаляти при помилці - файл може знадобитися для retry/resume
        if operation_successful and file_path:
            log.info("Очищення тимчасових файлів...")
            cleanup_temp_files(file_path, extract_dir, log)
        elif file_path:
            log.debug("Файли залишено для можливого retry/resume (помилка під час обробки)")


def run_scheduled_task(log: logging.Logger):
    """Виконати заплановане завдання."""
    url = os.getenv("REESTR_DOWNLOAD_URL")
    if not url:
        log.error("REESTR_DOWNLOAD_URL не встановлено в .env")
        return
    
    # Використовуємо UTC для уникнення проблем з часовими поясами
    today = datetime.now(timezone.utc)
    current_date_key = _get_current_date_key()
    log.info(f"Запуск запланованого завдання: {today.strftime('%Y-%m-%d %H:%M:%S')} UTC")
    log.info(f"Дата обробки: {current_date_key}")
    
    # Перевірити чи вже була успішна обробка для цієї дати
    checkpoint_data = _read_checkpoint_for_date(current_date_key)
    if checkpoint_data and checkpoint_data.get("success") is True:
        # Підтримка нового формату (окремі масиви) та старого (stats)
        vehicle_stats = checkpoint_data.get('vehicle', {})
        vehicle_no_number_stats = checkpoint_data.get('vehicle_no_number', {})
        
        # Якщо старий формат (stats), конвертувати
        if not vehicle_stats and checkpoint_data.get('stats'):
            old_stats = checkpoint_data.get('stats', {})
            vehicle_stats = {
                'new': old_stats.get('vehicle_new', 0),
                'updated': old_stats.get('vehicle_updated', 0),
                'skipped': old_stats.get('vehicle_skipped', 0),
                'total_in_db': old_stats.get('vehicle_total', 0),
            }
            vehicle_no_number_stats = {
                'added': old_stats.get('vehicle_no_number', 0),
                'total_in_db': old_stats.get('vehicle_no_number_total', 0),
            }
        
        log.info(f"✓ Для {current_date_key} вже є успішна обробка, пропуск")
        log.info(f"  Оброблено: {checkpoint_data.get('last_completed_rows', 0):,} рядків")
        log.info(f"  Статистика vehicle:")
        log.info(f"    +{vehicle_stats.get('new', 0):,} нових записів")
        log.info(f"    +{vehicle_stats.get('updated', 0):,} оновлених записів")
        log.info(f"    {vehicle_stats.get('skipped', 0):,} пропущено")
        log.info(f"    Всього в БД: {vehicle_stats.get('total_in_db', 0):,}")
        log.info(f"  Статистика vehicle_no_number:")
        log.info(f"    +{vehicle_no_number_stats.get('added', 0):,} додано без номерів")
        log.info(f"    Всього в БД: {vehicle_no_number_stats.get('total_in_db', 0):,}")
        return
    
    try:
        process_reestr(url, log, skip_rows=0, remove_checkpoint_on_success=True)
        log.info("Заплановане завдання виконано успішно")
    except Exception as e:
        log.error(f"Помилка виконання запланованого завдання: {e}", exc_info=True)


def main():
    """Головна функція."""
    parser = argparse.ArgumentParser(
        description="Завантаження та обробка реєстру транспортних засобів"
    )
    parser.add_argument(
        "--url",
        type=str,
        help="URL для завантаження файлу (ручний запуск)"
    )
    parser.add_argument(
        "--daemon",
        action="store_true",
        help="Запуск у режимі daemon з автоматичним scheduler"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Одноразовий запуск з URL з .env"
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Продовжити з checkpoint (пропустити вже оброблені рядки)"
    )
    parser.add_argument(
        "--retry",
        type=int,
        default=0,
        metavar="N",
        help="При помилці записати checkpoint і автоматично перезапустити до N разів з --resume"
    )
    
    args = parser.parse_args()
    
    log = _setup_logging()
    log.info("=" * 60)
    log.info("Запуск скрипта обробки реєстру")
    log.info("=" * 60)
    
    # Визначити skip_rows з checkpoint якщо resume або retry
    skip_rows = 0
    current_date_key = _get_current_date_key()
    
    if args.resume or args.retry:
        # Спочатку перевірити checkpoint для поточної дати
        checkpoint_data = _read_checkpoint_for_date(current_date_key)
        
        if checkpoint_data is None:
            # Перевірити старий формат (current)
            old_checkpoint = _read_checkpoint()
            if old_checkpoint and "current" in old_checkpoint:
                checkpoint_data = old_checkpoint["current"]
        
        if checkpoint_data is not None:
            # Перевірити чи це помилка (для resume) або успіх
            if checkpoint_data.get("error") or checkpoint_data.get("success") is False:
                skip_rows = checkpoint_data.get("last_completed_rows", 0)
                log.info(f"✓ Checkpoint знайдено для {current_date_key}: пропуск {skip_rows:,} рядків")
                log.info(f"  Файл: {checkpoint_data.get('file_path', 'невідомо')}")
                
                # Показати статистику якщо є
                vehicle_stats = checkpoint_data.get('vehicle', {})
                vehicle_no_number_stats = checkpoint_data.get('vehicle_no_number', {})
                if not vehicle_stats and checkpoint_data.get('stats'):
                    old_stats = checkpoint_data.get('stats', {})
                    vehicle_stats = {'new': old_stats.get('vehicle_new', 0), 'updated': old_stats.get('vehicle_updated', 0)}
                    vehicle_no_number_stats = {'added': old_stats.get('vehicle_no_number', 0)}
                
                if vehicle_stats:
                    log.info(f"  Статистика до помилки: vehicle +{vehicle_stats.get('new', 0):,} нових, +{vehicle_stats.get('updated', 0):,} оновлених")
                    if vehicle_no_number_stats.get('added', 0) > 0:
                        log.info(f"  Статистика до помилки: vehicle_no_number +{vehicle_no_number_stats.get('added', 0):,} додано")
                
                if checkpoint_data.get("error"):
                    log.info(f"  Помилка: {checkpoint_data.get('error', 'невідомо')[:200]}...")
            else:
                # Успішна обробка для цієї дати вже була
                # Підтримка нового формату (окремі масиви) та старого (stats)
                vehicle_stats = checkpoint_data.get('vehicle', {})
                vehicle_no_number_stats = checkpoint_data.get('vehicle_no_number', {})
                
                # Якщо старий формат (stats), конвертувати
                if not vehicle_stats and checkpoint_data.get('stats'):
                    old_stats = checkpoint_data.get('stats', {})
                    vehicle_stats = {
                        'new': old_stats.get('vehicle_new', 0),
                        'updated': old_stats.get('vehicle_updated', 0),
                        'skipped': old_stats.get('vehicle_skipped', 0),
                        'total_in_db': old_stats.get('vehicle_total', 0),
                    }
                    vehicle_no_number_stats = {
                        'added': old_stats.get('vehicle_no_number', 0),
                        'total_in_db': old_stats.get('vehicle_no_number_total', 0),
                    }
                
                log.info(f"✓ Для {current_date_key} вже є успішна обробка")
                log.info(f"  Оброблено рядків: {checkpoint_data.get('last_completed_rows', 0):,}")
                log.info(f"  Статистика vehicle:")
                log.info(f"    +{vehicle_stats.get('new', 0):,} нових записів")
                log.info(f"    +{vehicle_stats.get('updated', 0):,} оновлених записів")
                log.info(f"    {vehicle_stats.get('skipped', 0):,} пропущено")
                log.info(f"    Всього в БД: {vehicle_stats.get('total_in_db', 0):,}")
                log.info(f"  Статистика vehicle_no_number:")
                log.info(f"    +{vehicle_no_number_stats.get('added', 0):,} додано без номерів")
                log.info(f"    Всього в БД: {vehicle_no_number_stats.get('total_in_db', 0):,}")
                if not args.retry:
                    log.info("  Запуск не потрібен (вже оброблено успішно)")
                    return
        elif args.resume:
            log.warning("⚠ Checkpoint не знайдено для поточної дати, початок з 0")
    
    if args.url:
        # Ручний запуск з конкретним URL
        log.info(f"Ручний запуск з URL: {args.url}")
        if skip_rows > 0:
            log.info(f"  ⚠ Resume режим: пропуск {skip_rows:,} рядків")
        
        progress: dict[str, int] = {"total_processed": skip_rows}
        for attempt in range(args.retry + 1):
            try:
                process_reestr(
                    args.url,
                    log,
                    skip_rows=skip_rows,
                    remove_checkpoint_on_success=(attempt == args.retry)
                )
                return
            except Exception as e:
                log.error(f"Помилка обробки: {e}", exc_info=True)
                checkpoint_data = _read_checkpoint_for_date(current_date_key)
                if checkpoint_data is None:
                    old_checkpoint = _read_checkpoint()
                    if old_checkpoint and "current" in old_checkpoint:
                        checkpoint_data = old_checkpoint["current"]
                
                if checkpoint_data and (checkpoint_data.get("error") or checkpoint_data.get("success") is False):
                    skip_rows = checkpoint_data.get("last_completed_rows", skip_rows)
                    progress["total_processed"] = skip_rows
                
                if attempt < args.retry:
                    log.info(f"Retry {attempt + 2}/{args.retry + 1}: resume з {skip_rows:,} рядків")
                else:
                    sys.exit(1)
    
    elif args.once:
        # Одноразовий запуск з .env
        url = os.getenv("REESTR_DOWNLOAD_URL")
        if not url:
            log.error("REESTR_DOWNLOAD_URL не встановлено в .env")
            sys.exit(1)
        log.info(f"Одноразовий запуск з URL з .env: {url}")
        if skip_rows > 0:
            log.info(f"  ⚠ Resume режим: пропуск {skip_rows:,} рядків")
        
        progress: dict[str, int] = {"total_processed": skip_rows}
        for attempt in range(args.retry + 1):
            try:
                process_reestr(
                    url,
                    log,
                    skip_rows=skip_rows,
                    remove_checkpoint_on_success=(attempt == args.retry)
                )
                return
            except Exception as e:
                log.error(f"Помилка обробки: {e}", exc_info=True)
                checkpoint_data = _read_checkpoint_for_date(current_date_key)
                if checkpoint_data is None:
                    old_checkpoint = _read_checkpoint()
                    if old_checkpoint and "current" in old_checkpoint:
                        checkpoint_data = old_checkpoint["current"]
                
                if checkpoint_data and (checkpoint_data.get("error") or checkpoint_data.get("success") is False):
                    skip_rows = checkpoint_data.get("last_completed_rows", skip_rows)
                    progress["total_processed"] = skip_rows
                
                if attempt < args.retry:
                    log.info(f"Retry {attempt + 2}/{args.retry + 1}: resume з {skip_rows:,} рядків")
                else:
                    sys.exit(1)
    
    elif args.daemon:
        # Daemon режим з scheduler
        url = os.getenv("REESTR_DOWNLOAD_URL")
        if not url:
            log.error("REESTR_DOWNLOAD_URL не встановлено в .env")
            sys.exit(1)
        
        schedule_day = int(os.getenv("SCHEDULE_DAY", "5"))
        schedule_hour = int(os.getenv("SCHEDULE_HOUR", "2"))
        schedule_minute = int(os.getenv("SCHEDULE_MINUTE", "0"))
        
        log.info(f"Запуск у режимі daemon")
        log.info(f"URL: {url}")
        log.info(f"Розклад: кожного {schedule_day} числа о {schedule_hour:02d}:{schedule_minute:02d}")
        
        # Налаштувати scheduler - перевіряти кожен день о вказаний час
        # Використовуємо UTC для уникнення проблем з часовими поясами в контейнері
        def check_and_run():
            now = datetime.now(timezone.utc)
            if now.day == schedule_day:
                log.info(f"Сьогодні {schedule_day} число (UTC) - запуск обробки")
                run_scheduled_task(log)
            else:
                log.debug(f"Сьогодні {now.day} число (UTC), очікування {schedule_day} числа")
        
        schedule.every().day.at(f"{schedule_hour:02d}:{schedule_minute:02d}").do(check_and_run)
        
        log.info("Scheduler запущено. Очікування наступного запуску...")
        
        # Головний цикл
        try:
            while True:
                schedule.run_pending()
                time.sleep(60)  # Перевіряти кожну хвилину
        except KeyboardInterrupt:
            log.info("Отримано сигнал зупинки. Завершення роботи...")
    
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
