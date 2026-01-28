-- Таблиці vehicle та vehicle_no_number (схема public). Відкрити скрипт у контексті БД (cars тощо).
-- DBeaver: ПКМ по БД → SQL Editor → New SQL Script. Виконати весь скрипт (Execute / Ctrl+Alt+Enter).
-- Перестворити з нуля: спочатку виконати DROP нижче, потім блок DO $$.

DROP TABLE IF EXISTS public.vehicle_no_number;
DROP TABLE IF EXISTS public.vehicle;

DO $$
BEGIN
  CREATE TABLE IF NOT EXISTS public.vehicle (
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
  );

  CREATE INDEX IF NOT EXISTS idx_vehicle_plate ON public.vehicle (plate);
  CREATE INDEX IF NOT EXISTS idx_vehicle_vin   ON public.vehicle (vin);
  CREATE INDEX IF NOT EXISTS idx_vehicle_d_reg ON public.vehicle (d_reg);

  -- Записи без номера (plate) — звичайно з VIN; id — автоінкремент
  CREATE TABLE IF NOT EXISTS public.vehicle_no_number (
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
  );

  CREATE INDEX IF NOT EXISTS idx_vehicle_no_number_vin   ON public.vehicle_no_number (vin);
  CREATE INDEX IF NOT EXISTS idx_vehicle_no_number_d_reg ON public.vehicle_no_number (d_reg);
END $$;
