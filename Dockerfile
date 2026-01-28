FROM python:3.11-slim

# Встановити робочу директорію
WORKDIR /app

# Встановити системні залежності (для psycopg2 та інших)
RUN apt-get update && apt-get install -y \
    gcc \
    postgresql-client \
    && rm -rf /var/lib/apt/lists/*

# Копіювати файл залежностей
COPY requirements.txt .

# Встановити Python залежності
RUN pip install --no-cache-dir -r requirements.txt

# Копіювати скрипти
COPY main_script/ ./main_script/

# Створити директорію для тимчасових файлів та логів
RUN mkdir -p /app/tmp /app/logs

# Встановити змінні середовища за замовчуванням
ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    TZ=UTC

# Точка входу - запуск скрипта в режимі daemon
CMD ["python", "main_script/download_and_process_reestr.py", "--daemon"]
