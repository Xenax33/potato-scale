# Benchmark client: Python with the two official database drivers, versions pinned.
# Built automatically by bench.sh (image potato-001-bench).
FROM python:3.13-slim
RUN pip install --no-cache-dir "psycopg[binary]==3.2.9" "pymongo==4.13.2"
WORKDIR /app
COPY params.py run.py /app/
