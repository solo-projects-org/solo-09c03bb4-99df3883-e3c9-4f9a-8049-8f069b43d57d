FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY data ./data
COPY tools ./tools

ENV SETTLEMENT_DB=/data/settlement.db \
    SAMPLE_CSV=/srv/data/old_warehouse.csv

RUN mkdir -p /data

EXPOSE 8000

# Seed (idempotent) then serve.
CMD ["sh", "-c", "python -m app.seed \"$SAMPLE_CSV\" && exec uvicorn app.main:app --host 0.0.0.0 --port 8000"]
