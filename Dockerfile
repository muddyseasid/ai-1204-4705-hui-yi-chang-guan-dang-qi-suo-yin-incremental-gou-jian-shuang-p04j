FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    VENUE_INDEX_HOST=0.0.0.0 \
    VENUE_INDEX_PORT=8000 \
    VENUE_INDEX_DB=/app/data/venue_slots.sqlite3 \
    VENUE_INDEX_POLICY=/app/configs/venue_policy.json

WORKDIR /app

COPY configs/ ./configs/
COPY sample_data/ ./sample_data/
COPY src/ ./src/
COPY tests ./tests
COPY docs/ ./docs/
COPY README.md pyproject.toml requirements.txt ./

RUN mkdir -p /app/data

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 \
    CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3)"

CMD ["python3", "-m", "venue_slot_index.server"]
