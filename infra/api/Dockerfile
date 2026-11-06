FROM python:3.11.14-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app

RUN pip install --no-cache-dir \
      fastapi==0.162.0 \
      pyyaml==6.0.2 \
      trino==0.340.0 \
      uvicorn==0.54.0 \
    && useradd --create-home --uid 10001 api

COPY --chown=api:api src/travel_intelligence /app/src/travel_intelligence

USER api
EXPOSE 8000

CMD ["uvicorn", "travel_intelligence.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
