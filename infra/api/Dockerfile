FROM python:3.11.14-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app

RUN pip install --no-cache-dir \
      asyncpg==0.32.0 \
      fastapi==0.162.0 \
      pyyaml==6.0.2 \
      trino==0.340.0 \
      uvicorn==0.54.0 \
    && useradd --create-home --uid 10001 api

# Same public versions as the tested Spark/project runtime; CPU inference only.
RUN pip install --no-cache-dir torch==2.12.0 \
      --index-url https://download.pytorch.org/whl/cpu \
    && pip install --no-cache-dir \
      sentence-transformers==3.4.1 transformers==4.41.2 \
      huggingface-hub==0.36.0 safetensors==0.7.0

RUN pip install --no-cache-dir rfc8785==0.1.4

COPY --chown=api:api src/travel_intelligence /app/src/travel_intelligence
COPY configs/models/embedding.yaml /app/configs/models/embedding.yaml
COPY configs/serving/qdrant.yaml /app/configs/serving/qdrant.yaml
COPY configs/serving/business_analytics.json /app/configs/serving/business_analytics.json
COPY configs/serving/five_fact_charts.json /app/configs/serving/five_fact_charts.json
COPY configs/serving/comment_explorer.json /app/configs/serving/comment_explorer.json

USER api
EXPOSE 8000

CMD ["uvicorn", "travel_intelligence.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
