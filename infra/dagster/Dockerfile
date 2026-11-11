FROM python:3.11.14-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/opt/dagster/app:/opt/dagster/app/src \
    DAGSTER_HOME=/opt/dagster/home
WORKDIR /opt/dagster/app
COPY infra/dagster/requirements.txt /tmp/dagster-requirements.txt
RUN pip install --no-cache-dir --require-hashes -r /tmp/dagster-requirements.txt \
    && groupadd --gid 185 observation \
    && useradd --create-home --uid 185 --gid observation dagster \
    && mkdir -p /opt/dagster/home/compute_logs \
    && chown -R dagster:observation /opt/dagster/home
COPY src/travel_intelligence ./src/travel_intelligence
COPY orchestration ./orchestration
COPY configs ./configs
COPY infra/dagster/dagster.yaml infra/dagster/workspace.yaml /opt/dagster/home/
COPY infra/dagster/init_metadata.py /opt/dagster/app/init_metadata.py
COPY infra/dagster/init_home.py /opt/dagster/app/init_home.py
COPY infra/dagster/dagster.yaml /opt/dagster/app/infra/dagster/dagster.yaml
COPY tests/unit/test_dagster_m1.py /opt/dagster/app/tests/test_dagster_m1.py
USER dagster
