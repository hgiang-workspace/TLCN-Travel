FROM apache/spark:3.5.9-scala2.12-java17-python3-ubuntu

USER root

ARG PYTHON_VERSION=3.11.18
ARG PYTHON_SOURCE_SHA256=9120e0a653868f6e3698d36cdd99e5a58903ec9469e448f21d98f7b16d8fa290

ADD https://www.python.org/ftp/python/${PYTHON_VERSION}/Python-${PYTHON_VERSION}.tar.xz /tmp/Python.tar.xz

RUN echo "${PYTHON_SOURCE_SHA256}  /tmp/Python.tar.xz" | sha256sum -c - \
    && apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        build-essential \
        ca-certificates \
        libbz2-dev \
        libffi-dev \
        libgdbm-dev \
        liblzma-dev \
        libncursesw5-dev \
        libreadline-dev \
        libsqlite3-dev \
        libssl-dev \
        tk-dev \
        uuid-dev \
        xz-utils \
        zlib1g-dev \
    && mkdir -p /tmp/python-source \
    && tar -xJf /tmp/Python.tar.xz -C /tmp/python-source --strip-components=1 \
    && cd /tmp/python-source \
    && ./configure \
        --prefix=/opt/python/${PYTHON_VERSION} \
        --enable-shared \
        --with-ensurepip=install \
    && make -j2 \
    && make altinstall \
    && echo "/opt/python/${PYTHON_VERSION}/lib" > /etc/ld.so.conf.d/python311.conf \
    && ldconfig \
    && ln -s /opt/python/${PYTHON_VERSION}/bin/python3.11 /usr/local/bin/python3.11 \
    && ln -s /opt/python/${PYTHON_VERSION}/bin/pip3.11 /usr/local/bin/pip3.11 \
    && /usr/local/bin/python3.11 -m pip install --no-cache-dir --upgrade pip \
    && apt-get purge -y \
        build-essential \
        libbz2-dev \
        libffi-dev \
        libgdbm-dev \
        liblzma-dev \
        libncursesw5-dev \
        libreadline-dev \
        libsqlite3-dev \
        libssl-dev \
        tk-dev \
        uuid-dev \
        xz-utils \
        zlib1g-dev \
    && rm -rf /var/lib/apt/lists/* /tmp/Python.tar.xz /tmp/python-source

ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.12.0/iceberg-spark-runtime-3.5_2.12-1.12.0.jar /tmp/iceberg-spark-runtime.jar
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar /tmp/iceberg-aws-bundle.jar
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.14/postgresql-42.7.14.jar /tmp/postgresql.jar

RUN echo "8dd8c90e54ed1a20f2461309d047a255ee56382eb7c0a46162b27a4936fd86dc  /tmp/iceberg-spark-runtime.jar" | sha256sum -c - \
    && echo "dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957  /tmp/iceberg-aws-bundle.jar" | sha256sum -c - \
    && echo "73914527305a40cce504b0d3d90b23caf565136912d607ae8ae7c5895512332c  /tmp/postgresql.jar" | sha256sum -c - \
    && mv /tmp/iceberg-spark-runtime.jar /opt/spark/jars/ \
    && mv /tmp/iceberg-aws-bundle.jar /opt/spark/jars/ \
    && mv /tmp/postgresql.jar /opt/spark/jars/ \
    && chmod 644 /opt/spark/jars/iceberg-spark-runtime.jar \
    && chmod 644 /opt/spark/jars/iceberg-aws-bundle.jar \
    && chmod 644 /opt/spark/jars/postgresql.jar

# Keep the Spark runtime aligned with the project lockfile for the read-only
# inventory and other Python-side lakehouse utilities.
RUN /usr/local/bin/python3.11 -m pip install --no-cache-dir \
    "fastapi==0.162.0" \
    "huggingface-hub==0.36.0" \
    "minio==7.2.15" \
    "pyarrow==25.0.1" \
    "PyYAML==6.0.2" \
    "rfc8785==0.1.4" \
    "safetensors==0.7.0" \
    "sentence-transformers==3.4.1" \
    "torch==2.12.0" \
    "transformers==4.41.2" \
    "trino==0.340.0" \
    "underthesea==9.5.0" \
    "uvicorn==0.54.0"

ENV HF_HOME=/opt/spark/cache/huggingface \
    SENTENCE_TRANSFORMERS_HOME=/opt/spark/cache/sentence-transformers \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PYSPARK_PYTHON=/usr/local/bin/python3.11 \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3.11

RUN mkdir -p \
        /opt/spark/cache/huggingface \
        /opt/spark/cache/sentence-transformers \
    && chown -R 185:185 /opt/spark/cache

COPY scripts/smoke/spark_iceberg_smoke.py /opt/g01/spark_iceberg_smoke.py
COPY scripts/smoke/spark_python_runtime_preflight.py /opt/g01/spark_python_runtime_preflight.py

USER 185
