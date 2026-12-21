FROM flink:1.18.1-scala_2.12-java11

USER root

# Install Python 3.10 (default on Ubuntu 22.04 Jammy), wget, and build tools for PyFlink
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        python3 \
        python3-pip \
        python3-dev \
        build-essential \
        wget \
        curl \
        ca-certificates && \
    ln -sf /usr/bin/python3 /usr/bin/python && \
    pip3 install --no-cache-dir --upgrade pip setuptools wheel && \
    pip3 install --no-cache-dir apache-flink==1.18.1 && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Download compatible Flink 1.18 connectors & PostgreSQL JDBC driver into /opt/flink/lib/
RUN wget -nv -4 --tries=5 --timeout=30 --retry-connrefused -P /opt/flink/lib/ \
        https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar && \
    wget -nv -4 --tries=5 --timeout=30 --retry-connrefused -P /opt/flink/lib/ \
        https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.1.2-1.18/flink-connector-jdbc-3.1.2-1.18.jar && \
    wget -nv -4 --tries=5 --timeout=30 --retry-connrefused -P /opt/flink/lib/ \
        https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar && \
    chown -R flink:flink /opt/flink/lib/

RUN mkdir -p /opt/flink/usrlib && chown -R flink:flink /opt/flink/usrlib
COPY --chown=flink:flink job.py /opt/flink/usrlib/job.py

USER flink
