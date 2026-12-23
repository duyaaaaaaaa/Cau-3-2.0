import logging
import os
import sys

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("flink-stock-streaming-job")


def main():
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:29092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "stock_ticks")
    kafka_group_id = os.getenv("KAFKA_GROUP_ID", "flink-stock-ticks-group")
    kafka_startup_mode = os.getenv("KAFKA_STARTUP_MODE", "earliest-offset")
    parallelism = int(os.getenv("FLINK_PARALLELISM", "2"))

    pg_host = os.getenv("POSTGRES_HOST", "postgres")
    pg_port = os.getenv("POSTGRES_PORT", "5432")
    pg_db = os.getenv("POSTGRES_DB", "streaming_db")
    pg_user = os.getenv("POSTGRES_USER", "streaming")
    pg_password = os.getenv("POSTGRES_PASSWORD", "streaming_pass")
    pg_jdbc_url = f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_db}"

    # 1. Initialize Streaming Table Environment
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(parallelism)
    env.enable_checkpointing(10_000)

    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    table_config = t_env.get_config()
    table_config.set("pipeline.name", "Real-Time Stock Multi-Window (1s, 5s, 1m)")
    table_config.set("table.exec.source.idle-timeout", "5 s")
    table_config.set("table.local-time-zone", "UTC")

    # 2. Kafka Source Table with Event Time + 3-second Watermark
    kafka_source_ddl = f"""
        CREATE TABLE kafka_stock_ticks (
            symbol STRING,
            price DOUBLE,
            volume BIGINT,
            `timestamp` STRING,
            event_time AS TO_TIMESTAMP(REPLACE(REPLACE(`timestamp`, 'T', ' '), 'Z', '')),
            WATERMARK FOR event_time AS event_time - INTERVAL '3' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{kafka_topic}',
            'properties.bootstrap.servers' = '{kafka_bootstrap}',
            'properties.group.id' = '{kafka_group_id}',
            'scan.startup.mode' = '{kafka_startup_mode}',
            'format' = 'json',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true'
        )
    """

    # 3. PostgreSQL JDBC Sink Table (Upsert via Primary Key: window_start, window_size, symbol)
    postgres_sink_ddl = f"""
        CREATE TABLE postgres_stock_windows (
            window_start TIMESTAMP(3),
            window_size STRING,
            symbol STRING,
            tick_count BIGINT,
            avg_price DOUBLE,
            min_price DOUBLE,
            max_price DOUBLE,
            total_volume BIGINT,
            PRIMARY KEY (window_start, window_size, symbol) NOT ENFORCED
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{pg_jdbc_url}',
            'table-name' = 'stock_windows',
            'username' = '{pg_user}',
            'password' = '{pg_password}',
            'driver' = 'org.postgresql.Driver',
            'sink.buffer-flush.max-rows' = '1000',
            'sink.buffer-flush.interval' = '1s',
            'sink.max-retries' = '5'
        )
    """

    logger.info(
        "Registering Kafka source table (topic=%s, bootstrap=%s)...",
        kafka_topic,
        kafka_bootstrap,
    )
    t_env.execute_sql(kafka_source_ddl)

    logger.info(
        "Registering PostgreSQL sink table (%s -> stock_windows)...",
        pg_jdbc_url,
    )
    t_env.execute_sql(postgres_sink_ddl)

    # 4. STATEMENT SET running 3 Tumbling Windows simultaneously (1s, 5s, 1m)
    stmt_set = t_env.create_statement_set()

    windows = [
        ("1s", "INTERVAL '1' SECOND"),
        ("5s", "INTERVAL '5' SECOND"),
        ("1m", "INTERVAL '1' MINUTE"),
    ]

    for window_size, interval_sql in windows:
        dml = f"""
            INSERT INTO postgres_stock_windows
            SELECT
                TUMBLE_START(event_time, {interval_sql}) AS window_start,
                CAST('{window_size}' AS STRING) AS window_size,
                symbol,
                COUNT(*) AS tick_count,
                ROUND(AVG(price), 4) AS avg_price,
                ROUND(MIN(price), 4) AS min_price,
                ROUND(MAX(price), 4) AS max_price,
                SUM(volume) AS total_volume
            FROM kafka_stock_ticks
            WHERE event_time IS NOT NULL
              AND symbol IS NOT NULL
              AND price IS NOT NULL
              AND volume IS NOT NULL
            GROUP BY
                TUMBLE(event_time, {interval_sql}),
                symbol
        """
        stmt_set.add_insert_sql(dml)

    logger.info("Submitting Flink STATEMENT SET (1s, 5s, 1m tumbling windows)...")
    table_result = stmt_set.execute()

    job_client = table_result.get_job_client()
    if job_client is not None:
        logger.info("Job submitted successfully! Job ID: %s", job_client.get_job_id())
    else:
        logger.info("Job submitted successfully!")


if __name__ == "__main__":
    main()
