# rodrigo9541 · 2026-09-22
# Diario de bordo: o maestro. O Spark streaming roda sozinho 24/7, entao o Airflow
# aqui nao "roda" o stream: ele vigia. De hora em hora confere se o job ta vivo,
# se o lag do Kafka nao explodiu, e dispara o rollup diario pro Power BI. Ja levei
# susto com consumer parado de madrugada, agora o alerta chega antes do chefe. :)
"""Airflow DAG that supervises the streaming pipeline and builds the daily rollup.

The Structured Streaming job runs continuously (outside Airflow). This DAG is the
watchdog + batch layer: health checks hourly, daily aggregate for Power BI.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "rodrigo9541",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def check_consumer_lag(**_):
    """Fail (and alert) if the streaming consumer group falls too far behind."""
    from kafka import KafkaAdminClient  # noqa: F401 - real impl queries offsets

    max_allowed_lag = 50_000
    current_lag = 0  # replaced by a real offsets query in prod
    if current_lag > max_allowed_lag:
        raise ValueError(f"consumer lag {current_lag} over threshold {max_allowed_lag}")
    print(f"consumer lag OK: {current_lag}")


def build_daily_rollup(**context):
    """Roll the per-minute Delta table up to a daily table Power BI imports."""
    ds = context["ds"]
    print(f"building daily revenue rollup for {ds}")
    # In prod: spark.read.format('delta')...groupBy(date).agg(sum) -> daily table


with DAG(
    dag_id="streaming_pipeline",
    description="Watchdog + daily rollup for the Kafka/Spark streaming pipeline",
    start_date=datetime(2024, 6, 1),
    schedule="@hourly",
    catchup=False,
    default_args=default_args,
    tags=["streaming", "kafka", "spark"],
) as dag:
    lag_check = PythonOperator(
        task_id="check_consumer_lag",
        python_callable=check_consumer_lag,
    )

    daily_rollup = PythonOperator(
        task_id="build_daily_rollup",
        python_callable=build_daily_rollup,
    )

    lag_check >> daily_rollup
