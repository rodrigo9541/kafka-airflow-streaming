# Kafka -> Spark Streaming -> Airflow -> Power BI

![CI](https://github.com/rodrigo9541/kafka-airflow-streaming/actions/workflows/ci.yml/badge.svg)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-Structured%20Streaming-E25A1C?logo=apachespark&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-watchdog%20%2B%20rollup-017CEE?logo=apacheairflow&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-DAX%20model-F2C811?logo=powerbi&logoColor=black)

A real-time clickstream pipeline: events are produced to **Kafka**, aggregated into per-minute revenue by a **Spark Structured Streaming** job (exactly-once into Delta with checkpoints + watermark), supervised and rolled up daily by **Airflow**, and visualized live in **Power BI**. The streaming logic is pure functions, tested on a local Spark with no Kafka required.

## Architecture

```mermaid
flowchart LR
    prod[produce_events.py<br/>fake clickstream] -->|produce| topic[(Kafka topic<br/>events)]
    topic -->|readStream| spark[Spark Structured Streaming<br/>parse + 1-min windows]
    spark -->|append + checkpoint| delta[(Delta<br/>revenue_per_minute)]
    delta --> pbi[Power BI<br/>live dashboard]
    air[Airflow DAG<br/>hourly] -.consumer-lag check.-> topic
    air -.daily rollup.-> delta
```

## What's here

| Part | File | Notes |
|---|---|---|
| Producer | `producer/produce_events.py` | Emits fake view/cart/purchase events to a topic |
| Streaming logic | `streaming/transforms.py` | **Pure** parse + 1-minute revenue windows (unit-tested) |
| Streaming job | `streaming/spark_streaming.py` | Kafka source -> transforms -> Delta sink, 10-min watermark |
| Orchestration | `airflow/dags/streaming_pipeline_dag.py` | Hourly consumer-lag watchdog + daily rollup |
| Infra | `docker-compose.yml` | Kafka (KRaft, no Zookeeper) + Spark, one command |
| BI | `powerbi/measures.dax`, `powerbi/README.md` | DAX measures + semantic model for the live dashboard |
| Tests | `tests/test_transforms.py` | Local Spark, no Kafka - asserts parsing, de-dup and windowing |

## Why it's built this way

- **Streaming logic is pure and tested.** Parsing and windowing take a DataFrame and return a DataFrame, so `tests/` exercises the exact code the Kafka job runs - including a malformed message and a duplicate `event_id`.
- **Restart-safe and late-data-safe.** The job checkpoints to Delta (no duplicates on restart) and uses a 10-minute watermark so late events still land in the right minute while state is bounded.
- **Airflow supervises, it doesn't stream.** The stream runs 24/7; Airflow is the watchdog (consumer-lag alert) and the daily batch rollup - the right split of responsibilities.
- **KRaft, not Zookeeper.** One less moving part in local dev.

## Run it locally

```bash
docker compose up -d                              # Kafka + Spark
python -m producer.produce_events --rate 20       # start the event firehose
PYTHONPATH=. pytest -q                             # test the streaming logic
```
