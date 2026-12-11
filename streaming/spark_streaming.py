# rodrigo9541 · 2026-09-18
# Diario de bordo: aqui o Spark finalmente encosta no Kafka. Le o topico, usa as
# funcoes puras do transforms.py e escreve em Delta com checkpoint (pra sobreviver
# a um restart sem perder nem duplicar). O resto da logica eu ja testei, entao aqui
# e so encanamento. Watermark de 10min pra aguentar evento atrasado sem estourar.
"""Spark Structured Streaming job: Kafka -> parse -> 1-min revenue -> Delta sink.

    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \\
        streaming/spark_streaming.py --bootstrap localhost:9092 --topic events
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from streaming.transforms import parse_events, revenue_per_minute


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("clickstream-revenue")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def run(bootstrap: str, topic: str, sink: str, checkpoint: str) -> None:
    spark = build_spark()

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
    )

    # 10-minute watermark: late events still land in their window, very late ones
    # are dropped instead of keeping state forever.
    events = parse_events(raw).withWatermark("event_time", "10 minutes")
    revenue = revenue_per_minute(events)

    query = (
        revenue.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .option("path", sink)
        .trigger(processingTime="30 seconds")
        .start()
    )
    query.awaitTermination()


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Kafka -> Delta streaming revenue")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="events")
    p.add_argument("--sink", default="/data/revenue_per_minute")
    p.add_argument("--checkpoint", default="/data/_checkpoints/revenue")
    args = p.parse_args(argv)
    run(args.bootstrap, args.topic, args.sink, args.checkpoint)


if __name__ == "__main__":
    main()
