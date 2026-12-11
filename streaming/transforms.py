# rodrigo9541 · 2026-09-14
# Diario de bordo: o cerebro do streaming, mas sem tocar no Kafka de verdade.
# So funcao pura em cima de DataFrame: entra o 'value' cru do Kafka, sai evento
# parseado e agregado. Assim eu testo no notebook local sem subir cluster nenhum.
"""Pure parsing/aggregation for the clickstream, kept free of Kafka and sinks.

The streaming job wires these onto a real Kafka source; the tests feed them a
plain DataFrame. Same functions, so what passes the test is what runs in prod.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Shape of the JSON the producer puts on the topic.
EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("user_id", T.StringType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("amount", T.DoubleType()),
        T.StructField("ts", T.StringType()),
    ]
)


def parse_events(raw: DataFrame) -> DataFrame:
    """Turn Kafka's raw `value` bytes into typed, de-duplicated events.

    A malformed message gives all-null fields via from_json, so we drop rows with
    no event_id instead of letting the whole micro-batch blow up.
    """
    return (
        raw.select(F.col("value").cast("string").alias("json"))
        .select(F.from_json("json", EVENT_SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.to_timestamp("ts"))
        .filter(F.col("event_id").isNotNull())
        .dropDuplicates(["event_id"])
    )


def revenue_per_minute(events: DataFrame) -> DataFrame:
    """Tumbling 1-minute revenue from purchases. This is what Power BI reads."""
    return (
        events.filter(F.col("event_type") == "purchase")
        .groupBy(F.window("event_time", "1 minute").alias("w"))
        .agg(
            F.round(F.sum("amount"), 2).alias("revenue"),
            F.count("*").alias("purchases"),
            F.countDistinct("user_id").alias("buyers"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "revenue",
            "purchases",
            "buyers",
        )
    )
