# rodrigo9541 · 2026-09-16
# Diario de bordo: testando streaming sem streaming. Monto um DataFrame com uns
# JSONs (um deles quebrado de proposito, outro repetido) e confiro se o parse
# limpa a bagunca e se a receita por minuto fecha. Dorme-se melhor assim.
import pytest
from pyspark.sql import SparkSession

from streaming.transforms import parse_events, revenue_per_minute


@pytest.fixture(scope="session")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .appName("streaming-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield s
    s.stop()


# Raw Kafka `value` payloads: two purchases in the same minute, one in the next,
# a non-purchase, a duplicate event_id, and one line of pure garbage.
RAW_VALUES = [
    '{"event_id":"e1","user_id":"u1","event_type":"purchase","amount":10.0,"ts":"2024-06-01T10:00:05Z"}',
    '{"event_id":"e2","user_id":"u2","event_type":"purchase","amount":5.5,"ts":"2024-06-01T10:00:40Z"}',
    '{"event_id":"e2","user_id":"u2","event_type":"purchase","amount":5.5,"ts":"2024-06-01T10:00:40Z"}',
    '{"event_id":"e3","user_id":"u1","event_type":"view","amount":0.0,"ts":"2024-06-01T10:00:50Z"}',
    '{"event_id":"e4","user_id":"u3","event_type":"purchase","amount":20.0,"ts":"2024-06-01T10:01:10Z"}',
    "not even json",
]


@pytest.fixture
def events(spark):
    raw = spark.createDataFrame([(v,) for v in RAW_VALUES], ["value"])
    return parse_events(raw)


def test_parse_drops_garbage_and_dedupes(events):
    ids = sorted(r.event_id for r in events.collect())
    assert ids == ["e1", "e2", "e3", "e4"]  # garbage dropped, e2 de-duplicated


def test_revenue_per_minute_windows(events):
    # Sort by window so the test doesn't care about the driver's local timezone.
    rows = sorted(revenue_per_minute(events).collect(), key=lambda r: r.window_start)
    assert len(rows) == 2
    first, second = rows
    assert first.revenue == 15.5  # e1 + e2, the view event excluded
    assert first.purchases == 2
    assert first.buyers == 2
    assert second.revenue == 20.0  # e4 in the next minute
