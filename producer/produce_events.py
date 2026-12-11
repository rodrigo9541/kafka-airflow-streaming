# rodrigo9541 · 2026-09-12
# Diario de bordo: o gerador de eventos falsos pra eu ter o que streamar enquanto
# desenvolvo (nao vou ficar esperando usuario real as 2 da manha, ne?). Manda uns
# purchase e uns view pro topico. Simples, mas quebra um galho enorme nos testes.
"""Tiny Kafka producer that emits fake clickstream events to a topic.

    python -m producer.produce_events --bootstrap localhost:9092 --topic events --rate 20
"""

from __future__ import annotations

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

EVENT_TYPES = ["view", "view", "view", "add_to_cart", "purchase"]  # purchases are rarer


def make_event() -> dict:
    etype = random.choice(EVENT_TYPES)
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": f"u{random.randint(1, 500)}",
        "event_type": etype,
        "amount": round(random.uniform(5, 250), 2) if etype == "purchase" else 0.0,
        "ts": datetime.now(timezone.utc).isoformat(),
    }


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Produce fake events to Kafka")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="events")
    p.add_argument("--rate", type=int, default=10, help="events per second")
    p.add_argument("--seconds", type=int, default=0, help="0 = run forever")
    args = p.parse_args(argv)

    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": args.bootstrap})
    start = time.time()
    sent = 0
    while args.seconds == 0 or time.time() - start < args.seconds:
        evt = make_event()
        producer.produce(args.topic, key=evt["user_id"], value=json.dumps(evt))
        producer.poll(0)
        sent += 1
        if sent % 100 == 0:
            producer.flush()
        time.sleep(1 / max(args.rate, 1))
    producer.flush()
    print(f"sent {sent} events")


if __name__ == "__main__":
    main()
