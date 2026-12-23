"""Publish synthetic Portuguese municipal energy-consumption events to Kafka.

This academic demonstration does not publish official E-REDES measurements.
All generated readings are synthetic and contain no personal identifiers.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Producer


# Municipality identifiers are Portuguese INE-style codes used in the project.
MUNICIPALITIES = (
    ("1106", "Lisboa"),
    ("1312", "Porto"),
    ("0603", "Coimbra"),
)


def parse_args() -> argparse.Namespace:
    """Read and validate the command-line options for this demonstration."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default="localhost:19092", help="Kafka bootstrap server reachable from this machine")
    parser.add_argument("--topic", default="energia-consumo-eventos", help="Existing Kafka topic")
    parser.add_argument("--count", type=int, default=15, help="Number of synthetic events to publish (1–10000)")
    parser.add_argument("--interval", type=float, default=0.2, help="Seconds between published events (>= 0)")
    parser.add_argument("--seed", type=int, default=2026, help="Seed for synthetic consumption values")
    args = parser.parse_args()
    if not 1 <= args.count <= 10000:
        parser.error("--count must be between 1 and 10000")
    if args.interval < 0:
        parser.error("--interval must not be negative")
    return args


def make_event(rng: random.Random, municipality: tuple[str, str], run_id: str) -> dict:
    """Build a synthetic event with an event-time timestamp in UTC."""
    municipality_code, municipality_name = municipality
    return {
        "event_id": str(uuid4()),
        "run_id": run_id,
        "concelho_cod": municipality_code,
        "concelho_nome": municipality_name,
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "consumo_kwh": round(rng.uniform(100.0, 400.0), 3),
        "origem": "simulacao",
        "tipo_evento": "leitura_consumo",
    }


def main() -> int:
    """Publish events, await delivery reports, and fail on delivery errors."""
    args = parse_args()
    rng = random.Random(args.seed)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid4().hex[:8]
    results = {"delivered": 0, "failed": 0}

    def on_delivery(error, message) -> None:
        """Count acknowledged and failed Kafka deliveries."""
        if error is not None:
            results["failed"] += 1
            print(f"DELIVERY ERROR: {error}", file=sys.stderr)
        else:
            results["delivered"] += 1
            print(
                f"DELIVERED topic={message.topic()} partition={message.partition()} "
                f"offset={message.offset()}"
            )

    producer = Producer({
        "bootstrap.servers": args.broker,
        "acks": "all",
        "message.timeout.ms": 15000,
    })
    print(f"START broker={args.broker} topic={args.topic} run_id={run_id} count={args.count}")

    try:
        for number in range(args.count):
            municipality = MUNICIPALITIES[number % len(MUNICIPALITIES)]
            event = make_event(rng, municipality, run_id)
            payload = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            producer.produce(
                args.topic,
                key=event["concelho_cod"].encode("utf-8"),
                value=payload,
                callback=on_delivery,
            )
            producer.poll(0)
            if number + 1 < args.count:
                time.sleep(args.interval)
    except (KeyboardInterrupt, BufferError, Exception) as exc:
        print(f"PRODUCER ERROR: {exc}", file=sys.stderr)
        return 1
    finally:
        remaining = producer.flush(timeout=30)

    print(
        f"SUMMARY requested={args.count} delivered={results['delivered']} "
        f"failed={results['failed']} pending={remaining} run_id={run_id}"
    )
    if results["delivered"] != args.count or results["failed"] or remaining:
        return 1
    print("PRODUCER TEST: SUCCESS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
