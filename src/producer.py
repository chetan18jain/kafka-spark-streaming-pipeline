"""Synthetic event producer: clickstream + order events to Kafka.

Events are plain JSON on one topic so the streaming job has a single,
stable schema to parse. Run a local broker first (docker compose up).

Two producer details that are easy to get silently wrong:

* Key = ``user_id``. Kafka only guarantees order *within a partition*,
  and the default partitioner hashes the key -- so keying by user
  puts every event for one user on one partition, in send order.
  Sending with no key (the old code) round-robins a user's click ->
  cart -> order across partitions, and no downstream job can then
  reconstruct that user's sequence from offsets.
* ``send()`` is asynchronous. It returns a future and reports
  delivery failure only through that future / an error callback --
  ``acks="all"`` alone does not surface anything. The old code
  ignored the future, so a broker outage mid-run still printed
  "Done: N events" for events that never landed. Failures are now
  collected via callback and the run exits non-zero if any event
  was not acknowledged.

Usage: python src/producer.py --bootstrap localhost:9092 --events 200
"""
import argparse, json, random, time, uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

PAGES = ["/home", "/products", "/products/P100", "/cart", "/checkout", "/search"]
PRODUCTS = ["P100", "P101", "P102", "P103", "P104", "P105"]

def make_event(rng: random.Random) -> dict:
    kind = rng.choices(["click", "order"], weights=[8, 2])[0]
    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": kind,
        "user_id": f"U{rng.randint(1, 500):04d}",
        "event_time": datetime.now(timezone.utc).isoformat(),
    }
    if kind == "click":
        event["page"] = rng.choice(PAGES)
    else:
        event["product_id"] = rng.choice(PRODUCTS)
        event["quantity"] = rng.randint(1, 3)
        event["amount"] = round(rng.uniform(500, 16000), 2)
    return event

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="events.raw")
    parser.add_argument("--events", type=int, default=200)
    parser.add_argument("--interval", type=float, default=0.1,
                        help="seconds between events")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )
    failures = []

    def on_error(exc, event_id):
        failures.append((event_id, exc))

    rng = random.Random(7)
    try:
        for i in range(args.events):
            event = make_event(rng)
            # Key by user_id: same key -> same partition -> that
            # user's events stay in send order (see module docstring).
            future = producer.send(args.topic, key=event["user_id"],
                                   value=event)
            future.add_errback(on_error, event["event_id"])
            if i % 50 == 0:
                print(f"sent {i} events")
            time.sleep(args.interval)
        # flush() blocks until queued sends are acknowledged or have
        # failed, so the failure list is complete before we judge.
        producer.flush()
    finally:
        producer.close()
    if failures:
        for event_id, exc in failures[:10]:
            print(f"FAILED {event_id}: {exc}")
        raise SystemExit(
            f"{len(failures)} of {args.events} events were not "
            f"acknowledged by the broker")
    print(f"Done: {args.events} events -> topic {args.topic}")

if __name__ == "__main__":
    main()
