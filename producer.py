"""Generate reproducible FastFood.ma order events for batch or Kafka processing."""

import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path


CITIES = {
    "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811),
    "Tanger": (35.7595, -5.8340),
}
CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger"]


def make_restaurants():
    rng = random.Random(42)
    restaurants = []
    for city, (latitude, longitude) in CITIES.items():
        for _ in range(50):
            number = len(restaurants) + 1
            category = rng.choice(CATEGORIES)
            restaurants.append({
                "restaurant_id": f"R-{number:03d}",
                "name": f"{category.title()} {city} {number}",
                "city": city,
                "category": category,
                "latitude": round(latitude + rng.uniform(-0.04, 0.04), 6),
                "longitude": round(longitude + rng.uniform(-0.04, 0.04), 6),
            })
    return restaurants


def order_events(rng, restaurants, start, live=False):
    order_number = 0
    while True:
        order_number += 1
        restaurant = rng.choice(restaurants)
        city = restaurant["city"]
        now = datetime.now(timezone.utc) if live else start + timedelta(seconds=order_number * 5)
        order = {
            "order_id": f"ORD-{order_number:07d}" if not live else f"ORD-{int(start.timestamp())}-{order_number:07d}",
            "restaurant_id": restaurant["restaurant_id"],
            "customer_id": f"C-{rng.randint(1, 10000):05d}",
            "city": city,
            "amount_mad": round(rng.uniform(25, 250), 2),
            "items_count": rng.randint(1, 6),
            "distance_km": round(rng.uniform(0.5, 12), 1),
            "courier_id": f"L-{city[:3].upper()}-{rng.randint(1, 40):02d}",
        }
        statuses = ["CREATED", "CANCELLED"] if rng.random() < 0.08 else ["CREATED", "PICKED_UP", "DELIVERED"]
        for index, status in enumerate(statuses):
            timestamp = now - timedelta(seconds=(len(statuses) - index - 1) * 60)
            if rng.random() < 0.05:
                timestamp -= timedelta(seconds=rng.randint(601, 900))
            event = {**order, "status": status, "event_time": timestamp.isoformat().replace("+00:00", "Z")}
            yield event
            if rng.random() < 0.02:
                yield dict(event)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["file", "kafka"], required=True)
    parser.add_argument("--n", type=int, default=50000, help="Number of events in file mode")
    parser.add_argument("--rate", type=float, default=20, help="Events per second in Kafka mode")
    parser.add_argument("--bootstrap-server", default="kafka:29092")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output-dir", type=Path, default=Path("data"))
    args = parser.parse_args()
    if args.n <= 0 or args.rate <= 0:
        parser.error("--n and --rate must be positive")

    args.output_dir.mkdir(parents=True, exist_ok=True)
    restaurants = make_restaurants()
    reference_path = args.output_dir / "restaurants.json"
    with reference_path.open("w", encoding="utf-8") as output:
        for restaurant in restaurants:
            output.write(json.dumps(restaurant, ensure_ascii=False) + "\n")

    rng = random.Random(args.seed)
    start = datetime(2026, 11, 15, 9, tzinfo=timezone.utc) if args.mode == "file" else datetime.now(timezone.utc)
    events = order_events(rng, restaurants, start, live=args.mode == "kafka")
    if args.mode == "file":
        from itertools import islice

        path = args.output_dir / "orders_history.jsonl"
        with path.open("w", encoding="utf-8") as output:
            for event in islice(events, args.n):
                output.write(json.dumps(event, ensure_ascii=False) + "\n")
        print(f"Generated {args.n} events and {len(restaurants)} restaurants in {args.output_dir}")
    else:
        from kafka import KafkaProducer

        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap_server,
            key_serializer=lambda key: key.encode("utf-8"),
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            acks="all",
        )
        print(f"Publishing {args.rate:g} events/s to orders. Press Ctrl+C to stop.")
        try:
            for event in events:
                producer.send("orders", key=event["order_id"], value=event).get(timeout=30)
                time.sleep(1 / args.rate)
        except KeyboardInterrupt:
            pass
        finally:
            producer.close()


if __name__ == "__main__":
    main()
