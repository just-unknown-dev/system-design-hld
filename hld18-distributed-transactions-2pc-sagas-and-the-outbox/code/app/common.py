"""What every HLD18 process shares: where the two databases and Kafka are, which room and hour a booking request
asks for, the deposit's size, and the deposits service's rule for declining a card."""
import json
import os
import sys
import zlib
from datetime import datetime, timedelta

BOOKINGS_DB = os.environ.get("BOOKINGS_DB", "postgresql://postgres:hld18-local-only@bookings-db/bookings")
DEPOSITS_DB = os.environ.get("DEPOSITS_DB", "postgresql://postgres:hld18-local-only@deposits-db/deposits")
KAFKA = os.environ.get("KAFKA", "kafka:9092")
DEPOSITS_API = os.environ.get("DEPOSITS_API", "http://deposits:8080")
DEPOSIT_CENTS = 5000                 # the deposit for one booking
DECLINE_EVERY = 10                   # the deposits service declines about 1 card in 10 ...
DECLINE_SEED = os.environ.get("DECLINE_SEED", "18")   # ... chosen by this seed: the same booking, the same answer
FIRST_HOUR = datetime(2027, 1, 4, 8, 0)


def slot(n: int) -> tuple[str, datetime, datetime]:
    """Booking request n asks for one of 100 rooms for one hour; no two requests ask for the same room and hour."""
    start = FIRST_HOUR + timedelta(hours=(n - 1) // 100)
    return f"room-{(n - 1) % 100 + 1:03d}", start, start + timedelta(hours=1)


def declined(booking_id: int) -> bool:
    """The deposits service's stand-in for a card that's refused: about 1 booking in DECLINE_EVERY, fixed by seed."""
    return zlib.crc32(f"{DECLINE_SEED}:{booking_id}".encode()) % DECLINE_EVERY == 0


def booking_event(n: int, room: str, start: datetime) -> tuple[str, dict]:
    """The event the bookings service tells the world about: booking.created, with its own ID."""
    event_id = f"booking.created/{n}"
    return event_id, {"event_id": event_id, "type": "booking.created", "booking_id": n, "room": room,
                      "start": start.isoformat(), "deposit_cents": DEPOSIT_CENTS}


def to_json(payload: dict) -> bytes:
    return json.dumps(payload, separators=(",", ":")).encode()


def producer_config(**extra) -> dict:
    # Wait for Kafka's own "yes" (acks=all) and send at once (linger.ms=0: librdkafka would otherwise wait 5 ms to
    # batch). enable.idempotence: the broker drops a retried send it already has, within one producer's session.
    return {"bootstrap.servers": KAFKA, "acks": "all", "linger.ms": 0, "enable.idempotence": True, **extra}


def say(*parts) -> None:
    """One line for the driver (chaos.py), which reads this process's output."""
    print(*parts, flush=True)
    sys.stdout.flush()
