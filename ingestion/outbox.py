import sqlite3
from pathlib import Path

from confluent_kafka import Producer

from .events import Event


class Outbox:
    def __init__(self, path: Path):
        self.connection = sqlite3.connect(path)
        self.connection.execute("PRAGMA journal_mode=WAL")
        with self.connection:
            self.connection.execute("""
                CREATE TABLE IF NOT EXISTS observations (
                    event_id TEXT PRIMARY KEY,
                    event TEXT NOT NULL,
                    raw_response TEXT NOT NULL,
                    delivered INTEGER NOT NULL DEFAULT 0
                )
            """)

    def save(self, event: Event, raw_response: str):
        with self.connection:
            result = self.connection.execute("""
                INSERT INTO observations (event_id, event, raw_response)
                VALUES (?, ?, ?) ON CONFLICT(event_id) DO NOTHING
            """, (event.event_id, event.model_dump_json(), raw_response))
        return result.rowcount == 1

    def pending(self):
        return [
            Event.model_validate_json(value)
            for (value,) in self.connection.execute("""
                SELECT event FROM observations WHERE delivered = 0 ORDER BY rowid
            """)
        ]

    def mark_delivered(self, event_id: str):
        with self.connection:
            self.connection.execute(
                "UPDATE observations SET delivered = 1 WHERE event_id = ?", (event_id,),
            )

    def get(self, event_id: str):
        result = self.connection.execute(
            "SELECT event FROM observations WHERE event_id = ?", (event_id,),
        ).fetchone()
        if result is None:
            raise ValueError(f"no saved event with ID {event_id}")
        return Event.model_validate_json(result[0])


class Publisher:
    def __init__(self, broker: str):
        self.producer = Producer({
            "bootstrap.servers": broker,
            "enable.idempotence": True,
            "acks": "all",
            "message.timeout.ms": 15000,
        })

    def send(self, event: Event):
        report = []

        def delivered(error, message):
            report.append((error, message))

        self.producer.produce(
            "data.raw",
            key=event.entity_id.encode("utf-8"),
            value=event.model_dump_json().encode("utf-8"),
            on_delivery=delivered,
        )
        if self.producer.flush(17) or not report:
            raise TimeoutError("Kafka did not confirm delivery")
        error, message = report[0]
        if error is not None:
            raise RuntimeError(str(error))
        return message.partition(), message.offset()
