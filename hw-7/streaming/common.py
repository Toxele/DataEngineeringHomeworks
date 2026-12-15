import json
import os
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
DECISION_GROUP = "hw7-decision"
SINK_GROUP = "hw7-sink"
TABLE = "gold.streaming_answers"
EXPECTED = 150


def now():
    return datetime.now(timezone.utc).isoformat()


def consumer(group):
    return Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": group,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            "isolation.level": "read_committed",
            "session.timeout.ms": 10000,
        }
    )


class EventLog:
    def __init__(self, service):
        self.path = Path("/logs") / f"{service}.jsonl"
        self.path.parent.mkdir(exist_ok=True)

    def write(self, event, **values):
        row = {"time": now(), "event": event, **values}
        line = json.dumps(row, ensure_ascii=False, default=str)
        print(line, flush=True)

        with self.path.open("a", encoding="utf-8") as stream:
            stream.write(line + "\n")


class Messages:
    GRADES = {"junior", "middle", "senior", "lead", "unknown"}
    FORMATS = {"офис", "гибрид", "удалённо", "не указано"}
    ANSWER_FIELDS = {"vacancy_id", "grade", "work_format", "model", "answered_at"}

    @classmethod
    def validate_answer(cls, row):
        if set(row) != cls.ANSWER_FIELDS:
            raise ValueError("Invalid answer fields")

        if type(row["vacancy_id"]) is not int or row["vacancy_id"] <= 0:
            raise ValueError("Invalid vacancy identifier")

        if row["grade"] not in cls.GRADES or row["work_format"] not in cls.FORMATS:
            raise ValueError("Invalid grade or work format")

        if not row["model"] or datetime.fromisoformat(row["answered_at"]).tzinfo is None:
            raise ValueError("Invalid model or timestamp")

    @staticmethod
    def decode(message):
        if message.error():
            raise RuntimeError(str(message.error()))

        return json.loads(message.value())
