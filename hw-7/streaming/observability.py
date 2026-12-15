import csv
import json
import time
from collections import Counter
from datetime import datetime
from pathlib import Path
from statistics import mean

from confluent_kafka import KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from .common import BOOTSTRAP, DECISION_GROUP, EXPECTED, TABLE, EventLog, Messages, consumer, now
from .storage import AnswerTable


class Topics:
    def run(self):
        admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
        existing = admin.list_topics(timeout=20).topics
        missing = [
            NewTopic(name, num_partitions=1, replication_factor=1)
            for name in ("vacancies", "answers")
            if name not in existing
        ]

        if missing:
            for future in admin.create_topics(missing).values():
                future.result()

        EventLog("topics").write("topics_ready", topics=["vacancies", "answers"], partitions=1)


class Metrics:
    def run(self):
        storage = AnswerTable()
        probe = consumer(DECISION_GROUP)
        partition = TopicPartition("vacancies", 0)
        started = time.monotonic()
        events = EventLog("metrics")
        path = Path("/results/metrics.csv")
        previous_id = None
        count = 0

        try:
            with path.open("w", encoding="utf-8", newline="") as stream:
                writer = csv.DictWriter(
                    stream,
                    fieldnames=[
                        "time",
                        "elapsed_seconds",
                        "sent",
                        "decision_committed",
                        "kafka_lag",
                        "iceberg_rows",
                        "pipeline_lag",
                    ],
                )
                writer.writeheader()

                while True:
                    _, high = probe.get_watermark_offsets(partition, timeout=10, cached=False)
                    try:
                        offset = probe.committed([partition], timeout=10)[0].offset
                    except KafkaException as error:
                        if error.args[0].code() not in (
                            KafkaError.NOT_COORDINATOR,
                            KafkaError.COORDINATOR_NOT_AVAILABLE,
                            KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
                        ):
                            raise

                        events.write("coordinator_retry", reason=str(error))
                        time.sleep(1)
                        continue
                    committed = max(offset, 0)
                    table = storage.catalog.load_table(TABLE)
                    snapshot = table.current_snapshot()

                    if snapshot is not None and snapshot.snapshot_id != previous_id:
                        count = table.scan().to_arrow().num_rows
                        previous_id = snapshot.snapshot_id

                    row = {
                        "time": now(),
                        "elapsed_seconds": round(time.monotonic() - started, 3),
                        "sent": high,
                        "decision_committed": committed,
                        "kafka_lag": high - committed,
                        "iceberg_rows": count,
                        "pipeline_lag": high - count,
                    }
                    writer.writerow(row)
                    stream.flush()
                    temporary = Path("/work/progress.tmp")
                    temporary.write_text(json.dumps(row), encoding="utf-8")
                    temporary.replace("/work/progress.json")

                    if count == EXPECTED and high == EXPECTED and committed == EXPECTED:
                        events.write("metrics_finished", **row)
                        break

                    time.sleep(2)
        finally:
            probe.close()


class Verification:
    def run(self):
        storage = AnswerTable()
        rows = sorted(storage.rows(), key=lambda row: row["vacancy_id"])
        batch = json.loads(Path("/work/batch.json").read_text(encoding="utf-8"))
        expected = {row["vacancy_id"] for row in batch}
        identifiers = [row["vacancy_id"] for row in rows]
        assert len(rows) == len(expected) == EXPECTED
        assert set(identifiers) == expected and len(set(identifiers)) == EXPECTED
        assert len({row["description"] for row in batch}) == EXPECTED
        assert batch == sorted(
            batch, key=lambda row: (row["published_at"], row["vacancy_id"]), reverse=True
        )
        silver = storage.catalog.load_table("silver.vacancies")
        source = (
            silver.scan().select("vacancy_id", "published_at", "description").to_arrow().to_pylist()
        )
        source.sort(key=lambda row: (row["published_at"], row["vacancy_id"]), reverse=True)
        first_by_description = {}

        for row in source:
            first_by_description.setdefault(row["description"], row["vacancy_id"])

        assert [row["vacancy_id"] for row in batch] == list(first_by_description.values())[
            :EXPECTED
        ]

        for row in rows:
            Messages.validate_answer(row)

        with Path("/results/answers.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=[field.name for field in storage.SCHEMA])
            writer.writeheader()
            writer.writerows(rows)

        with Path("/results/distribution.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=["field", "value", "count"])
            writer.writeheader()

            for field in ("grade", "work_format"):
                writer.writerows(
                    {"field": field, "value": key, "count": count}
                    for key, count in sorted(Counter(row[field] for row in rows).items())
                )

        sent_events = [
            json.loads(line)
            for line in Path("/logs/producer.jsonl").read_text(encoding="utf-8").splitlines()
        ]
        sent = [row for row in sent_events if row["event"] == "sent"]
        start = min(datetime.fromisoformat(row["sent_at"]) for row in sent)
        sink_events = [
            json.loads(line)
            for line in Path("/logs/sink.jsonl").read_text(encoding="utf-8").splitlines()
        ]
        finish = datetime.fromisoformat(
            next(row["time"] for row in sink_events if row["event"] == "sink_finished")
        )
        wall_seconds = (finish - start).total_seconds()
        pause = json.loads(Path("/work/restart.json").read_text(encoding="utf-8"))
        decisions = [
            json.loads(line)
            for line in Path("/logs/decision.jsonl").read_text(encoding="utf-8").splitlines()
        ]
        starts = [
            index for index, row in enumerate(decisions) if row["event"] == "decision_started"
        ]
        assert len(starts) == 2
        first_resumed = next(
            row for row in decisions[starts[-1] + 1 :] if row["event"] == "received"
        )
        assert first_resumed["offset"] == pause["before"]["decision_committed"]
        committed = [row for row in decisions if row["event"] == "answer_committed"]
        assert len(committed) == EXPECTED
        assert sorted(row["offset"] for row in committed) == list(range(EXPECTED))
        paused_seconds = pause["stopped_seconds"]
        summary = {
            "rows": len(rows),
            "missing": 0,
            "duplicates": 0,
            "source": "silver.vacancies",
            "table": TABLE,
            "wall_seconds": wall_seconds,
            "pause_seconds": paused_seconds,
            "overall_per_minute": EXPECTED * 60 / wall_seconds,
            "active_per_minute": EXPECTED * 60 / (wall_seconds - paused_seconds),
            "grade": dict(Counter(row["grade"] for row in rows)),
            "work_format": dict(Counter(row["work_format"] for row in rows)),
            "model": rows[0]["model"],
            "delay_seconds": 1.2,
            "resume_offset": first_resumed["offset"],
            "saved_offset": pause["before"]["decision_committed"],
            "decision_per_minute": 60 / mean(row["seconds"] for row in committed),
            "selection_matches_silver": True,
        }
        with Path("/results/checks.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(["check", "value"])
            writer.writerows(
                (key, value) for key, value in summary.items() if not isinstance(value, dict)
            )
        with Path("/results/events.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=["service", "time", "event", "details"])
            writer.writeheader()

            for path in sorted(Path("/logs").glob("*.jsonl")):
                for line in path.read_text(encoding="utf-8").splitlines():
                    record = json.loads(line)
                    timestamp = record.pop("time")
                    event = record.pop("event")
                    writer.writerow(
                        {
                            "service": path.stem,
                            "time": timestamp,
                            "event": event,
                            "details": json.dumps(record, ensure_ascii=False),
                        }
                    )

        Path("/work/summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        EventLog("verify").write("verified", **summary)
