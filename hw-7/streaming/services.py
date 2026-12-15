import json
import os
import time
from pathlib import Path
from urllib.request import Request, urlopen

from confluent_kafka import Producer, TopicPartition

from .common import (
    BOOTSTRAP,
    DECISION_GROUP,
    EXPECTED,
    SINK_GROUP,
    EventLog,
    Messages,
    consumer,
    now,
)
from .storage import AnswerTable


class VacancyProducer:
    def run(self):
        rows = json.loads(Path("/work/batch.json").read_text(encoding="utf-8"))
        producer = Producer(
            {"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "acks": "all"}
        )
        events = EventLog("producer")

        for row in rows:
            payload = {key: row[key] for key in ("vacancy_id", "name", "description")}
            payload["sent_at"] = now()
            producer.produce(
                "vacancies",
                key=str(row["vacancy_id"]),
                value=json.dumps(payload, ensure_ascii=False).encode(),
            )
            if producer.flush(30):
                raise TimeoutError("Vacancy delivery timed out")
            events.write("sent", vacancy_id=row["vacancy_id"], sent_at=payload["sent_at"])

        events.write("producer_finished", count=len(rows))


class DecisionService:
    def run(self):
        source = consumer(DECISION_GROUP)
        output = Producer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "transactional.id": "hw7-decision-transaction",
                "enable.idempotence": True,
                "transaction.timeout.ms": 60000,
            }
        )
        events = EventLog("decision")
        output.init_transactions(60)
        source.subscribe(["vacancies"])
        events.write("decision_started", group=DECISION_GROUP)

        try:
            while True:
                message = source.poll(1)

                if message is None:
                    continue

                row = Messages.decode(message)
                events.write("received", vacancy_id=row["vacancy_id"], offset=message.offset())
                output.begin_transaction()
                started = time.monotonic()
                request = Request(
                    os.environ["BACKEND_URL"],
                    data=json.dumps(row).encode(),
                    headers={"Content-Type": "application/json"},
                )

                try:
                    with urlopen(request, timeout=30) as response:
                        result = json.load(response)

                    answer = {"vacancy_id": row["vacancy_id"], **result, "answered_at": now()}
                    Messages.validate_answer(answer)
                    output.produce(
                        "answers",
                        key=str(row["vacancy_id"]),
                        value=json.dumps(answer, ensure_ascii=False).encode(),
                    )
                    output.send_offsets_to_transaction(
                        [
                            TopicPartition(
                                message.topic(), message.partition(), message.offset() + 1
                            )
                        ],
                        source.consumer_group_metadata(),
                        30,
                    )
                    output.commit_transaction(30)
                except Exception:
                    output.abort_transaction(30)
                    raise

                events.write(
                    "answer_committed",
                    vacancy_id=row["vacancy_id"],
                    offset=message.offset(),
                    next_offset=message.offset() + 1,
                    seconds=time.monotonic() - started,
                )
        finally:
            source.close()


class AnswerSink:
    def run(self):
        table = AnswerTable()
        seen = {row["vacancy_id"] for row in table.rows()}
        source = consumer(SINK_GROUP)
        source.subscribe(["answers"])
        events = EventLog("sink")
        batch = {}
        pending = None
        deadline = time.monotonic() + 5

        try:
            while len(seen) < EXPECTED:
                message = source.poll(0.5)

                if message is not None:
                    row = Messages.decode(message)
                    Messages.validate_answer(row)
                    pending = message

                    if row["vacancy_id"] not in seen:
                        batch[row["vacancy_id"]] = row

                if pending is not None and (len(batch) >= 10 or time.monotonic() >= deadline):
                    if batch:
                        table.append(list(batch.values()))
                        seen.update(batch)

                    source.commit(message=pending, asynchronous=False)
                    events.write(
                        "iceberg_committed",
                        new_rows=len(batch),
                        total_rows=len(seen),
                        answer_offset=pending.offset(),
                    )
                    batch.clear()
                    pending = None
                    deadline = time.monotonic() + 5

            events.write("sink_finished", rows=len(seen))
        finally:
            source.close()
