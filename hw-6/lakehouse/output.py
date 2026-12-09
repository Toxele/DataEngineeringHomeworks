import csv
import json
from datetime import datetime, timezone
from pathlib import Path


class Output:
    def __init__(self):
        self.directory = Path("/results")
        self.directory.mkdir(exist_ok=True)
        Path("/logs").mkdir(exist_ok=True)

    def event(self, name, **values):
        record = {"time": datetime.now(timezone.utc).isoformat(), "event": name, **values}
        line = json.dumps(record, ensure_ascii=False, default=str)
        print(line, flush=True)

        with Path("/logs/events.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(line + "\n")

    def csv(self, name, rows):
        if not rows:
            return

        with (self.directory / name).open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)

    def summary(self, value):
        Path("/state/summary.json").write_text(
            json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
        )
