import csv
import json
from pathlib import Path

import pyarrow as pa
from lakehouse.catalog import LakeCatalog
from pyiceberg.expressions import In
from pyiceberg.types import StringType

from .common import EXPECTED, TABLE, EventLog


class AnswerTable:
    SCHEMA = pa.schema(
        [
            ("vacancy_id", pa.int64()),
            ("grade", pa.string()),
            ("work_format", pa.string()),
            ("model", pa.string()),
            ("answered_at", pa.string()),
        ]
    )

    def __init__(self):
        self.lake = LakeCatalog()
        self.catalog = self.lake.catalog

    def create(self):
        if not self.catalog.table_exists(TABLE):
            self.catalog.create_table(TABLE, schema=self.SCHEMA)

    def rows(self):
        return self.catalog.load_table(TABLE).scan().to_arrow().to_pylist()

    def append(self, rows):
        self.catalog.load_table(TABLE).append(pa.Table.from_pylist(rows, schema=self.SCHEMA))


class BatchPreparation:
    def __init__(self):
        self.answers = AnswerTable()
        self.events = EventLog("prepare")

    def run(self):
        catalog = self.answers.catalog
        silver = catalog.load_table("silver.vacancies")

        if "description" not in silver.schema().column_names:
            frame = silver.scan().to_arrow()
            identifiers = frame.column("vacancy_id").to_pylist()
            bronze = catalog.load_table("bronze.vacancies")
            descriptions = (
                bronze.scan(row_filter=In("vacancy_id", [str(value) for value in identifiers]))
                .select("vacancy_id", "description")
                .to_arrow()
                .to_pylist()
            )
            by_id = {int(row["vacancy_id"]): row["description"] for row in descriptions}
            assert set(identifiers) == by_id.keys()
            frame = frame.append_column(
                "description",
                pa.array([by_id[value] for value in identifiers], type=pa.large_string()),
            )
            silver.update_schema().add_column("description", StringType()).commit()
            silver = catalog.load_table("silver.vacancies")
            silver.overwrite(frame)
            self.events.write(
                "silver_enriched", rows=len(frame), description_source="bronze.vacancies"
            )

        silver = catalog.load_table("silver.vacancies")
        rows = (
            silver.scan()
            .select("vacancy_id", "published_at", "name", "description")
            .to_arrow()
            .to_pylist()
        )
        rows.sort(key=lambda row: (row["published_at"], row["vacancy_id"]), reverse=True)
        seen = set()
        selected = []

        for row in rows:
            description = row["description"] or ""

            if description in seen:
                continue

            seen.add(description)
            selected.append({**row, "description": description})

            if len(selected) == EXPECTED:
                break

        assert len(selected) == EXPECTED
        Path("/work/batch.json").write_text(
            json.dumps(selected, ensure_ascii=False, default=str), encoding="utf-8"
        )
        with Path("/results/selection.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(
                stream,
                fieldnames=["rank", "vacancy_id", "published_at", "name", "description_characters"],
            )
            writer.writeheader()
            writer.writerows(
                {
                    "rank": index,
                    **{key: row[key] for key in ("vacancy_id", "published_at", "name")},
                    "description_characters": len(row["description"]),
                }
                for index, row in enumerate(selected, 1)
            )

        self.answers.create()
        assert not self.answers.rows(), "Answer table already contains a previous run"
        self.events.write(
            "batch_selected",
            silver_rows=len(rows),
            selected=len(selected),
            unique_descriptions=len({row["description"] for row in selected}),
            source_snapshot=silver.current_snapshot().snapshot_id,
        )
