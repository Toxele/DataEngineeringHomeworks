import json
from datetime import datetime, timezone
from pathlib import Path

from .catalog import LakeCatalog
from .output import Output


class CatalogInspection:
    def run(self):
        lake = LakeCatalog()
        output = Output()
        layers = []
        fields = []

        for name in ("bronze.vacancies", "silver.vacancies", "gold.skills"):
            table = lake.catalog.load_table(name)
            files = list(table.scan().plan_files())
            layers.append(
                {
                    "table": name,
                    "rows": sum(task.file.record_count for task in files),
                    "columns": len(table.schema().fields),
                    "files": len(files),
                    "partition": str(table.spec()),
                    "location": table.location(),
                    "snapshot_id": table.current_snapshot().snapshot_id,
                }
            )
            fields.extend(
                {"table": name, "column": field.name, "type": str(field.field_type)}
                for field in table.schema().fields
            )

        output.csv("layers.csv", layers)
        output.csv("schema.csv", fields)
        gold = lake.catalog.load_table("gold.skills")
        previous_id = gold.refs()["hw3"].snapshot_id
        snapshots = [
            {
                "snapshot_id": snapshot.snapshot_id,
                "parent_id": snapshot.parent_snapshot_id,
                "timestamp": datetime.fromtimestamp(
                    snapshot.timestamp_ms / 1000, timezone.utc
                ).isoformat(),
                "operation": str(snapshot.summary.operation),
                "reference": "hw3"
                if snapshot.snapshot_id == previous_id
                else "main"
                if snapshot.snapshot_id == gold.current_snapshot().snapshot_id
                else "",
            }
            for snapshot in gold.metadata.snapshots
        ]
        output.csv("snapshots.csv", snapshots)
        summary_path = Path("/state/summary.json")
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        summary["snapshots"] = snapshots
        output.summary(summary)
        previous = gold.scan(snapshot_id=gold.refs()["hw3"].snapshot_id).to_arrow().to_pylist()
        current = gold.scan().to_arrow().to_pylist()
        old = {tuple(row["skills"]): row for row in previous}
        new = {tuple(row["skills"]): row for row in current}
        assert old.keys() == new.keys()
        assert all(row["threshold"] == 30 for row in previous)
        assert all(row["threshold"] == 10 for row in current)
        assert all(old[key]["vacancies"] == new[key]["vacancies"] for key in old)
        assert all(old[key]["salary_n"] == new[key]["salary_n"] for key in old)
        assert all(
            new[key]["median_salary"] == old[key]["median_salary"]
            for key in old
            if old[key]["median_salary"] is not None
        )
        changed = [
            key
            for key in old
            if old[key]["median_salary"] is None and new[key]["median_salary"] is not None
        ]
        assert all(10 <= new[key]["salary_n"] < 30 for key in changed)
        output.event(
            "catalog_verified", layers=layers, new_medians=len(changed), tag_preserved=True
        )


if __name__ == "__main__":
    CatalogInspection().run()
