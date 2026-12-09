import argparse
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .catalog import LakeCatalog
from .comparison import HomeworkComparison
from .gold import GoldLayer
from .output import Output
from .silver import SilverLayer


class Lakehouse:
    def __init__(self):
        self.output = Output()
        self.lake = LakeCatalog()
        self.spark = (
            SparkSession.builder.master("local[2]")
            .appName("hw6-lakehouse")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.ansi.enabled", "false")
            .getOrCreate()
        )
        self.spark.sparkContext.setLogLevel("WARN")

    def run(self, stage):
        if stage in ("bronze", "all"):
            count = self.lake.bronze()
            self.output.event("bronze", rows=count, columns=23, string_columns=23)

        if stage == "bronze":
            return

        fields = [
            "vacancy_id",
            "name",
            "role",
            "area",
            "key_skills",
            "salary_from",
            "salary_to",
            "currency",
            "gross",
            "published_at",
            "snapshot_date",
        ]
        bronze = self.lake.spark_input(self.spark, "bronze.vacancies", fields)
        processor = SilverLayer()
        prepared = processor.prepare(bronze).cache()
        selected = prepared.count()
        silver, checks = processor.checks(prepared)
        silver = silver.cache()
        silver_rows = silver.count()
        gross_rows = silver.filter(F.col("gross") & F.col("salary_net").isNotNull()).count()
        silver_table = self.lake.write_frame("silver.vacancies", silver, monthly=True)
        months = [
            row.asDict()
            for row in silver.groupBy(F.date_format("published_at", "yyyy-MM").alias("month"))
            .count()
            .orderBy("month")
            .collect()
        ]
        self.output.csv(
            "quality.csv", [{"check": name, "violations": count} for name, count in checks.items()]
        )
        self.output.csv("months.csv", months)
        self.output.event(
            "silver",
            selected=selected,
            rows=silver_rows,
            gross_salary_rows=gross_rows,
            checks=checks,
        )
        prepared.unpersist()

        gold = GoldLayer()
        frame30 = gold.calculate(silver, 30).cache()
        table = self.lake.write_frame("gold.skills", frame30)
        if "hw3" not in table.refs():
            table.manage_snapshots().create_tag(
                table.current_snapshot().snapshot_id, "hw3"
            ).commit()
        old_rows = [row.asDict() for row in frame30.collect()]
        comparisons = HomeworkComparison().compare(old_rows)
        self.output.csv("top10.csv", comparisons)
        self.output.event(
            "gold_hw3",
            stacks=len(old_rows),
            frequencies_equal=True,
            legacy_medians_equal=True,
            tag="hw3",
        )
        frame30.unpersist()

        frame10 = gold.calculate(silver, 10)
        table = self.lake.write_frame("gold.skills", frame10)
        previous_id = table.refs()["hw3"].snapshot_id
        old = self.lake.spark_input(self.spark, "gold.skills", snapshot_id=previous_id).cache()
        old = old.withColumnRenamed("median_salary", "previous_median")
        current = self.lake.spark_input(self.spark, "gold.skills").cache()
        version_queries = []

        for label, frame, column in (
            ("hw3", old, "previous_median"),
            ("current", current, "median_salary"),
        ):
            for row in (
                frame.groupBy("stack_size")
                .agg(
                    F.count("*").alias("stacks"),
                    F.count(column).alias("published_medians"),
                    F.first("threshold").alias("threshold"),
                )
                .orderBy("stack_size")
                .collect()
            ):
                version_queries.append({"version": label, **row.asDict()})

        self.output.csv("version_queries.csv", version_queries)
        joined = current.alias("new").join(old.alias("old"), "skills")
        assert current.count() == old.count() == joined.count()
        assert (
            joined.filter(
                (F.col("new.vacancies") != F.col("old.vacancies"))
                | (F.col("new.salary_n") != F.col("old.salary_n"))
            ).count()
            == 0
        )
        assert (
            joined.filter(
                F.col("old.previous_median").isNotNull()
                & ~F.col("old.previous_median").eqNullSafe(F.col("new.median_salary"))
            ).count()
            == 0
        )
        changed = joined.filter(
            F.col("old.previous_median").isNull() & F.col("new.median_salary").isNotNull()
        )
        assert changed.filter(~F.col("new.salary_n").between(10, 29)).count() == 0
        differences = [
            {
                "stack_size": row.stack_size,
                "skills": " + ".join(row.skills),
                "salary_n": row.salary_n,
                "previous_median": None,
                "current_median": row.median_salary,
            }
            for row in changed.select(
                "new.stack_size", "skills", "new.salary_n", "new.median_salary"
            )
            .orderBy("stack_size", F.desc("salary_n"), "skills")
            .limit(15)
            .collect()
        ]
        self.output.csv("version_examples.csv", differences)
        counts = [
            {"stack_size": row.stack_size, "new_medians": row["count"]}
            for row in changed.groupBy("new.stack_size").count().orderBy("stack_size").collect()
        ]
        self.output.csv("version_counts.csv", counts)
        snapshots = [
            {
                "snapshot_id": snapshot.snapshot_id,
                "parent_id": snapshot.parent_snapshot_id,
                "timestamp": datetime.fromtimestamp(
                    snapshot.timestamp_ms / 1000, timezone.utc
                ).isoformat(),
                "operation": str(snapshot.summary.operation),
                "reference": (
                    "hw3"
                    if snapshot.snapshot_id == previous_id
                    else "main"
                    if snapshot.snapshot_id == table.current_snapshot().snapshot_id
                    else ""
                ),
            }
            for snapshot in table.metadata.snapshots
        ]
        self.output.csv("snapshots.csv", snapshots)
        objects = self.lake.inventory()
        self.output.csv("s3-objects.csv", objects)
        partitions = [
            {
                "partition": str(task.file.partition),
                "records": task.file.record_count,
                "file": task.file.file_path,
            }
            for task in silver_table.scan().plan_files()
        ]
        self.output.csv("silver-partitions.csv", partitions)
        summary = {
            "spark_version": self.spark.version,
            "selected_rows": selected,
            "silver_rows": silver_rows,
            "gross_salary_rows": gross_rows,
            "quality": checks,
            "months": months,
            "stacks": len(old_rows),
            "comparisons": comparisons,
            "snapshots": snapshots,
            "new_medians": counts,
            "version_queries": version_queries,
            "examples": differences,
            "old_snapshot": previous_id,
            "current_snapshot": table.current_snapshot().snapshot_id,
            "s3_objects": len(objects),
            "s3_bytes": sum(item["bytes"] for item in objects),
        }
        self.output.summary(summary)
        self.output.event(
            "versions",
            old_snapshot=previous_id,
            current_snapshot=table.current_snapshot().snapshot_id,
            new_medians=counts,
            s3_objects=len(objects),
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=["all", "bronze", "transform"], default="all", nargs="?")
    arguments = parser.parse_args()
    job = Lakehouse()

    try:
        job.run(arguments.stage)
    finally:
        job.spark.stop()


if __name__ == "__main__":
    main()
