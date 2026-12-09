import csv
import json
import os
from itertools import islice
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.transforms import MonthTransform


class LakeCatalog:
    def __init__(self):
        self.root = Path("/state")
        self.root.mkdir(exist_ok=True)
        self.catalog = SqlCatalog(
            "homework",
            uri="sqlite:////state/catalog.db",
            warehouse="s3://hw6-lake/warehouse",
            **{
                "s3.endpoint": os.environ["S3_ENDPOINT"],
                "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
                "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
                "s3.region": "us-east-1",
                "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            },
        )
        self.s3 = boto3.client(
            "s3",
            endpoint_url=os.environ["S3_ENDPOINT"],
            region_name="us-east-1",
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        )
        buckets = {item["Name"] for item in self.s3.list_buckets()["Buckets"]}

        if "hw6-lake" not in buckets:
            self.s3.create_bucket(Bucket="hw6-lake")

        for namespace in ("bronze", "silver", "gold"):
            self.catalog.create_namespace_if_not_exists(namespace)

    def bronze(self):
        with Path("/input/vacancies.csv").open(encoding="utf-8", newline="") as stream:
            reader = csv.DictReader(stream)
            schema = pa.schema([pa.field(name, pa.string()) for name in reader.fieldnames])
            table = self.catalog.create_table("bronze.vacancies", schema=schema)
            count = 0

            while rows := list(islice(reader, 16000)):
                table.append(pa.Table.from_pylist(rows, schema=schema))
                count += len(rows)
                print(json.dumps({"event": "bronze_append", "rows": count}), flush=True)

        return count

    def spark_input(self, spark, name, columns=None, snapshot_id=None):
        table = self.catalog.load_table(name)
        scan = table.scan(snapshot_id=snapshot_id)

        if columns:
            scan = scan.select(*columns)

        version = snapshot_id or table.current_snapshot().snapshot_id
        path = self.root / f"{name.replace('.', '-')}-{version}.parquet"
        pq.write_table(scan.to_arrow(), path)

        return spark.read.parquet(str(path))

    def write_frame(self, name, frame, monthly=False):
        path = self.root / (name.replace(".", "-") + "-output")
        frame.coalesce(2).write.mode("overwrite").parquet(str(path))
        files = sorted(path.glob("part-*.parquet"))
        arrow = pa.concat_tables([pq.read_table(file) for file in files])

        if self.catalog.table_exists(name):
            table = self.catalog.load_table(name)
            table.overwrite(arrow)
        else:
            table = self.catalog.create_table(name, schema=arrow.schema)

            if monthly:
                table.update_spec().add_field(
                    "published_at", MonthTransform(), "published_month"
                ).commit()

            table.append(arrow)

        return table

    def inventory(self):
        objects = []

        for page in self.s3.get_paginator("list_objects_v2").paginate(Bucket="hw6-lake"):
            objects.extend(
                {"key": item["Key"], "bytes": item["Size"]} for item in page.get("Contents", [])
            )

        return objects
