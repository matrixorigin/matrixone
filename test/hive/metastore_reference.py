"""Build a fresh, local Hive warehouse and check its catalog semantics with Spark.

Usage: spark-submit --master 'local[2]' metastore_reference.py NEW_DIRECTORY
The directory contains the embedded Derby metastore, Parquet data and oracle.
"""

import json
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession


def write_file(spark, directory, value, filename):
    spark.sql(f"SELECT {value} AS id").coalesce(1).write.parquet(str(directory))
    (part,) = directory.glob("part-*.parquet")
    part.rename(directory / filename)


def main(root):
    root.mkdir(parents=True, exist_ok=False)
    os.chdir(root)
    table = root / "events"
    custom = root / "archive" / "region=wrong"
    spark = (
        SparkSession.builder.appName("Hive catalog reference")
        .config("spark.sql.warehouse.dir", (root / "warehouse").as_uri())
        .config(
            "spark.hadoop.javax.jdo.option.ConnectionURL",
            f"jdbc:derby:{root / 'metastore_db'};create=true",
        )
        .config("spark.sql.hive.manageFilesourcePartitions", "true")
        .config("spark.ui.enabled", "false")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        write_file(spark, custom, 11, "000000_0")
        write_file(spark, table / "region=east", 22, "data.parquet")
        write_file(spark, table / "region=orphan", 33, "data.parquet")
        spark.sql(
            "CREATE EXTERNAL TABLE events (id INT) PARTITIONED BY (region STRING) "
            "STORED AS PARQUET LOCATION :location",
            args={"location": str(table)},
        )
        spark.sql(
            "ALTER TABLE events ADD PARTITION (region='west') LOCATION :location",
            args={"location": str(custom)},
        )
        spark.sql("ALTER TABLE events ADD PARTITION (region='east')")
        queries = {
            "SELECT id, region FROM events ORDER BY id": [[11, "west"], [22, "east"]],
            "SELECT id FROM events WHERE region = 'west'": [[11]],
            "SELECT id FROM events WHERE region = 'orphan'": [],
        }
        for sql, expected in queries.items():
            actual = [list(row) for row in spark.sql(sql).collect()]
            if actual != expected:
                raise ValueError(f"{sql}: expected {expected}, got {actual}")
        (root / "expected.json").write_text(json.dumps(queries, indent=2) + "\n")
        print(f"Validated {len(queries)} catalog queries in {root}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
