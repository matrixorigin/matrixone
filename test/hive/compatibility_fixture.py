"""spark-submit with the same S3 jars as s3_reference.py, then pass LAB as argument."""
import json
from pathlib import Path
import sys
import uuid

import boto3
from pyspark.sql import SparkSession


def prepare(lab):
    cfg = json.loads((lab / "credentials.json").read_text())
    tag = uuid.uuid4().hex[:12]
    db = "hive_compat_" + tag
    prefix = "compat-" + tag
    bucket = cfg["bucket"]
    root = f"s3a://{bucket}/{prefix}"
    data = boto3.client("s3", endpoint_url=cfg["endpoint"], aws_access_key_id=cfg["access_key"],
                        aws_secret_access_key=cfg["secret_key"], region_name="us-east-1")
    spark = (SparkSession.builder.appName("Hive compatibility reference")
             .config("spark.hadoop.hive.metastore.uris", "thrift://127.0.0.1:19083")
             .config("spark.ui.enabled", "false").enableHiveSupport().getOrCreate())
    try:
        sql = spark.sql
        sql(f"CREATE DATABASE {db} LOCATION :path", args={"path": root})
        sql(f"USE {db}")
        for part, query in [
            ("a", "SELECT 1 AS id, 'already present' AS extra"),
            ("b", "SELECT 2 AS id"),
        ]:
            local = lab / (prefix + "-" + part)
            sql(query).coalesce(1).write.parquet(str(local))
            data.upload_file(str(next(local.glob("part-*.parquet"))), bucket,
                             f"{prefix}/evolved/region={part}/000000_0")
        sql("CREATE EXTERNAL TABLE evolved(id INT) PARTITIONED BY (region STRING) "
            "STORED AS PARQUET LOCATION :path", args={"path": root + "/evolved"})
        sql("ALTER TABLE evolved ADD PARTITION (region='a') PARTITION (region='b')")
        sql("ALTER TABLE evolved ADD COLUMNS (extra STRING)")
        query = "SELECT id,region,extra FROM evolved ORDER BY id"
        expected = [[1, "a", "already present"], [2, "b", None]]
        for mode in ("true", "false"):
            spark.conf.set("spark.sql.hive.convertMetastoreParquet", mode)
            spark.catalog.refreshTable("evolved")
            assert [list(r) for r in sql(query).collect()] == expected
        # Confirm that Hive did not cascade the new column into the registered SDs.
        jvm = spark._jvm
        hc = jvm.org.apache.hadoop.hive.conf.HiveConf()
        hc.set("hive.metastore.uris", "thrift://127.0.0.1:19083")
        hms = jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient(hc)
        try:
            assert hms.getPartition(db, "evolved", "region=a").getSd().getCols().size() == 1
            sql("CREATE EXTERNAL TABLE bad_text (id INT) STORED AS TEXTFILE LOCATION :path",
                args={"path": root + "/text"})
            acid = hms.getTable(db, "bad_text").deepCopy()
            acid.setTableName("bad_acid")
            acid.setTableType("MANAGED_TABLE")
            acid.getParameters().clear()
            acid.putToParameters("transactional", "true")
            acid.getSd().setLocation(root + "/acid")
            acid.getSd().setNumBuckets(2)
            acid.getSd().addToBucketCols("id")
            acid.getSd().setInputFormat("org.apache.hadoop.hive.ql.io.orc.OrcInputFormat")
            acid.getSd().setOutputFormat("org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat")
            acid.getSd().getSerdeInfo().setSerializationLib("org.apache.hadoop.hive.ql.io.orc.OrcSerde")
            hms.createTable(acid)
        finally:
            hms.close()
        sql("CREATE EXTERNAL TABLE beyond(id INT) PARTITIONED BY (region STRING) STORED AS PARQUET "
            "LOCATION :path", args={"path": root + "/restricted"})
        sql("ALTER TABLE beyond ADD PARTITION (region='east') LOCATION :path",
            args={"path": f"s3a://{bucket}/outside-{tag}"})
        for name in ("empty_dir", "empty_file", "zero_bytes", "wrong_type", "bad_file", "vanish"):
            sql(f"CREATE EXTERNAL TABLE {name} (id INT) STORED AS PARQUET LOCATION :path",
                args={"path": root + "/" + name})
        for name, query in [("wrong_type", "SELECT 'changed' AS id"),
                            ("empty_file", "SELECT 3 AS id WHERE false")]:
            local = lab / (prefix + "-" + name)
            sql(query).coalesce(1).write.parquet(str(local))
            data.upload_file(str(next(local.glob("part-*.parquet"))), bucket, f"{prefix}/{name}/data")
        assert sql("SELECT COUNT(*) FROM empty_file").first()[0] == 0
        data.put_object(Bucket=bucket, Key=f"{prefix}/zero_bytes/data", Body=b"")
        data.put_object(Bucket=bucket, Key=f"{prefix}/bad_file/data", Body=b"not a parquet file")
        data.upload_file(str(next((lab / (prefix + "-b")).glob("part-*.parquet"))), bucket,
                         f"{prefix}/vanish/data")
        (lab / "hive-compat-oracle.json").write_text(json.dumps(
            dict(db=db, prefix=prefix, expected=expected, outside=f"outside-{tag}")))
        print("PASS two Spark readers, evolved table SD and stale partition SD")
    finally:
        spark.stop()


if __name__ == "__main__":
    prepare(Path(sys.argv[1]).resolve())
