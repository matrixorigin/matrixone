"""spark-submit with Hive/S3 configuration, boto3 and PyMySQL against a running private lab.

Compare both MO CNs with Spark for every supported physical scalar, three
partition key types, and a date column with mismatched Parquet annotation.
"""
import datetime
import json
from pathlib import Path
import sys
import uuid

import boto3
import pymysql
from pyspark.sql import SparkSession


def run(lab):
    # spark-submit stages this script separately, so keep the MO SQL client
    # setup independent of the launcher's sys.path.
    import os
    def connect(port):
        return pymysql.connect(host="127.0.0.1", port=port, autocommit=True,
                               user=os.environ.get("MO_USER", "dump"),
                               password=os.environ.get("MO_PASSWORD", "111"), read_timeout=90)
    cfg = json.loads((lab / "credentials.json").read_text())
    tag = uuid.uuid4().hex[:12]
    db = "hive_types_" + tag
    stage = db + "_stage"
    catalog = db + "_catalog"
    prefix = "types-" + tag
    base = f"s3a://{cfg['bucket']}/{prefix}"
    data = boto3.client("s3", endpoint_url=cfg["endpoint"], aws_access_key_id=cfg["access_key"],
                        aws_secret_access_key=cfg["secret_key"], region_name="us-east-1")
    spark = (SparkSession.builder.appName("Hive scalar compatibility")
             .config("spark.hadoop.hive.metastore.uris", "thrift://127.0.0.1:19083")
             .config("spark.ui.enabled", "false").enableHiveSupport().getOrCreate())
    fields = ["flag", "i8", "i16", "i32", "i64", "f32", "f64", "label", "day_col"]
    types = ["boolean", "tinyint", "smallint", "int", "bigint", "float", "double", "string", "date"]
    part_fields = ["shard", "day_key", "code"]
    part_types = ["int", "date", "string"]
    day = datetime.date(2024, 2, 29)
    try:
        sql = spark.sql
        sql(f"CREATE DATABASE {db} LOCATION :p", args={"p": base})
        sql(f"USE {db}")
        def put_file(query, name):
            local = lab / (prefix + "-" + name)
            sql(query).coalesce(1).write.parquet(str(local))
            data.upload_file(str(next(local.glob("part-*.parquet"))), cfg["bucket"], f"{prefix}/{name}/000000_0")

        cols = ", ".join(n+" "+t for n,t in zip(fields, types))
        pcols = ", ".join(n+" "+t for n,t in zip(part_fields, part_types))
        source = ["TRUE", "-128", "32767", "-123456", "9007199254740993", "0.125", "-2.75", "'沪-A'", "'2024-02-29'"]
        put_file("SELECT " + ", ".join(f"CAST({v} AS {t}) AS {n}" for v,t,n in zip(source,types,fields)), "batch")
        sql(f"CREATE EXTERNAL TABLE scalars ({cols}) PARTITIONED BY ({pcols}) STORED AS PARQUET LOCATION :p",
            args={"p": base+"/scalars"})
        jvm = spark._jvm
        hc = jvm.org.apache.hadoop.hive.conf.HiveConf()
        hc.set("hive.metastore.uris", "thrift://127.0.0.1:19083")
        hms = jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient(hc)
        try:
            sd = hms.getTable(db, "scalars").getSd().deepCopy()
            sd.setLocation(base+"/batch")
            part = jvm.org.apache.hadoop.hive.metastore.api.Partition()
            part.setDbName(db)
            part.setTableName("scalars")
            part.setSd(sd)
            for value in ["007", "2024-02-29", "01"]:
                part.addToValues(value)
            hms.add_partition(part)
            assert hms.listPartitionNames(db, "scalars", -1).get(0) == "shard=007/day_key=2024-02-29/code=01"
        finally:
            hms.close()
        put_file("SELECT CAST(19782 AS INT) AS day_col", "wrong_annotation")
        sql("CREATE EXTERNAL TABLE wrong_annotation(day_col DATE) STORED AS PARQUET LOCATION :p",
            args={"p":base+"/wrong_annotation"})
        reserved = ("__mo_rowid", "__mo_filepath")
        for column in reserved:
            sql(f"CREATE EXTERNAL TABLE reserved_{column} ({column} INT) STORED AS PARQUET LOCATION :p",
                args={"p": base+"/reserved_"+column})
        where = "shard=7 AND day_key=DATE '2024-02-29' AND code='01'"
        queries = [
            "SELECT "+", ".join(fields+part_fields)+" FROM scalars",
            f"SELECT i8, i16, day_col FROM scalars WHERE {where} AND flag",
            "SELECT shard, COUNT(*), SUM(i32), MAX(i64), SUM(f64) FROM scalars GROUP BY shard",
            "SELECT COUNT(*) FROM scalars WHERE code='1'",
        ]
        expect = [[(True,-128,32767,-123456,9007199254740993,0.125,-2.75,"沪-A",day,7,day,"01")],
                  [(-128,32767,day)], [(7,1,-123456,9007199254740993,-2.75)], [(0,)]]
        reference = [[tuple(r) for r in sql(q).collect()] for q in queries]
        assert reference == expect, (reference,expect)
        with connect(16001) as conn, conn.cursor() as cur:
            cur.execute(f"CREATE DATABASE {db}")
            try:
                cur.execute(f"USE {db}")
                cur.execute(f"CREATE STAGE {stage} URL=%s CREDENTIALS={{'AWS_KEY_ID'=%s,'AWS_SECRET_KEY'=%s,"
                            "'AWS_REGION'='us-east-1','ENDPOINT'=%s} ENABLE=true",
                            (f"s3://{cfg['bucket']}/{prefix}/",cfg["access_key"],cfg["secret_key"],cfg["endpoint"]))
                cur.execute(f"CREATE HIVE CATALOG {catalog} WITH "
                            f"(metastore_uri='thrift://127.0.0.1:19083',storage_stage='{stage}')")
                for column in reserved:
                    table = "reserved_" + column
                    try:
                        cur.execute(f"CREATE EXTERNAL TABLE {table} FROM HIVE CATALOG {catalog} DATABASE {db} TABLE {table}")
                    except pymysql.MySQLError as err:
                        assert "reserved" in str(err).lower() and column in str(err).lower(), err
                    else:
                        raise AssertionError(f"unexpected binding of reserved Hive column {column}")
                print("PASS Hive alias DDL rejected reserved physical column names", *reserved)
                for table in ("scalars","wrong_annotation"):
                    cur.execute(f"CREATE EXTERNAL TABLE {table} FROM HIVE CATALOG {catalog} DATABASE {db} TABLE {table}")
                for port in (16001,16002):
                    with connect(port) as cn, cn.cursor() as reader:
                        reader.execute(f"USE {db}")
                        reader.execute("DESCRIBE scalars")
                        actual = [(r[0],r[1].lower()) for r in reader.fetchall()]
                        mapped = [("text" if t=="string" else t) for t in types+part_types]
                        assert actual == list(zip(fields+part_fields,mapped)), actual
                        for q, rows in zip(queries,reference):
                            reader.execute(q)
                            actual = list(reader.fetchall())
                            assert actual == rows, (port,q,actual,rows)
                        try:
                            reader.execute("SELECT day_col FROM wrong_annotation")
                            reader.fetchall()
                        except pymysql.MySQLError as e:
                            assert "incompatible with the parquet schema" in str(e).lower(), e
                        else:
                            raise AssertionError("raw INT32 incorrectly accepted as Parquet DATE")
                        print(f"PASS CN {port} DESCRIBE, {len(queries)} typed Spark comparisons, rejected raw INT32 as DATE")
            finally:
                cur.execute(f"DROP DATABASE IF EXISTS {db}")
                cur.execute(f"DROP HIVE CATALOG IF EXISTS {catalog}")
                cur.execute(f"DROP STAGE IF EXISTS {stage}")
    finally:
        spark.stop()


if __name__ == "__main__":
    run(Path(sys.argv[1]).resolve())
