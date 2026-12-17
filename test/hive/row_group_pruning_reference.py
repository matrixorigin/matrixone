"""Compare Hive Parquet footer pruning with Spark, MO physical plans, and actual S3 GETs."""
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import uuid

import boto3
import pymysql
from pyspark.sql import SparkSession
from partition_pruning_observer import observe_reads


def run(lab):
    cfg = json.loads((lab / "credentials.json").read_text())
    tag = "rowgroups_" + uuid.uuid4().hex[:12]
    prefix = tag + "/batch=one"
    key = prefix + "/data.parquet"
    base = f"s3a://{cfg['bucket']}/{tag}"
    s3 = boto3.client("s3", endpoint_url=cfg["endpoint"], aws_access_key_id=cfg["access_key"],
                      aws_secret_access_key=cfg["secret_key"], region_name="us-east-1")
    spark = (SparkSession.builder.appName("Hive Parquet row group reference")
             .config("spark.hadoop.hive.metastore.uris", "thrift://127.0.0.1:19083")
             .config("spark.ui.enabled", "false").enableHiveSupport().getOrCreate())
    def connect(port):
        return pymysql.connect(host="127.0.0.1", port=port, autocommit=True,
                               user=os.environ.get("MO_USER", "dump"), password=os.environ.get("MO_PASSWORD", "111"),
                               read_timeout=90)
    predicates = {"full": "1=1", "selective": "amount>=32000 AND MOD(amount, 3)=1", "none": "amount<0",
                  "unknown": "amount<0 OR MOD(amount, 3)=1"}
    report = []
    extra_objects = []
    try:
        source = spark.range(0, 32768, numPartitions=1).selectExpr(
            "sha2(CAST(id AS STRING), 256) AS payload", "id AS amount")
        with tempfile.TemporaryDirectory(dir=lab) as tmp:
            dest = Path(tmp) / "table"
            source.write.option("parquet.block.size", "131072").option("compression", "uncompressed").parquet(str(dest))
            file = next(dest.glob("part-*.parquet"))
            jvm = spark._jvm
            footer = jvm.org.apache.parquet.hadoop.ParquetFileReader.readFooter(
                spark._jsc.hadoopConfiguration(), jvm.org.apache.hadoop.fs.Path(str(file)))
            groups = footer.getBlocks().size()
            assert groups >= 4, groups
            size = file.stat().st_size
            s3.upload_file(str(file), cfg["bucket"], key)
        spark.sql(f"CREATE DATABASE {tag} LOCATION :p", args={"p": base})
        spark.sql(f"CREATE EXTERNAL TABLE {tag}.events(payload STRING,amount BIGINT) PARTITIONED BY (batch STRING) "
                  "STORED AS PARQUET LOCATION :p", args={"p":base})
        spark.sql(f"ALTER TABLE {tag}.events ADD PARTITION (batch='one') LOCATION :p", args={"p":base+"/batch=one"})
        reference = {}
        def query(table, predicate):
            return f"SELECT COUNT(*), SUM(LENGTH(payload)) FROM {table} WHERE {predicate}"
        for label, predicate in predicates.items():
            reference[label] = tuple(spark.sql(query(tag+".events",predicate)).first())
        with observe_reads(cfg["endpoint"]) as (endpoint,events):
            with connect(16001) as conn, conn.cursor() as cur:
                cur.execute(f"CREATE DATABASE {tag}")
                cur.execute(f"USE {tag}")
                cur.execute(f"CREATE STAGE {tag}_stage URL=%s CREDENTIALS={{'AWS_KEY_ID'=%s,'AWS_SECRET_KEY'=%s,"
                            "'AWS_REGION'='us-east-1','ENDPOINT'=%s} ENABLE=true",
                            (f"s3://{cfg['bucket']}/{tag}/",cfg["access_key"],cfg["secret_key"],endpoint))
                cur.execute(f"CREATE HIVE CATALOG {tag}_catalog WITH (metastore_uri='thrift://127.0.0.1:19083',"
                            f"storage_stage='{tag}_stage')")
                cur.execute(f"CREATE EXTERNAL TABLE hms FROM HIVE CATALOG {tag}_catalog DATABASE {tag} TABLE events")
                cur.execute("CREATE EXTERNAL TABLE by_path(payload TEXT,amount BIGINT,batch TEXT) URL S3OPTION "
                            "{'endpoint'=%s,'access_key_id'=%s,'secret_access_key'=%s,'bucket'=%s,'region'='us-east-1',"
                            "'filepath'=%s,'format'='parquet','hive_partitioning'='true','hive_partition_columns'='batch'}",
                            (endpoint,cfg["access_key"],cfg["secret_key"],cfg["bucket"],tag))
            for port in (16001,16002):
                with connect(port) as conn, conn.cursor() as cur:
                    cur.execute(f"USE {tag}")
                    for table in ("by_path","hms"):
                        for label,predicate in predicates.items():
                            sql = query(table,predicate)
                            start = len(events)
                            cur.execute("EXPLAIN PHYPLAN ANALYZE "+sql)
                            plan = "\n".join(str(r[0]) for r in cur.fetchall())
                            reads = [e for e in events[start:] if e["method"]=="GET" and e["path"].endswith("/"+key)]
                            def metric(name):
                                return sum(map(int,re.findall(r"\b"+name+r":(\d+)", plan)))
                            selected, skipped = metric("ParquetRowGroups"),metric("ParquetRowGroupsPruned")
                            actual = sum(e["bytes"] for e in reads)
                            result = dict(port=port, table=table, predicate=label, groups=groups, selected=selected,
                                        skipped=skipped, scan_rows=metric("ParquetRowsRead"), reader_bytes=metric("ParquetBytesRead"),
                                        observed_bytes=actual, file_bytes=size, ranges=[e["range"] for e in reads])
                            report.append(result)
                            print("OBSERVED", json.dumps({k:v for k,v in result.items() if k!="ranges"}), flush=True)
                            cur.execute(sql)
                            assert cur.fetchone() == reference[label], (table,label,reference[label])
                            assert selected+skipped == groups, result
                            if label == "selective":
                                assert 0 < selected < groups and 0 < actual < size//2 and all(e["range"] for e in reads),result
                            elif label == "none":
                                assert selected == 0 and 0 < actual < size//3, result
                            else:
                                assert selected == groups and skipped == 0, result
                    print("PASS row group footer pruning CN", port, flush=True)
            # Exceed the per-CN whole-file fanout cap so at least one reader
            # receives the predicate through the remote pipeline codec.
            for i in range(19):
                target = f"{prefix}/fanout-{i}.parquet"
                s3.copy_object(Bucket=cfg["bucket"], Key=target,
                               CopySource={"Bucket":cfg["bucket"], "Key":key})
                extra_objects.append(target)
            for port in (16001,16002):
                with connect(port) as conn, conn.cursor() as cur:
                    sql = query(tag+".hms", predicates["none"])
                    start=len(events)
                    cur.execute("EXPLAIN PHYPLAN ANALYZE "+sql)
                    plan = "\n".join(str(r[0]) for r in cur.fetchall())
                    for addr in ("127.0.0.1:28100","127.0.0.1:28200"):
                        assert "Magic: Remote, addr:"+addr in plan, (port,addr)
                    selected = sum(map(int,re.findall(r"\bParquetRowGroups:(\d+)",plan)))
                    skipped = sum(map(int,re.findall(r"\bParquetRowGroupsPruned:(\d+)",plan)))
                    # The coordinator prints counters for its local operators. The
                    # S3 observer sees every file opened by either CN.
                    assert selected==0 and 0<skipped<=groups*(1+len(extra_objects)), (port,selected,skipped)
                    assert re.findall(r"ParquetRowGroupsSelectedTotal:(\d+)",plan)==["0"], port
                    assert re.findall(r"ParquetRowGroupsPrunedTotal:(\d+)",plan)==[str(groups*(1+len(extra_objects)))], port
                    objects = {"/"+cfg["bucket"]+"/"+obj:0 for obj in [key]+extra_objects}
                    for e in events[start:]:
                        if e["method"]=="GET" and e["path"] in objects:
                            objects[e["path"]] += e["bytes"]
                    footer_bytes = next(r["observed_bytes"] for r in report if r.get("port")==port and
                                        r.get("table")=="hms" and r.get("predicate")=="none")
                    assert all(n==footer_bytes for n in objects.values()), (port,footer_bytes,objects)
                    cur.execute(sql)
                    assert cur.fetchone()==reference["none"]
                    report.append(dict(port=port,table="hms",predicate="distributed_none",
                                       files=1+len(extra_objects),selected=selected,profile_skipped=skipped,
                                       all_file_read_bytes=list(objects.values())))
                    print("PASS distributed scopes on both CNs",port,"observed",len(objects),"footers at",footer_bytes,"bytes",flush=True)
    finally:
        (lab/(tag+"-report.json")).write_text(json.dumps(report,indent=2))
        try:
            with connect(16001) as conn, conn.cursor() as cur:
                cur.execute(f"DROP DATABASE IF EXISTS {tag}")
                cur.execute(f"DROP HIVE CATALOG IF EXISTS {tag}_catalog")
                cur.execute(f"DROP STAGE IF EXISTS {tag}_stage")
        finally:
            spark.sql(f"DROP DATABASE IF EXISTS {tag} CASCADE")
            spark.stop()
            for obj in [key]+extra_objects:
                s3.delete_object(Bucket=cfg["bucket"],Key=obj)


if __name__ == "__main__":
    run(Path(sys.argv[1]).resolve())
