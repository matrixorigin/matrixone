"""Measure actual Parquet optional-index reads through MO SQL and a passive S3 observer."""
import json
import os
import re
from pathlib import Path
import statistics
import sys
import tempfile
import time
import uuid

import boto3
import pymysql
from pyspark.sql import SparkSession
from partition_pruning_observer import observe_reads


def run(lab, baseline):
    cfg=json.loads((lab/"credentials.json").read_text())
    tag="idx_"+uuid.uuid4().hex[:10]
    s3=boto3.client("s3",endpoint_url=cfg["endpoint"],aws_access_key_id=cfg["access_key"],
                    aws_secret_access_key=cfg["secret_key"],region_name="us-east-1")
    spark=(SparkSession.builder.appName("Hive Parquet index oracle")
           .config("spark.hadoop.hive.metastore.uris","thrift://127.0.0.1:19083")
           .config("spark.ui.enabled","false").enableHiveSupport().getOrCreate())
    jvm=spark._jvm
    def conn(port):
        return pymysql.connect(host="127.0.0.1",port=port,user=os.environ.get("MO_USER","dump"),
                                password=os.environ.get("MO_PASSWORD","111"),autocommit=True,read_timeout=90)
    report=[]
    objects=[]
    specs=[]
    base=f"s3a://{cfg['bucket']}/{tag}"
    try:
        with tempfile.TemporaryDirectory(dir=lab) as tmp:
            datasets = (("ordered", "id*4"), ("unordered", "(id*97 % 32768)*2"), ("unindexed", "id*4"),
                        ("nullable", "CASE WHEN id>=2048 AND id<30720 AND MOD(id,7)<>0 THEN id*4 END"))
            for name,keyexpr in datasets:
                payload = "sha2(CAST(id AS STRING), 256)"
                if name == "nullable":
                    payload = f"CASE WHEN MOD(id,3)<>0 THEN {payload} END"
                df=spark.range(32768,numPartitions=1).selectExpr(payload+" AS payload",keyexpr+" AS amount")
                out=Path(tmp)/name
                writer=(df.write.option("parquet.block.size","16777216").option("parquet.page.size","8192")
                        .option("parquet.page.row.count.limit","768").option("parquet.enable.dictionary","false")
                        .option("compression","uncompressed"))
                if name=="unordered":
                    writer=(writer.option("parquet.bloom.filter.enabled#amount","true")
                            .option("parquet.bloom.filter.expected.ndv#amount","32768"))
                if name=="unindexed":
                    writer=writer.option("parquet.column.statistics.enabled","false")
                writer.parquet(str(out))
                file=next(out.glob("part-*.parquet"))
                reader=jvm.org.apache.parquet.hadoop.ParquetFileReader.open(
                    spark._jsc.hadoopConfiguration(),jvm.org.apache.hadoop.fs.Path(str(file)))
                try:
                    groups=reader.getFooter().getBlocks()
                    assert groups.size()==1
                    cols=groups.get(0).getColumns()
                    col=cols.get(1)
                    assert col.getPath().toDotString()=="amount"
                    ci=reader.readColumnIndex(col)
                    if name=="unindexed":
                        assert ci is None and reader.readBloomFilter(col) is None
                    else:
                        assert ci is not None and ci.getMinValues().size()>4
                    offset=reader.readOffsetIndex(col)
                    payload_offsets=reader.readOffsetIndex(cols.get(0))
                    assert offset.getPageCount()!=payload_offsets.getPageCount()
                    if name=="ordered":
                        last=ci.getMaxValues().get(ci.getMaxValues().size()//2)
                        gap=last.order(jvm.java.nio.ByteOrder.LITTLE_ENDIAN).getLong(0)+1
                        specs.extend([(name,"page_gap","=",gap),(name,"page_partial","<",2000)])
                    elif name=="unordered":
                        bloom=reader.readBloomFilter(col)
                        assert bloom is not None
                        specs.extend([(name,"bloom_miss","=",201),(name,"bloom_hit","=",200)])
                    elif name=="unindexed":
                        specs.append((name,"missing_index","<",2000))
                    else:
                        flags = list(ci.getNullPages())
                        counts = list(ci.getNullCounts())
                        assert any(flags) and any(not flag and n > 0 for flag,n in zip(flags,counts))
                        print("NULL PAGE FIXTURE", sum(flags), "all-null pages and",
                              sum(not flag and n > 0 for flag,n in zip(flags,counts)), "mixed pages", flush=True)
                    print("FIXTURE",name,"size",file.stat().st_size,"pages",offset.getPageCount(),
                          "payload pages",payload_offsets.getPageCount(),flush=True)
                finally:
                    reader.close()
                key=f"{tag}/{name}/batch=one/data.parquet"
                s3.upload_file(str(file),cfg["bucket"],key)
                objects.append(key)
                df.createOrReplaceTempView(name)
        spark.sql(f"CREATE DATABASE {tag} LOCATION :p",args={"p":base})
        for name,_ in datasets:
            spark.sql(f"CREATE EXTERNAL TABLE {tag}.{name} (payload STRING,amount BIGINT) PARTITIONED BY (batch STRING) "
                      "STORED AS PARQUET LOCATION :p",args={"p":base+"/"+name})
            spark.sql(f"ALTER TABLE {tag}.{name} ADD PARTITION (batch='one') LOCATION :p",
                      args={"p":base+"/"+name+"/batch=one"})
        # Compare every value with Spark. The first predicate includes rows
        # with a NULL payload while the predicate column spans mixed and
        # all-NULL pages. The second checks all NULL-key rows separately.
        nullable_predicates = ("amount < 12000", "amount IS NULL")
        nullable_rows = {}
        for pred in nullable_predicates:
            rows = spark.sql("SELECT amount,payload FROM nullable WHERE "+pred+" ORDER BY amount,payload").collect()
            nullable_rows[pred] = tuple(tuple(row) for row in rows)
            assert any(row[1] is None for row in rows) and any(row[1] is not None for row in rows)
        with observe_reads(cfg["endpoint"]) as (ep,events):
            with conn(16001) as c,c.cursor() as cur:
                cur.execute("CREATE DATABASE "+tag)
                cur.execute("USE "+tag)
                cur.execute(f"CREATE STAGE {tag}_stage URL=%s CREDENTIALS={{'AWS_KEY_ID'=%s,'AWS_SECRET_KEY'=%s,"
                            "'AWS_REGION'='us-east-1','ENDPOINT'=%s} ENABLE=true",
                            (f"s3://{cfg['bucket']}/{tag}/",cfg["access_key"],cfg["secret_key"],ep))
                cur.execute(f"CREATE HIVE CATALOG {tag}_catalog WITH (metastore_uri='thrift://127.0.0.1:19083',"
                            f"storage_stage='{tag}_stage')")
                for name,_ in datasets:
                    cur.execute(f"CREATE EXTERNAL TABLE hms_{name} FROM HIVE CATALOG {tag}_catalog DATABASE {tag} TABLE {name}")
                    cur.execute(f"CREATE EXTERNAL TABLE {name} (payload TEXT,amount BIGINT,batch TEXT) URL S3OPTION "
                                "{'endpoint'=%s,'access_key_id'=%s,'secret_access_key'=%s,'bucket'=%s,'region'='us-east-1',"
                                "'filepath'=%s,'format'='parquet','hive_partitioning'='true','hive_partition_columns'='batch'}",
                                (ep,cfg["access_key"],cfg["secret_key"],cfg["bucket"],tag+"/"+name))
            for port in (16001,16002):
                with conn(port) as c,c.cursor() as cur:
                    cur.execute("USE "+tag)
                    for name,labcase,op,target,source in [(*spec,src) for spec in specs for src in ("path","hms")]:
                        formatted=f"SELECT COUNT(*), SUM(LENGTH(payload)), SUM(ASCII(payload)) FROM {{table}} WHERE {{col}} {op} {target}"
                        expect=tuple(spark.sql(formatted.format(col="amount",table=name)).first())
                        for mode,expr in (("hint","amount"),("control","MOD(amount,1000000007)")):
                            sql=formatted.format(col=expr,table=name if source=="path" else "hms_"+name)
                            elapsed=[]
                            amounts=[]
                            requests=[]
                            for i in range(3):
                                start=len(events)
                                t=time.monotonic()
                                cur.execute(sql)
                                res=cur.fetchone()
                                elapsed.append(round((time.monotonic()-t)*1000,2))
                                assert res==expect,(port,labcase,sql,expect,res)
                                rs=[e for e in events[start:] if e["method"]=="GET" and e["path"].endswith("data.parquet")]
                                amounts.append(sum(e["bytes"] for e in rs))
                                requests.append(len(rs))
                            metrics=dict(port=port,source=source,case=labcase,variant=mode,bytes=statistics.median(amounts),
                                        gets=statistics.median(requests),ms=statistics.median(elapsed),samples=elapsed)
                            cur.execute("EXPLAIN PHYPLAN ANALYZE "+sql)
                            plan="\n".join(str(r[0]) for r in cur.fetchall())
                            for k in ("ParquetBloomGroupsPruned","ParquetPageIndexGroupsPruned","ParquetPageIndexRowsSkipped"):
                                metrics[k]=sum(map(int,re.findall(r"\b"+k+r":(\d+)",plan)))
                            if not baseline and mode=="hint":
                                if labcase=="page_gap": assert metrics["ParquetPageIndexGroupsPruned"]==1,metrics
                                if labcase=="bloom_miss": assert metrics["ParquetBloomGroupsPruned"]==1,metrics
                                if labcase=="page_partial": assert metrics["ParquetPageIndexRowsSkipped"]>20000,metrics
                                if labcase=="missing_index": assert all(metrics[k]==0 for k in metrics if k.startswith("Parquet")),metrics
                            report.append(metrics)
                            print("MEASURE",json.dumps(metrics),flush=True)
                        if not baseline and labcase in ("page_gap","page_partial","bloom_miss"):
                            assert report[-2]["bytes"]<report[-1]["bytes"]*0.4,(labcase,report[-2:])
                    for source in ("path","hms"):
                        table = "nullable" if source == "path" else "hms_nullable"
                        for pred in nullable_predicates:
                            sql = f"SELECT amount,payload FROM {table} WHERE {pred} ORDER BY amount,payload"
                            cur.execute(sql)
                            actual = cur.fetchall()
                            assert actual == nullable_rows[pred], (port,source,pred,len(actual),len(nullable_rows[pred]))
                            cur.execute("EXPLAIN PHYPLAN ANALYZE "+sql)
                            plan = "\n".join(str(r[0]) for r in cur.fetchall())
                            skipped = sum(map(int,re.findall(r"\bParquetPageIndexRowsSkipped:(\d+)",plan)))
                            if not baseline and pred == nullable_predicates[0]:
                                assert skipped > 20000, (port,source,pred,skipped)
                            evidence = dict(port=port,source=source,case="nullable_rows",predicate=pred,
                                            rows=len(actual),ParquetPageIndexRowsSkipped=skipped)
                            report.append(evidence)
                            print("NULL ORACLE",json.dumps(evidence),flush=True)
    finally:
        path=lab/(tag+"-report.json")
        path.write_text(json.dumps(report,indent=2));print("ARTIFACT",path,flush=True)
        try:
            with conn(16001) as c,c.cursor() as cur:
                cur.execute("DROP DATABASE IF EXISTS "+tag)
                cur.execute(f"DROP HIVE CATALOG IF EXISTS {tag}_catalog")
                cur.execute(f"DROP STAGE IF EXISTS {tag}_stage")
        finally:
            for key in objects:
                s3.delete_object(Bucket=cfg["bucket"],Key=key)
            spark.sql(f"DROP DATABASE IF EXISTS {tag} CASCADE")
            spark.stop()


if __name__=="__main__":
    run(Path(sys.argv[1]),"--baseline" in sys.argv)
