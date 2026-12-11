"""Public HMS catalog enumeration benchmark with passive, delayed LIST observation.

Run using spark-submit --py-files partition_pruning_observer.py FILE LAB.
REQUIRE_CATALOG_CONCURRENCY=1 requires observed bounded parallel listing.
The fixed delay is a workload model, never a synchronization/test oracle.
"""
import json
import os
from pathlib import Path
import sys
import time
import uuid
import boto3
import pymysql
from pyspark.sql import SparkSession
from partition_pruning_observer import observe_reads


def run(lab):
    cfg=json.loads((lab/'credentials.json').read_text())
    tag=uuid.uuid4().hex[:12]; db='batch_'+tag; prefix='batch-'+tag
    count=48; delay=0.025; report={'partitions':count,'delay_seconds':delay,'runs':[]}
    def connect(port):
        return pymysql.connect(host='127.0.0.1',port=port,autocommit=True,
            user=os.environ.get('MO_USER','dump'),password=os.environ.get('MO_PASSWORD','111'),read_timeout=90)
    s3=boto3.client('s3',endpoint_url=cfg['endpoint'],aws_access_key_id=cfg['access_key'],
                    aws_secret_access_key=cfg['secret_key'],region_name='us-east-1')
    spark=(SparkSession.builder.appName('catalog enumeration bounds')
           .config('spark.hadoop.hive.metastore.uris','thrift://127.0.0.1:19083')
           .config('spark.ui.enabled','false').enableHiveSupport().getOrCreate())
    try:
        base=f"s3a://{cfg['bucket']}/{prefix}"
        spark.sql(f'CREATE DATABASE {db} LOCATION :p',args={'p':base})
        spark.sql(f'CREATE EXTERNAL TABLE {db}.events (id INT) PARTITIONED BY (code STRING) STORED AS PARQUET LOCATION :p',args={'p':base+'/table'})
        local=lab/(prefix+'-data')
        spark.sql('SELECT CAST(1 AS INT) AS id').coalesce(1).write.parquet(str(local))
        source=str(next(local.glob('part-*.parquet')))
        jvm=spark._jvm; hc=jvm.org.apache.hadoop.hive.conf.HiveConf()
        hc.set('hive.metastore.uris','thrift://127.0.0.1:19083')
        hms=jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient(hc)
        try:
            template=hms.getTable(db,'events').getSd()
            for i in range(count):
                suffix=f'custom-{i:03d}'
                s3.upload_file(source,cfg['bucket'],f'{prefix}/{suffix}/data.parquet')
                p=jvm.org.apache.hadoop.hive.metastore.api.Partition()
                p.setDbName(db);p.setTableName('events');p.addToValues(str(i))
                sd=template.deepCopy();sd.setLocation(base+'/'+suffix);p.setSd(sd);hms.add_partition(p)
        finally:
            hms.close()
        with observe_reads(cfg['endpoint'],list_delay=delay) as (endpoint,events):
            with connect(16001) as conn,conn.cursor() as cur:
                cur.execute(f'CREATE DATABASE {db}')
                cur.execute(f"CREATE STAGE {db}_stage URL=%s CREDENTIALS={{'AWS_KEY_ID'=%s,'AWS_SECRET_KEY'=%s,'AWS_REGION'='us-east-1','ENDPOINT'=%s}} ENABLE=true",
                            (f"s3://{cfg['bucket']}/{prefix}/",cfg['access_key'],cfg['secret_key'],endpoint))
                cur.execute(f"CREATE HIVE CATALOG {db}_catalog WITH (metastore_uri='thrift://127.0.0.1:19083',storage_stage='{db}_stage')")
                cur.execute(f'CREATE EXTERNAL TABLE {db}.events FROM HIVE CATALOG {db}_catalog DATABASE {db} TABLE events')
            for port in (16001,16002):
                with connect(port) as conn,conn.cursor() as cur:
                    for concurrency in (8,1):
                        cur.execute(f'SET hive_partition_list_concurrency={concurrency}')
                        start=len(events); stamp=time.perf_counter()
                        cur.execute(f'SELECT id,code FROM {db}.events ORDER BY CAST(code AS INT)')
                        rows=cur.fetchall(); elapsed=time.perf_counter()-stamp
                        assert rows==tuple((1,str(i)) for i in range(count)),(port,rows)
                        requests=events[start:]; lists=[e for e in requests if e['prefix'] is not None]
                        objects={e['path'] for e in requests if e['prefix'] is None and e['method']=='GET'}
                        peak=max(e['list_inflight'] for e in lists)
                        assert len(lists)==count and len(objects)==count,(port,len(lists),len(objects))
                        assert 1<=peak<=concurrency,(port,concurrency,peak)
                        if os.environ.get('REQUIRE_CATALOG_CONCURRENCY')=='1' and concurrency>1:
                            assert peak>1,(port,'parallel LIST not observed',peak)
                        report['runs'].append({'port':port,'concurrency':concurrency,'elapsed_seconds':elapsed,
                            'peak_list_inflight':peak,'list_count':len(lists),'objects_opened':len(objects),
                            'get_count':sum(e['method']=='GET' and e['prefix'] is None for e in requests),
                            'requests':requests})
                        print('PASS',port,'concurrency',concurrency,'peak',peak,'LIST',len(lists),
                              'objects',len(objects),'seconds',round(elapsed,3),flush=True)
    finally:
        artifact=lab/(prefix+'-report.json');artifact.write_text(json.dumps(report,indent=2))
        print('ARTIFACT',artifact,flush=True)
        with connect(16001) as conn,conn.cursor() as cur:
            cur.execute(f'DROP DATABASE IF EXISTS {db}')
            cur.execute(f'DROP HIVE CATALOG IF EXISTS {db}_catalog')
            cur.execute(f'DROP STAGE IF EXISTS {db}_stage')
        try:
            spark.sql(f'DROP DATABASE IF EXISTS {db} CASCADE')
            # Only this run's unguessable prefix; retain evidence reports outside it.
            for page in s3.get_paginator('list_objects_v2').paginate(Bucket=cfg['bucket'],Prefix=prefix+'/'):
                keys=[{'Key':item['Key']} for item in page.get('Contents',[])]
                if keys:
                    result=s3.delete_objects(Bucket=cfg['bucket'],Delete={'Objects':keys,'Quiet':True})
                    assert not result.get('Errors'), 'fixture object cleanup failed'
            assert s3.list_objects_v2(Bucket=cfg['bucket'],Prefix=prefix+'/',MaxKeys=1).get('KeyCount',0)==0
            print('PASS isolated HMS/S3 fixture cleanup',flush=True)
        finally:
            spark.stop()

if __name__=='__main__':
    run(Path(sys.argv[1]).resolve())
