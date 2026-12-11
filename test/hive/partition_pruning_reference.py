"""Public SQL partition-pruning oracle. Run via spark-submit FILE LAB_ROOT.

Creates isolated path/HMS mappings and an ordinary MO table oracle. Saves
EXPLAIN ANALYZE and query timestamps for correlation with passive S3 logs.
No optimization assumptions enter the result oracle. Set REQUIRE_PARTITION_PRUNING=1
to additionally enforce exact LIST/open counts (off for M1 baseline).
"""
import datetime
import json
import os
from pathlib import Path
import sys
import time
import uuid
from urllib.parse import quote

import boto3
import pymysql
from pyspark.sql import SparkSession
from partition_pruning_observer import observe_reads


def run(lab):
    cfg = json.loads((lab / 'credentials.json').read_text())
    tag = uuid.uuid4().hex[:12]
    db = 'prune_' + tag
    prefix = 'prune-' + tag
    base = f"s3a://{cfg['bucket']}/{prefix}"
    artifact = lab / (prefix + '-report.json')
    report = {'database': db, 'prefix': prefix, 'queries': []}
    observer = observe_reads(cfg['endpoint'])
    observed_endpoint, events = observer.__enter__()
    def connect(port):
        return pymysql.connect(host='127.0.0.1', port=port, autocommit=True,
            user=os.environ.get('MO_USER', 'dump'), password=os.environ.get('MO_PASSWORD', '111'), read_timeout=90)
    s3 = boto3.client('s3', endpoint_url=cfg['endpoint'], aws_access_key_id=cfg['access_key'],
                     aws_secret_access_key=cfg['secret_key'], region_name='us-east-1')
    spark = (SparkSession.builder.appName('independent partition pruning oracle')
             .config('spark.hadoop.hive.metastore.uris', 'thrift://127.0.0.1:19083')
             .config('spark.ui.enabled', 'false').enableHiveSupport().getOrCreate())
    rows = [(1, '01', '2024-02-28'), (2, '1', '2024-02-29'),
            (3, 'east', '2024-03-01'), (4, 'EAST', '2024-03-02'),
            (5, 'east ', '2024-03-03'), (6, None, '2024-03-04')]
    require_pruning = os.environ.get('REQUIRE_PARTITION_PRUNING') == '1'
    pruning_failures = []
    predicates = ["code='01'", "code='1'", "code='east'", "code='EAST'", "code='east '",
                  'code IS NULL', "day_key=DATE '2024-02-29'",
                  "day_key>=DATE '2024-02-29' AND day_key<DATE '2024-03-03'",
                  "day_key IN (DATE '2024-02-28',DATE '2024-03-03')",
                  "code IN ('01','east')", "code='absent' OR id=4",
                  "code='east' OR day_key=DATE '2024-02-29'", "code='absent'", '1=1']
    try:
        spark.sql(f'CREATE DATABASE {db} LOCATION :p', args={'p': base})
        spark.sql(f'CREATE EXTERNAL TABLE {db}.events (id INT) PARTITIONED BY (code STRING, day_key DATE) STORED AS PARQUET LOCATION :p', args={'p': base+'/hms'})
        jvm = spark._jvm
        conf = jvm.org.apache.hadoop.hive.conf.HiveConf()
        conf.set('hive.metastore.uris', 'thrift://127.0.0.1:19083')
        hms = jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient(conf)
        try:
            template = hms.getTable(db, 'events').getSd()
            for ident, code, day in rows:
                value = code if code is not None else '__HIVE_DEFAULT_PARTITION__'
                local = lab / f'{prefix}-row-{ident}'
                spark.sql(f'SELECT CAST({ident} AS INT) AS id').coalesce(1).write.parquet(str(local))
                source = str(next(local.glob('part-*.parquet')))
                # Same data, distinct layout: HMS deliberately ignores directory-derived keys.
                for key in (f'{prefix}/path/code={quote(value, safe="")}/day_key={day}/data.parquet',
                            f'{prefix}/registered/{ident}/data.parquet'):
                    s3.upload_file(source, cfg['bucket'], key)
                part = jvm.org.apache.hadoop.hive.metastore.api.Partition()
                part.setDbName(db); part.setTableName('events')
                sd = template.deepCopy(); sd.setLocation(base+f'/registered/{ident}')
                part.setSd(sd); part.addToValues(value); part.addToValues(day)
                hms.add_partition(part)
            with connect(16001) as conn, conn.cursor() as cur:
                cur.execute(f'CREATE DATABASE {db}'); cur.execute(f'USE {db}')
                cur.execute('CREATE TABLE oracle (id INT, code TEXT, day_key DATE)')
                cur.executemany('INSERT INTO oracle VALUES (%s,%s,%s)', rows)
                cur.execute(f"CREATE STAGE {db}_stage URL=%s CREDENTIALS={{'AWS_KEY_ID'=%s,'AWS_SECRET_KEY'=%s,'AWS_REGION'='us-east-1','ENDPOINT'=%s}} ENABLE=true",
                            (f"s3://{cfg['bucket']}/{prefix}/", cfg['access_key'],cfg['secret_key'],observed_endpoint))
                cur.execute(f"CREATE HIVE CATALOG {db}_catalog WITH (metastore_uri='thrift://127.0.0.1:19083',storage_stage='{db}_stage')")
                cur.execute(f'CREATE EXTERNAL TABLE hms_events FROM HIVE CATALOG {db}_catalog DATABASE {db} TABLE events')
                cur.execute("CREATE EXTERNAL TABLE path_events (id INT, code TEXT, day_key DATE) URL S3OPTION {'endpoint'=%s,'access_key_id'=%s,'secret_access_key'=%s,'bucket'=%s,'region'='us-east-1','filepath'=%s,'format'='parquet','hive_partitioning'='true','hive_partition_columns'='code,day_key'}",
                            (observed_endpoint,cfg['access_key'],cfg['secret_key'],cfg['bucket'],f'{prefix}/path'))
            for port in (16001,16002):
                with connect(port) as conn, conn.cursor() as cur:
                    cur.execute(f'USE {db}')
                    for pred in predicates:
                        cur.execute('SELECT id,code,day_key FROM oracle WHERE '+pred+' ORDER BY id')
                        expected = cur.fetchall()
                        for table in ('path_events','hms_events'):
                            query = f'SELECT id,code,day_key FROM {table} WHERE {pred} ORDER BY id'
                            start = time.time_ns(); cur.execute(query); actual = cur.fetchall(); end = time.time_ns()
                            assert actual == expected, (port, query, actual, expected)
                            requests = [e for e in events if e['start_ns']>=start and e['end_ns']<=end]
                            if require_pruning:
                                # One file per partition; mixed physical OR conservatively keeps all.
                                kept = 6 if pred in ("code='absent' OR id=4", '1=1') else len(expected)
                                lists = sum(e['prefix'] is not None for e in requests)
                                opened = {e['path'] for e in requests if e['prefix'] is None and e['method']=='GET'}
                                if table == 'hms_events':
                                    want_lists = kept
                                elif pred in ("code='absent' OR id=4", '1=1'):
                                    want_lists = 13
                                elif 'day_key' in pred:
                                    want_lists = 7 + kept
                                else:
                                    want_lists = 1 + 2 * kept
                                if lists != want_lists or len(opened) != kept:
                                    pruning_failures.append((port,table,pred,lists,len(opened),want_lists,kept))
                            cur.execute('EXPLAIN PHYPLAN ANALYZE '+query)
                            report['queries'].append({'port':port,'table':table,'predicate':pred,'start_ns':start,'end_ns':end,
                                'requests':[e for e in events if e['start_ns']>=start and e['end_ns']<=end],
                                'rows':actual,'plan':'\n'.join(str(r) for r in cur.fetchall())})
                    for table in ('path_events','hms_events'):
                        cur.execute(f"PREPARE p FROM 'SELECT id FROM {table} WHERE code=? ORDER BY id'")
                        for value in ('01','east','absent','1'):
                            cur.execute('SELECT id FROM oracle WHERE code=%s ORDER BY id',(value,)); expected=cur.fetchall()
                            cur.execute('SET @v=%s',(value,)); cur.execute('EXECUTE p USING @v')
                            assert cur.fetchall()==expected,(port,table,value)
                        cur.execute('DEALLOCATE PREPARE p')
                    print(f'PASS CN {port}: path/HMS STRING/DATE, native oracle, mixed OR and prepared rebinding',flush=True)
            # A false predicate must not mask authority violations in unselected metadata.
            values = jvm.java.util.ArrayList(); values.add('01'); values.add('2024-02-28')
            bad = hms.getPartition(db,'events',values)
            bad.getSd().setLocation(f"s3a://{cfg['bucket']}/outside-{prefix}")
            hms.alter_partition(db,'events',bad)
            for port in (16001,16002):
                with connect(port) as conn, conn.cursor() as cur:
                    before = len(events)
                    try:
                        cur.execute(f"SELECT id FROM {db}.hms_events WHERE code='absent'"); cur.fetchall()
                    except pymysql.MySQLError as err:
                        assert 'stage' in str(err).lower(),err
                        assert len(events) == before, ('unauthorized metadata caused S3 I/O', events[before:])
                    else:
                        raise AssertionError('unselected unauthorized LOCATION not rejected')
            print('PASS unselected unauthorized LOCATION on both CNs, zero S3 requests',flush=True)
            report['pruning_failures'] = pruning_failures
            assert not pruning_failures, pruning_failures
            if require_pruning:
                print('PASS exact LIST and opened-file pruning counts for every predicate on both CNs',flush=True)
        finally:
            hms.close()
    finally:
        artifact.write_text(json.dumps(report,default=str,indent=2))
        print('ARTIFACT',artifact,flush=True)
        with connect(16001) as conn, conn.cursor() as cur:
            cur.execute(f'DROP DATABASE IF EXISTS {db}')
            cur.execute(f'DROP HIVE CATALOG IF EXISTS {db}_catalog')
            cur.execute(f'DROP STAGE IF EXISTS {db}_stage')
        observer.__exit__(None,None,None)
        spark.stop()

if __name__ == '__main__':
    run(Path(sys.argv[1]).resolve())
