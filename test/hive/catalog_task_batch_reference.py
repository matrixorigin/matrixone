"""Public HMS multi-wave task acceptance with 530 files and two reader lanes.

Run using spark-submit --py-files partition_pruning_observer.py FILE LAB.
MO_HIVE_SQL_PORTS and MO_HIVE_CN_ADDRS accept two comma-separated entries.
Supply MO_HIVE_CN_PIDS in the same order to measure each coordinating process.
MO_LAUNCH_PID measures a shared launcher instead. LIMIT latency uses the first
row returned to the Python client after the ordinary count and sum query.
"""
import json
import os
from pathlib import Path
from contextlib import contextmanager
import sys
import time
import threading
import uuid
import boto3
import pymysql
from pyspark.sql import SparkSession
from partition_pruning_observer import observe_reads


@contextmanager
def process_rss(pid):
    """VmRSS sampled every 10 ms. VmHWM is cumulative since process start."""
    stats = {"start": None, "peak": None}
    if not pid:
        yield stats
        return
    status = Path('/proc') / str(int(pid)) / 'status'
    def read():
        fields = {line.split(':', 1)[0]: int(line.split()[1])
                  for line in status.read_text().splitlines()
                  if line.startswith(('VmRSS:', 'VmHWM:'))}
        return fields['VmRSS'], fields['VmHWM']
    first, hwm_start = read()
    samples = [first]
    stop = threading.Event()
    def sample():
        while not stop.wait(0.01):
            samples.append(read()[0])
    worker = threading.Thread(target=sample)
    worker.start()
    try:
        yield stats
    finally:
        stop.set()
        worker.join()
        last, hwm_end = read()
        samples.append(last)
        stats.update(pid=int(pid), start=first, peak=max(samples), end=last,
                     hwm_start=hwm_start, hwm_end=hwm_end,
                     samples=len(samples), target_interval_ms=10)


def run(lab):
    cfg=json.loads((lab/'credentials.json').read_text())
    tag=uuid.uuid4().hex[:12]; db='batch_'+tag; prefix='batch-'+tag
    ports = [int(v) for v in os.environ.get('MO_HIVE_SQL_PORTS', '16001,16002').split(',')]
    addresses = os.environ.get('MO_HIVE_CN_ADDRS', '127.0.0.1:28100,127.0.0.1:28200').split(',')
    pid_arg = os.environ.get('MO_HIVE_CN_PIDS')
    pids = [int(v) for v in pid_arg.split(',')] if pid_arg else [os.environ.get('MO_LAUNCH_PID')]*2
    assert len(ports) == len(addresses) == len(pids) == 2
    count=530; delay=0; report={'partitions':count,'delay_seconds':delay,'runs':[]}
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
                suffix='files'
                s3.upload_file(source,cfg['bucket'],f'{prefix}/{suffix}/{i:05d}.parquet')
                if i > 0:
                    continue
                p=jvm.org.apache.hadoop.hive.metastore.api.Partition()
                p.setDbName(db);p.setTableName('events');p.addToValues(str(i))
                sd=template.deepCopy();sd.setLocation(base+'/'+suffix);p.setSd(sd);hms.add_partition(p)
        finally:
            hms.close()
        arrived=threading.Event(); release=threading.Event(); gate={'enabled':False}
        def before_request(event):
            if gate['enabled'] and event['method']=='GET' and event['path'].endswith('/00520.parquet'):
                arrived.set()
                assert release.wait(30), 'cancellation barrier not released'
        with observe_reads(cfg['endpoint'],list_delay=delay,before_request=before_request) as (endpoint,events):
            with connect(ports[0]) as conn,conn.cursor() as cur:
                cur.execute(f'CREATE DATABASE {db}')
                cur.execute(f"CREATE STAGE {db}_stage URL=%s CREDENTIALS={{'AWS_KEY_ID'=%s,'AWS_SECRET_KEY'=%s,'AWS_REGION'='us-east-1','ENDPOINT'=%s}} ENABLE=true",
                            (f"s3://{cfg['bucket']}/{prefix}/",cfg['access_key'],cfg['secret_key'],endpoint))
                cur.execute(f"CREATE HIVE CATALOG {db}_catalog WITH (metastore_uri='thrift://127.0.0.1:19083',storage_stage='{db}_stage')")
                cur.execute(f'CREATE EXTERNAL TABLE {db}.events FROM HIVE CATALOG {db}_catalog DATABASE {db} TABLE events')
            for port in ports:
                with connect(port) as conn,conn.cursor() as cur:
                    cur.execute(f'USE {db}')
                    cur.execute('SET max_dop=1')
                    query=f'SELECT count(*),sum(id) FROM {db}.events'
                    pid = pids[ports.index(port)]
                    start=len(events); stamp=time.perf_counter()
                    with process_rss(pid) as rss:
                        cur.execute('EXPLAIN PHYPLAN ANALYZE '+query)
                    plan='\n'.join(str(r) for r in cur.fetchall())
                    assert 'union all' in plan.lower(), ('multi-wave union missing',port,plan)
                    for address in addresses:
                        assert address in plan,(port,address,plan)
                    opened={e['path'] for e in events[start:] if e['prefix'] is None and e['method']=='GET'}
                    assert len(opened)==count,(port,len(opened),count)
                    report['runs'].append({'port':port,'plan':plan,'objects_opened':len(opened),
                        'elapsed_seconds':time.perf_counter()-stamp,
                        'requests':events[start:]})
                    current = report['runs'][-1]
                    scope = 'independent coordinator CN' if pid_arg else 'shared launch process, both CNs and TN/log'
                    current['coordinator_rss_kib' if pid_arg else 'launch_rss_kib'] = dict(rss, scope=scope)
                    with process_rss(pid) as query_rss:
                        cur.execute(query)
                        actual = cur.fetchall()
                    assert actual == ((count,count),)
                    current['query_result'] = [int(value) for value in actual[0]]
                    current['query_rss_kib'] = dict(query_rss, scope=scope)
                    with process_rss(pid) as limit_rss:
                        first_stamp=time.perf_counter()
                        cur.execute(f'SELECT id FROM {db}.events LIMIT 1')
                        first = cur.fetchone()
                        first_seconds = time.perf_counter()-first_stamp
                        assert first == (1,) and cur.fetchone() is None
                    current['limit_first_result_seconds'] = first_seconds
                    current['limit_result'] = list(first)
                    current['limit_rss_kib'] = dict(limit_rss, scope=scope)
                    cur.execute("PREPARE task_batch FROM '"+query+"'")
                    for _ in range(2):
                        cur.execute('EXECUTE task_batch'); assert cur.fetchall()==((count,count),)
                    cur.execute('DEALLOCATE PREPARE task_batch')
                    # An independent hash build must start before the lazy
                    # probe asks for its first file wave.
                    cur.execute('CREATE TEMPORARY TABLE wave_keys (code TEXT)')
                    cur.execute("INSERT INTO wave_keys VALUES ('0'),('0'),(NULL)")
                    for kind in ('INNER','LEFT'):
                        joined = (f'SELECT COUNT(*),SUM(e.id) FROM {db}.events e '
                                  f'{kind} JOIN wave_keys d ON e.code=d.code')
                        cur.execute(joined)
                        assert cur.fetchone() == (2*count,2*count), (kind,port)
                    cur.execute("PREPARE wave_join FROM '" + joined + "'")
                    for _ in range(2):
                        cur.execute('EXECUTE wave_join')
                        assert cur.fetchone() == (2*count,2*count)
                    cur.execute('DELETE FROM wave_keys')
                    for missing in ('empty','absent'):
                        if missing == 'absent':
                            cur.execute("INSERT INTO wave_keys VALUES ('absent'),(NULL)")
                        cur.execute('EXECUTE wave_join')
                        assert cur.fetchone() == (count,count), (port,missing,'left')
                        cur.execute(joined.replace('LEFT JOIN','INNER JOIN'))
                        assert cur.fetchone() == (0,None), (port,missing,'inner')
                    cur.execute('DEALLOCATE PREPARE wave_join')
                    cur.execute('DELETE FROM wave_keys')
                    cur.execute("INSERT INTO wave_keys VALUES ('0'),('0'),(NULL)")
                    print('PASS multi-wave INNER/LEFT JOIN, empty and absent builds, prepared reuse',port,flush=True)
                    print('PASS multi-wave count/sum/LIMIT/PREPARE and actual 530 opens CN',port,flush=True)
                    # Park a later-wave GET, cancel through SQL, then reuse the connection.
                    for blocked, expected in ((query,count), (joined,2*count)):
                        arrived.clear();release.clear();gate['enabled']=True
                        outcome=[]
                        def blocked_query():
                            try:
                                cur.execute(blocked);cur.fetchall();outcome.append('unexpected success')
                            except pymysql.MySQLError:
                                outcome.append('cancelled')
                        worker=threading.Thread(target=blocked_query)
                        worker.start()
                        try:
                            assert arrived.wait(20),'later-wave GET not reached'
                            with connect(port) as killer,killer.cursor() as control:
                                killer._read_timeout=10
                                control.execute(f'KILL QUERY {conn.thread_id()}')
                        finally:
                            gate['enabled']=False;release.set()
                            worker.join(20)
                        assert not worker.is_alive() and outcome==['cancelled'],outcome
                        cur.execute(blocked);assert cur.fetchall()==((expected,expected),)
                        print('PASS later-wave cancellation and same-connection reuse CN',port,'join' if blocked==joined else 'scan',flush=True)
                    cur.execute('DROP TEMPORARY TABLE wave_keys')

            # Equal object size preserves the deterministic size-balancing order;
            # replacing the last file puts the failure after a full first wave.
            size=Path(source).stat().st_size
            bad_key=f'{prefix}/files/{count-1:05d}.parquet'
            s3.put_object(Bucket=cfg['bucket'],Key=bad_key,Body=b'X'*size)
            for port in ports:
                with connect(port) as conn,conn.cursor() as cur:
                    cur.execute('SET max_dop=1')
                    start=len(events)
                    try:
                        cur.execute(f'SELECT count(*),sum(id) FROM {db}.events');cur.fetchall()
                    except pymysql.MySQLError as err:
                        assert any(word in str(err).lower() for word in ('parquet','magic','invalid')),err
                    else:
                        raise AssertionError('later batch corruption returned success')
                    opened={e['path'] for e in events[start:] if e['prefix'] is None and e['method']=='GET'}
                    assert '/'+cfg['bucket']+'/'+bad_key in opened,(port,'bad file was not read')
                    assert len(opened)>256,(port,'failure did not occur after first task',len(opened))
                    print('PASS later-wave corrupt file error CN',port,'opened',len(opened),flush=True)
    finally:
        artifact=lab/(prefix+'-report.json');artifact.write_text(json.dumps(report,indent=2))
        print('ARTIFACT',artifact,flush=True)
        with connect(ports[0]) as conn,conn.cursor() as cur:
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
