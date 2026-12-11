"""Spark/HMS/S3 reference fixture. Usage: spark-submit ... s3_reference.py LAB_ROOT.

LAB_ROOT/credentials.json is private runtime configuration, never a tracked file.
HMS must be running at localhost:19083. Uses a dedicated S3 bucket.
"""
import json
import sys
from pathlib import Path
import boto3
from pyspark.sql import SparkSession


def main(root):
    conf = json.loads((root / 'credentials.json').read_text())
    client = boto3.client('s3', endpoint_url=conf['endpoint'],
                          aws_access_key_id=conf['access_key'],
                          aws_secret_access_key=conf['secret_key'], region_name='us-east-1')
    try:
        client.create_bucket(Bucket=conf['bucket'])
    except client.exceptions.BucketAlreadyOwnedByYou:
        pass
    spark = (SparkSession.builder.appName('Hive S3 catalog reference')
             .config('hive.metastore.uris', 'thrift://127.0.0.1:19083')
             .config('spark.hadoop.fs.s3a.endpoint', conf['endpoint'])
             .config('spark.hadoop.fs.s3a.access.key', conf['access_key'])
             .config('spark.hadoop.fs.s3a.secret.key', conf['secret_key'])
             .config('spark.hadoop.fs.s3a.path.style.access', 'true')
             .config('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false')
             .config('spark.hadoop.fs.s3a.endpoint.region', 'us-east-1')
             .config('spark.ui.enabled', 'false').enableHiveSupport().getOrCreate())
    try:
        for ident, key in [(11, 'archive/region=wrong/000000_0'),
                           (22, 'events/region=east/data.parquet'),
                           (33, 'events/region=orphan/data.parquet')]:
            directory = root / ('parquet-' + str(ident))
            spark.sql(f'SELECT {ident} AS id').coalesce(1).write.mode('overwrite').parquet(str(directory))
            part, = directory.glob('part-*.parquet')
            client.upload_file(str(part), conf['bucket'], key)
        base = 's3a://' + conf['bucket']
        spark.sql('CREATE DATABASE IF NOT EXISTS hive34069')
        spark.sql('DROP TABLE IF EXISTS hive34069.events')
        spark.sql('CREATE EXTERNAL TABLE hive34069.events (id INT) PARTITIONED BY (region STRING) STORED AS PARQUET LOCATION :loc', args={'loc': base + '/events'})
        spark.sql("ALTER TABLE hive34069.events ADD PARTITION (region='west') LOCATION :loc", args={'loc': base + '/archive/region=wrong'})
        spark.sql("ALTER TABLE hive34069.events ADD PARTITION (region='east')")
        for name in ('plain', 'empty_events', 'null_events', 'fanout'):
            spark.sql(f'DROP TABLE IF EXISTS hive34069.{name}')
        client.upload_file(str(next((root / 'parquet-11').glob('part-*.parquet'))), conf['bucket'], 'plain/data.parquet')
        client.upload_file(str(next((root / 'parquet-11').glob('part-*.parquet'))), conf['bucket'], 'null_events/part/data.parquet')
        spark.sql('CREATE EXTERNAL TABLE hive34069.plain (id INT) STORED AS PARQUET LOCATION :loc', args={'loc': base + '/plain'})
        spark.sql('CREATE EXTERNAL TABLE hive34069.empty_events (id INT) PARTITIONED BY (region STRING) STORED AS PARQUET LOCATION :loc', args={'loc': base + '/empty_events'})
        spark.sql('CREATE EXTERNAL TABLE hive34069.null_events (id INT) PARTITIONED BY (region STRING) STORED AS PARQUET LOCATION :loc', args={'loc': base + '/null_events'})
        spark.sql("ALTER TABLE hive34069.null_events ADD PARTITION (region='__HIVE_DEFAULT_PARTITION__') LOCATION :loc", args={'loc': base + '/null_events/part'})
        for index in range(64):
            client.upload_file(str(next((root / 'parquet-11').glob('part-*.parquet'))), conf['bucket'], f'fanout/file-{index:03d}')
        spark.sql('CREATE EXTERNAL TABLE hive34069.fanout (id INT) STORED AS PARQUET LOCATION :loc', args={'loc': base + '/fanout'})
        queries = {
            'SELECT id, region FROM hive34069.events ORDER BY id': [[11, 'west'], [22, 'east']],
            "SELECT id FROM hive34069.events WHERE region='west'": [[11]],
            "SELECT id FROM hive34069.events WHERE region='orphan'": [],
        }
        queries.update({'SELECT count(*),sum(id) FROM hive34069.fanout': [[64, 704]], 'SELECT id FROM hive34069.plain': [[11]], 'SELECT id FROM hive34069.empty_events': [], 'SELECT id,region FROM hive34069.null_events': [[11, None]]})
        for query, expected in queries.items():
            actual = [list(row) for row in spark.sql(query).collect()]
            if actual != expected:
                raise AssertionError((query, actual, expected))
        (root / 's3-expected.json').write_text(json.dumps(queries, indent=2) + '\n')
        print('PASS: registered membership, custom LOCATION, extensionless Parquet, orphan exclusion')
    finally:
        spark.stop()


if __name__ == '__main__':
    main(Path(sys.argv[1]).resolve())
