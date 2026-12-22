"""Mutate only fixture membership for query-time metadata-refresh acceptance.
Usage: spark-submit refresh_partition.py LAB_ROOT add|remove
"""
import json
import sys
from pathlib import Path
from pyspark.sql import SparkSession

root = Path(sys.argv[1]).resolve()
conf = json.loads((root / 'credentials.json').read_text())
spark = (SparkSession.builder.appName('Hive partition refresh')
         .config('hive.metastore.uris', 'thrift://127.0.0.1:19083')
         .config('spark.hadoop.fs.s3a.endpoint', conf['endpoint'])
         .config('spark.hadoop.fs.s3a.access.key', conf['access_key'])
         .config('spark.hadoop.fs.s3a.secret.key', conf['secret_key'])
         .config('spark.hadoop.fs.s3a.path.style.access', 'true')
         .config('spark.hadoop.fs.s3a.endpoint.region', 'us-east-1')
         .config('spark.ui.enabled', 'false').enableHiveSupport().getOrCreate())
try:
    if sys.argv[2] == 'add':
        spark.sql("ALTER TABLE hive34069.events ADD PARTITION (region='north') LOCATION :loc",
                  args={'loc': 's3a://' + conf['bucket'] + '/events/region=orphan'})
    elif sys.argv[2] == 'remove':
        spark.sql("ALTER TABLE hive34069.events DROP IF EXISTS PARTITION (region='north')")
    else:
        raise ValueError('expected add or remove')
finally:
    spark.stop()
