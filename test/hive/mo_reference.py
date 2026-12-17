"""MO SQL integration oracle against the dedicated S3/HMS fixture.

Usage: MO_USER=... MO_PASSWORD=... python mo_reference.py LAB_ROOT
Validates both CN SQL entry points and the actual placement of reader scopes.
"""
import json
import os
from pathlib import Path
import sys
import subprocess
import pymysql


def connect(port):
    return pymysql.connect(host='127.0.0.1', port=port,
        user=os.environ.get('MO_USER', 'dump'), password=os.environ.get('MO_PASSWORD', '111'),
        autocommit=True, read_timeout=90, write_timeout=30)


def reject(cursor, sql):
    try:
        cursor.execute(sql)
    except pymysql.MySQLError:
        return
    raise AssertionError('Expected SQL rejection: ' + sql)


def main(root):
    c = json.loads((root / 'credentials.json').read_text())
    with connect(16001) as conn, conn.cursor() as cur:
        cur.execute('CREATE DATABASE IF NOT EXISTS hive_lab')
        cur.execute('USE hive_lab')
        cur.execute('DROP TABLE IF EXISTS hive_join_keys')
        cur.execute('CREATE TABLE hive_join_keys (id INT PRIMARY KEY)')
        cur.execute('INSERT INTO hive_join_keys VALUES (22), (44)')
        for name in ('events', 'plain', 'empty_events', 'null_events', 'fanout'):
            cur.execute('DROP TABLE IF EXISTS ' + name)
        cur.execute('DROP HIVE CATALOG IF EXISTS hive_lab_catalog')
        cur.execute('DROP STAGE IF EXISTS hive_lab_stage')
        cur.execute("CREATE STAGE hive_lab_stage URL=%s CREDENTIALS={'AWS_KEY_ID'=%s,'AWS_SECRET_KEY'=%s,'AWS_REGION'='us-east-1','ENDPOINT'=%s} ENABLE=true",
                    ('s3://' + c['bucket'] + '/', c['access_key'], c['secret_key'], c['endpoint']))
        cur.execute("CREATE HIVE CATALOG hive_lab_catalog WITH (metastore_uri='thrift://127.0.0.1:19083',storage_stage='hive_lab_stage')")
        reject(cur, "CREATE HIVE CATALOG hive_lab_catalog WITH (metastore_uri='thrift://127.0.0.1:19083',storage_stage='hive_lab_stage')")
        cur.execute("CREATE HIVE CATALOG IF NOT EXISTS hive_lab_catalog WITH (metastore_uri='thrift://127.0.0.1:19083',storage_stage='hive_lab_stage')")
        cur.execute('SHOW HIVE CATALOGS')
        assert any('hive_lab_catalog' in row for row in cur.fetchall())
        cur.execute('SHOW HIVE DATABASES IN CATALOG hive_lab_catalog')
        assert any('hive34069' in row for row in cur.fetchall())
        cur.execute('SHOW HIVE TABLES IN DATABASE hive34069 IN CATALOG hive_lab_catalog')
        assert any('events' in row for row in cur.fetchall())
        for name in ('events', 'plain', 'empty_events', 'null_events', 'fanout'):
            cur.execute(f'CREATE EXTERNAL TABLE {name} FROM HIVE CATALOG hive_lab_catalog DATABASE hive34069 TABLE {name}')
    results = {}
    for port in (16001, 16002):
        with connect(port) as conn, conn.cursor() as cur:
            cur.execute('USE hive_lab')
            for query, expected in [
                ('SELECT count(*),sum(id) FROM fanout', ((64, 704),)),
                ('SELECT id FROM plain', ((11,),)),
                ('SELECT id FROM empty_events', ()),
                ('SELECT id,region FROM null_events', ((11, None),)),
                ('SELECT id FROM null_events WHERE region IS NULL', ((11,),)),
                ('SELECT id,region FROM events ORDER BY id', ((11, 'west'), (22, 'east'))),
                ("SELECT id FROM events WHERE region='west'", ((11,),)),
                ("SELECT id FROM events WHERE region='orphan'", ()),
                ('SELECT e.id FROM events e JOIN (SELECT 11 AS id) m ON e.id=m.id', ((11,),)),
                ('SELECT e.region FROM events e JOIN hive_join_keys k ON e.id=k.id', (('east',),)),
                ('SELECT k.id,e.region FROM hive_join_keys k LEFT JOIN events e ON e.id=k.id ORDER BY k.id',
                 ((22, 'east'), (44, None))),
            ]:
                cur.execute(query)
                actual = cur.fetchall()
                if actual != expected:
                    raise AssertionError((port, query, actual, expected))
            cur.execute('PREPARE by_region FROM "SELECT id FROM events WHERE region=?"')
            for value, expected in [('east', ((22,),)), ('west', ((11,),)), ('orphan', ())]:
                cur.execute('SET @region = %s', (value,))
                cur.execute('EXECUTE by_region USING @region')
                assert cur.fetchall() == expected
            cur.execute('DEALLOCATE PREPARE by_region')
            cur.execute('EXPLAIN PHYPLAN ANALYZE SELECT sum(id) FROM fanout')
            plan = '\n'.join(str(row) for row in cur.fetchall())
            (root / f'fanout-plan-{port}.txt').write_text(plan)
            for address in ('127.0.0.1:28100', '127.0.0.1:28200'):
                if 'Magic: Remote, addr:' + address not in plan:
                    raise AssertionError('Missing remote execution scope: ' + address)
            reject(cur, 'INSERT INTO events VALUES (44,\'bad\')')
            reject(cur, 'TRUNCATE TABLE events')
            results[str(port)] = 'PASS membership/filter/join/read-only'
    base = root.parent
    env = dict(os.environ, JAVA_HOME=str(base / 'jdk21'),
               PYSPARK_PYTHON=str(base / 'spark-env/bin/python'))
    env['PATH'] = str(base / 'spark-env/bin') + ':' + env.get('PATH', '')
    command = [str(base / 'spark-env/bin/spark-submit'), '--master', 'local[2]', '--jars',
               str(root / 'jars/hadoop-aws.jar') + ',' + str(root / 'jars/aws-bundle.jar'),
               str(Path(__file__).with_name('refresh_partition.py')), str(root)]
    with connect(16002) as conn, conn.cursor() as cur:
        cur.execute("PREPARE membership FROM 'SELECT id,region FROM hive_lab.events ORDER BY id'")
        baseline = ((11, 'west'), (22, 'east'))
        cur.execute('EXECUTE membership')
        assert cur.fetchall() == baseline
        try:
            with open(root / 'refresh-add.log', 'w') as log:
                subprocess.run(command + ['add'], env=env, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=90)
            cur.execute('EXECUTE membership')
            assert cur.fetchall() == (*baseline, (33, 'north'))
        finally:
            with open(root / 'refresh-remove.log', 'w') as log:
                subprocess.run(command + ['remove'], env=env, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=90)
        cur.execute('EXECUTE membership')
        assert cur.fetchall() == baseline
        cur.execute('DEALLOCATE PREPARE membership')
    results['refresh'] = 'PASS existing alias sees added and removed HMS membership'
    (root / 'mo-results.json').write_text(json.dumps(results, indent=2) + '\n')
    print(json.dumps(results))


if __name__ == '__main__':
    main(Path(sys.argv[1]).resolve())
