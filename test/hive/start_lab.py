"""Start prepared loopback HMS and VersityGW services. Usage: python start_lab.py LAB_ROOT.

Requires sibling jdk21/, spark-env/ (Spark 4.1.4, boto3),
LAB_ROOT/{conf,jars,credentials.json}; private Hadoop config in conf/.
Compile LoopbackMetastore.java into conf before invoking. Logs/PIDs remain outside git.
"""
import os
import json
from pathlib import Path
import socket
import subprocess
import sys

lab = Path(sys.argv[1]).resolve()
base = lab.parent
spark_jars, = (base / 'spark-env/lib').glob('python*/site-packages/pyspark/jars')
for name, port in [('hms', 19083), ('s3', 19000)]:
    with socket.socket() as probe:
        if probe.connect_ex(('127.0.0.1', port)) == 0:
            raise RuntimeError(f'{name} port {port} already occupied; leave existing service alone')
commands = {
    'hms': [str(base / 'jdk21/bin/java'), '-Dhive.async.log.enabled=false', '-cp',
            str(lab / 'conf') + ':' + str(spark_jars / '*') + ':' + str(lab / 'jars/*'), 'LoopbackMetastore'],
    's3': [str(lab / 'versity-download/versitygw_v1.12.0_Linux_x86_64/versitygw'), '--port', '127.0.0.1:19000', 'posix', str(lab / 's3-data')],
}
credentials = json.loads((lab / 'credentials.json').read_text())
env = dict(os.environ, ROOT_ACCESS_KEY_ID=credentials['access_key'], ROOT_SECRET_ACCESS_KEY=credentials['secret_key'])
(lab / 's3-data').mkdir(exist_ok=True)
started = []
try:
    for name, command in commands.items():
        with open(lab / (name + '.log'), 'w') as log:
            process = subprocess.Popen(command, cwd=lab, stdout=log, stderr=subprocess.STDOUT, start_new_session=True, env=env)
        started.append(process)
        (lab / (name + '.pid')).write_text(str(process.pid))
except Exception:
    for process in started:
        process.terminate()
    raise
print('Started lab processes; verify readiness and run s3_reference.py before use.')
