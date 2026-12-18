"""Generate isolated two-CN configuration: python make_cluster.py LAB_ROOT."""
from pathlib import Path
import sys
import uuid

root = Path(sys.argv[1]).resolve()
conf = root / 'mo-conf'
conf.mkdir(parents=True, exist_ok=False)
shared = root / 'mo-shared'
base = '''service-type = "{kind}"
data-dir = "{data}"
[log]
level = "info"
[hakeeper-client]
service-addresses = ["127.0.0.1:32101"]
[observability]
disableMetric = true
[[fileservice]]
name = "LOCAL"
backend = "DISK-V2"
data-dir = "{data}/local"
[[fileservice]]
name = "SHARED"
backend = "DISK-V2"
data-dir = "{shared}"
[[fileservice]]
name = "ETL"
backend = "DISK-ETL"
'''
for name, kind in [('log', 'LOG'), ('tn', 'TN'), ('cn1', 'CN'), ('cn2', 'CN')]:
    text = base.format(kind=kind, data=root / ('mo-' + name), shared=shared)
    ident = str(uuid.uuid4())
    if kind == 'LOG':
        text += f'''[logservice]
uuid = "{ident}"
deployment-id = 34069
logservice-address = "127.0.0.1:32101"
logservice-listen-address = "127.0.0.1:32101"
raft-address = "127.0.0.1:32100"
raft-listen-address = "127.0.0.1:32100"
gossip-address = "127.0.0.1:32102"
gossip-listen-address = "127.0.0.1:32102"
gossip-seed-addresses = ["127.0.0.1:32102"]
gossip-allow-self-as-seed = true
[logservice.BootstrapConfig]
bootstrap-cluster = true
num-of-log-shards = 1
num-of-tn-shards = 1
num-of-log-shard-replicas = 1
init-hakeeper-members = ["131072:{ident}"]
'''
    elif kind == 'TN':
        text += f'''[tn]
uuid = "{ident}"
port-base = 29100
service-host = "127.0.0.1"
'''
    else:
        n = int(name[-1])
        text += f'''[cn]
uuid = "{ident}"
port-base = {28000 + 100*n}
service-host = "127.0.0.1"
sql-address = "127.0.0.1:{16000+n}"
[cn.Engine]
type = "distributed-tae"
[cn.frontend]
port = {16000+n}
host = "127.0.0.1"
unix-socket = "{root}/cn{n}.sock"
'''
    (conf / (name + '.toml')).write_text(text)
(conf / 'launch.toml').write_text(
    f'logservices = ["{conf}/log.toml"]\ntnservices = ["{conf}/tn.toml"]\n'
    f'cnservices = ["{conf}/cn1.toml", "{conf}/cn2.toml"]\n')
print(conf / 'launch.toml')
