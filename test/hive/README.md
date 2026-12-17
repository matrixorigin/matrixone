# Hive catalog integration lab

`metastore_reference.py` is the embedded/local reference. The additional lab
uses a real Hive 2.3.10 metastore handler exposed over binary Thrift and a real
HTTP S3 endpoint supplied by VersityGW 1.12.0 with a private POSIX backend. This verifies an
actual S3-compatible server; AWS/MinIO certification remains separate.

Place a dedicated lab directory outside the checkout. The tested layout has
sibling `jdk21` and `spark-env` (PySpark 4.1.4, boto3). Put the verified
VersityGW release under `LAB/versity-download`. Put Hadoop AWS 3.4.2, AWS SDK
bundle 2.29.52 and BoneCP 0.8.0.RELEASE jars in `LAB/jars`. BoneCP is required
by Hive transactional metadata listeners, including metadata cleanup. Configure
`LAB/conf/hive-site.xml` with a unique Derby database and automatic schema
creation; configure S3A in private `LAB/conf/core-site.xml`. Credentials also
reside in `LAB/credentials.json` with keys `endpoint`, `bucket`, `access_key`,
`secret_key`; protect both files with mode 0600. Never commit them.

Compile `LoopbackMetastore.java` against Spark's jars into `LAB/conf`.
`python start_lab.py LAB` launches services on loopback 19083 and 19000 and
refuses occupied ports. It records PIDs and logs in LAB; startup is not readiness.
The Java launcher exists because the stock Hive 2.3.10 CLI binds all interfaces.

Run Spark with both S3 jars and `s3_reference.py LAB`. The fixture creates its
dedicated bucket and `hive34069.events`, then verifies registered membership,
custom partition location, misleading directory names, extensionless Parquet,
and unregistered-directory exclusion. It writes `LAB/s3-expected.json` only after
all assertions pass. Do not point the fixture at a shared catalog/bucket.

`python make_cluster.py LAB` creates new, isolated MO launch configuration with
LOG 32100–32102, TN 29100, CN bases 28100/28200 and SQL 16001/16002. It refuses
an existing configuration directory. Use the final MO binary with
`-launch LAB/mo-conf/launch.toml`; validate startup before SQL tests. Two live
CNs alone do not prove a query dispatched remotely: capture its execution
placement when asserting distributed coverage.

Terminate only the recorded lab processes after checking their identity.
Data and evidence remain in LAB for investigation; no cleanup targets existing
services or other repositories.

The reference also covers an empty partitioned table, NULL partition values,
an unpartitioned table and 64 files for fanout. `mo_reference.py LAB` checks
both CN SQL entry points and saves physical plans for inspection. Supply
`MO_USER`/`MO_PASSWORD` through the environment; do not include credentials in
command text. Run only after the lab fixture is ready.

`refresh_partition.py LAB add|remove`, run with the same Spark/S3 jars, temporarily
registers the existing orphan file as `north`. Query an already-bound MO alias
after add and expect `(33, north)` in addition to the baseline rows. Remove in a
finally/cleanup step and verify baseline restoration. This tests metadata refresh
without relying on TTL sleeps.

For schema evolution and failure handling, run the same Spark command and S3
jars with `compatibility_fixture.py LAB`, then run
`python compatibility_sql.py LAB` with boto3 and PyMySQL installed. The latter
test binds a loopback S3 observer for the life of the run. It checks that
unauthorized locations cause no LIST, and deletes one fixture object after
listing to verify that the query propagates its missing-file error. Generated
S3 keys and metadata tables belong to a uniquely named fixture in the lab.

Set `MO_HIVE_TEST_HMS_URI=thrift://127.0.0.1:19083` to include the genuine
metastore in `go test -race -count=1 ./pkg/hive/hms`. Additionally set
`MO_HIVE_TEST_ADMIN_URI` to the same **disposable local** service to exercise
managed transactional ORC and non-Parquet rejection. This test creates and
drops a unique metadata database and uses a temporary local storage directory.

Run `typed_reference.py LAB` with the same Spark/S3 arguments and PyMySQL in
the Spark Python environment to compare nine scalar column types and a
three-column typed partition on both MO CNs. It registers the raw HMS integer
value `007` independently of its LOCATION, checks the SQL integer value 7 and
the string value `01`, and verifies DATE rejects an unannotated INT32 file.

For the tenant and access-control oracle, run `python3 tenant_reference.py LAB`
with PyMySQL. It creates disposable tenants with random names and removes them
on completion. Schedule it outside the add/remove interval of the membership test.

From the tested checkout, the following shell commands run the Spark and SQL
oracles against the dedicated services. Stop on the first failure. The scripts
manage fixture tables in the configured metastore and bucket.

```sh
set -eu
base=$(cd .. && pwd)
lab="$base/integration"
export JAVA_HOME="$base/jdk21" SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$base/spark-env/bin/python"
export HADOOP_CONF_DIR="$lab/conf"
spark="$base/spark-env/bin/spark-submit"
jars="$lab/jars/hadoop-aws.jar,$lab/jars/aws-bundle.jar"
"$spark" --master 'local[2]' --jars "$jars" test/hive/s3_reference.py "$lab"
python3 test/hive/mo_reference.py "$lab"
"$spark" --master 'local[2]' --jars "$jars" test/hive/compatibility_fixture.py "$lab"
"$PYSPARK_PYTHON" test/hive/compatibility_sql.py "$lab"
"$spark" --master 'local[2]' --jars "$jars" test/hive/typed_reference.py "$lab"
python3 test/hive/tenant_reference.py "$lab"
```


Run `row_group_pruning_reference.py LAB` with the same Spark arguments and
`--py-files test/hive/partition_pruning_observer.py`. It writes one ordered,
multi-row-group Parquet file, queries the file through a Hive path and an HMS
alias on both MO CNs, and compares results with Spark. Each scan checks
selected/skipped row groups in its physical plan. The selective and no-match
scans also check actual GET response bytes at the S3 endpoint.

Use the same lab variables to run the M2 checks. The strict partition oracle
compares both CNs to a native MO table and checks the exact LIST and opened-file
counts for each predicate. A passive loopback proxy records S3 response bytes.
The Stage oracle checks replay, nested stages, and live credential changes.
The row-group oracle compares MO with Spark and verifies distributed totals.

```sh
"$PYSPARK_PYTHON" test/hive/stage_reference.py "$lab"
REQUIRE_PARTITION_PRUNING=1 "$spark" --master 'local[2]' --jars "$jars" \
  --py-files test/hive/partition_pruning_observer.py test/hive/partition_pruning_reference.py "$lab"
"$spark" --master 'local[2]' --jars "$jars" \
  --py-files test/hive/partition_pruning_observer.py test/hive/row_group_pruning_reference.py "$lab"
```

Run `index_reference.py LAB` with the Spark arguments above and
`--py-files test/hive/partition_pruning_observer.py`. Add `--baseline` for
a build without optional index pruning. The fixture creates ordered,
unordered Bloom-indexed, and unindexed Parquet files. It verifies the
writer's real page and Bloom metadata, compares results with Spark, records
GET bytes and three query latencies per case, and checks which optional
index actually pruned rows. The key and payload have different page sizes.

M3 uses the same real HMS and S3 fixtures. Run each script with a fresh
Spark driver. The two catalog oracles use new fixture namespaces and a passive
S3 observer. The 48-partition workload inserts a fixed 25 ms LIST delay.
The 530-file workload checks both CN placements, cancellation, connection
reuse and an error in a later wave. The JOIN oracle compares unique opened
objects with the filter disabled and enabled. The index oracle compares
projected payloads with Spark and counts actual bytes, GETs and skipped rows.
Run the legacy BVT after the disposable SQL databases have been dropped.

```sh
for suite in catalog_batch catalog_task_batch join_runtime index; do
  REQUIRE_CATALOG_CONCURRENCY=1 "$spark" --master 'local[2]' --jars "$jars" \
    --py-files test/hive/partition_pruning_observer.py "test/hive/${suite}_reference.py" "$lab" || exit 1
done
```
