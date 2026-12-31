# Catalog scale acceptance test

Measures how a cluster behaves with a very large catalog, for issue #36589. The
design document `docs/design/20261228-catalog-not-memory-resident.md` defines
the acceptance criteria.

The full test is 10,000 accounts with 10 databases of 100 tables each. Each
table has a primary key and two secondary indexes, so there are 10M tables and
30M relations. All sizes are flags.

```bash
go build -o catalogscale ./test/catalogscale

# Create the data. Repeat the command to continue an interrupted run.
./catalogscale create -accounts 100 -sessions 64 -addr 127.0.0.1:6001

# Restart the servers so that every table is cold, then run the workload.
./catalogscale run -accounts 100 -sessions 1000 -duration 10m \
    -addr 127.0.0.1:6001 \
    -process tn=http://127.0.0.1:6063@$TN_PID,cn1=http://127.0.0.1:6061@$CN1_PID,cn2=http://127.0.0.1:6062@$CN2_PID
```

Connect through the proxy. A CN behind a proxy waits 200 ms on a direct
connection for the header that the proxy sends.

`run` needs the same `-accounts`, `-databases`, `-tables`, `-rows` and `-prefix`
as `create`. It exits with an error if an operation fails, a result is wrong, or
a latency limit is exceeded.

- **connect + first query** is counted once per account.
- **cold table** is the first statement on a table in this run. The first table
  of each visit is left out, because its latency includes the new session.
- **cold open adds** compares the cold select with the same select when warm, at
  the same quantile and under the same load.
- **statements/s** counts every statement that succeeded, also those that are in
  none of the latency rows.
- **live heap** is read after a forced garbage collection. RSS needs the process
  ID, on the same machine.
