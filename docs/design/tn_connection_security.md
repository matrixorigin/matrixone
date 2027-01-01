# Trusted networks and mutual TLS between nodes

- Status: proposed
- Issue: [#37189](https://github.com/matrixorigin/matrixone/issues/37189)

## Goal

Today the RPC connections between nodes are plain TCP, without encryption or
authentication. The TN, the log service, which runs HAKeeper, and the CNs should
accept two kinds of connections:

1. From a **trusted network**: no encryption and no authentication, as today.
2. From **any other address**: encrypted, and both sides prove who they are.

A cluster that configures nothing behaves exactly as it does today.

The first part of this document is the design. The rules for a CN that connects to
another CN are in [Connections between CNs](#connections-between-cns). The last part,
[How to get a certificate](#how-to-get-a-certificate), is for operators.

## Configuration

On the TN:

```toml
[tn.security]
# Addresses and ranges that may connect without TLS.
trusted-networks = ["10.0.0.0/16", "192.168.5.7"]
ca-file   = "/etc/mo/tls/ca.crt"
cert-file = "/etc/mo/tls/tn.crt"
key-file  = "/etc/mo/tls/tn.key"
```

On each log service node, the same settings are in `[logservice.security]`.

On a CN outside the trusted networks:

```toml
[cn.security]
ca-file   = "/etc/mo/tls/ca.crt"
cert-file = "/etc/mo/tls/cn.crt"
key-file  = "/etc/mo/tls/cn.key"
```

A proxy has the three files in `[proxy.security]`. If only some CNs have files, the
CNs with files and the proxies with files also need `trusted-networks`, see
[Connections between CNs](#connections-between-cns). A CN or proxy inside a trusted
network needs no configuration.

What the TN, the log service and a CN accept:

| `trusted-networks` | Certificate files | Trusted address | Other address |
|---|---|---|---|
| not set | not set | - | plain, as today |
| set | not set | plain | refused |
| not set | set | - | TLS only |
| set | set | plain or TLS | TLS only |

- An entry is one IP address or a range in CIDR form. IPv4 and IPv6 both work.
- No address is trusted by default, not even loopback. A TN that shares a host
  with a CN lists `127.0.0.0/8`. Unix sockets are always trusted.
- A CN or proxy with certificate files always uses TLS to the TN and the log
  service, also from a trusted network. Without them it always uses plain
  connections.
- The three files belong together. A service does not start if only some of them
  are set, if a file cannot be loaded, or if an entry of `trusted-networks` is
  invalid.

## Authentication

Both sides use **mutual TLS** with certificates from a private CA. This is what
etcd, Kubernetes, Consul, CockroachDB and TiDB use between their nodes.

A certificate names the **role** of the node, not its host:

| Node | DNS name in the certificate |
|---|---|
| TN | `tn.matrixone.internal` |
| CN | `cn.matrixone.internal` |
| Log service, with HAKeeper | `log.matrixone.internal` |
| Proxy | `proxy.matrixone.internal` |

- A CN connects only to a server whose certificate is from the CA and has the TN
  name. A stolen CN certificate therefore cannot be used to pose as the TN.
- The TN accepts only clients whose certificate is from the CA and has the CN or
  the TN name. The log service accepts all four names. Other certificates of the
  same CA are refused.
- Host names and IP addresses are not checked, so a certificate stays valid when
  a pod gets a new address. Nobody has to register these names in DNS. Consul
  and Nomad name their servers in the same way.
- Every node is a client and a server, so the certificate needs both the
  `serverAuth` and the `clientAuth` usage.
- The name does not contain the cluster. **Each cluster needs its own CA**, or
  the nodes of one cluster can connect to the other.
- The minimum version is TLS 1.3. Both sides are MatrixOne, so there are no
  older clients.

## Which connections are covered

The TN has several listeners. All of them follow the same rule:

| Listener | Default port | Used for |
|---|---|---|
| Transaction | 22000 | commit, rollback, `mo_ctl` |
| Logtail | 22001 | changes of tables |
| Lock | 22002 | lock table allocation |
| Shard | 22003 | shard management, if enabled |
| Query | - | cache information and lock bindings |

The log service has one RPC port (32001) for HAKeeper and the log. CNs, the TN,
proxies and other log nodes connect to it, for heartbeats, cluster details, IDs
and the log of the TN. All of these connections follow the rule, including the
first request to a `discovery-address`.

The TN also opens connections to CNs, mainly to the lock service. They carry the
same kind of data, so they follow the same rule: **plain if the address of the CN
is in `trusted-networks`, otherwise TLS**.

## How it works

### One port for both kinds

The TN keeps its ports. It looks at the first three bytes of a connection:

- A TLS client starts with `0x16 0x03`, followed by a byte up to `0x04`.
- An RPC message starts with its length in 4 bytes. The same bytes would mean a
  first message of about 369 MB. The limit is 100 MB by default.

So a CN can change from plain to TLS without a change of addresses, and one
trusted network can contain both kinds of CN.

### Server

If `security` is configured, a wrapper around the listener checks the address of
each new connection:

1. The connection is returned at once. Reading, the TLS handshake and the
   decision happen in the goroutine of the connection, so a slow client does not
   delay others.
2. A client outside the trusted networks has 10 seconds for the handshake.
3. A plain connection from such an address is closed before any message is
   decoded.

The TN logs each accepted connection with its address, whether it uses TLS, and
the subject of the certificate. It logs refused connections with the reason, at a
limited rate.

### Client

The choice is made when a connection is opened:

- The transaction and logtail clients of a CN only talk to the TN. With
  certificate files they always use TLS.
- The lock, query and shard clients of a CN talk to the TN and to other CNs. If the
  address belongs to a TN in the cluster information, they expect the certificate
  of a TN, otherwise that of a CN. The pipeline client and the client of the remote
  file cache only talk to CNs.
- The clients of HAKeeper and the log only talk to the log service. With
  certificate files, CNs and proxies always use TLS for them.
- The clients of the TN and of the log nodes compare the address with
  `trusted-networks`. A host name is resolved first, and all of its addresses must
  be trusted. Otherwise, and if it cannot be resolved, they use TLS.

There is no fallback from TLS to plain, except between CNs and from a proxy to a CN
[at a trusted address](#step-1-mutual-tls-between-all-cns). Otherwise, if the
handshake fails, the connection fails.

### Certificate files

A service reads its files once, when it starts. It does not start if they cannot
be loaded. Changed files are used after the next restart. The same applies to
`trusted-networks`.

At startup the service logs `certificate loaded` with the subject, the issuer and
the end date. If fewer than 30 days remain, it also logs a warning.

Files that change during a run could be read again without a restart. This is not
done, because certificates with a lifetime of a year or more change rarely, and
upgrades restart the services anyway. A restart also shows clearly which files a
service uses.

## Changing a running cluster

1. Upgrade all nodes to a version with this feature. Do this before adding the
   section to any file.
2. On the log nodes, one after the other, and then on the TN: set the certificate
   files and `trusted-networks = ["0.0.0.0/0", "::/0"]`, and restart the node. It
   now accepts plain and TLS connections from every IPv4 and IPv6 address. With
   only the first entry, a client that connects over IPv6 without TLS is refused.
3. On each CN and proxy outside the trusted networks, set the certificate files
   and the same `trusted-networks` as in step 2, and restart it. It now uses TLS to
   every node that supports it. CNs with a compute group need the group in their
   certificate.
4. Look for `rpc connection accepted` with `"tls": false` in the log of the TN, the
   log nodes and the CNs. These should come only from the networks to be trusted.
   The TN still uses plain connections to CNs until step 5.
   If nodes have IPv4 and IPv6 addresses, look for both.
5. Set `trusted-networks` to its final value, and restart the nodes one after the
   other: first the log nodes and the TN, then the CNs and proxies. A trusted node with both kinds of address
   needs an entry for each. The change is complete when the log has no
   `rpc connection refused` for a node of the cluster.

There is one TN, so commits fail for a short time at each of its two restarts, as
at any restart of the TN.

The log nodes and the TN must come first, because a node with certificate files
does not connect to a log node or TN without them.

## Limits

- **The trusted networks rely on the network.** Anybody who can send from a
  trusted address has full access to the TN and HAKeeper. List only networks that
  you control.
- **A server sees the last address on the way.** Behind NAT or a load balancer, all
  clients have the same address. Do not trust that address unless all clients
  behind it are trusted.
- **The raft and gossip ports of the log nodes do not change** (32000 and 32002).
  They are only used between log nodes. Keep these nodes in one private network,
  and do not open these ports to others.
- **Other connections do not change:** the gossip between CNs, which has the keys of
  cached data but not the data, and the HTTP status and metrics ports. MySQL
  connections, also those from the proxy to a CN, have their own TLS settings.
- **Tools that connect to HAKeeper**, such as an operator on Kubernetes, must run
  at a trusted address until they support certificates.
- **The log service can be a client of the TN.** Its data sync module, if used,
  opens plain transaction connections. The addresses of the log nodes must then
  be trusted.
- **There is no revocation list.** If a key is stolen, replace the CA as described in
  [Replacing the CA](#replacing-the-ca).
- **A renewed certificate needs a restart.** Certificates with a short lifetime, such
  as days or weeks, are therefore not practical.
- **TLS says which role and group a node has, not what it may do.** A CN with a valid
  certificate can do everything that a CN can do today, except join another group.

## Connections between CNs

This has two steps. The first needs no new files. The second only matters for CNs
with a [compute group](cn_compute_group.md).

### Step 1: mutual TLS between all CNs

A CN has listeners for query fragments (pipeline), locks, queries of its state and
shards. They follow the rule of the TN: plain from a trusted network, and mutual TLS
from any other address. They accept the certificates of CNs, the TN and proxies, and
the pipeline listener accepts only CNs.

`trusted-networks` in `[cn.security]` has the networks from which a CN accepts plain
connections. **Use the same list on the TN, the CNs and the proxies.** The TN uses a
plain connection to a CN in its list, and the CN must accept it.

As a client of another CN, a CN or proxy chooses as follows:

| Certificate files | Address of the CN | Connection |
|---|---|---|
| set | not trusted | TLS only |
| set | trusted | TLS, or plain if the other CN has no TLS |
| not set | trusted, or no `trusted-networks` | plain |
| not set | not trusted | none, with an error |

The second row lets a running cluster change one CN at a time. It falls back to
plain only if the other CN does not answer with TLS. A wrong certificate never
causes it. Somebody in the trusted network can force a plain connection, but
plain connections are allowed there anyway.

### Step 2: the compute group in the certificate

Without this step, a CN gets the group that its config file names. The CA now
confirms it: the certificate of a CN with a group also has the group as a URI.

| Group of the CN | URI (SAN) in the certificate |
|---|---|
| `analytics` of account `acc1` | `matrixone://compute-group/acc1/analytics` |
| shared group `analytics` | `matrixone://compute-group/analytics` |
| none | none, as before |

It is a URI because account names can have characters that a DNS name cannot have.
Such characters are percent-encoded. The DNS name `cn.matrixone.internal` stays. CNs
of a group can share one certificate or have one each.

The group is checked in three places. The account and the name must both match, and a
certificate without a group matches only a CN without a group.

1. **At startup.** A CN whose certificate is for another group does not start.
2. **When a CN joins.** HAKeeper refuses its heartbeat, so the CN does not become
   part of the cluster.
3. **When a query runs on several CNs.** Both sides of a pipeline connection check
   that the other one is in their group.

Other connections between CNs cross groups, so only the role is checked there. The
owner of the lock of a table can be any CN, `KILL`, `SHOW PROCESSLIST` and `mo_ctl`
go to all CNs, and shards are only on CNs without a group.

A plain connection from a trusted network has no certificate, so **the group is not
checked there**.

To move a CN to another group, give it a new certificate together with the new
setting and restart it.

### What this does not do

It controls who can join a group, and it prevents mistakes. It does not isolate
accounts from a CN that somebody has taken over. Each CN can still read the shared
storage and connect to the TN, which have the data of all accounts.

### Alternatives for the group

| Alternative | Why not |
|---|---|
| One certificate that all CNs of a group must share | A stolen key affects the whole group, and the log cannot tell the CNs apart. It is possible, but not required. |
| HAKeeper gives each CN a token | HAKeeper must first know which group a CN may join. It is a second kind of secret, and an address check fails behind NAT. |
| HAKeeper issues short-lived certificates, as SPIFFE/SPIRE does | HAKeeper must first know which group a CN may join. It also becomes a CA, with a signing key to protect and to replace. |
| One CA for each group | Locks and commands cross groups, so each node would need the CAs of all groups. |

## Alternatives

| Alternative | Why not |
|---|---|
| A shared key (`MO_TN_KEY`) | It does not encrypt, so TLS is needed as well. All CNs look the same, one leak affects all of them, and a change must reach every node at once. |
| TLS for the server and a token for the client | Two secrets to manage instead of one, with no benefit between servers. |
| A separate port for TLS | One more port for each listener, in the configuration, in HAKeeper and in firewalls. |
| Certificates with host names | They must change whenever an address changes, and they do not tell a CN from a TN. |
| Only a VPN or service mesh | It works today and stays possible, but not everybody has one. |

## Implementation

- `pkg/common/morpc`: the configuration, the listener wrapper, the choice of the
  client, and the loading of files. The result is part of `morpc.Config`, so
  clients and servers that are built from it need no change.
- `pkg/tnservice`, `pkg/cnservice`, `pkg/logservice`, `pkg/proxy`: the `security`
  section and its validation. `pkg/cnservice` also gives the setting to the pipeline
  server and client, and `pkg/logservice` checks the group in the heartbeat of a CN.
- `cmd/mo-service`: gives the setting to all HAKeeper clients of a process, and to
  the client of the remote file cache.
- `pkg/txn/rpc`, `pkg/vm/engine/tae/logtail/service`, `pkg/vm/engine/disttae`: the
  transaction server and the logtail server and client build their RPC endpoints
  themselves, and need the setting passed to them.

If the section is missing, none of this code runs for a connection.

## Tests

1. Each cell of the table in "Configuration", for a real connection, and trusted
   networks with IPv4 and IPv6 addresses.
2. Certificates: expired, from another CA, with the wrong role name, without the
   client usage, and a CN certificate used by a server.
3. A client that connects and sends nothing does not block other clients, and is
   closed after the time limit.
4. Files: a running service keeps what it read at startup, and a service with bad
   files does not start. In a planned change of the CA, nodes before and after each
   restart connect in both directions, and at the end the old certificates are
   refused.
5. A cluster in which no node trusts an address, with one CN without a group and two
   in a group: DDL, writes and reads work, locks cross groups, a query runs on both
   CNs of the group, a proxy finds HAKeeper through a discovery address, and the
   ports of all nodes close plain connections.
6. TPC-H and a write test, with plain and with TLS connections, to measure the
   cost.
7. Each pair of states that two CNs can have during the change, and no fallback to
   plain after a wrong certificate or group.
8. Groups: a CN with the certificate of another group, of another account with the
   same group name, or without a group cannot join or receive query fragments. Locks
   and commands still cross groups.

## How to get a certificate

A CN or proxy outside the trusted networks needs a certificate, and so do the TN
and the log nodes. This
is the common practice for a private CA, with the names that MatrixOne expects.

### What is needed

| File | Where | Secret |
|---|---|---|
| `ca.key` | only where certificates are issued | **yes, the most important one** |
| `ca.crt` | all nodes | no |
| `tn.key`, `tn.crt` | TN | the key |
| `cn.key`, `cn.crt` | CN | the key |
| `log.key`, `log.crt` | log service node | the key |
| `proxy.key`, `proxy.crt` | proxy | the key |

Requirements for a certificate:

- issued by the CA of this cluster
- the DNS name (SAN) of the role: `cn`, `tn`, `log` or `proxy`, followed by
  `.matrixone.internal`
- for a CN with a compute group, the URI (SAN) of the
  [group](#step-2-the-compute-group-in-the-certificate)
- extended key usage `serverAuth` **and** `clientAuth`
- PEM format, key without a passphrase

Use a separate CA for each cluster. Do not use a public CA: it does not issue
these names.

Choose one of the three ways below.

### With openssl

#### 1. Create the CA (once)

Do this on a safe machine that is not a node of the cluster.

```bash
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out ca.key
openssl req -x509 -new -key ca.key -sha256 -days 3650 \
  -subj "/O=MatrixOne/CN=mo-cluster-1 CA" \
  -addext "keyUsage = critical, keyCertSign, cRLSign" \
  -out ca.crt
```

#### 2. Create a key and a request on the CN

The key never leaves the CN. The name after `CN=` appears in the log of the TN,
so use one that identifies this node.

```bash
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out cn.key
openssl req -new -key cn.key -subj "/O=MatrixOne/CN=cn-1" -out cn.csr
```

Send `cn.csr` to the CA machine. It is not secret, but make sure that it really
comes from this CN.

#### 3. Sign the request on the CA machine

For a CN with a compute group, the last line of `cn.ext` also needs the
group:

```
subjectAltName = DNS:cn.matrixone.internal, URI:matrixone://compute-group/acc1/analytics
```

Check that this CN may be in the group before you sign: this is what gives it access.

```bash
cat > cn.ext <<EOF
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature
extendedKeyUsage = serverAuth, clientAuth
subjectAltName = DNS:cn.matrixone.internal
EOF

openssl x509 -req -in cn.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -sha256 -days 365 -extfile cn.ext -out cn.crt
```

Send `cn.crt` and `ca.crt` back to the CN.

For the TN, a log node or a proxy, do steps 2 and 3 with `tn`, `log` or `proxy`
instead of `cn`, also in the DNS name.

#### 4. Check and install

```bash
openssl verify -CAfile ca.crt -verify_hostname cn.matrixone.internal cn.crt

sudo install -d -m 755 /etc/mo/tls
sudo install -m 644 ca.crt cn.crt /etc/mo/tls/
sudo install -m 600 -o <user of mo-service> cn.key /etc/mo/tls/
```

Add this to the TOML file of the CN and restart it:

```toml
[cn.security]
ca-file   = "/etc/mo/tls/ca.crt"
cert-file = "/etc/mo/tls/cn.crt"
key-file  = "/etc/mo/tls/cn.key"
```

### On Kubernetes with cert-manager

cert-manager issues the certificates and renews them. Put the CA from step 1 into
a secret of type `kubernetes.io/tls` named `mo-ca`, and create an issuer and a
certificate for the CNs:

```yaml
apiVersion: cert-manager.io/v1
kind: Issuer
metadata:
  name: mo-ca
spec:
  ca:
    secretName: mo-ca
---
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: mo-cn
spec:
  secretName: mo-cn-tls
  commonName: mo-cn
  dnsNames: ["cn.matrixone.internal"]
  usages: ["digital signature", "server auth", "client auth"]
  duration: 17520h    # 2 years
  renewBefore: 8760h  # 1 year
  privateKey:
    algorithm: ECDSA
    size: 256
    rotationPolicy: Always
  issuerRef:
    name: mo-ca
    kind: Issuer
```

Create a `Certificate` in the same way for the TN, the log nodes and the proxies,
each with its own DNS name. For the CNs of a compute group, create one with another
name and secret, and add the group:

```yaml
  uris: ["matrixone://compute-group/acc1/analytics"]
```

cert-manager replaces the certificate after one year. The pods use the new one
after their next restart, so **restart all pods at least once in the following
year**, for example with an upgrade. The default lifetime of cert-manager, 90 days,
is too short for this. The CA must be valid for longer than the certificates.

Mount the secret, for example at `/etc/mo/tls`. The files are:

```toml
[cn.security]
ca-file   = "/etc/mo/tls/ca.crt"
cert-file = "/etc/mo/tls/tls.crt"
key-file  = "/etc/mo/tls/tls.key"
```

All CN pods share this certificate. For one certificate per pod, use the
cert-manager CSI driver.

### With an existing company CA

Vault, AWS Private CA, step-ca and similar services work if they issue the DNS
names above. Ask for an **intermediate CA that is used only for this cluster**,
and use it as `ca-file`. If `ca-file` is a CA that others also use, everybody who
can get these names from it can connect to the TN.

### Renewal

A service reads its files only when it starts. So issue a new certificate, replace
the files and restart the service **before the old certificate expires**. An
upgrade is a good time for this. Restart the nodes one after the other. The TN
interrupts commits for a short time, as at any restart.

```bash
openssl x509 -in /etc/mo/tls/cn.crt -noout -subject -enddate
```

This shows the file. The line `certificate loaded` in the log of the service shows
what the service uses.

An expired certificate does not interrupt open connections, but new ones fail.
Monitor the end date.

### Replacing the CA

**Planned**, before the CA expires. `ca-file` can contain several CAs, so nodes with
old and new files can work together during the change. In each step, replace the
files and restart all services, one after the other:

1. Create the new CA. Put both CA certificates into `ca-file`:
   `cat ca-new.crt ca-old.crt > ca.crt`.
2. Issue new certificates from the new CA for all nodes.
3. Remove the old CA from `ca-file`.

A step is complete when **every service has restarted with the new files**. A
service with bad files does not start, so the step is not complete until this is
fixed. Do not begin the next step before that. After step 2, also check that the
last `certificate loaded` line of each service has the new `issuer`. Give the new
CA another name (`CN`) than the old one, so that they can be told apart.

Each step restarts the TN once, which interrupts commits for a short time. To save
restarts, combine the steps with upgrades.

**After a theft** of `ca.key` or the key of a node, speed is more important than
availability:

1. Create a new CA, and issue new certificates for all nodes.
2. Replace all files, with only the new CA in `ca-file`.
3. Restart all services. The old certificates are refused by each service that has
   restarted. Until all have restarted, connections between old and new ones fail,
   so the cluster is not available during this time.

The change is complete when all services have restarted.

### If a connection fails

The reason is in the log of one of the two nodes:

| Message contains | Cause |
|---|---|
| `certificate signed by unknown authority` | `ca-file` is not the CA of the other node |
| `certificate is valid for ..., not tn.matrixone.internal` (or `log`) | wrong DNS name, or the address belongs to another kind of node |
| `certificate has expired or is not yet valid` | expired, renewed without a restart, or the clock of a node is wrong |
| `incompatible key usage` | `serverAuth` or `clientAuth` is missing |
| `first record does not look like a TLS handshake` | the other node has no certificate files, or an old version |
| `the certificate is for ..., not for ...` | the compute group in the certificate is not the one in the config file, or the two CNs are in different groups |
| `cannot connect to ...: the address is not in trusted-networks, and there are no certificate files` | set the three files on this node, or add the address of the other one |
| `bad certificate` (on the client) | the server refused the certificate; its log has the reason |
| `plain connection from an address that is not in trusted-networks` (on the server) | the client has no certificate files, or its address is missing in the list |
| `TLS connection, but this node has no certificate files` | set the three files on this node |
