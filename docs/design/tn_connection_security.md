# Trusted networks and mutual TLS for connections to the TN

- Status: proposed
- Issue: [#37189](https://github.com/matrixorigin/matrixone/issues/37189)

## Goal

Today the RPC connections between CNs and the TN are plain TCP, without
encryption or authentication. The TN should accept two kinds of connections:

1. From a **trusted network**: no encryption and no authentication, as today.
2. From **any other address**: encrypted, and both sides prove who they are.

A cluster that configures nothing behaves exactly as it does today.

The first part of this document is the design. The second part,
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

On a CN outside the trusted networks:

```toml
[cn.security]
ca-file   = "/etc/mo/tls/ca.crt"
cert-file = "/etc/mo/tls/cn.crt"
key-file  = "/etc/mo/tls/cn.key"
```

A CN inside a trusted network needs no configuration.

What the TN accepts:

| `trusted-networks` | Certificate files | Trusted address | Other address |
|---|---|---|---|
| not set | not set | - | plain, as today |
| set | not set | plain | refused |
| not set | set | - | TLS only |
| set | set | plain or TLS | TLS only |

- An entry is one IP address or a range in CIDR form. IPv4 and IPv6 both work.
- No address is trusted by default, not even loopback. A TN that shares a host
  with a CN lists `127.0.0.0/8`. Unix sockets are always trusted.
- A CN with certificate files always uses TLS to the TN, also from a trusted
  network. A CN without them always uses plain connections.
- The three files belong together. A service does not start if only some of them
  are set, if a file cannot be loaded, or if an entry of `trusted-networks` is
  invalid. `trusted-networks` in `[cn.security]` is also an error.

## Authentication

Both sides use **mutual TLS** with certificates from a private CA. This is what
etcd, Kubernetes, Consul, CockroachDB and TiDB use between their nodes.

A certificate names the **role** of the node, not its host:

| Node | DNS name in the certificate |
|---|---|
| TN | `tn.matrixone.internal` |
| CN | `cn.matrixone.internal` |

- A CN connects only to a server whose certificate is from the CA and has the TN
  name. A stolen CN certificate therefore cannot be used to pose as the TN.
- The TN accepts only clients whose certificate is from the CA and has the CN or
  the TN name. Other certificates of the same CA are refused.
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

The TN also opens connections to CNs, mainly to the lock service. They carry the
same kind of data, so they follow the same rule: **plain if the address of the CN
is in `trusted-networks`, otherwise TLS**. For this, a CN with certificate files
accepts TLS on its lock, query and shard listeners. It still accepts plain
connections there, because the other CNs use them.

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
- The lock, query and shard clients of a CN talk to the TN and to other CNs. They
  use TLS if the address belongs to a TN in the cluster information.
- The clients of the TN compare the address with `trusted-networks`. A host name
  is resolved first, and all of its addresses must be trusted. Otherwise, and if
  it cannot be resolved, the TN uses TLS.

There is no fallback from TLS to plain. If the handshake fails, the connection
fails.

### Certificate renewal

A service reads its files again when they change, and uses them for the next
connection. A renewal needs no restart. If the new files cannot be loaded, it
logs an error and keeps the old ones. Open connections are not interrupted.

`trusted-networks` is read only at startup.

## Changing a running cluster

1. Upgrade all nodes to a version with this feature. Do this before adding the
   section to any file.
2. On the TN, set the certificate files and `trusted-networks = ["0.0.0.0/0"]`,
   and restart it. It now accepts plain and TLS connections from everywhere.
3. On each CN outside the trusted networks, set the certificate files and restart
   it. It now uses TLS.
4. Look for `rpc connection accepted` with `"tls": false` in the log of the TN.
   These should come only from the networks to be trusted.
5. Set `trusted-networks` to its final value and restart the TN.

The TN must come before the CNs, because a CN with certificate files does not
connect to a TN without them.

## Limits

- **The trusted networks rely on the network.** Anybody who can send from a
  trusted address has full access to the TN. List only networks that you control.
- **The TN sees the last address on the way.** Behind NAT or a load balancer, all
  clients have the same address. Do not trust that address unless all clients
  behind it are trusted.
- **Other connections do not change.** Plain, without authentication:
  - between CNs, and between the proxy and CNs (MySQL connections have their own
    TLS settings)
  - to the log service and HAKeeper, from CNs and from the TN
  - the HTTP status and metrics port

  A CN outside the trusted networks also needs HAKeeper. Until it is covered, use
  a VPN or a TLS tunnel for that part. A false TN address from HAKeeper does not
  help an attacker, because the server there has no TN certificate.
- **The log service can be a client of the TN.** Its data sync module, if used,
  opens plain transaction connections. The addresses of the log nodes must then
  be trusted.
- **There is no revocation list.** Use short lifetimes. If a key is stolen, replace
  the CA as described in [Replacing the CA](#replacing-the-ca).
- **TLS says which role a node has, not what it may do.** A CN with a valid
  certificate can do everything that a CN can do today.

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
- `pkg/tnservice`, `pkg/cnservice`: the `security` section and its validation.
- `pkg/txn/rpc`, `pkg/vm/engine/tae/logtail/service`, `pkg/vm/engine/disttae`: the
  transaction server and the logtail server and client build their RPC endpoints
  themselves, and need the setting passed to them.

If the section is missing, none of this code runs for a connection.

## Tests

1. Each cell of the table in "Configuration", for a real connection.
2. Certificates: expired, from another CA, with the wrong role name, without the
   client usage, and a CN certificate used by a server.
3. A client that connects and sends nothing does not block other clients, and is
   closed after the time limit.
4. Files that change: new certificate, new CA, and files that do not match.
5. A cluster in which the TN trusts no address and the CN has a certificate: DDL,
   writes, reads and locks work, and each port of the TN closes plain
   connections.
6. TPC-H and a write test, with plain and with TLS connections, to measure the
   cost.

## How to get a certificate

A CN outside the trusted networks needs a certificate, and so does the TN. This
is the common practice for a private CA, with the names that MatrixOne expects.

### What is needed

| File | Where | Secret |
|---|---|---|
| `ca.key` | only where certificates are issued | **yes, the most important one** |
| `ca.crt` | TN and CNs | no |
| `tn.key`, `tn.crt` | TN | the key |
| `cn.key`, `cn.crt` | CN | the key |

Requirements for a certificate:

- issued by the CA of this cluster
- DNS name (SAN) `cn.matrixone.internal` for a CN, `tn.matrixone.internal` for a TN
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

For the TN, do steps 2 and 3 with `tn` instead of `cn`, also in the DNS name.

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
  duration: 2160h    # 90 days
  renewBefore: 720h  # 30 days
  privateKey:
    algorithm: ECDSA
    size: 256
    rotationPolicy: Always
  issuerRef:
    name: mo-ca
    kind: Issuer
```

Create a second `Certificate` for the TN with the name `tn.matrixone.internal`.
Mount the secret as a directory, for example at `/etc/mo/tls`, and not with
`subPath`, because such mounts are not updated. The files are:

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

Issue a new certificate before the old one expires, and replace the files. A
restart is not needed: the next connection uses the new files. Write the new files
next to the old ones and rename them, so that no half-written file is read.

```bash
openssl x509 -in /etc/mo/tls/cn.crt -noout -subject -enddate
```

An expired certificate does not interrupt open connections, but new ones fail.
Monitor the end date.

### Replacing the CA

Do this before the CA expires, or at once if `ca.key` or the key of a node was
stolen. `ca-file` can contain several CAs, so a planned change needs no downtime:

1. Create the new CA. Put both CA certificates into `ca-file` on all nodes:
   `cat ca-new.crt ca-old.crt > ca.crt`.
2. Issue new certificates from the new CA for all nodes.
3. Remove the old CA from `ca-file` on all nodes.
4. Restart the TN. Only this closes connections that were opened with an old
   certificate.

After a theft, do not wait between these steps.

### If a connection fails

The reason is in the log of the CN or the TN:

| Message contains | Cause |
|---|---|
| `certificate signed by unknown authority` | `ca-file` is not the CA of the other node |
| `certificate is valid for ..., not tn.matrixone.internal` | wrong DNS name, or the address is not a TN |
| `certificate has expired or is not yet valid` | expired, or the clock of a node is wrong |
| `incompatible key usage` | `serverAuth` or `clientAuth` is missing |
| `first record does not look like a TLS handshake` | the TN has no certificate files, or an old version |
| `bad certificate` (on the CN) | the TN refused the certificate; its log has the reason |
| `plain connection from an address that is not in trusted-networks` (on the TN) | the CN has no certificate files, or its address is missing in the list |
| `TLS connection, but this node has no certificate files` | set the three files on this node |
