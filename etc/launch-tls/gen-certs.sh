#!/usr/bin/env bash
# Creates a CA and the certificates of the nodes for etc/launch-tls. For local tests
# only: for a real cluster, see docs/design/tn_connection_security.md.
#
# Usage: gen-certs.sh [directory]     default: certs, next to this script
#
# It keeps the files if all of them are good for 30 more days. Otherwise it replaces
# the directory. The key of the CA is deleted after use, so nobody can issue another
# certificate for this cluster.
set -euo pipefail

dir="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/certs}"
roles="log tn cn"
days=365
min_seconds=$((30 * 24 * 3600))

good() {
  local role
  for role in $roles; do
    [ -s "$dir/$role.key" ] &&
      openssl verify -CAfile "$dir/ca.crt" "$dir/$role.crt" &&
      openssl x509 -in "$dir/$role.crt" -noout -checkend "$min_seconds" || return 1
  done
}

if good >/dev/null 2>&1; then
  echo "certificates in $dir are still good"
  exit 0
fi

# Never delete a directory that has something else in it.
if [ -d "$dir" ]; then
  for file in $(ls -A "$dir"); do
    case "$file" in
      ca.crt | log.crt | log.key | tn.crt | tn.key | cn.crt | cn.key) ;;
      *) echo "$dir has other files, such as $file: not replaced" >&2; exit 1 ;;
    esac
  done
fi

umask 077
mkdir -p "$(dirname "$dir")"
work="$(mktemp -d "$dir.XXXXXX")"
trap 'rm -rf "$work"' EXIT

new_key() {
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$1" 2>/dev/null
}

new_key "$work/ca.key"
openssl req -x509 -new -key "$work/ca.key" -sha256 -days "$days" \
  -subj "/O=MatrixOne/CN=launch-tls test CA" \
  -addext "keyUsage = critical, keyCertSign, cRLSign" \
  -out "$work/ca.crt"

for role in $roles; do
  new_key "$work/$role.key"
  openssl req -new -key "$work/$role.key" -subj "/O=MatrixOne/CN=launch-tls $role" \
    -out "$work/$role.csr"
  cat >"$work/$role.ext" <<EOF
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature
extendedKeyUsage = serverAuth, clientAuth
subjectAltName = DNS:$role.matrixone.internal
EOF
  openssl x509 -req -in "$work/$role.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" \
    -CAcreateserial -sha256 -days "$days" -extfile "$work/$role.ext" \
    -out "$work/$role.crt" 2>/dev/null
done

rm -f "$work"/ca.key "$work"/*.csr "$work"/*.ext "$work"/*.srl
rm -rf "$dir"
mv "$work" "$dir"
echo "created certificates in $dir"
