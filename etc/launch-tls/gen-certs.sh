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
dir="${dir%/}" # with a slash at the end, a link looks like its target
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

refuse() {
  echo "$dir is not replaced: $1" >&2
  exit 1
}

files=(ca.crt)
for role in $roles; do files+=("$role.crt" "$role.key"); done

own_file() {
  local file
  for file in "${files[@]}"; do
    [ "$1" != "$file" ] || return 0
  done
  return 1
}

# Replace only a real directory that has nothing but the files of this script.
check_target() {
  [ -e "$dir" ] || [ -L "$dir" ] || return 0
  [ -d "$dir" ] && [ ! -L "$dir" ] || refuse "it is not a directory"
  # A glob does not report errors. It does keep names with spaces or newlines whole.
  ls -A "$dir" >/dev/null || refuse "it cannot be read"
  local path entry
  shopt -s nullglob dotglob
  for path in "$dir"/*; do
    entry="${path##*/}"
    own_file "$entry" || refuse "it has another file, $entry"
    [ -f "$path" ] && [ ! -L "$path" ] || refuse "$entry is not a regular file"
  done
  shopt -u nullglob dotglob
}
check_target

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
check_target # again, it can have changed
if [ -d "$dir" ]; then
  # Not rm -r: rmdir fails if something else is in the directory by now.
  for file in "${files[@]}"; do rm -f "$dir/$file"; done
  rmdir "$dir"
fi
mv "$work" "$dir"
echo "created certificates in $dir"
