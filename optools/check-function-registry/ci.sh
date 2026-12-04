#!/usr/bin/env bash
# Run in the trusted workflow checkout. The compared revisions are read as data.
set -euo pipefail

base_branch=${1:?expected target branch}
base=${2:?expected target commit}
head=${3:?expected candidate commit}
# Immutable snapshots from the original cross-branch inventory. A new change
# on either side must not be grandfathered as a pre-existing difference.
release_base=6c05e42f9f660a207077b050b8ec285ccf3f8103 # v4.2.9
case "$base_branch" in
  main) peer=4.2-dev; peer_base=91c07b2f4d2a744fb42d96d42e8d3df4e0c6404c ;;
  4.2-dev) peer=main; peer_base=a5221e4b2a5c73c4591a72693f84282344b448ff ;;
  *) echo "Unsupported registry branch: $base_branch" >&2; exit 1 ;;
esac
release=$(git ls-remote --refs --tags origin 'refs/tags/v4.2.*' |
  awk '$2 ~ /^refs\/tags\/v4\.2\.[0-9]+$/ {print $2}' | sort -V | tail -1)
[[ -n "$release" ]] || { echo "No stable 4.2 release found" >&2; exit 1; }
fetch_options=()
if [[ $(git rev-parse --is-shallow-repository) == true ]]; then
  fetch_options+=(--depth=1 --filter=blob:none)
fi
missing=()
for ref in "$base" "$head" "$release_base" "$peer_base"; do
  GIT_NO_LAZY_FETCH=1 git rev-parse --verify --quiet --end-of-options "$ref^{commit}" >/dev/null || missing+=("$ref")
done
git fetch -q --no-tags "${fetch_options[@]}" origin "${missing[@]}" \
  "+$release:refs/registry/release" "+refs/heads/$peer:refs/registry/peer"
release_sha=$(git rev-parse 'refs/registry/release^{commit}')
peer_sha=$(git rev-parse 'refs/registry/peer^{commit}')
echo "Release $release ($release_sha), peer $peer ($peer_sha), candidate $head"
GO111MODULE=off go run ./optools/check-function-registry/main.go \
  -base "$base" -release-base "$release_base" -peer-base "$peer_base" "$release_sha" "$head" "$peer_sha"
