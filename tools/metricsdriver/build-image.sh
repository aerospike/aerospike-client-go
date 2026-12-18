#!/usr/bin/env bash
# Build the Go metrics conformance image (see Dockerfile).
#
#   tools/metricsdriver/build-image.sh CONFORMANCE_REPO [TAG] [--platform linux/amd64,linux/arm64 --push]
#
# CONFORMANCE_REPO is a checkout of aerospike-client-conformance at the commit
# this client pins. Extra arguments go to `docker buildx build` (for a
# multi-arch push to JFrog, pass --platform and --push).
set -euo pipefail

conformance=${1:?usage: build-image.sh CONFORMANCE_REPO [TAG] [buildx args...]}
tag=${2:-aerospike-go-metrics-conformance:dev}
shift $(( $# >= 2 ? 2 : 1 ))

go_repo=$(cd "$(dirname "$0")/../.." && pwd)
ctx=$(mktemp -d)
trap 'rm -rf "$ctx"' EXIT

mkdir -p "$ctx/go" "$ctx/conformance"
# The Go working tree as it is, uncommitted changes included, without .git.
tar -C "$go_repo" --exclude=.git -cf - . | tar -C "$ctx/go" -xf -
cp -r "$conformance/metrics" "$ctx/conformance/metrics"
git -C "$conformance" rev-parse HEAD > "$ctx/conformance/COMMIT" 2>/dev/null || echo unknown > "$ctx/conformance/COMMIT"

if [ $# -gt 0 ]; then
	docker buildx build -f "$go_repo/tools/metricsdriver/Dockerfile" -t "$tag" "$@" "$ctx"
else
	docker build -f "$go_repo/tools/metricsdriver/Dockerfile" -t "$tag" "$ctx"
fi
