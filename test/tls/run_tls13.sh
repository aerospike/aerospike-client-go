#!/usr/bin/env bash
#
# TLS 1.3 beside TLS 1.2, against a real server. Not part of CI.
#
# For each `protocols` setting of the server: generate a CA, a server
# certificate and two client certificates with openssl, start one Aerospike
# Enterprise container that asks every client for a certificate and has
# access control off, run the "Real TLS 1.3 server" specs against it, then
# remove the container.
#
# The last spec of each run puts client.crt on the server's cert-blacklist,
# which the server reads again every second (tls-refresh-period 1), so it is
# run on its own after the others.
#
# The server must know TLS 1.3 (protocols TLSv1.3): 8.2.1 or later.
#
# Required environment:
#   TLS13_SUITE_HOST, TLS13_SUITE_PORT  plain-text server the root suite connects to before its specs run
# Optional environment:
#   AEROSPIKE_IMAGE          Enterprise server image (default .../aerospike-server-enterprise:8.2.1.0)
#   AEROSPIKE_FEATURES_FILE  feature-key file, mounted read-only when set
#   TLS13_PORT               host port mapped to the container TLS port 4333 (default 4333)
#   TLS13_CONTAINER          container name (default aerospike-go-tls13-real)
#   TLS13_WORK_DIR           certificates and logs; must be shared with the container engine
#                            (default $HOME/.cache/aerospike-go-tls13)
#   CONTAINER_ENGINE         docker (default) or podman
#
# Usage: test/tls/run_tls13.sh [run ...]   (no arguments runs every run: tls13 tls12 both)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
WORK_DIR="${TLS13_WORK_DIR:-$HOME/.cache/aerospike-go-tls13}"
IMAGE="${AEROSPIKE_IMAGE:-artifact.aerospike.io/database-docker-test-local/aerospike-server-enterprise:8.2.1.0}"
PORT="${TLS13_PORT:-4333}"
CONTAINER="${TLS13_CONTAINER:-aerospike-go-tls13-real}"
ENGINE="${CONTAINER_ENGINE:-docker}"
TLS_NAME="tls13.example.com"

die() {
	echo "ERROR: $*" >&2
	exit 2
}

command -v "$ENGINE" >/dev/null 2>&1 || die "$ENGINE CLI not found"
"$ENGINE" info >/dev/null 2>&1 || die "$ENGINE daemon not reachable"
command -v openssl >/dev/null 2>&1 || die "openssl not found"
[ -n "${TLS13_SUITE_HOST:-}" ] || die "TLS13_SUITE_HOST is not set"
[ -n "${TLS13_SUITE_PORT:-}" ] || die "TLS13_SUITE_PORT is not set"
if [ -n "${AEROSPIKE_FEATURES_FILE:-}" ]; then
	[ -r "$AEROSPIKE_FEATURES_FILE" ] || die "AEROSPIKE_FEATURES_FILE '$AEROSPIKE_FEATURES_FILE' is not readable"
fi

remove() {
	local i
	for i in 1 2 3 4 5; do
		"$ENGINE" rm -f "$CONTAINER" >/dev/null 2>&1 || true
		"$ENGINE" container inspect "$CONTAINER" >/dev/null 2>&1 || return 0
		sleep 1
	done
	echo "WARNING: container $CONTAINER was not removed" >&2
}
trap remove EXIT
trap 'exit 130' INT TERM

# name|the server's protocols setting
RUNS=(
	"tls13|TLSv1.3"
	"tls12|TLSv1.2"
	"both|TLSv1.2,+TLSv1.3"
)

if [ $# -gt 0 ]; then
	SELECTED=()
	for want in "$@"; do
		found=0
		for r in "${RUNS[@]}"; do
			if [ "${r%%|*}" = "$want" ]; then
				SELECTED+=("$r")
				found=1
			fi
		done
		[ $found = 1 ] || die "unknown run '$want'"
	done
	RUNS=("${SELECTED[@]}")
fi

rm -rf "$WORK_DIR"
mkdir -p "$WORK_DIR"

# A certificate signed by the run's CA: file stem, subject CN, extensions.
gen_cert() {
	local dir="$1" stem="$2" cn="$3" ext="$4"

	printf '[v3_req]\n%s\n' "$ext" > "$dir/$stem.ext"
	openssl req -newkey rsa:2048 -nodes \
		-keyout "$dir/$stem.key" -out "$dir/$stem.csr" \
		-subj "/CN=$cn" 2>/dev/null
	openssl x509 -req -in "$dir/$stem.csr" \
		-CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial \
		-out "$dir/$stem.crt" -days 365 -extensions v3_req -extfile "$dir/$stem.ext" 2>/dev/null
	rm -f "$dir/$stem.csr" "$dir/$stem.ext"
}

gen_certs() {
	local dir="$1"

	openssl req -x509 -newkey rsa:2048 -nodes \
		-keyout "$dir/ca.key" -out "$dir/ca.crt" -days 365 \
		-subj "/CN=Aerospike-Server-Test-CA" 2>/dev/null
	gen_cert "$dir" server "$TLS_NAME" "subjectAltName = DNS:$TLS_NAME"
	# `client` is the one the blacklist spec refuses; `checker` stays accepted.
	gen_cert "$dir" client tls13-client "extendedKeyUsage = clientAuth"
	gen_cert "$dir" checker tls13-checker "extendedKeyUsage = clientAuth"
	rm -f "$dir"/*.srl
	printf '# serial numbers of refused client certificates\n' > "$dir/blacklist.txt"
	chmod 644 "$dir"/*
}

write_conf() {
	local dir="$1" protocols="$2" features=""
	[ -z "${AEROSPIKE_FEATURES_FILE:-}" ] || features="    feature-key-file /etc/aerospike/features.conf"
	cat > "$dir/aerospike.conf" <<EOF
service {
$features
    cluster-name docker
    proto-fd-max 15000
    tls-refresh-period 1
}

logging {
    console {
        context any info
    }
}

network {
    tls $TLS_NAME {
        cert-file /etc/aerospike/tls/server.crt
        key-file  /etc/aerospike/tls/server.key
        ca-file   /etc/aerospike/tls/ca.crt
        protocols $protocols
        cert-blacklist /etc/aerospike/tls/blacklist.txt
    }
    service {
        address any
        port 3000
        tls-port 4333
        tls-authenticate-client any
        tls-name $TLS_NAME
    }
    heartbeat {
        mode mesh
        port 3002
    }
    fabric {
        port 3001
    }
}

namespace test {
    replication-factor 1
    storage-engine memory {
        data-size 1G
    }
}
EOF
}

wait_ready() {
	local i
	for i in $(seq 1 60); do
		if [ "$("$ENGINE" inspect -f '{{.State.Running}}' "$CONTAINER" 2>/dev/null)" != "true" ]; then
			"$ENGINE" logs "$CONTAINER" 2>&1 | tail -30 >&2
			die "container $CONTAINER exited"
		fi
		if "$ENGINE" logs "$CONTAINER" 2>&1 | grep -E "rebalanced:|migrations: complete" >/dev/null; then
			sleep 1
			return 0
		fi
		sleep 1
	done
	"$ENGINE" logs "$CONTAINER" 2>&1 | tail -30 >&2
	die "container $CONTAINER not ready after 60s"
}

SUMMARY=()
FAILED=0

for r in "${RUNS[@]}"; do
	IFS='|' read -r name protocols <<< "$r"
	dir="$WORK_DIR/$name"
	mkdir -p "$dir"

	gen_certs "$dir"
	write_conf "$dir" "$protocols"
	serial="$(openssl x509 -in "$dir/client.crt" -noout -serial | cut -d= -f2)"

	echo
	echo "=== RUN $name (server protocols $protocols)"

	remove
	features_mount=()
	[ -z "${AEROSPIKE_FEATURES_FILE:-}" ] || features_mount=(-v "$AEROSPIKE_FEATURES_FILE:/etc/aerospike/features.conf:ro")
	"$ENGINE" run -d --name "$CONTAINER" -p "127.0.0.1:$PORT:4333" --ulimit nofile=15000 \
		-v "$dir:/etc/aerospike/tls:ro" "${features_mount[@]+"${features_mount[@]}"}" \
		--entrypoint asd "$IMAGE" --foreground --config-file /etc/aerospike/tls/aerospike.conf >/dev/null
	wait_ready

	# The spec that blacklists the client certificate goes last.
	for spec in "default settings|a client limited" "a refused client certificate"; do
		log="$dir/test-${spec%% *}.log"
		set +e
		(cd "$ROOT_DIR" && TLS13_SERVER="$protocols" TLS13_DIR="$dir" TLS13_CLIENT_SERIAL="$serial" \
			TLS13_NAME="$TLS_NAME" TLS13_HOST=127.0.0.1 TLS13_PORT="$PORT" TLS13_NAMESPACE=test \
			go run github.com/onsi/ginkgo/v2/ginkgo --no-color -v --focus="Real TLS 1.3 server ($spec)" . \
			-- -h "$TLS13_SUITE_HOST" -p "$TLS13_SUITE_PORT") > "$log" 2>&1
		rc=$?
		set -e

		grep -E "TLS13-RESULT|TLS13-SAMPLE" "$log" | sed 's/^ */  /' || true
		grep -E "^Ran [0-9]+ of [0-9]+ Specs" "$log" | tail -1 | sed 's/^/  /' || echo "  no 'Ran' line"
		grep -E "\[FAILED\]" -A3 "$log" | head -8 | sed 's/^/  /' || true
		if [ "$rc" -eq 0 ]; then
			status=PASS
		else
			status=FAIL
			FAILED=$((FAILED + 1))
		fi
		SUMMARY+=("$(printf '%-6s %-18s %-34s %s' "$name" "$protocols" "$spec" "$status")")
	done

	remove
done

echo
echo "=== SUMMARY (run, server protocols, specs, status)"
for s in "${SUMMARY[@]}"; do
	echo "$s"
done
echo "in-doubt writes the server never read:"
for r in "${RUNS[@]}"; do
	name="${r%%|*}"
	grep -ho "check=refused-certificate.*" "$WORK_DIR/$name/test-a.log" 2>/dev/null | sed "s/^/  $name: /" || echo "  $name: no result"
done
echo "failed: $FAILED"

[ $FAILED -eq 0 ]
