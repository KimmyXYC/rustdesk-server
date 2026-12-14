#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
export LAB="$(mktemp -d)"
project="rdws-test-$$"
compose() { docker compose -p "$project" -f tests/ws/lab.yaml "$@"; }
cleanup() {
    compose down -v >/dev/null
    rm -rf "$LAB"
}
trap cleanup EXIT
mkdir "$LAB/tls"
openssl req -x509 -newkey rsa:2048 -nodes -subj /CN=rd.test \
    -addext subjectAltName=DNS:rd.test -addext basicConstraints=CA:FALSE \
    -keyout "$LAB/tls/test.key" -out "$LAB/tls/test.crt" -days 2 2>/dev/null
protoc -I libs/hbb_common/protos --descriptor_set_out="$LAB/r.pb" rendezvous.proto
if [ -z "${TEST_IMAGE:-}" ]; then
    docker build -t rd-ws-local:691a45e .
fi
docker build -t rd-probe:local tests/ws
compose up -d
ready() {
    for i in $(seq 1 30); do
        if compose exec -T probe python -c 'import probe; probe.online("12345678")' 2>/dev/null; then return; fi
        sleep 1
    done
    echo "hbbs did not become ready" >&2
    exit 1
}
ready
compose exec -T probe python -u probe.py
compose exec -T probe python -c 'import probe; probe.wait_for_shutdown()' &
watcher=$!
for i in $(seq 1 15); do
    if compose exec -T probe test -f /tmp/session-ready; then break; fi
    sleep 1
done
compose exec -T probe test -f /tmp/session-ready
compose restart hbbs
wait "$watcher"
ready
compose exec -T probe python -c 'import probe; probe.after_restart()'
if [ "${LOAD_MIB:-0}" -gt 0 ]; then
    compose exec -T probe python -u -c 'import probe, sys; probe.soak(int(sys.argv[1]))' "$LOAD_MIB"
fi
if [ "${IDLE_SECONDS:-0}" -gt 0 ]; then
    compose exec -T probe python -u probe.py "$IDLE_SECONDS"
fi
