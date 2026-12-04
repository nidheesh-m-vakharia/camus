#!/bin/sh
# Start camus-broker. With no broker flags, listen on $PORT (or 18001) and
# 9092 and form a one-node group. A platform start command is arguments to
# this script: a command name is not broker flags, so it is dropped and the
# defaults run. Otherwise missing --http-addr and --data-dir are filled in.
# Compose passes the flags itself.
#
# The image starts this as root. A mounted volume at the data directory is
# root-owned, so chown it, then drop to camus. CAMUS_ENTRYPOINT_DRY_RUN=1
# prints the resolved flags and exits; the entrypoint test uses it.
set -eu

log() {
    printf '%s\n' "$*" >&2
}

log "camus-entrypoint: uid=$(id -u) argc=$#"

# Railway and other platforms pass their start command through. A leading
# program name is not a flag. Drop known names and keep any flags after
# them. Anything else is not a broker invocation.
while [ "$#" -gt 0 ]; do
    case "$1" in
        -*)
            break
            ;;
        camus-broker | */camus-broker | docker-entrypoint.sh | */docker-entrypoint.sh)
            log "camus-entrypoint: skipping command name: $1"
            shift
            ;;
        *)
            log "camus-entrypoint: ignoring start command: $*"
            set --
            break
            ;;
    esac
done

auto=0
if [ "$#" -eq 0 ]; then
    auto=1
    set -- \
        --node-id "${CAMUS_NODE_ID:-1}" \
        --http-addr "${CAMUS_HTTP_ADDR:-0.0.0.0:${PORT:-18001}}" \
        --kafka-addr "${CAMUS_KAFKA_ADDR:-0.0.0.0:9092}" \
        --data-dir "${CAMUS_DATA_DIR:-/data}" \
        --dev-plaintext \
        --allow-non-loopback
else
    http_set=0
    data_set=0
    for arg in "$@"; do
        case "$arg" in
            --http-addr | --http-addr=*) http_set=1 ;;
            --data-dir | --data-dir=*) data_set=1 ;;
        esac
    done
    if [ "$http_set" -eq 0 ]; then
        set -- "$@" --http-addr "${CAMUS_HTTP_ADDR:-0.0.0.0:${PORT:-18001}}"
    fi
    if [ "$data_set" -eq 0 ]; then
        set -- "$@" --data-dir "${CAMUS_DATA_DIR:-/data}"
    fi
fi

data_dir=${CAMUS_DATA_DIR:-/data}
prev=
for arg in "$@"; do
    case "$prev" in
        --data-dir) data_dir=$arg ;;
    esac
    case "$arg" in
        --data-dir=*) data_dir=${arg#--data-dir=} ;;
    esac
    prev=$arg
done

export CAMUS_AUTO_INIT="${CAMUS_AUTO_INIT:-$auto}"

if [ "${CAMUS_ENTRYPOINT_DRY_RUN:-}" = 1 ]; then
    printf 'auto=%s\n' "$CAMUS_AUTO_INIT"
    printf 'data=%s\n' "$data_dir"
    printf '%s\n' "$@"
    exit 0
fi

if [ "$(id -u)" -eq 0 ]; then
    mkdir -p "$data_dir"
    owner=$(stat -c '%u' "$data_dir")
    camus_uid=$(id -u camus)
    if [ "$owner" != "$camus_uid" ]; then
        chown -R camus:camus "$data_dir"
        log "camus-entrypoint: chowned $data_dir to camus"
    fi
    log "camus-entrypoint: dropping to camus"
    exec setpriv --reuid=camus --regid=camus --init-groups --inh-caps=-all -- "$0" "$@"
fi

log "camus-entrypoint: camus-broker $*"

if [ "$CAMUS_AUTO_INIT" != "1" ]; then
    exec camus-broker "$@"
fi

camus-broker "$@" &
pid=$!
trap 'kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true' INT TERM

http_port=18001
prev=
for arg in "$@"; do
    case "$arg" in
        --http-addr=*) http_port=${arg##*:} ;;
    esac
    if [ "$prev" = "--http-addr" ]; then
        http_port=${arg##*:}
    fi
    prev=$arg
done

i=0
while [ "$i" -lt 50 ]; do
    # A dead child is a zombie until wait. kill -0 still succeeds for one,
    # so read the state from /proc when this is Linux.
    exited=0
    if [ -r "/proc/$pid/stat" ]; then
        proc_stat=$(cat "/proc/$pid/stat")
        proc_state=${proc_stat#*") "}
        proc_state=${proc_state%% *}
        if [ "$proc_state" = Z ]; then
            exited=1
        fi
    elif ! kill -0 "$pid" 2>/dev/null; then
        exited=1
    fi
    if [ "$exited" -eq 1 ]; then
        log "camus-entrypoint: broker exited before it was ready"
        wait "$pid" || exit $?
        exit 0
    fi
    if curl -sf "http://127.0.0.1:${http_port}/admin/metrics" >/dev/null; then
        break
    fi
    i=$((i + 1))
    sleep 0.2
done

node_id=${CAMUS_NODE_ID:-1}
curl -sf -X POST "http://127.0.0.1:${http_port}/admin/init" \
    -H 'content-type: application/json' \
    -d "[{\"id\":${node_id},\"addr\":\"127.0.0.1:${http_port}\"}]" \
    || log "camus-entrypoint: init did not answer; the broker is still running"

wait "$pid"
