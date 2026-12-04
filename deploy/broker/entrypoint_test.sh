#!/bin/sh
# The entrypoint resolves flags without starting a broker when
# CAMUS_ENTRYPOINT_DRY_RUN=1. These checks are the Railway cases: no
# arguments bind $PORT, a platform command name is not broker flags, and
# flags that already name an address are left alone.
set -eu

root=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
entry="$root/docker-entrypoint.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

dry() {
    CAMUS_ENTRYPOINT_DRY_RUN=1 CAMUS_DATA_DIR="$tmp/data" "$entry" "$@"
}

has_line() {
    printf '%s\n' "$1" | grep -F -x -e "$2" >/dev/null
}

want() {
    if ! has_line "$1" "$2"; then
        printf 'missing line: %s\nin:\n%s\n' "$2" "$1" >&2
        exit 1
    fi
}

no_args=$(PORT=4321 dry)
want "$no_args" 'auto=1'
want "$no_args" "data=$tmp/data"
want "$no_args" '--http-addr'
want "$no_args" '0.0.0.0:4321'
want "$no_args" '--dev-plaintext'

kept=$(PORT=4321 dry --node-id 2 --http-addr 0.0.0.0:18002 --data-dir "$tmp/kept" --dev-plaintext)
want "$kept" 'auto=0'
want "$kept" "data=$tmp/kept"
want "$kept" '0.0.0.0:18002'
if has_line "$kept" '0.0.0.0:4321'; then
    printf 'entrypoint overrode an explicit --http-addr\n' >&2
    exit 1
fi

ignored=$(PORT=7777 dry camus-broker)
want "$ignored" 'auto=1'
want "$ignored" '0.0.0.0:7777'

named=$(PORT=6666 dry /usr/local/bin/camus-broker --node-id 3 --kafka-addr 0.0.0.0:9092)
want "$named" 'auto=0'
want "$named" '--node-id'
want "$named" '3'
want "$named" '0.0.0.0:6666'

filled=$(PORT=5555 dry --node-id 4)
want "$filled" 'auto=0'
want "$filled" '0.0.0.0:5555'
want "$filled" "data=$tmp/data"

bin=$tmp/bin
mkdir -p "$bin"
cat > "$bin/camus-broker" << 'EOF'
#!/bin/sh
printf '%s\n' "$*" > "$CAMUS_TEST_OUT"
exit 7
EOF
chmod +x "$bin/camus-broker"

set +e
CAMUS_TEST_OUT=$tmp/exec PATH="$bin:$PATH" CAMUS_DATA_DIR="$tmp/data" PORT=5555 \
    "$entry" --node-id 4 >"$tmp/exec-err" 2>&1
status=$?
set -e
if [ "$status" -ne 7 ]; then
    printf 'entrypoint exit %s, wanted the broker status 7\n' "$status" >&2
    cat "$tmp/exec-err" >&2
    exit 1
fi
grep -q '0.0.0.0:5555' "$tmp/exec"
grep -q 'camus-entrypoint:' "$tmp/exec-err"

printf 'entrypoint ok\n'
