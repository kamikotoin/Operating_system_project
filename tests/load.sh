#!/usr/bin/env bash
# Row 7: run against a live server with at least one worker (Ubuntu Bash 5).
set -eu
export LC_ALL=C

fail() { printf 'load: %s\n' "$*" >&2; exit 1; }
(( $# <= 2 )) || fail "usage: $0 [host [port]]"
root=$(cd -- "$(dirname -- "$0")/.." && pwd)
client=("$root/client" "${1:-127.0.0.1}" "${2:-5000}")
[[ -x ${client[0]} ]] || fail "build the client with make client"

tmp=$(mktemp -d)
cleanup() {
    local pid
    for pid in $(jobs -p); do kill -KILL "$pid" || :; done
    wait || :
    rm -rf -- "$tmp"
} 2>/dev/null
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# All clients in a phase share one absolute deadline, including a hung status call.
await_client() {
    local pid=$1 label=$2
    while kill -0 "$pid" 2>/dev/null; do
        (( ${EPOCHREALTIME/./} <= deadline )) || fail "$label exceeded the deadline"
        sleep 0.01
    done
    (( ${EPOCHREALTIME/./} <= deadline )) || fail "$label exceeded the deadline"
    wait "$pid" || fail "$label exited with code $?"
}

start=${EPOCHREALTIME/./}                    # microseconds
deadline=$((start + 2000000))
pids=()
for ((i=0; i<8; i++)); do
    "${client[@]}" submit 'sleep 2' 10 > "$tmp/$i" &
    pids+=("$!")
done
(( ${EPOCHREALTIME/./} - start <= 1000000 )) || fail 'launching eight clients took over one second'

for i in "${!pids[@]}"; do
    await_client "${pids[i]}" "submit $((i+1))"
done
submit_ms=$(( (${EPOCHREALTIME/./} - start) / 1000 ))

ids=()
declare -A seen=()
for i in "${!pids[@]}"; do
    IFS= read -r id < "$tmp/$i" || fail "submit $((i+1)) returned no ID line"
    [[ $id =~ ^T12-[1-9][0-9]*$ ]] || fail "invalid ID '$id'"
    [[ ! ${seen[$id]+present} ]] || fail "duplicate ID '$id'"
    seen[$id]=1
    ids+=("$id")
done

deadline=$((start + 25000000))
for id in "${ids[@]}"; do
    while :; do
        "${client[@]}" status "$id" > "$tmp/status" &
        await_client "$!" "status $id"
        IFS= read -r state < "$tmp/status" || fail "empty status for $id"
        case $state in
            "$id DONE 0") break ;;
            "$id QUEUED"|"$id RUNNING") sleep 0.1 ;;
            *) fail "unexpected status '$state' for $id" ;;
        esac
    done
done
elapsed_ms=$(( (${EPOCHREALTIME/./} - start) / 1000 ))
printf 'PASS load: 8 distinct IDs in %d ms, all DONE 0 in %d ms (%s)\n' \
    "$submit_ms" "$elapsed_ms" "${ids[*]}"
