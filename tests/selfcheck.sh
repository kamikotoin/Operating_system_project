#!/usr/bin/env bash
# Details 1 §5.4 and Details 2 §4. Run from any directory on Ubuntu.
set -euo pipefail
export LC_ALL=C
root=$(cd -- "$(dirname -- "$0")/.." && pwd)
port=${1:-5000}
[[ $port =~ ^[1-9][0-9]{0,4}$ && $port -le 65535 ]] || { echo "Usage: $0 [port]" >&2; exit 2; }
tmp=$(mktemp -d)
server=
worker=
row=1

fail() { echo "FAIL $row: $*" >&2; exit 1; }
pass() { printf 'PASS %2d  %s\n' "$row" "$*"; row=$((row + 1)); }
cleanup() {
    local rc=$? pid i
    trap - EXIT
    if ((rc)); then
        echo "Stopped at row $row. Last program messages:" >&2
        tail -n 8 server.log worker.log >&2 2>/dev/null || true
    fi
    # Stop only the processes that this test started.
    for pid in "$worker" "$server"; do
        [[ $pid ]] || continue
        kill -TERM "$pid" 2>/dev/null || true
        for ((i=0; i<100; i++)); do
            kill -0 "$pid" 2>/dev/null || break
            sleep 0.02
        done
        kill -KILL "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
    rm -rf -- "$tmp"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

wait_for_line() {
    local pid=$1 log=$2 line=$3 i
    for ((i=0; i<100; i++)); do
        kill -0 "$pid" 2>/dev/null || fail "startup failed, check $log"
        if grep -Fxq "$line" "$log"; then return; fi
        sleep 0.02
    done
    fail "missing startup message: $line"
}
start_server() {
    "$root/server" "$port" >server.log 2>&1 &
    server=$!
    wait_for_line "$server" server.log "server: listening on port $port"
}
start_worker() {
    # This separate session keeps unrelated sleep processes out of pgrep.
    setsid "$root/worker" 127.0.0.1 "$port" 1 >worker.log 2>&1 &
    worker=$!
    wait_for_line "$worker" worker.log "worker: connected to 127.0.0.1:$port, K=1"
}
wait_exit() {
    local pid=$1 deadline=$(( ${EPOCHREALTIME/./} + 2000000 ))
    while kill -0 "$pid" 2>/dev/null; do
        (( ${EPOCHREALTIME/./} < deadline )) || fail "PID $pid exceeded 2 s on shutdown"
        sleep 0.01
    done
    wait "$pid"
}
stop_cleanly() {
    kill -TERM "$1" || fail "cannot signal PID $1"
    wait_exit "$1" || fail "PID $1 exited with code $?"
}

# Check exit codes before examining the first line. Preserve raw FETCH bytes.
client() { timeout --kill-after=1 3 "$root/client" 127.0.0.1 "$port" "$@"; }
request() {
    local expected=$1 rc=0
    shift
    client "$@" >answer || rc=$?
    ((rc == expected)) || fail "$* returned $rc, expected $expected"
    IFS= read -r response <answer || fail "$* returned no line"
}
submit() {
    request 0 submit "$@"
    [[ $response =~ ^T12-[1-9][0-9]*$ ]] || fail "bad ID '$response'"
    id=$response
}
expect_status() {
    request 0 status "$1"
    [[ $response == "$1 $2" ]] || fail "expected $1 $2, got '$response'"
}
wait_done() {
    local deadline=$(( ${EPOCHREALTIME/./} + 10000000 ))
    while :; do
        request 0 status "$1"
        case $response in
            "$1 DONE $2") return ;;
            "$1 RUNNING"|"$1 QUEUED") ;;
            *) fail "expected $1 DONE $2, got '$response'" ;;
        esac
        (( ${EPOCHREALTIME/./} < deadline )) || fail "$1 did not finish in 10 s"
        sleep 0.03
    done
}
expect_output() {
    client fetch "$1" >output || fail "fetch $1 failed"
    printf '%s' "$2" | cmp -s - output || fail "wrong output bytes for $1"
}
no_sleep() {
    local sid=$1 seconds=$2 rc i
    # Cancellation can be journalled just before the worker processes KILL.
    for ((i=0; i<25; i++)); do
        rc=0
        pgrep -s "$sid" -xf "sleep $seconds" >/dev/null || rc=$?
        if ((rc == 1)); then return; fi
        ((rc == 0)) || fail "pgrep failed"
        sleep 0.02
    done
    fail "sleep $seconds is still running"
}
no_zombies() {
    local rc=0
    kill -0 "$worker" || fail "worker disappeared"
    ps -o pid=,ppid=,stat=,comm= --ppid "$worker" >children || rc=$?
    ((rc <= 1)) || fail "ps failed"
    if awk '$3 ~ /^Z/ {z++} END {exit !z}' children; then
        cat children >&2
        fail "zombie under worker $worker"
    fi
}
fd_count() {
    [[ -r /proc/$1/fd ]] || fail "cannot inspect /proc/$1/fd"
    local entries=(/proc/"$1"/fd/[0-9]*)
    printf '%s\n' "${#entries[@]}"
}

[[ $OSTYPE == linux* ]] || fail "use Linux with /proc"
for tool in make timeout setsid pgrep ps awk cmp; do
    command -v "$tool" >/dev/null || fail "missing command: $tool"
done
cd "$tmp"
make -C "$root" || fail "build failed"
for program in server worker client; do
    [[ -x $root/$program ]] || fail "$program is missing"
done
start_server
start_worker
pass "three executables, server on $port, worker K=1"

submit 'echo hello' 10
sleep 2
expect_status "$id" 'DONE 0'
expect_output "$id" $'hello\n'
pass 'echo hello returned the exact output'

submit 'exit 3' 10
bad_exit=$id
submit 'ls /nonexistent' 10
wait_done "$bad_exit" 3
expect_output "$bad_exit" ''
wait_done "$id" 2
client fetch "$id" >output
grep -Fq 'No such file' output || fail "missing stderr"
pass 'DONE 3, DONE 2 and captured stderr'

submit 'sleep 100' 2
sleep 4
expect_status "$id" 'KILLED TIMEOUT'
no_sleep "$worker" 100
pass 'timeout removed sleep 100'

submit 'sleep 30' 60
sleep 1
expect_status "$id" RUNNING
request 0 cancel "$id"
[[ $response == "$id CANCELLED" ]] || fail "cancel returned '$response'"
expect_status "$id" CANCELLED
no_sleep "$worker" 30
pass 'running job cancelled and process removed'

ids=()
start=${EPOCHREALTIME/./}
for n in 1 2 3; do
    submit 'sleep 3' 10
    ids+=("$id")
done
peak=0
while :; do
    rc=0
    running=$(pgrep -s "$worker" -xfc 'sleep 3') || rc=$?
    ((rc <= 1 && running <= 1)) || fail "K=1, observed $running jobs (pgrep $rc)"
    if ((running > peak)); then peak=$running; fi
    done_count=0
    for id in "${ids[@]}"; do
        request 0 status "$id"
        case $response in
            "$id DONE 0") done_count=$((done_count + 1)) ;;
            "$id RUNNING"|"$id QUEUED") ;;
            *) fail "unexpected '$response'" ;;
        esac
    done
    (( ${EPOCHREALTIME/./} - start <= 12000000 )) || fail "three jobs exceeded 12 s"
    ((done_count == 3)) && break
    sleep 0.5
done
((peak == 1)) || fail "did not observe any sleep processes"
pass "three jobs completed with K=1, peak=$peak"

load_result=$(bash "$root/tests/load.sh" 127.0.0.1 "$port") || fail "load test failed"
pass "${load_result#PASS load: }"

# Keep an idle TCP socket open as a silent nc client would.
exec 9<>"/dev/tcp/127.0.0.1/$port"
start=${EPOCHREALTIME/./}
submit 'echo x' 10
(( ${EPOCHREALTIME/./} - start <= 2000000 )) || fail "silent connection blocked submit"
exec 9>&-
wait_done "$id" 0
pass 'an idle connection did not block submission'

request 2 status T12-99999
[[ $response == 'T12-99999 UNKNOWN' ]] || fail "unknown ID returned '$response'"
pass 'unknown ID returned UNKNOWN and exit code 2'

no_zombies
pass 'no zombie children under the worker'

sleep 0.1
server_before=$(fd_count "$server")
worker_before=$(fd_count "$worker")
declare -A batch=()
for ((n=0; n<100; n++)); do
    submit 'echo hi' 10
    [[ ! ${batch[$id]+seen} ]] || fail "duplicate ID $id"
    batch[$id]=1
done
for id in "${!batch[@]}"; do wait_done "$id" 0; done
sleep 0.1
server_after=$(fd_count "$server")
worker_after=$(fd_count "$worker")
counts="server $server_before -> $server_after, worker $worker_before -> $worker_after"
[[ $server_before == "$server_after" && $worker_before == "$worker_after" ]] ||
    fail "descriptor count changed: $counts"
no_zombies
pass "100 echo jobs, open descriptors: $counts"

submit 'sleep 30' 60
sleep 1
expect_status "$id" RUNNING
old_session=$worker
stop_cleanly "$worker"
worker=
expect_status "$id" 'KILLED SIGNAL 9'
no_sleep "$old_session" 30
if pgrep -s "$old_session" >/dev/null; then fail "worker session still has children"; fi
stop_cleanly "$server"
server=
start_server
pass 'SIGTERM, KILLED SIGNAL 9 and immediate port reuse'
stop_cleanly "$server"
server=

# A fresh directory for the crash scenario. Both starts share this journal.
mkdir recovery
cd recovery
start_server
start_worker
submit 'echo a' 10
a=$id
sleep 2
submit 'sleep 4' 20
b=$id
submit 'echo c' 10
c=$id
sleep 1
expect_status "$a" 'DONE 0'
expect_status "$b" RUNNING
expect_status "$c" QUEUED
kill -KILL "$server"
kill -TERM "$worker" 2>/dev/null || true  # it may already have detected EOF
rc=0
wait "$server" 2>/dev/null || rc=$?
((rc == 137)) || fail "server did not exit on SIGKILL"
server=
wait_exit "$worker" || true
worker=
[[ -s jobs.log ]] || fail "journal missing after crash"
start_server
start_worker
sleep 12
for id in "$a" "$b" "$c"; do expect_status "$id" 'DONE 0'; done
expect_output "$a" $'a\n'
expect_output "$c" $'c\n'
submit 'echo d' 10
[[ $id != "$a" && $id != "$b" && $id != "$c" ]] || fail "reused ID $id"
pass "crash recovery: $a, $b, $c DONE 0, outputs preserved, new ID $id"
echo '13/13 checks passed'
