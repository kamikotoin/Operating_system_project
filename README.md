# Team 12 — Operating Systems Term Project

**Team Number:** 12 (Job ID prefix: `T12-`)

**Team Leader:** Turakulov Murodillo

## Component Ownership

| Component | Owner |
| :--- | :--- |
| Protocol and client | U2410254 Tursunova Xurshida |
| Scheduler and policy | U2410267 Xabibov Shaxruz |
| Worker and limits | U2410243 Tashev Shaxzodbek |
| Durability and recovery | U2410250 Turakulov Murodillo |
| Operations and report | U2310108 Munisa Ismoilova |
| Testing and load | U2410228 Shomuratov Temur |

## Running the worker

Build the worker with `make worker`. Start it with the server's hostname or IP,
its TCP port and an optional number of parallel jobs (default 1).

```sh
./worker 192.168.1.23 5000 2
```

Run `make check-worker` to test it against a loopback scheduler. The test
exercises shell exit codes, signals, binary output, timeouts, cancellation and
shutdown. On Linux it also checks child processes and open descriptors after
100 jobs. The server integration contract is in [PROTOCOL.md](PROTOCOL.md).

## Testing and load

Run `make check` on Ubuntu to build all three programs and run the 13 checks
on localhost. Allow about a minute. The suite starts its own server and worker
in a temporary directory. For another port, run `bash tests/selfcheck.sh 5100`.

Run `bash tests/load.sh 127.0.0.1 5000` against an idle running server with
a worker to repeat just the eight-client test. The script checks for eight
distinct IDs within two seconds and eight successful completions within 25 seconds.

Screenshots of a passing `make check` and `load.sh` run are in `tests/screenshots/`.
A short text for the shared report is in `tests/REPORT-SECTION.md`.
