# Testing and load (U2410228 Shomuratov Temur)

**What was built.** `tests/selfcheck.sh` is an end-to-end test that runs on Ubuntu with
`make check`. It builds the client, server and worker, starts its own server and worker
(K=1) in a temporary directory on localhost:5000 (a different port can be passed as an
argument) and runs 13 checks. `tests/load.sh` repeats the concurrency test against any
running server and worker.

**What the 13 checks cover.**
1. Build and start: three executables, server listening, worker connected.
2. `echo hello` returns the exact output.
3. Exit codes and stderr: `DONE 3`, `DONE 2` and captured stderr.
4. Timeout: a `sleep 100` job is removed.
5. Cancellation: a running job is cancelled and its process is gone.
6. Concurrency limit: three jobs complete with K=1 and never more than one runs at once.
7. Load: eight clients submit `sleep 2` at the same time; all IDs are distinct and appear
   within 2 s, and all eight jobs finish with `DONE 0` within 25 s.
8. An idle open TCP connection does not block other submissions.
9. An unknown job ID returns `UNKNOWN` and exit code 2.
10. No zombie child processes under the worker (checked with `ps`).
11. No descriptor leak: after 100 `echo hi` jobs, open descriptors in `/proc/<pid>/fd`
    are unchanged for both the server (6 -> 6) and the worker (4 -> 4).
12. `SIGTERM` gives `KILLED SIGNAL 9`, and the port can be reused immediately.
13. Crash recovery: the server is killed with `SIGKILL` and restarted on the same journal;
    jobs T12-1 to T12-3 are still `DONE 0`, outputs are preserved and the next ID is T12-4.

**Result.** `13/13 checks passed` on Ubuntu 24.04 with GCC 13.3.0 in about 59 seconds.
In the load test the eight IDs were issued in 18 ms. With one worker (K=1) the eight 2-second
jobs run one after another, so all finished in about 16 s, inside the 25 s limit.
Screenshots: `tests/screenshots/screenshot_make_check.png` and
`tests/screenshots/screenshot_load_test.png`.
