Operating\_system\_project
# Team 12 — Operating Systems Term Project



\*\*Team Number:\*\* 12 (Job ID prefix: `T12-`)

\*\*Team Leader:\*\* Turakulov Murodillo



\## Component Ownership



| Component | Owner |

| :--- | :--- |

| Protocol and client |U2410254 Tursunova Xurshida |

| Scheduler and policy |U2410267 Xabibov Shaxruz|

| Worker and limits |U2410243 Tashev Shaxzodbek|

| Durability and recovery | U2410250 Turakulov Murodillo |

| Operations and report | U2310108 Munisa Ismoilova |

| Testing and load |U2410228 Shomuratov Temur |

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

