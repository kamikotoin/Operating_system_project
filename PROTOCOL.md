# Protocol (client <-> server, TCP)

**Framing.** One message = one line of text ending in `\n`. Fields are separated by a single space.
Always read in a loop until `\n` (one `write` is not one `read`).
The only exception is the answer to `FETCH`, which has a length prefix (see below).
One connection = one request + one answer, then the client closes.

`<id>` is a single word, e.g. `T12-7`. Max request line: 4096 bytes. The command is always the **last** field
of `SUBMIT`, so it may contain spaces; it must not contain `\n`. The client limits it to 3900 bytes
(the journal line `SUBMIT <id> <timeout> <prio> <cmd>` must stay under 4095).

## Requests (client -> server)

| Request | Fields |
|---|---|
| `SUBMIT <timeout> <priority> <command...>` | timeout: whole seconds >= 1; priority: 0..9 (client sends 0 if omitted); command: rest of the line |
| `STATUS <id>` | |
| `CANCEL <id>` | |
| `FETCH <id>` | |

## Answers (server -> client)

| Answer | When | Client prints / exit code |
|---|---|---|
| `ID <id>` | after SUBMIT; the `SUBMIT` line is already in the journal | `<id>` / 0 |
| `STATE <id> <state>` | answer to STATUS. `<state>` is one of: `QUEUED`, `RUNNING`, `DONE <code>`, `KILLED TIMEOUT`, `KILLED SIGNAL <n>`, `CANCELLED` | `<id> <state>` / 0 |
| `CANCELLED <id>` | CANCEL of a QUEUED or RUNNING job (state change journalled first) | `<id> CANCELLED` / 0 |
| `FINISHED <id>` | CANCEL of a job that already finished | `<id> ALREADY FINISHED` / 1 |
| `DATA <len>` + `<len>` raw bytes | FETCH of a finished job. Header line ends with `\n`, then exactly `len` bytes, **no trailing newline added**. `len` may be 0. | the bytes, unchanged / 0 |
| `NOTFINISHED <id>` | FETCH of QUEUED/RUNNING job | stderr: `<id> NOT FINISHED` / 1 |
| `UNKNOWN <id>` | any verb, id never issued | `<id> UNKNOWN` / 2 |
| `ERR <text>` | bad request (unknown verb, bad number, too long) | stderr / 4 |

**How the answer to FETCH ends:** by the length. The client reads the `DATA <len>` line, then copies exactly
`len` bytes. If the connection closes earlier, the client reports "output truncated" and exits 4.

## Client exit codes

`0` ok - `1` already finished / not finished - `2` unknown id - `3` cannot connect
(`client: cannot connect to <host>:<port>` on stderr) - `4` usage error or broken connection.

## Server <-> worker

The worker opens one persistent TCP connection. Command and report headers end in `\n`.

| Message | From | Fields |
|---|---|---|
| `HELLO <K>` | worker | first message: number of slots |
| `RUN <id> <timeout> <command...>` | server | start a job |
| `KILL <id>` | server | cancel a running job |
| `REPORT <id> <state> <outlen>` + `<outlen>` bytes | worker | `<state>` as in STATE: `DONE 0`, `KILLED TIMEOUT`, `CANCELLED`, `KILLED SIGNAL 9`; then the output bytes |

The scheduler starts with K free slots. Each RUN reserves one slot until the
server reads its entire REPORT. A KILL has no separate acknowledgement. If the
job has already finished, its existing REPORT suffices. A duplicate live ID,
a malformed command or a RUN with no free slot ends the worker session.

The REPORT body contains the first 65,536 bytes of combined stdout and stderr
in pipe order. Its length can be zero. The next header starts immediately after
the last byte. The worker drains excess output while the command runs.

On SIGTERM the worker kills its running process groups and attempts to send
their final reports before exiting. On connection loss it kills and reaps its
jobs locally. Start the worker again after the server is available.

## Journal line format (Part 2)

```
SUBMIT <id> <timeout> <priority> <command...>
STATE  <id> <state>
```
