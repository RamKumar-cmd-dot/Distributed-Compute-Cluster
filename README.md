# Distributed Compute Cluster

A C-based compute cluster with a central scheduler, sandboxed workers, and an interactive client.

## Build

Requires `gcc`, `make`, and `python3` (for the integration tests) on Linux/WSL.

```bash
make
```

This builds `scheduler`, `worker`, `client`, and the sample job binaries inside `tests/`.

To clean build artifacts:

```bash
make clean
```

To run the full test suite:

```bash
make test
```

## Running

Start them in order (each in its own terminal). Workers and clients use UDP broadcast on port `9999` by default to find the scheduler automatically, or you can pass `<scheduler_ip> <scheduler_port>` as fallback.

### 1. Scheduler

```bash
./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]
```

Example:

```bash
./scheduler 8080 PRIORITY
```

### 2. Worker

Run with `sudo` so jobs drop privileges to `nobody`:

```bash
sudo ./worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]
```

Example:

```bash
sudo ./worker -cores 4 -ram 2048 -gpu 1
```

Notes:
- You can also run `./worker` without `sudo` for local testing (privilege dropping is skipped with a warning).
- If running multiple workers in the same directory on one machine, give each its own cache folder:
  ```bash
  OSN_CACHE_DIR=./cache_w1 sudo -E ./worker -cores 4 -ram 2048
  OSN_CACHE_DIR=./cache_w2 sudo -E ./worker -cores 4 -ram 2048
  ```
- Optional cache size limit (default `512` MB): `OSN_CACHE_SIZE_MB=2`.
- Type `drain` (or press `Ctrl+C`) in the worker terminal to finish active jobs and exit cleanly.

### 3. Client

```bash
./client [<scheduler_ip> <scheduler_port>] [-user <username>] [-discovery-port <port>]
```

Example:

```bash
./client -user lordz
```

## Client Commands

- `nodes` — list workers and their free/total resources
- `submit <binary> -cores <n> -ram <MB> -time <sec> -prio <1-3> [-gpu <n>] [-depends-on <ids|gN>] [-group <id>] [-preemptible] [-every <sec>]`
- `status <job_id>` — show job state, worker, telemetry, checkpoint info, or crash diagnosis
- `logs <job_id> [-f]` — view logs (use `-f` to stream live; `Ctrl+C` returns to prompt)
- `cancel <job_id>` — cancel a queued, waiting, or running job
- `migrate <job_id>` — stop a running job with `SIGTERM` (`SIGKILL` after 2s) and move it to another worker from its latest checkpoint
- `crons` — list active/cancelled recurring cron templates
- `cancel-cron <template_id>` — stop future cron injections
- `exit` / `quit` — exit the client

## Design Choices

Where the specification left implementation details open, we chose the following:

- **Wire protocol:** Custom 12-byte big-endian `MsgHeader` (`0x4F534E31` magic `"OSN1"`, `msg_type`, `status`, `payload_len`) followed by packed structs over plain TCP sockets (and UDP for discovery), with host-order fallback guards. Group dependencies (`g<id>`) are encoded as negative integers inside `depends_on[]` and expanded at submit time.
- **Duplicate client usernames:** Client sessions are keyed by socket descriptor (`sock_fd`) instead of username. Multiple clients logged in with the same name stay connected independently, jobs store the submitter's username, and job `[Event]` notices are pushed to all active sessions sharing that username.
- **Client event loop & reconnect:** The client multiplexes `stdin` and the scheduler socket using `poll()` (no separate reader thread), prints incoming `[Event]` frames even while waiting on RPC replies, accepts both `logs <id> -f` and `logs -f <id>`, and automatically runs discovery + silent re-login if the scheduler connection drops.
- **Scheduler concurrency:** Thread-per-connection (`pthread` per accepted peer) paired with a dedicated scheduling engine thread, synchronized via separate `workers_lock`, `clients_lock`, `queue_lock`, and `logs_lock` mutexes so `status` and `nodes` reads never wait behind scheduling passes.
- **Heartbeat & disconnect detection mechanics:** Workers push `MSG_WORKER_HEARTBEAT` every 2s while a 1s scheduler tick checks timestamps for missed-heartbeat transitions (`SUSPECTED` / `DEAD`), and TCP `recv_msg` EOF immediately marks an unexpected disconnect `DEAD` (ignoring stale completion messages from preempted or migrated workers).
- **CPU load, tiebreaking & migration fallback:** Host CPU load uses 1-minute `getloadavg()` divided by online cores (`0–100%`). Ties after idle status, cache match, CPU load, and running jobs break by lowest worker ID; ties within the same submit second keep arrival order; and migrated jobs fall back to their origin worker on a second preemption pass only if no other worker fits.
- **Worker sandbox account & internal caps:** All jobs share the unprivileged `nobody` user with `RLIMIT_NPROC = 64`. Internal static table limits are `256` workers, `256` clients, `256` cron templates, and `64` dependencies per job.
- **Executable hashing, LRU & checkpoints:** Binaries use 40-char `SHA-1` hashes stored as `<basename>_<sha1>` and are embedded directly after `JobDispatchPayload` inside `MSG_WORKER_JOB_DISPATCH` on misses (no separate file-transfer connection). LRU eviction uses nanosecond `utimensat(UTIME_NOW)` / `st_mtim` timestamps, and the checkpoint watcher polls every 200ms while parsing sequence numbers from `<val> <seq>` or `<seq>` state text (auto-incrementing otherwise).
