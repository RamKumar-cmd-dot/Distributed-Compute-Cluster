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
