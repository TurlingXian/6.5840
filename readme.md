# MapReduce Lab Implementation

An implementation of the MIT 6.5840 (formerly 6.824) MapReduce lab that supports:

- **Basic (single-machine) mode** using a **shared filesystem** — passes the standard `test-mr.sh` and `mr-test-many.sh` tests.
- **Advanced (distributed) mode** with:
  - **Worker↔Worker RPC shuffle** (Map workers store intermediate files locally; Reduce workers fetch via RPC).
  - **Task timeouts & rescheduling** for failed/slow workers.
  - **Coordinator failure detection** on workers.
  - **Epoch-based correctness** when map outputs are lost during the reduce phase.

---

## Contents

- [Basic Usage (Single Machine)](#basic-usage-single-machine)
- [Troubleshooting & Cleanup](#troubleshooting--cleanup)
- [Configuration (Env Vars)](#configuration-env-vars)
- [Advanced Mode (Distributed / No Shared FS)](#advanced-mode-distributed--no-shared-fs)
  - [Single-Machine Advanced Test](#single-machine-advanced-test)
  - [Multi-Machine Deployment Example](#multi-machine-deployment-example)
- [Notes & Tips](#notes--tips)

---

## Basic Usage (Single Machine)

This is the standard lab setup: all processes run on a single machine, sharing the same working directory.  
**All official tests (`test-mr.sh`, `mr-test-many.sh`) are run in this mode**, with no special environment variables.

```bash
cd src/main

# 1) Clean up old output & plugins
rm -f mr-out-* mr-*-* wc.so

# 2) Rebuild the MapReduce plugin
go build -race -buildmode=plugin ../mrapps/wc.go

# 3) Run the official tests (basic mode: no env vars)
bash test-mr.sh
bash mr-test-many.sh 10   # optional stress run
```

In this mode:

- The coordinator and workers communicate over a **Unix-domain socket** (as in the original lab).
- Map workers write intermediate files as `mr-X-Y` into the current directory.
- Reduce workers read those `mr-X-Y` files directly from the shared directory.
- All tests, including the **crash test**, should pass here.

---

## Troubleshooting & Cleanup

If a test hangs or you see `"address already in use"` errors:

```bash
# 1) Kill any leftover processes (ignore errors if none are running)
killall mrcoordinator mrworker 2>/dev/null || true

# 2) Clean old outputs in the current directory
rm -f mr-out-* mr-*-* wc.so
```

Note: The lab script runs tests in `src/main/mr-tmp/`.  
When debugging failed tests, inspect files in that directory.

---

## Configuration (Env Vars)

The behavior of the system can be controlled with the following environment variables:

### `DISTRIBUTED`

- **Purpose:** Controls how workers talk to the coordinator.
- **Default (unset):**
  - Use a **Unix-domain socket** in `/var/tmp/5840-mr-<uid>` (original lab behavior).
- **If set to `true`:**
  - The coordinator listens on a TCP port `:1234`.
  - Workers connect via `rpc.DialHTTP("tcp", COORDINATOR_HOST + ":1234")`.

> Used when you want to run the system across multiple machines, or simulate TCP-based communication on a single machine.

### `MODE`

- **Purpose:** Controls how Reduce workers obtain intermediate data.
- **Default (unset or anything other than `"ADV"`):**
  - **Basic mode**:
    - Reduce workers read intermediate files `mr-X-Y` directly from the local filesystem.
- **If set to `ADV`:**
  - **Advanced mode**:
    - Each Map worker stores its intermediate `mr-X-Y` files on its local disk.
    - Coordinator remembers the address (`IP:Port`) of the worker that completed each Map task.
    - Reduce workers fetch the intermediate data via **worker↔worker RPC** (`Worker.FetchPartition`) instead of assuming a shared filesystem.

### `COORDINATOR_HOST`

- **Used only when `DISTRIBUTED=true`.**
- Tells the worker where the coordinator is running (hostname or IP).
- Example:
  - `export COORDINATOR_HOST=127.0.0.1` (local testing)
  - `export COORDINATOR_HOST=10.0.0.1` (remote coordinator)

### `WORKER_IP` (optional)

- Overrides the IP address that a worker advertises to the coordinator.
- If not set, the worker tries to autodetect a non-loopback IP.
- Useful in:
  - Cloud / VM / container setups
  - When a machine has multiple network interfaces

---

## Advanced Mode (Distributed / No Shared FS)

In **advanced mode**, the system is meant to run without a shared filesystem:

- Each Map worker stores its own intermediate files locally.
- The coordinator tracks, for each Map task, **which worker** produced its output.
- Reduce workers fetch intermediate partitions via **RPC** from those workers:
  - `Worker.FetchPartition(MapTaskID, ReduceTaskID)`.
- If a Map output is missing or unreadable:
  - The Reduce worker calls `Coordinator.ReportMissingFile`.
  - The coordinator:
    - Marks the corresponding Map task as idle again.
    - Clears its location.
    - If already in Reduce phase, increments an **epoch** and regresses to Map phase, ensuring consistency.

This mode is primarily for **manual testing and demonstration** of the advanced requirements;  
the official scripts (`test-mr.sh`, `mr-test-many.sh`) are still run in basic mode (no env vars).

---

### Single-Machine Advanced Test

You can simulate a “distributed, no shared FS” setup on a single machine by forcing TCP and advanced mode:

```bash
cd src/main

# 1) Clean & rebuild plugin
rm -f mr-out-* mr-*-* wc.so
go build -race -buildmode=plugin ../mrapps/wc.go

# 2) Terminal 1: start coordinator
export DISTRIBUTED=true
export MODE=ADV      # coordinator itself does not depend on this, but harmless
rm -f mr-out-* mr-*-*
go run mrcoordinator.go pg-*.txt
```

```bash
# 3) Terminal 2/3/...: start workers
cd src/main

export DISTRIBUTED=true
export MODE=ADV
export COORDINATOR_HOST=127.0.0.1

# Optional: explicitly set the IP this worker advertises
# export WORKER_IP=127.0.0.1

go run -race mrworker.go wc.so
```

Now you can:

- See logs like:
  - `[Worker] Started server at 192.168.x.y:53xxx`
  - `[Reduce] P2P Fetching: MapTask 0 from 192.168.x.y:53xxx (Attempt 1)`
- Manually kill a worker process and watch the coordinator:
  - `Map Task X timed out. Rescheduling...`
  - `Map output for task X reported missing. Marking task idle and clearing location.`
- Kill the coordinator and watch workers:
  - `[RPC] dialing Coordinator.GetTask failed: ...`
  - `[Worker ...] Coordinator unreachable (GetTask RPC failed). Exiting worker.`

These behaviors demonstrate:

- **Storing intermediate files on the producing worker**
- **Using RPC between workers for the shuffle**
- **Handling worker failures and delays**
- **Detecting coordinator failure**

---

### Multi-Machine Deployment Example

Example: two machines in the same network.

| Machine  | Role                    | IP Address     |
|---------|-------------------------|----------------|
| Machine A | Coordinator (+ optional worker) | `10.0.0.1` |
| Machine B | Worker                 | `10.0.0.2`     |

#### On Machine A (Coordinator)

```bash
cd src/main

# Build plugin locally
go build -buildmode=plugin ../mrapps/wc.go

# Advanced distributed mode: TCP + RPC shuffle, no shared FS assumption
export DISTRIBUTED=true
export MODE=ADV
rm -f mr-out-* mr-*-*

go run mrcoordinator.go pg-*.txt
```

#### On Machine A (optional Worker 1)

```bash
cd src/main

export DISTRIBUTED=true
export MODE=ADV
export COORDINATOR_HOST=10.0.0.1
export WORKER_IP=10.0.0.1   # advertise this node's IP

go run mrworker.go wc.so
```

#### On Machine B (Worker 2)

```bash
cd src/main

# Build plugin on this machine as well
go build -buildmode=plugin ../mrapps/wc.go

export DISTRIBUTED=true
export MODE=ADV
export COORDINATOR_HOST=10.0.0.1
export WORKER_IP=10.0.0.2   # advertise this worker's IP

go run mrworker.go wc.so
```

After the job finishes:

- The final `mr-out-*` files will reside on the worker(s) that ran Reduce tasks.
- You can either:
  - Inspect them on those machines, or
  - Copy them back and compare with the sequential implementation output.

---

## Notes & Tips

- **Official grading scripts** (`test-mr.sh`, `mr-test-many.sh`) assume:
  - A single machine
  - A shared filesystem
  - No special env vars set  
  → Use the **basic mode** for running these scripts.

- The **advanced mode** is designed to:
  - Store intermediate files only on the worker that produced them.
  - Use RPC for both worker↔coordinator and worker↔worker communication.
  - Handle worker failures via timeouts, retries, and `ReportMissingFile`.
  - Detect coordinator failure on the workers (and exit cleanly).

- Always **rebuild the plugin** (`wc.so`) after changing code in `mr/`:
  ```bash
  go build -buildmode=plugin ../mrapps/wc.go
  ```
