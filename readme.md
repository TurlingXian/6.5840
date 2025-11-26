# MapReduce Lab Implementation

An implementation of the MIT 6.5840 (formerly 6.824) MapReduce lab that supports:

- **Basic (single-machine) mode** using a **shared filesystem** — passes the standard `test-mr.sh` tests.
- **Advanced (distributed) mode** with **no shared filesystem**, **worker↔worker RPC shuffle**, bounded retries, epoch-based correctness, and completion guards.

---

## Contents

- [Basic Usage (Single Machine)](#basic-usage-single-machine)
- [Troubleshooting & Cleanup](#troubleshooting--cleanup)
- [Advanced Mode (Distributed)](#advanced-mode-distributed)
  - [Configuration Modes (Env Vars)](#configuration-modes-env-vars)
  - [Deployment Example: AWS / Multi-Machine](#deployment-example-aws--multi-machine)
- [Notes & Tips](#notes--tips)

---

## Basic Usage (Single Machine)

Follow these steps to run the standard lab tests using the **shared filesystem** mode (the lab’s default assumption).

```bash
cd src/main

# 1) Clean up the environment
rm -f mr-out*
rm -f wc.so

# 2) Rebuild the plugin
# Note: Ensure the build flags match your worker execution flags.
# If you run workers without -race, remove it here as well.
go build -race -buildmode=plugin ../mrapps/wc.go

# 3) Run the test script
bash test-mr.sh
```


### Troubleshooting & Cleanup

If the test hangs or you encounter "address already in use" errors, perform a full cleanup:

```bash
# 1) Force kill all Coordinator and Worker processes (ignore errors if none running)
killall mrcoordinator mrworker 2>/dev/null || true

# 2) Verify if the port is released (if no output appears, port 1234 is free)
lsof -i :1234

# 3) Clean old output files
rm -f mr-out*
```

Tip: The lab script runs under src/main/mr-tmp. When debugging, inspect files there.

## Advanced Mode (Distributed)

The system supports running on multiple machines without a shared network filesystem (NFS).

### Configuration Modes
You can control the behavior of the system using environment variables:

**1. MODE=BASIC (Default)**
* Matches the standard lab hints.
* Workers read/write intermediate files (`mr-X-Y`) directly from the shared directory.
* Stable and passes `test-mr.sh`.

**2. MODE=ADV**
* **No Shared Disk:** Intermediate files are stored locally on the machine where the Map task ran.
* **P2P Fetching:** Reduce workers fetch data via RPC directly from Map workers (Worker <-> Worker).
* **Fault Tolerance:** Handles failures with bounded retries and fast fallback. Uses epoch numbers to prevent processing stale data.
* **Completion Guard:** The coordinator ensures all files strictly exist before declaring the job "Done".

**3. COORD_PROXY (Optional)**
* `COORD_PROXY=forward`: The Coordinator acts as a data proxy (forwarding data without reading local disk) if workers cannot connect directly.
* `COORD_PROXY=off` (Default): Direct connections only.

---

### Deployment Example: AWS / Multi-Machine

**Scenario:** Two AWS instances communicating via private IP.

| Instance | Role | IP Address |
| :--- | :--- | :--- |
| **Instance A** | Coordinator + Worker 1 | `172.31.0.1` |
| **Instance B** | Worker 2 | `172.31.0.2` |

#### Prerequisites

**Connect to your instance:**
```bash
ssh -i vockey.pem ec2-user@<your_public_ip>
```

**Build the plugin on all instances:**
```bash
go build -race -buildmode=plugin ../mrapps/wc.go
```

**Step 1: Start Coordinator (Instance A)**
Location: Instance A (172.31.0.1)

```bash

# Enable distributed mode (uses TCP instead of Unix Sockets)
export DISTRIBUTED=true

# Start the Coordinator
go run mrcoordinator.go pg-*.txt
```

**Step 2: Start Worker 1 (Instance A)**
Location: Instance A (172.31.0.1)

```bash

export MODE=ADV
export DISTRIBUTED=true
export COORDINATOR_HOST=127.0.0.1
export WORKER_IP=172.31.0.1

go run mrworker.go wc.so
```

**Step 3: Start Worker 2 (Instance B)**
Location: Instance B (172.31.0.2)

```bash

export MODE=ADV
export DISTRIBUTED=true

# Point to Coordinator's IP
export COORDINATOR_HOST=172.31.0.1 

# Declare own IP for other workers to connect to
export WORKER_IP=172.31.0.2

go run mrworker.go wc.so
```