# seff

Slurm job efficiency reporter with CPU, memory, and GPU metrics when Slurm
accounting is configured.

## Requirements

- Linux with Python 3.9 or newer;
- Slurm installed with the `sacct` command available;
- permission to query jobs in Slurm.

## Installation

Using `pipx` (recommended):

```bash
pipx install git+https://github.com/alissonchaves/seff.git
```

This installs `seff` only for the current user. The executable is normally
placed in `~/.local/bin`, which must be in that user's `PATH`.

By default, this installation is available only to the current user. To make
the command available to all Linux users:

```bash
sudo pipx install --global git+https://github.com/alissonchaves/seff.git
```

Add the global `pipx` binary directory to the system `PATH`:

```bash
sudo pipx ensurepath --global
```

Open a new login session after running this command.

Do not omit `--global`: running `pipx install` as `root` installs the command
only for `root`, usually in `/root/.local/bin`.

For a cluster installation, use the included installer. It applies a safe
umask and fixes the permissions of the global pipx environment so compute
node users can execute `seff`:

```bash
curl -fsSL https://raw.githubusercontent.com/alissonchaves/seff/main/install-global.sh | sudo bash
```

Run this on every compute node, unless `/opt/pipx` is shared between nodes.

Make sure `/usr/local/bin` is in each user's `PATH`:

```bash
which seff
```

The global installation provides the executable, but Slurm permissions still
determine which jobs each user can query.

Or install directly with `pip`:

```bash
python3 -m pip install git+https://github.com/alissonchaves/seff.git
```

To install a local copy for development:

```bash
python3 -m pip install .
```

After installation, the `seff` command is available in the `PATH`:

```bash
seff 6683
```

Multiple jobs can also be queried:

```bash
seff 6683 6685
```

## JSON output

```bash
seff --json 6683
```

## Allocated resources

The report includes the resources allocated to each job:

- `Allocated CPUs`: the number of CPUs from Slurm's `AllocCPUS`.
- `Allocated Memory`: the requested memory from `ReqMem`, including whether it
  is allocated per node (`/node`) or per CPU (`/CPU`).
- `Allocated GPUs`: the GPU count from `AllocTRES`, including typed GPU GRES
  such as `gres/gpu:rtx4000=2`.

These fields are shown for completed, running and pending jobs. The JSON output
also includes the original `cpus`, `req_mem_kb`, `req_mem` and `gpus` fields.

## GPU metrics

To display GPUs and GPU efficiency, Slurm must have GRES configured
(`GresTypes=gpu` and a `gres.conf`) and collect `gres/gpuutil` through
accounting. Without this data, the program reports that utilization is
unavailable.

## Memory metrics

`Memory Efficiency` depends on `MaxRSS` or `TRESUsageIn*` recorded by Slurm.
If these fields are empty in `sacct`, the metric cannot be reconstructed for
an already completed job.

## Live metrics module

The package also provides a lightweight monitor that runs inside the Slurm
job and writes one compact JSON snapshot every 10 seconds. It reads CPU and
memory from the job cgroup and GPU utilization from `nvidia-smi`:

```bash
seff --monitor --output-dir ~/public_html/seff --interval 10 &
MONITOR_PID=$!

# Run the actual workload here.
srun ./my-program

kill "$MONITOR_PID" 2>/dev/null || true
```

The `seff --monitor` mode writes `<job-id>.<hostname>.json` in
`~/public_html/seff/` by
default. This allows several compute nodes to publish metrics for the same
job without overwriting one another. It also maintains a small
`metrics-index.json` using a file lock and atomic replacement, so the web page
can discover and aggregate all nodes.

Each live snapshot includes the allocated CPU count, allocated memory limit and
allocated GPU count, as well as current CPU, memory and GPU usage. The web page
displays these values in separate allocated and usage columns.

`--monitor` does not take a job ID. It must run inside a Slurm job and uses
the `SLURM_JOB_ID` and cgroup supplied by Slurm. When monitors are started
automatically for all jobs, the dashboard can aggregate the JSON files for
the user's jobs across all compute nodes.

The dashboard is a simple static HTML page. It can be copied to the login
node's public directory or installed in Linux's
`/etc/skel` so that new users receive it automatically when their home
directory is created:

```bash
sudo mkdir -p /etc/skel/public_html/seff
sudo cp web/index.html /etc/skel/public_html/seff/
```

For an existing user, install it directly in that user's home directory:

```bash
sudo mkdir -p /home/<user>/public_html/seff
sudo cp web/index.html /home/<user>/public_html/seff/
sudo chown -R <user>:<user> /home/<user>/public_html/seff
```

To synchronize the dashboard automatically whenever a user starts a login
shell, install the included profile script:

```bash
sudo install -m 755 update-user-web.sh /etc/profile.d/seff-web.sh
```

The script compares `/etc/skel/public_html/seff/index.html` with the user's
copy and only copies it when the template changed. It does not overwrite job
metric JSON files. This applies to shell logins that source `/etc/profile.d`;
non-shell services do not run profile scripts.

The page is available at `~/public_html/seff/index.html` and reads
the JSON snapshots directly from the same directory. The directory must be
shared between the login node and compute nodes, or exposed at the same web
URL. It has no backend dependencies and refreshes every 10 seconds.
Long submit lines are shortened in the table; hover over the cell to see the
full command.

To update the template and all existing user pages on a shared-home system,
run `update-all-user-web.sh` as root on a host that mounts the shared homes:

```bash
curl -fsSL https://raw.githubusercontent.com/alissonchaves/seff/main/update-all-user-web.sh | bash
```

The script updates `/etc/skel/public_html/seff/index.html` and every existing
`<home>/public_html/seff/index.html` under `/slurm_shared/home`, keeping the
existing file ownership and permissions.

The GPU values represent the GPUs visible to the job/node. For strict
per-process GPU accounting, Slurm GRES accounting must be configured and GPU
allocations should be exclusive.

## Live monitoring with cgroups

For selected jobs, run `seff --monitor` from the batch script and stop it with
an `EXIT` trap. This keeps the monitor in the job's shell lifecycle:

```bash
seff --monitor --interval 10 &
MONITOR_PID=$!
cleanup() {
    kill "$MONITOR_PID" 2>/dev/null || true
    wait "$MONITOR_PID" 2>/dev/null || true
}
trap cleanup EXIT
```

The monitor reads the job cgroup on its compute node. A detached `seff`
process started from `TaskProlog` did not remain alive long enough to publish a
snapshot in the tested cluster setup, so do not use that hook to launch it in
the background.

For automatic cgroup-based collection without a monitor process per task, use
the `seff-cgroup-agent` service. It runs as root on each compute node, scans
local Slurm cgroup v2 directories named `job_<id>`, and writes each job/node
snapshot to the owner's shared `~/public_html/seff/` directory. It identifies
the owner from a non-root job process or Slurm's `UserId` field, so the root
`slurmstepd` process is not mistaken for the job owner. It does not
change cgroup limits or reclaim memory. The collector currently requires a
unified cgroup v2 hierarchy with Slurm job cgroups named `job_<id>`; verify
that layout on a compute node before deploying it cluster-wide.
It also reads `JobName`, `SubmitLine`, and `Command` from
`scontrol show job -dd`. The stored `SubmitLine` is preferred because Slurm
may report `Command=(null)` for jobs submitted with `sbatch --wrap`; `Command`
is used as a fallback for other jobs.

Install the package and service on every compute node, with the shared home
filesystem mounted there:

```bash
curl -fsSL https://raw.githubusercontent.com/alissonchaves/seff/main/install-global.sh | sudo bash
curl -fsSL https://raw.githubusercontent.com/alissonchaves/seff/main/install-cgroup-agent.sh | sudo bash
```

To install and configure every currently active Slurm node over SSH, use the
cluster installer from a controller/login host. It writes the shared-home and
sampling-interval settings shown below, installs the package and service, and
starts the service on each node. By default, SSH connects as root; alternatively
set `SEFF_REMOTE_USER` to an account with passwordless `sudo` on all nodes.

```bash
curl -fsSLO https://raw.githubusercontent.com/alissonchaves/seff/main/install-cgroup-agent-cluster.sh
chmod +x install-cgroup-agent-cluster.sh
SEFF_REMOTE_USER=root \
SEFF_SHARED_HOME_ROOT=/slurm_shared/home \
SEFF_CGROUP_AGENT_INTERVAL=10 \
./install-cgroup-agent-cluster.sh
```

It targets nodes in `idle`, `mix`, or `alloc` state. To limit installation to
one partition, pass its name as the final argument, for example
`./install-cgroup-agent-cluster.sh gpuPartition`. Nodes that are down or
unreachable over SSH must be installed when they become available.

If NSS reports a local home path on compute nodes, set the shared home root
explicitly. For example, when user homes are under
`/slurm_shared/home/<username>`, configure this on each node:

```bash
sudoedit /etc/default/seff-cgroup-agent
# Add these settings (adjust the interval as needed):
# SEFF_SHARED_HOME_ROOT=/slurm_shared/home
# SEFF_CGROUP_AGENT_INTERVAL=10
sudo systemctl restart seff-cgroup-agent
```

The service passes these settings to the collector, which writes to
`/slurm_shared/home/<username>/public_html/seff/`. You can also pass
`--home-root /slurm_shared/home` when running the collector manually. The
interval is in seconds; for example, `SEFF_CGROUP_AGENT_INTERVAL=5` samples
every five seconds. The default is 10 seconds.

Check one node with `sudo systemctl status seff-cgroup-agent` and
`sudo journalctl -u seff-cgroup-agent -f`. For a one-time scan, run
`sudo /usr/local/bin/seff-cgroup-agent --once --verbose`.

CPU and memory are read from the job cgroup. GPU process rows from
`nvidia-smi pmon` are associated with jobs through each PID's cgroup path.
Per-process GPU sampling depends on driver support; NVIDIA documents that
`pmon` support varies by device, and MIG utilization may be unavailable. GPU
metrics are therefore empty when the driver cannot provide process rows.

With cgroup v2, memory accounting can include file cache. The
`jobacct_gather/cgroup` plugin's `no_file_cache` option changes accounting
values but does not force the kernel to reclaim memory. Since this cluster has
previously experienced memory pressure with that gather plugin, this direct
collector reads cgroup files without changing `JobAcctGatherType`.

The alternative `seff-monitor-agent` runs centrally on a login node and reads
Slurm's `sstat` metrics. Enable either that publisher or the per-node cgroup
agents for the dashboard, not both, to avoid duplicate rows.

## Development

```bash
python3 -m py_compile seff.py
python3 seff.py --help
```

## License

MIT
