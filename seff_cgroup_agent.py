#!/usr/bin/env python3
"""Collect per-job cgroup and NVIDIA process metrics on a Slurm compute node."""

import argparse
import fcntl
import json
import logging
import os
import pathlib
import pwd
import re
import signal
import subprocess
import threading
import time
from datetime import datetime, timezone

from seff_monitor import write_snapshot


LOG = logging.getLogger("seff-cgroup-agent")
JOB_CGROUP = re.compile(r"^job_(\d+(?:_\d+)*)$")
UID_CGROUP = re.compile(r"^uid_(\d+)$")


def read_text(path):
    try:
        return pathlib.Path(path).read_text().strip()
    except (OSError, UnicodeError):
        return ""


def read_key_values(path):
    result = {}
    for line in read_text(path).splitlines():
        fields = line.split()
        if len(fields) == 2:
            result[fields[0]] = fields[1]
    return result


def parse_cpu_list(raw):
    cpus = set()
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        try:
            if "-" in item:
                first, last = (int(value) for value in item.split("-", 1))
                cpus.update(range(first, last + 1))
            else:
                cpus.add(int(item))
        except ValueError:
            continue
    return len(cpus)


def find_job_cgroups(root):
    """Find Slurm job_<id> cgroups in a unified cgroup v2 hierarchy."""
    root = pathlib.Path(root).resolve()
    jobs = {}
    for current, dirs, _files in os.walk(root):
        current_path = pathlib.Path(current)
        match = JOB_CGROUP.fullmatch(current_path.name)
        if match:
            jobs[match.group(1)] = current_path
            # A job cgroup cannot contain another job cgroup; avoid walking all
            # task/step leaves twice after finding its allocation parent.
            dirs[:] = []
            continue
        dirs[:] = [name for name in dirs if not (current_path / name).is_symlink()]
    return jobs


def iter_cgroup_pids(job_cgroup):
    for current, _dirs, _files in os.walk(job_cgroup):
        procs = pathlib.Path(current) / "cgroup.procs"
        for value in read_text(procs).splitlines():
            if value.isdigit():
                yield int(value)


def pid_job_id(pid):
    for line in read_text(f"/proc/{pid}/cgroup").splitlines():
        path = line.rsplit(":", 1)[-1]
        for part in pathlib.PurePosixPath(path).parts:
            match = JOB_CGROUP.fullmatch(part)
            if match:
                return match.group(1)
    return None


def process_uid(pid):
    for line in read_text(f"/proc/{pid}/status").splitlines():
        if line.startswith("Uid:"):
            fields = line.split()
            if len(fields) > 1 and fields[1].isdigit():
                return int(fields[1])
    return None


def process_environment(pid):
    try:
        raw = pathlib.Path(f"/proc/{pid}/environ").read_bytes()
    except OSError:
        return {}
    environment = {}
    for item in raw.split(b"\0"):
        if b"=" in item:
            key, value = item.split(b"=", 1)
            environment[key.decode(errors="replace")] = value.decode(errors="replace")
    return environment


def cgroup_user_uid(job_cgroup, pids):
    root_uid = None
    for part in job_cgroup.parts:
        match = UID_CGROUP.fullmatch(part)
        if match:
            uid = int(match.group(1))
            if uid != 0:
                return uid
            root_uid = uid
    for pid in pids[:32]:
        uid = process_uid(pid)
        # Slurm's step daemon can be the first PID in job_<id> and runs as
        # root. Prefer an actual job process over that infrastructure PID.
        if uid not in (None, 0):
            return uid
    return root_uid


def slurm_job_metadata(job_id):
    """Read job owner, name, and submitted command from Slurm."""
    metadata = {"uid": None, "job_name": None, "submit_line": None}
    try:
        result = subprocess.run(
            ["scontrol", "show", "job", "-dd", job_id],
            capture_output=True, text=True, timeout=5, check=True,
        )
    except (FileNotFoundError, subprocess.SubprocessError):
        return metadata
    text = result.stdout
    uid_match = re.search(r"(?:^|\s)UserId=[^ (]+\((\d+)\)(?:\s|$)", text)
    name_match = re.search(r"(?:^|\s)JobName=(\S+)", text)
    command_match = re.search(r"(?:^|\s)Command=(\S+)", text)
    submit_match = re.search(
        r"(?:^|\s)SubmitLine=(.*?)(?=\s{2,}(?:WorkDir|StdErr|StdIn|StdOut|TresPerTask)=|$)",
        text,
        re.DOTALL,
    )
    if uid_match:
        metadata["uid"] = int(uid_match.group(1))
    if name_match:
        metadata["job_name"] = name_match.group(1)
    submit_line = submit_match.group(1).strip() if submit_match else None
    if submit_line in {"", "(null)", "N/A"}:
        submit_line = None
    command = command_match.group(1) if command_match else None
    if command in {"(null)", "N/A"}:
        command = None
    metadata["submit_line"] = submit_line or command
    return metadata


def read_job_metrics(job_cgroup, pids):
    cpu = read_key_values(job_cgroup / "cpu.stat").get("usage_usec")
    memory_current = read_text(job_cgroup / "memory.current")
    memory_limit = read_text(job_cgroup / "memory.max")

    try:
        cpu_usec = int(cpu) if cpu is not None else None
    except ValueError:
        cpu_usec = None
    try:
        memory_bytes = int(memory_current) if memory_current.isdigit() else None
    except (TypeError, ValueError):
        memory_bytes = None
    try:
        memory_limit_bytes = int(memory_limit) if memory_limit.isdigit() else None
    except (TypeError, ValueError):
        memory_limit_bytes = None

    cpus = parse_cpu_list(read_text(job_cgroup / "cpuset.cpus"))
    if not cpus:
        cpus = parse_cpu_list(read_text(job_cgroup / "cpuset.cpus.effective"))

    name = "unknown"
    gpu_count = 0
    # Environment variables only supply optional display/allocation metadata.
    # Avoid opening /proc for every PID in very large jobs.
    for pid in pids[:32]:
        env = process_environment(pid)
        if name == "unknown" and env.get("SLURM_JOB_NAME"):
            name = env["SLURM_JOB_NAME"]
        count = env.get("SLURM_GPUS_ON_NODE", "")
        if count.isdigit():
            gpu_count = max(gpu_count, int(count))
        if not gpu_count:
            for variable in ("SLURM_JOB_GPUS", "SLURM_STEP_GPUS"):
                ids = [part for part in env.get(variable, "").split(",") if part.strip()]
                gpu_count = max(gpu_count, len(ids))

    return {
        "cpu_usec": cpu_usec,
        "memory_bytes": memory_bytes,
        "memory_limit_bytes": memory_limit_bytes,
        "cpus": max(1, cpus),
        "job_name": name,
        "allocated_gpus": gpu_count,
    }


def gpu_process_metrics(job_ids):
    """Use nvidia-smi pmon PID samples, then map each PID to its Slurm cgroup."""
    if not job_ids:
        return {}
    try:
        result = subprocess.run(
            ["nvidia-smi", "pmon", "-c", "1", "-s", "um"],
            capture_output=True, text=True, timeout=15, check=True,
        )
    except (FileNotFoundError, subprocess.SubprocessError):
        return {}

    header = None
    per_job = {}
    pid_jobs = {}
    for line in result.stdout.splitlines():
        stripped = line.strip()
        if stripped.startswith("#"):
            names = stripped.lstrip("# ").split()
            if "gpu" in names and "pid" in names:
                header = names
            continue
        if not stripped or header is None:
            continue
        fields = stripped.split()
        if len(fields) < len(header):
            continue
        row = dict(zip(header, fields))
        pid_text, gpu_index = row.get("pid", ""), row.get("gpu", "")
        if not pid_text.isdigit() or not gpu_index.isdigit():
            continue
        pid = int(pid_text)
        if pid not in pid_jobs:
            pid_jobs[pid] = pid_job_id(pid)
        job_id = pid_jobs[pid]
        if job_id not in job_ids:
            continue

        record = per_job.setdefault(job_id, {"gpu_util_by_device": {}, "memory_mb": 0.0, "devices": set()})
        device = gpu_index
        record["devices"].add(device)
        sm = row.get("sm", "-")
        if sm not in {"-", "N/A"}:
            try:
                record["gpu_util_by_device"].setdefault(device, 0.0)
                record["gpu_util_by_device"][device] += float(sm)
            except ValueError:
                pass
        fb = row.get("fb", "-")
        if fb not in {"-", "N/A"}:
            try:
                record["memory_mb"] += float(fb)
            except ValueError:
                pass

    output = {}
    for job_id, values in per_job.items():
        per_device = [min(100.0, value) for value in values["gpu_util_by_device"].values()]
        output[job_id] = {
            "count": len(values["devices"]),
            "utilization_percent": round(sum(per_device) / len(per_device), 2) if per_device else None,
            "memory_used_mb": round(values["memory_mb"], 2),
        }
    return output


def publish_user(user, snapshots, removed_job_ids, node, home_root=None):
    """Update one user's shared web index while running with that user's UID."""
    home = pathlib.Path(home_root) / user.pw_name if home_root else pathlib.Path(user.pw_dir)
    output_dir = home / "public_html" / "seff"
    output_dir.mkdir(parents=True, exist_ok=True, mode=0o755)
    index_path = output_dir / "metrics-index.json"
    lock_path = output_dir / ".metrics-index.lock"
    filenames = {job_id: f"{job_id}.{node}.json" for job_id in snapshots}

    with lock_path.open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            try:
                entries = json.loads(index_path.read_text())
            except (FileNotFoundError, json.JSONDecodeError):
                entries = {}
            if not isinstance(entries, dict):
                entries = {}

            for job_id in removed_job_ids:
                key = f"{job_id}.{node}"
                entry = entries.pop(key, None)
                filename = entry.get("file", f"{job_id}.{node}.json") if isinstance(entry, dict) else f"{job_id}.{node}.json"
                if pathlib.Path(filename).name == filename:
                    try:
                        (output_dir / filename).unlink()
                    except FileNotFoundError:
                        pass

            for job_id, snapshot in snapshots.items():
                filename = filenames[job_id]
                write_snapshot(output_dir / filename, snapshot)
                entries[f"{job_id}.{node}"] = {
                    "job_id": job_id,
                    "user": snapshot["user"],
                    "node": node,
                    "file": filename,
                    "updated_at": snapshot["updated_at"],
                }

            temporary = index_path.with_suffix(f".tmp.{os.getpid()}")
            temporary.write_text(json.dumps(entries, separators=(",", ":")) + "\n")
            os.chmod(temporary, 0o644)
            os.replace(temporary, index_path)
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def as_user(user, snapshots, removed_job_ids, node, home_root=None):
    if os.geteuid() != 0:
        publish_user(user, snapshots, removed_job_ids, node, home_root)
        return True
    pid = os.fork()
    if pid == 0:
        try:
            os.initgroups(user.pw_name, user.pw_gid)
            os.setgid(user.pw_gid)
            os.setuid(user.pw_uid)
            publish_user(user, snapshots, removed_job_ids, node, home_root)
            os._exit(0)
        except BaseException as error:
            os.write(2, f"seff-cgroup-agent: cannot publish for {user.pw_name}: {error}\n".encode())
            os._exit(1)
    _, status = os.waitpid(pid, 0)
    return os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0


class Collector:
    def __init__(self, cgroup_root, state_file, node, home_root=None):
        self.cgroup_root = pathlib.Path(cgroup_root)
        self.state_file = pathlib.Path(state_file)
        self.node = node
        self.home_root = pathlib.Path(home_root) if home_root else None
        self.history = {}
        self.user_uid_cache = {}
        self.job_metadata = {}
        self.job_metadata_checked = {}
        self.known_jobs = self._load_state()

    def _load_state(self):
        try:
            raw = json.loads(self.state_file.read_text())
        except (FileNotFoundError, json.JSONDecodeError):
            return {}
        known = {}
        if isinstance(raw, dict):
            for job_id, uid in raw.items():
                try:
                    user = pwd.getpwuid(int(uid))
                except (KeyError, TypeError, ValueError):
                    continue
                known[str(job_id)] = user
        return known

    def _save_state(self):
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.state_file.with_suffix(f".tmp.{os.getpid()}")
        temporary.write_text(json.dumps({job_id: user.pw_uid for job_id, user in self.known_jobs.items()}) + "\n")
        os.chmod(temporary, 0o600)
        os.replace(temporary, self.state_file)

    def collect_once(self):
        job_cgroups = find_job_cgroups(self.cgroup_root)
        gpu_metrics = gpu_process_metrics(set(job_cgroups))
        current_users = {}
        snapshots_by_user = {}
        now = time.monotonic()
        wall_now = datetime.now(timezone.utc).isoformat(timespec="seconds")

        for job_id, cgroup in job_cgroups.items():
            pids = list(iter_cgroup_pids(cgroup))
            metadata = self.job_metadata.setdefault(
                job_id, {"uid": None, "job_name": None, "submit_line": None}
            )
            last_checked = self.job_metadata_checked.get(job_id, 0)
            if not metadata["submit_line"] and now - last_checked >= 60:
                fresh_metadata = slurm_job_metadata(job_id)
                for key, value in fresh_metadata.items():
                    if value and value not in {"(null)", "N/A"}:
                        metadata[key] = value
                self.job_metadata_checked[job_id] = now
            uid = cgroup_user_uid(cgroup, pids)
            if uid is None:
                uid = self.user_uid_cache.get(job_id)
            if uid is None:
                uid = metadata["uid"]
            if uid is None:
                LOG.warning("Cannot determine owner for job %s cgroup %s", job_id, cgroup)
                continue
            self.user_uid_cache[job_id] = uid
            try:
                user = pwd.getpwuid(uid)
            except KeyError:
                LOG.warning("UID %s from cgroup for job %s is unknown to NSS", uid, job_id)
                continue

            metrics = read_job_metrics(cgroup, pids)
            previous = self.history.get(job_id)
            cpu_percent = None
            cpu_usec = metrics["cpu_usec"]
            if cpu_usec is not None:
                if previous and cpu_usec >= previous[0]:
                    elapsed = max(now - previous[1], 0.001)
                    cpu_percent = round(min(100.0, (cpu_usec - previous[0]) / 1_000_000 / elapsed / metrics["cpus"] * 100), 2)
                self.history[job_id] = (cpu_usec, now)

            gpu = gpu_metrics.get(job_id, {})
            allocated_gpus = max(metrics["allocated_gpus"], gpu.get("count", 0))
            snapshot = {
                "job_id": job_id,
                "job_name": metadata["job_name"] or metrics["job_name"],
                "submit_line": metadata["submit_line"] or "—",
                "state": "RUNNING",
                "user": user.pw_name,
                "node": self.node,
                "cpus": metrics["cpus"],
                "updated_at": wall_now,
                "cpu_percent": cpu_percent,
                "memory_used_kb": metrics["memory_bytes"] // 1024 if metrics["memory_bytes"] is not None else None,
                "memory_limit_kb": metrics["memory_limit_bytes"] // 1024 if metrics["memory_limit_bytes"] is not None else None,
                "allocated_memory_kb": metrics["memory_limit_bytes"] // 1024 if metrics["memory_limit_bytes"] is not None else None,
                "allocated_gpus": allocated_gpus,
                "gpu": gpu if gpu else ({"count": allocated_gpus, "utilization_percent": None, "memory_used_mb": None} if allocated_gpus else {}),
            }
            current_users[job_id] = user
            snapshots_by_user.setdefault(user.pw_uid, (user, {}))[1][job_id] = snapshot

        for job_id in set(self.history) | set(self.user_uid_cache) | set(self.job_metadata):
            if job_id not in job_cgroups:
                self.history.pop(job_id, None)
                self.user_uid_cache.pop(job_id, None)
                self.job_metadata.pop(job_id, None)
                self.job_metadata_checked.pop(job_id, None)

        previous_users = self.known_jobs.copy()
        old_jobs = set(previous_users) - set(current_users)
        moved_jobs = {
            job_id for job_id, user in current_users.items()
            if job_id in previous_users and previous_users[job_id].pw_uid != user.pw_uid
        }
        for job_id, user in current_users.items():
            self.known_jobs[job_id] = user

        affected_uids = set(snapshots_by_user)
        affected_uids.update(previous_users[job_id].pw_uid for job_id in old_jobs | moved_jobs)
        for uid in affected_uids:
            user = snapshots_by_user.get(uid, (None, {}))[0]
            if user is None:
                user = next((previous_users[job_id] for job_id in old_jobs | moved_jobs if previous_users[job_id].pw_uid == uid), None)
            removed = [job_id for job_id in old_jobs | moved_jobs if previous_users[job_id].pw_uid == uid]
            if user and as_user(user, snapshots_by_user.get(uid, (user, {}))[1], removed, self.node, self.home_root):
                for job_id in old_jobs:
                    self.known_jobs.pop(job_id, None)

        self._save_state()
        LOG.info("Collected %d local job cgroup(s); published %d", len(job_cgroups), len(current_users))


def main():
    parser = argparse.ArgumentParser(description="Collect local Slurm job cgroups as root")
    parser.add_argument(
        "--interval", type=float,
        default=os.environ.get("SEFF_CGROUP_AGENT_INTERVAL", "10"),
        help="Sampling interval in seconds (default: SEFF_CGROUP_AGENT_INTERVAL or 10)",
    )
    parser.add_argument("--once", action="store_true", help="Collect once and exit")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--cgroup-root", default="/sys/fs/cgroup")
    parser.add_argument("--state-file", default="/var/lib/seff-cgroup-agent/jobs.json")
    parser.add_argument(
        "--home-root", default=os.environ.get("SEFF_SHARED_HOME_ROOT"),
        help="shared home root (users' homes are <root>/<username>); defaults to NSS home directories",
    )
    parser.add_argument("--node", default=os.uname().nodename.split(".", 1)[0])
    args = parser.parse_args()
    if args.interval <= 0:
        parser.error("--interval must be greater than zero")
    if os.geteuid() != 0:
        parser.error("the node cgroup collector must run as root")
    if not pathlib.Path(args.cgroup_root, "cgroup.controllers").exists():
        parser.error("this collector currently requires a unified cgroup v2 mount")

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    collector = Collector(args.cgroup_root, args.state_file, args.node, args.home_root)
    stop_event = threading.Event()
    signal.signal(signal.SIGTERM, lambda _signum, _frame: stop_event.set())
    signal.signal(signal.SIGINT, lambda _signum, _frame: stop_event.set())
    while not stop_event.is_set():
        started = time.monotonic()
        try:
            collector.collect_once()
        except (OSError, subprocess.SubprocessError) as error:
            LOG.exception("Collection failed: %s", error)
        if args.once:
            return
        stop_event.wait(max(0, args.interval - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
