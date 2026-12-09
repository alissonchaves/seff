#!/usr/bin/env python3
"""Publish Slurm's live job accounting metrics for the web dashboard."""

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


LOG = logging.getLogger("seff-monitor-agent")
COLLECTOR = "seff-login-agent"
SQUEUE_FORMAT = "%i|%u|%j|%N|%C|%m|%D|%b"
SSTAT_FORMAT = "JobID,AveCPU,MaxRSS,TresUsageInTot,TresUsageInAve,AllocTRES"


def run_command(args, timeout=30):
    result = subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=True)
    return result.stdout


def running_jobs():
    output = run_command([
        "squeue", "--all", "--noheader", "--array", "--states=RUNNING",
        f"--format={SQUEUE_FORMAT}",
    ])
    jobs = {}
    for line in output.splitlines():
        fields = line.split("|", 7)
        if len(fields) != 8:
            LOG.warning("Ignoring malformed squeue row: %s", line)
            continue
        job_id, user, name, nodes, cpus, memory, node_count, tres_per_node = fields
        try:
            jobs[job_id] = {
                "job_id": job_id,
                "user": user,
                "job_name": name,
                "nodes": nodes,
                "cpus": max(1, int(cpus)),
                "requested_memory": memory,
                "node_count": max(1, int(node_count)),
                "gpu_request": parse_gpu_count(tres_per_node) if tres_per_node else 0,
            }
        except ValueError:
            LOG.warning("Ignoring squeue row with invalid resource values: %s", line)
    return jobs


def query_steps(job_ids):
    results = {job_id: [] for job_id in job_ids}
    # Keep argument size bounded while still batching requests to slurmctld.
    for start in range(0, len(job_ids), 100):
        batch = job_ids[start:start + 100]
        output = run_command([
            "sstat", "--allsteps", "--jobs", ",".join(batch),
            "--parsable2", "--noheader", f"--format={SSTAT_FORMAT}",
        ])
        for line in output.splitlines():
            fields = line.split("|", 5)
            if len(fields) != 6:
                continue
            step, ave_cpu, max_rss, tres_total, tres_average, alloc_tres = fields
            job_id = step.split(".", 1)[0]
            if job_id in results:
                results[job_id].append({
                    "ave_cpu": ave_cpu,
                    "max_rss": max_rss,
                    "tres_total": tres_total,
                    "tres_average": tres_average,
                    "alloc_tres": alloc_tres,
                })
    return results


def parse_tres(raw):
    parsed = {}
    for item in raw.split(","):
        if "=" in item:
            key, value = item.split("=", 1)
            parsed[key.strip()] = value.strip()
    return parsed


def parse_gpu_count(*raw_values):
    for raw in raw_values:
        total = 0
        for key, value in parse_tres(raw).items():
            if key == "gres/gpu" or key.startswith("gres/gpu:"):
                try:
                    total += int(value)
                except ValueError:
                    pass
        if total:
            return total
    return 0


def parse_memory(value, default_unit="K"):
    if not value:
        return None
    match = re.fullmatch(r"\s*([0-9]+(?:\.[0-9]+)?)\s*([KMGTPE]?)(?:i?B)?\s*", value, re.I)
    if not match:
        return None
    amount = float(match.group(1))
    unit = (match.group(2) or default_unit).upper()
    powers = {"K": 0, "M": 1, "G": 2, "T": 3, "P": 4, "E": 5}
    return int(amount * (1024 ** powers[unit]))


def parse_cpu_seconds(value):
    if not value or value in {"N/A", "Unknown"}:
        return None
    try:
        days = 0
        if "-" in value:
            day_text, value = value.split("-", 1)
            days = int(day_text)
        parts = [float(part) for part in value.split(":")]
        if len(parts) == 3:
            hours, minutes, seconds = parts
        elif len(parts) == 2:
            hours, minutes, seconds = 0, *parts
        else:
            return float(value) + days * 86400
        return days * 86400 + hours * 3600 + minutes * 60 + seconds
    except ValueError:
        return None


def parse_memory_request(value, cpus, nodes):
    value = value.strip()
    per_cpu = value.lower().endswith("c")
    if per_cpu:
        value = value[:-1]
    kib = parse_memory(value)
    if kib is None or kib <= 0:
        return None
    return kib * cpus if per_cpu else kib * nodes


def aggregate(job, rows):
    cpu_values, memory_values, rss_values = [], [], []
    gpu_util_values, gpu_memory_values = [], []
    gpu_count, allocated_memory = parse_gpu_count(*(row["alloc_tres"] for row in rows)), parse_memory_request(
        job["requested_memory"], job["cpus"], job["node_count"],
    )

    for row in rows:
        total = parse_tres(row["tres_total"])
        average = parse_tres(row["tres_average"])
        allocated = parse_tres(row["alloc_tres"])
        cpu = parse_cpu_seconds(total.get("cpu", ""))
        if cpu is not None:
            cpu_values.append(cpu)
        rss = parse_memory(row["max_rss"])
        if rss is not None:
            rss_values.append(rss)
        memory = parse_memory(total.get("mem", ""))
        if memory is not None:
            memory_values.append(memory)
        if allocated_memory is None and allocated.get("mem"):
            allocated_memory = parse_memory(allocated["mem"])

        try:
            gpu_util_values.append(float(average.get("gres/gpuutil", "")))
        except ValueError:
            pass
        gpu_memory = parse_memory(total.get("gres/gpumem", ""), default_unit="M")
        if gpu_memory is not None:
            gpu_memory_values.append(gpu_memory)

    if not gpu_count:
        gpu_count = job.get("gpu_request", 0)
    gpu = {}
    if gpu_count or gpu_util_values or gpu_memory_values:
        gpu = {
            "count": gpu_count,
            "utilization_percent": round(sum(gpu_util_values) / len(gpu_util_values), 2)
            if gpu_util_values else None,
            "memory_used_mb": round(sum(gpu_memory_values) / 1024, 2)
            if gpu_memory_values else None,
        }
    return {
        "cpu_seconds": sum(cpu_values) if cpu_values else None,
        "memory_used_kb": sum(memory_values) if memory_values else (max(rss_values) if rss_values else None),
        "allocated_memory_kb": allocated_memory,
        "allocated_gpus": gpu_count,
        "gpu": gpu,
    }


def make_snapshots(jobs, steps, history, now):
    snapshots = {}
    for job_id, job in jobs.items():
        metrics = aggregate(job, steps.get(job_id, []))
        cpu_percent = None
        cpu_seconds = metrics["cpu_seconds"]
        previous = history.get(job_id)
        if cpu_seconds is not None:
            if previous and cpu_seconds >= previous[0]:
                elapsed = max(now - previous[1], 0.001)
                cpu_percent = round(min(100.0, (cpu_seconds - previous[0]) / elapsed / job["cpus"] * 100), 2)
            history[job_id] = (cpu_seconds, now)

        snapshots[job_id] = {
            "job_id": job_id,
            "job_name": job["job_name"],
            "submit_line": "—",
            "state": "RUNNING",
            "user": job["user"],
            "node": job["nodes"],
            "cpus": job["cpus"],
            "updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "cpu_percent": cpu_percent,
            "memory_used_kb": metrics["memory_used_kb"],
            "memory_limit_kb": metrics["allocated_memory_kb"],
            "allocated_memory_kb": metrics["allocated_memory_kb"],
            "allocated_gpus": metrics["allocated_gpus"],
            "gpu": metrics["gpu"],
        }
    for job_id in list(history):
        if job_id not in jobs:
            history.pop(job_id, None)
    return snapshots


def write_user_index(home, snapshots):
    output_dir = pathlib.Path(home) / "public_html" / "seff"
    output_dir.mkdir(parents=True, exist_ok=True, mode=0o755)
    index_path = output_dir / "metrics-index.json"
    lock_path = output_dir / ".metrics-index.lock"
    current_keys = {f"{job_id}.login-agent" for job_id in snapshots}

    with lock_path.open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            try:
                entries = json.loads(index_path.read_text())
            except (FileNotFoundError, json.JSONDecodeError):
                entries = {}
            if not isinstance(entries, dict):
                entries = {}
            for key, entry in list(entries.items()):
                if isinstance(entry, dict) and entry.get("collector") == COLLECTOR and key not in current_keys:
                    filename = entry.get("file", "")
                    if pathlib.Path(filename).name == filename:
                        try:
                            (output_dir / filename).unlink()
                        except FileNotFoundError:
                            pass
                    entries.pop(key, None)

            for job_id, snapshot in snapshots.items():
                filename = f"{job_id}.login-agent.json"
                write_snapshot(output_dir / filename, snapshot)
                entries[f"{job_id}.login-agent"] = {
                    "job_id": job_id,
                    "user": snapshot["user"],
                    "node": snapshot["node"],
                    "file": filename,
                    "updated_at": snapshot["updated_at"],
                    "collector": COLLECTOR,
                }
            temporary = index_path.with_suffix(f".tmp.{os.getpid()}")
            temporary.write_text(json.dumps(entries, separators=(",", ":")) + "\n")
            os.chmod(temporary, 0o644)
            os.replace(temporary, index_path)
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def publish_user(user, snapshots):
    if os.geteuid() != 0:
        write_user_index(user.pw_dir, snapshots)
        return True
    pid = os.fork()
    if pid == 0:
        try:
            os.initgroups(user.pw_name, user.pw_gid)
            os.setgid(user.pw_gid)
            os.setuid(user.pw_uid)
            write_user_index(user.pw_dir, snapshots)
            os._exit(0)
        except BaseException as error:
            os.write(2, f"seff-monitor-agent: cannot publish for {user.pw_name}: {error}\n".encode())
            os._exit(1)
    _, status = os.waitpid(pid, 0)
    if not os.WIFEXITED(status) or os.WEXITSTATUS(status) != 0:
        LOG.warning("Could not publish metrics for %s", user.pw_name)
        return False
    return True


def collect_once(history, known_users):
    jobs = running_jobs()
    steps = query_steps(list(jobs))
    snapshots = make_snapshots(jobs, steps, history, time.monotonic())
    by_user = {}
    for job_id, snapshot in snapshots.items():
        try:
            user = pwd.getpwnam(snapshot["user"])
        except KeyError:
            LOG.warning("Cannot resolve Slurm user through NSS: %s", snapshot["user"])
            continue
        by_user.setdefault(user.pw_uid, (user, {}))[1][job_id] = snapshot

    active_uids = set(by_user)
    known_users.update({uid: pair[0] for uid, pair in by_user.items()})
    for uid, user in list(known_users.items()):
        if publish_user(user, by_user.get(uid, (user, {}))[1]) and uid not in active_uids:
            known_users.pop(uid, None)
    LOG.info("Published %d running job(s) for %d user(s)", len(snapshots), len(by_user))


def load_known_users(state_file):
    try:
        uids = json.loads(pathlib.Path(state_file).read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return {}
    known = {}
    for uid in uids:
        try:
            user = pwd.getpwuid(int(uid))
        except (KeyError, TypeError, ValueError):
            continue
        known[user.pw_uid] = user
    return known


def save_known_users(state_file, known_users):
    path = pathlib.Path(state_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(f".tmp.{os.getpid()}")
    temporary.write_text(json.dumps(sorted(known_users)) + "\n")
    os.chmod(temporary, 0o600)
    os.replace(temporary, path)


def main():
    parser = argparse.ArgumentParser(description="Publish live Slurm metrics for all running jobs")
    parser.add_argument("--interval", type=float, default=30, help="Polling interval in seconds (default: 30)")
    parser.add_argument("--once", action="store_true", help="Collect once and exit")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument(
        "--state-file", default="/var/lib/seff-monitor-agent/users.json",
        help="Root-owned list of user IDs whose stale entries should be removed",
    )
    args = parser.parse_args()
    if args.interval <= 0:
        parser.error("--interval must be greater than zero")
    if os.geteuid() != 0:
        parser.error("run as root to query all users' live metrics")

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    history, known_users = {}, load_known_users(args.state_file)
    stop_event = threading.Event()
    signal.signal(signal.SIGTERM, lambda _signum, _frame: stop_event.set())
    signal.signal(signal.SIGINT, lambda _signum, _frame: stop_event.set())
    while not stop_event.is_set():
        started = time.monotonic()
        try:
            collect_once(history, known_users)
            save_known_users(args.state_file, known_users)
        except (FileNotFoundError, subprocess.SubprocessError, OSError) as error:
            LOG.error("Collection failed: %s", error)
        if args.once:
            return
        stop_event.wait(max(0, args.interval - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
