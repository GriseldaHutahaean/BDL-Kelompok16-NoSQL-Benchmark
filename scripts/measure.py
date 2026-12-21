"""Shared measurement helpers. Server memory is sampled, not an exact peak."""
import csv
import re
import subprocess
import threading
import time
import platform
import statistics
import psutil
from benchmark_config import POLL_SECONDS, utcnow

MB = 1_000_000


def cmd_output(args, timeout=8):
    try:
        return subprocess.check_output(args, text=True, stderr=subprocess.DEVNULL,
                                       timeout=timeout).strip()
    except (OSError, subprocess.SubprocessError):
        return None


def docker_memory_mb(container):
    if not container:
        return None
    s = cmd_output(["docker", "stats", "--no-stream", "--format",
                    "{{.MemUsage}}", container], timeout=8)
    if not s:
        return None
    matched = re.match(r"\s*([\d.]+)\s*(B|kB|KB|MB|GB|KiB|MiB|GiB)\s*/", s)
    if not matched:
        return None
    n, unit = matched.groups()
    scale = {"B": 1, "kB": 1000, "KB": 1000, "MB": MB, "GB": 10**9,
             "KiB": 1024, "MiB": 1024**2, "GiB": 1024**3}
    return float(n) * scale[unit] / MB


def server_info(container):
    if not container:
        return None
    return cmd_output(["docker", "inspect", "--format",
                       "{{.Image}}|{{.HostConfig.Memory}}|{{.HostConfig.NanoCpus}}|{{.State.Status}}",
                       container])


def environment(adapter):
    vm = psutil.virtual_memory()
    return {"utc": utcnow(), "os": platform.platform(),
            "processor": platform.processor(), "python": platform.python_version(),
            "ram_total_mb": vm.total / MB, "logical_cpu": psutil.cpu_count(),
            "physical_cpu": psutil.cpu_count(logical=False),
            "docker": cmd_output(["docker", "version", "--format",
                                  "{{.Client.Version}} / {{.Server.Version}}"]),
            "compose": cmd_output(["docker", "compose", "version"]),
            "container_image_memory_nano_cpus_status": server_info(adapter.container),
            "database": adapter.metadata()}


def percentile(samples, q):
    if not samples:
        return None
    ordered = sorted(samples)
    h = (len(ordered)-1) * q
    l = int(h)
    upper = min(l+1, len(ordered)-1)
    return ordered[l] + (ordered[upper]-ordered[l])*(h-l)


def stats(samples):
    return {"average_latency_ms": statistics.mean(samples) if samples else None,
            "p95_latency_ms": percentile(samples, .95),
            "p99_latency_ms": percentile(samples, .99)}


class Monitor:
    def __init__(self, container):
        self.container = container
        self.process = psutil.Process()
        self.stop_event = threading.Event()
        self.rows = []
        self.threads = []
        self.idle_client = self.process.memory_info().rss / MB
        self.idle_server = docker_memory_mb(container)

    def sample(self, scope, get, interval):
        while not self.stop_event.is_set():
            value = get()
            when = time.perf_counter()
            if value is not None:
                self.rows.append((scope, when, value))
            self.stop_event.wait(interval)

    def start(self):
        self.start_at = time.perf_counter()
        for scope, getter, interval in (
                ("client_rss", lambda: self.process.memory_info().rss / MB, POLL_SECONDS),
                ("server_container", lambda: docker_memory_mb(self.container), 0.5)):
            if scope == "server_container" and not self.container:
                continue
            t = threading.Thread(target=self.sample, args=(scope, getter, interval), daemon=True)
            t.start()
            self.threads.append(t)

    def finish(self, end_at, path, measured_start=None):
        self.stop_event.set()
        for t in self.threads:
            t.join(timeout=10)
        start_at = self.start_at if measured_start is None else measured_start
        rows = [(s, t-start_at, v) for s, t, v in self.rows
                if start_at <= t <= end_at]
        with path.open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["scope", "elapsed_s", "memory_mb"])
            w.writerows(rows)
        client = [v for s, _, v in rows if s == "client_rss"]
        server = [v for s, _, v in rows if s == "server_container"]
        return {
            "memory_peak_mb": max(server) if server else None,
            "memory_avg_mb": statistics.mean(server) if server else None,
            "server_memory_samples": len(server),
            "idle_server_memory_mb": self.idle_server,
            "client_memory_peak_mb": max(client) if client else None,
            "client_memory_avg_mb": statistics.mean(client) if client else None,
            "client_memory_samples": len(client),
            "idle_client_memory_mb": self.idle_client,
            "memory_note": "Docker sampled memory usage; peak is sampled, not exact; "
                           "N/A if remote or no in-window sample. Client RSS separate.",
        }
