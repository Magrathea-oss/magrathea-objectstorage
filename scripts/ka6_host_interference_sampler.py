#!/usr/bin/env python3
"""Host interference sampler for the KA-6 matched MinIO comparison harness.

The comparison contract (docs/adr/0109-product-ratios-require-unrestricted-runtime.md and
docs/runbooks/performance-capacity.md) requires that every interference sample taken during timing
names each CPU-active process that is not the product under test, its client, or the harness. The
runner rejects a sampler file that does not declare the naming column, so this script is part of
the harness contract rather than an operator convenience.

Output: a TSV whose header declares `timestamp`, `cpuPercentTotal`, and `foreignProcesses`. Each
sample line is `epochMillis<TAB>cpuPercentTotal<TAB>name=pid=cpuPercent;...`, where the third column
is empty when nothing foreign is CPU-active.

CPU percentage is a measured delta of utime+stime across the sample interval, not the lifetime
average that `ps %CPU` reports; a long-lived idle process therefore contributes nothing, and a
process that actually burns CPU is named.

Usage:
  scripts/ka6_host_interference_sampler.py --output /tmp/host-interference.tsv \
      --interval 5 --duration 900
  scripts/ka6_host_interference_sampler.py --output ... --interval 5 --stop-file /tmp/sampler.stop
"""

import argparse
import os
import re
import subprocess
import sys
import time

HEADER = "timestamp\tcpuPercentTotal\tforeignProcesses"
TICKS = os.sysconf("SC_CLK_TCK")

# The container names the harness starts are fixed by MatchedMinioComparisonValidation.
PRODUCT_CONTAINER_PATTERN = re.compile(
    r"magrathea-matched-performance|minio-matched-performance")
# Infrastructure that exists only to run or observe the products, not to compete with them.
RUNTIME_NAMES = {
    "dockerd", "containerd", "docker-proxy", "containerd-shim", "systemd", "systemd-journald",
    "systemd-logind", "sshd", "rsyslogd", "getty", "cron", "dbus-daemon", "NetworkManager",
    "sudo", "login", "top", "htop", "atop",
}
# Kernel worker threads share CPU accounting with the kernel, not with a competing workload. The
# principled test is parentage: every kernel worker thread is a direct descendant of kthreadd.
KTHREADD_PID = 2
KERNEL_NAME_PREFIXES = ("kworker", "ksoftirqd", "migration", "rcu_", "irq/", "swapper", "napi/",
                        "kcompactd", "ksmd", "jmt", "jbd2", "kswapd", "mm_reclaim")


def pid_list():
    return [int(entry) for entry in os.listdir("/proc") if entry.isdigit()]


def read(path):
    with open(path, "rb") as handle:
        return handle.read().decode("utf-8", "replace").replace("\0", " ").strip()


def docker_containers():
    """Running comparison containers as (id, name) pairs, empty and warned when the query fails.

    A silent empty answer here is what made both observed runs uninterpretable: without the
    container identity the sampler cannot tell the product under test from a foreign process, and
    the naming column then describes the measurement itself instead of host interference.
    """
    try:
        out = subprocess.run(["docker", "ps", "--format", "{{.ID}} {{.Names}}"],
                             capture_output=True, text=True, timeout=10, check=False)
    except (subprocess.SubprocessError, OSError) as failure:
        warn_once(f"container lookup impossible: {failure}")
        return []
    if out.returncode != 0:
        warn_once(f"container lookup failed: {out.stderr.strip()[:180]}")
        return []
    return [fields for line in out.stdout.splitlines()
            if (fields := line.split()) and PRODUCT_CONTAINER_PATTERN.search(fields[1])]


def product_container_ids():
    """Container ids of the running comparison containers, so their processes are not foreign."""
    return {identifier for identifier, _name in docker_containers()}


WARNED = set()


def warn_once(message):
    """Report a sampling blind spot on stderr instead of writing a misleading empty column."""
    if message not in WARNED:
        WARNED.add(message)
        print(f"warning: {message}", file=sys.stderr, flush=True)


def stat_ticks(pid):
    """utime + stime in clock ticks from /proc/<pid>/stat, whose second field holds the name."""
    text = read(f"/proc/{pid}/stat")
    fields = text.split(") ", 1)
    if len(fields) != 2:
        raise OSError(f"unparsable stat for pid {pid}")
    tail = fields[1].split()
    return int(tail[11]) + int(tail[12])


def comm(pid):
    return read(f"/proc/{pid}/comm") or f"pid{pid}"


def ppid(pid):
    """Parent pid from /proc/<pid>/stat, indexing past the parenthesised process name."""
    fields = read(f"/proc/{pid}/stat").split(") ", 1)
    if len(fields) != 2:
        raise OSError(f"unparsable stat for pid {pid}")
    return int(fields[1].split()[1])


def is_kernel_thread(pid):
    """A direct child of kthreadd is kernel worker CPU, never a competing userland workload."""
    try:
        return ppid(pid) == KTHREADD_PID
    except (OSError, IndexError, ValueError):
        return False

def container_init_pids():
    """Host pids of the product processes, resolved from the daemon and from the process tree.

    Knowing the container id is not enough when a container keeps a private cgroup namespace, so
    the container init pid is resolved as well and every process below it is excluded by
    parentage. Both lookups are per sample because the containers start and stop between phases.
    """
    roots = set()
    for identifier, _name in docker_containers():
        try:
            out = subprocess.run(
                ["docker", "inspect", "--format", "{{.State.Pid}}", identifier],
                capture_output=True, text=True, timeout=10, check=False).stdout.strip()
        except (subprocess.SubprocessError, OSError) as failure:
            warn_once(f"container process lookup impossible: {failure}")
            continue
        if out.isdigit() and int(out) > 0:
            roots.add(int(out))
    return roots


def container_init_pids():
    """Host pids of the product processes, read from the daemon rather than from cgroup paths.

    A container created with the default private cgroup namespace reports "0::/" in
    /proc/<pid>/cgroup, so searching that file for the container id cannot recognise the product
    under test, and the product would be named as foreign interference in every phase that uses
    CPU. Its own process must never be named, so the daemon is asked for the container init pid
    and the whole process subtree below it is excluded by parentage, which works for every cgroup
    layout and for --network host and --pid host containers.
    """
    roots = set()
    for identifier, _name in docker_containers():
        try:
            out = subprocess.run(
                ["docker", "inspect", "--format", "{{.State.Pid}}", identifier],
                capture_output=True, text=True, timeout=10, check=True).stdout.strip()
        except (subprocess.SubprocessError, OSError):
            continue
        if out.isdigit() and int(out) > 0:
            roots.add(int(out))
    return roots


def descendants(roots):
    """Every pid whose ancestor chain reaches one of the given pids, including the roots."""
    if not roots:
        return set()
    children = {}
    for pid in pid_list():
        try:
            parent = ppid(pid)
        except (OSError, IndexError, ValueError):
            continue
        children.setdefault(parent, []).append(pid)
    found = set(roots)
    pending = list(roots)
    while pending:
        for child in children.get(pending.pop(), []):
            if child not in found:
                found.add(child)
                pending.append(child)
    return found


def snapshot():
    observed = {}
    for pid in pid_list():
        try:
            observed[pid] = (stat_ticks(pid), comm(pid))
        except (OSError, IndexError, ValueError):
            continue
    return observed


def ancestors(target):
    pids, current = {target}, target
    while True:
        try:
            status = read(f"/proc/{current}/status")
        except OSError:
            return pids
        parent = re.search(r"^PPid:\s+(\d+)$", status, re.M)
        if not parent or int(parent.group(1)) <= 1 or int(parent.group(1)) in pids:
            return pids
        current = int(parent.group(1))
        pids.add(current)


def harness_pids():
    """This sampler, its shell and session ancestors, and the Maven/Surefire client JVM."""
    pids = ancestors(os.getpid())
    for pid in pid_list():
        try:
            cmdline = read(f"/proc/{pid}/cmdline").lower()
        except OSError:
            continue
        if not cmdline:
            continue
        if "ka6_host_interference_sampler" in cmdline:
            pids |= ancestors(pid)
        elif re.search(r"surefire|mojoloader|\bmaven\b|magrathea-ka6-run", cmdline):
            pids |= ancestors(pid)
    return pids


def is_foreign(pid, name, container_ids, excluded):
    if pid in excluded or name in RUNTIME_NAMES:
        return False
    if name.startswith(KERNEL_NAME_PREFIXES) or is_kernel_thread(pid):
        return False
    try:
        cgroup = read(f"/proc/{pid}/cgroup")
    except OSError:
        return False
    return not any(identifier and identifier in cgroup for identifier in container_ids)


def main():
    parser = argparse.ArgumentParser(
        description="Sample foreign CPU-active processes for the KA-6 matched comparison.")
    parser.add_argument("--output", required=True)
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--duration", type=float, default=0.0,
                        help="seconds to sample; zero means until --stop-file appears")
    parser.add_argument("--stop-file", default="")
    arguments = parser.parse_args()
    interval = arguments.interval
    if interval < 1.0:
        raise SystemExit("interval must be at least one second")

    output = os.path.abspath(arguments.output)
    directory = os.path.dirname(output)
    if directory:
        os.makedirs(directory, exist_ok=True)
    previous = snapshot()
    started = time.time()
    deadline = started + arguments.duration if arguments.duration > 0 else None

    with open(output, "w", encoding="utf-8", newline="") as handle:
        handle.write(HEADER + "\n")
        handle.flush()
        while True:
            if deadline is not None and time.time() >= deadline:
                return 0
            if arguments.stop_file and os.path.exists(arguments.stop_file):
                os.unlink(arguments.stop_file)
                return 0
            time.sleep(interval)
            ids = product_container_ids()
            # The client JVM starts after the sampler and the product containers start and stop
            # between phases, so both exclusion sets are recomputed for every sample.
            excluded = harness_pids() | descendants(container_init_pids())
            observed = snapshot()
            named = []
            for pid, (ticks, name) in observed.items():
                base = previous.get(pid)
                if base is None:
                    continue
                percent = 100.0 * ((ticks - base[0]) / TICKS) / interval
                if percent > 0.0 and is_foreign(pid, name, ids, excluded):
                    named.append((name, pid, percent))
            previous = observed
            named.sort(key=lambda entry: -entry[2])
            total = sum(percent for _, _, percent in named)
            cell = ";".join(f"{name}={pid}={percent:.2f}" for name, pid, percent in named)
            handle.write(f"{int(time.time() * 1000)}\t{total:.2f}\t{cell}\n")
            handle.flush()


if __name__ == "__main__":
    sys.exit(main())
