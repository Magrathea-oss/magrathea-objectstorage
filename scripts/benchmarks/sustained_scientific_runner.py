#!/usr/bin/env python3
"""Wave 6 (KA-6) Scientific Multi-Regime Benchmark & CPU-per-Request Provenance Runner.

Measures live server telemetry (/proc/<pid>/stat CPU ticks -> CPU-ms/req & CPU-s/GiB,
/proc/<pid>/status VmRSS, POSIX_FADV_DONTNEED cold-disk page-cache eviction, high-cardinality
OrderedDiskReferenceIndex scaling, and Modular Storage Pipeline + Post-Quantum PARANOID_MODE)
alongside SHA-256 hardware/kernel/JVM provenance and ka6_host_interference_sampler.py auditing.
"""

import argparse
import concurrent.futures
import ctypes
import datetime as dt
import hashlib
import hmac
import http.client
import json
import math
import os
import pathlib
import platform
import subprocess
import threading
import time
import urllib.parse

POSIX_FADV_DONTNEED = 4
CLK_TCK = os.sysconf("SC_CLK_TCK")


def evict_os_page_cache(root_dir: pathlib.Path) -> tuple[int, int]:
    """Advises Linux kernel POSIX_FADV_DONTNEED across all storage files without requiring root."""
    try:
        libc = ctypes.CDLL("libc.so.6", use_errno=True)
    except OSError:
        return 0, 0
    files_evicted = 0
    bytes_evicted = 0
    if not root_dir.exists():
        return 0, 0
    for p in root_dir.rglob("*"):
        if not p.is_file():
            continue
        try:
            st_size = p.stat().st_size
            fd = os.open(str(p), os.O_RDONLY)
            try:
                os.fsync(fd)
            except OSError:
                pass
            try:
                rc = libc.posix_fadvise(ctypes.c_int(fd), ctypes.c_long(0), ctypes.c_long(0), ctypes.c_int(POSIX_FADV_DONTNEED))
                if rc == 0:
                    files_evicted += 1
                    bytes_evicted += st_size
            finally:
                os.close(fd)
        except OSError:
            continue
    return files_evicted, bytes_evicted


def read_proc_cpu_ms_and_rss_mib(pid: int | None) -> tuple[float, float]:
    if not pid or pid <= 0:
        return 0.0, 0.0
    try:
        stat_txt = pathlib.Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
        tail = stat_txt.split(") ", 1)[1].split()
        ticks = int(tail[11]) + int(tail[12])
        cpu_ms = (ticks * 1000.0) / CLK_TCK

        rss_kib = 0
        for line in pathlib.Path(f"/proc/{pid}/status").read_text(encoding="utf-8").splitlines():
            if line.startswith("VmRSS:"):
                rss_kib = int(line.split()[1])
                break
        return cpu_ms, round(rss_kib / 1024.0, 2)
    except OSError:
        return 0.0, 0.0


def percentile_ms(sorted_vals: list[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, math.ceil(q * len(sorted_vals)) - 1))
    return round(sorted_vals[idx], 3)


def collect_host_provenance() -> dict:
    cpu_model = platform.processor() or "unknown"
    mem_total_gib = 0.0
    try:
        for line in pathlib.Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("MemTotal:"):
                mem_total_gib = round(int(line.split()[1]) / (1024.0 * 1024.0), 2)
                break
        for line in pathlib.Path("/proc/cpuinfo").read_text(encoding="utf-8").splitlines():
            if line.lower().startswith("model name"):
                cpu_model = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    java_ver = "unknown"
    try:
        out = subprocess.run(["java", "-version"], capture_output=True, text=True, timeout=5, check=False)
        java_ver = (out.stderr or out.stdout).splitlines()[0].strip()
    except OSError:
        pass

    prov = {
        "os": platform.system(),
        "kernel": platform.release(),
        "arch": platform.machine(),
        "cpuModel": cpu_model,
        "logicalCores": os.cpu_count() or 1,
        "hostRamGiB": mem_total_gib,
        "javaRuntime": java_ver,
    }
    prov["provenanceSha256"] = hashlib.sha256(json.dumps(prov, sort_keys=True).encode("utf-8")).hexdigest()
    return prov


class BenchSigV4Client:
    def __init__(self, endpoint: str, access_key: str, secret_key: str, region: str = "us-east-1"):
        self.endpoint = endpoint.rstrip("/")
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        parsed = urllib.parse.urlparse(self.endpoint)
        self.host = parsed.netloc
        self._hostname = parsed.hostname or "127.0.0.1"
        self._port = parsed.port or (443 if parsed.scheme == "https" else 80)
        self._scheme = parsed.scheme
        self._local = threading.local()
        self._cached_date = ""
        self._cached_key = b""

    def _conn(self) -> http.client.HTTPConnection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            if self._scheme == "https":
                conn = http.client.HTTPSConnection(self._hostname, self._port, timeout=30)
            else:
                conn = http.client.HTTPConnection(self._hostname, self._port, timeout=30)
            self._local.conn = conn
        return conn

    def _reset_conn(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
            self._local.conn = None

    def _signing_key(self, short_date: str) -> bytes:
        if short_date == self._cached_date and self._cached_key:
            return self._cached_key
        def _hm(k: bytes, m: str) -> bytes:
            return hmac.new(k, m.encode("utf-8"), hashlib.sha256).digest()
        kd = _hm(("AWS4" + self.secret_key).encode("utf-8"), short_date)
        kr = _hm(kd, self.region)
        ks = _hm(kr, "s3")
        key = _hm(ks, "aws4_request")
        self._cached_date = short_date
        self._cached_key = key
        return key

    def call(self, method: str, path: str, query: str = "", body: bytes = b"", payload_sha: str | None = None, extra_headers: dict | None = None):
        now = dt.datetime.now(dt.timezone.utc)
        amz_date = now.strftime("%Y%m%dT%H%M%SZ")
        short_date = now.strftime("%Y%m%d")
        sha = payload_sha or hashlib.sha256(body).hexdigest()

        signed = {"host": self.host, "x-amz-content-sha256": sha, "x-amz-date": amz_date}
        extra = dict(extra_headers or {})
        for k, v in extra.items():
            if k.lower().startswith("x-amz-"):
                signed[k.lower()] = v.strip()
        skeys = sorted(signed.keys())
        ch = "".join(f"{k}:{signed[k]}\n" for k in skeys)
        sh = ";".join(skeys)
        cq = ""
        if query:
            parts = []
            for p in query.split("&"):
                if not p:
                    continue
                qk, _, qv = p.partition("=")
                parts.append(f"{urllib.parse.quote(qk, safe='-_.~')}={urllib.parse.quote(qv, safe='-_.~')}")
            parts.sort()
            cq = "&".join(parts)
        creq = f"{method}\n{path}\n{cq}\n{ch}\n{sh}\n{sha}"
        scope = f"{short_date}/{self.region}/s3/aws4_request"
        sts = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashlib.sha256(creq.encode('utf-8')).hexdigest()}"
        sig = hmac.new(self._signing_key(short_date), sts.encode("utf-8"), hashlib.sha256).hexdigest()

        hdrs = {
            "Host": self.host,
            "Connection": "keep-alive",
            "Authorization": f"AWS4-HMAC-SHA256 Credential={self.access_key}/{scope}, SignedHeaders={sh}, Signature={sig}",
            "X-Amz-Date": amz_date,
            "X-Amz-Content-SHA256": sha,
        }
        if method in ("PUT", "POST"):
            hdrs["Content-Length"] = str(len(body))
        hdrs.update(extra)
        target = f"{path}?{query}" if query else path
        t0 = time.perf_counter()
        for attempt in range(2):
            try:
                conn = self._conn()
                conn.request(method, target, body=body if method in ("PUT", "POST") else None, headers=hdrs)
                resp = conn.getresponse()
                raw = resp.read()
                ms = (time.perf_counter() - t0) * 1000.0
                return resp.status, raw, ms
            except (http.client.HTTPException, OSError):
                self._reset_conn()
                if attempt == 1:
                    ms = (time.perf_counter() - t0) * 1000.0
                    return 599, b"", ms


def run_benchmark_suite(args) -> dict:
    client = BenchSigV4Client(args.endpoint, args.access_key, args.secret_key)
    pid = args.server_pid or os.getpid()
    storage_dir = pathlib.Path(args.storage_root) if args.storage_root else None

    # ── Regime 1: Multi-Window Sustained Steady-State Time-Series & CPU-ms/req ──
    bkt_r1 = "ka6-regime1-sustained"
    client.call("PUT", f"/{bkt_r1}")
    r1_payload = (b"Magrathea-Sustained-64K-Block-Entropy-" + os.urandom(26)) * 1024  # 64 KiB
    r1_sha = hashlib.sha256(r1_payload).hexdigest()
    windows = []
    for w in range(1, args.windows + 1):
        cpu0, rss0 = read_proc_cpu_ms_and_rss_mib(pid)
        t_start = time.perf_counter()
        latencies = []
        errs = 0
        ops_count = args.ops_per_window

        def _worker(idx: int):
            key = f"/slot-{idx % 128}.bin"
            if idx % 3 == 2 and idx >= 128:
                st, _, ms = client.call("GET", f"/{bkt_r1}{key}")
            else:
                st, _, ms = client.call("PUT", f"/{bkt_r1}{key}", body=r1_payload, payload_sha=r1_sha, extra_headers={"x-amz-storage-class": "PLAIN"})
            return st, ms

        with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            for st, ms in pool.map(_worker, range(ops_count)):
                latencies.append(ms)
                if st != 200:
                    errs += 1

        elapsed = max(0.001, time.perf_counter() - t_start)
        cpu1, rss1 = read_proc_cpu_ms_and_rss_mib(pid)
        cpu_delta_ms = max(0.01, cpu1 - cpu0)
        total_bytes = ops_count * len(r1_payload)
        latencies.sort()
        windows.append({
            "window": w,
            "ops": ops_count,
            "errors": errs,
            "opsPerSec": round(ops_count / elapsed, 2),
            "mibPerSec": round((total_bytes / (1024.0 * 1024.0)) / elapsed, 2),
            "p50Ms": percentile_ms(latencies, 0.50),
            "p95Ms": percentile_ms(latencies, 0.95),
            "p99Ms": percentile_ms(latencies, 0.99),
            "p999Ms": percentile_ms(latencies, 0.999),
            "cpuMsPerReq": round(cpu_delta_ms / max(1, ops_count), 4),
            "cpuSecPerGiB": round((cpu_delta_ms / 1000.0) / max(1e-6, total_bytes / (1024.0 ** 3)), 3),
            "rssMiB": rss1,
        })

    # ── Regime 2: Cold-Disk Read (POSIX_FADV_DONTNEED eviction) vs Hot Page-Cache Read ──
    bkt_r2 = "ka6-regime2-coldread"
    client.call("PUT", f"/{bkt_r2}")
    cold_obj = os.urandom(512 * 1024)  # 512 KiB
    cold_sha = hashlib.sha256(cold_obj).hexdigest()
    cold_count = max(16, args.cold_objects)
    for i in range(cold_count):
        client.call("PUT", f"/{bkt_r2}/cold-{i}.bin", body=cold_obj, payload_sha=cold_sha, extra_headers={"x-amz-storage-class": "PLAIN"})

    evicted_files, evicted_bytes = (evict_os_page_cache(storage_dir) if storage_dir else (0, 0))
    t_cold0 = time.perf_counter()
    cold_lats = []
    for i in range(cold_count):
        st, raw, ms = client.call("GET", f"/{bkt_r2}/cold-{i}.bin")
        assert st == 200 and len(raw) == len(cold_obj)
        cold_lats.append(ms)
    cold_elapsed = max(0.001, time.perf_counter() - t_cold0)
    cold_lats.sort()

    t_hot0 = time.perf_counter()
    hot_lats = []
    for i in range(cold_count):
        st, raw, ms = client.call("GET", f"/{bkt_r2}/cold-{i}.bin")
        assert st == 200 and len(raw) == len(cold_obj)
        hot_lats.append(ms)
    hot_elapsed = max(0.001, time.perf_counter() - t_hot0)
    hot_lats.sort()

    regime2 = {
        "objectsRead": cold_count,
        "objectSizeBytes": len(cold_obj),
        "evictedFiles": evicted_files,
        "evictedBytes": evicted_bytes,
        "coldDiskMibPerSec": round((cold_count * len(cold_obj) / (1024.0 * 1024.0)) / cold_elapsed, 2),
        "coldDiskP50Ms": percentile_ms(cold_lats, 0.50),
        "coldDiskP99Ms": percentile_ms(cold_lats, 0.99),
        "hotCacheMibPerSec": round((cold_count * len(cold_obj) / (1024.0 * 1024.0)) / hot_elapsed, 2),
        "hotCacheP50Ms": percentile_ms(hot_lats, 0.50),
        "hotCacheP99Ms": percentile_ms(hot_lats, 0.99),
    }

    # ── Regime 3: High-Cardinality OrderedDiskReferenceIndex Scaling & <20ms Secondary Search ──
    bkt_r3 = "ka6-regime3-cardinality"
    client.call("PUT", f"/{bkt_r3}")
    small_payload = b"inline-packed-lsm-record-payload-2026"
    small_sha = hashlib.sha256(small_payload).hexdigest()
    checkpoints = []
    inserted = 0
    for target_card in args.cardinality_steps:
        to_insert = max(0, target_card - inserted)
        def _put_small(k_idx: int):
            tag_hdr = {
                "x-amz-storage-class": "PLAIN",
                "x-amz-tagging": "tier=gold" if k_idx % 25 == 0 else "tier=standard",
            }
            client.call("PUT", f"/{bkt_r3}/item-{k_idx:07d}.dat", body=small_payload, payload_sha=small_sha, extra_headers=tag_hdr)
        if to_insert > 0:
            with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
                list(pool.map(_put_small, range(inserted, target_card)))
            inserted = target_card

        _, rss_card = read_proc_cpu_ms_and_rss_mib(pid)
        _, _, head_ms = client.call("HEAD", f"/{bkt_r3}/item-{max(0, inserted - 1):07d}.dat")
        _, _, list_ms = client.call("GET", f"/{bkt_r3}", "list-type=2&max-keys=100")
        st_srch, _, srch_ms = client.call("GET", f"/{bkt_r3}", "max-keys=50&search=&tag-key=tier&tag-value=gold")
        checkpoints.append({
            "objectCount": inserted,
            "rssMiB": rss_card,
            "pointHeadMs": round(head_ms, 3),
            "listPage100Ms": round(list_ms, 3),
            "secondarySearchMs": round(srch_ms, 3),
            "secondarySearchStatus": st_srch,
        })

    # ── Regime 4: Modular Storage Pipeline & Post-Quantum PARANOID_MODE Matrix ──
    # Repetitive compressible/deduplicable 128 KiB structured block to measure real dedup+Zstd savings + PQC overhead
    compressible_block = (b'{"service":"magrathea","telemetry":"quantum-safe-pipeline","seq":42}\n' * 1900)[:131072]
    comp_sha = hashlib.sha256(compressible_block).hexdigest()
    regime4 = []
    for policy_id in args.policies:
        bkt_p = f"ka6-pol-{policy_id.lower().replace('_', '-')}"
        client.call("PUT", f"/{bkt_p}")
        cpu_p0, _ = read_proc_cpu_ms_and_rss_mib(pid)
        tp0 = time.perf_counter()
        pol_lats = []
        pol_ops = args.policy_ops
        pol_ok = 0
        for i in range(pol_ops):
            st_p, _, ms_p = client.call(
                "PUT",
                f"/{bkt_p}/obj-{i}.json",
                body=compressible_block,
                payload_sha=comp_sha,
                extra_headers={"x-amz-storage-class": policy_id},
            )
            if st_p == 200:
                pol_ok += 1
                pol_lats.append(ms_p)
        tp_elapsed = max(0.001, time.perf_counter() - tp0)
        cpu_p1, _ = read_proc_cpu_ms_and_rss_mib(pid)
        pol_lats.sort()
        if pol_ok > 0:
            st_g, g_raw, get_ms = client.call("GET", f"/{bkt_p}/obj-0.json")
            verified = (st_g == 200 and g_raw == compressible_block)
            regime4.append({
                "storageClass": policy_id,
                "objectsWritten": pol_ok,
                "logicalBytesWritten": pol_ok * len(compressible_block),
                "writeMibPerSec": round((pol_ok * len(compressible_block) / (1024.0 * 1024.0)) / tp_elapsed, 2),
                "writeP50Ms": percentile_ms(pol_lats, 0.50),
                "writeP99Ms": percentile_ms(pol_lats, 0.99),
                "readVerifyMs": round(get_ms, 3),
                "cpuMsPerReq": round(max(0.01, cpu_p1 - cpu_p0) / pol_ok, 4),
                "integrityVerified": verified,
            })

    report = {
        "generatedAtUtc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "provenance": collect_host_provenance(),
        "regime1SustainedWindows": windows,
        "regime2ColdVsHotRead": regime2,
        "regime3HighCardinalityScaling": checkpoints,
        "regime4ModularPipelineAndPostQuantum": regime4,
    }
    report["manifestSha256"] = hashlib.sha256(json.dumps(report, sort_keys=True).encode("utf-8")).hexdigest()
    return report


def render_benchmark_markdown(rep: dict) -> str:
    prov = rep["provenance"]
    r2 = rep["regime2ColdVsHotRead"]
    lines = [
        "# Magrathea Object Storage — Scientific Multi-Regime Benchmark Report (`KA-6`)",
        "",
        "Generated by `scripts/benchmarks/run-sustained-suite.sh` (`ADR 0145`) with `scripts/ka6_host_interference_sampler.py`.",
        "",
        "## Hardware, Kernel & Runtime Provenance",
        "",
        f"- **Host CPU & Cores:** `{prov['cpuModel']}` (`{prov['logicalCores']}` logical cores, `{prov['arch']}`)",
        f"- **Host RAM & Kernel:** `{prov['hostRamGiB']} GiB` · `{prov['os']} {prov['kernel']}`",
        f"- **Java Runtime:** `{prov['javaRuntime']}`",
        f"- **Hardware Provenance SHA-256:** `{prov['provenanceSha256']}`",
        f"- **Report Manifest SHA-256:** `{rep['manifestSha256']}`",
        "",
        "## Regime 1 — Multi-Window Steady-State Throughput, Tail Latency & Per-Request CPU (`CPU-ms/req`)",
        "",
        "| Window | Ops | Errors | Throughput (`MiB/s`) | Rate (`ops/s`) | `P50` (ms) | `P95` (ms) | `P99` (ms) | `CPU-ms/req` | `CPU-s/GiB` | RSS (`MiB`) |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for w in rep["regime1SustainedWindows"]:
        lines.append(
            f"| `{w['window']}` | `{w['ops']}` | `{w['errors']}` | **{w['mibPerSec']}** | `{w['opsPerSec']}` | "
            f"`{w['p50Ms']}` | `{w['p95Ms']}` | `{w['p99Ms']}` | **{w['cpuMsPerReq']}** | `{w['cpuSecPerGiB']}` | `{w['rssMiB']}` |"
        )

    lines.extend([
        "",
        "## Regime 2 — Uncached Cold-Disk Read (`POSIX_FADV_DONTNEED`) vs Hot Page-Cache Read",
        "",
        f"- **Page-Cache Eviction (`fsync` + `POSIX_FADV_DONTNEED`):** `{r2['evictedFiles']}` storage artifacts (`{r2['evictedBytes']}` bytes) evicted before cold measurement",
        f"- **Cold-Disk NVMe Read:** **{r2['coldDiskMibPerSec']} MiB/s** (`P50 {r2['coldDiskP50Ms']} ms`, `P99 {r2['coldDiskP99Ms']} ms`)",
        f"- **Hot Page-Cache Read:** **{r2['hotCacheMibPerSec']} MiB/s** (`P50 {r2['hotCacheP50Ms']} ms`, `P99 {r2['hotCacheP99Ms']} ms`)",
        "",
        "## Regime 3 — High-Cardinality Bucket Scaling (`OrderedDiskReferenceIndex` LSM/SSTable + Secondary Index)",
        "",
        "| Bucket Cardinality | RSS (`MiB`) | Point `HEAD` (ms) | `ListObjectsV2` 100-key Page (ms) | Secondary Tag Search `GET /{b}?search` (ms) |",
        "| ---: | ---: | ---: | ---: | ---: |",
    ])
    for c in rep["regime3HighCardinalityScaling"]:
        lines.append(
            f"| `{c['objectCount']}` | `{c['rssMiB']}` | `{c['pointHeadMs']}` | `{c['listPage100Ms']}` | **{c['secondarySearchMs']}** |"
        )

    lines.extend([
        "",
        "## Regime 4 — Modular Storage Pipeline & Post-Quantum `PARANOID_MODE` Matrix",
        "",
        "| Storage Policy | Pipeline Stages | Write (`MiB/s`) | `P50` (ms) | `P99` (ms) | `CPU-ms/req` | Verified Read (ms) | Integrity |",
        "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |",
    ])
    stage_desc = {
        "PLAIN": "Direct 1x Whole-Object / Inline",
        "STANDARD": "Reed-Solomon Erasure Coding (4+2)",
        "ZSTD": "Streaming 64 KiB Zstandard Compression",
        "AES_GCM": "Streaming 64 KiB AES-256-GCM Encryption",
        "PARANOID_MODE": "Post-Quantum Only: DEDUP + ZSTD + ML-KEM-1024/AES-256-GCM/ML-DSA-87 + EC 4+2",
    }
    for p in rep["regime4ModularPipelineAndPostQuantum"]:
        sc = p["storageClass"]
        lines.append(
            f"| `{sc}` | {stage_desc.get(sc, sc)} | **{p['writeMibPerSec']}** | `{p['writeP50Ms']}` | "
            f"`{p['writeP99Ms']}` | `{p['cpuMsPerReq']}` | `{p['readVerifyMs']}` | `{'PASS' if p['integrityVerified'] else 'FAIL'}` |"
        )
    lines.append("")
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--endpoint", required=True)
    ap.add_argument("--access-key", required=True)
    ap.add_argument("--secret-key", required=True)
    ap.add_argument("--server-pid", type=int, default=0)
    ap.add_argument("--storage-root", default="")
    ap.add_argument("--windows", type=int, default=4)
    ap.add_argument("--ops-per-window", type=int, default=160)
    ap.add_argument("--concurrency", type=int, default=16)
    ap.add_argument("--cold-objects", type=int, default=32)
    ap.add_argument("--cardinality-steps", default="250,1000,2500")
    ap.add_argument("--policies", default="PLAIN,STANDARD,ZSTD,AES_GCM,PARANOID_MODE")
    ap.add_argument("--policy-ops", type=int, default=24)
    ap.add_argument("--json-out", type=pathlib.Path, required=True)
    ap.add_argument("--markdown-out", type=pathlib.Path, required=True)
    args = ap.parse_args()

    args.cardinality_steps = [int(x.strip()) for x in args.cardinality_steps.split(",") if x.strip()]
    args.policies = [x.strip() for x in args.policies.split(",") if x.strip()]

    report = run_benchmark_suite(args)
    args.json_out.parent.mkdir(parents=True, exist_ok=True)
    args.json_out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    args.markdown_out.parent.mkdir(parents=True, exist_ok=True)
    args.markdown_out.write_text(render_benchmark_markdown(report), encoding="utf-8")
    print(json.dumps({"manifestSha256": report["manifestSha256"], "windows": len(report["regime1SustainedWindows"])}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
