#!/usr/bin/env python3
"""BuildGrid + BuildStream multi-project dashboard.

Serves a live HTML dashboard showing:
- BuildGrid cluster status (workers, queue depth, active jobs)
- Multiple BST projects with live build state, start/stop controls
- Local + remote node system metrics

Usage:
    python3 dashboard.py [--port PORT] [--config CONFIG]

Environment:
    DASHBOARD_PORT      HTTP port (default: 8765)
    DASHBOARD_CONFIG    Path to projects config JSON (default: ./projects.json)
    BUILDGRID_ENDPOINT  gRPC endpoint (default: grpc://buildgrid.manatee-basking.ts.net:50051)
    BUILDGRID_NS        Kubernetes namespace (default: buildgrid)
    BUILDGRID_HOST      SSH host for kubectl/psql queries (default: bihar)
    BST2_IMAGE          bst2 container image override
"""

import re
import os
import sys
import time
import json
import shlex
import signal
import argparse
import datetime
import threading
import subprocess
import collections
from http.server import HTTPServer, BaseHTTPRequestHandler
from socketserver import ThreadingMixIn

# ── Config ─────────────────────────────────────────────────────────────────────

PORT             = int(os.environ.get("DASHBOARD_PORT", "8765"))
CONFIG_FILE      = os.environ.get("DASHBOARD_CONFIG", os.path.join(os.path.dirname(__file__), "projects.json"))
BUILDGRID_NS     = os.environ.get("BUILDGRID_NS", "buildgrid")
BUILDGRID_HOST   = os.environ.get("BUILDGRID_HOST", "bihar")
BUILDGRID_EP     = os.environ.get("BUILDGRID_ENDPOINT", "grpc://buildgrid.manatee-basking.ts.net:50051")

# PostgreSQL direct connection (used when running in-cluster)
# Set PGHOST to use direct psql instead of SSH→kubectl exec
PGHOST = os.environ.get("PGHOST", "")
PGUSER = os.environ.get("PGUSER", "bgd")
PGPASSWORD = os.environ.get("PGPASSWORD", "")
PGDATABASE = os.environ.get("PGDATABASE", "bgd")

_DEFAULT_BST2_IMAGE = (
    "registry.gitlab.com/freedesktop-sdk/infrastructure/"
    "freedesktop-sdk-docker-images/bst2:f89b4aef847ef040b345acceda15a850219eb8f1"
)

BST2_IMAGE = os.environ.get("BST2_IMAGE", _DEFAULT_BST2_IMAGE)

# ── Project registry ───────────────────────────────────────────────────────────

def _default_projects():
    home = os.path.expanduser("~")
    return [
        {
            "name":    "dakota",
            "label":   "Bluefin (Dakota)",
            "path":    f"{home}/dev/dakota",
            "target":  "oci/bluefin.bst",
            "log":     "/var/tmp/dakota-build.log",
            "config":  f"{home}/dev/dakota/buildgrid-remote.conf",
        },
        {
            "name":    "aurora",
            "label":   "Aurora (KDE)",
            "path":    f"{home}/tromso",
            "target":  "oci/aurora.bst",
            "log":     "/var/tmp/aurora-build.log",
            "config":  f"{home}/tromso/buildgrid-remote.conf",
        },
        {
            "name":    "xfce-linux",
            "label":   "XFCE Linux",
            "path":    f"{home}/dev/xfce-linux",
            "target":  "oci/xfce-linux.bst",
            "log":     "/var/tmp/xfce-linux-build.log",
            "config":  f"{home}/dev/xfce-linux/buildgrid-remote.conf",
        },
    ]


def _load_projects():
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE) as f:
                data = json.load(f)
            return data.get("projects", _default_projects())
        except Exception as e:
            print(f"[warn] Failed to load {CONFIG_FILE}: {e}", file=sys.stderr)
    return _default_projects()

PROJECTS = _load_projects()

# ── Utilities ──────────────────────────────────────────────────────────────────

ANSI = re.compile(r"\x1b\[[0-9;]*[a-zA-Z]")

def _strip(s: str) -> str:
    return ANSI.sub("", s)

def _cmd(*args, timeout=15, input=None) -> str:
    """Run a local command, return stdout or empty string on error."""
    try:
        r = subprocess.run(args, capture_output=True, timeout=timeout,
                           input=input, text=True)
        return r.stdout.strip()
    except Exception:
        return ""

def _ssh(host: str, cmd: str, timeout=15) -> str:
    """Run a command on a remote host via SSH."""
    try:
        r = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "BatchMode=yes", host, cmd],
            capture_output=True, timeout=timeout, text=True)
        return r.stdout.strip()
    except Exception:
        return ""

# ── BuildGrid metrics ──────────────────────────────────────────────────────────
# Queried via SSH → kubectl exec → psql on the BuildGrid PostgreSQL pod.

_bg_lock = threading.Lock()
_bg: dict = {
    "reachable":    False,
    "queued_jobs":  0,
    "active_jobs":  0,
    "total_bots":   0,
    "healthy_bots": 0,
    "endpoint":     BUILDGRID_EP,
    "last_updated": 0.0,
}

_PSQL_CMD = (
    f"kubectl exec -n {BUILDGRID_NS} buildgrid-postgresql-0 -- "
    f"psql -U bgd -d bgd -t -A"
)

def _psql(query: str) -> str:
    if PGHOST:
        # Direct psql (in-cluster: PGHOST set to postgresql service name)
        env = {**os.environ, "PGPASSWORD": PGPASSWORD}
        try:
            r = subprocess.run(
                ["psql", "-h", PGHOST, "-U", PGUSER, "-d", PGDATABASE, "-t", "-A", "-c", query],
                capture_output=True, timeout=10, text=True, env=env)
            return r.stdout.strip()
        except Exception:
            return ""
    return _ssh(BUILDGRID_HOST, f"{_PSQL_CMD} -c {shlex.quote(query)}", timeout=10)

def _bg_sampler():
    while True:
        try:
            # Job stages: 2=QUEUED, 3=EXECUTING/ASSIGNED
            job_rows = _psql("SELECT stage, COUNT(*) FROM jobs WHERE stage IN (2,3) GROUP BY stage;")
            queued, active = 0, 0
            for row in job_rows.splitlines():
                parts = row.split("|")
                if len(parts) == 2:
                    stage, count = int(parts[0].strip()), int(parts[1].strip())
                    if stage == 2:
                        queued = count
                    elif stage == 3:
                        active = count

            # Bot status: 1=RUNNING (healthy), others = error/offline
            bot_rows = _psql("SELECT bot_status, COUNT(*) FROM bots GROUP BY bot_status;")
            total_bots, healthy_bots = 0, 0
            for row in bot_rows.splitlines():
                parts = row.split("|")
                if len(parts) == 2:
                    status, count = int(parts[0].strip()), int(parts[1].strip())
                    total_bots += count
                    if status == 1:
                        healthy_bots = count

            with _bg_lock:
                _bg.update({
                    "reachable":    True,
                    "queued_jobs":  queued,
                    "active_jobs":  active,
                    "total_bots":   total_bots,
                    "healthy_bots": healthy_bots,
                    "last_updated": time.time(),
                })
        except Exception:
            with _bg_lock:
                _bg["reachable"] = False
        time.sleep(5)

threading.Thread(target=_bg_sampler, daemon=True).start()

# ── Remote node CPU ─────────────────────────────────────────────────────────────

_remote_lock = threading.Lock()
_remote: dict = {"cpu_pct": None, "reachable": False}
_remote_cpu_prev = None

def _remote_sampler():
    global _remote_cpu_prev
    while True:
        try:
            out = _ssh(BUILDGRID_HOST, "cat /proc/stat", timeout=5)
            line = next((l for l in out.splitlines() if l.startswith("cpu ")), "")
            if line:
                nums = list(map(int, line.split()[1:]))
                idle = nums[3]
                total = sum(nums)
                if _remote_cpu_prev:
                    prev_idle, prev_total = _remote_cpu_prev
                    d_total = total - prev_total
                    if d_total:
                        pct = round(100.0 * (1.0 - (idle - prev_idle) / d_total), 1)
                        with _remote_lock:
                            _remote["cpu_pct"] = max(0.0, min(100.0, pct))
                            _remote["reachable"] = True
                _remote_cpu_prev = (idle, total)
        except Exception:
            with _remote_lock:
                _remote["reachable"] = False
        time.sleep(3)

threading.Thread(target=_remote_sampler, daemon=True).start()

# ── Local system info ──────────────────────────────────────────────────────────

def _read_proc_stat():
    try:
        with open("/proc/stat") as f:
            lines = f.readlines()
        result = []
        for line in lines:
            if not line.startswith("cpu"):
                continue
            parts = line.split()
            nums = list(map(int, parts[1:8]))
            idle = nums[3]
            total = sum(nums)
            result.append((idle, total))
        return result
    except Exception:
        return []

def _read_proc_meminfo():
    try:
        info = {}
        with open("/proc/meminfo") as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 2:
                    info[parts[0].rstrip(":")] = int(parts[1])
        total = info.get("MemTotal", 0) * 1024
        avail = info.get("MemAvailable", 0) * 1024
        return total - avail, total
    except Exception:
        return 0, 0

_sysinfo_lock = threading.Lock()
_sysinfo: dict = {}
_cpu_prev = None

def _sysinfo_sampler():
    global _cpu_prev
    while True:
        try:
            stats = _read_proc_stat()
            if _cpu_prev and len(_cpu_prev) == len(stats):
                cpus = []
                for i in range(len(stats)):
                    idle, total = stats[i]
                    prev_idle, prev_total = _cpu_prev[i]
                    d = total - prev_total
                    pct = round(100.0 * (1.0 - (idle - prev_idle) / d), 1) if d else 0.0
                    cpus.append(max(0.0, min(100.0, pct)))
                mem_used, mem_total = _read_proc_meminfo()
                with _remote_lock:
                    remote_snap = dict(_remote)
                with _bg_lock:
                    bg_snap = dict(_bg)
                with _sysinfo_lock:
                    _sysinfo.update({
                        "cpu_pct":   cpus[0] if cpus else 0,
                        "cpu_cores": cpus[1:] if len(cpus) > 1 else [],
                        "mem_used":  mem_used,
                        "mem_total": mem_total,
                        "remote":    remote_snap,
                        "buildgrid": bg_snap,
                    })
            _cpu_prev = stats
        except Exception:
            pass
        time.sleep(2)

threading.Thread(target=_sysinfo_sampler, daemon=True).start()

# ── Per-project state and build control ────────────────────────────────────────

LINE_RE = re.compile(
    r"^\[(?P<ts>[^\]]*)\]\[(?P<hash>[^\]]*)\]\[(?P<ctx>[^\]]*)\]\s+(?P<status>[A-Z]+)\s+(?P<msg>.*)$"
)
ELEMENT_RE  = re.compile(r"^(build|fetch|pull|push|track)\s*:\s*(.+)$")
BUILD_LOG_RE = re.compile(r"\.log$")
PIPELINE_SUMMARY_RE = re.compile(r"^Pipeline Summary\s*$")
SUMMARY_TOTAL_RE    = re.compile(r"^\s+Total:\s+(\d+)")
SUMMARY_QUEUE_RE    = re.compile(r"^\s+(Build|Fetch|Pull)\s+Queue:\s+processed\s+(\d+),\s+skipped\s+(\d+),\s+failed\s+(\d+)")
FAILURE_ELEM_RE     = re.compile(r"^\s{4}(\S.*\.bst):?\s*$")
BST_LOG_PATH_RE     = re.compile(r"^\s+/root/\.cache/buildstream/logs/(\S+\.log)\s*$")

class ProjectState:
    def __init__(self, project: dict):
        self.project = project
        self._lock = threading.Lock()
        self.active: dict = {}
        self.active_pulls: dict = {}
        self.completed: list = collections.deque(maxlen=50)
        self.failures: list = []
        self._summary_elements: set = set()
        self.pulled = 0
        self.success_count = 0
        self.failure_count = 0
        self.cached_count = 0
        self.total_elements = 0
        self.build_start_ts = 0.0
        self.build_end_ts = 0.0
        self.catching_up = True
        self.recent_lines: collections.deque = collections.deque(maxlen=200)
        self._proc: "subprocess.Popen | None" = None

    def update(self, fn):
        with self._lock:
            fn(self)

    def snapshot(self) -> dict:
        with self._lock:
            now = time.time()
            elapsed = 0
            if self.build_start_ts:
                end = self.build_end_ts or now
                elapsed = int(end - self.build_start_ts)
            return {
                "project":       self.project["name"],
                "label":         self.project.get("label", self.project["name"]),
                "running":       self.build_running(),
                "active":        list(self.active.values()),
                "active_pulls":  list(self.active_pulls.values()),
                "completed":     list(self.completed),
                "failures":      list(self.failures),
                "pulled":        self.pulled,
                "success_count": self.success_count,
                "failure_count": self.failure_count,
                "cached_count":  self.cached_count,
                "total_elements":self.total_elements,
                "build_start_ts":self.build_start_ts,
                "build_end_ts":  self.build_end_ts,
                "elapsed":       elapsed,
                "catching_up":   self.catching_up,
                "recent_lines":  list(self.recent_lines)[-80:],
            }

    def reset(self):
        def _r(s):
            s.active.clear()
            s.active_pulls.clear()
            s.failures.clear()
            s._summary_elements.clear()
            s.pulled = 0
            s.success_count = 0
            s.failure_count = 0
            s.cached_count = 0
            s.recent_lines.clear()
            s.build_start_ts = 0.0
            s.build_end_ts = 0.0
            s.catching_up = True
        self.update(_r)

    def build_running(self) -> bool:
        proc = self._proc
        return proc is not None and proc.poll() is None

    def start_build(self) -> bool:
        if self.build_running():
            return False
        p = self.project
        cache_dir = os.path.expanduser("~/.cache/buildstream")
        os.makedirs(cache_dir, exist_ok=True)
        bst_conf = p.get("config", "")
        bst_flags = f"--max-jobs {os.cpu_count()//2 or 4} --fetchers {os.cpu_count() or 4}"
        if bst_conf and os.path.exists(bst_conf):
            bst_flags += f" --config /src/{os.path.basename(bst_conf)}"

        cmd = [
            "podman", "run", "--rm", "--privileged", "--device", "/dev/fuse",
            "--network=host",
            "-v", f"{p['path']}:/src:rw",
            "-v", f"{cache_dir}:/root/.cache/buildstream:rw",
            "-w", "/src",
            BST2_IMAGE,
            "bash", "-c", f'bst --colors {bst_flags} build {p["target"]} >> {p["log"]} 2>&1',
        ]
        try:
            self._proc = subprocess.Popen(cmd)
            return True
        except Exception as e:
            print(f"[{p['name']}] start_build failed: {e}", file=sys.stderr)
            return False

    def stop_build(self) -> bool:
        proc = self._proc
        if proc is None or proc.poll() is not None:
            return False
        try:
            proc.terminate()
            proc.wait(timeout=10)
        except Exception:
            proc.kill()
        return True


# Instantiate one state per project
_states: dict[str, ProjectState] = {
    p["name"]: ProjectState(p) for p in PROJECTS
}

# ── Log parser (per project) ───────────────────────────────────────────────────

def _parse_line(ps: ProjectState, raw: str):
    clean = _strip(raw).rstrip()
    if not clean:
        return

    # "Build started" marker
    if "Build started" in clean or "Session Start" in clean:
        ps.reset()
        def _start(s):
            s.build_start_ts = time.time()
            s.catching_up = False
        ps.update(_start)
        return

    if PIPELINE_SUMMARY_RE.match(clean):
        def _done(s):
            s.active.clear()
            s.active_pulls.clear()
            s.catching_up = False
            if not s.build_end_ts:
                s.build_end_ts = time.time()
            if s._summary_elements:
                s.failures = [f for f in s.failures if f["element"] in s._summary_elements]
                s.failure_count = len(s.failures)
            s._summary_elements.clear()
            s.recent_lines.append(clean)
        ps.update(_done)
        return

    tm = SUMMARY_TOTAL_RE.match(clean)
    if tm:
        total = int(tm.group(1))
        ps.update(lambda s, t=total: setattr(s, "total_elements", t) or None)

    qm = SUMMARY_QUEUE_RE.match(clean)
    if qm and qm.group(1) == "Build":
        failed = int(qm.group(4))
        def _backfill(s, fl=failed):
            if s.failure_count == 0 and fl > 0:
                s.failure_count = fl
        ps.update(_backfill)

    fm = FAILURE_ELEM_RE.match(clean)
    if fm:
        elem = clean.strip().rstrip(":")
        short = elem.split(":")[-1]
        def _fadd(s, e=short):
            s._summary_elements.add(e)
            if not any(f["element"] == e for f in s.failures):
                s.failures.append({"element": e, "hash": "", "duration": 0,
                                   "status": "failure", "log": ""})
                s.failure_count = max(s.failure_count, len(s.failures))
        ps.update(_fadd)

    lm = BST_LOG_PATH_RE.match(clean)
    if lm:
        bst_logs = os.path.expanduser("~/.cache/buildstream/logs")
        host_log = os.path.join(bst_logs, lm.group(1))
        def _set_flog(s, p=host_log):
            for f in reversed(s.failures):
                if not f.get("log"):
                    f["log"] = p
                    break
        ps.update(_set_flog)

    m = LINE_RE.match(clean)
    if not m:
        if not clean.startswith("        "):
            def _add(s, l=clean[:200]):
                s.recent_lines.append(l)
            ps.update(_add)
        return

    status   = m.group("status").strip()
    ctx      = m.group("ctx").strip()
    bst_hash = m.group("hash").strip()
    msg      = m.group("msg").strip()

    cm      = ELEMENT_RE.match(ctx)
    action  = cm.group(1) if cm else ctx
    element = cm.group(2).split(":")[-1] if cm else ctx
    short   = element
    for pfx in ("kde-build-meta.bst:", "freedesktop-sdk.bst:", "gnome-build-meta.bst:"):
        short = short.replace(pfx, "")

    is_top = bool(BUILD_LOG_RE.search(msg))
    ps.update(lambda s, l=f"[{status:7s}] {short}  {msg}": s.recent_lines.append(l))

    if action == "build" and is_top:
        if status == "START":
            bst_logs = os.path.expanduser("~/.cache/buildstream/logs")
            host_log = os.path.join(bst_logs, msg) if msg.endswith(".log") else ""
            def _bstart(s, log=host_log, h=bst_hash, el=short):
                s.active[h] = {"element": el, "hash": h, "start": time.time(), "log": log}
                s.catching_up = False
            ps.update(_bstart)
        elif status == "SUCCESS":
            def _bdone(s, h=bst_hash, el=short):
                entry = s.active.pop(h, None)
                dur = int(time.time() - entry["start"]) if entry else 0
                s.completed.append({"element": el, "hash": h, "duration": dur, "status": "success"})
                s.success_count += 1
                s.build_end_ts = time.time()
            ps.update(_bdone)
        elif status == "FAILURE":
            def _bfail(s, h=bst_hash, el=short):
                entry = s.active.pop(h, None)
                if entry is None:
                    return
                dur = int(time.time() - entry["start"])
                item = {"element": el, "hash": h, "duration": dur,
                        "status": "failure", "log": entry.get("log", "")}
                s.completed.append(item)
                if not any(f["hash"] == h for f in s.failures):
                    for f in s.failures:
                        if f["element"] == el and not f["hash"]:
                            f.update(item)
                            break
                    else:
                        s.failures.append(item)
                s.failure_count = len(s.failures)
                s.build_end_ts = time.time()
            ps.update(_bfail)
    elif action in ("pull", "fetch"):
        if status == "START":
            def _pstart(s, h=bst_hash, el=short, k=action):
                s.active_pulls[h] = {"element": el, "hash": h, "kind": k,
                                     "start": time.time(), "last_activity": time.time(), "detail": ""}
            ps.update(_pstart)
        elif status in ("STATUS", "INFO"):
            def _pact(s, h=bst_hash, d=msg[:60]):
                if h in s.active_pulls:
                    s.active_pulls[h]["last_activity"] = time.time()
                    s.active_pulls[h]["detail"] = d
            ps.update(_pact)
        elif status == "SKIPPED" and "Pull" in msg:
            def _pskip(s, h=bst_hash):
                s.active_pulls.pop(h, None)
                s.cached_count += 1
            ps.update(_pskip)
        elif status == "SUCCESS":
            def _pdone(s, h=bst_hash, k=action):
                s.active_pulls.pop(h, None)
                if k == "pull":
                    s.pulled += 1
            ps.update(_pdone)
        elif status == "FAILURE":
            ps.update(lambda s, h=bst_hash: s.active_pulls.pop(h, None))


def _tail_project(ps: ProjectState):
    """Tail a project's log file and parse it into state."""
    log_file = ps.project["log"]
    pos = 0
    buf = ""
    while True:
        try:
            size = os.path.getsize(log_file)
        except FileNotFoundError:
            time.sleep(2)
            continue
        if size < pos:
            ps.reset()
            pos = 0
            buf = ""
        try:
            with open(log_file, "rb") as f:
                f.seek(pos)
                chunk = f.read(65536).decode("utf-8", errors="replace")
            if chunk:
                buf += chunk
                pos += len(chunk.encode("utf-8", errors="replace"))
                lines = buf.split("\n")
                buf = lines[-1]
                for line in lines[:-1]:
                    _parse_line(ps, line)
        except Exception:
            pass
        time.sleep(0.5)


# Start a tailer thread per project
for _ps in _states.values():
    t = threading.Thread(target=_tail_project, args=(_ps,), daemon=True)
    t.start()

# ── HTML ───────────────────────────────────────────────────────────────────────

HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>BuildGrid Dashboard</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>
:root{
  --bg:#0f1117;--surface:#1a1d27;--border:#2a2d3a;--text:#e0e4f0;
  --muted:#6b7280;--green:#22c55e;--red:#ef4444;--yellow:#f59e0b;
  --blue:#3b82f6;--purple:#a855f7;--orange:#f97316;
}
*{box-sizing:border-box;margin:0;padding:0}
body{background:var(--bg);color:var(--text);font:14px/1.5 'JetBrains Mono','Fira Mono',monospace;min-height:100vh}
header{background:var(--surface);border-bottom:1px solid var(--border);padding:12px 20px;display:flex;align-items:center;gap:16px}
header h1{font-size:15px;font-weight:600;letter-spacing:.04em}
header .sub{color:var(--muted);font-size:12px}
.main{display:grid;grid-template-columns:1fr 340px;gap:16px;padding:16px;max-width:1600px;margin:0 auto}
@media(max-width:900px){.main{grid-template-columns:1fr}}

/* cards */
.card{background:var(--surface);border:1px solid var(--border);border-radius:8px;padding:14px;margin-bottom:12px}
.card h2{font-size:12px;font-weight:600;text-transform:uppercase;letter-spacing:.08em;color:var(--muted);margin-bottom:10px}

/* system bar */
.sysbar{display:flex;flex-wrap:wrap;gap:12px;align-items:center}
.si-item{display:flex;align-items:center;gap:6px;min-width:160px}
.si-lbl{font-size:11px;color:var(--muted);white-space:nowrap;width:80px}
.si-bar-bg{background:#222;border-radius:2px;height:8px;flex:1;min-width:60px;overflow:hidden}
.si-bar{height:100%;border-radius:2px;transition:width .4s}
.si-txt{font-size:11px;color:var(--text);min-width:36px;text-align:right}

/* BuildGrid panel */
.bg-grid{display:grid;grid-template-columns:repeat(2,1fr);gap:8px;margin-bottom:10px}
.bg-stat{background:#111420;border-radius:6px;padding:10px 12px;text-align:center}
.bg-stat .val{font-size:26px;font-weight:700;line-height:1}
.bg-stat .lbl{font-size:10px;color:var(--muted);margin-top:4px;text-transform:uppercase;letter-spacing:.06em}
.bg-ep{font-size:10px;color:var(--muted);margin-top:6px;word-break:break-all}
.status-dot{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:6px}
.dot-green{background:var(--green)}
.dot-red{background:var(--red)}
.dot-yellow{background:var(--yellow)}

/* projects */
.proj-card{background:var(--surface);border:1px solid var(--border);border-radius:8px;padding:14px;margin-bottom:10px;transition:border-color .2s}
.proj-card.active-build{border-color:var(--blue)}
.proj-header{display:flex;align-items:center;gap:10px;margin-bottom:10px}
.proj-header h3{font-size:13px;font-weight:600;flex:1}
.proj-status{font-size:11px;color:var(--muted)}
.btn{display:inline-flex;align-items:center;gap:6px;padding:5px 14px;border-radius:5px;border:none;cursor:pointer;font:inherit;font-size:12px;font-weight:600;transition:background .15s}
.btn-start{background:var(--green);color:#000}
.btn-start:hover{background:#16a34a}
.btn-stop{background:var(--red);color:#fff}
.btn-stop:hover{background:#dc2626}
.btn-disabled{background:#2a2d3a;color:var(--muted);cursor:not-allowed}

/* progress bars */
.prog-row{display:flex;align-items:center;gap:8px;margin-top:8px}
.prog-label{font-size:10px;color:var(--muted);width:52px}
.prog-bg{flex:1;background:#222;border-radius:2px;height:6px;overflow:hidden}
.prog-fill{height:100%;border-radius:2px;transition:width .4s}
.prog-txt{font-size:10px;color:var(--muted);min-width:36px;text-align:right}

/* build jobs */
.jobs-table{width:100%;border-collapse:collapse;font-size:11px;margin-top:8px}
.jobs-table td,.jobs-table th{padding:3px 6px;text-align:left}
.jobs-table th{color:var(--muted);font-weight:normal;border-bottom:1px solid var(--border)}
.jobs-table tr:hover td{background:#1e2130}
.status-badge{display:inline-block;padding:1px 6px;border-radius:3px;font-size:10px;font-weight:600}
.badge-run{background:rgba(59,130,246,.2);color:var(--blue)}
.badge-ok{background:rgba(34,197,94,.15);color:var(--green)}
.badge-fail{background:rgba(239,68,68,.15);color:var(--red)}
.badge-pull{background:rgba(168,85,247,.15);color:var(--purple)}

/* log */
.log-box{background:#090b12;border:1px solid var(--border);border-radius:4px;padding:8px 10px;font-size:11px;height:120px;overflow-y:auto;margin-top:8px;white-space:pre-wrap;word-break:break-all}
.log-box::-webkit-scrollbar{width:4px}
.log-box::-webkit-scrollbar-thumb{background:#333}

/* failures */
.fail-list{margin-top:8px}
.fail-item{display:flex;align-items:center;gap:6px;padding:4px 0;border-bottom:1px solid var(--border);font-size:11px}
.fail-item:last-child{border-bottom:none}
.fail-elem{color:var(--red);flex:1}
.fail-dur{color:var(--muted);font-size:10px}

/* tooltip */
[title]{cursor:help}
</style>
</head>
<body>
<header>
  <div>
    <h1>⚡ BuildGrid Dashboard</h1>
    <div class="sub" id="hdr-ep"></div>
  </div>
  <div style="margin-left:auto;font-size:11px;color:var(--muted)" id="hdr-time"></div>
</header>

<div class="main">
  <!-- Left: projects -->
  <div id="projects-col">
    <div id="projects-list"></div>
  </div>

  <!-- Right: cluster + system -->
  <div id="right-col">
    <!-- BuildGrid cluster -->
    <div class="card" id="bg-card">
      <h2>BuildGrid Cluster</h2>
      <div id="bg-status" style="font-size:12px;margin-bottom:10px">
        <span class="status-dot dot-yellow" id="bg-dot"></span>
        <span id="bg-status-text">Connecting…</span>
      </div>
      <div class="bg-grid">
        <div class="bg-stat">
          <div class="val" id="bg-healthy" style="color:var(--green)">–</div>
          <div class="lbl">Healthy Bots</div>
        </div>
        <div class="bg-stat">
          <div class="val" id="bg-total-bots" style="color:var(--blue)">–</div>
          <div class="lbl">Total Bots</div>
        </div>
        <div class="bg-stat">
          <div class="val" id="bg-active" style="color:var(--yellow)">–</div>
          <div class="lbl">Active Jobs</div>
        </div>
        <div class="bg-stat">
          <div class="val" id="bg-queued" style="color:var(--purple)">–</div>
          <div class="lbl">Queued Jobs</div>
        </div>
      </div>
      <div class="bg-ep" id="bg-ep"></div>
    </div>

    <!-- System metrics -->
    <div class="card">
      <h2>System</h2>
      <div class="sysbar" id="sysbar">
        <div class="si-item">
          <span class="si-lbl">Local CPU</span>
          <div class="si-bar-bg"><div id="si-local-bar" class="si-bar" style="background:var(--blue);width:0%"></div></div>
          <span class="si-txt" id="si-local-txt">–</span>
        </div>
        <div class="si-item">
          <span class="si-lbl">Local Mem</span>
          <div class="si-bar-bg"><div id="si-mem-bar" class="si-bar" style="background:var(--purple);width:0%"></div></div>
          <span class="si-txt" id="si-mem-txt">–</span>
        </div>
        <div class="si-item" id="si-remote-wrap" style="display:none">
          <span class="si-lbl" id="si-remote-lbl">Bihar CPU</span>
          <div class="si-bar-bg"><div id="si-remote-bar" class="si-bar" style="background:var(--orange);width:0%"></div></div>
          <span class="si-txt" id="si-remote-txt">–</span>
        </div>
      </div>
    </div>
  </div>
</div>

<script>
const FMT_DUR = s => s < 60 ? `${s}s` : s < 3600 ? `${Math.floor(s/60)}m${s%60}s` : `${Math.floor(s/3600)}h${Math.floor((s%3600)/60)}m`;
const FMT_BYTES = b => b > 1e9 ? `${(b/1e9).toFixed(1)}G` : b > 1e6 ? `${(b/1e6).toFixed(0)}M` : `${Math.round(b/1024)}K`;

let _lastSysinfo = {};
let _projectStates = {};

// ── System info ──────────────────────────────────────────────────────────────
async function fetchSysinfo() {
  try {
    const r = await fetch('/api/sysinfo');
    const d = await r.json();
    _lastSysinfo = d;
    renderSysinfo(d);
  } catch(e) {}
}

function renderSysinfo(d) {
  document.getElementById('hdr-time').textContent = new Date().toLocaleTimeString();

  // Local CPU
  const cpu = d.cpu_pct ?? 0;
  document.getElementById('si-local-bar').style.width = cpu + '%';
  document.getElementById('si-local-txt').textContent = cpu.toFixed(0) + '%';

  // Memory
  if (d.mem_total) {
    const pct = Math.round(100 * d.mem_used / d.mem_total);
    document.getElementById('si-mem-bar').style.width = pct + '%';
    document.getElementById('si-mem-txt').textContent = FMT_BYTES(d.mem_used);
  }

  // Remote node
  const rem = d.remote || {};
  if (rem.reachable && rem.cpu_pct != null) {
    document.getElementById('si-remote-wrap').style.display = '';
    document.getElementById('si-remote-bar').style.width = rem.cpu_pct + '%';
    document.getElementById('si-remote-txt').textContent = rem.cpu_pct.toFixed(0) + '%';
  }

  // BuildGrid
  const bg = d.buildgrid || {};
  document.getElementById('bg-ep').textContent = bg.endpoint || '';
  if (bg.reachable) {
    document.getElementById('bg-dot').className = 'status-dot dot-green';
    document.getElementById('bg-status-text').textContent = 'Connected';
    document.getElementById('bg-healthy').textContent = bg.healthy_bots ?? '–';
    document.getElementById('bg-total-bots').textContent = bg.total_bots ?? '–';
    document.getElementById('bg-active').textContent = bg.active_jobs ?? '–';
    document.getElementById('bg-queued').textContent = bg.queued_jobs ?? '–';
    document.getElementById('hdr-ep').textContent = bg.endpoint || '';
  } else {
    document.getElementById('bg-dot').className = 'status-dot dot-red';
    document.getElementById('bg-status-text').textContent = 'Unreachable';
  }
}

// ── Projects ─────────────────────────────────────────────────────────────────
async function fetchProjects() {
  try {
    const r = await fetch('/api/projects');
    const names = await r.json();
    for (const name of names) {
      fetchProjectState(name);
    }
  } catch(e) {}
}

async function fetchProjectState(name) {
  try {
    const r = await fetch(`/api/projects/${name}/state`);
    const d = await r.json();
    _projectStates[name] = d;
    renderProject(d);
  } catch(e) {}
}

function renderProject(d) {
  const id = 'proj-' + d.project;
  let el = document.getElementById(id);
  if (!el) {
    el = document.createElement('div');
    el.id = id;
    el.className = 'proj-card';
    document.getElementById('projects-list').appendChild(el);
  }
  el.className = 'proj-card' + (d.running ? ' active-build' : '');

  const pct = d.total_elements > 0 ? Math.round(100 * (d.success_count + d.cached_count + d.failure_count) / d.total_elements) : 0;
  const elapsed = d.elapsed > 0 ? FMT_DUR(d.elapsed) : '';
  const btnClass = d.running ? 'btn btn-stop' : 'btn btn-start';
  const btnLabel = d.running ? '⏹ Stop' : '▶ Build';
  const btnAction = d.running ? 'stop' : 'start';

  const activeRows = (d.active || []).slice(0, 8).map(j => `
    <tr>
      <td><span class="status-badge badge-run">BUILD</span></td>
      <td style="color:var(--blue)">${j.element}</td>
      <td style="color:var(--muted)">${FMT_DUR(Math.floor(Date.now()/1000 - j.start))}</td>
    </tr>`).join('');

  const pullRows = (d.active_pulls || []).slice(0, 4).map(j => `
    <tr>
      <td><span class="status-badge badge-pull">PULL</span></td>
      <td style="color:var(--purple)">${j.element}</td>
      <td style="color:var(--muted)">${j.detail || ''}</td>
    </tr>`).join('');

  const failHtml = d.failures && d.failures.length > 0 ? `
    <div class="fail-list">${d.failures.slice(-5).map(f => `
      <div class="fail-item">
        <span class="fail-elem">✗ ${f.element}</span>
        <span class="fail-dur">${FMT_DUR(f.duration)}</span>
      </div>`).join('')}
    </div>` : '';

  const recentLog = (d.recent_lines || []).slice(-30).join('\n');
  const statusStr = d.running
    ? `<span style="color:var(--blue)">● Building</span> ${elapsed}`
    : d.failure_count > 0
      ? `<span style="color:var(--red)">✗ ${d.failure_count} failed</span>`
      : d.success_count > 0 || d.cached_count > 0
        ? `<span style="color:var(--green)">✓ Done</span> ${elapsed}`
        : `<span style="color:var(--muted)">idle</span>`;

  el.innerHTML = `
    <div class="proj-header">
      <h3>${d.label}</h3>
      <span class="proj-status">${statusStr}</span>
      <button class="${btnClass}" onclick="doAction('${d.project}','${btnAction}')">${btnLabel}</button>
    </div>
    ${d.total_elements > 0 ? `
    <div class="prog-row">
      <span class="prog-label">Progress</span>
      <div class="prog-bg"><div class="prog-fill" style="width:${pct}%;background:${d.failure_count>0?'var(--red)':'var(--blue)'}"></div></div>
      <span class="prog-txt">${pct}%</span>
    </div>
    <div class="prog-row" style="font-size:10px;color:var(--muted);margin-top:4px">
      <span style="color:var(--green)">✓${d.success_count}</span>&nbsp;
      <span style="color:var(--muted)">⊙${d.cached_count}</span>&nbsp;
      <span style="color:var(--blue)">⬇${d.pulled}</span>&nbsp;
      ${d.failure_count>0?`<span style="color:var(--red)">✗${d.failure_count}</span>`:''}
    </div>` : ''}
    ${activeRows || pullRows ? `
    <table class="jobs-table"><tbody>${activeRows}${pullRows}</tbody></table>` : ''}
    ${failHtml}
    <div class="log-box" id="log-${d.project}">${recentLog}</div>
  `;

  // Auto-scroll log
  const logEl = document.getElementById('log-' + d.project);
  if (logEl) logEl.scrollTop = logEl.scrollHeight;
}

async function doAction(name, action) {
  try {
    await fetch(`/api/projects/${name}/${action}`, {method: 'POST'});
    setTimeout(() => fetchProjectState(name), 500);
  } catch(e) {}
}

// ── Init + polling ────────────────────────────────────────────────────────────
async function init() {
  await fetchProjects();
  await fetchSysinfo();
}

setInterval(fetchSysinfo, 3000);
setInterval(() => {
  for (const name of Object.keys(_projectStates)) {
    fetchProjectState(name);
  }
}, 2000);
setInterval(fetchProjects, 30000);

init();
</script>
</body>
</html>"""

# ── HTTP server ────────────────────────────────────────────────────────────────

class ThreadedHTTPServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass  # suppress access logs

    def _norm_path(self):
        p = self.path.split("?", 1)
        path = p[0].rstrip("/") or "/"
        if path.startswith("/bst"):
            path = path[4:] or "/"
        return path

    def _json(self, data, status=200):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        path = self._norm_path()
        # /api/projects/<name>/start|stop
        m = re.match(r"^/api/projects/([^/]+)/(start|stop)$", path)
        if m:
            name, action = m.group(1), m.group(2)
            ps = _states.get(name)
            if ps is None:
                return self._json({"ok": False, "error": "unknown project"}, 404)
            if action == "start":
                ok = ps.start_build()
            else:
                ok = ps.stop_build()
            return self._json({"ok": ok})

        # Legacy single-project compat
        if path == "/api/start":
            for ps in _states.values():
                if ps.build_running():
                    return self._json({"ok": False, "error": "already running"})
            # Start first project
            ps = next(iter(_states.values()))
            return self._json({"ok": ps.start_build()})
        if path == "/api/stop":
            for ps in _states.values():
                if ps.build_running():
                    return self._json({"ok": ps.stop_build()})
            return self._json({"ok": False})

        self.send_response(404)
        self.end_headers()

    def do_GET(self):
        path = self._norm_path()

        if path == "/api/sysinfo":
            with _sysinfo_lock:
                data = dict(_sysinfo)
            return self._json(data)

        if path == "/api/projects":
            return self._json([p["name"] for p in PROJECTS])

        m = re.match(r"^/api/projects/([^/]+)/state$", path)
        if m:
            ps = _states.get(m.group(1))
            if ps is None:
                return self._json({"error": "unknown"}, 404)
            return self._json(ps.snapshot())

        m = re.match(r"^/api/projects/([^/]+)/log$", path)
        if m:
            ps = _states.get(m.group(1))
            if ps is None:
                self.send_response(404)
                self.end_headers()
                return
            log_file = ps.project["log"]
            try:
                with open(log_file, "rb") as f:
                    f.seek(max(0, os.path.getsize(log_file) - 65536))
                    raw = f.read().decode("utf-8", errors="replace")
                lines = ANSI.sub("", raw).splitlines()[-500:]
                body = "\n".join(lines).encode()
            except Exception:
                body = b"Log not available"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
            return

        # Legacy state endpoint (first project)
        if path == "/api/state":
            ps = next(iter(_states.values()))
            return self._json(ps.snapshot())

        # Serve HTML for everything else
        body = HTML.encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)


# ── Main ───────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, add_help=False)
    p.add_argument("--port",   type=int, default=PORT)
    p.add_argument("--config", default=CONFIG_FILE)
    p.add_argument("--help", "-h", action="store_true")
    args, _ = p.parse_known_args()
    if args.help:
        print(__doc__)
        sys.exit(0)
    PORT = args.port
    CONFIG_FILE = args.config

    server = ThreadedHTTPServer(("0.0.0.0", PORT), Handler)
    print(f"BuildGrid Dashboard  http://localhost:{PORT}/")
    print(f"  BuildGrid:  {BUILDGRID_EP}")
    print(f"  Projects:   {', '.join(p['name'] for p in PROJECTS)}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
