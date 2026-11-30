"""Measure one self-hosted database system on this host and write its result records.

    uv run --frozen python scripts/ci/measure.py --system dolt --phase alpha \\
        --lane all --output ~/board --machine aws-alpha-t3a.xlarge-us-east-1

The phase selects the workload. alpha runs the mini agent workflows with
simulated operations, and the scale-axis points of the verb grid at W=1. prod
runs the full agent workflows with and without simulated operations, and the
whole verb grid: every axis at W=1 and the scale axes at W=2, 4 and 8.
--scales, --verbs, --axes and --macro-mode each replace one phase default.

--smoke, with --phase alpha --lane micro, is the smallest real Microbench: at
W=1, one timed call of each of the eight verbs and no warm-up. Every row count
is one row (SMOKE_BASE in microbench/verbs/grid.py), not the 100 rows of the
base. The record states that in `base`, `reps` and `warmup`. --smoke takes no
other selector and runs no agent workflow.

Records land under --output and nowhere else:
    <system>/verbs/<YYYYMMDD>/bb_<id>.json         one verb-grid run at one W
    <system>/macro/<YYYYMMDD>/campaign_<id>.json   one campaign: six workflows in one mode
    <system>/macro/<YYYYMMDD>/bb_<id>.json         one workflow attempt of a campaign
A record holds what was measured and how the run ended. It carries no verdict.
The importer classifies it. Raw engine output (logs and traces) stays in
$DBFORK_STATE_DIR, by default ~/.cache/branchbench/runs.

Each step starts the server with the system's packaged lifecycle scripts, runs
the engine in a bounded child process on a database named after the run,
deletes that database and proves that it is gone, and stops the server. Every
database call runs in such a bounded helper (scripts/ci/measure_child.py). This
process only waits on helpers, so a server that hangs cannot hang it.

Exit status: 0 when every step wrote its records, deleted its database and
stopped its server, whatever the outcome of the workloads. 1 when a step could
not; later steps do not run. 2 for invalid arguments. 130 when interrupted.
"""

from __future__ import annotations

import argparse
import datetime as dt
import importlib
import importlib.metadata
import json
import math
import os
import platform
import re
import secrets
import signal
import socket
import statistics
import subprocess
import sys
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from importlib.resources import files
from pathlib import Path

import pyarrow.parquet as pq
from google.protobuf import text_format
from google.protobuf.json_format import MessageToDict

import measure_trace
from dblib.connector import Connector, connector_names, load_connector
from dblib.systems import load_system, system_catalog, system_dir, system_identity
from macrobench import task_pb2 as tp
from macrobench.scenarios import listed_keys
from measure_child import (
    DATAOPS_DATASET,
    DATAOPS_OPERATIONS,
    DATAOPS_RANGE_OPERATIONS,
    DATAOPS_TABLE,
    STILL_EXISTS,
    STORAGE_SCOPE_FILE,
    VERSION_PREFIX,
)
from microbench.verbs.grid import AXES, BASE, SCALES, SMOKE_BASE, VERBS, points_for_run

ROOT = Path(__file__).resolve().parents[2]
CHILD = Path(__file__).with_name("measure_child.py")
# What a run imports or reads. A change here changes what the records measure.
SOURCE_PATHS = ("dblib", "macrobench", "microbench", "util", "db_setup", "scripts/ci",
                "build_protos.py", "pyproject.toml", "uv.lock")
ENGINE = "branchbench"
MACRO_SCHEMA_VERSION = 4
MACRO_SUITE = "macro-1"
VERBS_SUITE = "verbs-1"
DATAOPS_SUITE = "dataops-1"
DATAOPS_CLIENTS = (1, 8)
DATAOPS_RANGE_SIZE = 100
DATAOPS_CALLS = 200
DATAOPS_WARMUP = 20
DATAOPS_DEADLINE_MIN = 60
STORAGE_SCOPES = ("database", "server", "project")
EXECUTION_PROFILE = "economic_single_vm"  # the client and the server share this one host
MACRO_MODES = {"simulation": (False,), "native-only": (True,), "both": (False, True)}  # native_only per campaign
MACHINE_RE = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}")
# A child or lifecycle script receives these variables, the locale (LC_*), libpq
# (PG*) and engine (DBFORK_*) settings, and the prefixes its connector declares.
CHILD_ENV_NAMES = ("HOME", "LANG", "LOGNAME", "PATH", "SHELL", "TMPDIR", "TZ", "USER", "MACRO_SPILL_ROWS")
CHILD_ENV_PREFIXES = ("DBFORK_", "LC_", "PG")
SCRIPT_TIMEOUT_SEC = 900
STOP_TIMEOUT_SEC = 60
READY_TIMEOUT_SEC = 180
CONNECTOR_TIMEOUT_SEC = 1200  # one version query, or one delete with its check
RESULT_GRACE_SEC = 120  # past its runtime cap, a macro child may still write its result
TERM_GRACE_SEC = 10
MICRO_DEADLINE_MIN = 180
MICRO_REPS = 10
MICRO_WARMUP = 3
SMOKE_REPS = 1
SMOKE_WARMUP = 0
UNKNOWN_CLEANUP = {"status": "unknown", "detail": "the delete or its check did not finish"}


class MeasureError(Exception):
    """A step cannot produce complete evidence, or it left the host unclean."""


@dataclass(frozen=True)
class Phase:
    """The workload that a phase runs unless an argument replaces part of it."""

    preset: str
    macro_mode: str
    scales: tuple[int, ...]
    axes: tuple[str, ...]  # empty selects every axis
    scenario_deadline_min: int


PHASES = {
    "alpha": Phase(preset="mini", macro_mode="simulation", scales=(1,), axes=("scale",), scenario_deadline_min=30),
    "prod": Phase(preset="full", macro_mode="both", scales=SCALES, axes=(), scenario_deadline_min=120),
}


@dataclass(frozen=True)
class System:
    """The system under test, and the environment its scripts and children receive."""

    key: str
    meta: dict
    connector: Connector
    env: dict[str, str]

    @property
    def state_dir(self) -> Path:
        return self.connector.state_dir


def load(key: str) -> System:
    state_dir = os.environ.get("DBFORK_STATE_DIR")
    connector = load_connector(key, state_dir=Path(state_dir) if state_dir else None)
    meta = load_system(key)
    names = {*CHILD_ENV_NAMES, *meta["credentials"]}
    prefixes = (*CHILD_ENV_PREFIXES, *connector.environment)
    env = {name: value for name, value in os.environ.items() if name in names or name.startswith(prefixes)}
    env |= {"PYTHON": sys.executable, "DBFORK_STATE_DIR": str(connector.state_dir)}
    env.setdefault("PGCONNECT_TIMEOUT", "10")
    env.pop("DBFORK_NATIVE_ONLY", None)  # each campaign sets its own mode
    return System(key, meta, connector, env)


def git(*args: str) -> str:
    return subprocess.run(["git", "-C", str(ROOT), *args], capture_output=True, text=True, check=True,
                          timeout=30).stdout.strip()


@dataclass(frozen=True)
class Source:
    """The committed revision of this repository that the run measures with."""

    commit: str
    url: str

    def changed(self) -> bool:
        return tree_state() != (self.commit, "")


def tree_state() -> tuple[str, str]:
    return git("rev-parse", "HEAD"), git("status", "--porcelain", "--", *SOURCE_PATHS)


def committed_source() -> Source:
    commit, status = tree_state()
    if status:
        raise MeasureError("the measured sources have uncommitted changes; commit them first, "
                           "so every record names the code that produced it")
    url = re.sub(r"://[^/@]*@", "://", git("remote", "get-url", "origin"))
    return Source(commit, url)


def environment() -> dict:
    """Return the concrete machine, with honest unknowns."""
    cpu = None
    if sys.platform == "darwin":
        with suppress(OSError, subprocess.SubprocessError):
            cpu = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True,
                                 timeout=5, check=True).stdout.strip() or None
    else:
        with suppress(OSError):
            cpu = next((line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                        if line.startswith("model name")), None)
    try:
        memory = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (OSError, ValueError):
        memory = None
    return {"cpu": cpu, "cpus": os.cpu_count(), "memory_bytes": memory}


def provenance(source: Source) -> dict:
    engine = importlib.metadata.distribution(ENGINE)
    return {
        "source": {"commit": source.commit, "dirty": False, "changed_during_run": source.changed()},
        "engine": {"name": engine.metadata["Name"], "version": engine.version, "url": source.url,
                   "commit": source.commit},
        "python": platform.python_version(),
        "platform": f"{platform.system()} {platform.release()} {platform.machine()}",
        "environment": environment(),
        "execution_profile": EXECUTION_PROFILE,
    }


@dataclass(frozen=True)
class Run:
    """What every step of one invocation shares."""

    system: System
    phase: str
    machine: str
    output: Path
    source: Source

    def record_path(self, lane: str, started: dt.datetime, name: str) -> Path:
        return self.output / self.system.key / lane / started.strftime("%Y%m%d") / f"{name}.json"


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(".json.tmp")
    try:
        partial.write_text(json.dumps(payload, indent=1) + "\n")
        os.replace(partial, path)
    finally:
        partial.unlink(missing_ok=True)


def lifecycle(system: System, step: str, env: dict[str, str], timeout_sec: float = SCRIPT_TIMEOUT_SEC) -> bool:
    """Run one packaged install, start, check or stop script. A missing script succeeds.

    The script runs in its own session, and so does the server that start
    leaves behind. A signal sent to the process group of this process then
    cannot end the server before this process has deleted the run's database."""
    script = system_dir(system.key) / step
    if not script.exists():
        return True
    output = subprocess.DEVNULL if step == "check" else None
    try:
        return subprocess.run(["bash", str(script)], env=env, stdout=output, stderr=output, check=False,
                              timeout=timeout_sec, start_new_session=True).returncode == 0
    except subprocess.TimeoutExpired:
        return False


def port_answers(scope: dict) -> bool:
    try:
        with socket.create_connection((scope["host"], int(scope["port"])), timeout=1):
            return True
    except OSError:
        return False


@dataclass
class Server:
    """The server of one step. This process measures only a server that it started."""

    system: System
    env: dict[str, str]
    started_here: bool = False
    stop_verdict: str = "pending"

    def start(self) -> str:
        """Install, start and await the server. Return the database version."""
        system = self.system
        if port_answers(system.connector.scope()):
            scope = system.connector.scope()
            raise MeasureError(f"a server already answers on {scope['host']}:{scope['port']}; stop it first")
        if not lifecycle(system, "install", self.env):
            raise MeasureError(f"{system.key}: install failed")
        importlib.invalidate_caches()  # install may add a Python package that the connector imports
        self.started_here = True  # from here on, stop runs even when start fails halfway
        if not lifecycle(system, "start", self.env):
            raise MeasureError(f"{system.key}: start failed")
        deadline = time.monotonic() + READY_TIMEOUT_SEC
        while not lifecycle(system, "check", self.env):
            if time.monotonic() > deadline:
                raise MeasureError(f"{system.key}: the server failed its check for {READY_TIMEOUT_SEC} s")
            time.sleep(0.5)
        exit_code, timed_out, output = run_bounded(["version", "--system", system.key], self.env,
                                                   CONNECTOR_TIMEOUT_SEC)
        versions = [line.removeprefix(VERSION_PREFIX) for line in output.splitlines()
                    if line.startswith(VERSION_PREFIX)]
        if timed_out or exit_code != 0 or not versions:
            why = f"no answer in {CONNECTOR_TIMEOUT_SEC} s" if timed_out else last_line(output)
            raise MeasureError(f"{system.key}: the server did not report its version: {why}")
        return versions[-1]

    def stop(self) -> None:
        if not self.started_here:
            self.stop_verdict = "not_started"
            return
        stopped = (lifecycle(self.system, "stop", self.env, STOP_TIMEOUT_SEC)
                   and not port_answers(self.system.connector.scope()))
        self.stop_verdict = "stopped" if stopped else "failed"

    def state(self) -> dict:
        return {"started_here": self.started_here, "stop": self.stop_verdict}


def end_group(process: subprocess.Popen) -> None:
    """End the child and every process it started: TERM, then KILL."""
    with suppress(ProcessLookupError, PermissionError):
        os.killpg(process.pid, signal.SIGTERM)
    with suppress(subprocess.TimeoutExpired):
        process.wait(timeout=TERM_GRACE_SEC)
    with suppress(ProcessLookupError, PermissionError):
        os.killpg(process.pid, signal.SIGKILL)


def run_bounded(args: list[str], env: dict[str, str], timeout_sec: float) -> tuple[int, bool, str]:
    """Run measure_child.py in its own process group. Return its exit code,
    whether this process ended it at the limit, and its output."""
    process = subprocess.Popen([sys.executable, str(CHILD), *args], cwd=ROOT, env=env, stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT, text=True, errors="replace", start_new_session=True)
    timed_out = False
    try:
        try:
            output, _ = process.communicate(timeout=timeout_sec)
        except subprocess.TimeoutExpired:
            timed_out = True
            end_group(process)
            output, _ = process.communicate()
    finally:
        end_group(process)
    return process.returncode, timed_out, output


def run_child(args: list[str], outdir: Path, env: dict[str, str], timeout_sec: float) -> tuple[int, bool]:
    """Run one benchmark child. Return its exit code and whether this process
    ended it at the deadline. Its scrubbed output goes to <outdir>/child.log."""
    exit_code, timed_out, output = run_bounded([*args, "--outdir", str(outdir)], env, timeout_sec)
    (outdir / "child.log").write_text(measure_trace.scrub(output))
    return exit_code, timed_out


def log_tail(outdir: Path) -> str:
    return "\n".join((outdir / "child.log").read_text().splitlines()[-25:])[-3000:]


def last_line(output: str) -> str:
    return (measure_trace.scrub(output).strip().splitlines() or ["no output"])[-1][:300]


def verified_cleanup(system: System, database: str) -> dict:
    """Delete the run's database and prove that it is gone. The benchmark child
    deletes it too; this covers a child that died first."""
    exit_code, timed_out, output = run_bounded(["cleanup", "--system", system.key, "--database", database],
                                               system.env, CONNECTOR_TIMEOUT_SEC)
    if timed_out:
        return {"status": "unknown", "detail": f"the delete did not finish in {CONNECTOR_TIMEOUT_SEC} s"}
    if exit_code == 0:
        return {"status": "verified", "detail": f"{database} deleted and absent"}
    if exit_code == STILL_EXISTS:
        return {"status": "failed", "detail": f"{database} still exists after delete"}
    return {"status": "unknown", "detail": f"the delete or its check failed: {last_line(output)}"}


def read_json(path: Path) -> object:
    """Return the JSON value that a child wrote, or None when it wrote nothing readable."""
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def masked(value: object) -> object:
    """Mask the URI passwords in every string of a JSON value."""
    match value:
        case str():
            return measure_trace.scrub(value)
        case dict():
            return {key: masked(item) for key, item in value.items()}
        case list():
            return [masked(item) for item in value]
    return value


def run_verbs(run: Run, scale: int, verbs: list[str], axes: list[str], smoke: bool = False) -> None:
    """Measure the verb grid at one data size and write its record. A smoke run
    samples each point once, on the one-row state of SMOKE_BASE."""
    system = run.system
    run_id = f"bb_{secrets.token_hex(4)}"
    outdir = system.state_dir / "verbs" / run_id
    outdir.mkdir(parents=True)
    started = utc_now()
    reps, warmup, base = (SMOKE_REPS, SMOKE_WARMUP, SMOKE_BASE) if smoke else (MICRO_REPS, MICRO_WARMUP, BASE)
    child = ["micro", "--system", system.key, "--database", run_id, "--scale", str(scale),
             "--reps", str(reps), "--warmup", str(warmup)]
    if smoke:
        child.append("--smoke")
    if verbs:
        child += ["--verbs", ",".join(verbs)]
    if axes:
        child += ["--axes", ",".join(axes)]
    server = Server(system, system.env)
    try:
        version = server.start()
        try:
            exit_code, timed_out = run_child(child, outdir, system.env, MICRO_DEADLINE_MIN * 60)
        finally:
            cleanup = verified_cleanup(system, run_id)
    finally:
        server.stop()
    stats = read_json(outdir / f"micro_verbs_{system.key}_w{scale}_stats.json")
    record = {
        "suite": VERBS_SUITE,
        "phase": run.phase,
        "run_id": run_id,
        "system": system.meta["system"],
        "scale": scale,
        "base": dict(base),
        "verbs": verbs or list(VERBS),
        "axes": axes or None,
        "reps": reps,
        "warmup": warmup,
        "expected_points": [point.id for point in points_for_run(scale, verbs, axes)],
        "machine": run.machine,
        "date": started.date().isoformat(),
        "started": started.isoformat(timespec="seconds"),
        "version": version,
        "native_only": False,
        "exit_code": exit_code,
        "timed_out": timed_out,
        "cleanup": cleanup,
        "server": server.state(),
        "storage_scope": read_json(outdir / STORAGE_SCOPE_FILE),
        "stats": masked(stats),
        **provenance(run.source),
    }
    path = run.record_path("verbs", started, run_id)
    write_json(path, record)
    print(f"verbs {run_id}: exit {exit_code}, timed out {timed_out}, cleanup {cleanup['status']}, "
          f"server {server.stop_verdict}; {path}", flush=True)
    if cleanup["status"] != "verified":
        raise MeasureError(f"database cleanup {cleanup['status']}: {cleanup['detail']}")
    if server.stop_verdict != "stopped":
        raise MeasureError("the server did not stop")
    if record["source"]["changed_during_run"]:
        raise MeasureError("the measured sources changed during the run")


@dataclass(frozen=True)
class DataOpsCall:
    """One timed call of one client: an EXEC row of the engine's result file."""

    ok: bool
    latency: float
    start: float
    end: float
    storage_before: int = 0
    storage_after: int = 0


def _dataops_latency(latencies: list[float]) -> dict | None:
    if not latencies:
        return None
    ordered = sorted(latencies)
    deciles = statistics.quantiles(ordered, n=10, method="inclusive") if ordered[0] < ordered[-1] else [ordered[0]] * 9
    return {"n": len(ordered), "mean": statistics.fmean(ordered), "min": ordered[0], "p10": deciles[0],
            "p50": statistics.median(ordered), "p90": deciles[8], "max": ordered[-1]}


def _dataops_storage(calls: list[DataOpsCall], clients: int, scope: object) -> dict | None:
    deltas = [call.storage_after - call.storage_before for call in calls
              if call.ok and call.storage_before > 0 and call.storage_after > 0]
    if clients != 1 or scope not in STORAGE_SCOPES or not deltas:
        return None
    return {"scope": scope, "n": len(deltas), "p50": statistics.median(deltas), "min": min(deltas), "max": max(deltas)}


def read_dataops_point(outdir: Path, database: str, operation: str, clients: int, calls_per_client: int,
                       range_size: int) -> dict | None:
    """Summarize one data-operation point from the engine's summary and result rows."""
    run_id = f"{database}_{operation}_c{clients}"
    summary_file = outdir / f"{run_id}_{DATAOPS_OPERATIONS[operation]}_threads{clients}_summary.json"
    rows_file = outdir / f"{run_id}.parquet"
    columns = ["op_name", "status", "latency", "start_time", "end_time", "disk_size_before", "disk_size_after"]
    try:
        engine = json.loads(summary_file.read_text())
    except (OSError, ValueError):
        return None
    if not isinstance(engine, dict):
        return None
    if rows_file.is_file():
        try:
            rows = pq.ParquetFile(rows_file).read(columns=columns).to_pylist()
        except (OSError, ValueError):
            return None
    elif engine.get("total_ops") == 0:
        rows = []
    else:
        return None
    scope = read_json(outdir / STORAGE_SCOPE_FILE)
    calls = [DataOpsCall(row["status"] == "OK", float(row["latency"]), float(row["start_time"]), float(row["end_time"]),
                         int(row["disk_size_before"] or 0), int(row["disk_size_after"] or 0))
             for row in rows if row["op_name"] == "EXEC"]
    succeeded = [call for call in calls if call.ok]
    failed_rows = len(calls) - len(succeeded)
    raised = engine.get("failed_ops")
    failed = raised if type(raised) is int and raised >= failed_rows else failed_rows
    clocked = [call for call in calls if call.start > 0 and call.end > 0]
    span = max((call.end for call in clocked), default=0.0) - min((call.start for call in clocked), default=0.0)
    raw_interval = engine.get("elapsed_time")
    interval_sec = float(raw_interval) if type(raw_interval) in (int, float) and math.isfinite(raw_interval) and raw_interval > 0 else math.nan
    usable = math.isfinite(interval_sec) and interval_sec > 0
    samples = [call.latency for call in succeeded]
    return {
        "id": f"{operation}:clients={clients}",
        "operation": operation,
        "clients": clients,
        "range_size": range_size if operation in DATAOPS_RANGE_OPERATIONS else None,
        "intended": clients * calls_per_client,
        "successful": len(succeeded),
        "failed": failed,
        "interval_sec": interval_sec if usable else None,
        "throughput_ops_per_sec": (len(succeeded) / interval_sec if usable else None) if succeeded else None,
        "latency": _dataops_latency(samples),
        "samples_sec": samples,
        "summed_latency_sec": math.fsum(samples),
        "storage": _dataops_storage(calls, clients, scope),
        "raw": {"ok_calls": len(succeeded), "failed_calls": failed_rows, "span_sec": span},
        "engine": {key: engine.get(key) for key in ("total_ops", "failed_ops", "elapsed_time", "throughput", "wall_time")},
    }


def run_dataops(run: Run) -> None:
    """Measure the point and range data-operation lane and write its record."""
    system = run.system
    run_id = f"bb_{secrets.token_hex(4)}"
    outdir = system.state_dir / "dataops" / run_id
    outdir.mkdir(parents=True)
    started = utc_now()
    operations = list(DATAOPS_OPERATIONS)
    clients = list(DATAOPS_CLIENTS)
    child = [
        "dataops", "--system", system.key, "--database", run_id,
        "--operations", ",".join(operations),
        "--clients", ",".join(map(str, clients)),
        "--range-size", str(DATAOPS_RANGE_SIZE),
        "--calls", str(DATAOPS_CALLS),
        "--warmup", str(DATAOPS_WARMUP),
    ]
    server = Server(system, system.env)
    try:
        version = server.start()
        try:
            exit_code, timed_out = run_child(child, outdir, system.env, DATAOPS_DEADLINE_MIN * 60)
        finally:
            cleanup = verified_cleanup(system, run_id)
    finally:
        server.stop()
    points = [point for operation in operations for count in clients
              if (point := read_dataops_point(outdir, run_id, operation, count, DATAOPS_CALLS, DATAOPS_RANGE_SIZE)) is not None]
    record = {
        "suite": DATAOPS_SUITE,
        "phase": run.phase,
        "run_id": run_id,
        "system": system.meta["system"],
        "machine": run.machine,
        "date": started.date().isoformat(),
        "started": started.isoformat(timespec="seconds"),
        "version": version,
        "native_only": False,
        "workload": {
            "dataset": DATAOPS_DATASET,
            "table": DATAOPS_TABLE,
            "operations": operations,
            "clients": clients,
            "range_size": DATAOPS_RANGE_SIZE,
            "calls_per_client": DATAOPS_CALLS,
            "warmup_calls_per_client": DATAOPS_WARMUP,
        },
        "exit_code": exit_code,
        "timed_out": timed_out,
        "cleanup": cleanup,
        "server": server.state(),
        "points": masked(points),
        **provenance(run.source),
    }
    path = run.record_path("dataops", started, run_id)
    write_json(path, record)
    print(f"dataops {run_id}: exit {exit_code}, timed out {timed_out}, cleanup {cleanup['status']}, "
          f"server {server.stop_verdict}; {path}", flush=True)
    if cleanup["status"] != "verified":
        raise MeasureError(f"database cleanup {cleanup['status']}: {cleanup['detail']}")
    if server.stop_verdict != "stopped":
        raise MeasureError("the server did not stop")
    if record["source"]["changed_during_run"]:
        raise MeasureError("the measured sources changed during the run")


def effective_config(scenario: str, preset: str, run_id: str) -> tuple[tp.MacroBenchConfig, dict]:
    """Return the engine's preset bound to this attempt, and the workload it
    describes: the same config without the run id. The child receives its
    database from this process, so the preset's backend and database_setup
    fields reach neither."""
    config = tp.MacroBenchConfig()
    preset_file = files("macrobench").joinpath("configs", f"{scenario}{'_mini' if preset == 'mini' else ''}.textproto")
    text_format.Parse(preset_file.read_text(), config)
    config.ClearField("backend")
    config.ClearField("database_setup")
    config.run_id = run_id
    if not config.invariants.disabled:
        config.invariants.fail_fast = True
    workload = tp.MacroBenchConfig()
    workload.CopyFrom(config)
    workload.run_id = ""
    return config, MessageToDict(workload, preserving_proto_field_name=True)


def run_attempt(run: Run, env: dict[str, str], scenario: str, campaign: dict, version: str) -> dict:
    """Run one workflow of a campaign and write its attempt record. The record is
    written on every path once the attempt has a database name."""
    system = run.system
    run_id = f"bb_{secrets.token_hex(4)}"
    outdir = system.state_dir / "macro" / run_id
    outdir.mkdir(parents=True)
    config, workload = effective_config(scenario, campaign["preset"], run_id)
    config_file = outdir / "config.textproto"
    config_file.write_text(text_format.MessageToString(config))
    started = utc_now()
    deadline_sec = PHASES[run.phase].scenario_deadline_min * 60
    child = ["macro", "--system", system.key, "--database", run_id, "--config", str(config_file),
             "--no-progress", "--max-runtime-sec", str(deadline_sec)]
    record = {
        "schema_version": MACRO_SCHEMA_VERSION,
        "suite": MACRO_SUITE,
        "phase": run.phase,
        "attempt_id": run_id,
        "campaign": campaign,
        **system_identity(system.meta),
        "scenario": scenario,
        "date": started.date().isoformat(),
        "machine": run.machine,
        "version": version,
        "cleanup": UNKNOWN_CLEANUP,
        "child": {"exit_code": None, "ended": "interrupted", "error": None, "deadline_sec": deadline_sec,
                  "log_tail": ""},
        "evidence": None,
        "config": {"preset": campaign["preset"], "effective": workload},
    }
    path = run.record_path("macro", started, run_id)
    print(f"{scenario}: attempt {run_id}, deadline {deadline_sec // 60} min", flush=True)
    try:
        try:
            exit_code, timed_out = run_child(child, outdir, env, deadline_sec + RESULT_GRACE_SEC)
        except OSError as error:
            record["child"] |= {"ended": "launch_failed", "error": f"{type(error).__name__}: {error}"}
        else:
            record["child"] |= {"exit_code": None if timed_out else exit_code,
                                "ended": "killed" if timed_out else "exited", "log_tail": log_tail(outdir)}
            summary = read_json(outdir / f"{run_id}_e2e_stats.json")
            if summary is not None:
                record["evidence"] = measure_trace.evidence(summary, outdir / f"{run_id}.parquet")
        finally:
            record["cleanup"] = verified_cleanup(system, run_id)
    finally:
        write_json(path, record | provenance(run.source))
    status = record["evidence"]["status"] if record["evidence"] else "no result"
    print(f"{scenario}: child {record['child']['ended']}, engine status {status!r}, "
          f"cleanup {record['cleanup']['status']}; {path}", flush=True)
    return record


def run_campaign(run: Run, native_only: bool) -> None:
    """Run the six agent workflows in one mode on one server. The campaign record
    exists before the server starts and is rewritten as attempts finish, so a
    campaign that stops early stays visible."""
    system = run.system
    started = utc_now()
    campaign = {"id": secrets.token_hex(4), "preset": PHASES[run.phase].preset, "scenarios": listed_keys(),
                "machine": run.machine, "started": started.isoformat(timespec="seconds"),
                **({"native_only": True} if native_only else {})}
    env = system.env | ({"DBFORK_NATIVE_ONLY": "1"} if native_only else {})
    server = Server(system, env)
    record = {"schema_version": MACRO_SCHEMA_VERSION, "suite": MACRO_SUITE, "record": "campaign",
              "phase": run.phase, **campaign, "system": system.meta["system"], "finished": None, "aborted": None,
              "server": server.state(), "attempts": {}, "version": None, **provenance(run.source)}
    path = run.record_path("macro", started, f"campaign_{campaign['id']}")
    write_json(path, record)
    print(f"campaign {campaign['id']}: {campaign['preset']} preset, native_only {native_only}; {path}", flush=True)
    try:
        record["version"] = server.start()
        for scenario in listed_keys():
            attempt = run_attempt(run, env, scenario, campaign, record["version"])
            record["attempts"][scenario] = attempt["attempt_id"]
            write_json(path, record)
            if attempt["cleanup"]["status"] != "verified":
                raise MeasureError(f"stopped after {scenario}: database cleanup {attempt['cleanup']['status']}")
    except KeyboardInterrupt:
        record["aborted"] = "interrupted"
        raise
    except MeasureError as error:
        record["aborted"] = str(error)
        raise
    except BaseException as error:
        summary = (measure_trace.scrub(str(error)).splitlines() or [""])[0][:300]
        record["aborted"] = f"{type(error).__name__}: {summary}"
        raise
    finally:
        server.stop()
        record["server"] = server.state()
        record["source"]["changed_during_run"] = run.source.changed()
        if server.stop_verdict != "stopped":
            record["aborted"] = record["aborted"] or "the server did not stop"
        record["finished"] = utc_now().isoformat(timespec="seconds")
        write_json(path, record)
    if record["aborted"]:
        raise MeasureError(record["aborted"])
    if record["source"]["changed_during_run"]:
        raise MeasureError("the measured sources changed during the run")


@contextmanager
def sigterm_interrupts() -> Iterator[None]:
    """Turn SIGTERM into KeyboardInterrupt, so a cancelled run still deletes its
    database and stops its server."""

    def interrupt(*_: object) -> None:
        raise KeyboardInterrupt

    previous = signal.signal(signal.SIGTERM, interrupt)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def measure(args: argparse.Namespace) -> None:
    """Run every step of the request: verb grid, data operations, then agent workflows."""
    run = Run(load(args.system), args.phase, args.machine, args.output.expanduser().resolve(), committed_source())
    with sigterm_interrupts():
        for scale in args.scales if args.lane in ("all", "micro") else ():
            print(f"=== [micro:{'smoke:' if args.smoke else ''}W={scale}] {args.system} (machine={args.machine}) ===",
                  flush=True)
            run_verbs(run, scale, args.verbs, args.axes, args.smoke)
        if args.lane in ("all", "dataops") and not args.smoke:
            print(f"=== [dataops] {args.system} (machine={args.machine}) ===", flush=True)
            run_dataops(run)
        for native_only in MACRO_MODES[args.macro_mode] if args.lane in ("all", "macro") else ():
            mode = "native-only" if native_only else "simulation"
            print(f"=== [macro:{PHASES[args.phase].preset}:{mode}] {args.system} (machine={args.machine}) ===",
                  flush=True)
            run_campaign(run, native_only)
    print(f"measure: every step of {args.system} wrote its records under {run.output}", flush=True)


def selection(known: Iterable, what: str) -> Callable[[str], list]:
    """Return an argument parser for a comma-separated choice of ``known``
    values. The result keeps the order of ``known``, so one choice has one spelling."""
    known = list(known)

    def parse(text: str) -> list:
        chosen = text.split(",")
        if len(set(chosen)) != len(chosen) or not set(chosen) <= {str(value) for value in known}:
            raise argparse.ArgumentTypeError(
                f"{text!r} must be distinct {what} from {', '.join(map(str, known))}")
        return [value for value in known if str(value) in chosen]

    return parse


def machine_label(text: str) -> str:
    if not MACHINE_RE.fullmatch(text):
        raise argparse.ArgumentTypeError(f"{text!r} must match {MACHINE_RE.pattern}")
    return text


def self_hosted_systems() -> list[str]:
    runnable = set(connector_names())
    return [key for key, meta in system_catalog().items() if key in runnable and meta["hosted"] == "no"]


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--system", required=True, choices=self_hosted_systems(), help="system key under dblib/systems")
    parser.add_argument("--phase", required=True, choices=sorted(PHASES))
    parser.add_argument("--lane", required=True, choices=("all", "macro", "micro", "dataops"))
    parser.add_argument("--output", required=True, type=Path, help="directory that receives <system>/{macro,verbs,dataops}/")
    parser.add_argument("--machine", required=True, type=machine_label, help="machine label that every record carries")
    parser.add_argument("--scales", type=selection(SCALES, "warehouse counts"),
                        help="comma-separated warehouse counts of the verb grid")
    parser.add_argument("--axes", type=selection([*dict.fromkeys(axis.name for axis in AXES), *(axis.key for axis in AXES)],
                                                 "axis names or verb:axis keys"),
                        help="comma-separated axes of the verb grid")
    parser.add_argument("--verbs", type=selection(VERBS, "verbs"), help="comma-separated verbs of the verb grid")
    parser.add_argument("--macro-mode", choices=sorted(MACRO_MODES),
                        help="agent workflows with simulated operations, without them, or both")
    parser.add_argument("--smoke", action="store_true",
                        help="with --phase alpha --lane micro: one timed call of each verb at W=1, on one-row state")
    args = parser.parse_args(argv)
    if args.smoke:
        selectors = (args.scales, args.axes, args.verbs, args.macro_mode)
        if args.phase != "alpha" or args.lane != "micro" or any(value is not None for value in selectors):
            parser.error("--smoke fixes the workload: use it with --phase alpha --lane micro, and without --scales, "
                         "--axes, --verbs and --macro-mode")
        # One condition per verb: its scale point at the smoke data size.
        args.scales, args.axes = [SMOKE_BASE["scale"]], ["scale"]
    phase = PHASES[args.phase]
    args.axes = list(phase.axes) if args.axes is None else args.axes
    args.verbs = args.verbs or []
    args.macro_mode = args.macro_mode or phase.macro_mode
    # A data size other than the base holds points of the scale axes only. The
    # phase's sizes follow the selection; a size that the caller names must have points.
    candidates = args.scales or list(phase.scales)
    without_points = [scale for scale in candidates if not points_for_run(scale, args.verbs, args.axes)]
    if args.lane in ("all", "micro") and without_points and (args.scales or without_points == candidates):
        parser.error(f"W={','.join(map(str, without_points))} selects no grid point with these verbs and axes")
    args.scales = [scale for scale in candidates if scale not in without_points] if args.lane in ("all", "micro") else []
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        measure(args)
    except MeasureError as error:
        print(f"measure: {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("measure: interrupted", file=sys.stderr)
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
