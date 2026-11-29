"""Reduce one macrobenchmark run to the evidence that a result record publishes.

The engine writes a summary JSON and one Parquet row per operation. The trace
stays on the host that measured it, so every fact that only the trace holds is
computed here: the OK seconds of each operation type, the worker-time split,
the history-ref fallbacks, the spine transaction counts, and which failed
operations the workload expects.

A failed operation is expected in five cases:
  spine                   a background TPC-C transaction failed
  invariant               a correctness check ran a statement that failed
  retry                   a retryable error, a wait, then the same operation succeeded
  schema_conflict_rebase  S4 rebases that hit a schema conflict the workflow resolved
  schema_fault_deploy     S5 deploys that hit the column the injected fault dropped
Every other failed operation is unexpected.
"""

from __future__ import annotations

import math
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from macrobench.scenarios.base import is_retryable_error
from microbench.verbs.grid import VERBS

BRANCH_OPS = frozenset({"BRANCH", "CONNECT", "DELETE", "COMMIT", "DIFF", "SCHEMA_DIFF",
                        "MERGE", "REBASE", "RESET", "REVERT", "LOG"})
ACCOUNTED_OPS = BRANCH_OPS | {"EXEC"}
SPINE_LABELS = frozenset({"spine", "spine_update"})
MISSING_COLUMN = ("unknown column", "does not exist", "no such column", "not found", "invalid identifier")
TRACE_COLUMNS = ("thread_id", "op_name", "status", "ref", "label", "latency", "error_message",
                 "commit_ref_fallback", "sql_query")
# What a record may publish of the engine summary. Paths and logs stay on the host.
EVIDENCE_KEYS = (
    "run_id", "backend", "scenario", "status", "elapsed_sec", "max_runtime_sec", "timed_out",
    "stop_reason", "op_stall_sec", "stalls", "seed", "schema", "workload", "setup", "capabilities",
    "implementation", "native_only", "invariants", "metrics", "work", "worker_errors", "failed_verbs",
    "workflow_supported", "unsupported_ops", "op_status_counts", "commit_ref_fallbacks", "spine_load",
    "backend_observations", "storage_before_bytes", "storage_after_bytes", "storage_delta_bytes",
    "storage", "worker_time")
SAMPLE = 400  # the most entries a published list or object keeps
MAX_DEPTH = 6
URI_PASSWORD = re.compile(r"(://[^:/@\s]+):[^@/\s]*@")


def scrub(text: str) -> str:
    """Mask the password of every connection URI."""
    return URI_PASSWORD.sub(r"\1:***@", text)


def scrubbed(value: object, depth: int = 0) -> object:
    """Return a JSON value with URI passwords masked, non-finite numbers nulled,
    and its depth and size bounded."""
    match value:
        case bool() | int() | None:
            return value
        case float():
            return value if math.isfinite(value) else None
        case str():
            return scrub(value)[:1000]
        case _ if depth >= MAX_DEPTH:
            return None
        case dict():
            return {str(key)[:120]: scrubbed(item, depth + 1) for key, item in islice(value.items(), SAMPLE)}
        case list():
            return [scrubbed(item, depth + 1) for item in value[:SAMPLE]]
    return None


def worker_time_bucket(op: str, label: str) -> str | None:
    """Return the worker-time bucket of one trace row, or None when the row is excluded."""
    if op in ("EXEC", "API_RETRY_WAIT") or label == "invariant":
        return None
    if label in SPINE_LABELS:
        return "spine_sec"
    return "branch_sec" if op in BRANCH_OPS else "data_sec"


def failure_name(op: str, label: str) -> str:
    return label if op == "EXEC" and label else op


@dataclass
class Retry:
    """A failed operation that the workload can repeat after a wait."""

    op: str
    ref: str
    label: str
    waited: bool = False

    def repeated_by(self, op: str, ref: str, label: str) -> bool:
        return (self.op == op and (not self.label or not label or self.label == label)
                and (not self.ref or not ref or self.ref == ref))


@dataclass
class Trace:
    """The facts of one trace, accumulated row by row in recorded order."""

    scenario: str
    schema_recovery: bool  # S4 reported schema conflicts that its rebases resolved
    rows: int = 0
    counts: dict[str, dict[str, int]] = field(default_factory=dict)
    ok_seconds: defaultdict[str, float] = field(default_factory=lambda: defaultdict(float))
    seconds: defaultdict[str, float] = field(default_factory=lambda: defaultdict(float))
    fallbacks: int = 0
    spine_attempted: int = 0
    spine_failed: int = 0
    expected: Counter = field(default_factory=Counter)
    unexpected: Counter = field(default_factory=Counter)
    resolved_by_rebase: int = 0
    resolved_by_merge: int = 0
    recovered_rebases: int = 0
    retries: dict[int, list[Retry]] = field(default_factory=dict)
    schema_rebases: dict[str, int] = field(default_factory=dict)  # failed rebases per branch
    schema_fault_open: bool = False

    def add(self, thread: int, op: str, status: str, ref: str, label: str, latency: float,
            error: str, fallback: bool, sql: str) -> None:
        latency = max(latency, 0.0)
        self.rows += 1
        count = self.counts.setdefault(op, {"ok": 0, "unsupported": 0, "failed": 0})
        count[status.lower()] += 1
        if status == "OK":
            self.ok_seconds[op] += latency
        self.fallbacks += fallback
        if op == "EXEC" and label in SPINE_LABELS:
            self.spine_attempted += 1
            self.spine_failed += status == "FAILED"
        if bucket := worker_time_bucket(op, label):
            self.seconds[bucket] += latency
        if self.scenario == "ops_agent":
            self.track_schema_fault(op, status, label, sql)
        if op == "API_RETRY_WAIT":
            self.waited(thread, label)
        elif status == "UNSUPPORTED":
            self.give_up(thread)
        elif op in ACCOUNTED_OPS and status == "OK":
            self.succeeded(thread, op, ref, label)
        elif op in ACCOUNTED_OPS:
            self.failed(thread, op, ref, label, error)

    def track_schema_fault(self, op: str, status: str, label: str, sql: str) -> None:
        """S5: the bad deploy drops deploy_log.approved_by, and the incident's reset restores it."""
        if op == "EXEC" and label == "bad_deploy_ddl" and status == "OK" and "drop column approved_by" in sql.lower():
            self.schema_fault_open = True
        elif op == "RESET" and label == "pitr_reset":
            self.schema_fault_open = False

    def waited(self, thread: int, label: str) -> None:
        queue = self.retries.get(thread)
        if not queue or queue[-1].waited:
            return
        last = queue[-1]
        if label in ("", "retry", last.label, last.op.lower()):
            last.waited = True
        else:
            self.give_up(thread)

    def give_up(self, thread: int) -> None:
        """The thread moved on, so its pending retries stay failed."""
        for retry in self.retries.pop(thread, ()):
            self.unexpected[failure_name(retry.op, retry.label)] += 1

    def succeeded(self, thread: int, op: str, ref: str, label: str) -> None:
        branch = ref or f"tid:{thread}"
        failed_rebases = self.schema_rebases.get(branch)
        if op == "REBASE" and label == "dev_rebase_retry" and failed_rebases == 1:
            del self.schema_rebases[branch]
            self.resolved_by_rebase += 1
            self.recovered_rebases += 1
        elif op == "MERGE" and label == "spine_merge_retry" and failed_rebases == 2:
            del self.schema_rebases[branch]
            self.resolved_by_merge += 1
            self.recovered_rebases += 2
        elif op in ("REBASE", "MERGE", "DELETE") and failed_rebases:
            self.unexpected["REBASE"] += self.schema_rebases.pop(branch)
        queue = self.retries.get(thread)
        if not queue:
            return
        if all(retry.waited and retry.repeated_by(op, ref, label) for retry in queue):
            self.expected["retry"] += len(queue)
            del self.retries[thread]
        else:
            self.give_up(thread)

    def failed(self, thread: int, op: str, ref: str, label: str, error: str) -> None:
        if label in SPINE_LABELS:  # counted by spine_failed
            self.give_up(thread)
            return
        if label == "invariant":
            self.give_up(thread)
            self.expected["invariant"] += 1
            return
        if is_retryable_error(error):
            queue = self.retries.get(thread)
            if queue and not (queue[-1].waited and queue[-1].repeated_by(op, ref, label)):
                self.give_up(thread)
            self.retries.setdefault(thread, []).append(Retry(op, ref, label))
            return
        reason = error.lower()
        if op == "REBASE" and "schema conflict" in reason and self.schema_recovery:
            self.give_up(thread)
            branch = ref or f"tid:{thread}"
            if label == "dev_rebase":
                self.unexpected["REBASE"] += self.schema_rebases.pop(branch, 0)
                self.schema_rebases[branch] = 1
                return
            if label == "dev_rebase_retry" and self.schema_rebases.get(branch) == 1:
                self.schema_rebases[branch] = 2
                return
        if (op == "EXEC" and label == "deploy" and self.schema_fault_open and "approved_by" in reason
                and any(token in reason for token in MISSING_COLUMN)):
            self.give_up(thread)
            self.expected["schema_fault_deploy"] += 1
            return
        self.give_up(thread)
        self.unexpected[failure_name(op, label)] += 1

    def close(self, resolved_by_rebase: int, resolved_by_merge: int) -> None:
        """Settle what the trace left open against the conflicts the scenario reported resolved."""
        for thread in list(self.retries):
            self.give_up(thread)
        self.unexpected["REBASE"] += sum(self.schema_rebases.values())
        self.schema_rebases.clear()
        if (self.resolved_by_rebase, self.resolved_by_merge) == (resolved_by_rebase, resolved_by_merge):
            self.expected["schema_conflict_rebase"] += self.recovered_rebases
        else:
            self.unexpected["REBASE"] += self.recovered_rebases


def setup_failed(setup: dict) -> bool:
    """Whether the setup evidence shows a failed setup. Missing evidence is a failure too."""
    return bool(setup.get("schema_failed", True)) or setup.get("seed_commit") != "OK"


def read_trace(parquet: Path, summary: dict) -> Trace | None:
    """Return the facts of the run's trace, or None when the trace is missing,
    unreadable, or disagrees with the engine's own operation counts. A failed
    setup that recorded no operation writes no trace, and its facts are all zero."""
    metrics = summary["metrics"]
    by_rebase = metrics.get("schema_conflict_resolved_by_rebase", 0)
    by_merge = metrics.get("schema_conflict_resolved_by_merge", 0)
    resolved = by_rebase + by_merge
    trace = Trace(
        scenario=summary["scenario"],
        schema_recovery=(summary["scenario"] == "dev_agent" and resolved > 0
                         and metrics.get("schema_conflict_rebases", resolved) == resolved
                         and metrics.get("rebase_failed", 0) <= resolved),
    )
    if not parquet.is_file():
        nothing_ran = not summary["op_status_counts"] and setup_failed(summary["setup"])
        return trace if nothing_ran else None
    try:
        for batch in pq.ParquetFile(parquet).iter_batches(batch_size=8192, columns=list(TRACE_COLUMNS)):
            columns = batch.to_pydict()
            for row in zip(*(columns[name] for name in TRACE_COLUMNS), strict=True):
                trace.add(*row)
    except (OSError, pa.ArrowException):
        return None
    trace.close(by_rebase, by_merge)
    return trace if trace.counts == summary["op_status_counts"] else None


def thinned(samples: list) -> list:
    """Return at most SAMPLE storage samples, evenly spaced over the whole run."""
    if len(samples) <= SAMPLE:
        return samples
    step = (len(samples) - 1) / (SAMPLE - 1)
    return [samples[round(index * step)] for index in range(SAMPLE)]


def evidence(summary: dict, parquet: Path) -> dict:
    """Return the publishable evidence of one run: the engine summary plus the
    facts of its trace. Without a trustworthy trace the trace facts are absent,
    so the run cannot be verified."""
    out = dict(summary)
    samples = summary["storage"]["samples"]
    out["storage"] = {**summary["storage"], "samples": thinned(samples)}
    if len(samples) > SAMPLE:
        out["storage"]["samples_total_count"] = len(samples)
    trace = read_trace(parquet, summary)
    if trace is not None:
        out["op_status_counts"] = {op: {**count, "ok_seconds": round(trace.ok_seconds[op], 6)}
                                   for op, count in summary["op_status_counts"].items()}
        out["commit_ref_fallbacks"] = trace.fallbacks
        if trace.rows:
            branch_sec, data_sec = trace.seconds["branch_sec"], trace.seconds["data_sec"]
            out["worker_time"] = {"branch_sec": round(branch_sec, 6), "data_sec": round(data_sec, 6),
                                  "total_sec": round(branch_sec + data_sec, 6),
                                  "spine_sec": round(trace.seconds["spine_sec"], 6)}
        load = summary.get("spine_load", {"transactions": {}, "failures": 0})
        spine_attempted = max(sum(load["transactions"].values()), trace.spine_attempted)
        spine_failed = max(load["failures"], trace.spine_failed)
        if spine_attempted or spine_failed:
            out["metrics"] = {"spine_attempted": spine_attempted, "spine_failed": spine_failed, **summary["metrics"]}
        if spine_failed:
            trace.expected["spine"] = spine_failed
        out["failed_verbs"] = {"expected": dict(+trace.expected), "unexpected": dict(+trace.unexpected)}
    published = {key: scrubbed(out[key]) for key in EVIDENCE_KEYS if key in out}
    implementation = published["implementation"]
    for part in ("verbs", "notes"):
        implementation[part] = {verb: how for verb, how in implementation[part].items() if verb in VERBS}
    return published
