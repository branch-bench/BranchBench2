"""scripts/ci/measure_trace.py: the evidence a record publishes of one macro run."""

import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from dblib import result_collector as rc
from macrobench import runner as macro_runner
from tests.fake_backend import FakeSuite
from tests.test_runners import shared_target
from tests.test_scenarios import CONFIGS

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "ci"))
import measure_trace  # noqa: E402

RETRYABLE = "429 too many requests"
DROP_COLUMN = "ALTER TABLE deploy_log DROP COLUMN approved_by"
MISSING_COLUMN = "Unknown column 'approved_by' in 'field list'"


def op(name, status="OK", label="", ref="", error="", sql="", thread=0, latency=0.5, fallback=False):
    """One trace row. The columns the reducer does not read stay null."""
    row = dict.fromkeys(rc.RESULT_SCHEMA.names)
    row.update(thread_id=thread, op_name=name, status=status, ref=ref, label=label, latency=latency,
               error_message=error, commit_ref_fallback=fallback, sql_query=sql)
    return row


def run(tmp_path, rows, *, scenario="rl_env", metrics=None, counts=None, **summary):
    """The evidence of a run whose trace holds ``rows``. The engine's own
    operation counts agree with the trace unless ``counts`` replaces them."""
    parquet = tmp_path / "bb_test.parquet"
    if rows:
        pq.write_table(pa.Table.from_pylist(rows, schema=rc.RESULT_SCHEMA), parquet)
    engine_counts = {}
    for row in rows:
        entry = engine_counts.setdefault(row["op_name"], {"ok": 0, "unsupported": 0, "failed": 0})
        entry[row["status"].lower()] += 1
    return measure_trace.evidence({
        "run_id": "bb_test", "scenario": scenario, "status": "completed",
        "setup": {"schema_failed": [], "seed_commit": "OK"},
        "metrics": metrics or {},
        "op_status_counts": engine_counts if counts is None else counts,
        "implementation": {"verbs": {"branch": "native", "gc": "native"}, "notes": {"merge": "composed", "log": "x"}},
        "storage": {"unit": "bytes", "samples": []},
        **summary,
    }, parquet)


@pytest.mark.parametrize("rows, expected, unexpected", [
    # A retryable error, a wait, then the same operation: the workload recovered.
    ([op("MERGE", "FAILED", "merge", "b1", RETRYABLE), op("API_RETRY_WAIT", label="retry"), op("MERGE", label="merge", ref="b1")],
     {"retry": 1}, {}),
    # Two failed tries before the success are both explained.
    ([op("MERGE", "FAILED", error=RETRYABLE), op("API_RETRY_WAIT"), op("MERGE", "FAILED", error=RETRYABLE),
      op("API_RETRY_WAIT"), op("MERGE")], {"retry": 2}, {}),
    # No wait between the failure and the success: not a retry.
    ([op("MERGE", "FAILED", error=RETRYABLE), op("MERGE")], {}, {"MERGE": 1}),
    # The thread moved on to another operation.
    ([op("MERGE", "FAILED", error=RETRYABLE), op("API_RETRY_WAIT"), op("BRANCH")], {}, {"MERGE": 1}),
    # The retry never came.
    ([op("MERGE", "FAILED", error=RETRYABLE), op("API_RETRY_WAIT")], {}, {"MERGE": 1}),
    # Another thread's success does not explain this thread's failure.
    ([op("MERGE", "FAILED", error=RETRYABLE), op("API_RETRY_WAIT"), op("MERGE", thread=1)], {}, {"MERGE": 1}),
    # An ordinary failure is named by its verb, or by its label when it is a statement.
    ([op("REBASE", "FAILED", error="boom"), op("EXEC", "FAILED", "ingest", error="boom"), op("EXEC", "FAILED", error="boom")],
     {}, {"REBASE": 1, "ingest": 1, "EXEC": 1}),
    # A failed correctness-check statement and a failed spine transaction are expected.
    ([op("EXEC", "FAILED", "invariant", error="boom"), op("EXEC", "FAILED", "spine", error="boom"), op("EXEC", label="spine")],
     {"invariant": 1, "spine": 1}, {}),
    # A failed operation outside the branch verbs and statements has no verdict of its own.
    ([op("READ", "FAILED", error="boom"), op("BRANCH", "UNSUPPORTED")], {}, {}),
])
def test_failed_operations_are_expected_only_when_the_trace_explains_them(tmp_path, rows, expected, unexpected):
    assert run(tmp_path, rows)["failed_verbs"] == {"expected": expected, "unexpected": unexpected}


@pytest.mark.parametrize("recovery, metrics, expected, unexpected", [
    # The retried rebase resolved the conflict, and the scenario reported one.
    ([op("REBASE", label="dev_rebase_retry", ref="dev1")], {"schema_conflict_resolved_by_rebase": 1},
     {"schema_conflict_rebase": 1}, {}),
    # The retry failed too, and the merge into the spine resolved it.
    ([op("REBASE", "FAILED", "dev_rebase_retry", "dev1", "schema conflict again"),
      op("MERGE", label="spine_merge_retry", ref="dev1")],
     {"schema_conflict_resolved_by_merge": 1}, {"schema_conflict_rebase": 2}, {}),
    # The branch was deleted instead: nothing resolved the conflict.
    ([op("DELETE", ref="dev1")], {"schema_conflict_resolved_by_rebase": 1}, {}, {"REBASE": 1}),
    # The trace shows one recovery, but the scenario reported two.
    ([op("REBASE", label="dev_rebase_retry", ref="dev1")], {"schema_conflict_resolved_by_rebase": 2}, {}, {"REBASE": 1}),
    # The scenario reported no resolved conflict, so the failure stands.
    ([op("REBASE", label="dev_rebase_retry", ref="dev1")], {}, {}, {"REBASE": 1}),
])
def test_s4_schema_conflicts_are_expected_only_when_the_workflow_resolved_them(tmp_path, recovery, metrics, expected, unexpected):
    rows = [op("REBASE", "FAILED", "dev_rebase", "dev1", "Schema conflict on orders"), *recovery]

    assert run(tmp_path, rows, scenario="dev_agent", metrics=metrics)["failed_verbs"] == {
        "expected": expected, "unexpected": unexpected}


def test_s5_deploys_fail_as_expected_only_while_the_injected_fault_is_open(tmp_path):
    rows = [
        op("EXEC", "FAILED", "deploy", error=MISSING_COLUMN),                 # before the fault
        op("EXEC", label="bad_deploy_ddl", sql=DROP_COLUMN),
        op("EXEC", "FAILED", "deploy", error=MISSING_COLUMN),                 # the fault's own effect
        op("EXEC", "FAILED", "deploy", error="deadlock on approved_by"),      # another error in the window
        op("RESET", label="pitr_reset"),
        op("EXEC", "FAILED", "deploy", error=MISSING_COLUMN),                 # after the reset
    ]

    assert run(tmp_path, rows, scenario="ops_agent")["failed_verbs"] == {
        "expected": {"schema_fault_deploy": 1}, "unexpected": {"deploy": 3}}
    assert run(tmp_path, rows, scenario="rl_env")["failed_verbs"]["unexpected"] == {"deploy": 4}


def test_trace_adds_ok_seconds_fallbacks_worker_time_and_spine_counts(tmp_path):
    rows = [
        op("BRANCH", latency=1.0, fallback=True), op("BRANCH", "FAILED", error="boom", latency=4.0),
        op("READ", latency=2.0), op("EXEC", latency=8.0), op("COMMIT", label="spine", latency=16.0),
        op("EXEC", label="spine_update", latency=32.0), op("EXEC", "FAILED", "spine", error="boom", latency=64.0),
        op("API_RETRY_WAIT", latency=128.0), op("COMMIT", label="invariant", latency=256.0),
    ]

    evidence = run(tmp_path, rows, spine_load={"transactions": {"new_order": 1}, "failures": 0})

    assert evidence["op_status_counts"]["BRANCH"] == {"ok": 1, "unsupported": 0, "failed": 1, "ok_seconds": 1.0}
    assert evidence["op_status_counts"]["EXEC"]["ok_seconds"] == 40.0
    assert evidence["commit_ref_fallbacks"] == 1
    # Failed operations spend worker time too. Statements, waits and checks are excluded.
    assert evidence["worker_time"] == {"branch_sec": 5.0, "data_sec": 2.0, "total_sec": 7.0, "spine_sec": 16.0}
    # The trace saw two spine statements; the load generator reported one.
    assert evidence["metrics"] == {"spine_attempted": 2, "spine_failed": 1}
    assert evidence["failed_verbs"]["expected"] == {"spine": 1}


def test_run_without_a_trustworthy_trace_gets_no_trace_facts(tmp_path):
    rows = [op("BRANCH"), op("MERGE", "FAILED", error="boom")]
    disagreeing = {"BRANCH": {"ok": 2, "unsupported": 0, "failed": 0}, "MERGE": {"ok": 0, "unsupported": 0, "failed": 1}}

    for evidence in (run(tmp_path, rows, counts=disagreeing), run(tmp_path / "absent", [], counts=disagreeing)):
        assert not {"failed_verbs", "commit_ref_fallbacks", "worker_time"} & evidence.keys()
        assert evidence["op_status_counts"] == disagreeing


def test_failed_setup_that_recorded_no_operation_has_an_empty_trace(tmp_path):
    evidence = run(tmp_path, [], setup={"schema_failed": ["CREATE TABLE t"], "seed_commit": "OK"})

    assert evidence["failed_verbs"] == {"expected": {}, "unexpected": {}}
    assert evidence["commit_ref_fallbacks"] == 0 and "worker_time" not in evidence
    # A complete setup always records operations, so a missing trace then proves nothing.
    assert "failed_verbs" not in run(tmp_path, [])


def test_published_evidence_is_allowlisted_scrubbed_and_bounded(tmp_path):
    samples = [[second, second * 10] for second in range(1000)]

    evidence = run(tmp_path, [op("BRANCH")], storage={"unit": "bytes", "samples": samples},
                   stop_reason="lost postgres://admin:hunter2@db.internal/bench", elapsed_sec=float("nan"),
                   outdir="/home/ubuntu/private", worker_errors=[{"error": "x" * 5000}])

    assert "outdir" not in evidence and set(evidence) <= set(measure_trace.EVIDENCE_KEYS)
    assert evidence["stop_reason"] == "lost postgres://admin:***@db.internal/bench"
    assert evidence["elapsed_sec"] is None
    assert len(evidence["worker_errors"][0]["error"]) == 1000
    # 1000 samples become 400 that still span the whole run.
    storage = evidence["storage"]
    assert storage["samples_total_count"] == 1000 and len(storage["samples"]) == 400
    assert storage["samples"][0] == samples[0] and storage["samples"][-1] == samples[-1]
    assert evidence["implementation"] == {"verbs": {"branch": "native"}, "notes": {"merge": "composed"}}


def test_evidence_of_a_real_engine_run_on_the_fake_backend(tmp_path):
    config = tmp_path / "rl_env.textproto"
    config.write_text('run_id: "bb_engine" seed: 7 ' + CONFIGS["rl_env"])
    target, _ = shared_target(FakeSuite(rc.ResultCollector()))
    summary = macro_runner.run(["--config", str(config), "--outdir", str(tmp_path), "--no-progress"],
                               target=target, system_name="Fake DB")

    evidence = measure_trace.evidence(summary, tmp_path / "bb_engine.parquet")

    assert evidence["status"] == "completed" and evidence["backend"] == "Fake DB"
    assert evidence["failed_verbs"] == {"expected": {}, "unexpected": {}}
    assert evidence["commit_ref_fallbacks"] == 0
    assert evidence["work"] == summary["work"] and evidence["work"]["succeeded"] > 0
    assert evidence["op_status_counts"].keys() == summary["op_status_counts"].keys()
    assert all(count["ok_seconds"] >= 0 for count in evidence["op_status_counts"].values())
    worker_time = evidence["worker_time"]
    assert worker_time["branch_sec"] > 0
    # Each of the three values is rounded to 1e-6 s on its own, so the rounded
    # parts can miss the rounded total by up to 1.5e-6 s.
    assert worker_time["total_sec"] == pytest.approx(worker_time["branch_sec"] + worker_time["data_sec"], abs=2e-6)
    assert "spine_only_sec" in summary and "spine_only_sec" not in evidence
