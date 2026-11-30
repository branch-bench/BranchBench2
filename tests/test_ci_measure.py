"""scripts/ci/measure.py: one system measured on one host, and the records it writes.

The steps run for real on the fake backend: the helper's composition root, the
connector lifecycle, both engine runners and the trace reducer. Only the host
is replaced: the lifecycle scripts, the process boundary and git.
"""

import contextlib
import io
import json
import os
import re
import sys
import traceback
from argparse import Namespace
from pathlib import Path
from unittest import mock

import pyarrow.parquet as pq
import pytest

from dblib import connector as engine_connector
from dblib import result_collector as rc
from dblib.connector import Connector, DatabaseHandle
from macrobench import task_pb2 as mtp
from macrobench.datagen.ch import CHScale
from macrobench.scenarios import listed_keys
from microbench.verbs import driver, ops
from microbench.verbs.grid import BASE
from tests.fake_backend import FakeSuite
from tests.test_runners import shared_target
from tests.test_scenarios import CONFIGS

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "ci"))
import measure  # noqa: E402
import measure_child  # noqa: E402

COMMIT = "c0ffee" + "0" * 34
SOURCE = measure.Source(COMMIT, "https://github.com/branch-bench/BranchBench2.git")
META = {"system": "Fake DB", "proprietary": "no", "hosted": "no", "tuned": "no", "tags": ["test double"],
        "requirements": "none", "credentials": []}
PROVENANCE_KEYS = {"source", "engine", "python", "platform", "environment", "execution_profile"}
CAMPAIGN_KEYS = PROVENANCE_KEYS | {
    "schema_version", "suite", "record", "phase", "id", "preset", "scenarios", "machine", "started", "system",
    "finished", "aborted", "server", "attempts", "version"}
ATTEMPT_KEYS = PROVENANCE_KEYS | {
    "schema_version", "suite", "phase", "attempt_id", "campaign", "system", "proprietary", "hosted", "tuned",
    "tags", "scenario", "date", "machine", "version", "cleanup", "child", "evidence", "config"}
VERBS_KEYS = PROVENANCE_KEYS | {
    "suite", "phase", "run_id", "system", "scale", "base", "verbs", "axes", "reps", "warmup", "expected_points",
    "machine", "date", "started", "version", "native_only", "exit_code", "timed_out", "cleanup", "server",
    "storage_scope", "stats"}
SCALE_POINTS = [f"{verb}:scale=1" for verb in ("branch", "commit", "delete", "diff", "merge", "rebase", "reset", "revert")]
# The paper's base point, and the one-row state of a smoke run. Written out, so a change to either is seen here.
PAPER_BASE = {"scale": 1, "rows": 100, "age": 0, "live": 1, "commits": 1, "written": 100, "parallel": 1,
              "upstream": 100, "conflict": 0.0, "distance": 100}
SMOKE_BASE = PAPER_BASE | {"rows": 1, "written": 1, "upstream": 1, "distance": 1}


class _DataOpsConn:
    """Wrap FakeSuite Conn so psycopg2 %(name)s named parameters run on sqlite."""

    def __init__(self, inner):
        self._inner = inner
        self.raw = inner.raw

    def cursor(self):
        cur = self._inner.cursor()
        orig = cur.execute

        def execute(q, vars=None):
            if isinstance(vars, dict):
                q = re.sub(r"%\((\w+)\)s", r":\1", q)
            return orig(q, vars)

        cur.execute = execute
        return cur

    def close(self):
        pass

    def copy(self):
        return _DataOpsConn(self._inner.copy())


class DataOpsFakeSuite(FakeSuite):
    """FakeSuite that exposes the item table DDL for runner2's SQL generator."""

    def get_table_schema(self, table_name):
        return (
            "CREATE TABLE item (\n"
            "  i_id INT NOT NULL,\n"
            "  i_im_id INT,\n"
            "  i_name VARCHAR(24),\n"
            "  i_price DECIMAL(5, 2),\n"
            "  i_data VARCHAR(50),\n"
            "  PRIMARY KEY (i_id)\n"
            ");"
        )

    def close(self):
        pass


class FakeConnector(Connector):
    """Databases are names in a set. Each one is a fresh in-memory fake backend."""

    needs_psql = False
    version_sql = ""

    def __init__(self, *, state_dir):
        super().__init__(state_dir=state_dir)
        self.databases = set()
        self.undeletable = set()
        self.suites = {}
        self.loaded = set()

    def scope(self):
        return {"host": "127.0.0.1", "port": 1}

    def provision(self, db):
        self.databases.add(db)
        self.suites[db] = DataOpsFakeSuite(rc.ResultCollector())
        return DatabaseHandle(db, "main")

    def load(self, database, dump):
        self.loaded.add(database.name)
        suite = self.suites[database.name]
        with suite.conn.cursor() as cur:
            cur.execute("CREATE TABLE item (i_id INT PRIMARY KEY, i_im_id INT, i_name VARCHAR(24), i_price DECIMAL(5,2), i_data VARCHAR(50))")
            for i in range(1, 201):
                cur.execute("INSERT INTO item VALUES (%s, %s, %s, %s, %s)", (i, i, f"item_{i}", 10.0 + i, f"data_{i}"))

    def prepare_target(self, database):
        if database.name not in self.loaded:
            return shared_target(FakeSuite(rc.ResultCollector()))[0]
        base = self.suites[database.name]
        from dblib.target import PreparedTarget, SuiteRequest

        def open_suite(request: SuiteRequest):
            worker = DataOpsFakeSuite(request.result_collector, measure_storage=request.measure_storage)
            worker.conn = _DataOpsConn(base.conn.copy())
            worker.branches["main"] = worker.conn
            return worker

        return PreparedTarget("main", DataOpsFakeSuite, open_suite)

    def delete(self, db):
        if db not in self.undeletable:
            self.databases.discard(db)

    def exists(self, db):
        return db in self.databases

    def version(self):
        return "FakeDB 1.0"


class Host:
    """What stands in for the machine: lifecycle scripts, helper processes and git."""

    def __init__(self, tmp_path, monkeypatch):
        self.connector = FakeConnector(state_dir=tmp_path / "state")
        self.system = measure.System("fake_db", META, self.connector, {"DBFORK_STATE_DIR": str(tmp_path / "state")})
        self.board = tmp_path / "board"
        self.scripts = []      # (step, DBFORK_NATIVE_ONLY that the script saw)
        self.helpers = []      # (action, database, DBFORK_NATIVE_ONLY that the helper saw), in launch order
        self.argv = []         # the arguments of each helper, in launch order
        self.scripted = {}     # action -> what a helper of that action does; None lets the real helper run
        self.failing_scripts = set()
        self.port_open = False
        self.tree = (COMMIT, "")
        configs = tmp_path / "presets" / "configs"
        configs.mkdir(parents=True)
        for scenario, body in CONFIGS.items():
            preset = 'backend: DOLT database_setup { db_name: "preset_db" cleanup: true generated {} } ' + body
            (configs / f"{scenario}_mini.textproto").write_text(preset)
            (configs / f"{scenario}.textproto").write_text(preset)
        monkeypatch.setattr(measure, "files", lambda package: configs.parent)
        monkeypatch.setattr(measure, "lifecycle", self.lifecycle)
        monkeypatch.setattr(measure, "port_answers", lambda scope: self.port_open)
        monkeypatch.setattr(measure, "tree_state", lambda: self.tree)
        monkeypatch.setattr(measure, "run_bounded", self.run_bounded)
        monkeypatch.setattr(engine_connector, "load_connector", lambda name, state_dir=None: self.connector)
        monkeypatch.setattr(measure_child, "load_connector", lambda name, state_dir=None: self.connector)
        monkeypatch.setattr(measure_child, "load_system", lambda name: META)
        monkeypatch.setenv("DBFORK_STATE_DIR", str(tmp_path / "state"))
        small = CHScale.from_config(mtp.SchemaConfig(scale_factor=1, items=50, customers_per_district=5,
                                                     orders_per_district=5, suppliers=5))
        monkeypatch.setattr(driver.CHScale, "from_config", lambda schema: small)

    def run(self, phase):
        return measure.Run(self.system, phase, "host-1", self.board, SOURCE)

    def lifecycle(self, system, step, env, timeout_sec=None):
        self.scripts.append((step, env.get("DBFORK_NATIVE_ONLY")))
        return step not in self.failing_scripts

    def run_bounded(self, args, env, timeout_sec):
        """The real helper, in this process and on the fake backend. An uncaught
        error ends it as it ends a process: a traceback and exit code 1."""
        action = args[0]
        database = args[args.index("--database") + 1] if "--database" in args else None
        self.helpers.append((action, database, env.get("DBFORK_NATIVE_ONLY")))
        self.argv.append(list(args))
        if action in self.scripted and (result := self.scripted[action](database)) is not None:
            return result
        if action == "micro":
            args = [*args, "--stock-rows", "50"]
        output = io.StringIO()
        try:
            with contextlib.redirect_stdout(output):
                code = measure_child.main(args)
        except Exception:
            return 1, False, output.getvalue() + traceback.format_exc()
        return code, False, output.getvalue()

    def killed(self, database):
        """A benchmark child that the parent ended at its deadline, with its database left behind."""
        self.connector.databases.add(database)
        return -9, True, "started\n"

    def hung(self, database):
        """A connector call that the parent ended at its limit."""
        return -9, True, ""

    def databases_of(self, *actions):
        return [database for action, database, _ in self.helpers if action in actions]

    def records(self, lane):
        return {path.name: json.loads(path.read_text()) for path in sorted(self.board.glob(f"fake_db/{lane}/*/*.json"))}

    def campaign(self):
        [record] = [record for name, record in self.records("macro").items() if name.startswith("campaign_")]
        return record

    def attempts(self):
        return {record["scenario"]: record for name, record in self.records("macro").items()
                if name.startswith("bb_")}


@pytest.fixture
def host(tmp_path, monkeypatch):
    return Host(tmp_path, monkeypatch)


@pytest.fixture
def written(monkeypatch):
    """The row count of each untimed update that the verb grid issues, in the order of the run."""
    sizes = []
    update_rows = ops.update_rows

    def recorded(suite, ref, start, n, *rest, **more):
        sizes.append(n)
        update_rows(suite, ref, start, n, *rest, **more)

    monkeypatch.setattr(ops, "update_rows", recorded)
    return sizes


def keys_of(value):
    """Every object key anywhere in a JSON value."""
    if isinstance(value, dict):
        return set(value) | {key for item in value.values() for key in keys_of(item)}
    if isinstance(value, list):
        return {key for item in value for key in keys_of(item)}
    return set()


def parse(*argv):
    return measure.parse_args(["--system", "dolt", "--lane", "all", "--output", "board", "--machine", "host-1", *argv])


def test_phase_selects_the_workload_and_an_argument_replaces_one_default():
    alpha, prod = parse("--phase", "alpha"), parse("--phase", "prod")

    assert (alpha.scales, alpha.axes, alpha.verbs, alpha.macro_mode) == ([1], ["scale"], [], "simulation")
    assert (prod.scales, prod.axes, prod.verbs, prod.macro_mode) == ([1, 2, 4, 8], [], [], "both")
    assert (measure.PHASES["alpha"].preset, measure.PHASES["prod"].preset) == ("mini", "full")
    # One choice has one spelling: the grid's order, whatever order the caller used.
    chosen = parse("--phase", "prod", "--scales", "2,1", "--verbs", "merge,branch")
    assert (chosen.scales, chosen.verbs, chosen.axes, chosen.macro_mode) == ([1, 2], ["branch", "merge"], [], "both")
    widened = parse("--phase", "alpha", "--macro-mode", "both", "--axes", "rows,branch:live")
    assert (widened.scales, widened.axes, widened.macro_mode) == ([1], ["rows", "branch:live"], "both")
    # The smoke run is opt-in. Without --smoke, each phase samples as the paper does.
    assert (alpha.smoke, prod.smoke, chosen.smoke, widened.smoke) == (False,) * 4
    assert (measure.MICRO_REPS, measure.MICRO_WARMUP, BASE) == (10, 3, PAPER_BASE)


def test_smoke_is_one_condition_of_each_verb_at_w1():
    smoke = parse("--phase", "alpha", "--lane", "micro", "--smoke")

    assert (smoke.smoke, smoke.scales, smoke.axes, smoke.verbs) == (True, [1], ["scale"], [])
    assert [point.id for point in measure.points_for_run(1, smoke.verbs, smoke.axes)] == SCALE_POINTS
    assert (measure.SMOKE_REPS, measure.SMOKE_WARMUP, measure.SMOKE_BASE) == (1, 0, SMOKE_BASE)


def test_phase_scales_follow_the_selected_axes():
    # W=2, 4 and 8 hold scale-axis points only, so the prod sizes without a selected point drop out.
    assert parse("--phase", "prod", "--axes", "rows").scales == [1]
    assert parse("--phase", "prod", "--axes", "rows,scale").scales == [1, 2, 4, 8]
    assert parse("--phase", "prod", "--verbs", "branch", "--axes", "branch:live").scales == [1]
    # The agent workflows have no data size, so their lane accepts any grid selection.
    assert parse("--phase", "prod", "--lane", "macro", "--verbs", "branch", "--axes", "rows").scales == []


@pytest.mark.parametrize("argv, message", [
    (["--phase", "alpha", "--scales", "3"], "must be distinct warehouse counts"),
    (["--phase", "alpha", "--scales", "1,1"], "must be distinct warehouse counts"),
    (["--phase", "alpha", "--verbs", "fly"], "must be distinct verbs"),
    (["--phase", "alpha", "--axes", "weather"], "must be distinct axis names"),
    (["--phase", "alpha", "--macro-mode", "fast"], "invalid choice"),
    (["--phase", "beta"], "invalid choice"),
    (["--phase", "alpha", "--machine", "Not A Label"], "must match"),
    (["--phase", "alpha", "--system", "neon"], "invalid choice"),        # hosted systems are not measured here
    # A size that the caller names must have points.
    (["--phase", "prod", "--axes", "rows", "--scales", "1,2"], "W=2 selects no grid point"),
    # branch has no rows axis, so no size has a point.
    (["--phase", "prod", "--verbs", "branch", "--axes", "rows"], "W=1,2,4,8 selects no grid point"),
    # The smoke run is the alpha Microbench check and nothing else. It has no agent workflow and no selector.
    (["--phase", "alpha", "--smoke"], "--smoke fixes the workload"),
    (["--phase", "alpha", "--lane", "macro", "--smoke"], "--smoke fixes the workload"),
    (["--phase", "prod", "--lane", "micro", "--smoke"], "--smoke fixes the workload"),
    (["--phase", "alpha", "--lane", "micro", "--smoke", "--scales", "1"], "--smoke fixes the workload"),
    (["--phase", "alpha", "--lane", "micro", "--smoke", "--axes", "scale"], "--smoke fixes the workload"),
    (["--phase", "alpha", "--lane", "micro", "--smoke", "--verbs", "branch"], "--smoke fixes the workload"),
    (["--phase", "alpha", "--lane", "micro", "--smoke", "--macro-mode", "simulation"], "--smoke fixes the workload"),
])
def test_invalid_request_exits_2_before_anything_runs(argv, message, capsys):
    with pytest.raises(SystemExit) as stopped:
        parse(*argv)
    assert stopped.value.code == 2 and message in capsys.readouterr().err


def test_campaign_writes_six_attempts_and_a_finished_campaign_record(host):
    measure.run_campaign(host.run("alpha"), False)

    campaign, attempts = host.campaign(), host.attempts()
    assert len(list(host.board.rglob("*"))) == 3 + 7      # three directories, seven records, nothing else
    assert set(campaign) == CAMPAIGN_KEYS
    assert campaign | {"id": "", "started": "", "finished": "", "attempts": {}, "python": "", "platform": "",
                       "environment": {}, "engine": {}} == {
        "schema_version": 4, "suite": "macro-1", "record": "campaign", "phase": "alpha", "id": "",
        "preset": "mini", "scenarios": listed_keys(), "machine": "host-1", "started": "", "system": "Fake DB",
        "finished": "", "aborted": None, "server": {"started_here": True, "stop": "stopped"}, "attempts": {},
        "version": "FakeDB 1.0", "source": {"commit": COMMIT, "dirty": False, "changed_during_run": False},
        "engine": {}, "python": "", "platform": "", "environment": {}, "execution_profile": "economic_single_vm"}
    assert campaign["engine"] == {"name": "branchbench", "version": campaign["engine"]["version"],
                                  "url": SOURCE.url, "commit": COMMIT}
    assert campaign["finished"] >= campaign["started"] and set(campaign["environment"]) == {"cpu", "cpus", "memory_bytes"}
    assert set(attempts) == set(listed_keys())
    assert campaign["attempts"] == {scenario: record["attempt_id"] for scenario, record in attempts.items()}
    for scenario, record in attempts.items():
        assert set(record) == ATTEMPT_KEYS
        assert (record["schema_version"], record["suite"], record["phase"]) == (4, "macro-1", "alpha")
        assert record["campaign"] == {key: campaign[key] for key in ("id", "preset", "scenarios", "machine", "started")}
        assert {key: record[key] for key in ("system", "proprietary", "hosted", "tuned", "tags")} == {
            key: META[key] for key in ("system", "proprietary", "hosted", "tuned", "tags")}
        assert record["cleanup"] == {"status": "verified", "detail": f"{record['attempt_id']} deleted and absent"}
        child = record["child"]
        assert child | {"log_tail": ""} == {"exit_code": 0, "ended": "exited", "error": None, "deadline_sec": 1800,
                                            "log_tail": ""}
        assert f"{record['attempt_id']}.parquet" in child["log_tail"]      # the tail of the engine's own output
        assert (record["source"], record["engine"]) == (campaign["source"], campaign["engine"])
        # The workload is the preset without what binds it to one run or one database.
        effective = record["config"]["effective"]
        assert record["config"]["preset"] == "mini" and scenario in effective["workload"]
        assert not {"run_id", "backend", "database_setup"} & effective.keys()
        assert effective["invariants"] == {"fail_fast": True}
        evidence = record["evidence"]
        assert (evidence["run_id"], evidence["scenario"], evidence["backend"]) == (record["attempt_id"], scenario, "Fake DB")
        assert set(evidence["failed_verbs"]) == {"expected", "unexpected"} and evidence["commit_ref_fallbacks"] == 0
    # The fake backend has no merge. A workflow that needs one ends as unsupported, and that is its result.
    assert attempts["rl_env"]["evidence"]["status"] == "completed"
    assert attempts["rl_env"]["evidence"]["failed_verbs"] == {"expected": {}, "unexpected": {}}
    assert attempts["multi_agent"]["evidence"]["status"].startswith("unsupported: MERGE")
    assert attempts["multi_agent"]["evidence"]["workflow_supported"] is False
    # One server for the campaign, started before the first helper and stopped after the last.
    assert [step for step, _ in host.scripts] == ["install", "start", "check", "stop"]
    # Every database call ran in a helper: one version query, then a child and a cleanup per workflow.
    assert [action for action, _, _ in host.helpers] == ["version", *["macro", "cleanup"] * 6]
    assert host.databases_of("macro") == host.databases_of("cleanup") == list(campaign["attempts"].values())
    assert host.connector.databases == set()


def test_records_carry_no_digest_and_no_verdict(host):
    measure.run_campaign(host.run("alpha"), False)
    measure.run_verbs(host.run("alpha"), 1, [], ["scale"])

    records = [*host.records("macro").values(), *host.records("verbs").values()]
    assert len(records) == 8
    for record in records:
        assert "outcome" not in record
        assert not [key for key in keys_of(record) if "sha" in key.lower() or "digest" in key or "hash" in key]


def test_native_only_campaign_sets_the_mode_for_scripts_and_children(host):
    measure.run_campaign(host.run("prod"), True)
    measure.run_campaign(host.run("prod"), False)

    native, simulated = sorted(
        (record for name, record in host.records("macro").items() if name.startswith("campaign_")),
        key=lambda record: "native_only" not in record)
    assert native["native_only"] is True and "native_only" not in simulated
    assert (native["phase"], native["preset"]) == ("prod", "full")
    attempts = [record for name, record in host.records("macro").items() if name.startswith("bb_")]
    assert sorted(record["campaign"].get("native_only", False) for record in attempts) == [False] * 6 + [True] * 6
    assert all(record["child"]["deadline_sec"] == 120 * 60 for record in attempts)
    # The engine reads the mode from its environment when the child starts.
    assert [mode for action, _, mode in host.helpers if action == "macro"] == ["1"] * 6 + [None] * 6
    assert [mode for _, mode in host.scripts] == ["1"] * 4 + [None] * 4
    assert "DBFORK_NATIVE_ONLY" not in host.system.env


def test_child_ended_at_its_deadline_is_a_recorded_attempt_and_the_campaign_goes_on(host):
    host.scripted["macro"] = host.killed

    measure.run_campaign(host.run("alpha"), False)

    assert host.campaign()["aborted"] is None and len(host.campaign()["attempts"]) == 6
    for record in host.attempts().values():
        assert record["child"] == {"exit_code": None, "ended": "killed", "error": None, "deadline_sec": 1800,
                                   "log_tail": "started"}
        assert record["evidence"] is None
        # The dead child left its database. The cleanup helper deleted it and checked.
        assert record["cleanup"]["status"] == "verified"
    assert host.connector.databases == set()


def test_child_that_cannot_start_is_a_recorded_attempt(host):
    def no_python(database):
        raise FileNotFoundError("python")

    host.scripted["macro"] = no_python

    measure.run_campaign(host.run("alpha"), False)

    child = host.attempts()["rl_env"]["child"]
    assert (child["ended"], child["exit_code"], child["error"]) == ("launch_failed", None, "FileNotFoundError: python")
    assert host.campaign()["aborted"] is None


def test_database_that_survives_its_delete_stops_the_campaign(host):
    def second_database_cannot_be_deleted(database):
        if len(host.databases_of("macro")) == 2:
            host.connector.undeletable.add(database)

    host.scripted["macro"] = second_database_cannot_be_deleted

    with pytest.raises(measure.MeasureError, match="stopped after context_mgmt: database cleanup failed"):
        measure.run_campaign(host.run("alpha"), False)

    campaign, attempts = host.campaign(), host.attempts()
    assert campaign["aborted"] == "stopped after context_mgmt: database cleanup failed"
    assert list(campaign["attempts"]) == ["rl_env", "context_mgmt"] and campaign["finished"]
    database = attempts["context_mgmt"]["attempt_id"]
    assert attempts["context_mgmt"]["cleanup"] == {"status": "failed", "detail": f"{database} still exists after delete"}
    assert attempts["context_mgmt"]["evidence"] is not None      # what was measured stays on record
    assert campaign["server"] == {"started_here": True, "stop": "stopped"}


def test_cleanup_on_a_server_that_hangs_ends_at_its_limit_and_stops_the_campaign(host):
    host.scripted["cleanup"] = host.hung

    with pytest.raises(measure.MeasureError, match="stopped after rl_env: database cleanup unknown"):
        measure.run_campaign(host.run("alpha"), False)

    assert host.attempts()["rl_env"]["cleanup"] == {"status": "unknown", "detail": "the delete did not finish in 1200 s"}
    assert host.campaign()["aborted"] == "stopped after rl_env: database cleanup unknown"
    assert host.campaign()["server"]["stop"] == "stopped" and host.databases_of("macro") == host.databases_of("cleanup")


def test_cleanup_that_the_adapter_fails_is_unknown_with_the_reason(host):
    host.connector.delete = mock.Mock(side_effect=RuntimeError("lost postgres://admin:hunter2@db/x"))
    host.scripted["macro"] = host.killed

    with pytest.raises(measure.MeasureError, match="database cleanup unknown"):
        measure.run_campaign(host.run("alpha"), False)

    assert host.attempts()["rl_env"]["cleanup"] == {
        "status": "unknown", "detail": "the delete or its check failed: RuntimeError: lost postgres://admin:***@db/x"}


@pytest.mark.parametrize("version, reason", [
    (lambda host: host.hung, "no answer in 1200 s"),
    (lambda host: lambda database: (1, False, "Traceback\nOperationalError: postgres://u:hunter2@h/db refused\n"),
     "OperationalError: postgres://u:\\*\\*\\*@h/db refused"),
    (lambda host: lambda database: (0, False, "a line that is not a version\n"), "a line that is not a version"),
])
def test_version_query_on_a_server_that_does_not_answer_fails_the_step(host, version, reason):
    host.scripted["version"] = version(host)

    with pytest.raises(measure.MeasureError, match=f"fake_db: the server did not report its version: {reason}"):
        measure.run_campaign(host.run("alpha"), False)

    assert host.campaign()["version"] is None and host.campaign()["aborted"].startswith("fake_db: the server did not")
    assert host.campaign()["server"] == {"started_here": True, "stop": "stopped"}
    assert host.databases_of("macro") == []


def test_version_is_the_marked_line_of_the_helper_output(host):
    host.scripted["version"] = lambda database: (0, False, "connecting\nserver-version: 2.4.2\nResourceWarning: x\n")
    host.scripted["macro"] = host.killed

    measure.run_campaign(host.run("alpha"), False)

    assert host.campaign()["version"] == "2.4.2" and host.attempts()["rl_env"]["version"] == "2.4.2"


def test_interrupt_deletes_the_database_stops_the_server_and_marks_the_campaign(host):
    def interrupted(database):
        host.connector.databases.add(database)
        raise KeyboardInterrupt

    host.scripted["macro"] = interrupted

    with pytest.raises(KeyboardInterrupt):
        measure.run_campaign(host.run("alpha"), False)

    assert host.campaign()["aborted"] == "interrupted" and host.campaign()["attempts"] == {}
    assert host.campaign()["server"] == {"started_here": True, "stop": "stopped"}
    assert host.attempts()["rl_env"]["child"]["ended"] == "interrupted"
    assert host.attempts()["rl_env"]["cleanup"]["status"] == "verified" and host.connector.databases == set()


def test_unexpected_error_is_recorded_in_the_campaign_and_still_raised(host, monkeypatch):
    monkeypatch.setattr(measure, "effective_config", mock.Mock(side_effect=ValueError("bad preset\nline 2")))

    with pytest.raises(ValueError):
        measure.run_campaign(host.run("alpha"), False)

    assert host.campaign()["aborted"] == "ValueError: bad preset"
    assert host.campaign()["server"]["stop"] == "stopped" and host.databases_of("macro") == []


def test_server_that_already_answers_is_not_measured(host):
    host.port_open = True

    with pytest.raises(measure.MeasureError, match="a server already answers on 127.0.0.1:1"):
        measure.run_campaign(host.run("alpha"), False)

    assert host.scripts == [] and host.helpers == []
    assert host.campaign()["server"] == {"started_here": False, "stop": "not_started"}
    assert host.campaign()["aborted"].startswith("a server already answers")


@pytest.mark.parametrize("failing, steps, error", [
    ("install", ["install"], "fake_db: install failed"),
    ("start", ["install", "start", "stop"], "fake_db: start failed"),   # start may have launched the server
    ("stop", ["install", "start", "check", "stop"], "the server did not stop"),
])
def test_lifecycle_script_failure_fails_the_step(host, failing, steps, error):
    host.failing_scripts = {failing}
    host.scripted["macro"] = host.killed

    with pytest.raises(measure.MeasureError, match=error):
        measure.run_campaign(host.run("alpha"), False)

    assert [step for step, _ in host.scripts] == steps and host.campaign()["aborted"] == error


def test_sources_that_change_during_a_campaign_fail_it_after_the_records_exist(host):
    def edit_then_stop(database):
        host.tree = (COMMIT, " M dblib/db_api.py")
        return host.killed(database)

    host.scripted["macro"] = edit_then_stop

    with pytest.raises(measure.MeasureError, match="the measured sources changed during the run"):
        measure.run_campaign(host.run("alpha"), False)

    assert host.campaign()["source"] == {"commit": COMMIT, "dirty": False, "changed_during_run": True}
    assert host.attempts()["rl_env"]["source"]["changed_during_run"] is True


def test_verbs_record_holds_the_engine_stats_of_the_selected_grid(host, written):
    measure.run_verbs(host.run("alpha"), 1, [], ["scale"])

    [(name, record)] = host.records("verbs").items()
    assert set(record) == VERBS_KEYS and name == f"{record['run_id']}.json"
    stats = record.pop("stats")
    assert record | {"run_id": "", "date": "", "started": "", "base": {}, "python": "", "platform": "",
                     "environment": {}, "engine": {}, "cleanup": {}} == {
        "suite": "verbs-1", "phase": "alpha", "run_id": "", "system": "Fake DB", "scale": 1, "base": {},
        "verbs": ["branch", "commit", "delete", "diff", "merge", "rebase", "reset", "revert"], "axes": ["scale"],
        "reps": 10, "warmup": 3, "expected_points": SCALE_POINTS, "machine": "host-1", "date": "", "started": "",
        "version": "FakeDB 1.0", "native_only": False, "exit_code": 0, "timed_out": False, "cleanup": {},
        "server": {"started_here": True, "stop": "stopped"}, "storage_scope": "database",
        "source": {"commit": COMMIT, "dirty": False, "changed_during_run": False}, "engine": {}, "python": "",
        "platform": "", "environment": {}, "execution_profile": "economic_single_vm"}
    assert record["cleanup"]["status"] == "verified" and record["base"] == PAPER_BASE
    assert record["started"].startswith(record["date"])
    # The stats are the engine's own: its status, sampling, and one entry per measured point.
    assert (stats["status"], stats["scale"], stats["reps"], stats["warmup"]) == ("completed", 1, 10, 3)
    assert (stats["base"], stats["follow_up_rows"]) == (PAPER_BASE, 1000)
    points = {point["id"]: point for point in stats["points"]}
    assert set(points) == {"control", *SCALE_POINTS}
    assert points["branch:scale=1"]["status"] == "ok" and points["branch:scale=1"]["latency"]["n"] == 10
    assert len(points["branch:scale=1"]["reps"]) == 10 and points["branch:scale=1"]["params"] == PAPER_BASE
    assert len(points["control"]["reps"]) == 3
    # The untimed writes keep the paper's sizes: 100 rows per change and 10 rows per history commit.
    assert {100, 10} <= set(written) and 1 not in written
    [micro] = [argv for argv in host.argv if argv[0] == "micro"]
    assert micro[5:-2] == ["--scale", "1", "--reps", "10", "--warmup", "3", "--axes", "scale"]
    # The fake backend has no merge. The point says so; it is not dropped and not guessed.
    assert points["merge:scale=1"]["status"] == "unsupported" and "latency" not in points["merge:scale=1"]
    assert [step for step, _ in host.scripts] == ["install", "start", "check", "stop"]
    assert [action for action, _, _ in host.helpers] == ["version", "micro", "cleanup"]
    assert host.connector.databases == set()


def test_smoke_record_holds_one_timed_call_of_each_verb_on_one_row_state(host, written):
    measure.run_verbs(host.run("alpha"), 1, [], ["scale"], smoke=True)

    [record] = host.records("verbs").values()
    stats = record.pop("stats")
    # The record has the fields of every verbs record. It states its own sampling and state, not the paper's.
    assert set(record) | {"stats"} == VERBS_KEYS
    assert {key: record[key] for key in ("suite", "phase", "scale", "axes", "reps", "warmup", "base", "exit_code")} == {
        "suite": "verbs-1", "phase": "alpha", "scale": 1, "axes": ["scale"], "reps": 1, "warmup": 0,
        "base": SMOKE_BASE, "exit_code": 0}
    assert record["expected_points"] == SCALE_POINTS and len(record["verbs"]) == 8
    assert (stats["status"], stats["reps"], stats["warmup"], stats["base"], stats["follow_up_rows"]) == (
        "completed", 1, 0, SMOKE_BASE, 1)
    points = {point["id"]: point for point in stats["points"]}
    assert list(points) == ["control", *SCALE_POINTS]
    # One timed call per verb and no warm-up. The fake backend has no merge, rebase and revert.
    for point_id in SCALE_POINTS:
        point = points[point_id]
        assert point["params"] == SMOKE_BASE
        if point["verb"] in ("merge", "rebase", "revert"):
            assert point["status"] == "unsupported" and point["reps"] == []
        else:
            assert point["status"] == "ok" and point["failed"] == 0 and point["latency"]["n"] == 1
            assert [rep["timed"] for rep in point["reps"]] == [True] and point["reps"][0]["status"] == "OK"
    # The engine's trace holds one row per timed call: one call of each verb, and none for the control.
    trace = pq.read_table(host.system.state_dir / "verbs" / record["run_id"] / "micro_verbs_fake_db_w1.parquet")
    assert trace.column("label").to_pylist() == SCALE_POINTS
    # The control is its own point: one probe of the follow-up row, with no verb call and no latency.
    control = points["control"]
    assert (control["verb"], control["params"], control["latency"], control["deferred"]["n"]) == (
        "control", SMOKE_BASE, {}, 1)
    assert len(control["reps"]) == 1 and "latency" not in control["reps"][0]
    # The preparation is reported apart from the calls: the data load, and the untimed writes of each point.
    assert stats["setup"]["base_commit"] == "OK" and all("prep_sec" in point for point in points.values())
    # Every untimed write of the run is one row: the changes of each verb, the history commits before a
    # delete and a revert, and the follow-up writes. The data load is the whole warehouse, as in every run.
    assert written and set(written) == {1}
    [micro] = [argv for argv in host.argv if argv[0] == "micro"]
    assert micro[5:-2] == ["--scale", "1", "--reps", "1", "--warmup", "0", "--smoke", "--axes", "scale"]
    assert [action for action, _, _ in host.helpers] == ["version", "micro", "cleanup"]
    assert host.connector.databases == set()


def test_verbs_selection_reaches_the_engine_and_the_record(host):
    measure.run_verbs(host.run("prod"), 1, ["branch", "commit"], ["rows", "scale"])

    [record] = host.records("verbs").values()
    assert (record["verbs"], record["axes"], record["phase"]) == (["branch", "commit"], ["rows", "scale"], "prod")
    assert (record["reps"], record["warmup"], record["base"]) == (10, 3, PAPER_BASE)
    assert record["expected_points"] == ["branch:scale=1", "commit:rows=1", "commit:rows=10", "commit:rows=100",
                                         "commit:rows=1000", "commit:rows=10000", "commit:scale=1"]
    assert [point["id"] for point in record["stats"]["points"]] == ["control", *record["expected_points"]]


def test_verbs_child_ended_at_its_deadline_is_recorded_without_stats(host):
    host.scripted["micro"] = host.killed

    measure.run_verbs(host.run("alpha"), 1, [], ["scale"])

    [record] = host.records("verbs").values()
    assert (record["exit_code"], record["timed_out"], record["stats"], record["storage_scope"]) == (-9, True, None, None)
    assert record["expected_points"] == SCALE_POINTS      # what was asked for stays visible as not measured
    assert record["cleanup"]["status"] == "verified" and record["server"]["stop"] == "stopped"


@pytest.mark.parametrize("unclean, error", [
    (lambda host: host.failing_scripts.add("stop"), "the server did not stop"),
    (lambda host: host.scripted.update(cleanup=host.hung), "database cleanup unknown: the delete did not finish in 1200 s"),
])
def test_verbs_step_that_leaves_the_host_unclean_fails_after_its_record_exists(host, unclean, error):
    host.failing_scripts = set()
    host.scripted["micro"] = host.killed
    unclean(host)

    with pytest.raises(measure.MeasureError, match=error):
        measure.run_verbs(host.run("alpha"), 1, [], ["scale"])

    [record] = host.records("verbs").values()
    assert (record["server"]["stop"], record["cleanup"]["status"]) in {("failed", "verified"), ("stopped", "unknown")}


def test_verbs_stats_mask_connection_passwords(host):
    def leaky(database):
        outdir = host.system.state_dir / "verbs" / database
        (outdir / "micro_verbs_fake_db_w1_stats.json").write_text(json.dumps(
            {"status": "completed", "points": [{"id": "branch:scale=1", "errors": ["postgres://u:hunter2@h/db gone"]}]}))
        return 0, False, ""

    host.scripted["micro"] = leaky

    measure.run_verbs(host.run("alpha"), 1, [], ["scale"])

    [record] = host.records("verbs").values()
    assert record["stats"]["points"][0]["errors"] == ["postgres://u:***@h/db gone"]


def test_measure_runs_the_verb_grid_before_the_agent_workflows(host, monkeypatch):
    steps = []
    monkeypatch.setattr(measure, "load", lambda key: host.system)
    monkeypatch.setattr(measure, "run_verbs",
                        lambda run, scale, verbs, axes, smoke: steps.append(("micro", run.phase, scale, smoke)))
    monkeypatch.setattr(measure, "run_dataops", lambda run: steps.append(("dataops", run.phase)))
    monkeypatch.setattr(measure, "run_campaign", lambda run, native_only: steps.append(("macro", run.phase, native_only)))

    def request(phase, lane, scales, macro_mode, smoke=False):
        return Namespace(system="fake_db", phase=phase, lane=lane, output=host.board, machine="host-1",
                         scales=scales, verbs=[], axes=[], macro_mode=macro_mode, smoke=smoke)

    measure.measure(request("prod", "all", [1, 2], "both"))
    measure.measure(request("prod", "micro", [4], "both"))
    measure.measure(request("prod", "dataops", [], "both"))
    measure.measure(request("alpha", "macro", [1], "native-only"))
    measure.measure(request("alpha", "micro", [1], "simulation", smoke=True))

    assert steps == [("micro", "prod", 1, False), ("micro", "prod", 2, False), ("dataops", "prod"),
                     ("macro", "prod", False), ("macro", "prod", True), ("micro", "prod", 4, False),
                     ("dataops", "prod"), ("macro", "alpha", True), ("micro", "alpha", 1, True)]


def test_dataops_record_measures_all_four_operations_without_digest_or_verdict(host, monkeypatch):
    from util import db_helpers

    monkeypatch.setattr(measure, "DATAOPS_CLIENTS", (1, 2))
    monkeypatch.setattr(measure, "DATAOPS_CALLS", 2)
    monkeypatch.setattr(measure, "DATAOPS_WARMUP", 1)
    monkeypatch.setattr(db_helpers, "_set_search_path", lambda conn: None)
    monkeypatch.setattr(db_helpers, "_get_primary_key_columns", lambda conn, table: [("i_id", 1)])
    monkeypatch.setattr(db_helpers, "get_foreign_key_columns", lambda conn, table: [])
    monkeypatch.setattr(db_helpers, "get_all_columns", lambda conn, table: ["i_id", "i_im_id", "i_name", "i_price", "i_data"])
    monkeypatch.setattr(db_helpers, "get_column_types", lambda conn, table: {
        "i_id": "integer", "i_im_id": "integer", "i_name": "character varying", "i_price": "numeric", "i_data": "character varying",
    })

    measure.run_dataops(host.run("prod"))

    [record] = host.records("dataops").values()
    assert (record["suite"], record["phase"], record["system"], record["exit_code"], record["timed_out"]) == (
        "dataops-1", "prod", "Fake DB", 0, False)
    assert "outcome" not in record
    assert not [key for key in keys_of(record) if "sha" in key.lower() or "digest" in key or "hash" in key]
    assert record["cleanup"]["status"] == "verified" and record["server"] == {"started_here": True, "stop": "stopped"}
    assert record["workload"] == {
        "dataset": "db_setup/ch_benchmark_seed.sql", "table": "item",
        "operations": ["point_read", "range_read", "point_update", "range_update"],
        "clients": [1, 2], "range_size": 100, "calls_per_client": 2, "warmup_calls_per_client": 1,
    }
    assert [point["id"] for point in record["points"]] == [
        f"{op}:clients={c}" for op in ("point_read", "range_read", "point_update", "range_update") for c in (1, 2)
    ]
    assert all(point["successful"] == point["intended"] and point["failed"] == 0 for point in record["points"])
    assert [action for action, _, _ in host.helpers] == ["version", "dataops", "cleanup"]
    assert host.connector.databases == set()
    parsed = measure.parse_args(["--system", "dolt", "--phase", "prod", "--lane", "dataops",
                                 "--output", "board", "--machine", "host-1"])
    assert (parsed.lane, parsed.scales) == ("dataops", [])


def test_smoke_runs_the_verb_grid_once_and_no_agent_workflow(host, monkeypatch, capsys):
    monkeypatch.setattr(measure, "load", lambda key: host.system)
    monkeypatch.setattr(measure, "committed_source", lambda: SOURCE)

    code = measure.main(["--system", "dolt", "--phase", "alpha", "--lane", "micro", "--smoke",
                         "--output", str(host.board), "--machine", "host-1"])

    assert code == 0 and "=== [micro:smoke:W=1] dolt (machine=host-1) ===" in capsys.readouterr().out
    [record] = host.records("verbs").values()
    assert (record["reps"], record["warmup"], record["base"]) == (1, 0, SMOKE_BASE)
    assert host.records("macro") == {} and [action for action, _, _ in host.helpers] == ["version", "micro", "cleanup"]


def test_uncommitted_sources_are_refused_before_anything_runs(host, monkeypatch, capsys):
    host.tree = (COMMIT, "?? dblib/systems/new_db/")
    monkeypatch.setattr(measure, "load", lambda key: host.system)

    code = measure.main(["--system", "dolt", "--phase", "alpha", "--lane", "all", "--output", str(host.board),
                         "--machine", "host-1"])

    assert code == 1 and "uncommitted changes" in capsys.readouterr().err
    assert host.scripts == [] and host.helpers == [] and not host.board.exists()


def test_exit_status_tells_a_clean_run_from_a_failed_and_an_interrupted_one(monkeypatch):
    argv = ["--system", "dolt", "--phase", "alpha", "--lane", "macro", "--output", "board", "--machine", "host-1"]
    outcomes = iter([None, measure.MeasureError("the server did not stop"), KeyboardInterrupt()])

    def step(args):
        if (outcome := next(outcomes)) is not None:
            raise outcome

    monkeypatch.setattr(measure, "measure", step)

    assert [measure.main(argv) for _ in range(3)] == [0, 1, 130]


def test_origin_url_never_carries_credentials(monkeypatch):
    monkeypatch.setattr(measure, "tree_state", lambda: (COMMIT, ""))
    monkeypatch.setattr(measure, "git", lambda *args: "https://x-access-token:ghs_secret@github.com/org/repo.git")

    assert measure.committed_source() == measure.Source(COMMIT, "https://github.com/org/repo.git")


def test_helpers_and_scripts_receive_only_the_allowlisted_environment(monkeypatch, tmp_path):
    for name, value in {"DOLT_DATA_DIR": "/data/dolt", "PGSQL_DATA_DIR": "/data/pg", "DBFORK_NATIVE_ONLY": "1",
                        "AWS_SECRET_ACCESS_KEY": "secret", "GITHUB_TOKEN": "secret", "UPLOAD_URL": "https://s3/x",
                        "DBFORK_STATE_DIR": str(tmp_path)}.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("PGCONNECT_TIMEOUT", raising=False)

    system = measure.load("dolt")

    assert system.state_dir == tmp_path and system.meta["system"] == "Doltgres"
    assert {name: system.env.get(name) for name in ("DOLT_DATA_DIR", "PGSQL_DATA_DIR", "DBFORK_STATE_DIR", "PYTHON",
                                                    "PGCONNECT_TIMEOUT")} == {
        "DOLT_DATA_DIR": "/data/dolt", "PGSQL_DATA_DIR": "/data/pg", "DBFORK_STATE_DIR": str(tmp_path),
        "PYTHON": sys.executable, "PGCONNECT_TIMEOUT": "10"}
    assert not {"AWS_SECRET_ACCESS_KEY", "GITHUB_TOKEN", "UPLOAD_URL", "DBFORK_NATIVE_ONLY"} & system.env.keys()


HELPER_THAT_EXITS = """
import sys
print("lost postgres://admin:hunter2@db.internal/bench", *sys.argv[1:4])
sys.exit(3)
"""
HELPER_THAT_HANGS = """
import os, subprocess, sys, time
from pathlib import Path
helper = subprocess.Popen(["sleep", "60"])
Path(os.environ["PID_FILE"]).write_text(str(helper.pid))
print("started", flush=True)
time.sleep(60)
"""


def test_helper_runs_in_a_process_of_its_own_and_its_log_is_scrubbed(tmp_path, monkeypatch):
    helper = tmp_path / "helper.py"
    helper.write_text(HELPER_THAT_EXITS)
    monkeypatch.setattr(measure, "CHILD", helper)

    assert measure.run_bounded(["version", "--system", "fake_db"], dict(os.environ), 30) == (
        3, False, "lost postgres://admin:hunter2@db.internal/bench version --system fake_db\n")
    assert measure.run_child(["macro", "--system", "fake_db"], tmp_path, dict(os.environ), 30) == (3, False)
    assert (tmp_path / "child.log").read_text() == "lost postgres://admin:***@db.internal/bench macro --system fake_db\n"
    assert measure.log_tail(tmp_path) == "lost postgres://admin:***@db.internal/bench macro --system fake_db"


def test_helper_past_its_limit_is_ended_with_every_process_it_started(tmp_path, monkeypatch):
    helper = tmp_path / "helper.py"
    helper.write_text(HELPER_THAT_HANGS)
    monkeypatch.setattr(measure, "CHILD", helper)
    pid_file = tmp_path / "helper.pid"

    exit_code, timed_out, output = measure.run_bounded(["cleanup"], os.environ | {"PID_FILE": str(pid_file)}, 2)

    assert timed_out and exit_code < 0 and output == "started\n"
    with pytest.raises(ProcessLookupError):      # the process that the helper started is gone too
        os.kill(int(pid_file.read_text()), 0)


def test_version_and_cleanup_helpers_call_the_connector(host, capsys):
    host.connector.databases = {"bb_12345678", "bb_stuck000"}
    host.connector.undeletable = {"bb_stuck000"}

    assert measure_child.main(["version", "--system", "fake_db"]) == 0
    assert capsys.readouterr().out == "server-version: FakeDB 1.0\n"
    assert measure_child.main(["cleanup", "--system", "fake_db", "--database", "bb_12345678"]) == 0
    assert measure_child.main(["cleanup", "--system", "fake_db", "--database", "bb_stuck000"]) == measure_child.STILL_EXISTS
    assert host.connector.databases == {"bb_stuck000"}


def test_lifecycle_runs_a_packaged_script_in_its_own_session(tmp_path, monkeypatch):
    package = tmp_path / "fake_db"
    package.mkdir()
    (package / "start").write_text('echo "$FAKE_PORT $(ps -o pgid= -p $$)" > "$DBFORK_STATE_DIR/started"\n')
    (package / "check").write_text("exit 1\n")
    (package / "stop").write_text("sleep 30\n")
    monkeypatch.setattr(measure, "system_dir", lambda key: package)
    system = measure.System("fake_db", META, FakeConnector(state_dir=tmp_path), {})
    env = {"PATH": os.environ["PATH"], "DBFORK_STATE_DIR": str(tmp_path), "FAKE_PORT": "4321"}

    assert measure.lifecycle(system, "install", env) is True       # a system without the script has nothing to install
    assert measure.lifecycle(system, "start", env) is True
    assert measure.lifecycle(system, "check", env) is False
    assert measure.lifecycle(system, "stop", env, timeout_sec=0.2) is False   # a script past its limit failed

    port, group = (tmp_path / "started").read_text().split()
    # A signal sent to this process group must not reach the server before the run's database is deleted.
    assert port == "4321" and int(group) != os.getpgrp()
