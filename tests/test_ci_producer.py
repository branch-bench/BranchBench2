"""The benchmark producer plans, launches, finalizes and cleans up without a real AWS call."""

from __future__ import annotations

import importlib.util
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("ci_producer", ROOT / "scripts" / "ci" / "producer.py")
producer = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = producer
SPEC.loader.exec_module(producer)

sys.path.insert(0, str(ROOT / "scripts" / "ci"))
import measure  # noqa: E402

GRID = producer.load_grid(ROOT)
SHA = "a" * 40
RUN = producer.Run(bucket="results", run_id="77", attempt="1", sha=SHA, repository="branch-bench/BranchBench2",
                   project="Lab_Project", owner="ab1234", instance_profile="bb-worker")
MERGED = [{"number": 34, "merged_at": "2026-11-29T00:00:00Z", "base": {"ref": "main"}, "merge_commit_sha": SHA}]
RECORDS = ["dolt/macro/20261129/bb_0a1b2c3d.json", "dolt/macro/20261129/campaign_0a1b2c3d.json",
           "dolt/verbs/20261129/bb_4e5f6a7b.json"]


def make_system(root: Path, key: str, *, hosted: str = "no", connector: bool = True, request: object = None,
                server: bool = True) -> None:
    package = root / "dblib" / "systems" / key
    package.mkdir(parents=True)
    meta = {"system": key.title(), "proprietary": "no", "hosted": hosted, "tuned": "no", "tags": ["Go"],
            "requirements": "none", "credentials": []}
    if server and hosted == "no":
        meta["server"] = {"image": f"example/{key}:1"}
    (package / "system.json").write_text(json.dumps(meta))
    if connector:
        (package / "connector.py").write_text("")
    if request is not None:
        (package / "benchmark.json").write_text(json.dumps(request))


def option(args: tuple[str, ...], name: str) -> str:
    return args[args.index(name) + 1]


def never_asked() -> list:
    raise AssertionError("GitHub must not be asked")


class FakeAws:
    """Answers the AWS CLI calls of the producer from memory and records them."""

    def __init__(self, objects: dict | None = None, alive: list[list[str] | None] | None = None,
                 failing: tuple = ()) -> None:
        self.objects = dict(objects or {})
        self.alive = list(alive or [[]])
        self.failing = failing
        self.calls: list[tuple[str, ...]] = []
        self.user_data: dict[str, str] = {}

    def __call__(self, *args: str):
        self.calls.append(args)
        match args[:2]:
            case ("s3api", "list-objects-v2"):
                return [key for key in sorted(self.objects) if key.startswith(option(args, "--prefix"))] or None
            case ("s3", "cp"):
                return self.objects[args[2].split("/", 3)[3]]
            case ("s3api", "put-object"):
                assert option(args, "--if-none-match") == "*"
                assert option(args, "--key") not in self.objects
                self.objects[option(args, "--key")] = json.loads(Path(option(args, "--body")).read_text())
                return {"ETag": "etag"}
            case ("ssm", "get-parameter"):
                return "ami-0123456789abcdef0"
            case ("ec2", "run-instances"):
                tags = {tag["Key"]: tag["Value"] for tag in json.loads(option(args, "--tag-specifications"))[0]["Tags"]}
                if tags["System"] in self.failing:
                    raise subprocess.CalledProcessError(254, "aws")
                self.user_data[tags["System"]] = Path(option(args, "--user-data").removeprefix("file://")).read_text()
                return f"i-{tags['System']}"
            case ("ec2", "describe-instances"):
                answer = self.alive.pop(0) if len(self.alive) > 1 else self.alive[0]
                if answer is None:
                    raise subprocess.CalledProcessError(255, "aws")
                return answer
            case ("ec2", "terminate-instances"):
                return {}
        raise AssertionError(f"unexpected AWS call: {args}")

    def commands(self, *command: str) -> list[tuple[str, ...]]:
        return [call for call in self.calls if call[:2] == command]


def upload(system: str = "dolt", attempt: str = "1", exit_code: int | None = 0, records: tuple = tuple(RECORDS)) -> dict:
    prefix = f"runs/77/{attempt}/{system}/"
    objects = {prefix + name: {} for name in records}
    objects[prefix + "worker.log"] = {}
    if exit_code is not None:
        objects[prefix + "worker.json"] = {"exit_code": exit_code}
    return objects


# --- plan -------------------------------------------------------------------


def test_the_merge_of_a_pull_request_runs_each_changed_self_hosted_system_with_alpha_defaults(tmp_path: Path) -> None:
    for key in ("dolt", "seekdb", "untouched"):
        make_system(tmp_path, key)
    paths = ["dblib/systems/dolt/adapter.py", "dblib/systems/seekdb/system.json", "tests/test_x.py"]
    jobs = producer.plan_push(paths, SHA, lambda: MERGED, tmp_path, GRID)
    assert jobs == [
        producer.Job(system="dolt", phase="alpha", lane="all", hardware_profile="alpha"),
        producer.Job(system="seekdb", phase="alpha", lane="all", hardware_profile="alpha"),
    ]
    assert producer.load_plan(json.dumps([producer.asdict(job) for job in jobs])) == jobs


@pytest.mark.parametrize("pulls", [
    [],
    [{**MERGED[0], "merge_commit_sha": "b" * 40}],
    [{**MERGED[0], "merged_at": None}],
    [{**MERGED[0], "base": {"ref": "release"}}],
])
def test_a_direct_push_to_main_starts_nothing(tmp_path: Path, pulls: list) -> None:
    make_system(tmp_path, "dolt", request={"phase": "prod"})
    asked, pauses = [], []
    jobs = producer.plan_push(["dblib/systems/dolt/adapter.py", "dblib/systems/dolt/benchmark.json"], SHA,
                              lambda: asked.append(1) or pulls, tmp_path, GRID, sleep=pauses.append)
    assert jobs == []
    assert len(asked) == 3 and pauses == [10, 10]


def test_documentation_and_shared_code_start_nothing_and_ask_github_nothing(tmp_path: Path) -> None:
    make_system(tmp_path, "dolt", request={"phase": "prod"})
    paths = ["README.md", "dblib/systems/dolt/README.md", "dblib/systems/__init__.py", "dblib/util.py",
             "microbench/verbs/grid.py", "scripts/ci/producer.py", ".github/workflows/run-benchmarks.yml"]
    assert producer.plan_push(paths, SHA, never_asked, tmp_path, GRID) == []


def test_hosted_and_engine_only_packages_are_skipped(tmp_path: Path) -> None:
    make_system(tmp_path, "neon", hosted="yes")
    make_system(tmp_path, "tiger", connector=False)
    make_system(tmp_path, "byhand", server=False)      # self-hosted, but no container for a worker to start
    (tmp_path / "dblib" / "systems" / "bauplan").mkdir()
    paths = [f"dblib/systems/{key}/adapter.py" for key in ("neon", "tiger", "byhand", "bauplan", "removed")]
    assert producer.plan_push(paths, SHA, never_asked, tmp_path, GRID) == []
    assert producer.self_hosted(ROOT, "dolt") and not producer.self_hosted(ROOT, "neon")
    assert not producer.self_hosted(ROOT, "bauplan")


def test_a_request_file_applies_only_to_the_merge_that_changes_it(tmp_path: Path) -> None:
    make_system(tmp_path, "dolt", request={"phase": "prod", "lane": "micro", "scales": [1, 2]})
    changed = producer.plan_push(["dblib/systems/dolt/benchmark.json"], SHA, lambda: MERGED, tmp_path, GRID)
    assert changed == [producer.Job(system="dolt", phase="prod", lane="micro", hardware_profile="prod", scales=(1, 2))]
    later = producer.plan_push(["dblib/systems/dolt/adapter.py"], SHA, lambda: MERGED, tmp_path, GRID)
    assert later == [producer.Job(system="dolt", phase="alpha", lane="all", hardware_profile="alpha")]


def test_a_request_file_names_a_hardware_row_and_cannot_set_machine_fields(tmp_path: Path) -> None:
    make_system(tmp_path, "dolt", request={"phase": "alpha", "hardware_profile": "prod"})
    paths = ["dblib/systems/dolt/benchmark.json"]
    [job] = producer.plan_push(paths, SHA, lambda: MERGED, tmp_path, GRID)
    assert (job.phase, job.hardware_profile, job.machine) == ("alpha", "prod", "aws-alpha-c8i.4xlarge-us-east-1")
    for request in (
        {"instance_type": "x8g.48xlarge"}, {"data_gb": 9000}, {"verbs": ["merge"]}, {"macro_mode": "both"},
        {"phase": "beta"}, {"lane": "nano"}, {"hardware_profile": "huge"}, {"hardware_profile": ["prod"]},
        {"scales": [3]}, {"scales": [1, 1]}, {"scales": "1,2"}, {"scales": [True]},
        {"lane": "macro", "scales": [1]}, ["prod"],
    ):
        (tmp_path / paths[0]).write_text(json.dumps(request))
        with pytest.raises(producer.RequestError):
            producer.plan_push(paths, SHA, lambda: MERGED, tmp_path, GRID)


def manual(**inputs: str) -> dict[str, str]:
    return {"systems": "dolt", "phase": "alpha", "lane": "all", "scales": "", "hardware_profile": "", "verbs": "",
            "axes": "", "macro_mode": "auto", **inputs}


def test_a_manual_run_names_systems_and_selectors(tmp_path: Path) -> None:
    for key in ("dolt", "seekdb"):
        make_system(tmp_path, key, request={"phase": "alpha"})
    jobs = producer.plan_manual(manual(systems="seekdb, dolt,seekdb", phase="prod", lane="micro", scales="1,2",
                                       axes="scale,merge:conflict", verbs="merge"), tmp_path, GRID)
    assert jobs == [
        producer.Job(system=key, phase="prod", lane="micro", hardware_profile="prod", scales=(1, 2),
                     verbs=("merge",), axes=("scale", "merge:conflict"))
        for key in ("seekdb", "dolt")
    ]
    [macro] = producer.plan_manual(manual(lane="macro", macro_mode="native-only", hardware_profile="prod"), tmp_path, GRID)
    assert (macro.phase, macro.hardware_profile, macro.macro_mode) == ("alpha", "prod", "native-only")


@pytest.mark.parametrize("inputs", [
    {"systems": ""}, {"systems": "neon"}, {"systems": "missing"}, {"systems": "../dolt"}, {"systems": "dolt;id"},
    {"scales": "3"}, {"scales": "one"}, {"verbs": "explode"}, {"axes": "nothing"}, {"hardware_profile": "huge"},
    {"lane": "micro", "macro_mode": "both"}, {"phase": ""},
])
def test_a_manual_run_rejects_a_bad_request_before_any_launch(tmp_path: Path, inputs: dict) -> None:
    make_system(tmp_path, "dolt")
    make_system(tmp_path, "neon", hosted="yes")
    with pytest.raises(producer.RequestError):
        producer.plan_manual(manual(**inputs), tmp_path, GRID)


def test_a_scale_that_the_request_names_must_have_a_grid_point(tmp_path: Path) -> None:
    make_system(tmp_path, "dolt")
    for inputs, scales in (
        ({"phase": "prod", "scales": "1,2", "axes": "rows"}, "W=[2]"),
        ({"phase": "prod", "scales": "4", "axes": "merge:conflict"}, "W=[4]"),
        ({"phase": "alpha", "scales": "1", "verbs": "branch", "axes": "rows"}, "W=[1]"),
        ({"phase": "alpha", "verbs": "branch", "axes": "rows"}, "W=[1]"),
        ({"phase": "prod", "lane": "micro", "verbs": "commit", "axes": "live"}, "W=[1, 2, 4, 8]"),
    ):
        with pytest.raises(producer.RequestError, match=re.escape(f"select no grid point at {scales}")):
            producer.plan_manual(manual(**inputs), tmp_path, GRID)
        refused = producer.Job("dolt", inputs["phase"], inputs.get("lane", "all"), inputs["phase"],
                               scales=tuple(map(int, producer._names(inputs.get("scales", "")))),
                               verbs=tuple(producer._names(inputs.get("verbs", ""))),
                               axes=tuple(producer._names(inputs["axes"])))
        with pytest.raises(SystemExit) as stopped:
            measure.parse_args(producer.measure_args(refused))
        assert stopped.value.code == 2

    (tmp_path / "dblib/systems/dolt/benchmark.json").write_text(json.dumps({"phase": "prod", "scales": [2, 8]}))
    [job] = producer.plan_push(["dblib/systems/dolt/benchmark.json"], SHA, lambda: MERGED, tmp_path, GRID)
    assert job.scales == (2, 8)


def test_default_scales_without_a_grid_point_are_left_out(tmp_path: Path) -> None:
    make_system(tmp_path, "dolt")
    for inputs, scales, measured in (
        ({"phase": "prod", "axes": "rows"}, (1,), [1]),
        ({"phase": "prod", "axes": "merge:conflict", "verbs": "merge"}, (1,), [1]),
        ({"phase": "prod", "axes": "rows,branch:scale"}, (), [1, 2, 4, 8]),
        ({"phase": "prod", "verbs": "merge"}, (), [1, 2, 4, 8]),
        ({"phase": "prod"}, (), [1, 2, 4, 8]),
        ({"phase": "alpha", "verbs": "merge"}, (), [1]),
        ({"phase": "alpha", "axes": "rows"}, (), [1]),
        ({"phase": "alpha", "scales": "2,8"}, (2, 8), [2, 8]),
    ):
        [job] = producer.plan_manual(manual(**inputs), tmp_path, GRID)
        assert job.scales == scales, inputs
        accepted = measure.parse_args(producer.measure_args(job))
        assert accepted.scales == measured, inputs
        assert all(GRID.points_for_run(scale, accepted.verbs, accepted.axes) for scale in measured)


def test_the_phase_defaults_are_those_of_the_entry_point() -> None:
    assert producer.MICRO_DEFAULTS == {name: (phase.scales, phase.axes) for name, phase in measure.PHASES.items()}
    assert set(producer.DEADLINE_MIN) == set(producer.HARDWARE) == set(measure.PHASES) == set(producer.PHASES)


# --- a plan without the AWS configuration -------------------------------------

BOTH_VARIABLES = {"BENCHMARK_ROLE_ARN": "arn:aws:iam::123456789012:role/bb-benchmark", "WORKER_INSTANCE_PROFILE": "bb-worker"}
MANUAL_PLAN = ["plan", "--event", "workflow_dispatch", "--systems", "dolt", "--phase", "prod", "--lane", "micro",
               "--scales", "1,2", "--macro-mode", "auto"]


def run_plan(argv: list[str], variables: dict[str, str], summary: Path, monkeypatch: pytest.MonkeyPatch,
             capsys: pytest.CaptureFixture) -> tuple[dict[str, str], str]:
    """Run the plan command as the plan job does. Return its step outputs and its log."""
    for name in producer.AWS_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    for name, value in {"GITHUB_STEP_SUMMARY": str(summary), **variables}.items():
        monkeypatch.setenv(name, value)
    assert producer.main(argv) == 0
    captured = capsys.readouterr()
    return dict(line.split("=", 1) for line in captured.out.splitlines()), captured.err


@pytest.mark.parametrize("variables", [
    {},
    {"BENCHMARK_ROLE_ARN": BOTH_VARIABLES["BENCHMARK_ROLE_ARN"]},
    {"WORKER_INSTANCE_PROFILE": "bb-worker"},
    {"BENCHMARK_ROLE_ARN": "", "WORKER_INSTANCE_PROFILE": "bb-worker"},      # GitHub passes an unset variable as empty
])
def test_a_plan_without_an_aws_variable_starts_no_worker_and_names_the_manual_procedure(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture, variables: dict) -> None:
    summary = tmp_path / "summary.md"
    output, log = run_plan(MANUAL_PLAN, variables, summary, monkeypatch, capsys)

    # The plan is whole. Only the gate of the AWS jobs is closed.
    assert producer.load_plan(output["jobs"]) == [
        producer.Job(system="dolt", phase="prod", lane="micro", hardware_profile="prod", scales=(1, 2))]
    assert output["start_workers"] == "false"
    unset = [name for name in producer.AWS_VARIABLES if not variables.get(name)]
    page = summary.read_text()
    assert page.startswith("### No EC2 worker launched\n")
    assert [name for name in producer.AWS_VARIABLES if f"`{name}`" in page] == unset
    assert "started no EC2 worker and measured nothing" in page and "no automatic Mac fallback" in page
    # The manual procedure is the private one of the maintainers. The summary repeats no part of the plan.
    assert ("(https://github.com/branch-bench/BranchBench2-Leaderboard/blob/main/DEPLOYMENT.md"
            "#manual-mac-submission-while-lab-iam-is-pending)") in page
    assert "`uv run --frozen python -m leaderboard.submit alpha --dry-run`" in page and "`prod`" in page
    assert "dolt" not in page and "measure.py" not in page
    assert f"::warning::No EC2 worker starts, because {', '.join(unset)} is not set." in log


def test_a_plan_with_both_aws_variables_starts_workers_and_writes_no_notice(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture) -> None:
    summary = tmp_path / "summary.md"
    output, log = run_plan(MANUAL_PLAN, BOTH_VARIABLES, summary, monkeypatch, capsys)
    assert output["start_workers"] == "true" and len(producer.load_plan(output["jobs"])) == 1
    assert not summary.exists() and "::warning::" not in log


@pytest.mark.parametrize("variables", [{}, BOTH_VARIABLES])
def test_an_empty_plan_starts_no_worker_and_reports_no_missing_variable(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture, variables: dict) -> None:
    monkeypatch.setattr(producer, "changed_paths", lambda before, after, root: ["README.md", "scripts/ci/producer.py"])
    summary = tmp_path / "summary.md"
    push = ["plan", "--event", "push", "--before", "b" * 40, "--after", SHA]
    output, log = run_plan(push, variables, summary, monkeypatch, capsys)
    assert output == {"jobs": "[]", "start_workers": "false"}
    assert not summary.exists() and "::warning::" not in log


# --- launch -----------------------------------------------------------------


def test_measure_arguments_follow_the_entry_point_contract() -> None:
    default = producer.Job(system="dolt", phase="alpha", lane="all", hardware_profile="alpha")
    assert producer.measure_args(default) == [
        "--system", "dolt", "--phase", "alpha", "--lane", "all", "--output", "/home/ubuntu/board",
        "--machine", "aws-alpha-t3a.xlarge-us-east-1",
    ]
    selected = producer.Job(system="dolt", phase="prod", lane="all", hardware_profile="prod", scales=(1, 2),
                            verbs=("merge",), axes=("scale",), macro_mode="both")
    assert producer.measure_args(selected)[8:] == [
        "--machine", "aws-prod-c8i.4xlarge-us-east-1", "--scales", "1,2", "--axes", "scale", "--verbs", "merge",
        "--macro-mode", "both",
    ]


def test_user_data_gives_the_worker_script_its_request() -> None:
    job = producer.Job(system="dolt", phase="prod", lane="micro", hardware_profile="prod", axes=("merge:conflict",))
    text = producer.user_data(RUN, job)
    header, script = text.split(producer.WORKER_SCRIPT.read_text(), 1)[0], producer.WORKER_SCRIPT.read_text()
    assert text == header + script and len(text.encode()) < 16384
    show = 'printf "%s\\n" "$REPOSITORY" "$SHA" "$BUCKET" "$PREFIX" "$SYSTEM" "$DEADLINE_MIN" "${MEASURE_ARGS[@]}"'
    printed = subprocess.run(["bash", "-c", header + show], check=True, capture_output=True, text=True).stdout
    assert printed.splitlines() == ["branch-bench/BranchBench2", SHA, "results", "runs/77/1/dolt/", "dolt", "600",
                                    *producer.measure_args(job)]
    subprocess.run(["bash", "-n"], input=text, check=True, text=True)
    # The records go up before worker.json, and no object is ever replaced.
    assert script.index("find \"$BOARD/$SYSTEM/$lane\"") < script.index("put worker.json")
    assert "--if-none-match '*'" in script and "s3 cp" not in script and "s3 sync" not in script


def test_a_worker_gets_the_paper_disks_the_ownership_tags_and_no_key_or_inbound_rule() -> None:
    job = producer.Job(system="dolt_mysql", phase="prod", lane="all", hardware_profile="prod")
    args = tuple(producer.instance_request(RUN, job, "ami-1", "/tmp/user-data.sh"))
    assert (option(args, "--instance-type"), option(args, "--image-id")) == ("c8i.4xlarge", "ami-1")
    assert option(args, "--instance-initiated-shutdown-behavior") == "terminate"
    assert option(args, "--iam-instance-profile") == "Name=bb-worker"
    volume = {"VolumeType": "gp3", "DeleteOnTermination": True, "Encrypted": True}
    assert json.loads(option(args, "--block-device-mappings")) == [
        {"DeviceName": "/dev/sda1", "Ebs": {**volume, "VolumeSize": 64}},
        {"DeviceName": "/dev/sdf", "Ebs": {**volume, "VolumeSize": 500}},
    ]
    specifications = json.loads(option(args, "--tag-specifications"))
    assert [item["ResourceType"] for item in specifications] == ["instance", "volume", "network-interface"]
    assert {tag["Key"]: tag["Value"] for tag in specifications[0]["Tags"]} == {
        "project": "Lab_Project", "billing-tag1": "ab1234", "Project": "BranchBenchLeaderboard", "Phase": "prod",
        "Stack": "gh-77-1", "System": "dolt_mysql", "Name": "lab-project-ab1234-gh-77-1-dolt-mysql-worker",
    }
    assert not {"--key-name", "--security-group-ids", "--credit-specification"} & set(args)
    alpha = producer.instance_request(RUN, producer.Job("dolt", "alpha", "all", "alpha"), "ami-1", "/tmp/u.sh")
    assert option(tuple(alpha), "--credit-specification") == "CpuCredits=standard"
    assert json.loads(option(tuple(alpha), "--block-device-mappings"))[1]["Ebs"]["VolumeSize"] == 64


def test_launch_skips_a_completed_system_and_starts_the_others_when_one_fails() -> None:
    aws = FakeAws({"completed/77/1/dolt.json": {}, "completed/770/1/seekdb.json": {}}, failing=("matrixone",))
    plan = [producer.Job(key, "alpha", "all", "alpha") for key in ("dolt", "matrixone", "seekdb")]
    rerun = producer.Run(**{**producer.asdict(RUN), "attempt": "2"})
    assert producer.launch(aws, rerun, plan) == ["matrixone"]
    assert set(aws.user_data) == {"seekdb"}
    assert "PREFIX=runs/77/2/seekdb/" in aws.user_data["seekdb"]


# --- wait, finish, cleanup --------------------------------------------------


def test_wait_returns_when_no_worker_is_alive_or_at_the_deadline() -> None:
    naps: list[float] = []
    aws = FakeAws(alive=[["i-1", "i-2"], ["i-2"], []])
    producer.wait(aws, RUN, 330, sleep=naps.append, clock=lambda: 0.0)
    assert naps == [60, 60]
    assert "Name=instance-state-name,Values=pending,running" in aws.calls[0]

    ticks = iter(range(0, 10_000, 100))
    naps.clear()
    producer.wait(FakeAws(alive=[["i-1"]]), RUN, 5, sleep=naps.append, clock=lambda: next(ticks))
    assert naps == [60, 60]


def test_wait_repeats_a_failed_query_and_fails_only_when_the_last_one_failed() -> None:
    naps: list[float] = []
    recovered = FakeAws(alive=[None, None, ["i-1"], None, []])
    producer.wait(recovered, RUN, 330, sleep=naps.append, clock=lambda: 0.0)
    assert naps == [60, 60, 60, 60] and len(recovered.commands("ec2", "describe-instances")) == 5

    ticks = iter(range(0, 10_000, 100))
    still_alive = FakeAws(alive=[None, ["i-1"]])
    producer.wait(still_alive, RUN, 5, sleep=naps.append, clock=lambda: next(ticks))

    for answers in ([None], [["i-1"], ["i-1"], None]):
        ticks = iter(range(0, 10_000, 100))
        naps.clear()
        with pytest.raises(producer.ProducerError, match="the state of the workers is unknown"):
            producer.wait(FakeAws(alive=answers), RUN, 5, sleep=naps.append, clock=lambda: next(ticks))
        assert naps == [60, 60]


def test_finish_writes_the_marker_after_a_complete_successful_upload(tmp_path: Path) -> None:
    make_system(tmp_path, "dolt")
    aws = FakeAws(upload())
    job = producer.Job(system="dolt", phase="prod", lane="all", hardware_profile="prod")
    assert producer.finish(aws, RUN, [job], tmp_path) == []
    assert aws.objects["completed/77/1/dolt.json"] == {
        "phase": "prod", "system": "dolt", "engine_sha": SHA, "files": RECORDS,
        "meta": json.loads((tmp_path / "dblib/systems/dolt/system.json").read_text()),
    }
    assert aws.calls[-1][:2] == ("s3api", "put-object")

    assert producer.finish(aws, RUN, [job], tmp_path) == []
    assert len(aws.commands("s3api", "put-object")) == 1


@pytest.mark.parametrize("objects", [
    {},
    upload(exit_code=None),
    upload(exit_code=1),
    upload(exit_code=130),
    upload(records=()),
    upload(records=(*RECORDS, "dolt/macro/20261129/notes.txt")),
    upload(records=(*RECORDS, "seekdb/macro/20261129/bb_0a1b2c3d.json")),
    upload(records=(*RECORDS, "dolt/macro/../../../completed/77/1/bb_0a1b2c3d.json")),
    upload(records=(*RECORDS, "dolt/verbs/20261129/campaign_0a1b2c3d.json")),
])
def test_finish_writes_no_marker_for_an_incomplete_failed_or_unexpected_upload(tmp_path: Path, objects: dict) -> None:
    make_system(tmp_path, "dolt")
    aws = FakeAws(objects)
    job = producer.Job(system="dolt", phase="alpha", lane="all", hardware_profile="alpha")
    assert producer.finish(aws, RUN, [job], tmp_path) == ["dolt"]
    assert not aws.commands("s3api", "put-object")


def test_a_rerun_of_finish_alone_uses_the_attempt_of_the_launch(tmp_path: Path) -> None:
    make_system(tmp_path, "dolt")
    run = producer.Run.from_env({
        "RESULTS_BUCKET": "results", "GITHUB_RUN_ID": "77", "GITHUB_RUN_ATTEMPT": "2", "LAUNCH_ATTEMPT": "1",
        "GITHUB_SHA": SHA, "GITHUB_REPOSITORY": "branch-bench/BranchBench2", "DAPLAB_PROJECT": "Lab_Project",
        "DAPLAB_OWNER": "ab1234", "WORKER_INSTANCE_PROFILE": "bb-worker",
    })
    aws = FakeAws(upload(attempt="1"), alive=[["i-1"]])
    assert producer.finish(aws, run, [producer.Job("dolt", "alpha", "all", "alpha")], tmp_path) == []
    assert "completed/77/1/dolt.json" in aws.objects and "completed/77/2/dolt.json" not in aws.objects
    producer.cleanup(aws, run)
    assert "Name=tag:Stack,Values=gh-77-1" in aws.commands("ec2", "describe-instances")[0]

    with pytest.raises(producer.ProducerError, match="LAUNCH_ATTEMPT, RESULTS_BUCKET"):
        producer.Run.from_env({"GITHUB_RUN_ID": "77"})


def test_cleanup_terminates_only_the_workers_of_this_stack_and_owner() -> None:
    aws = FakeAws(alive=[["i-1", "i-2"]])
    producer.cleanup(aws, RUN)
    [described] = aws.commands("ec2", "describe-instances")
    assert {"Name=tag:Stack,Values=gh-77-1", "Name=tag:billing-tag1,Values=ab1234",
            "Name=tag:Project,Values=BranchBenchLeaderboard",
            "Name=instance-state-name,Values=pending,running,stopping,stopped"} <= set(described)
    assert aws.commands("ec2", "terminate-instances") == [("ec2", "terminate-instances", "--instance-ids", "i-1", "i-2")]

    idle = FakeAws()
    producer.cleanup(idle, RUN)
    assert not idle.commands("ec2", "terminate-instances")


# --- workflow ---------------------------------------------------------------


def workflow_jobs() -> dict[str, str]:
    """The text of each job of the workflow, by job name and in file order."""
    workflow = (ROOT / ".github" / "workflows" / "run-benchmarks.yml").read_text()
    return dict(re.findall(r"\n  ([a-z0-9-]+):\n(.*?)(?=\n  [a-z0-9-]+:\n|\Z)", workflow.split("\njobs:", 1)[1], re.S))


def test_only_the_plan_job_runs_without_the_aws_variables() -> None:
    jobs = workflow_jobs()
    plan = jobs.pop("plan")
    # The plan job decides. It reads both variables, assumes no role and has no token for AWS.
    assert "      start_workers: ${{ steps.plan.outputs.start_workers }}\n" in plan
    assert "          BENCHMARK_ROLE_ARN: ${{ vars.BENCHMARK_ROLE_ARN }}\n" in plan
    assert "\n  WORKER_INSTANCE_PROFILE: ${{ vars.WORKER_INSTANCE_PROFILE }}\n" in (
        ROOT / ".github" / "workflows" / "run-benchmarks.yml").read_text()
    assert "configure-aws-credentials" not in plan and "id-token" not in plan and "needs:" not in plan
    # Every other job reaches AWS, and each one runs only when the plan opened the gate.
    assert list(jobs) == ["launch", "observe-1", "observe-2", "finish"]
    for name, job in jobs.items():
        condition = re.search(r"\n    if: (.*)\n", job).group(1)
        assert "needs.plan.outputs.start_workers == 'true'" in condition and "||" not in condition, name
        assert "configure-aws-credentials" in job, name


def test_the_one_workflow_runs_on_trusted_main_with_short_lived_credentials() -> None:
    workflows = sorted(path.name for path in (ROOT / ".github" / "workflows").iterdir())
    assert workflows == ["run-benchmarks.yml"]
    workflow = (ROOT / ".github" / "workflows" / "run-benchmarks.yml").read_text()
    for forbidden in ("pull_request", "secrets.", "aws-access-key-id", "\n          ref:"):
        assert forbidden not in workflow
    assert "if: github.repository == 'branch-bench/BranchBench2' && github.ref == 'refs/heads/main'" in workflow
    uses = re.findall(r"uses: (\S+)", workflow)
    assert len(uses) == 9 and all(re.fullmatch(r"[\w./-]+@[0-9a-f]{40}", action) for action in uses)
    assert workflow.count("runs-on:") == workflow.count("runs-on: ubuntu-24.04") == 5
    assert workflow.count("timeout-minutes:") == 5
    assert workflow.count("role-to-assume: ${{ vars.BENCHMARK_ROLE_ARN }}") == 4
    assert workflow.count("LAUNCH_ATTEMPT: ${{ needs.launch.outputs.attempt || github.run_attempt }}") == 3


@pytest.mark.parametrize(("observe_1", "observe_2", "cancelled_in_finish", "terminates"), [
    ("success", "success", False, True),      # every worker had its full time
    ("failure", "success", False, False),     # a failed first observer shortened the observation
    ("success", "failure", False, False),
    ("failure", "failure", False, False),
    ("cancelled", "skipped", False, True),    # cancelled during the first observer
    ("skipped", "skipped", False, True),      # cancelled during the launch
    ("success", "cancelled", False, True),    # cancelled during the second observer
    ("failure", "cancelled", False, True),
    ("failure", "skipped", False, True),
    ("failure", "success", True, True),       # cancelled while finish runs
    ("success", "failure", True, True),
])
def test_only_a_cancelled_run_or_two_normal_observations_terminate_workers(
        observe_1: str, observe_2: str, cancelled_in_finish: bool, terminates: bool) -> None:
    workflow = (ROOT / ".github" / "workflows" / "run-benchmarks.yml").read_text()
    jobs = workflow_jobs()
    assert list(jobs) == ["plan", "launch", "observe-1", "observe-2", "finish"]
    planned = "needs.plan.result == 'success' && needs.plan.outputs.start_workers == 'true'"

    # Each observer waits 330 minutes inside a longer job. It runs after a failed job, not after a cancellation.
    for name, needs in (("observe-1", "[plan, launch]"), ("observe-2", "[plan, launch, observe-1]")):
        assert f"needs: {needs}\n    if: ${{{{ !cancelled() && {planned} }}}}\n" in jobs[name]
        assert "timeout-minutes: 350\n" in jobs[name] and "role-duration-seconds: 21600\n" in jobs[name]
        assert "run: python3 scripts/ci/producer.py wait --minutes 330\n" in jobs[name]
    assert 2 * 330 >= max(producer.DEADLINE_MIN.values()) + 45

    # finish publishes after every outcome. Its last step is the only place that terminates.
    finish = jobs["finish"]
    assert f"needs: [plan, launch, observe-1, observe-2]\n    if: ${{{{ always() && {planned} }}}}\n" in finish
    assert workflow.count("producer.py cleanup") == 1 and finish.rstrip().endswith("producer.py cleanup")
    condition = " ".join(finish.rsplit("if: >-\n", 1)[1].split("\n        run:", 1)[0].split())
    assert condition.startswith("${{ always() && (") and condition.endswith(") }}")

    # Evaluate the condition of the workflow file itself for this outcome.
    python = condition.removeprefix("${{").removesuffix("}}")
    python = re.sub(r"contains\(fromJSON\('(\[[^']*\])'\), (needs\.observe-\d\.result)\)", r"(\2 in \1)", python)
    for text, value in (("needs.observe-1.result", repr(observe_1)), ("needs.observe-2.result", repr(observe_2)),
                        ("cancelled()", str(cancelled_in_finish)), ("always()", "True"), ("&&", "and"), ("||", "or")):
        python = python.replace(text, value)
    assert eval(python, {"__builtins__": {}}) is terminates, python


def test_dataops_lane_is_planned_and_uploaded_records_are_accepted() -> None:
    grid = producer.load_grid(ROOT)
    job = producer.resolve_request("dolt", {"phase": "prod", "lane": "dataops"}, grid, producer.MANUAL_FIELDS)
    assert (job.phase, job.lane, job.scales) == ("prod", "dataops", ())
    with pytest.raises(producer.RequestError, match="lane is dataops"):
        producer.resolve_request("dolt", {"phase": "prod", "lane": "dataops", "scales": [1]}, grid, producer.MANUAL_FIELDS)
    with pytest.raises(producer.RequestError, match="lane is dataops"):
        producer.resolve_request("dolt", {"phase": "prod", "lane": "dataops", "macro_mode": "both"}, grid, producer.MANUAL_FIELDS)
    run = producer.Run(bucket="b", run_id="99", attempt="1", sha="a" * 40, repository="org/repo",
                       project="p", owner="o", instance_profile="profile")
    prefix = run.prefix("dolt")
    record_key = f"dolt/dataops/20261201/bb_0a1b2c3d.json"

    def fake_aws(*args: str):
        if args[:2] == ("s3api", "list-objects-v2"):
            return [prefix + "worker.json", prefix + record_key]
        if args[:2] == ("s3", "cp"):
            return {"exit_code": 0}
        raise AssertionError(args)

    assert producer.uploaded_files(fake_aws, run, "dolt") == [record_key]
