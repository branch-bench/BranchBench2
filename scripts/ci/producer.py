"""Run one BranchBench benchmark request on EC2 from GitHub-hosted jobs.

.github/workflows/run-benchmarks.yml calls the subcommands in this order:

    plan     choose the systems and settings of this run (no AWS access)
    launch   start one EC2 worker per system; the worker runs worker.sh
    wait     wait until no worker of this run attempt is alive, or for a time limit
    finish   write the completed marker of each system whose upload is complete
    cleanup  terminate the workers of this run attempt that still exist

State lives only in EC2 tags and in the results bucket, so each subcommand can
run in its own job. The code needs the standard library and the AWS CLI only.

plan also prints start_workers=<true|false>. It is false when the plan is empty,
and when an Actions variable that the AWS jobs need is not set. The workflow
then runs no AWS job. For an unset variable, the run summary says that no
worker started and names the manual procedure of the maintainers.

Bucket layout:

    runs/<run-id>/<attempt>/<system>/<system>/{macro,verbs}/<day>/<record>.json
    runs/<run-id>/<attempt>/<system>/worker.json    written by the worker, after its records
    runs/<run-id>/<attempt>/<system>/worker.log     written by the worker when it stops
    completed/<run-id>/<attempt>/<system>.json      written by `finish`, last
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from types import ModuleType
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
WORKER_SCRIPT = Path(__file__).with_name("worker.sh")
REGION = "us-east-1"
UBUNTU_AMI_PARAMETER = "/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"
# Directory on the worker that receives the records of measure.py.
BOARD = "/home/ubuntu/board"
PROJECT_TAG = "BranchBenchLeaderboard"
PHASES = ("alpha", "prod")
LANES = ("all", "macro", "micro", "dataops")
MACRO_MODES = ("simulation", "native-only", "both")
SYSTEM_KEY_RE = re.compile(r"[a-z][a-z0-9_]*")
# A request file in a system package can set these fields.
REVIEWED_FIELDS = frozenset({"phase", "lane", "scales", "hardware_profile"})
# A manual run can also set these.
MANUAL_FIELDS = REVIEWED_FIELDS | {"verbs", "axes", "macro_mode"}
# The Actions variables without which no hosted job can start a worker.
AWS_VARIABLES = ("BENCHMARK_ROLE_ARN", "WORKER_INSTANCE_PROFILE")
# The procedure that maintainers follow while those variables are not set. It
# is in the private leaderboard repository.
MANUAL_PROCEDURE = ("https://github.com/branch-bench/BranchBench2-Leaderboard/blob/main/DEPLOYMENT.md"
                    "#manual-mac-submission-while-lab-iam-is-pending")

Aws = Callable[..., Any]


@dataclass(frozen=True)
class Hardware:
    instance_type: str
    root_gb: int
    data_gb: int


# Maintainer-owned hardware table. A request names a row. It cannot set the
# fields. The row with the name of a phase is the default of that phase.
HARDWARE = {
    "alpha": Hardware(instance_type="t3a.xlarge", root_gb=64, data_gb=64),
    "prod": Hardware(instance_type="c8i.4xlarge", root_gb=64, data_gb=500),
}
# Minutes after which the worker stops measure.py.
DEADLINE_MIN = {"alpha": 300, "prod": 600}
# The Microbench scales and axes that measure.py runs in each phase when the
# request names none (PHASES in measure.py). No axis means every axis.
MICRO_DEFAULTS = {"alpha": ((1,), ("scale",)), "prod": ((1, 2, 4, 8), ())}


class ProducerError(RuntimeError):
    """The run cannot continue. The message tells the maintainer why."""


class RequestError(ProducerError):
    """A benchmark request names a value that this revision does not accept."""


class IncompleteUploadError(ProducerError):
    """A worker did not leave a complete, successful upload."""


@dataclass(frozen=True)
class Job:
    """One system to measure. An empty selector means the phase default of measure.py."""

    system: str
    phase: str
    lane: str
    hardware_profile: str
    scales: tuple[int, ...] = ()
    verbs: tuple[str, ...] = ()
    axes: tuple[str, ...] = ()
    macro_mode: str = ""

    @property
    def machine(self) -> str:
        return f"aws-{self.phase}-{HARDWARE[self.hardware_profile].instance_type}-{REGION}"


@dataclass(frozen=True)
class Run:
    """The identifiers of this workflow run and the operator configuration.

    `attempt` is the attempt of the launch job. GitHub can rerun a later job
    alone under a new attempt number. That job must still find the workers and
    the uploads of the launch that it follows.
    """

    bucket: str
    run_id: str
    attempt: str
    sha: str
    repository: str
    project: str
    owner: str
    instance_profile: str

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> Run:
        names = {
            "bucket": "RESULTS_BUCKET", "run_id": "GITHUB_RUN_ID", "attempt": "LAUNCH_ATTEMPT",
            "sha": "GITHUB_SHA", "repository": "GITHUB_REPOSITORY", "project": "DAPLAB_PROJECT",
            "owner": "DAPLAB_OWNER", "instance_profile": "WORKER_INSTANCE_PROFILE",
        }
        missing = sorted(name for name in names.values() if not env.get(name))
        if missing:
            raise ProducerError(f"missing configuration: {', '.join(missing)}")
        return cls(**{field: env[name] for field, name in names.items()})

    @property
    def stack(self) -> str:
        return f"gh-{self.run_id}-{self.attempt}"

    def prefix(self, system: str) -> str:
        return f"runs/{self.run_id}/{self.attempt}/{system}/"

    def marker(self, system: str) -> str:
        return f"completed/{self.run_id}/{self.attempt}/{system}.json"


def log(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


# --- plan -------------------------------------------------------------------


def load_grid(root: Path) -> ModuleType:
    """Load microbench/verbs/grid.py of this revision without importing the engine package."""
    spec = importlib.util.spec_from_file_location("branchbench_micro_grid", root / "microbench" / "verbs" / "grid.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def self_hosted(root: Path, system: str) -> bool:
    """True when a worker can run the package: it is self-hosted, has a
    connector, and declares its server's container (a "server" block)."""
    package = root / "dblib" / "systems" / system
    metadata = package / "system.json"
    if (SYSTEM_KEY_RE.fullmatch(system) is None or not metadata.is_file()
            or not (package / "connector.py").is_file()):
        return False
    meta = json.loads(metadata.read_text(encoding="utf-8"))
    return meta.get("hosted") == "no" and "server" in meta


def changed_systems(paths: Sequence[str]) -> list[str]:
    """Keys of the system packages that hold a changed file other than documentation."""
    keys = set()
    for path in paths:
        parts = path.split("/")
        if parts[:2] == ["dblib", "systems"] and len(parts) > 3 and not path.endswith(".md"):
            keys.add(parts[2])
    return sorted(keys)


def _distinct_members(value: Any, known: frozenset) -> bool:
    return (
        isinstance(value, list)
        and all(type(item) in (int, str) for item in value)
        and len(set(value)) == len(value)
        and set(value) <= known
    )


def resolve_request(system: str, raw: Mapping[str, Any], grid: ModuleType, allowed: frozenset[str]) -> Job:
    """Check one request and fill its defaults. `raw` holds only the fields that the request sets.

    measure.py runs the points of a non-scale axis only at the base scale, and
    it refuses a scale that has no grid point. The check here uses the same
    grid, so such a request fails before a worker starts. A scale that the
    request names must have a point. Default scales without one are left out.
    """
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise RequestError(f"{system}: unknown request field(s) {unknown}; allowed: {sorted(allowed)}")
    phase = raw.get("phase", "alpha")
    lane = raw.get("lane", "all")
    profile = raw.get("hardware_profile", phase)
    scales, verbs, axes = (raw.get(name, []) for name in ("scales", "verbs", "axes"))
    macro_mode = raw.get("macro_mode", "")
    axis_names = frozenset(name for axis in grid.AXES for name in (axis.name, axis.key))
    checks = (
        (phase in PHASES, f"phase must be one of {list(PHASES)}"),
        (lane in LANES, f"lane must be one of {list(LANES)}"),
        (isinstance(profile, str) and profile in HARDWARE, f"hardware_profile must be one of {sorted(HARDWARE)}"),
        (_distinct_members(scales, frozenset(grid.SCALES)), f"scales must be distinct values from {list(grid.SCALES)}"),
        (_distinct_members(verbs, frozenset(grid.VERBS)), f"verbs must be distinct values from {list(grid.VERBS)}"),
        (_distinct_members(axes, axis_names), f"axes must be distinct values from {sorted(axis_names)}"),
        (macro_mode in ("", *MACRO_MODES), f"macro_mode must be one of {list(MACRO_MODES)}"),
        (lane not in ("macro", "dataops") or not (scales or verbs or axes),
         f"scales, verbs and axes select Microbench points, but lane is {lane}"),
        (lane not in ("micro", "dataops") or not macro_mode,
         f"macro_mode selects Macrobench campaigns, but lane is {lane}"),
    )
    problems = [message for accepted, message in checks if not accepted]
    if problems:
        raise RequestError(f"{system}: {'; '.join(problems)}")
    if lane in ("all", "micro"):
        default_scales, default_axes = MICRO_DEFAULTS[phase]
        selected_axes = axes or list(default_axes)
        wanted = scales or default_scales
        with_points = [scale for scale in wanted if grid.points_for_run(scale, verbs, selected_axes)]
        if not with_points or (scales and with_points != scales):
            raise RequestError(f"{system}: verbs {verbs or 'all'} and axes {selected_axes or 'all'} select no grid "
                               f"point at W={[scale for scale in wanted if scale not in with_points]}")
        if not scales and tuple(with_points) != default_scales:
            scales = with_points
    return Job(system=system, phase=phase, lane=lane, hardware_profile=profile, scales=tuple(scales),
               verbs=tuple(verbs), axes=tuple(axes), macro_mode=macro_mode)


def merged_pull_request(sha: str, pulls: Callable[[], Sequence[Mapping[str, Any]]],
                        sleep: Callable[[float], None] = time.sleep) -> int | None:
    """Number of the pull request that GitHub merged into main as commit `sha`, or None.

    `pulls` returns the pull requests that GitHub associates with the commit.
    GitHub can list the pull request of a new merge a few seconds late, so the
    function asks up to three times.
    """
    for attempt in range(3):
        if attempt:
            sleep(10)
        for pull in pulls():
            if pull["merged_at"] and pull["base"]["ref"] == "main" and pull["merge_commit_sha"] == sha:
                return pull["number"]
    return None


def plan_push(paths: Sequence[str], sha: str, pulls: Callable[[], Sequence[Mapping[str, Any]]], root: Path,
              grid: ModuleType, sleep: Callable[[float], None] = time.sleep) -> list[Job]:
    """One job per self-hosted system package that the merge of a pull request changed.

    A direct push to main starts nothing. A request file applies only to the
    merge that adds or changes it.
    """
    systems = []
    for system in changed_systems(paths):
        if self_hosted(root, system):
            systems.append(system)
        else:
            log(f"{system}: skipped, not a self-hosted system package at this revision")
    if not systems:
        return []
    pull = merged_pull_request(sha, pulls, sleep)
    if pull is None:
        log(f"{sha} is not the merge of a pull request into main, so nothing runs for {systems}. "
            "A maintainer can start the run with Run workflow.")
        return []
    log(f"{sha} is the merge of pull request #{pull}")
    jobs = []
    for system in systems:
        request = f"dblib/systems/{system}/benchmark.json"
        raw = {}
        if request in paths and (root / request).is_file():
            raw = json.loads((root / request).read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise RequestError(f"{request} must hold a JSON object")
        jobs.append(resolve_request(system, raw, grid, REVIEWED_FIELDS))
    return jobs


def _names(text: str) -> list[str]:
    return [item.strip() for item in text.split(",") if item.strip()]


def plan_manual(inputs: Mapping[str, str], root: Path, grid: ModuleType) -> list[Job]:
    """One job per system that the maintainer names. All systems share the manual settings."""
    systems = list(dict.fromkeys(_names(inputs["systems"])))
    if not systems:
        raise RequestError("name at least one system")
    not_runnable = [system for system in systems if not self_hosted(root, system)]
    if not_runnable:
        raise RequestError(f"not a self-hosted system package in dblib/systems: {not_runnable}")
    raw: dict[str, Any] = {"phase": inputs["phase"], "lane": inputs["lane"]}
    if inputs["hardware_profile"].strip():
        raw["hardware_profile"] = inputs["hardware_profile"].strip()
    if inputs["macro_mode"] != "auto":
        raw["macro_mode"] = inputs["macro_mode"]
    raw["scales"] = [int(item) if item.isdecimal() else item for item in _names(inputs["scales"])]
    raw["verbs"] = _names(inputs["verbs"])
    raw["axes"] = _names(inputs["axes"])
    return [resolve_request(system, raw, grid, MANUAL_FIELDS) for system in systems]


def changed_paths(before: str, after: str, root: Path) -> list[str]:
    result = subprocess.run(["git", "-C", str(root), "diff", "--name-only", before, after, "--"],
                            check=True, stdout=subprocess.PIPE, text=True)
    return result.stdout.splitlines()


def associated_pulls(repository: str, sha: str) -> list[dict[str, Any]]:
    """The pull requests that GitHub associates with a commit. Read-only; needs GH_TOKEN."""
    result = subprocess.run(["gh", "api", f"repos/{repository}/commits/{sha}/pulls"],
                            check=True, stdout=subprocess.PIPE, text=True)
    return json.loads(result.stdout)


def unset_aws_variables(env: Mapping[str, str]) -> list[str]:
    """The AWS variables that the operator has not set."""
    return [name for name in AWS_VARIABLES if not env.get(name, "").strip()]


def no_worker_summary(unset: Sequence[str]) -> str:
    """The run summary of a plan that starts no worker: the reason, and where the manual procedure is."""
    return "\n".join([
        "### No EC2 worker launched",
        "",
        f"Not set as an Actions variable: {', '.join(f'`{name}`' for name in unset)}. This run therefore started no "
        "EC2 worker and measured nothing. There is no automatic Mac fallback, and nothing else runs this plan.",
        "",
        f"When they are ready, maintainers can use the [manual Mac procedure]({MANUAL_PROCEDURE}) in `DEPLOYMENT.md` "
        "of the private leaderboard repository. Preview it there with "
        "`uv run --frozen python -m leaderboard.submit alpha --dry-run`, or with `prod` in place of `alpha`.",
        "",
    ])


def load_plan(text: str) -> list[Job]:
    return [Job(**{name: tuple(value) if isinstance(value, list) else value for name, value in raw.items()})
            for raw in json.loads(text)]


# --- AWS --------------------------------------------------------------------


def aws_cli(*args: str) -> Any:
    """Run one AWS CLI command in REGION. Return its JSON output, or None when it prints nothing."""
    result = subprocess.run(["aws", "--region", REGION, "--output", "json", *args],
                            check=True, stdout=subprocess.PIPE, text=True)
    return json.loads(result.stdout) if result.stdout.strip() else None


def list_keys(aws: Aws, bucket: str, prefix: str) -> list[str]:
    return aws("s3api", "list-objects-v2", "--bucket", bucket, "--prefix", prefix, "--query", "Contents[].Key") or []


def completed_attempts(aws: Aws, run: Run) -> dict[str, str]:
    """For each system that an attempt of this run completed: the attempt that holds its marker."""
    prefix = f"completed/{run.run_id}/"
    done = {}
    for key in list_keys(aws, run.bucket, prefix):
        attempt, _, name = key.removeprefix(prefix).partition("/")
        done[name.removesuffix(".json")] = attempt
    return done


def worker_instances(aws: Aws, run: Run, states: Sequence[str]) -> list[str]:
    """IDs of the workers of this run attempt. The Stack and owner tags together prove ownership."""
    return aws(
        "ec2", "describe-instances", "--filters",
        f"Name=tag:Stack,Values={run.stack}",
        f"Name=tag:billing-tag1,Values={run.owner}",
        f"Name=tag:Project,Values={PROJECT_TAG}",
        f"Name=instance-state-name,Values={','.join(states)}",
        "--query", "Reservations[].Instances[].InstanceId",
    ) or []


# --- launch -----------------------------------------------------------------


def measure_args(job: Job) -> list[str]:
    """The arguments of scripts/ci/measure.py for this job."""
    args = ["--system", job.system, "--phase", job.phase, "--lane", job.lane, "--output", BOARD,
            "--machine", job.machine]
    if job.scales:
        args += ["--scales", ",".join(map(str, job.scales))]
    if job.axes:
        args += ["--axes", ",".join(job.axes)]
    if job.verbs:
        args += ["--verbs", ",".join(job.verbs)]
    if job.macro_mode:
        args += ["--macro-mode", job.macro_mode]
    return args


def user_data(run: Run, job: Job) -> str:
    """worker.sh with the request of this job in front of it."""
    request = {
        "REGION": REGION, "REPOSITORY": run.repository, "SHA": run.sha, "BUCKET": run.bucket,
        "PREFIX": run.prefix(job.system), "SYSTEM": job.system, "BOARD": BOARD,
        "DEADLINE_MIN": str(DEADLINE_MIN[job.phase]),
    }
    lines = ["#!/bin/bash", *(f"{name}={shlex.quote(value)}" for name, value in request.items()),
             f"MEASURE_ARGS=({shlex.join(measure_args(job))})"]
    return "\n".join(lines) + "\n" + WORKER_SCRIPT.read_text(encoding="utf-8")


def resource_name(run: Run, purpose: str) -> str:
    """The DAPLab resource name <project>-<owner>-<purpose> in lowercase letters, digits and hyphens."""
    return "-".join(re.sub(r"[^a-z0-9-]+", "-", part.lower()).strip("-") for part in (run.project, run.owner, purpose))


def instance_request(run: Run, job: Job, ami: str, user_data_path: str) -> list[str]:
    """The `aws ec2 run-instances` arguments of one worker."""
    hardware = HARDWARE[job.hardware_profile]
    volume = {"VolumeType": "gp3", "DeleteOnTermination": True, "Encrypted": True}
    block_devices = [
        {"DeviceName": "/dev/sda1", "Ebs": {**volume, "VolumeSize": hardware.root_gb}},
        {"DeviceName": "/dev/sdf", "Ebs": {**volume, "VolumeSize": hardware.data_gb}},
    ]
    tags = {"project": run.project, "billing-tag1": run.owner, "Project": PROJECT_TAG, "Phase": job.phase,
            "Stack": run.stack, "System": job.system}
    tag_specifications = [
        {"ResourceType": resource, "Tags": [{"Key": key, "Value": value} for key, value in {
            **tags, "Name": resource_name(run, f"{run.stack}-{job.system}-{purpose}")}.items()]}
        for resource, purpose in (("instance", "worker"), ("volume", "volume"), ("network-interface", "network"))
    ]
    args = [
        "ec2", "run-instances", "--image-id", ami, "--instance-type", hardware.instance_type,
        "--iam-instance-profile", f"Name={run.instance_profile}",
        "--block-device-mappings", json.dumps(block_devices),
        "--user-data", f"file://{user_data_path}",
        "--instance-initiated-shutdown-behavior", "terminate",
        "--tag-specifications", json.dumps(tag_specifications),
        "--query", "Instances[0].InstanceId",
    ]
    if re.fullmatch(r"t[23]a?\..+", hardware.instance_type):
        args += ["--credit-specification", "CpuCredits=standard"]
    return args


def launch(aws: Aws, run: Run, plan: Sequence[Job]) -> list[str]:
    """Start one worker per system that no attempt of this run completed. Return the systems that did not start."""
    done = completed_attempts(aws, run)
    ami = aws("ssm", "get-parameter", "--name", UBUNTU_AMI_PARAMETER, "--query", "Parameter.Value")
    failed = []
    for job in plan:
        if job.system in done:
            log(f"{job.system}: skipped, attempt {done[job.system]} of this run completed it")
            continue
        with tempfile.NamedTemporaryFile("w", suffix=".sh", encoding="utf-8") as script:
            script.write(user_data(run, job))
            script.flush()
            try:
                instance = aws(*instance_request(run, job, ami, script.name))
            except subprocess.CalledProcessError:
                failed.append(job.system)
                continue
        log(f"{job.system}: started {instance} ({HARDWARE[job.hardware_profile].instance_type}, {job.phase}, lane {job.lane})")
    return failed


# --- wait, finish, cleanup --------------------------------------------------


def wait(aws: Aws, run: Run, minutes: float, sleep: Callable[[float], None] = time.sleep,
         clock: Callable[[], float] = time.monotonic) -> None:
    """Return when no worker of this run attempt is pending or running, or after `minutes`.

    A failed EC2 query is repeated at the normal interval. The function raises
    when the last query before the time limit failed, because the state of the
    workers is then unknown. The workflow terminates workers early only after
    observations that returned normally.
    """
    deadline = clock() + minutes * 60
    seen: list[str] | None = None
    while True:
        try:
            alive = worker_instances(aws, run, ("pending", "running"))
        except subprocess.CalledProcessError:
            alive = None
            log("the EC2 query failed; the next one follows after the normal interval")
        if alive == []:
            log("no worker is alive")
            return
        if alive is not None and alive != seen:
            log(f"waiting for {len(alive)} worker(s): {', '.join(alive)}")
            seen = alive
        if clock() >= deadline:
            break
        sleep(60)
    if alive is None:
        raise ProducerError(f"the last EC2 query of this {minutes:g}-minute observation failed, "
                            "so the state of the workers is unknown")
    log(f"{len(alive)} worker(s) still alive after {minutes:g} minutes")


def uploaded_files(aws: Aws, run: Run, system: str) -> list[str]:
    """The relative record names of a complete, successful upload."""
    prefix = run.prefix(system)
    names = {key.removeprefix(prefix) for key in list_keys(aws, run.bucket, prefix)}
    if "worker.json" not in names:
        raise IncompleteUploadError("worker.json is missing: the worker did not finish the upload, or it still runs")
    exit_code = aws("s3", "cp", f"s3://{run.bucket}/{prefix}worker.json", "-")["exit_code"]
    if exit_code != 0:
        raise IncompleteUploadError(f"measure.py ended with exit code {exit_code}")
    files = sorted(names - {"worker.json", "worker.log"})
    record = re.compile(rf"{system}/(macro/\d{{8}}/(campaign|bb)|(verbs|dataops)/\d{{8}}/bb)_[0-9a-f]{{8}}\.json")
    unexpected = [name for name in files if not record.fullmatch(name)]
    if unexpected:
        raise IncompleteUploadError(f"the upload holds object(s) that are not records: {unexpected}")
    if not files:
        raise IncompleteUploadError("measure.py ended with exit code 0 but the worker uploaded no record")
    return files


def finish(aws: Aws, run: Run, plan: Sequence[Job], root: Path) -> list[str]:
    """Write the marker of each complete upload. Return the systems that this run did not complete."""
    done = completed_attempts(aws, run)
    incomplete = []
    for job in plan:
        if job.system in done:
            log(f"{job.system}: attempt {done[job.system]} of this run completed it")
            continue
        try:
            files = uploaded_files(aws, run, job.system)
        except IncompleteUploadError as problem:
            incomplete.append(job.system)
            log(f"::error::{job.system}: {problem}. Worker log: s3://{run.bucket}/{run.prefix(job.system)}worker.log")
            continue
        metadata = root / "dblib" / "systems" / job.system / "system.json"
        marker = {"phase": job.phase, "system": job.system,
                  "meta": json.loads(metadata.read_text(encoding="utf-8")), "engine_sha": run.sha, "files": files}
        with tempfile.NamedTemporaryFile("w", suffix=".json", encoding="utf-8") as body:
            json.dump(marker, body, indent=1)
            body.flush()
            aws("s3api", "put-object", "--bucket", run.bucket, "--key", run.marker(job.system), "--body", body.name,
                "--content-type", "application/json", "--if-none-match", "*")
        log(f"{job.system}: completed with {len(files)} record(s), s3://{run.bucket}/{run.marker(job.system)}")
    return incomplete


def cleanup(aws: Aws, run: Run) -> None:
    """Terminate every worker of this run attempt that still exists."""
    instances = worker_instances(aws, run, ("pending", "running", "stopping", "stopped"))
    if instances:
        aws("ec2", "terminate-instances", "--instance-ids", *instances)
    log(f"terminated {len(instances)} worker(s) of {run.stack}: {', '.join(instances) or 'none were alive'}")


# --- command line -----------------------------------------------------------


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    plan_parser = commands.add_parser("plan", help="print jobs=<JSON list> and start_workers=<true|false> "
                                                   "for $GITHUB_OUTPUT")
    plan_parser.add_argument("--event", required=True, choices=("push", "workflow_dispatch"))
    plan_parser.add_argument("--before", default="", help="push: the commit that main pointed to before")
    plan_parser.add_argument("--after", default="", help="push: the pushed commit")
    for name in ("systems", "phase", "lane", "scales", "hardware-profile", "verbs", "axes", "macro-mode"):
        plan_parser.add_argument(f"--{name}", default="", help="manual run input")
    for name in ("launch", "finish", "cleanup"):
        commands.add_parser(name)
    commands.add_parser("wait").add_argument("--minutes", type=float, required=True)
    args = parser.parse_args(argv)

    try:
        if args.command == "plan":
            grid = load_grid(ROOT)
            if args.event == "push":
                jobs = plan_push(changed_paths(args.before, args.after, ROOT), args.after,
                                 lambda: associated_pulls(os.environ["GITHUB_REPOSITORY"], args.after), ROOT, grid)
            else:
                jobs = plan_manual(vars(args), ROOT, grid)
            for job in jobs:
                log(f"{job.system}: measure.py {shlex.join(measure_args(job))} on {HARDWARE[job.hardware_profile]}")
            log(f"{len(jobs)} system(s) to measure")
            unset = unset_aws_variables(os.environ) if jobs else []
            if unset:
                log(f"::warning::No EC2 worker starts, because {', '.join(unset)} is not set. There is no automatic "
                    "fallback. The run summary names the manual procedure.")
                # GitHub sets this variable in every job. A run of this command elsewhere has no summary page.
                if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
                    with Path(summary).open("a", encoding="utf-8") as page:
                        page.write(no_worker_summary(unset))
            print(f"jobs={json.dumps([asdict(job) for job in jobs])}")
            print(f"start_workers={'true' if jobs and not unset else 'false'}")
            return 0
        run = Run.from_env(os.environ)
        if args.command == "wait":
            wait(aws_cli, run, args.minutes)
            return 0
        if args.command == "cleanup":
            cleanup(aws_cli, run)
            return 0
        plan = load_plan(os.environ["PLAN"])
        failed = launch(aws_cli, run, plan) if args.command == "launch" else finish(aws_cli, run, plan, ROOT)
    except ProducerError as problem:
        log(f"::error::{problem}")
        return 1
    if failed:
        log(f"::error::{args.command} did not complete: {', '.join(failed)}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
