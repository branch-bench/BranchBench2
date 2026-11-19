"""dblib.systems.lifecycle without Docker: a stand-in `docker` on PATH records
every command and keeps one container's state in a JSON file."""

import json
import os
import sys
import textwrap
from unittest import mock

import pytest

from dblib.systems import lifecycle as lc

FAKE_DOCKER = textwrap.dedent('''\
    #!{python}
    import json, os, sys
    state_path, log_path = os.environ["FAKE_DOCKER_STATE"], os.environ["FAKE_DOCKER_LOG"]
    args = sys.argv[1:]
    with open(log_path, "a") as log:
        log.write(json.dumps(args) + "\\n")
    state = json.load(open(state_path)) if os.path.exists(state_path) else None
    def save(s):
        if s is None:
            os.path.exists(state_path) and os.remove(state_path)
        else:
            json.dump(s, open(state_path, "w"))
    if args[:2] == ["image", "inspect"]:
        sys.exit(0 if os.environ.get("FAKE_DOCKER_IMAGE") != "missing" else 1)
    if args[0] == "inspect":
        if state is None:
            sys.exit(1)
        print(json.dumps(state["running"]), state["pid"], json.dumps(state["labels"]))
    elif args[0] == "run":
        label = args[args.index("--label") + 1].split("=", 1)
        running = os.environ.get("FAKE_DOCKER_EXITS") != "1"
        save({{"running": running, "pid": int(os.environ["FAKE_DOCKER_PID"]) if running else 0,
               "labels": {{label[0]: label[1]}}}})
        print("c0ffee")
    elif args[0] in ("stop",):
        if state:
            state["running"] = False
            save(state)
    elif args[0] == "rm":
        save(None)
    elif args[0] in ("pull", "logs"):
        print("ok")
''')

META = {"server": {"image": "example/db:1.0", "port": 5599, "port_env": "X_PORT",
                   "command": ["db-server", "--listen", "127.0.0.1:{port}", "--data", "/data"],
                   "data": {"path": "/data", "env": "X_DATA_DIR"}, "env": {"HOME": "/tmp"}}}


@pytest.fixture
def docker(tmp_path, monkeypatch):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    exe = bin_dir / "docker"
    exe.write_text(FAKE_DOCKER.format(python=sys.executable))
    exe.chmod(0o755)
    env = {"PATH": f"{bin_dir}:{os.environ['PATH']}", "FAKE_DOCKER_STATE": str(tmp_path / "state.json"),
           "FAKE_DOCKER_LOG": str(tmp_path / "log.jsonl"), "FAKE_DOCKER_PID": str(os.getpid())}
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    class Docker:
        def calls(self):
            return [json.loads(line) for line in open(env["FAKE_DOCKER_LOG"])] if os.path.exists(env["FAKE_DOCKER_LOG"]) else []

        def run_args(self):
            return next(c for c in self.calls() if c[0] == "run")
    return Docker()


def container(tmp_path, **env):
    return lc.Container("x", META, {"DBFORK_STATE_DIR": str(tmp_path / "runs"), **env})


def test_start_runs_the_container_like_a_native_server(tmp_path, docker):
    c = container(tmp_path, X_DATA_DIR=str(tmp_path / "data"))
    with mock.patch.object(lc.Container, "port_in_use", return_value=False):
        c.start()
    args = docker.run_args()
    assert ["--network", "host"] == args[args.index("--network"):args.index("--network") + 2]
    assert f"--user" in args and args[args.index("--user") + 1] == f"{os.getuid()}:{os.getgid()}"
    assert args[args.index("--volume") + 1] == f"{(tmp_path / 'data').resolve()}:/data"
    assert args[args.index("--env") + 1] == "HOME=/tmp"
    assert args[args.index("--label") + 1] == "branchbench.system=x"
    assert "max-size=10m" in args
    assert not any(a.startswith(("--memory", "--cpus", "-p", "--publish")) for a in args)
    # the command replaces the entrypoint, with the port filled in
    i = args.index("--entrypoint")
    assert args[i + 1:] == ["db-server", "example/db:1.0", "--listen", "127.0.0.1:5599", "--data", "/data"]
    assert (tmp_path / "data").is_dir()
    assert (tmp_path / "runs" / "x.pid").read_text().strip() == str(os.getpid())


def test_port_env_moves_the_server(tmp_path, docker):
    c = container(tmp_path, X_PORT="6001")
    assert c.port == 6001
    with mock.patch.object(lc.Container, "port_in_use", return_value=False):
        c.start()
    assert "127.0.0.1:6001" in docker.run_args()


def test_default_data_dir_is_under_the_state_dir(tmp_path, docker, capsys):
    c = container(tmp_path)
    with mock.patch.object(lc.Container, "port_in_use", return_value=False):
        c.start()
    assert docker.run_args()[docker.run_args().index("--volume") + 1].startswith(str(tmp_path / "runs" / "x-data"))
    assert "set X_DATA_DIR=" in capsys.readouterr().out


def test_a_busy_port_is_refused_before_anything_runs(tmp_path, docker):
    c = container(tmp_path)
    with mock.patch.object(lc.Container, "port_in_use", return_value=True):
        with pytest.raises(lc.LifecycleError, match="port 5599 is already in use.*X_PORT"):
            c.start()
    assert not [call for call in docker.calls() if call[0] == "run"]


def test_start_is_idempotent_and_check_needs_the_recorded_process(tmp_path, docker):
    c = container(tmp_path)
    with mock.patch.object(lc.Container, "port_in_use", return_value=False):
        c.start()
        c.start()
    assert sum(call[0] == "run" for call in docker.calls()) == 1
    with mock.patch("dblib.connector.load_connector") as load:
        c.check()
    load.assert_called_once_with("x")
    load.return_value.version.assert_called_once()
    (tmp_path / "runs" / "x.pid").unlink()
    with pytest.raises(lc.LifecycleError, match="no running server recorded"):
        c.check()


def test_stop_removes_the_container_and_pid_file(tmp_path, docker):
    c = container(tmp_path)
    with mock.patch.object(lc.Container, "port_in_use", return_value=False):
        c.start()
    c.stop()
    assert c.inspect() is None and not (tmp_path / "runs" / "x.pid").exists()
    c.stop()                                        # nothing to stop: still fine


def test_a_container_that_exits_at_once_fails_start(tmp_path, docker, monkeypatch):
    monkeypatch.setenv("FAKE_DOCKER_EXITS", "1")
    c = container(tmp_path)
    with mock.patch.object(lc.Container, "port_in_use", return_value=False):
        with pytest.raises(lc.LifecycleError, match="exited at once"):
            c.start()
    assert not (tmp_path / "runs" / "x.pid").exists()


def test_foreign_containers_are_never_touched(tmp_path, docker):
    json.dump({"running": True, "pid": os.getpid(), "labels": {"other": "1"}},
              open(os.environ["FAKE_DOCKER_STATE"], "w"))
    c = container(tmp_path)
    with pytest.raises(lc.LifecycleError, match="did not start"):
        c.start()
    with pytest.raises(lc.LifecycleError, match="leaving it alone"):
        c.stop()
    assert not [call for call in docker.calls() if call[0] in ("rm", "stop", "run")]


def test_missing_image_is_pulled(tmp_path, docker, monkeypatch):
    monkeypatch.setenv("FAKE_DOCKER_IMAGE", "missing")
    container(tmp_path).install()
    assert ["pull", "example/db:1.0"] in docker.calls()


def test_run_step_dispatch(tmp_path):
    env = {"DBFORK_STATE_DIR": str(tmp_path), "PATH": os.environ["PATH"], "PYTHON": sys.executable}
    with mock.patch("subprocess.run") as run:
        run.return_value.returncode = 0
        assert lc.run_step("ik_db_test", "start", env)
        cmd = run.call_args.args[0]
        assert cmd == [sys.executable, "-m", "dblib.systems.lifecycle", "ik_db_test", "start"]
        assert run.call_args.kwargs["env"]["DBFORK_STATE_DIR"] == str(tmp_path)
        assert lc.run_step("dolt", "check", env, quiet=True)
        assert run.call_args.args[0][0] == "bash" and run.call_args.args[0][1].endswith("dolt/check")
    with pytest.raises(ValueError, match="no managed server"):
        lc.run_step("neon", "start", env)
    with pytest.raises(ValueError, match="unknown lifecycle step"):
        lc.run_step("dolt", "restart", env)


def test_cli_status_for_a_system_without_a_lifecycle(capsys):
    assert lc.main(["neon", "status"]) == 2
