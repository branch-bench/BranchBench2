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

META = {"server": {"image": "example/db:1.0",
                   "command": ["db-server", "--listen", "{host}:{port}", "--data", "/data"],
                   "data": {"path": "/data"}, "env": {"HOME": "/tmp", "LISTEN": "{host}:{port}"}}}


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


def container(tmp_path, meta=META, port=5599, **env):
    """A container whose connector reports ``port`` and tmp_path/data."""
    scope = {"host": "127.0.0.1", "port": port, "data_dir": str(tmp_path / "data")}
    return lc.Container("x", meta, {"DBFORK_STATE_DIR": str(tmp_path / "runs"), **env}, scope=scope)


def start(c):
    with mock.patch.object(lc.Container, "port_in_use", return_value=False):
        c.start()


def test_start_runs_the_container_like_a_server_on_the_host(tmp_path, docker):
    start(container(tmp_path))
    args = docker.run_args()
    assert ["--network", "host"] == args[args.index("--network"):args.index("--network") + 2]
    assert "--user" in args and args[args.index("--user") + 1] == f"{os.getuid()}:{os.getgid()}"
    # the connector's data directory is the one mounted
    assert args[args.index("--volume") + 1] == f"{(tmp_path / 'data').resolve()}:/data"
    assert ["--env", "HOME=/tmp"] == args[args.index("--env"):args.index("--env") + 2]
    assert "LISTEN=127.0.0.1:5599" in args
    assert args[args.index("--label") + 1] == "branchbench.system=x"
    assert "max-size=10m" in args
    assert not any(a.startswith(("--memory", "--cpus", "--shm-size", "--ulimit", "-p", "--publish")) for a in args)
    # the command replaces the entrypoint, with the connector's port and the bind host filled in
    i = args.index("--entrypoint")
    assert args[i + 1:] == ["db-server", "example/db:1.0", "--listen", "127.0.0.1:5599", "--data", "/data"]
    assert (tmp_path / "data").is_dir()
    assert (tmp_path / "runs" / "x.pid").read_text().strip() == str(os.getpid())


def test_the_port_is_the_connectors_and_the_bind_host_is_configurable(tmp_path, docker):
    c = container(tmp_path, port="6001", DBFORK_BIND_HOST="0.0.0.0")      # some connectors report a string
    assert c.port == 6001
    start(c)
    assert "0.0.0.0:6001" in docker.run_args()


def test_args_go_to_the_images_entrypoint(tmp_path, docker):
    meta = {"server": {"image": "example/db:1.0", "args": ["-p", "{port}", "-c", "x=1"]}}
    start(container(tmp_path, meta))
    args = docker.run_args()
    assert "--entrypoint" not in args and "--volume" not in args
    assert args[args.index("example/db:1.0"):] == ["example/db:1.0", "-p", "5599", "-c", "x=1"]


def test_resources_become_container_limits(tmp_path, docker):
    meta = {"server": {"image": "example/db:1.0",
                       "resources": {"memory": "8g", "cpus": 4, "shm_size": "1g", "nofile": 65536}}}
    start(container(tmp_path, meta))
    args = docker.run_args()
    for flag, value in (("--memory", "8g"), ("--cpus", "4"), ("--shm-size", "1g"), ("--ulimit", "nofile=65536:65536")):
        assert args[args.index(flag) + 1] == value


def test_a_data_directory_that_must_clone_is_checked_before_anything_runs(tmp_path, docker):
    meta = {"server": {"image": "example/db:1.0", "data": {"path": "/data", "filesystem": "reflink"}}}
    with mock.patch.object(lc, "can_clone", return_value=False):
        with pytest.raises(lc.LifecycleError, match="clone files"):
            start(container(tmp_path, meta))
    assert not [call for call in docker.calls() if call[0] == "run"]
    with mock.patch.object(lc, "can_clone", return_value=True):
        start(container(tmp_path, meta))
    assert docker.run_args()


def test_can_clone_reports_what_the_filesystem_does(tmp_path):
    assert lc.can_clone(tmp_path) in (True, False)          # never raises
    with mock.patch("fcntl.ioctl", side_effect=OSError("not supported")):
        assert lc.can_clone(tmp_path) is False
    with mock.patch("fcntl.ioctl", return_value=0):
        assert lc.can_clone(tmp_path) is True


def test_a_busy_port_is_refused_before_anything_runs(tmp_path, docker):
    c = container(tmp_path)
    with mock.patch.object(lc.Container, "port_in_use", return_value=True):
        with pytest.raises(lc.LifecycleError, match="port 5599 is already in use"):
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
    with mock.patch.object(lc, "system_dir", return_value=tmp_path):
        container(tmp_path).install()
    assert ["pull", "example/db:1.0"] in docker.calls()


def test_install_runs_the_systems_install_script_after_the_image(tmp_path, docker):
    package = tmp_path / "package"
    package.mkdir()
    (package / "install").write_text('echo "$PYTHON" > "$DBFORK_STATE_DIR/installed"\n')
    (tmp_path / "runs").mkdir()
    with mock.patch.object(lc, "system_dir", return_value=package):
        container(tmp_path, PATH=os.environ["PATH"]).install()
        assert (tmp_path / "runs" / "installed").read_text().strip() == sys.executable
        (package / "install").write_text("exit 3\n")
        with pytest.raises(lc.LifecycleError, match="install script failed"):
            container(tmp_path, PATH=os.environ["PATH"]).install()


def test_run_step_dispatch(tmp_path):
    env = {"DBFORK_STATE_DIR": str(tmp_path), "PATH": os.environ["PATH"], "PYTHON": sys.executable}
    with mock.patch("subprocess.run") as run:
        run.return_value.returncode = 0
        for system in ("dolt_mysql", "dolt", "file_copy"):
            assert lc.run_step(system, "start", env)
            assert run.call_args.args[0] == [sys.executable, "-m", "dblib.systems.lifecycle", system, "start"]
        assert run.call_args.kwargs["env"]["DBFORK_STATE_DIR"] == str(tmp_path)
        run.return_value.returncode = 1
        assert not lc.run_step("dolt", "check", env, quiet=True)
        run.side_effect = lc.subprocess.TimeoutExpired("x", 1)
        assert not lc.run_step("dolt", "stop", env, timeout=1)       # a step past its limit failed
    with pytest.raises(ValueError, match="no managed server"):
        lc.run_step("neon", "start", env)
    with pytest.raises(ValueError, match="unknown lifecycle step"):
        lc.run_step("dolt", "restart", env)


def test_cli_status_for_a_system_without_a_lifecycle(capsys):
    assert lc.main(["neon", "status"]) == 2
