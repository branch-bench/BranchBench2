"""Run a self-hosted system's server in its container: install, start, check, stop.

    python -m dblib.systems.lifecycle <system> start --wait   # then check, ..., stop
    python -m dblib.systems.lifecycle <system> status

A system says how its server runs with a ``"server"`` block in its
``system.json`` (dblib/systems/__init__.py validates it)::

    "server": {
      "image": "dolthub/dolt-sql-server:2.4.2",
      "command": ["dolt", "sql-server", "--host", "{host}", "--port", "{port}",
                  "--data-dir", "/var/lib/dolt"],
      "data": {"path": "/var/lib/dolt"},
      "env": {"HOME": "/tmp"},
      "resources": {"nofile": 65536}
    }

``image`` (pinned to a tag or digest) is required. ``command`` replaces the
image's entrypoint; ``args`` is passed to it instead. In both, and in ``env``
values, ``{port}`` stands for the port the system's connector connects to and
``{host}`` for the address the server binds (``DBFORK_BIND_HOST``, default
127.0.0.1; 0.0.0.0 serves a driver on another machine). ``env`` sets fixed
variables in the container. ``user`` is "host" (the default: the caller's uid
and gid, so files in the data directory belong to the benchmark user) or
"root". ``data`` mounts the connector's data directory, the one the adapter
measures storage in, at ``path``; ``"filesystem": "reflink"`` makes ``start``
fail unless that directory can clone files (XFS with reflink, or btrfs).
``resources`` sets container limits, all optional: ``memory`` and
``shm_size`` (such as "8g"), ``cpus``, and ``nofile`` (open files).

The port and the data directory come from the connector's ``scope()``, so the
server, the adapter and the storage measurement agree without a second
setting.

The container runs with host networking (no port mapping: the port-mapped
setup measured about 7% slower per operation, host networking the same as a
process on the host), no limits beyond ``resources``, and capped logs.
``start`` records the server's PID in ``$DBFORK_STATE_DIR/<system>.pid``,
``check`` succeeds only when that process is alive and the connector's
``version()`` answers, and ``stop`` stops only that server.

``install`` pulls the image. A system whose driver needs something on the
host as well (a client library) ships an ``install`` script beside
``system.json``; it runs with bash after the pull.

``run_step()`` runs one step in a child process with exactly the given
environment, which is how the benchmark workflow and the leaderboard call it.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Optional

from dblib.systems import INSTALL_HOOK, lifecycle_kind, load_system, system_dir

STEPS = ("install", "start", "check", "stop")
LABEL = "branchbench.system"
DEFAULT_STATE_DIR = Path.home() / ".cache" / "branchbench" / "runs"
DEFAULT_BIND_HOST = "127.0.0.1"
FICLONE = 0x40049409        # ioctl: share the source file's blocks (linux/fs.h)


def state_dir(env=None) -> Path:
    env = os.environ if env is None else env
    return Path(env.get("DBFORK_STATE_DIR") or DEFAULT_STATE_DIR).expanduser()


def run_step(name: str, step: str, env: Optional[dict] = None, *,
             timeout: Optional[float] = None, quiet: bool = False) -> bool:
    """Run ``step`` for system ``name`` in a child process with ``env``
    (default: this process's environment); True when it succeeded."""
    if step not in STEPS:
        raise ValueError(f"unknown lifecycle step {step!r}; one of {', '.join(STEPS)}")
    env = dict(os.environ if env is None else env)
    env.setdefault("DBFORK_STATE_DIR", str(state_dir(env)))
    if lifecycle_kind(name) is None:
        raise ValueError(f"{name} has no managed server (no server block in its system.json); "
                         "start it yourself and point the adapter at it")
    command = [env.get("PYTHON") or sys.executable, "-m", "dblib.systems.lifecycle", name, step]
    out = subprocess.DEVNULL if quiet else None
    try:
        return subprocess.run(command, env=env, stdout=out, stderr=out, timeout=timeout).returncode == 0
    except subprocess.TimeoutExpired:
        return False


class LifecycleError(Exception):
    pass


def recorded_pid(pid_file: Path) -> Optional[int]:
    """The PID in ``pid_file`` if that process is alive."""
    try:
        pid = int(pid_file.read_text().strip())
    except (OSError, ValueError):
        return None
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return None
    except PermissionError:      # alive, owned by another user (a root container)
        pass
    return pid


def can_clone(directory: Path) -> bool:
    """Whether files in ``directory`` can share blocks (reflink)."""
    try:
        with tempfile.NamedTemporaryFile(dir=directory) as src, tempfile.NamedTemporaryFile(dir=directory) as dst:
            src.write(b"reflink probe")
            src.flush()
            fcntl.ioctl(dst.fileno(), FICLONE, src.fileno())
        return True
    except OSError:
        return False


class Container:
    """The container of a system with a "server" block.

    ``scope`` is the connector's scope (its ``port`` and ``data_dir`` are
    used); by default it is read from the system's connector, which reads
    this process's environment."""

    def __init__(self, name: str, meta: dict, env=None, scope: Optional[dict] = None):
        self.name = name
        self.spec = meta["server"]
        self.env = os.environ if env is None else env
        self.container = f"branchbench-{name}"
        self.runs = state_dir(self.env)
        self.pid_file = self.runs / f"{name}.pid"
        self._scope = scope

    # -- docker -------------------------------------------------------------

    def docker(self, *args: str, check: bool = True) -> subprocess.CompletedProcess:
        try:
            proc = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=600)
        except FileNotFoundError:
            raise LifecycleError("docker is not on PATH; install Docker to run this system's server") from None
        if check and proc.returncode != 0:
            raise LifecycleError(f"docker {args[0]} failed: {(proc.stderr or proc.stdout).strip()}")
        return proc

    def inspect(self) -> Optional[dict]:
        """{running, pid, ours} of the container with this system's name, or None."""
        proc = self.docker("inspect", "--format",
                           "{{json .State.Running}} {{.State.Pid}} {{json .Config.Labels}}",
                           self.container, check=False)
        if proc.returncode != 0:
            return None
        running, pid, labels = proc.stdout.strip().split(" ", 2)
        return {"running": json.loads(running), "pid": int(pid),
                "ours": (json.loads(labels) or {}).get(LABEL) == self.name}

    # -- state --------------------------------------------------------------

    @property
    def scope(self) -> dict:
        if self._scope is None:
            from dblib.connector import load_connector
            self._scope = load_connector(self.name, state_dir=self.runs).scope()
        return self._scope

    def data_dir(self) -> Optional[Path]:
        """The host directory mounted into the container: the connector's."""
        if self.spec.get("data") is None:
            return None
        return Path(self.scope["data_dir"]).expanduser()

    @property
    def port(self) -> int:
        return int(self.scope["port"])

    @property
    def bind_host(self) -> str:
        return self.env.get("DBFORK_BIND_HOST") or DEFAULT_BIND_HOST

    def port_in_use(self) -> bool:
        import socket
        with socket.socket() as sock:
            sock.settimeout(1)
            return sock.connect_ex(("127.0.0.1", self.port)) == 0

    def fill(self, text: str) -> str:
        return text.replace("{port}", str(self.port)).replace("{host}", self.bind_host)

    def run_args(self, data: Optional[Path]) -> list[str]:
        """The ``docker run`` arguments of this system's server."""
        spec = self.spec
        args = ["run", "--detach", "--name", self.container, "--label", f"{LABEL}={self.name}",
                "--network", "host", "--log-opt", "max-size=10m", "--log-opt", "max-file=2"]
        if spec.get("user", "host") == "host":
            args += ["--user", f"{os.getuid()}:{os.getgid()}"]
        resources = spec.get("resources", {})
        if "memory" in resources:
            args += ["--memory", resources["memory"]]
        if "cpus" in resources:
            args += ["--cpus", str(resources["cpus"])]
        if "shm_size" in resources:
            args += ["--shm-size", resources["shm_size"]]
        if "nofile" in resources:
            args += ["--ulimit", f"nofile={resources['nofile']}:{resources['nofile']}"]
        for key, value in spec.get("env", {}).items():
            args += ["--env", f"{key}={self.fill(value)}"]
        if data is not None:
            args += ["--volume", f"{data.resolve()}:{spec['data']['path']}"]
        command = [self.fill(arg) for arg in spec.get("command") or []]
        if command:
            return [*args, "--entrypoint", command[0], spec["image"], *command[1:]]
        return [*args, spec["image"], *(self.fill(arg) for arg in spec.get("args") or [])]

    # -- steps --------------------------------------------------------------

    def install(self) -> None:
        image = self.spec["image"]
        if self.docker("image", "inspect", image, check=False).returncode != 0:
            print(f"{self.name}: pulling {image}", flush=True)
            self.docker("pull", image)
        hook = system_dir(self.name) / INSTALL_HOOK
        if hook.is_file():
            env = dict(self.env)
            env.setdefault("PYTHON", sys.executable)
            if subprocess.run(["bash", str(hook)], env=env).returncode != 0:
                raise LifecycleError(f"{self.name}: its install script failed")

    def start(self) -> None:
        state = self.inspect()
        if state and state["running"]:
            if not state["ours"]:
                raise LifecycleError(f"a container named {self.container} that this module did not "
                                     "start is running; remove it first")
            self.pid_file.write_text(f"{state['pid']}\n")
            print(f"{self.name}: already running (pid {state['pid']})")
            return
        if state is not None:            # ours and stopped: start afresh
            if not state["ours"]:
                raise LifecycleError(f"a container named {self.container} exists that this module "
                                     "did not start; remove it first")
            self.docker("rm", "-f", self.container)
        if self.port_in_use():
            raise LifecycleError(f"port {self.port} is already in use by another process; stop it, or "
                                 "point the adapter at a free port")
        image = self.spec["image"]
        if self.docker("image", "inspect", image, check=False).returncode != 0:
            print(f"{self.name}: pulling {image}", flush=True)
            self.docker("pull", image)
        self.runs.mkdir(parents=True, exist_ok=True)
        data = self.data_dir()
        if data is not None:
            data.mkdir(parents=True, exist_ok=True)
            if self.spec["data"].get("filesystem") == "reflink" and not can_clone(data):
                raise LifecycleError(
                    f"{self.name} needs its data directory on a filesystem that can clone files "
                    f"(XFS with reflink, or btrfs); {data} cannot. Point the adapter's data "
                    "directory at such a volume")
        self.docker(*self.run_args(data))
        state = self.inspect()
        if not state or not state["running"]:
            logs = self.docker("logs", "--tail", "20", self.container, check=False)
            raise LifecycleError(f"{self.name}: the container exited at once:\n"
                                 f"{(logs.stdout + logs.stderr).strip()}")
        self.pid_file.write_text(f"{state['pid']}\n")
        where = f"; data in {data}" if data is not None else ""
        print(f"{self.name}: started {image} on {self.bind_host}:{self.port} (pid {state['pid']}){where}")

    def check(self) -> None:
        if recorded_pid(self.pid_file) is None:
            raise LifecycleError(f"{self.name}: no running server recorded in {self.pid_file}")
        state = self.inspect()
        if not state or not state["running"] or not state["ours"]:
            raise LifecycleError(f"{self.name}: the container is not running")
        from dblib.connector import load_connector
        load_connector(self.name).version()     # raises until the server answers

    def stop(self) -> None:
        state = self.inspect()
        if state is not None:
            if not state["ours"]:
                raise LifecycleError(f"{self.container} was not started by this module; leaving it alone")
            self.docker("stop", "--time", "20", self.container, check=False)
            self.docker("rm", "-f", self.container)
        self.pid_file.unlink(missing_ok=True)

    def status(self) -> str:
        state = self.inspect()
        if state is None:
            return f"{self.name}: not running"
        return (f"{self.name}: container {self.container} "
                f"{'running' if state['running'] else 'stopped'} (pid {state['pid']})")


def wait_until_ready(server: Container, timeout_sec: float) -> None:
    """Poll ``check`` until the server answers; raise after ``timeout_sec``."""
    deadline = time.monotonic() + timeout_sec
    while True:
        try:
            server.check()
            print(f"{server.name}: ready")
            return
        except LifecycleError:
            raise
        except Exception as error:          # the server does not answer yet
            if time.monotonic() > deadline:
                raise LifecycleError(f"{server.name}: not ready after {timeout_sec:g} s "
                                     f"({type(error).__name__}: {error})") from None
            time.sleep(1)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m dblib.systems.lifecycle",
                                     description="Run a self-hosted system's server.")
    parser.add_argument("system")
    parser.add_argument("step", choices=(*STEPS, "status"))
    parser.add_argument("--wait", type=float, nargs="?", const=240.0, default=None, metavar="SEC",
                        help="with start: wait until the server answers (default 240 s)")
    args = parser.parse_args(argv)
    meta = load_system(args.system)
    if lifecycle_kind(args.system, meta) is None:
        print(f"{args.system} has no managed server (no server block in its system.json)", file=sys.stderr)
        return 2
    server = Container(args.system, meta)
    try:
        if args.step == "status":
            print(server.status())
        else:
            getattr(server, args.step)()
            if args.step == "start" and args.wait is not None:
                wait_until_ready(server, args.wait)
    except LifecycleError as error:
        print(str(error), file=sys.stderr)
        return 1
    except Exception as error:          # check: the server does not answer yet
        if args.step != "check":
            raise
        print(f"{args.system}: not ready ({type(error).__name__}: {error})", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
