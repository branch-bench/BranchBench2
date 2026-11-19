"""Run a self-hosted system's server: install, start, check, stop.

    python -m dblib.systems.lifecycle <system> start      # then check, ..., stop
    python -m dblib.systems.lifecycle <system> status

A system says how its server runs in one of two ways (dblib/systems/__init__.py):

- a ``"server"`` block in its ``system.json``: a container image, which this
  module runs with Docker. Nothing else to write::

      "server": {
        "image": "dolthub/dolt-sql-server:2.4.2",
        "command": ["dolt", "sql-server", "--host", "127.0.0.1", "--port", "3306",
                    "--data-dir", "/var/lib/dolt"],
        "port": 3306,
        "data": {"path": "/var/lib/dolt", "env": "DOLT_MYSQL_DATA_DIR"},
        "env": {"HOME": "/tmp"}
      }

  ``image`` (pinned to a tag or digest) and ``port`` (where the adapter
  connects) are required. ``port_env`` names the variable the adapter reads
  its port from; when it is set, the server listens there instead, and
  ``{port}`` in ``command`` stands for the port in use. ``command`` replaces
  the image's entrypoint;
  ``env`` sets fixed variables in the container; ``user`` is "host" (the
  default: the caller's uid and gid, so files in the data directory belong
  to the benchmark user) or "root". ``data`` mounts a host directory at
  ``path``: the directory named by the ``env`` variable (the one the
  adapter measures storage in), or ``$DBFORK_STATE_DIR/<system>-data``.
- its own ``install`` (optional), ``start``, ``check`` and ``stop`` scripts,
  run with bash.

The container runs with host networking (no port mapping: the port-mapped
setup measured about 7% slower per operation, host networking the same as
a native process), no CPU or memory limits, and capped logs. As with the
scripts, ``start`` records the server's PID in ``$DBFORK_STATE_DIR/<system>.pid``,
``check`` succeeds only when that process is alive and the connector's
``version()`` answers, and ``stop`` stops only that server.

``run_step()`` runs one step in a child process with exactly the given
environment, which is how the leaderboard calls it.
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
from pathlib import Path
from typing import Optional

from dblib.systems import lifecycle_kind, load_system, system_dir

STEPS = ("install", "start", "check", "stop")
LABEL = "branchbench.system"
DEFAULT_STATE_DIR = Path.home() / ".cache" / "branchbench" / "runs"


def state_dir(env=None) -> Path:
    env = os.environ if env is None else env
    return Path(env.get("DBFORK_STATE_DIR") or DEFAULT_STATE_DIR).expanduser()


def run_step(name: str, step: str, env: Optional[dict] = None, *,
             timeout: Optional[float] = None, quiet: bool = False) -> bool:
    """Run ``step`` for system ``name`` in a child process with ``env``
    (default: this process's environment); True when it succeeded. A
    system without a step it does not need (``install``) succeeds."""
    if step not in STEPS:
        raise ValueError(f"unknown lifecycle step {step!r}; one of {', '.join(STEPS)}")
    env = dict(os.environ if env is None else env)
    env.setdefault("DBFORK_STATE_DIR", str(state_dir(env)))
    kind = lifecycle_kind(name)
    if kind is None:
        raise ValueError(f"{name} has no managed server (no server block or lifecycle scripts); "
                         "start it yourself and point the adapter at it")
    if kind == "scripts":
        script = system_dir(name) / step
        if not script.is_file():
            return True
        command = ["bash", str(script)]
    else:
        command = [env.get("PYTHON") or sys.executable, "-m", "dblib.systems.lifecycle", name, step]
    out = subprocess.DEVNULL if quiet else None
    return subprocess.run(command, env=env, stdout=out, stderr=out, timeout=timeout).returncode == 0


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


class Container:
    """The container of a system with a "server" block."""

    def __init__(self, name: str, meta: dict, env=None):
        self.name = name
        self.spec = meta["server"]
        self.env = os.environ if env is None else env
        self.container = f"branchbench-{name}"
        self.runs = state_dir(self.env)
        self.pid_file = self.runs / f"{name}.pid"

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

    def data_dir(self) -> Optional[Path]:
        data = self.spec.get("data")
        if data is None:
            return None
        return Path(self.env.get(data["env"]) or self.runs / f"{self.name}-data").expanduser()

    @property
    def port(self) -> int:
        override = self.env.get(self.spec.get("port_env") or "")
        return int(override) if override else self.spec["port"]

    def port_in_use(self) -> bool:
        with socket.socket() as sock:
            sock.settimeout(1)
            return sock.connect_ex(("127.0.0.1", self.port)) == 0

    # -- steps --------------------------------------------------------------

    def install(self) -> None:
        image = self.spec["image"]
        if self.docker("image", "inspect", image, check=False).returncode != 0:
            print(f"{self.name}: pulling {image}", flush=True)
            self.docker("pull", image)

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
            hint = (f" or set {self.spec['port_env']} to a free port" if self.spec.get("port_env") else "")
            raise LifecycleError(f"port {self.port} is already in use by another process; "
                                 f"stop it{hint}")
        self.install()
        self.runs.mkdir(parents=True, exist_ok=True)
        args = ["run", "--detach", "--name", self.container, "--label", f"{LABEL}={self.name}",
                "--network", "host", "--log-opt", "max-size=10m", "--log-opt", "max-file=2"]
        if self.spec.get("user", "host") == "host":
            args += ["--user", f"{os.getuid()}:{os.getgid()}"]
        for key, value in self.spec.get("env", {}).items():
            args += ["--env", f"{key}={value}"]
        data = self.data_dir()
        if data is not None:
            data.mkdir(parents=True, exist_ok=True)
            args += ["--volume", f"{data.resolve()}:{self.spec['data']['path']}"]
        command = [arg.replace("{port}", str(self.port)) for arg in self.spec.get("command") or []]
        if command:
            args += ["--entrypoint", command[0], self.spec["image"], *command[1:]]
        else:
            args.append(self.spec["image"])
        self.docker(*args)
        state = self.inspect()
        if not state or not state["running"]:
            logs = self.docker("logs", "--tail", "20", self.container, check=False)
            raise LifecycleError(f"{self.name}: the container exited at once:\n"
                                 f"{(logs.stdout + logs.stderr).strip()}")
        self.pid_file.write_text(f"{state['pid']}\n")
        where = f"; data in {data}" if data is not None else ""
        print(f"{self.name}: started {self.spec['image']} (pid {state['pid']}){where}")
        if data is not None and not self.env.get(self.spec["data"]["env"]):
            print(f"{self.name}: set {self.spec['data']['env']}={data} for the benchmark "
                  "to measure this directory's storage")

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


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m dblib.systems.lifecycle",
                                     description="Run a self-hosted system's server.")
    parser.add_argument("system")
    parser.add_argument("step", choices=(*STEPS, "status"))
    args = parser.parse_args(argv)
    meta = load_system(args.system)
    kind = lifecycle_kind(args.system, meta)
    if kind is None:
        print(f"{args.system} has no managed server (no server block or lifecycle scripts)", file=sys.stderr)
        return 2
    if kind == "scripts":
        if args.step == "status":
            pid = recorded_pid(state_dir() / f"{args.system}.pid")
            print(f"{args.system}: " + (f"running (pid {pid})" if pid else "not running"))
            return 0
        return 0 if run_step(args.system, args.step) else 1
    server = Container(args.system, meta)
    try:
        if args.step == "status":
            print(server.status())
        else:
            getattr(server, args.step)()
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
