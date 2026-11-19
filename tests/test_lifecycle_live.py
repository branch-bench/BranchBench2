"""The generic lifecycle with real Docker: IK-DB-test's container on a free
port. Runs only with DBFORK_DOCKER_LIVE=1 (it pulls an image)."""

import os
import socket
import time

import pytest

from dblib.systems import lifecycle as lc

pytestmark = pytest.mark.skipif(os.environ.get("DBFORK_DOCKER_LIVE") != "1",
                                reason="set DBFORK_DOCKER_LIVE=1 (needs Docker)")


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def test_ik_db_test_container_lifecycle(tmp_path):
    env = {**os.environ, "DBFORK_STATE_DIR": str(tmp_path / "runs"), "DOLT_MYSQL_HOST": "127.0.0.1",
           "DOLT_MYSQL_PORT": str(free_port()), "DOLT_MYSQL_DATA_DIR": str(tmp_path / "data")}
    try:
        assert not lc.run_step("ik_db_test", "check", env, quiet=True)
        assert lc.run_step("ik_db_test", "start", env)
        deadline = time.time() + 60
        while not lc.run_step("ik_db_test", "check", env, quiet=True):
            assert time.time() < deadline, "server not ready in 60 s"
            time.sleep(0.5)
        pid = int((tmp_path / "runs" / "ik_db_test.pid").read_text())
        assert os.path.exists(f"/proc/{pid}")
    finally:
        assert lc.run_step("ik_db_test", "stop", env)
    assert not (tmp_path / "runs" / "ik_db_test.pid").exists()
    assert not lc.run_step("ik_db_test", "check", env, quiet=True)
