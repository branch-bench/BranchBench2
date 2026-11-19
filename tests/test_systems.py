"""System resources are complete and discoverable without connector imports."""

import json
import sys
from unittest import mock

import pytest

from dblib.systems import lifecycle_kind, load_system, system_catalog, system_dir


def test_catalog_contains_complete_system_packages_without_importing_connectors() -> None:
    complete = {
        "chronos", "dolt", "dolt_mysql", "file_copy",
        "matrixone", "neon", "seekdb", "xata",
    }
    before = set(sys.modules)
    assert complete | {"tiger"} <= set(system_catalog())
    imported = set(sys.modules) - before
    assert not {name for name in imported if name.endswith(".connector")}
    for name in complete:
        directory = system_dir(name)
        assert (directory / "adapter.py").is_file()
        assert (directory / "connector.py").is_file()
        assert (directory / "README.md").is_file()


def test_engine_only_connectors_are_not_published_to_the_leaderboard() -> None:
    catalog = system_catalog()
    for name in ("bauplan", "terminusdb"):
        assert name not in catalog
        directory = system_dir(name)
        assert (directory / "adapter.py").is_file()
        assert (directory / "connector.py").is_file()
        assert (directory / "README.md").is_file()


def test_metadata_only_system_is_published_without_an_engine_connector() -> None:
    assert "tiger" in system_catalog()
    directory = system_dir("tiger")
    assert (directory / "system.json").is_file()
    assert (directory / "README.md").is_file()
    assert not (directory / "adapter.py").exists()
    assert not (directory / "connector.py").exists()


def _package(tmp_path, meta, files=("adapter.py", "connector.py", "README.md")):
    (tmp_path / "system.json").write_text(json.dumps(meta))
    for name in files:
        (tmp_path / name).touch()
    return mock.patch("dblib.systems.system_dir", return_value=tmp_path)


SELF_HOSTED = {"system": "X", "proprietary": "no", "hosted": "no", "tuned": "no",
               "tags": ["SQL"], "requirements": "A server.", "credentials": []}
SERVER = {"image": "example/x:1.2", "port": 5555}


def test_self_hosted_system_needs_no_lifecycle(tmp_path) -> None:
    with _package(tmp_path, SELF_HOSTED):
        assert load_system("x")["system"] == "X"
        assert lifecycle_kind("x") is None          # runs against a server started by hand


def test_lifecycle_scripts_come_as_a_set(tmp_path) -> None:
    with _package(tmp_path, SELF_HOSTED, ("adapter.py", "connector.py", "README.md", "start", "stop")):
        with pytest.raises(ValueError, match="missing: check"):
            load_system("x")
    (tmp_path / "check").touch()
    with mock.patch("dblib.systems.system_dir", return_value=tmp_path):
        assert lifecycle_kind("x") == "scripts"


def test_server_block_or_scripts_not_both(tmp_path) -> None:
    files = ("adapter.py", "connector.py", "README.md", "start", "check", "stop")
    with _package(tmp_path, {**SELF_HOSTED, "server": SERVER}, files):
        with pytest.raises(ValueError, match="not both"):
            load_system("x")


def test_server_block_is_the_lifecycle(tmp_path) -> None:
    with _package(tmp_path, {**SELF_HOSTED, "server": SERVER}):
        assert lifecycle_kind("x") == "server"


@pytest.mark.parametrize("server,match", [
    ({"port": 5555}, "server.image is required"),
    ({"image": "example/x:1.2"}, "server.port is required"),
    ({"image": "example/x", "port": 5555}, "pinned"),
    ({"image": "example/x:latest", "port": 5555}, "pinned"),
    ({"image": "example/x:1", "port": 70000}, "TCP port"),
    ({"image": "example/x:1", "port": "5555"}, "server.port must be a int"),
    ({"image": "example/x:1", "port": 1, "command": "run"}, "server.command must be a list"),
    ({"image": "example/x:1", "port": 1, "command": ["a", 1]}, "list of strings"),
    ({"image": "example/x:1", "port": 1, "data": {"path": "rel", "env": "X_DATA"}}, "absolute"),
    ({"image": "example/x:1", "port": 1, "data": {"path": "/d"}}, "server.data must be"),
    ({"image": "example/x:1", "port": 1, "data": {"path": "/d", "env": "x-data"}}, "variable name"),
    ({"image": "example/x:1", "port": 1, "port_env": "lower"}, "port_env"),
    ({"image": "example/x:1", "port": 1, "env": {"A": 1}}, "server.env"),
    ({"image": "example/x:1", "port": 1, "user": "admin"}, "server.user"),
    ({"image": "example/x:1", "port": 1, "memory": "4g"}, "unknown fields"),
])
def test_server_block_validation(tmp_path, server, match) -> None:
    with _package(tmp_path, {**SELF_HOSTED, "server": server}):
        with pytest.raises(ValueError, match=match):
            load_system("x")


def test_only_self_hosted_systems_have_a_server(tmp_path) -> None:
    hosted = {**SELF_HOSTED, "hosted": "yes", "server": SERVER}
    with _package(tmp_path, hosted):
        with pytest.raises(ValueError, match="only a self-hosted"):
            load_system("x")


def test_shipped_lifecycles() -> None:
    kinds = {name: lifecycle_kind(name, meta) for name, meta in system_catalog().items()}
    assert kinds["ik_db_test"] == "server"
    for name in ("chronos", "dolt", "dolt_mysql", "file_copy", "ik_db", "matrixone", "seekdb"):
        assert kinds[name] == "scripts", name
    for name in ("neon", "xata", "tiger"):
        assert kinds[name] is None, name
