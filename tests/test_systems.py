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
SERVER = {"image": "example/x:1.2"}


def test_self_hosted_system_needs_no_lifecycle(tmp_path) -> None:
    with _package(tmp_path, SELF_HOSTED):
        assert load_system("x")["system"] == "X"
        assert lifecycle_kind("x") is None          # runs against a server started by hand


def test_scripts_that_start_a_server_on_the_host_are_refused(tmp_path) -> None:
    for script in ("start", "check", "stop"):
        with _package(tmp_path, {**SELF_HOSTED, "server": SERVER}, ("adapter.py", "connector.py", "README.md", script)):
            with pytest.raises(ValueError, match=f"{script} scripts are not supported"):
                load_system("x")
        (tmp_path / script).unlink()


def test_install_script_goes_with_a_server_block(tmp_path) -> None:
    files = ("adapter.py", "connector.py", "README.md", "install")
    with _package(tmp_path, {**SELF_HOSTED, "server": SERVER}, files):
        assert lifecycle_kind("x") == "server"
    with _package(tmp_path, SELF_HOSTED, files):
        with pytest.raises(ValueError, match="install script needs a server block"):
            load_system("x")


def test_server_block_is_the_lifecycle(tmp_path) -> None:
    with _package(tmp_path, {**SELF_HOSTED, "server": SERVER}):
        assert lifecycle_kind("x") == "server"


@pytest.mark.parametrize("server,match", [
    ({"command": ["run"]}, "server.image is required"),
    ({"image": "example/x"}, "pinned"),
    ({"image": "example/x:latest"}, "pinned"),
    ({"image": "example/x:1", "command": "run"}, "server.command must be a list"),
    ({"image": "example/x:1", "command": ["a", 1]}, "list of strings"),
    ({"image": "example/x:1", "args": ["a", 1]}, "list of strings"),
    ({"image": "example/x:1", "command": ["a"], "args": ["b"]}, "not both"),
    ({"image": "example/x:1", "data": {"path": "rel"}}, "absolute"),
    ({"image": "example/x:1", "data": {"env": "X_DATA"}}, "server.data must be"),
    ({"image": "example/x:1", "data": {"path": "/d", "env": "X_DATA"}}, "server.data must be"),
    ({"image": "example/x:1", "data": {"path": "/d", "filesystem": "zfs"}}, "filesystem must be one of"),
    ({"image": "example/x:1", "port": 5555}, "unknown fields"),
    ({"image": "example/x:1", "env": {"A": 1}}, "server.env"),
    ({"image": "example/x:1", "user": "admin"}, "server.user"),
    ({"image": "example/x:1", "memory": "4g"}, "unknown fields"),
    ({"image": "example/x:1", "resources": {"gpus": 1}}, "unknown fields"),
    ({"image": "example/x:1", "resources": {"memory": 4}}, "wrong type"),
    ({"image": "example/x:1", "resources": {"memory": "lots"}}, "must be a size"),
    ({"image": "example/x:1", "resources": {"nofile": 0}}, "must be positive"),
    ({"image": "example/x:1", "resources": {"cpus": True}}, "wrong type"),
])
def test_server_block_validation(tmp_path, server, match) -> None:
    with _package(tmp_path, {**SELF_HOSTED, "server": server}):
        with pytest.raises(ValueError, match=match):
            load_system("x")


def test_server_block_accepts_every_field(tmp_path) -> None:
    server = {"image": "example/x:1", "args": ["-p", "{port}"], "data": {"path": "/d", "filesystem": "reflink"},
              "env": {"A": "{host}"}, "user": "root",
              "resources": {"memory": "8g", "cpus": 1.5, "shm_size": "512m", "nofile": 65536}}
    with _package(tmp_path, {**SELF_HOSTED, "server": server}):
        assert load_system("x")["server"] == server


def test_only_self_hosted_systems_have_a_server(tmp_path) -> None:
    hosted = {**SELF_HOSTED, "hosted": "yes", "server": SERVER}
    with _package(tmp_path, hosted):
        with pytest.raises(ValueError, match="only a self-hosted"):
            load_system("x")


def test_shipped_lifecycles() -> None:
    """Every self-hosted system we ship runs in a container; only Chronos
    also installs something on the host (its client library)."""
    catalog = system_catalog()
    kinds = {name: lifecycle_kind(name, meta) for name, meta in catalog.items()}
    containers = ("chronos", "dolt", "dolt_mysql", "file_copy", "matrixone", "seekdb")
    for name in containers:
        assert kinds[name] == "server", name
        assert not any((system_dir(name) / script).exists() for script in ("start", "check", "stop")), name
        assert (system_dir(name) / "install").exists() == (name == "chronos"), name
    assert catalog["file_copy"]["server"]["data"]["filesystem"] == "reflink"
    for name in ("neon", "xata", "tiger"):
        assert kinds[name] is None, name
