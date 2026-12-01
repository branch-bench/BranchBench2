"""Discover packaged database metadata without importing connectors.

Each system is a package ``dblib/systems/<key>/`` with ``system.json``, a
README and, to be benchmarked, ``adapter.py`` and ``connector.py``. A
self-hosted system may also say how its server is run, so that it can be
started unattended (see ``dblib/systems/lifecycle.py``): a ``"server"`` block
in ``system.json``, which names a container image. Without one it still works
with every engine command, against a server started by hand.
"""

from __future__ import annotations

import json
import re
from importlib.resources import files
from pathlib import Path

SYSTEM_KEY_RE = re.compile(r"[a-z][a-z0-9_]*")
ENV_NAME_RE = re.compile(r"[A-Z_][A-Z0-9_]*")
IDENTITY_FIELDS = ("system", "proprietary", "hosted", "tuned", "tags")
SYSTEM_FIELDS = (*IDENTITY_FIELDS, "requirements", "credentials")
OPTIONAL_FIELDS = ("server",)
# A system's server runs in a container. An optional ``install`` script beside
# the server block installs what the driver needs on the host (a client
# library, say); scripts that start a server on the host are not supported.
INSTALL_HOOK = "install"
RETIRED_SCRIPTS = ("start", "check", "stop")
# An image reference pinned to a tag or a digest ("latest" and untagged
# references would change under a published result).
IMAGE_RE = re.compile(r"[a-z0-9][a-z0-9._/-]*(:[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}|@sha256:[0-9a-f]{64})")
SERVER_FIELDS = {"image": str, "command": list, "args": list, "data": dict, "env": dict, "user": str,
                 "resources": dict}
DATA_FILESYSTEMS = ("reflink",)
# Container limits, each optional; without them the container has none.
RESOURCE_FIELDS = {"memory": str, "cpus": (int, float), "shm_size": str, "nofile": int}
SIZE_RE = re.compile(r"[1-9][0-9]*[bkmg]?")


def parse_server(server, source: Path) -> dict:
    """Validate a system.json "server" block: the container that runs a
    self-hosted system's server (dblib/systems/lifecycle.py runs it)."""
    if not isinstance(server, dict):
        raise ValueError(f"{source}: server must be an object")
    unknown = set(server) - set(SERVER_FIELDS)
    if unknown:
        raise ValueError(f"{source}: server has unknown fields {sorted(unknown)}; "
                         f"allowed: {sorted(SERVER_FIELDS)}")
    if "image" not in server:
        raise ValueError(f"{source}: server.image is required")
    for field, kind in SERVER_FIELDS.items():
        if field in server and not isinstance(server[field], kind):
            raise ValueError(f"{source}: server.{field} must be a {kind.__name__}")
    image = server["image"]
    if not IMAGE_RE.fullmatch(image) or image.endswith(":latest"):
        raise ValueError(f"{source}: server.image must be pinned to a tag or digest (not latest): {image!r}")
    if "command" in server and "args" in server:
        raise ValueError(f"{source}: give server.command (replaces the image's entrypoint) or "
                         "server.args (passed to it), not both")
    for field in ("command", "args"):
        if any(not isinstance(arg, str) for arg in server.get(field, [])):
            raise ValueError(f"{source}: server.{field} must be a list of strings")
    data = server.get("data")
    if data is not None:
        if not {"path"} <= set(data) <= {"path", "filesystem"} or not all(isinstance(v, str) for v in data.values()):
            raise ValueError(f"{source}: server.data must be {{\"path\": <directory in the container>}}, "
                             f"optionally with \"filesystem\": one of {list(DATA_FILESYSTEMS)}")
        if not data["path"].startswith("/"):
            raise ValueError(f"{source}: server.data.path must be an absolute path in the container")
        if data.get("filesystem", DATA_FILESYSTEMS[0]) not in DATA_FILESYSTEMS:
            raise ValueError(f"{source}: server.data.filesystem must be one of {list(DATA_FILESYSTEMS)}")
    for key, value in server.get("env", {}).items():
        if not ENV_NAME_RE.fullmatch(key) or not isinstance(value, str):
            raise ValueError(f"{source}: server.env must map variable names to strings")
    if server.get("user", "host") not in ("host", "root"):
        raise ValueError(f"{source}: server.user must be 'host' (the default) or 'root'")
    resources = server.get("resources", {})
    unknown = set(resources) - set(RESOURCE_FIELDS)
    if unknown:
        raise ValueError(f"{source}: server.resources has unknown fields {sorted(unknown)}; "
                         f"allowed: {sorted(RESOURCE_FIELDS)}")
    for field, value in resources.items():
        if isinstance(value, bool) or not isinstance(value, RESOURCE_FIELDS[field]):
            raise ValueError(f"{source}: server.resources.{field} has the wrong type")
        if field in ("memory", "shm_size") and not SIZE_RE.fullmatch(value):
            raise ValueError(f"{source}: server.resources.{field} must be a size such as \"8g\" or \"512m\"")
        if field in ("cpus", "nofile") and value <= 0:
            raise ValueError(f"{source}: server.resources.{field} must be positive")
    return server


def parse_system(raw: str | bytes, source: Path) -> dict:
    try:
        data = json.loads(raw)
    except (UnicodeError, json.JSONDecodeError) as error:
        raise ValueError(f"{source}: invalid JSON: {error}") from None
    if not isinstance(data, dict):
        raise ValueError(f"{source}: metadata must be a JSON object")
    if not set(SYSTEM_FIELDS) <= set(data) <= set(SYSTEM_FIELDS) | set(OPTIONAL_FIELDS):
        raise ValueError(f"{source}: metadata fields must be {list(SYSTEM_FIELDS)}, "
                         f"optionally with {list(OPTIONAL_FIELDS)}")
    for field in ("system", "requirements"):
        value = data[field]
        if not isinstance(value, str) or not value.strip() or not value.isprintable():
            raise ValueError(f"{source}: {field} must be non-empty printable text")
    for field in ("proprietary", "hosted", "tuned"):
        if data[field] not in ("yes", "no"):
            raise ValueError(f"{source}: {field} must be 'yes' or 'no'")
    tags = data["tags"]
    if (not isinstance(tags, list) or not tags
            or any(not isinstance(tag, str) or not tag.strip() or not tag.isprintable()
                   for tag in tags)):
        raise ValueError(f"{source}: tags must be a non-empty list of printable text")
    credentials = data["credentials"]
    if (not isinstance(credentials, list)
            or any(not isinstance(name, str) or not ENV_NAME_RE.fullmatch(name)
                   for name in credentials)
            or len(credentials) != len(set(credentials))):
        raise ValueError(f"{source}: credentials must be unique environment variable names")
    if data["hosted"] == "no" and credentials:
        raise ValueError(f"{source}: a self-hosted system cannot require service credentials")
    if "server" in data:
        if data["hosted"] != "no":
            raise ValueError(f"{source}: only a self-hosted system has a server block")
        parse_server(data["server"], source)
    return data


def system_dir(name: str) -> Path:
    if not SYSTEM_KEY_RE.fullmatch(name):
        raise ValueError(f"invalid system key {name!r}")
    return Path(str(files(__package__).joinpath(name)))


def load_system(name: str) -> dict:
    directory = system_dir(name)
    path = directory / "system.json"
    try:
        data = parse_system(path.read_bytes(), path)
    except OSError as error:
        raise ValueError(f"{path}: cannot read metadata: {error}") from None
    required = {"README.md"}
    implementation = {"adapter.py", "connector.py"}
    present = {file for file in implementation if (directory / file).is_file()}
    if present:
        required.update(implementation)
    if data["hosted"] == "no":
        required.update(implementation)
    missing = sorted(file for file in required if not (directory / file).is_file())
    if missing:
        raise ValueError(f"{directory}: missing required files: {', '.join(missing)}")
    retired = [script for script in RETIRED_SCRIPTS if (directory / script).is_file()]
    if retired:
        raise ValueError(f"{directory}: {', '.join(retired)} scripts are not supported; a self-hosted "
                         "system's server is the container in its system.json server block")
    if (directory / INSTALL_HOOK).is_file() and "server" not in data:
        raise ValueError(f"{directory}: an install script needs a server block (it installs what the "
                         "driver needs beside the server's container)")
    return data


def lifecycle_kind(name: str, meta: dict | None = None) -> str | None:
    """How a self-hosted system's server is run: "server" (the container in
    system.json), or None (no managed server: the system runs against a
    server started by hand, and the leaderboard cannot run it). Hosted
    systems have none."""
    meta = load_system(name) if meta is None else meta
    if meta["hosted"] != "no":
        return None
    return "server" if "server" in meta else None


def system_catalog() -> dict[str, dict]:
    root = Path(str(files(__package__)))
    names = sorted(path.name for path in root.iterdir()
                   if path.is_dir() and not path.name.startswith("_")
                   and (path / "system.json").is_file())
    return {name: load_system(name) for name in names}


def system_identity(meta: dict) -> dict:
    return {field: meta[field] for field in IDENTITY_FIELDS}
