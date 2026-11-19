"""Discover packaged database metadata without importing connectors.

Each system is a package ``dblib/systems/<key>/`` with ``system.json``, a
README and, to be benchmarked, ``adapter.py`` and ``connector.py``. A
self-hosted system may also say how its server is run, so that the
leaderboard can run it unattended (see ``dblib/systems/lifecycle.py``):
either a ``"server"`` block in ``system.json`` (a container image) or its
own ``start``/``check``/``stop`` scripts. Without either it still works with
every engine command, against a server started by hand.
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
LIFECYCLE_SCRIPTS = ("start", "check", "stop")
# An image reference pinned to a tag or a digest ("latest" and untagged
# references would change under a published result).
IMAGE_RE = re.compile(r"[a-z0-9][a-z0-9._/-]*(:[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}|@sha256:[0-9a-f]{64})")
SERVER_FIELDS = {"image": str, "command": list, "port": int, "port_env": str, "data": dict,
                 "env": dict, "user": str}


def parse_server(server, source: Path) -> dict:
    """Validate a system.json "server" block: the container that runs a
    self-hosted system's server (dblib/systems/lifecycle.py runs it)."""
    if not isinstance(server, dict):
        raise ValueError(f"{source}: server must be an object")
    unknown = set(server) - set(SERVER_FIELDS)
    if unknown:
        raise ValueError(f"{source}: server has unknown fields {sorted(unknown)}; "
                         f"allowed: {sorted(SERVER_FIELDS)}")
    for field in ("image", "port"):
        if field not in server:
            raise ValueError(f"{source}: server.{field} is required")
    for field, kind in SERVER_FIELDS.items():
        if field in server and (not isinstance(server[field], kind) or isinstance(server[field], bool)):
            raise ValueError(f"{source}: server.{field} must be a {kind.__name__}")
    image = server["image"]
    if not IMAGE_RE.fullmatch(image) or image.endswith(":latest"):
        raise ValueError(f"{source}: server.image must be pinned to a tag or digest (not latest): {image!r}")
    if not 1 <= server["port"] <= 65535:
        raise ValueError(f"{source}: server.port must be a TCP port")
    command = server.get("command", [])
    if any(not isinstance(arg, str) for arg in command):
        raise ValueError(f"{source}: server.command must be a list of strings")
    data = server.get("data")
    if data is not None:
        if set(data) != {"path", "env"} or not all(isinstance(data[k], str) for k in data):
            raise ValueError(f"{source}: server.data must be {{\"path\": <directory in the container>, "
                             "\"env\": <variable the adapter reads it from>}")
        if not data["path"].startswith("/"):
            raise ValueError(f"{source}: server.data.path must be an absolute path in the container")
        if not ENV_NAME_RE.fullmatch(data["env"]):
            raise ValueError(f"{source}: server.data.env must be an environment variable name")
    if "port_env" in server and not ENV_NAME_RE.fullmatch(server["port_env"]):
        raise ValueError(f"{source}: server.port_env must be an environment variable name")
    for key, value in server.get("env", {}).items():
        if not ENV_NAME_RE.fullmatch(key) or not isinstance(value, str):
            raise ValueError(f"{source}: server.env must map variable names to strings")
    if server.get("user", "host") not in ("host", "root"):
        raise ValueError(f"{source}: server.user must be 'host' (the default) or 'root'")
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
    scripts = [script for script in LIFECYCLE_SCRIPTS if (directory / script).is_file()]
    if scripts and len(scripts) != len(LIFECYCLE_SCRIPTS):
        raise ValueError(f"{directory}: lifecycle scripts need all of {', '.join(LIFECYCLE_SCRIPTS)}; "
                         f"missing: {', '.join(s for s in LIFECYCLE_SCRIPTS if s not in scripts)}")
    if scripts and "server" in data:
        raise ValueError(f"{directory}: give either lifecycle scripts or a server block, not both")
    if scripts and data["hosted"] != "no":
        raise ValueError(f"{directory}: only a self-hosted system has lifecycle scripts")
    return data


def lifecycle_kind(name: str, meta: dict | None = None) -> str | None:
    """How a self-hosted system's server is run: "server" (the container in
    system.json), "scripts" (its own start/check/stop), or None (no managed
    server: the system runs against a server started by hand, and the
    leaderboard cannot run it). Hosted systems have none."""
    meta = load_system(name) if meta is None else meta
    if meta["hosted"] != "no":
        return None
    if "server" in meta:
        return "server"
    if all((system_dir(name) / script).is_file() for script in LIFECYCLE_SCRIPTS):
        return "scripts"
    return None


def system_catalog() -> dict[str, dict]:
    root = Path(str(files(__package__)))
    names = sorted(path.name for path in root.iterdir()
                   if path.is_dir() and not path.name.startswith("_")
                   and (path / "system.json").is_file())
    return {name: load_system(name) for name in names}


def system_identity(meta: dict) -> dict:
    return {field: meta[field] for field in IDENTITY_FIELDS}
