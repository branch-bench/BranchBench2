"""scripts/load_env.sh: the run_*.sh scripts take settings from <repo>/.env,
and the environment wins, also when it sets a variable to nothing."""

import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ("run_macrobench.sh", "run_macro_all.sh", "run_micro_verbs.sh",
           "run_single_thread_bench.sh", "run_throughput_bench.sh")


def load(tmp_path: Path, dotenv: str | None, env: dict[str, str]) -> dict[str, str]:
    (tmp_path / "scripts").mkdir()
    shutil.copy(ROOT / "scripts" / "load_env.sh", tmp_path / "scripts" / "load_env.sh")
    if dotenv is not None:
        (tmp_path / ".env").write_text(dotenv)
    script = 'set -euo pipefail; source "$1/scripts/load_env.sh"; env -0'
    out = subprocess.run(["bash", "-c", script, "bash", str(tmp_path)], env={"PATH": "/usr/bin:/bin", **env},
                         capture_output=True, text=True, check=True).stdout
    return dict(item.split("=", 1) for item in out.split("\0") if "=" in item)


def test_dotenv_lines_are_exported(tmp_path):
    got = load(tmp_path, '# a comment\nDOLT_PORT=15432\nPGSQL_PASSWORD="se cret"\n\nnot a setting\nMO_HOST=10.0.0.7', {})
    assert got["DOLT_PORT"] == "15432"
    assert got["PGSQL_PASSWORD"] == "se cret"          # surrounding quotes are dropped
    assert got["MO_HOST"] == "10.0.0.7"                # a last line without a newline counts
    assert not any(name.startswith("_") and name != "_" for name in got)   # the loader leaves nothing behind


def test_the_environment_wins_even_when_empty(tmp_path):
    got = load(tmp_path, "DOLT_PORT=15432\nDOLT_SSH=ubuntu@10.0.0.5\n", {"DOLT_PORT": "5432", "DOLT_SSH": ""})
    assert got["DOLT_PORT"] == "5432"
    assert got["DOLT_SSH"] == ""                       # switched off for this run


def test_no_dotenv_is_fine(tmp_path):
    assert "DOLT_PORT" not in load(tmp_path, None, {})


def test_every_run_script_loads_it():
    for name in SCRIPTS:
        text = (ROOT / "scripts" / name).read_text()
        assert "load_env.sh" in text, name
        assert '"$REPO/.env"' not in text and "grep -E" not in text.split("load_env.sh")[0], name
