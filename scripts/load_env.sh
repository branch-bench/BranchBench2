# Sourced by the run_*.sh scripts: export the KEY=value lines of <repo>/.env,
# so the settings of guides/backends.md can be kept there.
#
# A variable that is already set in the environment wins, also when it is set
# to nothing: `DOLT_SSH= ./scripts/run_macrobench.sh ...` switches a .env
# setting off for one run. The Python entry points do not read .env; give
# them the file with `uv run --env-file .env python -m ...`.
_env_file="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/.env"
if [[ -f "$_env_file" ]]; then
    while IFS= read -r _line || [[ -n "$_line" ]]; do
        [[ "$_line" =~ ^[A-Za-z_][A-Za-z0-9_]*= ]] || continue
        _k=${_line%%=*}; _v=${_line#*=}; _v=${_v%\"}; _v=${_v#\"}
        [[ -n "${!_k+set}" ]] || export "$_k=$_v"
    done < "$_env_file"
fi
unset _env_file _line _k _v
