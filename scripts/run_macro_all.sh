#!/usr/bin/env bash
# Run all six macrobench scenarios on every backend, into a fresh dated
# result directory, starting and stopping the local servers as needed.
#
# Usage:
#   ./scripts/run_macro_all.sh [--mini] [--max-runtime-sec N] [--outroot DIR] \
#       [--no-manage-servers] [--storage-sample-interval SEC] [--measure-storage] \
#       [--scenarios a,b,...] [--native-only] [--seed N] [--parallel] [--colocate-drivers] [backend ...]
#
#   backend ...   subset of: dolt dolt_mysql seekdb matrixone neon file_copy chronos
#                 (default: all seven; bauplan and xata are not run by default)
#   --scenarios   comma-separated subset of the registered scenarios
#                 (python -m macrobench.scenarios --list; default: all of them)
#   --native-only every operation an adapter simulates runs as unsupported and
#                 ends its run (DBFORK_NATIVE_ONLY=1), to measure the engines' own primitives
#   --parallel    run the backends at the same time, each going through its
#                 scenarios in order (for one server per machine, or Neon next
#                 to local servers); implies --no-manage-servers, so every
#                 server must already be up. Neon counts as one backend and
#                 should not be run twice at once (its quotas are per project).
#
# Results land in <outroot>/<backend>/ with one log per run under
# <outroot>/logs/ and a driver log with start/end stamps. The default
# outroot is run_stats/macro_<UTC date>; if that exists already, a
# _<HHMM> suffix is added so an earlier set is never overwritten.
#
# Servers: before a local backend's runs, if its port is not listening, its
# server is started in its container (python -m dblib.systems.lifecycle
# <backend> start; needs Docker), and a container this script started is
# stopped after that backend's runs (and on Ctrl-C / exit). A server that
# was already running is used as is and left running. --no-manage-servers
# skips all of that and only checks reachability. file_copy's data directory
# (PGSQL_DATA_DIR) must be on a filesystem that can clone files (XFS with
# reflink, or btrfs), or its container refuses to start. Neon is remote and
# needs NEON_API_KEY_ORG. Settings come from the environment or <repo>/.env
# (scripts/load_env.sh; the environment wins).
# Ports and data directories are the adapters' (guides/backends.md); the
# container listens on that port and stores its data in that directory.
# Remote servers: with DBFORK_SERVER_HOST=<ip> (environment or .env) the
# servers are on another machine, or one per machine with each backend's
# own host variable (DOLT_HOST, DOLT_MYSQL_HOST, SEEKDB_HOST, MO_HOST,
# FILE_COPY_HOST, CHRONOS_HOST; PGSQL_HOST in .env must be changed too).
# Remote servers are only probed, never started or stopped.
# Co-located driver: by default every driver process runs here, so a
# client-side library such as Chronos pays the network round trip on each
# of its versioning statements (the deployment where the application is
# not on the database host). --colocate-drivers runs a backend's driver on
# the machine named by <BACKEND>_DRIVER_SSH (e.g. CHRONOS_DRIVER_SSH=
# dbf-chronos in .env) instead, next to its server, which is Chronos's
# best case and the layout its authors evaluate. That machine needs a copy
# of the repo with its own .venv and .env (scripts/remote/setup_driver.sh
# <backend>); results are rsynced back after every scenario and the log is
# streamed here, so progress.sh works unchanged. The driver log records
# which layout ran (START ... (driver on <host>) / colocate_drivers=...).
# DBFORK_SERVER_SSH=user@host (or DOLT_SSH, DOLT_MYSQL_SSH, SEEKDB_SSH,
# MO_SSH, FILE_COPY_SSH per machine) lets the storage measurements run
# du/df there.
#
# Storage: every run records the backend's storage size at four workflow
# points (after setup, after the workflow, after GC, after cleanup) and
# samples it every 5 s during the scenario (--storage-sample-interval
# changes that; 0 turns sampling off). --measure-storage additionally
# measures around every branch operation and exec on the local backends (two directory
# walks per operation, slow, and not attributable under concurrent workers)
# and on Neon fetches the project's consumption metrics after the run,
# which waits 15 min for them to appear. Off by default.
#
# Run from the repo root inside tmux: a full set takes hours.

# The whole script is one { ... } block: bash parses it completely before
# running it, so editing this file during a sweep cannot break the run in
# progress (bash otherwise reads scripts incrementally by byte offset).
{
set -uo pipefail
cd "$(dirname "$0")/.."
REPO="$PWD"
# Settings from <repo>/.env; the environment wins (scripts/load_env.sh).
source "$REPO/scripts/load_env.sh"

MINI=""
MAX_RUNTIME_SEC=14400
SEED=""
OUTROOT=""
MANAGE_SERVERS=true
PARALLEL=false
COLOCATE_DRIVERS=false
STORAGE_FLAGS=(--storage-sample-interval 5)
SCENARIOS=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --mini)              MINI="--mini"; shift ;;
        --max-runtime-sec)   MAX_RUNTIME_SEC="$2"; shift 2 ;;
        --outroot)           OUTROOT="$2"; shift 2 ;;
        --no-manage-servers) MANAGE_SERVERS=false; shift ;;
        --storage-sample-interval) STORAGE_FLAGS=(--storage-sample-interval "$2"); shift 2 ;;
        --measure-storage)   STORAGE_FLAGS+=(--measure-storage); shift ;;
        --scenarios)         IFS=',' read -r -a SCENARIOS <<< "$2"; shift 2 ;;
        --native-only)       STORAGE_FLAGS+=(--native-only); shift ;;
        --seed)              STORAGE_FLAGS+=(--seed "$2"); SEED="$2"; shift 2 ;;
        --parallel)          PARALLEL=true; MANAGE_SERVERS=false; shift ;;
        --colocate-drivers)  COLOCATE_DRIVERS=true; shift ;;
        --*)                 echo "unknown option $1"; exit 1 ;;
        *)                   break ;;
    esac
done

BACKENDS=("$@")
if [[ ${#BACKENDS[@]} -eq 0 ]]; then
    BACKENDS=(dolt dolt_mysql seekdb matrixone neon file_copy chronos)
fi
# Scenario keys come from the registry (examples are valid by name, not run by default).
KNOWN_SCENARIOS=" $(uv run -q python -m macrobench.scenarios --list --examples | tr '\n' ' ') "
if [[ ${#SCENARIOS[@]} -eq 0 ]]; then
    mapfile -t SCENARIOS < <(uv run -q python -m macrobench.scenarios --list)
fi
for sc in "${SCENARIOS[@]}"; do
    [[ "$KNOWN_SCENARIOS" == *" $sc "* ]] || { echo "unknown scenario '$sc' (known:$KNOWN_SCENARIOS)"; exit 1; }
done

if [[ -z "$OUTROOT" ]]; then
    OUTROOT="run_stats/macro_$(date -u +%Y%m%d)${MINI:+_mini}"
    if [[ -e "$OUTROOT" ]]; then
        OUTROOT="${OUTROOT}_$(date -u +%H%M)"
    fi
fi
mkdir -p "$OUTROOT/logs"
DRIVER="$OUTROOT/logs/_driver.log"

stamp() { date -u +%FT%TZ; }
log()   { echo "=== $* $(stamp)" | tee -a "$DRIVER"; }

# --------------------------------------------------------------------------
# Local servers
# --------------------------------------------------------------------------

# PostgreSQL settings of file_copy and chronos (the defaults are the adapters').
# A setting from the environment (which load_env.sh filled from .env), else the default.
envval() { echo "${!1:-${2:-}}"; }
PGSQL_HOST=$(envval PGSQL_HOST 127.0.0.1)
PGSQL_PORT=${PGSQL_PORT:-5433}
PGSQL_USER=${PGSQL_USER:-postgres}
PGSQL_PASSWORD=${PGSQL_PASSWORD:-}
SERVER_HOST=${DBFORK_SERVER_HOST:-$(envval DBFORK_SERVER_HOST 127.0.0.1)}
export DBFORK_SERVER_HOST="$SERVER_HOST"
[[ -n "${DBFORK_SERVER_SSH:-}" ]] || DBFORK_SERVER_SSH=$(envval DBFORK_SERVER_SSH "")
[[ -n "$DBFORK_SERVER_SSH" ]] && export DBFORK_SERVER_SSH
# Host of one backend's server: its own variable (DOLT_HOST, DOLT_MYSQL_HOST,
# SEEKDB_HOST, MO_HOST, FILE_COPY_HOST/CHRONOS_HOST then PGSQL_HOST), else
# DBFORK_SERVER_HOST, so each server may sit on its own machine.
host_of() {
    local v
    case "$1" in
        dolt)       v=${DOLT_HOST:-$(envval DOLT_HOST "")} ;;
        dolt_mysql) v=${DOLT_MYSQL_HOST:-$(envval DOLT_MYSQL_HOST "")} ;;
        seekdb)     v=${SEEKDB_HOST:-$(envval SEEKDB_HOST "")} ;;
        matrixone)  v=${MO_HOST:-$(envval MO_HOST "")} ;;
        file_copy)  v=${FILE_COPY_HOST:-$(envval FILE_COPY_HOST "")}; v=${v:-$PGSQL_HOST} ;;
        chronos)    v=${CHRONOS_HOST:-$(envval CHRONOS_HOST "")}; v=${v:-$PGSQL_HOST} ;;
    esac
    echo "${v:-$SERVER_HOST}"
}
is_local_host() { [[ "$1" == 127.0.0.1 || "$1" == localhost ]]; }
backend_local() { is_local_host "$(host_of "$1")"; }

# Port each local backend's adapter connects to; neon is remote.
port_of() {
    case "$1" in
        dolt)       echo "${DOLT_PORT:-5432}" ;;
        dolt_mysql) echo "${DOLT_MYSQL_PORT:-3306}" ;;
        seekdb)     echo "${SEEKDB_PORT:-2881}" ;;
        matrixone)  echo "${MO_PORT:-6001}" ;;
        file_copy)  echo "${FILE_COPY_PORT:-$PGSQL_PORT}" ;;
        chronos)    echo "${CHRONOS_PORT:-$PGSQL_PORT}" ;;
        *)          echo "" ;;
    esac
}

# Takes a backend. A remote server cannot be inspected with ss; probe()
# decides there.
listening() { backend_local "$1" || return 0; ss -ltn 2>/dev/null | grep -q ":$(port_of "$1") "; }

# A real connection + query, since a port can accept before the server is
# ready to serve (SeekDB and MatrixOne bootstrap for a while after binding).
probe() {
    case "$1" in
        dolt)
            uv run python -c "import psycopg2; c=psycopg2.connect(host='$(host_of dolt)', port=$(port_of dolt), user='postgres', password='password', dbname='postgres', connect_timeout=5); c.cursor().execute('SELECT 1')" ;;
        dolt_mysql)
            uv run python -c "import pymysql; pymysql.connect(host='$(host_of dolt_mysql)', port=$(port_of dolt_mysql), user='root', password='', connect_timeout=5).cursor().execute('SELECT 1')" ;;
        seekdb)
            uv run python -c "import pymysql; pymysql.connect(host='$(host_of seekdb)', port=$(port_of seekdb), user='root', password='', connect_timeout=5).cursor().execute('SELECT 1')" ;;
        matrixone)
            uv run python -c "import pymysql; pymysql.connect(host='$(host_of matrixone)', port=$(port_of matrixone), user='root', password='111', connect_timeout=5).cursor().execute('SELECT 1')" ;;
        file_copy|chronos)
            PGHOST="$(host_of "$1")" PGPORT="$(port_of "$1")" PGUSER="$PGSQL_USER" PGPASSWORD="$PGSQL_PASSWORD" \
                uv run python -c "import psycopg2; psycopg2.connect(dbname='postgres', connect_timeout=5).cursor().execute('SELECT 1')" ;;
        *) return 1 ;;
    esac
} 2>/dev/null

# Backends whose container this script started.
STARTED=()

# Start a backend's container (the server block of its system.json) and wait
# until it serves.
start_server() {
    local b="$1" slog i
    slog="$OUTROOT/logs/${b}_server.log"
    log "STARTING the $b container on :$(port_of "$b") (log: $slog)"
    if ! uv run -q python -m dblib.systems.lifecycle "$b" install >> "$slog" 2>&1; then
        log "FAILED to install $b (see $slog)"
        return 1
    fi
    STARTED+=("$b")
    if ! uv run -q python -m dblib.systems.lifecycle "$b" start >> "$slog" 2>&1; then
        log "FAILED to start the $b container: $(tail -n 1 "$slog")"
        return 1
    fi
    # check asks the server for its version: SeekDB and MatrixOne bootstrap
    # for a while after binding.
    for i in $(seq 1 120); do
        if uv run -q python -m dblib.systems.lifecycle "$b" check >> "$slog" 2>&1; then
            log "READY $b after ~$((i * 2))s"
            return 0
        fi
        sleep 2
    done
    log "FAILED $b container not ready after 240s (see $slog)"
    return 1
}

# Takes a backend. The container is removed; its data stays in the
# adapter's data directory.
stop_server() {
    local b="$1"
    log "STOPPING the $b container"
    uv run -q python -m dblib.systems.lifecycle "$b" stop >> "$OUTROOT/logs/${b}_server.log" 2>&1 \
        && log "STOPPED $b" || log "FAILED to stop $b (see logs/${b}_server.log)"
}

stop_started() {
    local b
    for b in "${STARTED[@]+"${STARTED[@]}"}"; do
        stop_server "$b"
    done
    STARTED=()
}
trap stop_started EXIT

# Ensure the backend is usable; starts its server when allowed.
ensure_backend() {
    local b="$1"
    if [[ "$b" == neon ]]; then
        [[ -n "${NEON_API_KEY_ORG:-$(envval NEON_API_KEY_ORG)}" ]] && return 0
        log "SKIP neon: NEON_API_KEY_ORG is not set"
        return 1
    fi
    if listening "$b"; then
        if probe "$b"; then
            log "USING running $b server on $(host_of "$b"):$(port_of "$b") (left running at the end)"
            return 0
        fi
        log "SKIP $b: $(host_of "$b"):$(port_of "$b") is open but a query failed"
        return 1
    fi
    if ! backend_local "$b"; then
        log "SKIP $b: $(host_of "$b"):$(port_of "$b") did not answer (remote servers are not started from here)"
        return 1
    fi
    if ! $MANAGE_SERVERS; then
        log "SKIP $b: not listening on :$(port_of "$b") and --no-manage-servers given"
        return 1
    fi
    start_server "$b"
}

# --------------------------------------------------------------------------
# Runs
# --------------------------------------------------------------------------

# ssh target of the machine that runs a backend's driver process, if not here.
driver_of() {
    $COLOCATE_DRIVERS || return 0
    local v; v="$(echo "$1" | tr '[:lower:]' '[:upper:]')_DRIVER_SSH"
    echo "${!v:-$(envval "$v" "")}"
}
REMOTE_REPO="${DBFORK_REMOTE_REPO:-db-fork}"   # repo path on a driver machine, relative to its $HOME

run_scenarios() {
    local b="$1" s rc drv
    drv="$(driver_of "$b")"
    for s in "${SCENARIOS[@]}"; do
        if [[ -n "$drv" ]]; then
            log "START $s $b (driver on $drv)"
            mkdir -p "$OUTROOT/$b"
            ssh -o BatchMode=yes -o ServerAliveInterval=60 -o ServerAliveCountMax=10 "$drv" \
                "export PATH=\$HOME/.local/bin:\$PATH; cd '$REMOTE_REPO' && mkdir -p '$OUTROOT/$b' && ./scripts/run_macrobench.sh $MINI --outdir '$OUTROOT/$b' \
                 --max-runtime-sec '$MAX_RUNTIME_SEC' ${STORAGE_FLAGS[*]} '$s' '$b'" > "$OUTROOT/logs/${s}_${b}.log" 2>&1
            rc=$?
            rsync -az "$drv:$REMOTE_REPO/$OUTROOT/$b/" "$OUTROOT/$b/" >> "$OUTROOT/logs/${s}_${b}.log" 2>&1 \
                || log "WARN $s $b: rsync of the results from $drv failed"
        else
            log "START $s $b"
            ./scripts/run_macrobench.sh $MINI --outdir "$OUTROOT/$b" --max-runtime-sec "$MAX_RUNTIME_SEC" \
                "${STORAGE_FLAGS[@]}" "$s" "$b" > "$OUTROOT/logs/${s}_${b}.log" 2>&1
            rc=$?
        fi
        log "END $s $b rc=$rc"
    done
}

log "RUN SET outroot=$OUTROOT backends=${BACKENDS[*]} mini=${MINI:-no} cap=${MAX_RUNTIME_SEC}s seed=${SEED:-config} manage_servers=$MANAGE_SERVERS parallel=$PARALLEL colocate_drivers=$COLOCATE_DRIVERS"
if $PARALLEL; then
    PIDS=()
    for b in "${BACKENDS[@]}"; do
        ensure_backend "$b" || continue
        run_scenarios "$b" &
        PIDS+=($!)
        log "LAUNCHED $b pid=$!"
    done
    wait "${PIDS[@]+"${PIDS[@]}"}"
    log "ALL DONE"
    exit 0
fi
for idx in "${!BACKENDS[@]}"; do
    b="${BACKENDS[$idx]}"
    ensure_backend "$b" || continue
    run_scenarios "$b"
    # Stop the container this script started for this backend.
    for i in "${!STARTED[@]}"; do
        if [[ "${STARTED[$i]}" == "$b" ]]; then
            stop_server "$b"
            unset 'STARTED[i]'
        fi
    done
    STARTED=("${STARTED[@]+"${STARTED[@]}"}")
done
log "ALL DONE"

exit
}
