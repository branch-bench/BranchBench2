# Backends

Each backend is a package in `dblib/systems/<key>/`: an adapter
(`adapter.py`, a `DBToolSuite` subclass implementing the hooks of
[api.md](api.md) on one system's branching primitives), a connector
(`connector.py`, which creates, loads and deletes the benchmark database),
`system.json` metadata, and a README with the system's setup and how each
operation is implemented. A self-hosted system may also say how its server
runs: a container image in `system.json` (the `server` block) or `start`,
`check` and `stop` scripts. [CONTRIBUTING.md](../CONTRIBUTING.md) describes
how to add one.

The adapter reports, per operation, whether it is **native** (the system's
own primitive), **composed** (several native primitives driven by the
adapter) or **simulated** (the adapter builds it from SQL). A run with
`DBFORK_NATIVE_ONLY=1` treats every simulated operation as unsupported.

| Backend key | System | In the paper | Server | Setup and details |
|---|---|---|---|---|
| `dolt` | Doltgres (Dolt, PostgreSQL protocol) | yes | container (`doltgres`) or `start` | [README](../dblib/systems/dolt/README.md) |
| `dolt_mysql` | Dolt (MySQL protocol) | yes | container (`dolt`) or `start` | [README](../dblib/systems/dolt_mysql/README.md) |
| `matrixone` | MatrixOne | yes | container (`matrixone`) or `start` | [README](../dblib/systems/matrixone/README.md) |
| `seekdb` | SeekDB (OceanBase) | yes | container (`seekdb`) or `start` | [README](../dblib/systems/seekdb/README.md) |
| `chronos` | Chronos (Python library over PostgreSQL) | yes | container (`chronos-postgres`) or `start`, plus `uv sync --extra chronos` | [README](../dblib/systems/chronos/README.md) |
| `neon` | Neon | yes | hosted (API key) | [README](../dblib/systems/neon/README.md) |
| `file_copy` | PostgreSQL 18 `CREATE DATABASE ... STRATEGY FILE_COPY` | yes (baseline) | PostgreSQL 18 on a reflink filesystem | [README](../dblib/systems/file_copy/README.md) |
| `bauplan` | Bauplan | no | hosted (API key) | [README](../dblib/systems/bauplan/README.md) |
| `xata` | Xata | experimental, not officially supported | hosted | [README](../dblib/systems/xata/README.md) |
| `terminusdb` | TerminusDB | experimental, not officially supported (microbenchmark only) | container or binary | [README](../dblib/systems/terminusdb/README.md) |
| `ik_db`, `ik_db_test`, `tiger` | leaderboard demonstration and mock entries | no | | READMEs in `dblib/systems/` |

What each backend supports:

| Backend | branch | commit/diff/log | merge | rebase/revert | reset | delete | commit refs | multi-branch exec | exec_async |
|---------|--------|-----------------|-------|---------------|-------|--------|-------------|-------------------|------------|
| `dolt`, `dolt_mysql` | yes | yes | yes | yes | yes | yes | yes | yes | yes |
| `neon` | yes | yes (LSN + log table) | yes (SQL three-way over postgres_fdw) | yes | yes (restore to LSN) | yes | yes | per-ref fallback | yes |
| `xata` (experimental) | yes | | | | | yes | | | yes |
| `seekdb` | yes | yes (SCN snapshots) | yes (SQL three-way) | yes | yes | yes | yes | yes | yes |
| `matrixone` | yes | yes (snapshots) | yes (DATA BRANCH MERGE) | yes | yes (diff-driven) | yes | yes | yes | yes |
| `bauplan` | yes | yes (tags) | yes (native; row-level on conflict) | yes | yes (branch from tag) | yes | yes | | |
| `file_copy` | yes (CREATE DATABASE clone) | yes (clone per commit + log table) | yes (SQL three-way over postgres_fdw) | yes | yes (drop + clone from the snapshot) | yes | yes | yes (postgres_fdw) | yes |
| `chronos` | yes (interval fork, metadata only) | yes (checkpoint + log table; diff as SQL over the interval tables) | yes (three-way over Chronos diffs) | yes | yes (diff-driven) | yes (deferred while children live) | yes (checkpoints) | yes (interval views) | |
| `terminusdb` (experimental, microbench only) | yes | commit: reads the head (every write commits); diff, log: yes | yes (`apply` of the diff since the common ancestor) | rebase: yes; revert: `apply` of the inverse diff | yes | yes | yes | | |

## Servers with Docker Compose

`docker-compose.yml` runs the servers that work in containers, at the
versions the paper evaluated:

```bash
docker compose up -d --wait doltgres      # or: dolt, matrixone, seekdb, chronos-postgres
docker compose up -d --wait               # all five
docker compose down                       # stop; data stays in ./compose-data
```

Ports match the adapters' defaults, so nothing else needs configuring when
the benchmark runs on the same host, except `PGSQL_USER=postgres` for
Chronos (the adapter defaults to the user that `dblib/systems/chronos/start`
runs PostgreSQL as). Override a host port
with `DOLTGRES_HOST_PORT`, `DOLT_HOST_PORT`, `MATRIXONE_HOST_PORT`,
`SEEKDB_HOST_PORT` or `CHRONOS_HOST_PORT` (and point the adapter at it, e.g.
`DOLT_PORT`), and a version with `DOLTGRES_VERSION`, `DOLT_VERSION`,
`MATRIXONE_VERSION`, `SEEKDB_VERSION` or `CHRONOS_PG_VERSION`. To measure
storage, set the backend's data-directory variable to the bind mount (see
[Environment variables](#environment-variables)). The data files are owned by root inside
the containers; remove them with
`docker run --rm -v "$PWD/compose-data:/d" postgres:18.6 sh -c 'rm -rf /d/*'`
or `sudo rm -rf compose-data`.

The SeekDB service sets `undo_retention = 86400` on first start
(`compose/seekdb-init/`), and the Chronos PostgreSQL runs with
`max_locks_per_transaction = 1024`; both are needed for full-size runs.

Each self-hosted system's lifecycle is the other way to run its server:

```bash
uv run python -m dblib.systems.lifecycle <key> start     # also: check, stop, status
```

runs its `server` container (with host networking, the data directory
bind-mounted from the host) or its `start`/`check`/`stop` scripts, keeping
the PID and logs in `DBFORK_STATE_DIR`.

## Environment variables

Every adapter reads its connection settings from the process environment;
nothing is read from files, so keep credentials out of configs. With the
servers from `docker-compose.yml` on the same host, the defaults below work
as they are (for Chronos, also set `PGSQL_USER=postgres`).

### Shared

| Variable | Default | Meaning |
|---|---|---|
| `DBFORK_SERVER_HOST` | `localhost` / `127.0.0.1` | Host of every local backend's server, unless the backend's own `*_HOST` is set |
| `DBFORK_SERVER_SSH` | (unset) | `user@host` for measuring storage with `du`/`df` over ssh when the servers run on another machine; per-backend `*_SSH` overrides it |
| `DBFORK_NATIVE_ONLY` | (unset) | `1`: every operation an adapter simulates is reported as unsupported (and ends a macrobenchmark run), so a run shows the engine's own primitives |
| `MACRO_SPILL_ROWS` | `200000` | Result rows held in memory before the collector spills them to the parquet file |
| `DBFORK_STATE_DIR` | | Where a system's `start`/`check`/`stop` scripts keep their PID and log files |

### Per backend

| Backend | Connection | Storage measurement | Other |
|---|---|---|---|
| `dolt` (Doltgres) | `DOLT_HOST`, `DOLT_PORT` (5432), `DOLT_USER` (postgres), `DOLT_PASSWORD` (password) | `DOLT_DATA_DIR` (the server's databases directory), `DOLT_SSH` | |
| `dolt_mysql` (Dolt) | `DOLT_MYSQL_HOST`, `DOLT_MYSQL_PORT` (3306), `DOLT_MYSQL_USER` (root), `DOLT_MYSQL_PASSWORD` (empty) | `DOLT_MYSQL_DATA_DIR`, `DOLT_MYSQL_SSH` | |
| `matrixone` | `MO_HOST`, `MO_PORT` (6001), `MO_USER` (root), `MO_PASSWORD` (111) | `MO_DATA_DIR` (the server's `mo-data`), `MO_SSH` | `MO_COUNT_CONFLICTS` (1) |
| `seekdb` | `SEEKDB_HOST`, `SEEKDB_PORT` (2881), `SEEKDB_USER` (root), `SEEKDB_PASSWORD` (empty) | `SEEKDB_DATA_DIR` (the server's `store`), `SEEKDB_SSH` | |
| `chronos` | `CHRONOS_HOST`, `CHRONOS_PORT`, else `PGSQL_HOST`, `PGSQL_PORT` (5433); `PGSQL_USER` (default: your OS user, the superuser `start` creates; `postgres` for the compose container), `PGSQL_PASSWORD` (empty) | from SQL, nothing to set | `CHRONOS_DEBUG_CONFLICTS` |
| `file_copy` | `FILE_COPY_HOST`, `FILE_COPY_PORT`, else `PGSQL_HOST`, `PGSQL_PORT` (5433); `PGSQL_USER`, `PGSQL_PASSWORD` as above | `PGSQL_DATA_DIR` (volume dedicated to the server), `FILE_COPY_SSH` | `FILE_COPY_STRATEGY`, `FILE_COPY_METHOD` (clone), `FILE_COPY_PARK_TIMEOUT_SEC` |
| `neon` | `NEON_API_KEY_ORG` (required), `NEON_ORG_ID`, `NEON_REGION`, `NEON_PG_VERSION` | from the Neon API and SQL | `NEON_COMPUTE_CU`, `NEON_ACTIVE_BUDGET`, `NEON_API_RATE_PER_MIN`, `NEON_API_BURST`, `NEON_BRANCH_SUSPEND_TIMEOUT_SEC`, `NEON_SUSPEND_ON_SWITCH`, `NEON_HISTORY_RETENTION_SEC` |
| `bauplan` | `BAUPLAN_API_KEY` (or `~/.bauplan/config.yaml`), `BAUPLAN_PROFILE`, `BAUPLAN_USERNAME`, `BAUPLAN_S3_URI`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` | | `BAUPLAN_SOURCE_REF`, `BAUPLAN_CLIENT_TIMEOUT`, `BAUPLAN_HISTORY_LIMIT`, `BAUPLAN_PUBLISH_RETRIES` |
| `xata` (experimental) | `XATA_API_KEY`, `XATA_ORGANIZATION_ID` | | |
| `terminusdb` (experimental) | `TERMINUSDB_URL`, `TERMINUSDB_USER`, `TERMINUSDB_PASSWORD`, `TERMINUSDB_TEAM` | `TERMINUSDB_STORAGE_DIR`, `TERMINUSDB_CONTAINER` | `TERMINUSDB_TIMEOUT_SEC`, `TERMINUSDB_LOAD_BATCH`, `TERMINUSDB_REUSE_LOAD` |

Defaults are in parentheses. Each system's README in `dblib/systems/<key>/`
explains its settings in context.

### Servers on other machines

To run the benchmark driver on a different machine from the servers, set
each backend's `*_HOST` to the server's address (or `DBFORK_SERVER_HOST`
for all of them), bind the servers to an address the driver can reach, and
give the driver passwordless ssh to the servers (`*_SSH` or
`DBFORK_SERVER_SSH`) if storage should be measured. The `*_DATA_DIR`
variables are then paths on the server machine.

### Example

```bash
# Neon (hosted): API key of the organization the benchmark creates projects in
export NEON_API_KEY_ORG=...

# PostgreSQL 18 server of the file_copy backend (reflink filesystem, see its README)
export PGSQL_DATA_DIR=/mnt/pgbench

# Storage measurement for the docker-compose servers on this host
# (absolute paths: the scripts run from wherever they are started)
export DOLT_DATA_DIR=/path/to/repo/compose-data/doltgres
export DOLT_MYSQL_DATA_DIR=/path/to/repo/compose-data/dolt
export MO_DATA_DIR=/path/to/repo/compose-data/matrixone
export SEEKDB_DATA_DIR=/path/to/repo/compose-data/seekdb/store
```
