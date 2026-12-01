# Backends

Each backend is a package in `dblib/systems/<key>/`: an adapter
(`adapter.py`, a `DBToolSuite` subclass implementing the hooks of
[api.md](api.md) on one system's branching primitives), a connector
(`connector.py`, which creates, loads and deletes the benchmark database),
`system.json` metadata, and a README with the system's setup and how each
operation is implemented. A self-hosted system also says how its server
runs: a container image in `system.json` (the `server` block), which
`python -m dblib.systems.lifecycle` starts. [CONTRIBUTING.md](../CONTRIBUTING.md)
describes how to add one.

The adapter reports, per operation, whether it is **native** (the system's
own primitive), **composed** (several native primitives driven by the
adapter) or **simulated** (the adapter builds it from SQL). A run with
`DBFORK_NATIVE_ONLY=1` treats every simulated or composed operation as unsupported.

| Backend key | System | In the paper | Server | Setup and details |
|---|---|---|---|---|
| `dolt` | Doltgres (Dolt, PostgreSQL protocol) | yes | container, `dolthub/doltgresql:1.5.0` | [README](../dblib/systems/dolt/README.md) |
| `dolt_mysql` | Dolt (MySQL protocol) | yes | container, `dolthub/dolt-sql-server:2.4.2` | [README](../dblib/systems/dolt_mysql/README.md) |
| `matrixone` | MatrixOne | yes | container, `matrixorigin/matrixone:4.2.5` | [README](../dblib/systems/matrixone/README.md) |
| `seekdb` | SeekDB (OceanBase) | yes | container, `oceanbase/seekdb:1.4.0` | [README](../dblib/systems/seekdb/README.md) |
| `chronos` | Chronos (Python library over PostgreSQL) | yes | container, `postgres:18.6`, plus the library (`uv sync --extra chronos`) | [README](../dblib/systems/chronos/README.md) |
| `neon` | Neon | yes | hosted (API key) | [README](../dblib/systems/neon/README.md) |
| `file_copy` | PostgreSQL 18 `CREATE DATABASE ... STRATEGY FILE_COPY` | yes (baseline) | container, `postgres:18.6`, data directory on a filesystem that can clone files | [README](../dblib/systems/file_copy/README.md) |
| `bauplan` | Bauplan | no | hosted (API key) | [README](../dblib/systems/bauplan/README.md) |
| `xata` | Xata | experimental, not officially supported | hosted | [README](../dblib/systems/xata/README.md) |
| `terminusdb` | TerminusDB | experimental, not officially supported (microbenchmark only) | started by hand | [README](../dblib/systems/terminusdb/README.md) |
| `tiger` | leaderboard metadata-only entry (no adapter) | no | | [README](../dblib/systems/tiger/README.md) |

What each backend supports:

| Backend | branch | commit/diff/log | merge | rebase/revert | reset | delete | commit refs | multi-branch exec | exec_async |
|---------|--------|-----------------|-------|---------------|-------|--------|-------------|-------------------|------------|
| `dolt`, `dolt_mysql` | yes | yes | yes | yes | yes | yes | yes | yes | yes |
| `neon` | yes | yes (LSN + log table) | yes (SQL three-way over postgres_fdw) | yes | yes (restore to LSN) | yes | yes | no (scenarios fall back to one exec per ref) | yes |
| `xata` (experimental) | yes | | | | | yes | | | yes |
| `seekdb` | yes | yes (SCN snapshots) | yes (SQL three-way) | yes | yes | yes | yes | yes | yes |
| `matrixone` | yes | yes (snapshots) | yes (DATA BRANCH MERGE) | yes | yes (diff-driven) | yes | yes | yes | yes |
| `bauplan` | yes | yes (tags) | yes (native; row-level on conflict) | yes | yes (branch from tag) | yes | yes | | |
| `file_copy` | yes (CREATE DATABASE clone) | yes (clone per commit + log table) | yes (SQL three-way over postgres_fdw) | yes | yes (drop + clone from the snapshot) | yes | yes | yes (postgres_fdw) | yes |
| `chronos` | yes (interval fork, metadata only) | yes (checkpoint + log table; diff as SQL over the interval tables) | yes (three-way over Chronos diffs) | yes | yes (diff-driven) | yes (deferred while children live) | yes (checkpoints) | yes (interval views) | |
| `terminusdb` (experimental, microbench only) | yes | commit: reads the head (every write commits); diff, log: yes | yes (`apply` of the diff since the common ancestor) | rebase: yes; revert: `apply` of the inverse diff | yes | yes | yes | | |

## Starting a server

Every self-hosted backend's server runs in its own container, the one its
`system.json` names. The only requirement is Docker (the user running the
benchmark must be able to run `docker`):

```bash
uv run python -m dblib.systems.lifecycle dolt start --wait   # pulls the image, starts it, waits until it answers
uv run python -m dblib.systems.lifecycle dolt status
uv run python -m dblib.systems.lifecycle dolt stop           # the data directory stays
```

The keys are `dolt`, `dolt_mysql`, `matrixone`, `seekdb`, `chronos` and
`file_copy`. `install`
pulls the image without starting it; for Chronos it also builds the Chronos
library the driver imports. The steps are `install`, `start`, `check`, `stop`
and `status`.

How the container runs:

- **Port and data directory are the adapter's.** The server listens on the
  port the adapter connects to and keeps its data in the directory the
  adapter measures storage in (the `*_PORT` and `*_DATA_DIR` variables
  [below](#environment-variables), with their defaults). There is nothing
  else to set for storage measurement.
- **Host networking, no port mapping**, so a benchmark sees the same network
  path as with a server process on the host. The server binds 127.0.0.1;
  set `DBFORK_BIND_HOST=0.0.0.0` to serve a driver on another machine.
- **Your user owns the data.** The container runs as the calling user, so
  the data directory can be inspected and removed without `sudo`.
- **No CPU or memory limit** unless the system's `server.resources` sets one
  ([CONTRIBUTING.md](../CONTRIBUTING.md)). The PID is kept in
  `DBFORK_STATE_DIR`; `docker logs branchbench-<key>` shows the server log.

Two backends need more than Docker:

- **`file_copy`** clones databases as files, so its data directory
  (`PGSQL_DATA_DIR`) must be on a filesystem that can clone files: XFS with
  reflink, or btrfs. `start` checks this and refuses otherwise; the system's
  [README](../dblib/systems/file_copy/README.md) shows how to make such a
  volume.
- **`chronos`** is a Python library on a PostgreSQL server; `install` (or
  `uv sync --extra chronos`) builds the library.

`chronos` and `file_copy` both default to port 5433: to run them at the same
time, give one of them another port (`CHRONOS_PORT` or `FILE_COPY_PORT`).

## Environment variables

Every adapter reads its settings from the process environment. All of the
variables below can be kept in a `.env` file at the repository root
(`KEY=value` lines; it is git-ignored, so credentials stay out of configs
and commits):

- **The `scripts/run_*.sh` wrappers load `.env` themselves.** A variable
  already set in the environment wins, also when it is set to nothing, so
  `DOLT_SSH= ./scripts/run_macrobench.sh ...` switches a `.env` setting off
  for one run.
- **The Python entry points do not read it**: `python -m macrobench.runner`,
  `python -m microbench.verbs`, `python -m dblib.systems.lifecycle`, the MCP
  server, and your own code calling `dblib.open_backend()`. Give them the
  file with uv, `uv run --env-file .env python -m ...`, or export the
  variables in the shell.

Use the same settings for the server and the benchmark: if `.env` moves a
port or a data directory, start the container with it too
(`uv run --env-file .env python -m dblib.systems.lifecycle dolt start --wait`).
With the servers started as above on the same host, the defaults below work
as they are and no `.env` is needed.

### Shared

| Variable | Default | Meaning |
|---|---|---|
| `DBFORK_SERVER_HOST` | `localhost` / `127.0.0.1` | Host of every local backend's server, unless the backend's own `*_HOST` is set |
| `DBFORK_SERVER_SSH` | (unset) | `user@host` for measuring storage with `du`/`df` over ssh when the servers run on another machine; per-backend `*_SSH` overrides it |
| `DBFORK_NATIVE_ONLY` | (unset) | `1`: every operation an adapter simulates or composes is reported as unsupported (and ends a macrobenchmark run), so a run shows the engine's own primitives |
| `MACRO_SPILL_ROWS` | `200000` | Result rows held in memory before the collector spills them to the parquet file |
| `DBFORK_STATE_DIR` | `~/.cache/branchbench/runs` | Where the lifecycle keeps each server's PID file |
| `DBFORK_BIND_HOST` | `127.0.0.1` | Address a server started by the lifecycle binds; `0.0.0.0` to serve a driver on another machine |

### Per backend

| Backend | Connection | Storage measurement | Other |
|---|---|---|---|
| `dolt` (Doltgres) | `DOLT_HOST`, `DOLT_PORT` (5432), `DOLT_USER` (postgres), `DOLT_PASSWORD` (password) | `DOLT_DATA_DIR` (`~/doltgres/databases`), `DOLT_SSH` | |
| `dolt_mysql` (Dolt) | `DOLT_MYSQL_HOST`, `DOLT_MYSQL_PORT` (3306), `DOLT_MYSQL_USER` (root), `DOLT_MYSQL_PASSWORD` (empty) | `DOLT_MYSQL_DATA_DIR` (`~/dolt/databases`), `DOLT_MYSQL_SSH` | |
| `matrixone` | `MO_HOST`, `MO_PORT` (6001), `MO_USER` (root), `MO_PASSWORD` (111) | `MO_DATA_DIR` (`~/mo/matrixone/mo-data`), `MO_SSH` | `MO_COUNT_CONFLICTS` (1) |
| `seekdb` | `SEEKDB_HOST`, `SEEKDB_PORT` (2881), `SEEKDB_USER` (root), `SEEKDB_PASSWORD` (empty) | `SEEKDB_DATA_DIR` (`~/seekdb/store`), `SEEKDB_SSH` | |
| `chronos` | `CHRONOS_HOST`, `CHRONOS_PORT`, else `PGSQL_HOST`, `PGSQL_PORT` (5433); `PGSQL_USER` (postgres), `PGSQL_PASSWORD` (empty) | from SQL; the server's data is in `CHRONOS_DATA_DIR`, else `PGSQL_DATA_DIR` (`~/pg_chronos/data`) | `CHRONOS_DEBUG_CONFLICTS` |
| `file_copy` | `FILE_COPY_HOST`, `FILE_COPY_PORT`, else `PGSQL_HOST`, `PGSQL_PORT` (5433); `PGSQL_USER`, `PGSQL_PASSWORD` as above | `PGSQL_DATA_DIR` (`~/pg_file_copy/data`; a volume dedicated to the server, measured as the volume's used space), `FILE_COPY_SSH` | `FILE_COPY_STRATEGY`, `FILE_COPY_METHOD` (clone), `FILE_COPY_PARK_TIMEOUT_SEC` |
| `neon` | `NEON_API_KEY_ORG` (required), `NEON_ORG_ID`, `NEON_REGION`, `NEON_PG_VERSION` | from the Neon API and SQL | `NEON_COMPUTE_CU`, `NEON_ACTIVE_BUDGET`, `NEON_API_RATE_PER_MIN`, `NEON_API_BURST`, `NEON_BRANCH_SUSPEND_TIMEOUT_SEC`, `NEON_SUSPEND_ON_SWITCH`, `NEON_HISTORY_RETENTION_SEC` |
| `bauplan` | `BAUPLAN_API_KEY` (or `~/.bauplan/config.yaml`), `BAUPLAN_PROFILE`, `BAUPLAN_USERNAME`, `BAUPLAN_S3_URI`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` | | `BAUPLAN_SOURCE_REF`, `BAUPLAN_CLIENT_TIMEOUT`, `BAUPLAN_HISTORY_LIMIT`, `BAUPLAN_PUBLISH_RETRIES` |
| `xata` (experimental) | `XATA_API_KEY`, `XATA_ORGANIZATION_ID` | | |
| `terminusdb` (experimental) | `TERMINUSDB_URL`, `TERMINUSDB_USER`, `TERMINUSDB_PASSWORD`, `TERMINUSDB_TEAM` | `TERMINUSDB_STORAGE_DIR`, `TERMINUSDB_CONTAINER` | `TERMINUSDB_TIMEOUT_SEC`, `TERMINUSDB_LOAD_BATCH`, `TERMINUSDB_REUSE_LOAD` |

Defaults are in parentheses. Each system's README in `dblib/systems/<key>/`
explains its settings in context.

### Servers on other machines

To run the benchmark driver on a different machine from the servers, start
each server on its machine with `DBFORK_BIND_HOST=0.0.0.0`, set each
backend's `*_HOST` on the driver to the server's address (or
`DBFORK_SERVER_HOST` for all of them), and give the driver passwordless ssh
to the servers (`*_SSH` or `DBFORK_SERVER_SSH`) if storage should be
measured. The `*_DATA_DIR` variables are then paths on the server machine.
`scripts/remote/provision.sh <backend>` does the server side from the
driver. The containers accept the adapters' default credentials from any
address, so only the driver should be able to reach those ports.

### Example

```bash
# Neon (hosted): API key of the organization the benchmark creates projects in
export NEON_API_KEY_ORG=...

# The file_copy server's data directory: a volume that can clone files (see its README)
export PGSQL_DATA_DIR=/mnt/pgbench

# Another port for Doltgres, e.g. because 5432 is taken; the container follows
export DOLT_PORT=15432
```
