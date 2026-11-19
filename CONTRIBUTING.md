# Contributing to BranchBench

There are three things to add:

- **a database system**, so every benchmark (and every agent) can run on
  it: below;
- **a workload scenario**: [guides/adding_a_scenario.md](guides/adding_a_scenario.md),
  starting from the working template in `macrobench/scenarios/template.py`;
- **an agent workflow** on a branchable database, through the tool layer or
  the MCP server: [guides/agents.md](guides/agents.md).

## Add a database system

A system is one directory, `dblib/systems/<system>/` (a lowercase key with
digits or underscores). The engine discovers it there; there is no registry
to edit.

```text
dblib/systems/<system>/
├── __init__.py
├── adapter.py       # branch operations on one connection
├── connector.py     # create, load and delete the benchmark database
├── system.json      # metadata; for a self-hosted system, how its server runs
└── README.md
```

These four files are all the engine needs: every command (`macrobench.runner`,
`microbench.verbs`, `microbench.runner2`, `dblib.open_backend()`, the agent
tools and the MCP server) runs on the system against a server you start
yourself. To be benchmarked on the leaderboard, a self-hosted system also
says how its server runs (step 3), usually as a container image in
`system.json`.

### 1. The adapter

Subclass `DBToolSuite` from `dblib.db_api` and implement the hooks the
system supports: `_branch_impl`, `_commit_impl`, `_diff_impl`, `_log_impl`,
`_merge_impl`, `_rebase_impl`, `_revert_impl`, `_reset_impl`, `_delete_impl`,
plus `_connect_impl` (switch the connection to a branch) and
`_storage_bytes`. [guides/api.md](guides/api.md) describes the interface.

- Declare in `IMPLEMENTATION` which operations are `native` (one of the
  system's own primitives), `composed` or `simulated`.
- Leave out what the system cannot do: the API reports it as unsupported,
  and a workload that needs it stops there. Do not change workload logic to
  hide a missing operation.
- Reuse `dblib/mysql_common.py`, `dblib/pg_merge.py` and `dblib/util.py`
  where they fit. A system that speaks an existing protocol can often
  subclass that protocol's adapter (`dblib/systems/ik_db_test/` reuses Dolt's
  under its own name).

### 2. The connector

Subclass `Connector` from `dblib.connector` and export it as `CONNECTOR`.
Start from a working connector for the same protocol. It supplies:

- `provision(db)` / `attach(db, existing)`: create or open the database;
- `load(database, dump)`: load a SQL dump;
- `prepare_target(database)`: a `PreparedTarget` whose factory opens one
  adapter per worker;
- `delete(db)` and `exists(db)`: delete everything named after the run, and
  check that it is gone;
- `version()` (also how the lifecycle checks the server is ready), `scope()`
  (the connection scope, without secrets), and `preflight()` for hosted
  accounts.

Validate database identifiers before using them in provider calls, read
credentials from the process environment only, and keep cleanup errors
visible.

### 3. system.json and the server

```json
{
  "system": "IK-DB-test",
  "proprietary": "no",
  "hosted": "no",
  "tuned": "no",
  "tags": ["MySQL protocol", "Git-style branches"],
  "requirements": "Docker; the server is the dolthub/dolt-sql-server image.",
  "credentials": [],
  "server": {
    "image": "dolthub/dolt-sql-server:2.4.2",
    "command": ["sh", "-c", "... exec dolt sql-server --host 127.0.0.1 --port {port} --data-dir /var/lib/dolt"],
    "port": 3306,
    "port_env": "DOLT_MYSQL_PORT",
    "data": {"path": "/var/lib/dolt", "env": "DOLT_MYSQL_DATA_DIR"},
    "env": {"HOME": "/tmp"}
  }
}
```

The metadata fields are required. `hosted` is `yes` for a service reached
over the network with credentials (list their environment variables in
`credentials`), `no` for a server the benchmark machine runs.

For a self-hosted system, the optional `server` block is the container that
runs its server. `python -m dblib.systems.lifecycle <system> start|check|stop`
runs it, and so does the leaderboard:

| Field | |
|---|---|
| `image` | required; pinned to a tag or digest |
| `port` | required; where the adapter connects |
| `port_env` | the variable the adapter reads its port from; when set, the server listens there instead, as `{port}` in `command` |
| `command` | replaces the image's entrypoint |
| `data` | the data directory in the container (`path`) and the variable the adapter measures storage in (`env`); that host directory is mounted there |
| `env` | fixed variables in the container |
| `user` | `host` (default: files belong to the benchmark user) or `root` |

The container runs with host networking (port mapping measured about 7%
slower per operation; host networking matched a native server), no resource
limits and capped logs. Readiness is the connector's `version()`, so there
is no check to write.

A server that cannot run in a container (`file_copy` needs PostgreSQL on a
reflink filesystem) ships `start`, `check` and `stop` scripts instead, plus
an optional `install`; see `dblib/systems/dolt_mysql/` for the conventions
(`$DBFORK_STATE_DIR/<system>.pid`, stop only what start launched). Give one
or the other, not both. A system with neither still works with every engine
command, but the leaderboard cannot run it.

### 4. Check it

Add focused tests for the adapter and the connector. Keep fake-database
tests independent of live services, and keep tests that need a server or
can create billable resources separate.

```bash
uv sync
uv run python -m pytest tests/test_systems.py tests/test_runners.py
uv run python -m dblib.systems.lifecycle <system> start        # a server block or scripts
uv run python -m macrobench.runner --config macrobench/configs/context_mgmt_mini.textproto \
    --backend <system> --db-name scratch_s2 --outdir run_stats/check
uv run python -m dblib.systems.lifecycle <system> stop
uv build
```

Check the recorded failures, unsupported operations, work counts and
cleanup, not only the status: a `completed` run can still hold failed
operations. Submit the package, its tests and any dependency change in one
engine PR, and say which checks used a live database.

### 5. Publication

The database maker does not change the leaderboard repository. When a
maintainer merges the pull request into `main`, the workflow
[Run benchmarks](.github/workflows/run-benchmarks.yml) measures each
self-hosted system package that the merge changed. Each system runs on a fresh
EC2 worker at the merged commit. The leaderboard imports the completed results
on its own schedule.

The default run is the Alpha phase with both lanes: a `t3a.xlarge` worker, the
mini Macrobench with simulation, and Microbench at W=1. Alpha timings are not
calibrated production rankings.

To request other settings, add `dblib/systems/<system>/benchmark.json` to the
pull request. For example, this file requests the full Macrobench on the Prod
hardware:

```json
{"phase": "prod", "lane": "macro"}
```

The fields are `phase` (`alpha` or `prod`), `lane` (`all`, `macro` or `micro`),
`scales` (Microbench warehouse counts from 1, 2, 4, 8) and `hardware_profile`
(a row of the maintainer-owned hardware table). The file applies only to the
merge that adds or changes it. A later change to the package runs Alpha again.

These changes start no run: a change to Markdown files only, a direct push to
`main`, a hosted system, and a change outside `dblib/systems/<system>/`. A
maintainer can start a run for named systems with **Run workflow**.

[scripts/ci/README.md](scripts/ci/README.md) describes the workflow, the rule
for changes to shared benchmark code, and the operator configuration.
