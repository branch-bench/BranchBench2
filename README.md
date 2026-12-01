# BranchBench2: Benchmark for database branching in agentic workloads

Agents increasingly explore, test and undo changes on real databases, and
for that they need version control, similar to what developers get from git: 
branches they can create, compare, merge and throw away. 
Many systems now offer some form of database branching, implemented at very 
different layers, with different semantics and very different costs. The goal of
this benchmark is to measure them under a unified setting.

<p align="center"><img src="guides/figures/arch.svg" alt="BranchBench architecture: synthesized workloads and your agent call one git-like API, adapters map it onto each branchable database, and every call's latency and storage delta is recorded in parquet files" width="80%"></p>

A workload is either one of the synthesized, parameterized benchmarks
([macrobenchmark](guides/macrobench.md), [microbenchmark](guides/microbench.md))
or your own agent, which calls the same operations as tools
([guides/agents.md](guides/agents.md)). Both go through one API
([guides/api.md](guides/api.md)). Every branch operation and every `exec()`
call is timed and its storage change recorded, and the rows land in a
parquet file to inspect and plot after the run.

## Systems under test

Each system is one package under [`dblib/systems/`](dblib/systems/), with
its adapter, connector and setup notes; [guides/backends.md](guides/backends.md)
has the full list and what each one supports. The paper measures seven:
Dolt, Doltgres, MatrixOne, SeekDB, Chronos, Neon, and PostgreSQL 18's
database clone (`file_copy`) as a baseline.

<p align="center"><img src="guides/figures/headline_pareto.png" alt="Branch cost, data cost and storage added for the seven systems, as three pairwise Pareto frontiers" width="40%"></p>

Each system's cost of branch operations, cost of data operations and
storage added, over the six macrobenchmark scenarios (geometric mean; 0 is
the worst system, 1 the best, on a log scale). The dashed line is each
panel's Pareto frontier. No system is best on all three.

## Quick start

Requirements: [uv](https://docs.astral.sh/uv/) and Docker (your user must be able to run `docker`).

```bash
# 1. Python 3.13 and the dependencies, into .venv (compiles the .proto files)
uv sync          # add --extra chronos for Chronos, --extra plotting for the plots, --extra mcp for the MCP server

# 2. A server to run against: Doltgres in its container (guides/backends.md has the others)
uv run python -m dblib.systems.lifecycle dolt start --wait

# 3. A small run of one scenario: S2 (context management) on Doltgres
./scripts/run_macrobench.sh --mini --outdir run_stats context_mgmt dolt

# 4. The offline tests (an in-memory fake backend, no server needed)
uv run pytest tests/test_db_api.py tests/test_scenarios.py tests/test_scenario_params.py tests/test_macrobench.py

# When done: stop the server (its data directory stays)
uv run python -m dblib.systems.lifecycle dolt stop
```

Step 3 prints the checks and writes two files to `run_stats/`: a parquet
file with one row per operation, and `<run_id>_e2e_stats.json` with the
run's status, which operations the backend supports, the invariant results
and the scenario's metrics. A full-size run drops `--mini`;
`./scripts/run_macro_all.sh dolt dolt_mysql seekdb matrixone` runs every
scenario on those backends, starting each one's container as needed
([guides/macrobench.md](guides/macrobench.md#running)). The
runner can also be called directly, naming the backend and a disposable
database:

```bash
uv run python -m macrobench.runner --config macrobench/configs/rl_env_mini.textproto \
    --backend dolt --db-name branchbench_local --outdir run_stats/local
```

`database_setup.cleanup` in the config decides whether the database is
dropped afterwards; `cleanup: true` drops an existing database of that name
too.

Note: `uv sync` removes optional extras that it is not asked for, so keep
passing `--extra chronos` (and `--extra plotting`) once installed.

## How a run works

A scenario is a seeded driver: it replays an agent workflow (which branches
to create, what SQL to run on them, when to commit, merge, rebase or roll
back) with concurrent workers, against one backend through the API.
Everything the driver does goes through the API, which times each call and
records it.

- **An unsupported operation stops the run.** When a backend cannot perform
  a step of the workflow, the run ends there and is reported as
  `unsupported: <OPERATION>: <reason>`. Set `DBFORK_NATIVE_ONLY=1` (or
  `--native-only`) to treat every simulated operation as unsupported and see
  how far a system gets on its own primitives.
- **A failed operation does not stop the run.** It is recorded, and the
  scenario's invariant checks report its effect on the outcome.
- **A run is correct** when it completes, reports nothing unsupported, and
  passes every invariant check.

## Guides

| Guide | What it covers |
|---|---|
| [guides/api.md](guides/api.md) | The Python API: opening a backend, branch operations, `exec()`, result rows, and running the benchmarks from your own code |
| [guides/macrobench.md](guides/macrobench.md) | The six scenarios, their configuration and intensity knobs, running them, storage measurement |
| [guides/adding_a_scenario.md](guides/adding_a_scenario.md) | Writing a new scenario: the class, its parameters and checks, tables, configs, tests |
| [guides/agents.md](guides/agents.md) | Running an LLM agent on a branchable database: the tools, guardrails, and the MCP server |
| [guides/microbench.md](guides/microbench.md) | The branch-operation microbenchmark, the runner for data and schema operations, and the latency/throughput scripts |
| [guides/backends.md](guides/backends.md) | Every backend, what it supports, starting its server, environment variables; each system's own README has its details |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Adding a database system, a scenario or an agent workflow |
| [scripts/ci/README.md](scripts/ci/README.md) | Benchmark runs on EC2 and publication |

## Repository layout

```
dblib/              # the git-like API (db_api.py), prepared targets, connectors, result collection
dblib/systems/      # one package per database: adapter, connector, metadata (incl. its server's container), README
macrobench/         # the scenarios (scenarios/, incl. template.py), their configs, schema and data generators, the runner
microbench/         # the branch-operation microbenchmark (verbs/), the runner for data and schema operations
scripts/            # entry points (run_*.sh) and plotting/ (optional extra: plotting)
scripts/ci/         # the benchmark workflow: EC2 launch, measurement entry point, result upload
db_setup/           # the CH-benCHmark schema and seed dataset, plus loader scripts
guides/             # the documentation above
tests/              # offline tests (fake backend) and live tests per backend
util/               # shared helpers
```

## Development

- **[uv](https://docs.astral.sh/uv/)** manages Python (3.13, pinned in
  `.python-version`) and the dependencies (locked in `uv.lock`). `uv sync
  --frozen` installs the project in editable mode and compiles the protos;
  `uv run` recompiles them whenever a `.proto` file changes.
- `uv run --frozen python -m pytest tests/test_runners.py` runs tests against the
  in-memory sqlite adapter in `tests/fake_backend.py`, including the three
  runners through the prepared-target seam (`tests/test_runners.py`).
- Adapter live tests are separate from server-free tests. Read each test's
  prerequisites before running it against a database or hosted account.
- `uv build` produces the sdist and the wheel. The wheel carries the
  generated protobuf modules, the presets, the schemas and the dataset, so an
  application pins this repository by Git revision and never builds protos
  itself. The build dependencies are pinned in `pyproject.toml`, so the
  generated code matches the protobuf runtime the lock installs.
- To add a dependency, use `uv add <package>` and commit the updated
  `uv.lock`. The optional `plotting` extra holds the analysis-only
  dependencies.
- The live tests (`tests/test_<backend>_live.py`) run against a real
  server and skip when none is reachable.
