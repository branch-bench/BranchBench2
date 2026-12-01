# Microbenchmarks

Microbenchmarks measure single operations under controlled conditions.
There are two programs, and two scripts that wrap the second:

| | Branch operations | Data operations | Schema operations |
|---|---|---|---|
| [Branch Operation benchmark](#branch-operation-benchmark) (`microbench.verbs`, `run_micro_verbs.sh`) | branch, commit, delete, diff, merge, rebase, reset, revert: each against the conditions its cost depends on. The paper's microbenchmark. | | |
| [SQL Operation runner](#sql-operation-runner) (`microbench.runner2`) | creating, switching to and deleting a branch | reads, inserts, updates, deletes, range reads and range updates | adding and dropping columns and indexes, and other `DDL_*` operations |
| [Latency and throughput scripts](#latency-and-throughput-scripts) (`run_single_thread_bench.sh`, `run_throughput_bench.sh`) | sweeps of the operation runner over branch counts, threads and concurrency | | |

So: to see how the cost of a merge or a reset behaves, use the
branch-operation benchmark. To time data or schema operations, on one branch
or on many, use the operation runner or its scripts.

None of them starts a server: start the backend first
([backends.md](backends.md#starting-a-server)). Each one creates its own
database and drops it afterwards; **a database that already has that name is
dropped first**, so do not point them at a name you use for anything else.

## Branch-operation benchmark

`microbench/verbs` measures eight branch operations: branch, commit, delete,
diff, merge, rebase, reset and revert (`log` is not part of it). Each one is
measured along the conditions its cost can depend on. Every point varies one
condition from a common base, is repeated, and records latency and storage
per repetition. `microbench/verbs/grid.py` defines the grid:

| Operation | Conditions varied |
|---|---|
| branch | data size, age of the source commit, live branches |
| commit | rows changed, data size |
| delete | data size, commits on the branch, rows written on it, live branches, branches deleted at once |
| diff | rows changed, data size |
| merge | rows changed per side, data size, share of conflicting rows |
| rebase | rows changed on the branch, commits on the branch, data size |
| reset | rows written past the target, data size |
| revert | rows in the reverted commit, data size |

The names of the conditions, as `--axes` takes them, are `scale`, `age`,
`live`, `rows`, `commits`, `written`, `parallel`, `conflict` and `distance`.

### Running the sweep

```bash
./scripts/run_micro_verbs.sh [--outroot DIR] [--scales 1,2,4,8] [--reps N] [--warmup N] \
    [--storage-reps N] [--no-gc] [--verbs a,b,...] [--axes a,b,...] \
    [--native-only] [--parallel] [--supplement DIR] [backend ...]
```

| Option | |
|---|---|
| `backend ...` | Any of `dolt dolt_mysql seekdb matrixone file_copy chronos neon` (default: all seven) |
| `--scales` | Data sizes in warehouses, one run each (default `1,2,4,8`). Size 1 runs every point; the others only the data-size points |
| `--reps`, `--warmup` | Timed repetitions per point (default 10) and untimed ones before them (default 3) |
| `--storage-reps` | How many of the timed repetitions also read storage (default: all) |
| `--no-gc` | Skip the backend's garbage collection between points |
| `--verbs`, `--axes` | Restrict to some operations or conditions |
| `--native-only` | Operations the adapter does not implement natively count as unsupported |
| `--parallel` | Run the backends at the same time (one server per machine) |
| `--outroot` | Output root (default `run_stats/micro_verbs_<UTC date>_<HHMM>`) |
| `--supplement DIR` | Measure, into an existing output root, only the grid points it does not hold yet |

Results go to `<outroot>/<backend>/micro_verbs_<backend>_w<W>.parquet` (one
row per call) and `micro_verbs_<backend>_w<W>_stats.json` (per point: its
parameters, status, every repetition's latency and storage delta, and their
quantiles). Logs are under `<outroot>/logs/`.

### Running one backend directly

```bash
uv run --frozen python -m microbench.verbs --backend dolt \
  --db-name branchbench_verbs --scale 1 --verbs branch \
  --outdir run_stats/verbs
```

This generates the CH-benCHmark data at `--scale` warehouses, commits it as
the base, and runs every grid point on a branch forked from the base and
deleted afterwards. `--backend` and `--outdir` are required. Besides the
options of the sweep script it takes `--seed` (default 42), `--smoke` (one
row per point, to prove the path on a system; not a measurement),
`--no-control`, `--suffix` and `--skip-done STATS_JSON`.

From your own code, `microbench.verbs.driver.run(argv, target=...,
system_name=...)` runs the same thing on a prepared target and returns the
stats ([api.md](api.md#running-the-benchmarks-from-your-own-code)).

### Plots

TODO(elaine): Add plotting instruction for branch op experiments.

## SQL Operation runner

`python -m microbench.runner2` runs one operation (a data operation, a
schema operation, or creating, switching to or deleting a branch) `num_ops`
times on `num_threads` threads. The run is described by a `TaskConfig` textproto
(`microbench/task2.proto`; `microbench/test_config2.textproto` is a working
example):

```bash
uv run --frozen python -m microbench.runner2 --backend dolt \
  --config microbench/test_config2.textproto --output-dir run_stats/micro
```

The example loads the bundled CH-benCHmark seed
(`db_setup/ch_benchmark_seed.sql`) into a fresh database and reads from its
`customer` table. `--backend` is required; `--db-name` overrides the
config's database name; `--output-dir` defaults to `/tmp/run_stats`.

A config has:

- `run_id`, `table_name`, `num_threads`, `measure_storage`;
- `database_setup`: the database name, whether to drop it afterwards, and a
  SQL dump to load;
- `concurrent_requests` and `use_async`, for several requests in flight per
  thread;
- one `operation_benchmark`: the `operation`, `num_ops`, `warmup_ops`, and
  an optional untimed `setup` phase that creates `num_branches` branches in
  a `SPINE`, `FAN_OUT` or `BUSHY` shape, with inserts, updates and deletes
  per branch;
- the operation's own settings: `range_config` and `ddl_config`.

The setup phase runs untimed. Its last branch becomes every worker's
starting branch, and the setup branches are shared out over the workers.
The timed phase then runs the operation, each worker on its own connection.

From your own code, `microbench.runner2.run(task, target, system_name,
output_dir)` runs a `TaskConfig` on a prepared target and returns the
metrics.

### Operations

| Group | `operation` values |
|-------|----------------------|
| Data | `READ`, `INSERT`, `UPDATE`, `DELETE`, `RANGE_READ`, `RANGE_UPDATE` |
| Branch | `BRANCH_CREATE`, `BRANCH_CONNECT` (switch a connection to a branch), `BRANCH_DELETE` |
| Schema | `DDL_ADD_INDEX`, `DDL_REMOVE_INDEX`, `DDL_ADD_COLUMN`, `DDL_REMOVE_COLUMN`, `DDL_ADD_COLUMN_WITH_DEFAULT`, `DDL_BACKFILL`, `DDL_TYPE_CHANGE`, `DDL_RENAME_COLUMN`, `DDL_RENAME_TABLE`, `DDL_ADD_FK`, `DDL_ADD_CHECK`, `DDL_SET_DEFAULT`, `DDL_SET_NOT_NULL`, `DDL_EXPAND_CONTRACT`, `DDL_VACUUM` |

**Data operations** write random values, so `INSERT`, `UPDATE` and
`RANGE_UPDATE` fail on a table with foreign keys to other tables. Run them
on a table without any (`item` in the bundled seed). `range_config` sets the
rows per range.

**Branch operations** other than these three (commit, diff, merge, rebase,
reset, revert) are measured by the
[branch-operation benchmark](#branch-operation-benchmark-the-papers), not
here.

**Schema operations** run on the config's table and take their settings
from `ddl_config`:

| Works without settings | Needs `ddl_config` |
|---|---|
| `DDL_ADD_INDEX`, `DDL_ADD_COLUMN`, `DDL_ADD_COLUMN_WITH_DEFAULT`, `DDL_ADD_CHECK`, `DDL_EXPAND_CONTRACT` | `DDL_REMOVE_COLUMN`, `DDL_TYPE_CHANGE`, `DDL_RENAME_COLUMN`, `DDL_SET_DEFAULT`, `DDL_SET_NOT_NULL` (`column_name`: a column to act on); `DDL_ADD_FK` (`column_name`, `ref_table_name`, `ref_column_name`); `DDL_REMOVE_INDEX` (an index must exist) |

The other `ddl_config` fields are `index_column_name`, `column_type`,
`default_value`, `new_column_name`, `new_table_name`, `check_expression`
and `backfill_fraction` (`microbench/task2.proto` describes each).
Every run starts from a freshly loaded database, so an operation that needs
something an earlier one created (dropping a column, say) cannot rely on a
previous run. `DDL_RENAME_TABLE` succeeds once per table. `DDL_VACUUM` and
`DDL_BACKFILL` issue PostgreSQL statements; on Dolt's MySQL protocol they
failed when tried.

### Output files

```
<output_dir>/
├── <run_id>.parquet                                # one row per timed call
├── <run_id>_setup.parquet                          # the untimed setup phase, when there was one
└── <run_id>_<OPERATION>_threads<N>_summary.json    # the run's settings, throughput, support and failures
```

A call the backend fails is a `FAILED` row in the parquet. An operation the
runner itself gives up on (no key to read, say) has no row; the summary's
`failures` list has those, grouped by error with a count.

## Latency and throughput scripts

Two scripts generate configs for the operation runner and run it
over a sweep. What they share:

- **Backends:** `dolt`, `dolt_mysql`, `seekdb`, `neon`, `xata` and
  `file_copy`. The scripts refuse the others.
- **Data:** a SQL dump you name, loaded into a fresh database for every
  run. The databases are called `microbench` and `throughput_bench`.
- **Table:** `--table-name`, default `orders`.
- **Operations:** the names of the [table above](#operations), in
  `--operations`. The scripts expose no `ddl_config`, so of the schema
  operations only those that work without settings can be run this way.

The repository ships one small dump, `db_setup/ch_benchmark_seed.sql`
(100 customers, 100 stock rows, 10 items; its `orders` table is empty), which
is enough to try the scripts: read from `customer`, write to `item`. The
other files in `db_setup/` are schemas without data. For measurements, load
a full CH-benCHmark database into PostgreSQL and dump it with `pg_dump`;
`db_setup/load_ch_data.py` loads the `.tbl` files of the CH-benCHmark
generator.

### Single-threaded latency

`scripts/run_single_thread_bench.sh` runs each operation on one thread, for
each of the given branch counts:

```bash
./scripts/run_single_thread_bench.sh <backend> <sql_dump_path> <branch_counts> [OPTIONS]
```

| Argument | |
|----------|-------------|
| `backend` | One of the six above |
| `sql_dump_path` | The SQL dump to load |
| `branch_counts` | Branches created in the untimed setup: one number or a comma-separated list (`8,16,32`), one run per value |

| Option | |
|--------|-------------|
| `--operations <ops>` | Comma-separated list (default: `BRANCH_CREATE,READ,BRANCH_CONNECT,INSERT,UPDATE,RANGE_READ,RANGE_UPDATE`) |
| `--num-ops <n>` | Operations per run. Default by operation: 1 for `BRANCH_CREATE` and `BRANCH_DELETE`, 200 for `RANGE_UPDATE`, 10 for `DDL_*`, 1000 for the rest |
| `--table-name <name>` | Table the data operations use (default: `orders`) |
| `--shape <shape>` | Shape of the branch tree: `spine`, `bushy` or `fan_out` (default: `spine`) |
| `--range-size <n>` | Rows per `RANGE_READ` / `RANGE_UPDATE` (default: 200) |
| `--measure-storage` | Record the storage size before and after each call |
| `--backfill-fraction <f>` | Share of rows `DDL_BACKFILL` fills (default: 1.0) |
| `--output-dir <dir>` | Output directory (default: `./run_stats`) |

```bash
# Reads and branch operations on the bundled seed, with 16 branches
./scripts/run_single_thread_bench.sh dolt db_setup/ch_benchmark_seed.sql 16 \
    --table-name customer --operations READ,RANGE_READ,BRANCH_CREATE,BRANCH_CONNECT --range-size 50

# Writes, on a table without foreign keys
./scripts/run_single_thread_bench.sh dolt db_setup/ch_benchmark_seed.sql 16 \
    --table-name item --operations INSERT,UPDATE --num-ops 100

# Schema operations, on three branch counts in a bushy tree, storage measured
./scripts/run_single_thread_bench.sh dolt_mysql db_setup/ch_benchmark_seed.sql 8,16,32 \
    --table-name item --operations DDL_ADD_COLUMN,DDL_ADD_INDEX --shape bushy --measure-storage
```

Output, per branch count (all operations of one branch count share a run id
and so a parquet file):

```
<output_dir>/
├── <backend>_<dump>_<N>_<shape>.parquet
├── <backend>_<dump>_<N>_<shape>_setup.parquet
└── <backend>_<dump>_<N>_<shape>_<OPERATION>_threads1_summary.json    # one per operation
```

`<dump>` is the first four characters of the dump's file name.

`scripts/plotting/plot_micro_ops.py --data-dir <output_dir> --outdir <dir>`
draws the median latency per operation, one bar per backend.

### Throughput

`scripts/run_throughput_bench.sh` measures operations per second, in one of
three sweeps:

```bash
# Vary the requests in flight per thread; threads and branches fixed
./scripts/run_throughput_bench.sh <backend> <sql_dump_path> --sweep-concurrency --threads <N> --branches <N> [OPTIONS]

# Vary the number of branches; threads fixed
./scripts/run_throughput_bench.sh <backend> <sql_dump_path> --sweep-branches --threads <N> [OPTIONS]

# Vary threads and branches together
./scripts/run_throughput_bench.sh <backend> <sql_dump_path> --sweep-proportional [OPTIONS]
```

Each thread works on one branch, assigned round-robin: with fewer threads
than branches the extra branches exist but get no load, and with more
threads than branches, threads share branches.

The script runs in **async mode** by default: each thread keeps
`--concurrent-requests` operations in flight, each on its own pooled
connection on the thread's branch. Every backend the script accepts supports
it. `--mode sync` runs one operation at a time per thread instead; it cannot
be combined with `--sweep-concurrency` or `--concurrent-requests` above 1.
Every point of a sweep uses the same mode.

| Option | |
|--------|-------------|
| `--mode <async\|sync>` | How each thread issues its operations (default: `async`) |
| `--threads <N>` | Thread count, for `--sweep-concurrency` and `--sweep-branches` |
| `--branches <N>` | Branch count, for `--sweep-concurrency` |
| `--threads-per-branch <N>` | Ratio for `--sweep-proportional` (default: 4) |
| `--branch-list <list>` | Branch counts to sweep (default: `1,2,4,...,1024`; up to 128 for `--sweep-proportional`) |
| `--concurrency-list <list>` | Concurrency levels for `--sweep-concurrency` (default: `1,2,4,...,1024`) |
| `--concurrent-requests <n>` | Requests in flight per thread for the other two sweeps (default: 1) |
| `--operations <ops>` | Comma-separated list (default: `READ,RANGE_READ`) |
| `--num-ops <n>` | Timed operations per thread, for every operation |
| `--point-ops <n>` / `--range-ops <n>` | The same, for point / range operations only |
| `--warmup-ops <n>` / `--warmup-fraction <f>` | Untimed operations per thread before the timed ones |
| `--table-name <name>` | Table the data operations use (default: `orders`) |
| `--output-dir <dir>` | Output directory (default: `/tmp/run_stats`) |

Without `--num-ops`, a thread runs 5000 point operations or 1000 range
operations (100 rows per range). A run times `num_ops x threads` operations
in total; requests in flight overlap them but do not add to the count. Keep
`threads x (concurrent requests + 1)` below the server's connection limit.

```bash
# 8 threads on 1 branch, 1 to 32 requests in flight
./scripts/run_throughput_bench.sh dolt db_setup/ch_benchmark_seed.sql --table-name customer \
    --sweep-concurrency --threads 8 --branches 1 --concurrency-list "1,2,4,8,16,32"

# 4 threads with 16 requests in flight each; 4 branches get load, the rest are idle
./scripts/run_throughput_bench.sh dolt db_setup/ch_benchmark_seed.sql --table-name customer \
    --sweep-branches --threads 4 --concurrent-requests 16 --branch-list "4,16,64,256,1024"

# One thread per branch with 4 requests in flight each
./scripts/run_throughput_bench.sh neon db_setup/ch_benchmark_seed.sql --table-name customer \
    --sweep-proportional --threads-per-branch 1 --concurrent-requests 4

# One operation at a time per thread
./scripts/run_throughput_bench.sh dolt db_setup/ch_benchmark_seed.sql --table-name customer \
    --sweep-branches --threads 16 --mode sync --operations READ
```

Output, per point of the sweep:

```
<output_dir>/
├── <backend>_<dump>_tp_t<threads>_b<branches>[_cr<concurrency>].parquet
├── <backend>_<dump>_tp_t<threads>_b<branches>[_cr<concurrency>]_setup.parquet
└── <backend>_<dump>_tp_t<threads>_b<branches>[_cr<concurrency>]_<OPERATION>_threads<threads>_summary.json
```

Async runs have `_cr<concurrency>` in the name, also at concurrency 1; sync
runs do not. The summary records `execution_mode` and `concurrent_requests`.

`scripts/plotting/plot_throughput_experiments.py --data-dir <output_dir>
--mode <threads|branches|concurrency> --output <file.png>` plots throughput
from the summaries.
