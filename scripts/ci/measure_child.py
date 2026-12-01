"""One bounded helper process of scripts/ci/measure.py.

    python scripts/ci/measure_child.py macro --system dolt --database bb_1a2b3c4d \\
        --outdir <dir> --config <dir>/config.textproto --no-progress --max-runtime-sec 1800
    python scripts/ci/measure_child.py micro --system dolt --database bb_1a2b3c4d \\
        --outdir <dir> --scale 1 --reps 10 --warmup 3
    python scripts/ci/measure_child.py version --system dolt
    python scripts/ci/measure_child.py cleanup --system dolt --database bb_1a2b3c4d

Every database call of a measurement happens in a process like this one. The
parent bounds it and ends it at its limit, so a server that hangs cannot hang
the measurement.

macro and micro create the run's database through the system's connector, run
the engine on it, and delete the database. Arguments that this parser does not
know go to the engine runner unchanged. version prints the version of the
running server. cleanup deletes the run's database, and exits with STILL_EXISTS
when the database is still there.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from importlib.resources import files
from pathlib import Path

from dblib.connector import load_connector, prepared_database
from dblib.systems import load_system
from macrobench import runner as macro_runner
from macrobench import task_pb2 as tp
from microbench import runner2, task2_pb2 as tp2
from microbench.verbs import driver

STORAGE_SCOPE_FILE = "storage_scope.json"
VERSION_PREFIX = "server-version: "
STILL_EXISTS = 3
DATAOPS_DATASET = "db_setup/ch_benchmark_seed.sql"
DATAOPS_TABLE = "item"
DATAOPS_OPERATIONS = {
    "point_read": "READ",
    "range_read": "RANGE_READ",
    "point_update": "UPDATE",
    "range_update": "RANGE_UPDATE",
}
DATAOPS_RANGE_OPERATIONS = ("range_read", "range_update")


def run_dataops(system: str, database: str, outdir: Path, argv: list[str], state_dir: Path) -> int:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--operations", required=True)
    parser.add_argument("--clients", required=True)
    parser.add_argument("--range-size", type=int, required=True)
    parser.add_argument("--calls", type=int, required=True)
    parser.add_argument("--warmup", type=int, required=True)
    opts = parser.parse_args(argv)
    dump = Path(str(files("db_setup") / Path(DATAOPS_DATASET).name))
    setup = tp.DatabaseSetup(db_name=database, cleanup=True)
    setup.sql_dump.sql_dump_path = str(dump)
    system_name = load_system(system)["system"]
    with prepared_database(system, setup, state_dir=state_dir) as target:
        scope = getattr(target.suite_type, "STORAGE_SCOPE", None)
        (outdir / STORAGE_SCOPE_FILE).write_text(json.dumps(scope))
        for operation in opts.operations.split(","):
            for clients in (int(count) for count in opts.clients.split(",")):
                # Storage is read around each call only when one client runs alone.
                task = tp2.TaskConfig(
                    run_id=f"{database}_{operation}_c{clients}",
                    table_name=DATAOPS_TABLE,
                    scale_factor=1,
                    num_threads=clients,
                    measure_storage=clients == 1,
                )
                bench = task.operation_benchmark
                bench.operation = tp2.OperationType.Value(DATAOPS_OPERATIONS[operation])
                bench.num_ops = opts.calls
                bench.warmup_ops = opts.warmup
                if operation in DATAOPS_RANGE_OPERATIONS:
                    bench.range_config.range_size = opts.range_size
                try:
                    runner2.run(task, target, system_name, str(outdir))
                except Exception as error:
                    print(f"{operation}:clients={clients} failed: {type(error).__name__}: {error}", flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=("macro", "micro", "dataops", "version", "cleanup"))
    parser.add_argument("--system", required=True)
    parser.add_argument("--database")
    parser.add_argument("--outdir", type=Path)
    args, engine_argv = parser.parse_known_args(argv)
    state_dir = Path(os.environ["DBFORK_STATE_DIR"])
    if args.action == "version":
        print(VERSION_PREFIX + load_connector(args.system, state_dir=state_dir).version())
        return 0
    if args.action == "cleanup":
        connector = load_connector(args.system, state_dir=state_dir)
        connector.delete(args.database)
        return STILL_EXISTS if connector.exists(args.database) else 0
    if args.action == "dataops":
        return run_dataops(args.system, args.database, args.outdir, engine_argv, state_dir)
    engine_argv = ["--outdir", str(args.outdir), *engine_argv]
    setup = tp.DatabaseSetup(db_name=args.database, cleanup=True)
    setup.generated.SetInParent()
    with prepared_database(args.system, setup, state_dir=state_dir) as target:
        if args.action == "macro":
            macro_runner.run(engine_argv, target=target, system_name=load_system(args.system)["system"])
        else:
            # The verb grid measures storage in the scope that the adapter declares.
            (args.outdir / STORAGE_SCOPE_FILE).write_text(json.dumps(target.suite_type.STORAGE_SCOPE))
            driver.run(engine_argv, target=target, system_name=args.system)
    return 0


if __name__ == "__main__":
    sys.exit(main())
