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
from pathlib import Path

from dblib.connector import load_connector, prepared_database
from dblib.systems import load_system
from macrobench import runner as macro_runner
from macrobench import task_pb2 as tp
from microbench.verbs import driver

STORAGE_SCOPE_FILE = "storage_scope.json"
VERSION_PREFIX = "server-version: "
STILL_EXISTS = 3


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=("macro", "micro", "version", "cleanup"))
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
