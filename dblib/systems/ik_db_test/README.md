# IK-DB-test

IK-DB-test is a mock database. It stands in for a database that a database
maker submits, so the submission path can be tested from the maker's side.
It is a MySQL-protocol database with Git-style branches.

It is also the example of the shortest submission: its server is a
container image declared in `system.json` (the `server` block), so the
package has no lifecycle scripts. The image is Dolt's; the adapter and
connector reuse `dblib/systems/dolt_mysql` under the `ik_db_test` identity.
Results are recorded as IK-DB-test, not as Dolt.

```bash
uv run python -m dblib.systems.lifecycle ik_db_test start    # needs Docker
uv run python -m dblib.systems.lifecycle ik_db_test check
uv run python -m dblib.systems.lifecycle ik_db_test stop
```

Settings come from the `DOLT_MYSQL_*` environment variables documented in
`dblib/systems/dolt_mysql/README.md`: `DOLT_MYSQL_PORT` moves the server to
another port, and `DOLT_MYSQL_DATA_DIR` is the host directory mounted as its
data directory (default `$DBFORK_STATE_DIR/ik_db_test-data`).
