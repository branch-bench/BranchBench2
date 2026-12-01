# Doltgres backend — `dolt`

This package contains the Doltgres adapter, connector and metadata.

Runs against Doltgres, Dolt's PostgreSQL-compatible server. Its server is
the `dolthub/doltgresql:1.5.0` container in `system.json`:

```bash
uv run python -m dblib.systems.lifecycle dolt start --wait   # stop: ... dolt stop
```

It listens on `DOLT_PORT` (5432) and keeps its databases in `DOLT_DATA_DIR`
(`~/doltgres/databases`); the adapter connects as `DOLT_USER` (`postgres`)
with `DOLT_PASSWORD` (`password`), on `DOLT_HOST`. Loading a SQL dump needs
`psql` on the host. Branches are Dolt
branches; every branch operation is native (`dolt_branch`, `dolt_commit`, `dolt_diff`,
`dolt_merge`, `dolt_rebase`, `dolt_revert`, `dolt_reset`), and another
branch's tables are read as `"<db>/<branch>".public.<table>`. Storage is the
database's directory under `DOLT_DATA_DIR`.
