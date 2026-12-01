# Dolt (MySQL) backend — `dolt_mysql`

This package contains the Dolt adapter, connector and metadata.

Runs against Dolt's MySQL-compatible server. Its server is the
`dolthub/dolt-sql-server:2.4.2` container in `system.json`:

```bash
uv run python -m dblib.systems.lifecycle dolt_mysql start --wait   # stop: ... dolt_mysql stop
```

It listens on `DOLT_MYSQL_PORT` (3306) and keeps its databases in
`DOLT_MYSQL_DATA_DIR` (`~/dolt/databases`); the adapter connects as
`DOLT_MYSQL_USER` (`root`) with `DOLT_MYSQL_PASSWORD` (empty), on
`DOLT_MYSQL_HOST`.

The loader reads Postgres `pg_dump` files (e.g. `ch-w1.sql`) directly and
converts them to MySQL, so no separate MySQL schema is needed.

Supports single-threaded, multi-threaded, and async (`concurrent_requests > 1`)
microbenchmark runs via `python -m microbench.runner2`. In async mode each thread opens a pool
of `concurrent_requests` connections; `exec_async()` checks out the target
branch on a pooled connection the first time it is used there.
