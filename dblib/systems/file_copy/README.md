# PostgreSQL file-copy backend — `file_copy`

This package contains the file-copy adapter, connector and metadata.

Plain PostgreSQL (18 or later) where a branch is a database. The one native
branching primitive is `CREATE DATABASE <child> TEMPLATE <parent> STRATEGY =
FILE_COPY`; with `file_copy_method = clone` (the run sets it server-wide,
`FILE_COPY_METHOD`) the data files are reflinked, so on a copy-on-write
file system (XFS with `reflink=1`, Btrfs, APFS) a clone shares its blocks
with the template until either side writes.

Its server is the `postgres:18.6` container in `system.json`, and its data
directory must be on a filesystem that can clone files (XFS with reflink, or
btrfs); `start` checks and refuses otherwise:

```bash
export PGSQL_DATA_DIR=/mnt/pgbench       # a volume that can clone files, owned by you
uv run python -m dblib.systems.lifecycle file_copy start --wait   # stop: ... file_copy stop
```

Without such a filesystem, a loop-mounted image gives one (150 GB sparse
here; `scripts/remote/setup_reflink_volume.sh /mnt/pgbench` does the same):

```bash
truncate -s 150G ~/pgbench.img && mkfs.xfs -m reflink=1 ~/pgbench.img
sudo mkdir -p /mnt/pgbench && sudo mount -o loop ~/pgbench.img /mnt/pgbench
sudo chown "$(id -u):$(id -g)" /mnt/pgbench
```

The server listens on `FILE_COPY_PORT`, else `PGSQL_PORT` (5433), and keeps
its cluster under `PGSQL_DATA_DIR` (default `~/pg_file_copy/data`); the
adapter connects as `PGSQL_USER` (`postgres`, the container's superuser)
with `PGSQL_PASSWORD` (empty), on `FILE_COPY_HOST`, else `PGSQL_HOST`.
`chronos` defaults to the same port, so give one of the two another port to
run both at once.

Everything beyond branch and delete is built on that clone, on
`postgres_fdw` (one database reading another's tables) and on plain SQL;
`DBToolSuite.implementation()` records which is which:

- `branch()` (simulated): the clone of the parent, plus, for a fork from a
  branch head, a second clone of the child kept as the merge base (the
  parent moves on); a fork from a commit uses the commit's snapshot as its
  base. A template may have no other connection while it is copied, so the
  backend keeps every connection it opens in a process-wide registry: a
  clone closes the idle connections to its template (a parked connection
  reopens on its next use, recorded as a `CONNECT`), waits for the busy
  ones (a branch operation or exec in flight) and holds new ones back until the copy is
  done. The wait is part of the branch operation's latency; the e2e stats'
  `backend_observations` count `parked_connections`, `quiesce_waits`,
  `quiesce_wait_sec` and `clone_retries`.
- `commit()` (simulated): a row in the branch's `_bb_commits` table, then a
  clone of the branch database as the commit's snapshot (read-only; a
  commit ref connects to it). A clone costs two checkpoints plus one
  reflink per data file, with the branch's connections parked meanwhile.
  `log()` reads the table.
- `diff()`, `merge()`, `rebase()`, `revert()` (simulated): the same SQL
  three-way machinery as Neon's (`dblib/pg_merge.py`), on local databases
  instead of computes. The merge base is the fork or last-rebase snapshot
  of whichever side descends from the other; `rebase()` first clones the
  upstream (its head keeps moving under load) and that clone becomes the
  branch's new base, so commits are not replayed and lineage is not
  rewritten; `revert()` applies the inverse of (predecessor snapshot ->
  commit snapshot) and records the result as a commit with its own
  snapshot.
- `reset()` (simulated): `DROP DATABASE` of the branch, then `CREATE DATABASE
  ... TEMPLATE <commit snapshot>`; the snapshot's log ends at that commit.
- `delete()` (simulated): `DROP DATABASE` of the branch, its bases and its
  snapshots; a snapshot another branch's log still references (a commit
  merged into the spine, a fork from a commit) is kept until the run's
  cleanup, so reverting a deleted candidate's commit still works.
- Multi-branch queries (simulated): `db.table(ref, t)` imports the other
  ref's table into the session's database through `postgres_fdw` (once per
  exec; the foreign-server connection is dropped when the exec ends, since
  it would otherwise count as a connection to that database).

Storage: with `PGSQL_DATA_DIR` set to the mount point of a volume dedicated
to the server, storage is the volume's usage minus WAL (`pg_ls_waldir()`),
which counts shared blocks once (`server` scope); without it, the sum of
`pg_database_size()` over the run's databases, which counts them once per
clone. `gc()` is a `CHECKPOINT`. All databases of a run share the prefix
`<db_name>__`; cleanup (and the start of a run) drops them with `FORCE`.
