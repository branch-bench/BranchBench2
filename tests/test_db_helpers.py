"""Regression tests for util.db_helpers schema inspection."""

from __future__ import annotations

import pymysql

from util import db_helpers


class _FakeCursor:
    def __init__(self, conn: "_FakeMySQLConn") -> None:
        self._conn = conn
        self._rows: list[tuple] = []

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *args) -> None:
        return None

    def execute(self, query: str, params=None) -> None:
        self._conn.queries.append((query, params))
        self._rows = self._conn.handler(query, params)

    def fetchall(self) -> list[tuple]:
        return list(self._rows)


class _FakeMySQLConn(pymysql.connections.Connection):
    """Minimal pymysql.Connection subclass that serves scripted queries."""

    def __init__(self, handler) -> None:
        self.handler = handler
        self.queries: list[tuple[str, object]] = []

    def cursor(self, cursor=None) -> _FakeCursor:
        return _FakeCursor(self)


def test_get_pk_column_names_falls_back_to_show_keys_on_matrixone() -> None:
    def handle(query: str, params):
        if "information_schema.key_column_usage" in query:
            return []
        if query.startswith("SHOW KEYS FROM `district`"):
            return [
                ("district", 0, "PRIMARY", 2, "d_id", "A"),
                ("district", 0, "PRIMARY", 1, "d_w_id", "A"),
                ("district", 0, "PRIMARY", 3, "__mo_cpkey_col", "A"),
                ("district", 1, "idx_name", 1, "d_name", "A"),
            ]
        raise AssertionError(f"unexpected query: {query}")

    conn = _FakeMySQLConn(handle)
    assert db_helpers.get_pk_column_names(conn, "district") == ["d_w_id", "d_id"]
    assert any(q.startswith("SHOW KEYS FROM `district`") for q, _ in conn.queries)


def test_get_pk_column_names_uses_information_schema_when_present() -> None:
    def handle(query: str, params):
        if "information_schema.key_column_usage" in query:
            return [("i_id", 1)]
        raise AssertionError(f"unexpected query: {query}")

    conn = _FakeMySQLConn(handle)
    assert db_helpers.get_pk_column_names(conn, "item") == ["i_id"]
    assert len(conn.queries) == 1


def test_get_all_columns_skips_matrixone_internal_columns() -> None:
    def handle(query: str, params):
        if "information_schema.columns" in query:
            return [("d_id",), ("d_w_id",), ("__mo_cpkey_col",), ("__mo_rowid",)]
        raise AssertionError(f"unexpected query: {query}")

    conn = _FakeMySQLConn(handle)
    assert db_helpers.get_all_columns(conn, "district") == ["d_id", "d_w_id"]
