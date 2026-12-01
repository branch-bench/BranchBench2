"""
Database helper utilities for PostgreSQL operations.

This module provides standalone utility functions for common database operations
that work with any psycopg2 connection.
"""

from typing import Optional
import psycopg2
import pymysql


_SKIP_COLUMN_PREFIXES = ("__mo_",)


def _is_mysql(conn) -> bool:
    """True for a PyMySQL connection (the dolt_mysql backend)."""
    return isinstance(conn, pymysql.connections.Connection)


def _schema_sql(conn) -> str:
    """SQL expression for the schema that holds the benchmark tables.

    Postgres puts them in 'public'; in MySQL the schema is the database, and
    information_schema covers every database on the server.
    """
    return "DATABASE()" if _is_mysql(conn) else "'public'"


def _catalog(conn):
    """Schema catalog carried by the connection of a backend that has no
    information_schema to query (TerminusDB), else None."""
    return getattr(conn, "catalog", None)


def _set_search_path(conn) -> None:
    # MySQL has no search_path; the connection's database plays that role.
    if not _is_mysql(conn):
        _run_sql_query(conn, "SET search_path TO public")


def _run_sql_query(
    conn: psycopg2.extensions.connection, query: str, params: tuple = None
) -> list[tuple]:
    """
    Execute a SQL query and return all results (internal helper).

    Args:
        conn: Active psycopg2 connection
        query: SQL query to execute
        params: Optional query parameters for parameterized queries

    Returns:
        List of result tuples

    Raises:
        Exception: If query execution fails
    """
    try:
        with conn.cursor() as cur:
            cur.execute(query, params)
            try:
                return cur.fetchall()
            except psycopg2.ProgrammingError:
                # No results to fetch (e.g., for INSERT/UPDATE statements)
                return []
    except Exception as e:
        raise Exception(f"Error executing SQL query: {query}; {params}; {e}")


def initialize_schema(
    conn: psycopg2.extensions.connection, schema_ddl: str
) -> None:
    """
    Initialize the database schema using the provided DDL statements.

    Args:
        conn: Active psycopg2 connection
        schema_ddl: DDL statements separated by semicolons
    """
    print("Initializing database schema...")
    sql_statements = [
        stmt.strip() for stmt in schema_ddl.split(";") if stmt.strip()
    ]
    with conn.cursor() as cur:
        for stmt in sql_statements:
            cur.execute(stmt)

    conn.commit()


def _get_primary_key_columns(
    conn: psycopg2.extensions.connection, table_name: str
) -> list[tuple[str, int]]:
    """
    Get the primary key columns for a table.

    Args:
        conn: Active psycopg2 connection
        table_name: Name of the table

    Returns:
        List of (column_name, ordinal_position) tuples
    """
    schema = _schema_sql(conn)
    query = f"""
        SELECT
            column_name, ordinal_position
        FROM
            information_schema.key_column_usage
        WHERE
            table_schema = {schema}
            AND table_name = %s
            AND constraint_name = (
                SELECT constraint_name
                FROM information_schema.table_constraints
                WHERE table_schema = {schema}
                AND table_name = %s
                AND constraint_type = 'PRIMARY KEY'
            )
        ORDER BY ordinal_position DESC;
    """
    pk_columns = _run_sql_query(conn, query, (table_name, table_name))
    if not pk_columns and _is_mysql(conn):
        quoted = "`" + table_name.replace("`", "``") + "`"
        rows = _run_sql_query(conn, f"SHOW KEYS FROM {quoted};")
        pk_columns = sorted(
            (
                (str(row[4]), int(row[3]))
                for row in rows
                if row[2] == "PRIMARY"
                and not str(row[4]).startswith(_SKIP_COLUMN_PREFIXES)
            ),
            key=lambda item: item[1],
        )
    return [(col[0], col[1]) for col in pk_columns]


def get_pk_column_names(
    conn: psycopg2.extensions.connection, table_name: str
) -> list[str]:
    """
    Get the primary key column names for a table.

    Args:
        conn: Active psycopg2 connection
        table_name: Name of the table

    Returns:
        List of primary key column names

    Raises:
        ValueError: If table has no primary key
    """
    catalog = _catalog(conn)
    if catalog is not None:
        all_columns = catalog.pk_columns(table_name)
    else:
        all_columns = [col[0] for col in _get_primary_key_columns(conn, table_name)]
    if not all_columns:
        raise ValueError(f"Table {table_name} has no primary key.")
    #  print(f" PK columns: {all_columns}")
    return all_columns


def get_pk_values(
    conn: psycopg2.extensions.connection,
    table_name: str,
    pk_columns: Optional[list[str]] = None,
) -> set[tuple]:
    """
    Get all primary key values for a table.

    This should be reasonably fast since it's an index-only scan.

    Args:
        conn: Active psycopg2 connection
        table_name: Name of the table
        pk_columns: Optional list of PK column names (auto-detected if not provided)

    Returns:
        Set of primary key value tuples
    """
    if not pk_columns:
        pk_columns = get_pk_column_names(conn, table_name)
    # Ensure we're using the public schema
    _set_search_path(conn)

    # dsn = conn.get_dsn_parameters()
    # uri = f"postgresql://{dsn['user']}@{dsn['host']}:{dsn['port']}/{dsn['dbname']}"
    # print(uri)
    sql = f"SELECT {', '.join(pk_columns)} FROM {table_name};"
    all_pks = _run_sql_query(conn, sql)

    # count_sql = f"SELECT COUNT(*) FROM ({sql.rstrip(';')}) as sub;"
    # count_result = _run_sql_query(conn, count_sql)
    # total_count = count_result[0][0] if count_result else 0

    # # The following count should be the same as the length of all_pks,
    # # otherwise there is a bug with how the backend handles fetchall.
    # print(
    #     f"\t --> Total primary keys fetched: {total_count}, "
    #     f"Loaded {len(all_pks)} primary keys."
    # )
    return all_pks


def get_all_tables(conn: psycopg2.extensions.connection) -> list[str]:
    """
    Get all table names in the public schema.

    Args:
        conn: Active psycopg2 connection

    Returns:
        List of table names
    """
    catalog = _catalog(conn)
    if catalog is not None:
        return catalog.tables()
    _set_search_path(conn)
    if _is_mysql(conn):
        schema_filter = "table_schema = DATABASE()"
    else:
        schema_filter = "table_schema NOT IN ('pg_catalog', 'information_schema')"
    query = f"""
    SELECT table_name
    FROM information_schema.tables
    WHERE table_type = 'BASE TABLE'
    AND {schema_filter};
    """
    tables = _run_sql_query(conn, query)
    return [table[0] for table in tables]


def get_db_size(conn: psycopg2.extensions.connection) -> int:
    """
    Get the current database size in bytes.

    Args:
        conn: Active psycopg2 connection

    Returns:
        Database size in bytes, or 0 if unable to determine
    """
    if _catalog(conn) is not None:
        return 0
    # Get the current database name
    db_name_query = "SELECT current_database();"
    db_name_result = _run_sql_query(conn, db_name_query)
    db_name = db_name_result[0][0] if db_name_result else None

    _set_search_path(conn)

    if not db_name:
        print("Warning: Could not determine database name, returning 0")
        return 0

    # Query the size of the current database using pg_database_size
    size_query = "SELECT pg_database_size(%s);"
    size_result = _run_sql_query(conn, size_query, (db_name,))

    if size_result and size_result[0][0] is not None:
        return int(size_result[0][0])

    return 0


def get_all_columns(
    conn: psycopg2.extensions.connection, table_name: str
) -> list[str]:
    """
    Get all column names for a table.

    Args:
        conn: Active psycopg2 connection
        table_name: Name of the table

    Returns:
        List of column names
    """
    catalog = _catalog(conn)
    if catalog is not None:
        return catalog.columns(table_name)
    _set_search_path(conn)
    query = """
    SELECT column_name
    FROM information_schema.columns
    WHERE table_name = %s
    """
    if _is_mysql(conn):
        query += "AND table_schema = DATABASE()\n"
    columns = _run_sql_query(conn, query, (table_name,))
    return [
        col[0]
        for col in columns
        if not str(col[0]).startswith(_SKIP_COLUMN_PREFIXES)
    ]

def get_foreign_key_columns(
    conn: psycopg2.extensions.connection, table_name: str
) -> list[str]:
    """
    Get the column names participating in foreign key constraints.

    Used to avoid writing arbitrary values into referencing columns, which
    would violate referential integrity.

    Args:
        conn: Active psycopg2 connection
        table_name: Name of the table

    Returns:
        List of column names that are part of a foreign key
    """
    if _catalog(conn) is not None:
        return []
    query = """
        SELECT DISTINCT kcu.column_name
        FROM information_schema.key_column_usage kcu
        JOIN information_schema.table_constraints tc
            ON kcu.constraint_name = tc.constraint_name
            AND kcu.table_schema = tc.table_schema
        WHERE tc.table_schema = 'public'
            AND tc.table_name = %s
            AND tc.constraint_type = 'FOREIGN KEY';
    """
    try:
        rows = _run_sql_query(conn, query, (table_name,))
        return [r[0] for r in rows]
    except Exception:
        # If the backend doesn't support this introspection, fail open:
        # callers treat an empty list as "no known FK columns".
        return []

def get_column_types(
    conn: psycopg2.extensions.connection, table_name: str
) -> dict[str, str]:
    """
    Get the data type of every column in a table.

    Returns:
        Mapping of column_name -> information_schema data_type
        (e.g. 'integer', 'character varying', 'timestamp without time zone')
    """
    _run_sql_query(conn, "SET search_path TO public")
    query = """
    SELECT column_name, data_type
    FROM information_schema.columns
    WHERE table_name = %s
    """
    rows = _run_sql_query(conn, query, (table_name,))
    return {r[0]: r[1] for r in rows}