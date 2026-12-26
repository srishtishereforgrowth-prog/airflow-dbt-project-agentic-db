from __future__ import annotations

import argparse
import logging
import re
import socket
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import psycopg
from psycopg import sql


LOGGER = logging.getLogger("walmart_project.bronze_pipeline")
REQUIRED_TABLES = frozenset(
    {"customers", "employees", "order_items", "orders", "products", "stores"}
)
METADATA_COLUMNS = frozenset({"ingestion_timestamp", "source_table"})
NUMERIC_TYPES = frozenset(
    {"smallint", "integer", "bigint", "numeric", "decimal", "real", "double precision"}
)
JDBC_PARTITION_COUNT = 4
JDBC_FETCH_SIZE = 10000


@dataclass(frozen=True)
class PostgresSettings:
    host: str
    port: int
    database: str
    schema: str
    user: str
    password: str
    secret_scope: str


@dataclass(frozen=True)
class SourceTable:
    name: str
    columns: tuple[str, ...]
    primary_key: tuple[str, ...]
    primary_key_type: str | None
    incremental_column: str | None
    row_count: int
    lower_bound: Any = None
    upper_bound: Any = None


def quote_identifier(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def validate_required_tables(table_names: set[str]) -> None:
    missing = sorted(REQUIRED_TABLES - table_names)
    if missing:
        raise ValueError(
            "Required Walmart source tables are missing from PostgreSQL: "
            + ", ".join(missing)
        )


def _redact(message: str, settings: PostgresSettings | None) -> str:
    if settings is None:
        return message
    for secret in (settings.user, settings.password):
        if secret:
            message = message.replace(secret, "[REDACTED]")
    return message


def _load_settings(args: argparse.Namespace, dbutils: Any) -> PostgresSettings:
    secrets: dict[str, str] = {}
    for key in ("DB_USER", "DB_PASSWORD"):
        try:
            secrets[key] = dbutils.secrets.get(scope=args.secret_scope, key=key)
        except Exception as error:
            raise RuntimeError(
                f"Databricks secret lookup failed for key {key!r} in scope "
                f"{args.secret_scope!r}: {type(error).__name__}: {error}"
            ) from None
        if not secrets[key]:
            raise RuntimeError(
                f"Databricks secret {key!r} in scope {args.secret_scope!r} is empty"
            )

    return PostgresSettings(
        host=args.host,
        port=args.port,
        database=args.database,
        schema=args.source_schema,
        user=secrets["DB_USER"],
        password=secrets["DB_PASSWORD"],
        secret_scope=args.secret_scope,
    )


def _check_dns_and_tcp(host: str, port: int) -> None:
    try:
        addresses = socket.getaddrinfo(
            host, port, type=socket.SOCK_STREAM
        )
    except socket.gaierror as error:
        raise RuntimeError(
            f"DNS resolution failed for {host}:{port}: "
            f"{type(error).__name__}: {error}"
        ) from None
    if not addresses:
        raise RuntimeError(f"DNS resolution returned no addresses for {host}")
    LOGGER.info("DNS resolution succeeded for %s", host)

    try:
        with socket.create_connection((host, port), timeout=15):
            LOGGER.info("TCP connectivity succeeded for %s:%s", host, port)
    except OSError as error:
        raise RuntimeError(
            f"TCP connectivity failed for {host}:{port}: "
            f"{type(error).__name__}: {error}"
        ) from None


def _connect_postgres(settings: PostgresSettings) -> psycopg.Connection:
    return psycopg.connect(
        host=settings.host,
        port=settings.port,
        dbname=settings.database,
        user=settings.user,
        password=settings.password,
        sslmode="require",
        connect_timeout=15,
        options="-c default_transaction_read_only=on",
    )


def _discover_source_tables(
    connection: psycopg.Connection, schema: str
) -> list[SourceTable]:
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT columns.table_name, columns.column_name, columns.data_type
            FROM information_schema.tables AS tables
            JOIN information_schema.columns AS columns
              ON columns.table_schema = tables.table_schema
             AND columns.table_name = tables.table_name
            WHERE tables.table_schema = %s
              AND tables.table_type = 'BASE TABLE'
            ORDER BY columns.table_name, columns.ordinal_position
            """,
            (schema,),
        )
        column_rows = cursor.fetchall()

        cursor.execute(
            """
            SELECT key_usage.table_name, key_usage.column_name
            FROM information_schema.table_constraints AS constraints
            JOIN information_schema.key_column_usage AS key_usage
              ON key_usage.constraint_catalog = constraints.constraint_catalog
             AND key_usage.constraint_schema = constraints.constraint_schema
             AND key_usage.constraint_name = constraints.constraint_name
             AND key_usage.table_schema = constraints.table_schema
             AND key_usage.table_name = constraints.table_name
            WHERE constraints.table_schema = %s
              AND constraints.constraint_type = 'PRIMARY KEY'
            ORDER BY key_usage.table_name, key_usage.ordinal_position
            """,
            (schema,),
        )
        key_rows = cursor.fetchall()

        columns_by_table: dict[str, list[str]] = {}
        types_by_table: dict[str, dict[str, str]] = {}
        for table_name, column_name, data_type in column_rows:
            columns_by_table.setdefault(table_name, []).append(column_name)
            types_by_table.setdefault(table_name, {})[column_name] = data_type

        keys_by_table: dict[str, list[str]] = {}
        for table_name, column_name in key_rows:
            keys_by_table.setdefault(table_name, []).append(column_name)

        validate_required_tables(set(columns_by_table))
        discovered: list[SourceTable] = []
        for table_name, columns in sorted(columns_by_table.items()):
            collisions = METADATA_COLUMNS.intersection(columns)
            if collisions:
                raise ValueError(
                    f"Source table {schema}.{table_name} already has reserved "
                    f"ingestion metadata column(s): {', '.join(sorted(collisions))}"
                )

            primary_key = tuple(keys_by_table.get(table_name, ()))
            primary_key_type = None
            lower_bound = None
            upper_bound = None
            if len(primary_key) == 1:
                primary_key_column = primary_key[0]
                primary_key_type = types_by_table[table_name][primary_key_column]
                if primary_key_type in NUMERIC_TYPES:
                    cursor.execute(
                        sql.SQL("SELECT MIN({}), MAX({}) FROM {}.{}").format(
                            sql.Identifier(primary_key_column),
                            sql.Identifier(primary_key_column),
                            sql.Identifier(schema),
                            sql.Identifier(table_name),
                        )
                    )
                    lower_bound, upper_bound = cursor.fetchone()

            cursor.execute(
                sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
                    sql.Identifier(schema), sql.Identifier(table_name)
                )
            )
            row_count = cursor.fetchone()[0]
            columns_tuple = tuple(columns)
            discovered.append(
                SourceTable(
                    name=table_name,
                    columns=columns_tuple,
                    primary_key=primary_key,
                    primary_key_type=primary_key_type,
                    incremental_column=(
                        "updated_timestamp"
                        if "updated_timestamp" in columns_tuple
                        else None
                    ),
                    row_count=row_count,
                    lower_bound=lower_bound,
                    upper_bound=upper_bound,
                )
            )

    return discovered


def _jdbc_url(settings: PostgresSettings) -> str:
    database = quote(settings.database, safe="")
    return (
        f"jdbc:postgresql://{settings.host}:{settings.port}/{database}"
        "?sslmode=require"
    )


def _jdbc_reader(spark: Any, settings: PostgresSettings, table: SourceTable) -> Any:
    table_name = (
        f"{quote_identifier(settings.schema)}.{quote_identifier(table.name)}"
    )
    reader = (
        spark.read.format("jdbc")
        .option("url", _jdbc_url(settings))
        .option("dbtable", table_name)
        .option("user", settings.user)
        .option("password", settings.password)
        .option("driver", "org.postgresql.Driver")
        .option("fetchsize", str(JDBC_FETCH_SIZE))
    )

    if (
        len(table.primary_key) == 1
        and table.primary_key_type in NUMERIC_TYPES
        and table.lower_bound is not None
        and table.upper_bound is not None
        and table.lower_bound < table.upper_bound
        and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", table.primary_key[0])
    ):
        reader = (
            reader.option("partitionColumn", table.primary_key[0])
            .option("lowerBound", str(table.lower_bound))
            .option("upperBound", str(table.upper_bound))
            .option(
                "numPartitions",
                str(min(JDBC_PARTITION_COUNT, max(table.row_count, 1))),
            )
        )

    return reader


def _test_jdbc_access(
    spark: Any, settings: PostgresSettings, table: SourceTable
) -> None:
    probe_query = (
        f"(SELECT {quote_identifier('customer_id')} "
        f"FROM {quote_identifier(settings.schema)}."
        f"{quote_identifier(table.name)} LIMIT 1) AS jdbc_probe"
    )
    try:
        result_count = (
            spark.read.format("jdbc")
            .option("url", _jdbc_url(settings))
            .option("dbtable", probe_query)
            .option("user", settings.user)
            .option("password", settings.password)
            .option("driver", "org.postgresql.Driver")
            .load()
            .count()
        )
    except Exception as error:
        message = _redact(str(error), settings)
        raise RuntimeError(
            f"PostgreSQL JDBC authentication/schema probe failed: "
            f"{type(error).__name__}: {message}"
        ) from None
    LOGGER.info("JDBC authentication and source-table access succeeded")
    LOGGER.info("JDBC probe returned %s row(s)", result_count)


def _run_connectivity_check(
    args: argparse.Namespace, spark: Any, settings: PostgresSettings
) -> None:
    try:
        with _connect_postgres(settings) as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT current_database(), current_schema()")
                database, current_schema = cursor.fetchone()
            if database != settings.database:
                raise RuntimeError(
                    f"Connected database mismatch: expected {settings.database!r}, "
                    f"received {database!r}"
                )
            if current_schema != settings.schema:
                LOGGER.info(
                    "Connection default schema is %s; source schema is %s",
                    current_schema,
                    settings.schema,
                )
            tables = _discover_source_tables(connection, settings.schema)
    except psycopg.Error as error:
        raise RuntimeError(
            "PostgreSQL authentication or source schema access failed: "
            f"{type(error).__name__}: {_redact(str(error), settings)}"
        ) from None

    LOGGER.info(
        "PostgreSQL authentication and %s source-table metadata checks succeeded",
        len(tables),
    )
    for table in tables:
        LOGGER.info(
            "PostgreSQL source %s.%s: rows=%s; columns=%s",
            settings.schema,
            table.name,
            table.row_count,
            len(table.columns),
        )

    customer_table = next(
        table for table in tables if table.name == "customers"
    )
    _test_jdbc_access(spark, settings, customer_table)
    LOGGER.info("All PostgreSQL connectivity checks passed")


def _run_bronze_ingestion(
    args: argparse.Namespace, spark: Any, settings: PostgresSettings
) -> None:
    try:
        with _connect_postgres(settings) as connection:
            tables = _discover_source_tables(connection, settings.schema)
    except psycopg.Error as error:
        raise RuntimeError(
            "PostgreSQL authentication or source schema access failed: "
            f"{type(error).__name__}: {_redact(str(error), settings)}"
        ) from None

    from pyspark.sql import functions as F

    for table in tables:
        source = _jdbc_reader(spark, settings, table).load()
        enriched = (
            source.withColumn(
                "ingestion_timestamp",
                F.current_timestamp(),
            )
            .withColumn(
                "source_table",
                F.lit(f"{settings.schema}.{table.name}"),
            )
        )
        destination = (
            f"{args.target_catalog}.{args.target_schema}.{table.name}"
        )
        LOGGER.info(
            "Writing %s source rows from %s.%s to %s",
            table.row_count,
            settings.schema,
            table.name,
            destination,
        )
        enriched.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).saveAsTable(destination)
        written_rows = spark.table(destination).count()
        if written_rows != table.row_count:
            raise RuntimeError(
                f"Bronze row-count mismatch for {destination}: "
                f"PostgreSQL={table.row_count}, Delta={written_rows}"
            )
        LOGGER.info(
            "Bronze validation passed for %s: PostgreSQL=%s, Delta=%s",
            destination,
            table.row_count,
            written_rows,
        )


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("check", "ingest"), required=True)
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--source-schema", required=True)
    parser.add_argument("--secret-scope", required=True)
    parser.add_argument("--target-catalog")
    parser.add_argument("--target-schema")
    args = parser.parse_args()
    if args.mode == "ingest" and (
        not args.target_catalog or not args.target_schema
    ):
        parser.error("--target-catalog and --target-schema are required for ingest")
    return args


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    args = _parse_args()
    settings: PostgresSettings | None = None
    try:
        from pyspark.dbutils import DBUtils
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.getOrCreate()
        dbutils = DBUtils(spark)
        _check_dns_and_tcp(args.host, args.port)
        settings = _load_settings(args, dbutils)
        if args.mode == "check":
            _run_connectivity_check(args, spark, settings)
        else:
            _run_bronze_ingestion(args, spark, settings)
    except Exception as error:
        LOGGER.error(
            "%s task failed [%s]: %s",
            args.mode,
            type(error).__name__,
            _redact(str(error), settings),
        )
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
