#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import re
from unittest.mock import patch

import pytest

from snowflake.snowpark._internal.data_source import JDBC
from snowflake.snowpark._internal.utils import (
    generate_random_alphanumeric,
    random_name_for_temp_object,
    TempObjectType,
)
from snowflake.snowpark.exceptions import SnowparkSQLException
from snowflake.snowpark.types import (
    BinaryType,
    DoubleType,
    FloatType,
    StringType,
    StructField,
    StructType,
)
from tests.resources.test_data_source_dir.test_jdbc_data import (
    URL,
    EXTERNAL_ACCESS_INTEGRATION,
    SECRET,
    expected_schema,
    raw_schema,
    expected_data,
    expected_sql_no_partition,
    expected_sql_partition_column,
    expected_sql_predicates,
    custom_schema_result,
    POSTGRES_SECRET,
    POSTGRES_URL,
    postgres_expected_data,
    MYSQL_SECRET,
    MYSQL_URL,
    mysql_expected_data,
    SQL_SERVER_SECRET,
    SQL_SERVER_URL,
    sql_sever_expected_data,
)
from tests.resources.test_data_source_dir.test_mysql_data import (
    MYSQL_TEST_EXTERNAL_ACCESS_INTEGRATION,
)
from tests.resources.test_data_source_dir.test_postgres_data import (
    POSTGRES_TEST_EXTERNAL_ACCESS_INTEGRATION,
)
from tests.resources.test_data_source_dir.test_sql_server_data import (
    SQL_SERVER_TEST_EXTERNAL_ACCESS_INTEGRATION,
)
from tests.utils import RUNNING_ON_JENKINS

SELECT_QUERY = "SELECT ID, NUMBER_COL, BINARY_FLOAT_COL, BINARY_DOUBLE_COL, VARCHAR2_COL, CHAR_COL, CLOB_COL, NCHAR_COL, NVARCHAR2_COL, NCLOB_COL, DATE_COL, TIMESTAMP_COL, TIMESTAMP_TZ_COL, TIMESTAMP_LTZ_COL, RAW_COL, GUID_COL FROM ALL_TYPE_TABLE_JDBC"
EMPTY_QUERY = "SELECT * FROM ALL_TYPE_TABLE_JDBC WHERE 1=0"
POSTGRES_SELECT_QUERY = "select BIGINT_COL, BIGSERIAL_COL, BIT_COL, BIT_VARYING_COL, BOOLEAN_COL, BOX_COL, BYTEA_COL, CHAR_COL, VARCHAR_COL, CIDR_COL, CIRCLE_COL, DATE_COL, DOUBLE_PRECISION_COL, INET_COL, INTEGER_COL, INTERVAL_COL, JSON_COL, JSONB_COL, LINE_COL, LSEG_COL, MACADDR_COL, MACADDR8_COL, NUMERIC_COL, PATH_COL, PG_LSN_COL, PG_SNAPSHOT_COL, POINT_COL, POLYGON_COL, REAL_COL, SMALLINT_COL, SMALLSERIAL_COL, SERIAL_COL, TEXT_COL, TIME_COL, TIMESTAMP_COL, TIMESTAMPTZ_COL, TSQUERY_COL, TSVECTOR_COL, TXID_SNAPSHOT_COL, UUID_COL, XML_COL from test_schema.ALL_TYPE_TABLE"
MYSQL_SELECT_QUERY = "select * from ALL_TYPES_TABLE"
SQL_SERVER_QUERY = "SELECT ID, BIGINT_COL, INT_COL, SMALLINT_COL, TINYINT_COL, BIT_COL, DECIMAL_COL, NUMERIC_COL, MONEY_COL, SMALLMONEY_COL, FLOAT_COL, REAL_COL, DATE_COL, TIME_COL, DATETIME_COL, DATETIME2_COL, SMALLDATETIME_COL, CHAR_COL, VARCHAR_COL, VARCHAR_MAX_COL, TEXT_COL, NCHAR_COL, NVARCHAR_COL, NVARCHAR_MAX_COL, NTEXT_COL, BINARY_COL, VARBINARY_COL, VARBINARY_MAX_COL, IMAGE_COL, UNIQUEIDENTIFIER_COL, TIMESTAMP_COL FROM test_db.dbo.ALL_TYPE_TABLE"
TABLE_NAME = "ALL_TYPE_TABLE_JDBC"


pytestmark = [
    pytest.mark.skipif(
        "config.getoption('local_testing_mode', default=False)",
        reason="feature not available in local testing",
    ),
    pytest.mark.skipif(
        RUNNING_ON_JENKINS,
        reason="SNOW-2089683: oracledb real connection test failed on jenkins",
    ),
]


@pytest.fixture(scope="module")
def jar_path(session):
    stage_name = session.get_session_stage()
    return stage_name + "/ojdbc17-23.9.0.25.07.jar"


@pytest.fixture(scope="module")
def postgres_jar_path(session):
    stage_name = session.get_session_stage()
    return stage_name + "/postgresql-42.7.7.jar"


@pytest.fixture(scope="module")
def mysql_jar_path(session):
    stage_name = session.get_session_stage()
    return stage_name + "/mysql-connector-j-9.5.0.jar"


@pytest.fixture(scope="module")
def sql_server_jar_path(session):
    stage_name = session.get_session_stage()
    return stage_name + "/mssql-jdbc-13.2.1.jre11.jar"


@pytest.fixture(scope="module")
def postgres_udtf_configs(session, postgres_jar_path):
    return {
        "external_access_integration": POSTGRES_TEST_EXTERNAL_ACCESS_INTEGRATION,
        "secret": POSTGRES_SECRET,
        "imports": [postgres_jar_path],
    }


@pytest.fixture(scope="module")
def mysql_udtf_configs(session, mysql_jar_path):
    return {
        "external_access_integration": MYSQL_TEST_EXTERNAL_ACCESS_INTEGRATION,
        "secret": MYSQL_SECRET,
        "imports": [mysql_jar_path],
    }


@pytest.fixture(scope="module")
def sql_server_udtf_configs(session, sql_server_jar_path):
    return {
        "external_access_integration": SQL_SERVER_TEST_EXTERNAL_ACCESS_INTEGRATION[
            "external_access_integration"
        ],
        "secret": SQL_SERVER_SECRET,
        "imports": [sql_server_jar_path],
        "java_version": 11,
    }


@pytest.fixture(scope="module")
def udtf_configs(session, jar_path):
    return {
        "external_access_integration": EXTERNAL_ACCESS_INTEGRATION,
        "secret": SECRET,
        "imports": [jar_path],
    }


@pytest.fixture(scope="module", autouse=True)
def setup(session, resources_path):
    stage_name = session.get_session_stage()
    session.file.put(
        resources_path + "/test_data_source_dir/ojdbc17-23.9.0.25.07.jar", stage_name
    )
    session.file.put(
        resources_path + "/test_data_source_dir/postgresql-42.7.7.jar", stage_name
    )
    session.file.put(
        resources_path + "/test_data_source_dir/mysql-connector-j-9.5.0.jar", stage_name
    )
    session.file.put(
        resources_path + "/test_data_source_dir/mssql-jdbc-13.2.1.jre11.jar", stage_name
    )
    yield


def test_basic_jdbc(session, udtf_configs):
    # use with session.read.jdbc
    df = session.read.jdbc(
        url=URL, udtf_configs=udtf_configs, query=SELECT_QUERY
    ).order_by("ID")
    assert df.collect() == expected_data

    # test partitions with partition column
    df = session.read.jdbc(
        url=URL,
        udtf_configs=udtf_configs,
        query=SELECT_QUERY,
        column="ID",
        num_partitions=3,
        upper_bound=10,
        lower_bound=0,
    ).order_by("ID")
    assert df.collect() == expected_data

    # test partitions with predicates
    df = session.read.jdbc(
        url=URL,
        udtf_configs=udtf_configs,
        query=SELECT_QUERY,
        predicates=["ID < 6", "ID >= 6"],
    ).order_by("ID")
    assert df.collect() == expected_data

    # use session.read.format("jdbc")
    df = (
        session.read.format("jdbc")
        .option("url", URL)
        .option("udtf_configs", udtf_configs)
        .option("query", SELECT_QUERY)
        .load()
        .order_by("ID")
    )
    assert df.collect() == expected_data


@pytest.mark.parametrize(
    "table, query",
    [
        (TABLE_NAME, None),
        (None, SELECT_QUERY),
        (None, f"({SELECT_QUERY})"),
    ],
)
def test_query_and_table(session, table, query, udtf_configs):
    df = session.read.jdbc(
        url=URL, udtf_configs=udtf_configs, query=query, table=table
    ).order_by("ID")
    assert df.collect() == expected_data


def test_partitions(session, jar_path):
    # no partitions
    client = JDBC(
        session,
        URL,
        table_or_query=SELECT_QUERY,
        external_access_integration=EXTERNAL_ACCESS_INTEGRATION,
        imports=[jar_path],
        is_query=True,
        secret=SECRET,
    )
    assert [
        re.sub(
            r"SNOWPARK_JDBC_SELECT_SQL_ALIAS_[a-z0-9]+",
            "SNOWPARK_JDBC_SELECT_SQL_ALIAS",
            par,
        )
        for par in client.partitions
    ] == expected_sql_no_partition

    # partition column

    client = JDBC(
        session,
        URL,
        table_or_query=SELECT_QUERY,
        external_access_integration=EXTERNAL_ACCESS_INTEGRATION,
        imports=[jar_path],
        is_query=True,
        secret=SECRET,
        column="ID",
        num_partitions=3,
        upper_bound=10,
        lower_bound=0,
    )
    assert [
        re.sub(
            r"SNOWPARK_JDBC_SELECT_SQL_ALIAS_[a-z0-9]+",
            "SNOWPARK_JDBC_SELECT_SQL_ALIAS",
            par,
        )
        for par in client.partitions
    ] == expected_sql_partition_column

    # predicates
    client = JDBC(
        session,
        URL,
        table_or_query=SELECT_QUERY,
        external_access_integration=EXTERNAL_ACCESS_INTEGRATION,
        imports=[jar_path],
        is_query=True,
        secret=SECRET,
        predicates=["ID < 6", "ID >= 6"],
    )
    assert [
        re.sub(
            r"SNOWPARK_JDBC_SELECT_SQL_ALIAS_[a-z0-9]+",
            "SNOWPARK_JDBC_SELECT_SQL_ALIAS",
            par,
        )
        for par in client.partitions
    ] == expected_sql_predicates


def test_custom_schema(session, jar_path):
    custom_schema = StructType(
        [
            StructField("BINARY_FLOAT_COL", FloatType(), True),
            StructField("BINARY_DOUBLE_COL", DoubleType(), True),
        ]
    )
    client = JDBC(
        session,
        URL,
        table_or_query=SELECT_QUERY,
        external_access_integration=EXTERNAL_ACCESS_INTEGRATION,
        imports=[jar_path],
        is_query=True,
        secret=SECRET,
        custom_schema=custom_schema,
    )
    assert client.schema == custom_schema_result
    assert client.raw_schema == raw_schema


def test_infer_schema(session, jar_path):
    client = JDBC(
        session,
        URL,
        table_or_query=SELECT_QUERY,
        external_access_integration=EXTERNAL_ACCESS_INTEGRATION,
        imports=[jar_path],
        is_query=True,
        secret=SECRET,
    )
    assert client.schema == expected_schema
    assert client.raw_schema == raw_schema


def test_data_ingestion(session, jar_path):
    client = JDBC(
        session,
        URL,
        table_or_query=SELECT_QUERY,
        external_access_integration=EXTERNAL_ACCESS_INTEGRATION,
        imports=[jar_path],
        is_query=True,
        secret=SECRET,
    )
    client.schema
    partitions_table = random_name_for_temp_object(TempObjectType.TABLE)
    session.create_dataframe(
        [[query] for query in client.partitions], schema=["partition"]
    ).write.save_as_table(partitions_table, table_type="temp")

    df = client.to_result_snowpark_df(
        client.read(partitions_table), client.schema
    ).order_by("ID")
    assert df.collect() == expected_data


def test_jdbc_connection_error(session, udtf_configs, jar_path):
    udtf_configs_no_secret = {
        "external_access_integration": EXTERNAL_ACCESS_INTEGRATION,
        "imports": [jar_path],
    }

    # Unsupported URLs must be rejected before submitting any SQL.
    with session.query_history(include_error=True, include_describe=True) as history:
        with pytest.raises(
            ValueError,
            match="^Unsupported or malformed JDBC URL; use a supported connection URL "
            "and the secret for credentials$",
        ):
            session.read.jdbc(
                url="jdbc:invalid:url", udtf_configs=udtf_configs, query=SELECT_QUERY
            ).collect()
    assert history.queries == []

    # secret not in EAI
    with pytest.raises(
        ValueError,
        match="external_access_integration, secret and imports must be specified in udtf configs",
    ):
        session.read.jdbc(
            url=URL, udtf_configs=udtf_configs_no_secret, query=SELECT_QUERY
        )

    # Missing secret
    with pytest.raises(
        SnowparkSQLException,
        match="Secret 'INVALID_SECRET' does not exist or operation not authorized",
    ):
        client = JDBC(
            session,
            URL,
            table_or_query=SELECT_QUERY,
            external_access_integration=EXTERNAL_ACCESS_INTEGRATION,
            imports=[jar_path],
            is_query=True,
            secret="INVALID_SECRET",
        )
        client.schema


def test_empty_query(session, udtf_configs):
    df = session.read.jdbc(
        url=URL, udtf_configs=udtf_configs, query=EMPTY_QUERY
    ).order_by("ID")
    assert df.collect() == []


def test_postgres_multiple_partitions_execute(session, postgres_udtf_configs):
    """Actually execute a partitioned read, not just check the generated SQL.

    Each partition is a separate ``process()`` invocation, so this covers the
    repeated-invocation path that only renders as SQL strings in
    ``test_partitions``.
    """
    row_count = 100
    df = session.read.jdbc(
        url=POSTGRES_URL,
        udtf_configs=postgres_udtf_configs,
        query=f"select i as id from generate_series(1,{row_count}) i",
        column="ID",
        lower_bound=0,
        upper_bound=row_count,
        num_partitions=3,
    )
    ids = sorted(int(row["ID"]) for row in df.collect())
    # No rows dropped, none duplicated across partition boundaries.
    assert ids == list(range(1, row_count + 1))


def test_postgres_many_partitions_share_handler(session, postgres_udtf_configs):
    """SNOW-4537762: with many partitions Snowflake routes several partition rows
    to one handler instance, so ``process()`` runs more than once per handler and
    must not reuse a connection closed by the previous call."""
    row_count = 2000
    df = session.read.jdbc(
        url=POSTGRES_URL,
        udtf_configs=postgres_udtf_configs,
        query=f"select i as id from generate_series(1,{row_count}) i",
        column="ID",
        lower_bound=1,
        upper_bound=row_count,
        num_partitions=200,
    )
    ids = sorted(int(row["ID"]) for row in df.collect())
    assert ids == list(range(1, row_count + 1))


def test_postgres_invalid_query_reports_ingestion_error(session, postgres_udtf_configs):
    """A source-side query failure must keep the ``Ingestion error: `` prefix.

    The query is executed inside the UDTF's lazily evaluated Stream, so this
    guards the in-lambda handler catching ``Exception`` rather than only
    ``SQLException``.
    """
    # A predicate is used only during ingestion, so inference must succeed first.
    df = session.read.jdbc(
        url=POSTGRES_URL,
        udtf_configs=postgres_udtf_configs,
        query="SELECT 1 AS id",
        predicates=["missing_ingestion_column = 1"],
    )
    with pytest.raises(SnowparkSQLException, match="Ingestion error: "):
        df.collect()


def test_connect_postgres(session, postgres_udtf_configs):
    df = session.read.jdbc(
        url=POSTGRES_URL,
        udtf_configs=postgres_udtf_configs,
        query=POSTGRES_SELECT_QUERY,
    ).order_by("BIGSERIAL_COL")
    assert df.collect() == postgres_expected_data


@pytest.mark.parametrize(
    "session_init_statement", ["SELECT pg_sleep(5)", ["SELECT pg_sleep(5)"]]
)
def test_postgres_session_init_statement(
    session, postgres_udtf_configs, session_init_statement
):
    with pytest.raises(
        SnowparkSQLException,
        match="Ingestion error: JDBC read failed",
    ) as exc_info:
        session.read.jdbc(
            url=POSTGRES_URL,
            udtf_configs=postgres_udtf_configs,
            query=POSTGRES_SELECT_QUERY,
            query_timeout=1,
            session_init_statement=session_init_statement,
        ).collect()
    error_message = str(exc_info.value)
    assert "canceling statement due to user request" not in error_message
    assert "org.postgresql.util.PSQLException" not in error_message

    # The same initialization and query must succeed when the timeout permits it.
    df = session.read.jdbc(
        url=POSTGRES_URL,
        udtf_configs=postgres_udtf_configs,
        query=POSTGRES_SELECT_QUERY,
        query_timeout=30,
        session_init_statement=session_init_statement,
    ).order_by("BIGSERIAL_COL")
    assert df.collect() == postgres_expected_data


def test_telemetry(session, udtf_configs):
    with patch(
        "snowflake.snowpark._internal.telemetry.TelemetryClient.send_data_source_perf_telemetry"
    ) as mock_telemetry:
        df = session.read.jdbc(url=URL, udtf_configs=udtf_configs, query=SELECT_QUERY)
    telemetry_json = mock_telemetry.call_args[0][0]
    assert telemetry_json["function_name"] == "DataFrameReader.jdbc"
    assert telemetry_json["ingestion_mode"] == "udtf_ingestion"
    assert telemetry_json["dbms_type"] == "oracle"
    assert "ojdbc17-23.9.0.25.07.jar" in telemetry_json["imports"][0]
    assert telemetry_json["end_to_end_duration"] > 0
    assert telemetry_json["schema"] == df.schema.simple_string()


def test_connect_mysql(session, mysql_udtf_configs):
    df = session.read.jdbc(
        url=MYSQL_URL,
        udtf_configs=mysql_udtf_configs,
        query=MYSQL_SELECT_QUERY,
    ).order_by("ID")
    assert df.collect() == mysql_expected_data


def test_connect_sql_server(session, sql_server_udtf_configs):
    df = session.read.jdbc(
        url=SQL_SERVER_URL,
        udtf_configs=sql_server_udtf_configs,
        query=SQL_SERVER_QUERY,
    ).order_by("ID")
    assert df.collect() == sql_sever_expected_data


def _with_string_literals(query):
    """Wrap a query in an always-true filter that uses string literals, an escaped
    quote, a backslash and a newline (SNOW-4522827)."""
    return (
        f"SELECT * FROM ({query}) LITERAL_Q\n"
        "WHERE 'O''Brien' = 'O''Brien' AND 'a\\b' <> 'x'"
    )


def test_query_with_string_literals_oracle(session, udtf_configs):
    df = session.read.jdbc(
        url=URL, udtf_configs=udtf_configs, query=_with_string_literals(SELECT_QUERY)
    ).order_by("ID")
    assert df.collect() == expected_data


def test_query_with_string_literal_filter_oracle(session, udtf_configs):
    # A literal that actually filters rows, compared with the same filter as a predicate.
    query = f"SELECT * FROM ({SELECT_QUERY}) Q WHERE VARCHAR2_COL <> 'no such value'"
    df = session.read.jdbc(url=URL, udtf_configs=udtf_configs, query=query)
    df_predicate = session.read.jdbc(
        url=URL,
        udtf_configs=udtf_configs,
        table=TABLE_NAME,
        predicates=["VARCHAR2_COL <> 'no such value'"],
    )
    assert df.order_by("ID").collect() == df_predicate.order_by("ID").collect()


def test_query_with_string_literals_postgres(session, postgres_udtf_configs):
    df = session.read.jdbc(
        url=POSTGRES_URL,
        udtf_configs=postgres_udtf_configs,
        query=_with_string_literals(POSTGRES_SELECT_QUERY),
    ).order_by("BIGSERIAL_COL")
    assert df.collect() == postgres_expected_data


def test_query_with_string_literals_mysql(session, mysql_udtf_configs):
    df = session.read.jdbc(
        url=MYSQL_URL,
        udtf_configs=mysql_udtf_configs,
        query=_with_string_literals(MYSQL_SELECT_QUERY),
    ).order_by("ID")
    assert df.collect() == mysql_expected_data


def test_query_with_string_literals_sql_server(session, sql_server_udtf_configs):
    df = session.read.jdbc(
        url=SQL_SERVER_URL,
        udtf_configs=sql_server_udtf_configs,
        query=_with_string_literals(SQL_SERVER_QUERY),
    ).order_by("ID")
    assert df.collect() == sql_sever_expected_data


def test_postgres_with_default_ddl_collation(session, postgres_udtf_configs):
    """The partition table inherits DEFAULT_DDL_COLLATION from the current schema;
    passing that collated column to the read UDTF used to fail with
    "Invalid argument types for function ...: (VARCHAR(134217728))"."""
    original_schema = session.get_fully_qualified_current_schema()
    schema = f"JDBC_COLLATION_{generate_random_alphanumeric(8)}"
    session.sql(f"create schema {schema} DEFAULT_DDL_COLLATION = 'en-ci'").collect()
    try:
        session.use_schema(schema)
        df = session.read.jdbc(
            url=POSTGRES_URL,
            udtf_configs=postgres_udtf_configs,
            query="select 1 as a, 2 as b",
        )
        assert [tuple(r) for r in df.collect()] == [(1, 2)]
    finally:
        session.use_schema(original_schema)
        session.sql(f"drop schema if exists {schema}").collect()


@pytest.mark.parametrize("source", ["oracle", "postgres", "mysql", "sql_server"])
@pytest.mark.parametrize("custom_schema", [None, "PAYLOAD STRING", "PAYLOAD BINARY"])
def test_jdbc_binary_bytes(
    session,
    udtf_configs,
    postgres_udtf_configs,
    mysql_udtf_configs,
    sql_server_udtf_configs,
    source,
    custom_schema,
):
    """Only connection-local tables; every byte survives even with UTF-8 input format."""
    values = [
        None,
        b"",
        b"\x00",
        b"\x80\xff",
        b"\xde\xad\xbe\xef\x00",
        bytes(range(256)),
    ]
    url, configs = {
        "oracle": (URL, udtf_configs),
        "postgres": (POSTGRES_URL, postgres_udtf_configs),
        "mysql": (MYSQL_URL, mysql_udtf_configs),
        "sql_server": (SQL_SERVER_URL, sql_server_udtf_configs),
    }[source]
    init = []
    if source == "oracle":
        # Oracle RAW treats empty as NULL; EMPTY_BLOB preserves an empty LOB.
        rows = " UNION ALL ".join(
            f"SELECT {index} AS ID, HEXTORAW('{value.hex() if value is not None else ''}') AS R FROM DUAL"
            for index, value in enumerate(values)
        )
        query = (
            "SELECT ID, R, CASE WHEN ID = 1 THEN EMPTY_BLOB() ELSE TO_BLOB(R) END AS PAYLOAD "
            f"FROM ({rows})"
        )
        binary_columns = ["R", "PAYLOAD"]
    else:
        table, create, types = {
            "postgres": ("jdbc_binary", "CREATE TEMP TABLE", "PAYLOAD BYTEA"),
            "mysql": (
                "jdbc_binary",
                "CREATE TEMPORARY TABLE",
                "PAYLOAD VARBINARY(256), FIXED BINARY(255), TINY TINYBLOB, B BLOB, M MEDIUMBLOB, L LONGBLOB",
            ),
            "sql_server": (
                "#jdbc_binary",
                "CREATE TABLE",
                "PAYLOAD VARBINARY(256), FIXED BINARY(256), B VARBINARY(MAX), IMG IMAGE",
            ),
        }[source]
        binary_columns = [definition.split()[0] for definition in types.split(", ")]
        init.append(f"{create} {table} (ID INTEGER, {types})")
        for index, value in enumerate(values):
            literal = (
                "NULL"
                if value is None
                else {
                    "postgres": f"decode('{value.hex()}', 'hex')",
                    "mysql": f"X'{value.hex()}'",
                    "sql_server": f"0x{value.hex()}",
                }[source]
            )
            literals = [
                f"SUBSTRING({literal}, 1, 255)"
                if source == "mysql" and name in ("TINY", "FIXED")
                else literal
                for name in binary_columns
            ]
            init.append(f"INSERT INTO {table} VALUES ({index}, {', '.join(literals)})")
        query = f"SELECT * FROM {table}"

    previous = session.sql(
        "SHOW PARAMETERS LIKE 'BINARY_INPUT_FORMAT' IN SESSION"
    ).collect()[0]["value"]
    try:
        session.sql("ALTER SESSION SET BINARY_INPUT_FORMAT = 'UTF-8'").collect()
        df = session.read.jdbc(
            url=url,
            udtf_configs=configs,
            query=query,
            session_init_statement=init,
            custom_schema=custom_schema,
        )
        rows = df.order_by("ID").collect()
        assert len(rows) == len(values)
        for name in binary_columns:
            is_string = name == "PAYLOAD" and custom_schema == "PAYLOAD STRING"
            assert df.schema[name].datatype == (
                StringType() if is_string else BinaryType()
            )
            for row, value in zip(rows, values):
                expected = value
                if source == "oracle" and name == "R" and value == b"":
                    expected = None
                elif name == "FIXED" and value is not None:
                    width = 255 if source == "mysql" else 256
                    expected = value[:width].ljust(width, b"\x00")
                elif name == "TINY" and value is not None:
                    expected = value[:255]
                if is_string and expected is not None:
                    expected = expected.hex().upper()
                assert row[name] == expected, (source, name, row["ID"])
    finally:
        session.sql(f"ALTER SESSION SET BINARY_INPUT_FORMAT = '{previous}'").collect()


def test_jdbc_custom_binary_from_text(session, postgres_udtf_configs):
    previous = session.sql(
        "SHOW PARAMETERS LIKE 'BINARY_INPUT_FORMAT' IN SESSION"
    ).collect()[0]["value"]
    try:
        session.sql("ALTER SESSION SET BINARY_INPUT_FORMAT = 'UTF-8'").collect()
        df = session.read.jdbc(
            url=POSTGRES_URL,
            udtf_configs=postgres_udtf_configs,
            query="SELECT 'not hex'::text AS PAYLOAD",
            custom_schema="PAYLOAD BINARY",
        )
        assert df.collect()[0][0] == b"not hex"
    finally:
        session.sql(f"ALTER SESSION SET BINARY_INPUT_FORMAT = '{previous}'").collect()


def test_jdbc_oracle_table_blob(session, udtf_configs):
    """Read an existing source table without invoking its destructive setup fixture."""
    df = session.read.jdbc(
        url=URL,
        udtf_configs=udtf_configs,
        query="SELECT BLOB_COL, RAWTOHEX(DBMS_LOB.SUBSTR(BLOB_COL, 2000, 1)) AS HEX_VALUE FROM ALL_TYPE_TABLE",
    )
    assert df.schema["BLOB_COL"].datatype == BinaryType()
    rows = df.collect()
    assert rows and any(row[0] is not None for row in rows)
    for value, hex_value in rows:
        assert value == (None if hex_value is None else bytes.fromhex(hex_value))


@pytest.mark.parametrize("size", [8 * 1024 * 1024, 8 * 1024 * 1024 + 1])
def test_jdbc_binary_size_limit(session, postgres_udtf_configs, size):
    from snowflake.snowpark.functions import octet_length

    df = session.read.jdbc(
        url=POSTGRES_URL,
        udtf_configs=postgres_udtf_configs,
        query=f"SELECT decode(repeat('ab', {size}), 'hex') AS PAYLOAD",
    )
    if size > 8 * 1024 * 1024:
        with pytest.raises(
            SnowparkSQLException, match="8388608-byte limit for hex transport"
        ):
            df.collect()
    else:
        assert df.select(octet_length("PAYLOAD")).collect()[0][0] == size
