#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import datetime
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
    BooleanType,
    DoubleType,
    FloatType,
    StringType,
    StructField,
    StructType,
    TimestampTimeZone,
    TimestampType,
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


@pytest.mark.parametrize(
    "url_fixture, init, query, expected_types, expected_rows",
    [
        (
            "postgres",
            [
                "create temp table bool_bit (bo bool, b1 bit(1), b4 bit(4))",
                "insert into bool_bit values (true, B'1', B'1010'), (false, B'0', B'0001'), (null, null, null)",
            ],
            "select * from bool_bit",
            [BooleanType(), StringType(), StringType()],
            [(True, "1", "1010"), (False, "0", "0001"), (None, None, None)],
        ),
        (
            "mysql",
            [
                "create temporary table bool_bit (b1 bit(1), t1 tinyint(1), bo boolean)",
                "insert into bool_bit values (b'1', 5, true), (b'0', 0, false), (null, null, null)",
            ],
            "select * from bool_bit",
            # MySQL reports TINYINT(1) like BIT(1), and it can hold 5: keep strings.
            [StringType(), StringType(), StringType()],
            [("1", "5", "1"), ("0", "0", "0"), (None, None, None)],
        ),
        (
            "sql_server",
            [
                "create table #bool_bit (b bit)",
                "insert into #bool_bit values (1), (0), (null)",
            ],
            "select * from #bool_bit",
            [BooleanType()],
            [(True,), (False,), (None,)],
        ),
    ],
)
def test_jdbc_boolean_and_bit_columns(
    session,
    postgres_udtf_configs,
    mysql_udtf_configs,
    sql_server_udtf_configs,
    url_fixture,
    init,
    query,
    expected_types,
    expected_rows,
):
    """SNOW-4537767: Postgres bool and SQL Server bit used to be read as strings."""
    url, configs = {
        "postgres": (POSTGRES_URL, postgres_udtf_configs),
        "mysql": (MYSQL_URL, mysql_udtf_configs),
        "sql_server": (SQL_SERVER_URL, sql_server_udtf_configs),
    }[url_fixture]
    df = session.read.jdbc(
        url=url, udtf_configs=configs, query=query, session_init_statement=init
    )
    assert [f.datatype for f in df.schema.fields] == expected_types
    assert sorted((tuple(r) for r in df.collect()), key=str) == sorted(
        expected_rows, key=str
    )


UTC = datetime.timezone.utc


@pytest.mark.parametrize(
    "url_fixture, init, query, expected_types, expected_row",
    [
        (
            "oracle",
            [],
            "SELECT TIMESTAMP '2024-01-01 10:00:00.123 -08:00' AS TZ, "
            "TIMESTAMP '2024-07-01 10:00:00 Asia/Kolkata' AS TZR, "
            "CAST(TIMESTAMP '2024-01-01 10:00:00 +00:00' AS TIMESTAMP WITH LOCAL TIME ZONE) AS LTZ, "
            "INTERVAL '2' DAY AS IV FROM DUAL",
            [
                TimestampType(TimestampTimeZone.TZ),
                TimestampType(TimestampTimeZone.TZ),
                TimestampType(TimestampTimeZone.LTZ),
                StringType(),
            ],
            (
                datetime.datetime(2024, 1, 1, 18, 0, 0, 123000, tzinfo=UTC),
                datetime.datetime(2024, 7, 1, 4, 30, tzinfo=UTC),
                datetime.datetime(2024, 1, 1, 10, 0, tzinfo=UTC),
                "2 0:0:0.0",
            ),
        ),
        (
            "postgres",
            [],
            "select '2024-07-01 10:00+05:30'::timestamptz as tz, '03:04:05-08'::timetz as ttz",
            [TimestampType(TimestampTimeZone.TZ), StringType()],
            (datetime.datetime(2024, 7, 1, 4, 30, tzinfo=UTC), "03:04:05-08"),
        ),
        (
            "sql_server",
            [],
            "select cast('2024-07-01 10:00:00 +05:30' as datetimeoffset) as dto",
            [TimestampType(TimestampTimeZone.TZ)],
            (datetime.datetime(2024, 7, 1, 4, 30, tzinfo=UTC),),
        ),
    ],
)
def test_jdbc_time_zone_columns(
    session,
    udtf_configs,
    postgres_udtf_configs,
    sql_server_udtf_configs,
    url_fixture,
    init,
    query,
    expected_types,
    expected_row,
):
    """SNOW-4537767: time-zone aware values used to be VARIANT strings, and
    Postgres timestamptz lost its time zone."""
    url, configs = {
        "oracle": (URL, udtf_configs),
        "postgres": (POSTGRES_URL, postgres_udtf_configs),
        "sql_server": (SQL_SERVER_URL, sql_server_udtf_configs),
    }[url_fixture]
    df = session.read.jdbc(
        url=url, udtf_configs=configs, query=query, session_init_statement=init
    )
    assert [f.datatype for f in df.schema.fields] == expected_types
    # Aware datetimes compare by instant, whatever offset they are returned in.
    assert tuple(df.collect()[0]) == expected_row
