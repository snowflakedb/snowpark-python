#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import logging
import math
from decimal import Decimal

import pytest

from snowflake.snowpark import Row
from snowflake.snowpark._internal.data_source.drivers.pymsql_driver import (
    PymysqlDriver,
    PymysqlTypeCode,
)
from snowflake.snowpark._internal.data_source.utils import DBMS_TYPE
from snowflake.snowpark.types import StructType, StructField, StringType
from snowflake.snowpark.exceptions import (
    SnowparkDataframeReaderException,
    SnowparkSQLException,
)
from tests.resources.test_data_source_dir.test_mysql_data import (
    mysql_real_data,
    MysqlType,
    mysql_schema,
    mysql_more_column_schema,
    mysql_less_column_schema,
    mysql_unicode_schema,
    mysql_double_quoted_schema,
    MYSQL_TEST_EXTERNAL_ACCESS_INTEGRATION,
)
from tests.utils import RUNNING_ON_JENKINS, Utils
from tests.parameters import MYSQL_CONNECTION_PARAMETERS

DEPENDENCIES_PACKAGE_UNAVAILABLE = True
try:
    import pymysql  # noqa: F401
    import pandas  # noqa: F401

    DEPENDENCIES_PACKAGE_UNAVAILABLE = False
except ImportError:
    pass


pytestmark = [
    pytest.mark.skip(
        reason="Temporarily skipping all data source tests until the fix lands"
    ),
    pytest.mark.skipif(DEPENDENCIES_PACKAGE_UNAVAILABLE, reason="Missing 'pymysql'"),
    pytest.mark.skipif(
        RUNNING_ON_JENKINS, reason="cannot access external datasource from jenkins"
    ),
    pytest.mark.skipif(
        "config.getoption('local_testing_mode', default=False)",
        reason="feature not available in local testing",
    ),
]


TEST_TABLE_NAME = "ALL_TYPES_TABLE"
TEST_QUERY = "select * from ALL_TYPES_TABLE"


def create_connection_mysql():
    import pymysql  # noqa: F811

    # TODO: SNOW-2112895 make key in connection parameters align with driver
    conn = pymysql.connect(
        user=MYSQL_CONNECTION_PARAMETERS["username"],
        password=MYSQL_CONNECTION_PARAMETERS["password"],
        host=MYSQL_CONNECTION_PARAMETERS["host"],
        database=MYSQL_CONNECTION_PARAMETERS["database"],
    )
    return conn


@pytest.mark.parametrize(
    "create_connection, table_name, query",
    [
        (
            create_connection_mysql,
            TEST_TABLE_NAME,
            None,
        ),
        (
            create_connection_mysql,
            None,
            TEST_QUERY,
        ),
        (
            create_connection_mysql,
            None,
            f"({TEST_QUERY})",
        ),
    ],
)
@pytest.mark.parametrize(
    "custom_schema",
    [
        mysql_schema,
        mysql_more_column_schema,
        mysql_less_column_schema,
        None,
    ],
)
def test_basic_mysql(session, create_connection, table_name, query, custom_schema):
    df = session.read.dbapi(
        create_connection, table=table_name, query=query, custom_schema=custom_schema
    )
    Utils.check_answer(df, mysql_real_data)
    assert df.schema == mysql_schema


@pytest.mark.parametrize(
    "create_connection, table_name, query, expected_result",
    [
        (
            create_connection_mysql,
            TEST_TABLE_NAME,
            None,
            mysql_real_data,
        ),
        (
            create_connection_mysql,
            None,
            TEST_QUERY,
            mysql_real_data,
        ),
    ],
)
@pytest.mark.parametrize("fetch_size", [1, 3])
def test_dbapi_batch_fetch(
    session, create_connection, table_name, query, expected_result, fetch_size, caplog
):
    with caplog.at_level(logging.DEBUG):
        df = session.read.dbapi(
            create_connection,
            table=table_name,
            query=query,
            max_workers=4,
            fetch_size=fetch_size,
        )
        # we only expect math.ceil(len(expected_result) / fetch_size) parquet files to be generated
        # for example, 5 rows, fetch size 2, we expect 3 parquet files
        assert caplog.text.count("Retrieved BytesIO parquet from queue") == math.ceil(
            len(expected_result) / fetch_size
        )
        assert df.order_by("ID").collect() == expected_result


def test_pymysql_driver_coverage(caplog):
    mysql_driver = PymysqlDriver(create_connection_mysql, DBMS_TYPE.MYSQL_DB)
    mysql_driver.to_snow_type(
        [
            MysqlType(
                "NUMBER_COL", PymysqlTypeCode((246, Decimal)), None, None, 41, 2, True
            )
        ]
    )
    assert "Snowpark does not support column" in caplog.text


@pytest.mark.parametrize(
    "custom_schema",
    [
        mysql_unicode_schema,
        None,
    ],
)
def test_unicode_column_name_mysql(session, custom_schema):
    df = session.read.dbapi(
        create_connection_mysql, table="用户資料", custom_schema=custom_schema
    )
    assert df.collect() == [Row(編號=1, 姓名="山田太郎", 國家="日本", 備註="これはUnicodeテストです")]
    assert df.schema == mysql_unicode_schema


@pytest.mark.parametrize(
    "custom_schema",
    [
        mysql_double_quoted_schema,
        None,
    ],
)
def test_double_quoted_column_name_mysql(session, custom_schema):
    df = session.read.dbapi(
        create_connection_mysql, table='"UserProfile"', custom_schema=custom_schema
    )
    assert df.collect() == [
        Row(
            Id=1,
            FullName="John Doe",
            Country="USA",
            Notes="This is a case-sensitive example.",
        )
    ]
    assert df.schema == mysql_double_quoted_schema


def test_embedded_quote_alias_has_no_side_effects_mysql(session):
    conn = create_connection_mysql()
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {TEST_TABLE_NAME}")
            before_count = cur.fetchone()[0]

        embedded_quote_alias = (
            f"y` FROM {TEST_TABLE_NAME};DELETE FROM {TEST_TABLE_NAME};--"
        )
        escaped_alias = embedded_quote_alias.replace("`", "``")
        crafted_query = f"SELECT 1 AS `{escaped_alias}`"

        df = session.read.dbapi(create_connection_mysql, query=crafted_query)
        assert len(df.collect()) == 1

        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {TEST_TABLE_NAME}")
            after_count = cur.fetchone()[0]
        assert after_count == before_count
    finally:
        conn.close()


@pytest.mark.parametrize(
    "data, number_of_columns, expected_result",
    [
        (
            [(1, 2.00, "aa", b"asd")],
            4,
            [int, float, str, bytes],
        ),
        (
            [],
            4,
            [str, str, str, str],
        ),
        (
            [(1, 2.00, None, b"asd")],
            4,
            [int, float, str, bytes],
        ),
        (
            [(1, 2.00, "aa", b"asd"), (1, 2.00, "aa", "asd")],
            4,
            [int, float, str, str],
        ),
    ],
)
def test_infer_type_from_data(data, number_of_columns, expected_result):
    result = PymysqlDriver.infer_type_from_data(data, number_of_columns)
    assert result == expected_result


@pytest.mark.udf
def test_udtf_ingestion_mysql(session, caplog):
    from tests.parameters import MYSQL_CONNECTION_PARAMETERS

    def create_connection_mysql():
        import pymysql  # noqa: F811

        conn = pymysql.connect(
            user=MYSQL_CONNECTION_PARAMETERS["username"],
            password=MYSQL_CONNECTION_PARAMETERS["password"],
            host=MYSQL_CONNECTION_PARAMETERS["host"],
            database=MYSQL_CONNECTION_PARAMETERS["database"],
        )
        return conn

    df = session.read.dbapi(
        create_connection_mysql,
        table=TEST_TABLE_NAME,
        udtf_configs={
            "external_access_integration": MYSQL_TEST_EXTERNAL_ACCESS_INTEGRATION
        },
    ).order_by("ID")

    Utils.check_answer(df, mysql_real_data)
    assert df.schema == mysql_schema

    # check that udtf is used
    assert (
        "TEMPORARY  FUNCTION  SNOWPARK_TEMP_FUNCTION" "" in caplog.text
        and "table(SNOWPARK_TEMP_FUNCTION" in caplog.text
    )


def test_pymysql_driver_udtf_class_builder():
    """Test the UDTF class builder in PymysqlDriver using a real pymysql connection"""
    # Create the driver with the real connection function
    driver = PymysqlDriver(create_connection_mysql, DBMS_TYPE.MYSQL_DB)

    # Get the UDTF class with a small fetch size to test batching
    UDTFClass = driver.udtf_class_builder(
        fetch_size=2, session_init_statement=["select 1"]
    )

    # Instantiate the UDTF class
    udtf_instance = UDTFClass()

    # Test with a simple query that should return a few rows
    test_query = f"SELECT * FROM {TEST_TABLE_NAME} LIMIT 5"
    result_rows = list(udtf_instance.process(test_query))

    # Verify we got some data back (we know the test table has data from other tests)
    assert len(result_rows) > 0

    # Test with a query that returns specific columns
    test_columns_query = f"SELECT INTCOL, DOUBLECOL FROM {TEST_TABLE_NAME} LIMIT 3"
    column_result_rows = list(udtf_instance.process(test_columns_query))

    # Verify we got data with the right structure (2 columns)
    assert len(column_result_rows) > 0
    assert len(column_result_rows[0]) == 2  # Two columns


def test_server_side_cursor():
    conn = create_connection_mysql()
    driver = PymysqlDriver(create_connection_mysql, DBMS_TYPE.MYSQL_DB)
    cursor = driver.get_server_cursor_if_supported(conn)
    assert isinstance(cursor, pymysql.cursors.SSCursor)
    cursor.close()
    conn.close()


def test_unsupported_type():

    schema = PymysqlDriver(create_connection_mysql, DBMS_TYPE.MYSQL_DB).to_snow_type(
        [("test_col", "unsupported_type", None, None, 0, 0, True)]
    )
    assert schema == StructType([StructField("TEST_COL", StringType(), nullable=True)])


def test_mysql_non_retryable_error(session):
    with pytest.raises(
        SnowparkDataframeReaderException,
        match="You have an error in your SQL syntax",
    ):
        session.read.dbapi(
            create_connection_mysql,
            table=TEST_TABLE_NAME,
            predicates=["invalid syntax"],
        )


def test_session_init(session):
    with pytest.raises(
        SnowparkDataframeReaderException,
        match="Mock error to test init_statement",
    ):
        session.read.dbapi(
            create_connection_mysql,
            table=TEST_TABLE_NAME,
            session_init_statement=[
                "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Mock error to test init_statement'"
            ],
        )


def test_session_init_udtf(session):
    udtf_configs = {
        "external_access_integration": MYSQL_TEST_EXTERNAL_ACCESS_INTEGRATION
    }

    def create_connection_udtf_mysql():
        import pymysql  # noqa: F811

        conn = pymysql.connect(
            user=MYSQL_CONNECTION_PARAMETERS["username"],
            password=MYSQL_CONNECTION_PARAMETERS["password"],
            host=MYSQL_CONNECTION_PARAMETERS["host"],
            database=MYSQL_CONNECTION_PARAMETERS["database"],
        )
        return conn

    with pytest.raises(
        SnowparkSQLException,
        match="Mock error to test init_statement",
    ):
        session.read.dbapi(
            create_connection_udtf_mysql,
            table=TEST_TABLE_NAME,
            session_init_statement=[
                "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Mock error to test init_statement'"
            ],
            udtf_configs=udtf_configs,
        ).collect()


@pytest.mark.parametrize(
    "udtf_configs",
    [
        None,
        {
            "external_access_integration": MYSQL_TEST_EXTERNAL_ACCESS_INTEGRATION,
        },
    ],
)
def test_mysql_with_connection_parameters_local_ingestion(session, udtf_configs):
    """Test connection_parameters with local/default ingestion."""

    def create_connection_with_params(
        user=None, password=None, host=None, database=None, **kwargs
    ):
        if kwargs.get("extra_param") != "extra_value":
            raise ValueError("extra_param should be extra_value")
        import pymysql

        return pymysql.connect(
            user=user,
            password=password,
            host=host,
            database=database,
        )

    connection_params = {
        "user": MYSQL_CONNECTION_PARAMETERS["username"],
        "password": MYSQL_CONNECTION_PARAMETERS["password"],
        "host": MYSQL_CONNECTION_PARAMETERS["host"],
        "database": MYSQL_CONNECTION_PARAMETERS["database"],
        "extra_param": "extra_value",  # Extra param to verify arbitrary params are passed
    }

    df = session.read.dbapi(
        create_connection_with_params,
        table=TEST_TABLE_NAME,
        custom_schema=mysql_schema,
        connection_parameters=connection_params,
        udtf_configs=udtf_configs,
    )
    Utils.check_answer(df, mysql_real_data)
