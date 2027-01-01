#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import logging
import math
from collections import namedtuple
from unittest.mock import patch

import pytest

from snowflake.snowpark import Row
from snowflake.snowpark._internal.data_source.drivers.oracledb_driver import (
    output_type_handler,
)
from snowflake.snowpark._internal.data_source import DataSourcePartitioner
from snowflake.snowpark._internal.data_source.drivers import (
    OracledbDriver,
)
from snowflake.snowpark._internal.data_source.utils import (
    DBMS_TYPE,
)
from snowflake.snowpark.types import StructType, StructField, StringType
from snowflake.snowpark.exceptions import (
    SnowparkDataframeReaderException,
    SnowparkSQLException,
)
from tests.parameters import ORACLEDB_CONNECTION_PARAMETERS
from tests.resources.test_data_source_dir.test_data_source_data import (
    OracleDBType,
    oracledb_real_data,
    oracledb_real_data_small,
    oracledb_real_schema,
    oracledb_less_column_schema,
    oracledb_more_column_schema,
    oracledb_unicode_schema,
    oracledb_double_quoted_schema,
)
from tests.utils import Utils, IS_GCP_TEST_ACCOUNT, IS_MACOS, RUNNING_ON_JENKINS

DEPENDENCIES_PACKAGE_UNAVAILABLE = True
try:
    import pandas  # noqa: F401
    import oracledb  # noqa: F401

    DEPENDENCIES_PACKAGE_UNAVAILABLE = False
except ImportError:
    pass


pytestmark = [
    pytest.mark.skipif(
        IS_MACOS,
        reason="CASEC-11000: the Oracle test database only allows static-IP CI runners",
    ),
    pytest.mark.skipif(
        "config.getoption('local_testing_mode', default=False)",
        reason="feature not available in local testing",
    ),
    pytest.mark.skipif(
        DEPENDENCIES_PACKAGE_UNAVAILABLE,
        reason="dependency is not available",
    ),
    pytest.mark.skipif(
        RUNNING_ON_JENKINS,
        reason="SNOW-2089683: oracledb real connection test failed on jenkins",
    ),
]


# CASEC-11000: the Oracle test database only allowlists stable Snowflake egress
# IPs, and GCP has none, so UDTF ingestion from the GCP test account is blocked.
skip_oracle_udtf = pytest.mark.skipif(
    IS_GCP_TEST_ACCOUNT,
    reason="CASEC-11000: GCP has no stable egress IPs to allowlist on the Oracle test DB",
)

ORACLEDB_TABLE_NAME = "ALL_TYPE_TABLE"
ORACLEDB_TABLE_NAME_SMALL = "ALL_TYPE_TABLE_SMALL"
ORACLEDB_TEST_EXTERNAL_ACCESS_INTEGRATION = "snowpark_dbapi_oracledb_test_integration"


def create_connection_oracledb():
    import oracledb

    host = ORACLEDB_CONNECTION_PARAMETERS["host"]
    port = ORACLEDB_CONNECTION_PARAMETERS["port"]
    service_name = ORACLEDB_CONNECTION_PARAMETERS["service_name"]
    username = ORACLEDB_CONNECTION_PARAMETERS["username"]
    password = ORACLEDB_CONNECTION_PARAMETERS["password"]
    dsn = f"{host}:{port}/{service_name}"
    connection = oracledb.connect(user=username, password=password, dsn=dsn)
    return connection


@pytest.mark.parametrize(
    "input_type, input_value",
    [
        ("table", ORACLEDB_TABLE_NAME),
        ("query", f"SELECT * FROM {ORACLEDB_TABLE_NAME}"),
        ("query", f"(SELECT * FROM {ORACLEDB_TABLE_NAME})"),
    ],
)
@pytest.mark.parametrize(
    "custom_schema",
    [
        oracledb_real_schema,
        oracledb_less_column_schema,
        oracledb_more_column_schema,
        None,
    ],
)
def test_basic_oracledb(session, input_type, input_value, custom_schema):
    input_dict = {
        input_type: input_value,
        "max_workers": 4,
        "query_timeout": 5,
        "custom_schema": custom_schema,
    }
    df = session.read.dbapi(create_connection_oracledb, **input_dict).order_by("ID")
    assert df.collect() == oracledb_real_data
    assert df.schema == oracledb_real_schema


@pytest.mark.parametrize(
    "create_connection, table_name, expected_result",
    [
        (
            create_connection_oracledb,
            ORACLEDB_TABLE_NAME,
            oracledb_real_data,
        ),
        (
            create_connection_oracledb,
            ORACLEDB_TABLE_NAME_SMALL,
            oracledb_real_data_small,
        ),
    ],
)
@pytest.mark.parametrize("fetch_size", [1, 3])
def test_dbapi_batch_fetch(
    session, create_connection, table_name, expected_result, fetch_size, caplog
):
    with caplog.at_level(logging.DEBUG):
        df = session.read.dbapi(
            create_connection, table=table_name, max_workers=4, fetch_size=fetch_size
        )
        # we only expect math.ceil(len(expected_result) / fetch_size) parquet files to be generated
        # for example, 5 rows, fetch size 2, we expect 3 parquet files
        assert caplog.text.count("Retrieved BytesIO parquet from queue") == math.ceil(
            len(expected_result) / fetch_size
        )
        assert df.order_by("ID").collect() == expected_result


def test_oracledb_driver_coverage(caplog):
    oracledb_driver = OracledbDriver(create_connection_oracledb, DBMS_TYPE.ORACLE_DB)
    conn = oracledb_driver.prepare_connection(oracledb_driver.create_connection(), 0)
    assert conn.outputtypehandler == output_type_handler

    oracledb_driver.to_snow_type(
        [OracleDBType("NUMBER_COL", oracledb.DB_TYPE_NUMBER, 40, 2, True)]
    )
    assert "Snowpark does not support column" in caplog.text


@pytest.mark.udf
@skip_oracle_udtf
def test_udtf_ingestion_oracledb(session):
    from tests.parameters import ORACLEDB_CONNECTION_PARAMETERS

    his = session.query_history()

    def create_connection_oracledb():
        import oracledb

        host = ORACLEDB_CONNECTION_PARAMETERS["host"]
        port = ORACLEDB_CONNECTION_PARAMETERS["port"]
        service_name = ORACLEDB_CONNECTION_PARAMETERS["service_name"]
        username = ORACLEDB_CONNECTION_PARAMETERS["username"]
        password = ORACLEDB_CONNECTION_PARAMETERS["password"]
        dsn = f"{host}:{port}/{service_name}"
        connection = oracledb.connect(user=username, password=password, dsn=dsn)
        return connection

    df = session.read.dbapi(
        create_connection_oracledb,
        table="ALL_TYPE_TABLE",
        udtf_configs={
            "external_access_integration": ORACLEDB_TEST_EXTERNAL_ACCESS_INTEGRATION
        },
    ).order_by("ID")

    Utils.check_answer(df, oracledb_real_data)
    assert df.schema == oracledb_real_schema

    # check that udtf is used
    flag = False
    for q in his.queries:
        if (
            """CREATE
TEMPORARY  FUNCTION  SNOWPARK_TEMP_FUNCTION"""
            in q.sql_text
        ):
            flag = True
    assert flag


def test_external_access_integration_not_set(session):
    with pytest.raises(
        ValueError,
        match="external_access_integration cannot be None when udtf ingestion is used.",
    ):
        session.read.dbapi(
            create_connection_oracledb, table=ORACLEDB_TABLE_NAME, udtf_configs={}
        )


@pytest.mark.parametrize(
    "custom_schema",
    [
        oracledb_unicode_schema,
        None,
    ],
)
def test_unicode_column_name_oracledb(session, custom_schema):
    df = session.read.dbapi(
        create_connection_oracledb, table='"用户資料"', custom_schema=custom_schema
    )
    assert df.collect() == [Row(編號=1, 姓名="山田太郎", 國家="日本", 備註="これはUnicodeテストです")]
    assert df.schema == oracledb_unicode_schema


@pytest.mark.parametrize(
    "custom_schema",
    [
        oracledb_double_quoted_schema,
        None,
    ],
)
def test_double_quoted_column_name_oracledb(session, custom_schema):
    df = session.read.dbapi(
        create_connection_oracledb, table='"UserProfile"', custom_schema=custom_schema
    )
    assert df.collect() == [
        Row(
            Id=1,
            FullName="John Doe",
            Country="USA",
            Notes="This is a case-sensitive example.",
        )
    ]
    assert df.schema == oracledb_double_quoted_schema


def test_embedded_quote_alias_has_no_side_effects_oracledb(session):
    conn = create_connection_oracledb()
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {ORACLEDB_TABLE_NAME}")
            before_count = cur.fetchone()[0]

        # Use a reserved keyword as a quoted identifier to exercise the
        # is_query=True alias quoting path without Oracle's ORA-03001 limitation
        # for embedded double-quotes in nested subqueries.
        crafted_query = 'SELECT 1 AS "select" FROM dual'
        partitioner = DataSourcePartitioner(
            create_connection_oracledb, crafted_query, is_query=True
        )
        partition_query = partitioner.partitions[0]
        assert ' AS "select"' in partition_query

        with conn.cursor() as cur:
            cur.execute(partition_query)
            rows = cur.fetchall()
        assert len(rows) == 1

        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {ORACLEDB_TABLE_NAME}")
            after_count = cur.fetchone()[0]
        assert after_count == before_count
    finally:
        conn.close()


def test_unsupported_type():
    invalid_type = OracleDBType("ID", "UNKNOWN", None, None, False)
    MockDescription = namedtuple(
        "mock_description", ["name", "type_code", "precision", "scale", "null_ok"]
    )

    schema = OracledbDriver(
        create_connection_oracledb, DBMS_TYPE.ORACLE_DB
    ).to_snow_type([MockDescription("test_col", invalid_type, 0, 0, True)])
    assert schema == StructType([StructField("TEST_COL", StringType(), nullable=True)])


def test_oracledb_non_retryable_error(session):
    with pytest.raises(
        SnowparkDataframeReaderException,
        match="ORA-00920: invalid relational operator",
    ):
        session.read.dbapi(
            create_connection_oracledb,
            table=ORACLEDB_TABLE_NAME,
            predicates=["invalid syntax"],
        ).collect()


def test_query_timeout_and_session_init(session):
    statement = """
    BEGIN
        DBMS_LOCK.SLEEP(5);
    END;
"""
    with pytest.raises(SnowparkDataframeReaderException) as error:
        session.read.dbapi(
            create_connection_oracledb,
            table=ORACLEDB_TABLE_NAME,
            query_timeout=1,
            session_init_statement=[statement],
        )
    assert "socket timed out while recovering from previous socket timeout" in str(
        error.value
    ) or "call timeout of 1000 ms exceeded" in str(error.value)


@skip_oracle_udtf
def test_query_timeout_and_session_init_udtf(session):
    udtf_configs = {
        "external_access_integration": ORACLEDB_TEST_EXTERNAL_ACCESS_INTEGRATION
    }
    statement = """
        BEGIN
            DBMS_LOCK.SLEEP(5);
        END;
    """

    def create_connection_udtf_oracledb():
        import oracledb

        host = ORACLEDB_CONNECTION_PARAMETERS["host"]
        port = ORACLEDB_CONNECTION_PARAMETERS["port"]
        service_name = ORACLEDB_CONNECTION_PARAMETERS["service_name"]
        username = ORACLEDB_CONNECTION_PARAMETERS["username"]
        password = ORACLEDB_CONNECTION_PARAMETERS["password"]
        dsn = f"{host}:{port}/{service_name}"
        connection = oracledb.connect(user=username, password=password, dsn=dsn)
        return connection

    with pytest.raises(
        SnowparkSQLException,
        match="call timeout of 1000 ms exceeded",
    ):
        session.read.dbapi(
            create_connection_udtf_oracledb,
            table=ORACLEDB_TABLE_NAME,
            query_timeout=1,
            session_init_statement=[statement],
            udtf_configs=udtf_configs,
        ).collect()


def test_oracledb_driver_udtf_class_builder():
    """Test the UDTF class builder in OracledbDriver using a real Oracledb connection"""
    # Create the driver with the real connection function
    driver = OracledbDriver(create_connection_oracledb, DBMS_TYPE.ORACLE_DB)

    # Get the UDTF class with a small fetch size to test batching
    UDTFClass = driver.udtf_class_builder(
        fetch_size=2, session_init_statement=["select 1 from dual"], query_timeout=1
    )

    # Instantiate the UDTF class
    udtf_instance = UDTFClass()

    # Test with a simple query that should return a few rows
    test_query = f"SELECT * FROM {ORACLEDB_TABLE_NAME}"
    result_rows = list(udtf_instance.process(test_query))

    # Verify we got some data back (we know the test table has data from other tests)
    assert len(result_rows) > 0

    # Test with a query that returns specific columns
    test_columns_query = f"SELECT ID, NUMBER_COL FROM {ORACLEDB_TABLE_NAME}"
    column_result_rows = list(udtf_instance.process(test_columns_query))

    # Verify we got data with the right structure (2 columns)
    assert len(column_result_rows) > 0
    assert len(column_result_rows[0]) == 2  # Two columns


def test_dbapi_no_hang_on_exit_when_worker_error(session):
    """
    Test that the dbapi reader does not hang on exit when a worker raises an error

    Ideally the test should be put in test_data_source_api.py,
    however, reproducing using SQLite is hard to achieve while pure mocking gets the test code too complex.
    Hence, we use Oracledb here which can repro the issue reliably without the fix.
    """
    with patch(
        "snowflake.snowpark._internal.data_source.drivers.base_driver.BaseDriver.data_source_data_to_pandas_df"
    ) as mock_data_source_data_to_pandas_df:
        # Mock the data_source_data_to_pandas_df method to raise RuntimeError
        mock_data_source_data_to_pandas_df.side_effect = RuntimeError(
            "conversion error"
        )

        # Expect the dbapi call to raise a SnowparkDataframeReaderException due to the worker error
        with pytest.raises(SnowparkDataframeReaderException, match="conversion error"):
            session.read.dbapi(
                create_connection_oracledb,
                table=ORACLEDB_TABLE_NAME,
                column="ID",
                lower_bound=0,
                upper_bound=100,
                num_partitions=10,
                max_workers=2,
            )


@pytest.mark.parametrize(
    "udtf_configs",
    [
        None,
        {
            "external_access_integration": ORACLEDB_TEST_EXTERNAL_ACCESS_INTEGRATION,
        },
    ],
)
@skip_oracle_udtf
def test_oracledb_with_connection_parameters(session, udtf_configs):
    """Test connection_parameters with local/default ingestion and UDTF ingestion."""

    def create_connection_with_params(user=None, password=None, dsn=None, **kwargs):
        if kwargs.get("extra_param") != "extra_value":
            raise ValueError("extra_param should be extra_value")
        import oracledb

        return oracledb.connect(user=user, password=password, dsn=dsn)

    host = ORACLEDB_CONNECTION_PARAMETERS["host"]
    port = ORACLEDB_CONNECTION_PARAMETERS["port"]
    service_name = ORACLEDB_CONNECTION_PARAMETERS["service_name"]
    username = ORACLEDB_CONNECTION_PARAMETERS["username"]
    password = ORACLEDB_CONNECTION_PARAMETERS["password"]
    dsn = f"{host}:{port}/{service_name}"

    connection_params = {
        "user": username,
        "password": password,
        "dsn": dsn,
        "extra_param": "extra_value",  # Extra param to verify arbitrary params are passed
    }

    df = session.read.dbapi(
        create_connection_with_params,
        table=ORACLEDB_TABLE_NAME,
        custom_schema=oracledb_real_schema,
        connection_parameters=connection_params,
        udtf_configs=udtf_configs,
    )
    Utils.check_answer(df, oracledb_real_data)


@pytest.mark.udf
@skip_oracle_udtf
def test_udtf_ingestion_oracledb_with_artifact_repository(session):
    """Verify artifact_repository in udtf_configs is forwarded to the UDTF creation DDL."""
    from tests.parameters import ORACLEDB_CONNECTION_PARAMETERS

    his = session.query_history()

    def create_connection_oracledb():
        import oracledb

        host = ORACLEDB_CONNECTION_PARAMETERS["host"]
        port = ORACLEDB_CONNECTION_PARAMETERS["port"]
        service_name = ORACLEDB_CONNECTION_PARAMETERS["service_name"]
        username = ORACLEDB_CONNECTION_PARAMETERS["username"]
        password = ORACLEDB_CONNECTION_PARAMETERS["password"]
        dsn = f"{host}:{port}/{service_name}"
        connection = oracledb.connect(user=username, password=password, dsn=dsn)
        return connection

    df = session.read.dbapi(
        create_connection_oracledb,
        table="ALL_TYPE_TABLE",
        udtf_configs={
            "external_access_integration": ORACLEDB_TEST_EXTERNAL_ACCESS_INTEGRATION,
            "artifact_repository": "SNOWPARK_PYTHON_TEST_REPOSITORY",
            "packages": ["oracledb", "snowflake-snowpark-python", "cloudpickle"],
        },
    ).order_by("ID")

    Utils.check_answer(df, oracledb_real_data)
    assert df.schema == oracledb_real_schema

    # check that the UDTF creation DDL includes the artifact repository
    found = any(
        (
            "CREATE" in q.sql_text.upper()
            and "FUNCTION" in q.sql_text.upper()
            and "SNOWPARK_PYTHON_TEST_REPOSITORY" in q.sql_text
        )
        for q in his.queries
    )
    assert found, "artifact_repository not found in UDTF creation DDL"
