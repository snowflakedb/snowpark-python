#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import pytest
import datetime
import re
import base64
import shutil
import subprocess
from pathlib import Path
from unittest.mock import Mock, patch
from snowflake.snowpark._internal.data_source.drivers.base_driver import BaseDriver
from snowflake.snowpark._internal.data_source.datasource_reader import DataSourceReader
from snowflake.snowpark._internal.data_source.jdbc import JDBC, _java_string_literal
from snowflake.snowpark._internal.data_source.utils import (
    DBMS_TYPE,
    STATEMENT_PARAMS_DATA_SOURCE_JDBC,
    resolve_udtf_packages,
)
from snowflake.snowpark.context import (
    _ANACONDA_SHARED_REPOSITORY,
    _PYPI_SHARED_REPOSITORY,
)
from snowflake.snowpark.exceptions import SnowparkClientException
from snowflake.snowpark.types import (
    DecimalType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampTimeZone,
    TimestampType,
)


@pytest.mark.parametrize(
    "cursor_fails,conn_fails",
    [
        (True, False),  # cursor.close() fails
        (False, True),  # connection.close() fails
        (True, True),  # both fail
    ],
)
def test_close_error_handling(cursor_fails, conn_fails):
    """Test that errors during cursor/connection close are handled gracefully."""
    # Setup mock driver
    mock_create_connection = Mock()
    driver = BaseDriver(mock_create_connection, DBMS_TYPE.UNKNOWN)

    # Setup mocks
    mock_conn = Mock()
    mock_cursor = Mock()
    mock_conn.cursor.return_value = mock_cursor
    mock_create_connection.return_value = mock_conn

    # Configure failures

    if conn_fails:
        mock_conn.close.side_effect = Exception("Connection close failed")
    if cursor_fails:
        mock_cursor.close.side_effect = Exception("Cursor close failed")

    # Mock schema inference to succeed
    expected_schema = StructType([StructField("test_col", StringType())])
    driver.infer_schema_from_description = Mock(return_value=expected_schema)

    # Test - should succeed despite close errors and log the failure
    with patch(
        "snowflake.snowpark._internal.data_source.drivers.base_driver.logger"
    ) as mock_logger:
        result = driver.infer_schema_from_description_with_error_control(
            "test_table", False, "mock_query_input_alias"
        )

        assert result == expected_schema

        # Use regex to match the log message flexibly
        mock_logger.debug.assert_called()
        args, kwargs = mock_logger.debug.call_args
        assert re.search(r"Failed to close", args[0])


@pytest.mark.parametrize(
    "cursor_fails,conn_fails",
    [
        (True, False),  # cursor.close() fails
        (False, True),  # connection.close() fails
        (True, True),  # both fail
    ],
)
def test_datasource_reader_close_error_handling(cursor_fails, conn_fails):
    """Test that DataSourceReader handles cursor/connection close errors gracefully."""
    # Setup mocks
    mock_create_connection = Mock()
    expected_schema = StructType([StructField("test_col", StringType())])

    # Mock driver, connection, and cursor
    mock_driver = Mock()
    mock_conn = Mock()
    mock_cursor = Mock()

    # Configure the mock chain
    mock_driver.prepare_connection.return_value = mock_conn
    mock_driver.create_connection.return_value = mock_conn
    mock_conn.cursor.return_value = mock_cursor
    mock_driver.get_server_cursor_if_supported.return_value = mock_cursor
    mock_cursor.fetchall.return_value = [("test_data",)]

    # Configure failures
    if cursor_fails:
        mock_cursor.close.side_effect = Exception("Cursor close failed")
    if conn_fails:
        mock_conn.close.side_effect = Exception("Connection close failed")

    # Create mock driver class that returns our mock driver
    mock_driver_class = Mock(return_value=mock_driver)

    # Create reader with the mock driver class
    reader = DataSourceReader(
        driver_class=mock_driver_class,
        create_connection=mock_create_connection,
        schema=expected_schema,
        dbms_type=DBMS_TYPE.UNKNOWN,
        fetch_size=0,  # Use 0 to trigger fetchall() path
        query_timeout=0,
        session_init_statement=None,
        fetch_merge_count=1,
    )

    # Test - should succeed despite close errors and log the failure
    with patch(
        "snowflake.snowpark._internal.data_source.datasource_reader.logger"
    ) as mock_logger:
        # Consume the generator to trigger execution of the finally block
        list(reader.read("SELECT * FROM test"))

        mock_logger.debug.assert_called()
        args, kwargs = mock_logger.debug.call_args
        assert re.search(r"Failed to close", args[0])


@pytest.mark.parametrize(
    "dbms_type,expected_fragment",
    [
        (DBMS_TYPE.ORACLE_DB, "oracledb"),
        (DBMS_TYPE.POSTGRES_DB, "psycopg2-binary"),
        (DBMS_TYPE.MYSQL_DB, "pymysql"),
        (DBMS_TYPE.SQLITE_DB, "snowflake-snowpark-python"),
    ],
)
def test_resolve_udtf_packages_pypi_supported(dbms_type, expected_fragment):
    """PyPI-supported DBMSes return a package list with the expected dependency."""
    packages = resolve_udtf_packages(dbms_type, _PYPI_SHARED_REPOSITORY)
    assert any(expected_fragment in p for p in packages), (
        f"Expected to find a package matching '{expected_fragment}' in " f"{packages}"
    )


@pytest.mark.parametrize(
    "dbms_type",
    [DBMS_TYPE.SQL_SERVER_DB, DBMS_TYPE.DATABRICKS_DB],
)
def test_resolve_udtf_packages_pypi_unsupported_raises(dbms_type):
    """SQL Server and Databricks have no PyPI-installable package set, so
    ``resolve_udtf_packages`` raises a ``SnowparkClientException`` pointing
    the user to the Anaconda artifact repository."""
    with pytest.raises(SnowparkClientException) as exc_info:
        resolve_udtf_packages(dbms_type, _PYPI_SHARED_REPOSITORY)

    message = str(exc_info.value)
    assert dbms_type.value in message


@pytest.mark.parametrize(
    "dbms_type,expected_fragment",
    [
        (DBMS_TYPE.ORACLE_DB, "oracledb"),
        # On Anaconda we ship plain ``psycopg2`` (the conda build bundles
        # libpq), in contrast to the PyPI variant which uses
        # ``psycopg2-binary``.
        (DBMS_TYPE.POSTGRES_DB, "psycopg2>="),
        (DBMS_TYPE.MYSQL_DB, "pymysql"),
        (DBMS_TYPE.SQLITE_DB, "snowflake-snowpark-python"),
        (DBMS_TYPE.SQL_SERVER_DB, "msodbcsql"),
        (DBMS_TYPE.DATABRICKS_DB, "databricks-sql-connector"),
    ],
)
def test_resolve_udtf_packages_anaconda(dbms_type, expected_fragment):
    """On the Anaconda repository every DBMS has a working package list,
    including SQL Server and Databricks."""
    packages = resolve_udtf_packages(dbms_type, _ANACONDA_SHARED_REPOSITORY)
    assert packages is not None
    assert any(expected_fragment in p for p in packages), (
        f"Expected to find a package matching '{expected_fragment}' in " f"{packages}"
    )


def _render_jdbc_ddls(**jdbc_kwargs):
    """Render the read UDTF DDL without a live session."""
    session = Mock()
    captured = []
    session.sql.side_effect = lambda sql, **kwargs: (captured.append(sql), Mock())[1]

    client = JDBC(
        session=session,
        url="jdbc:postgresql://host:5432/db",
        table_or_query="SELECT 1",
        external_access_integration="EAI",
        imports=[],
        is_query=True,
        secret="cred",
        **jdbc_kwargs,
    )
    # Pin the schema so read() does not need to call the infer-schema UDTF.
    client.__dict__["schema"] = StructType(
        [StructField("A", StringType()), StructField("B", StringType())]
    )
    # read() registers the UDTF (the DDL we want) and then builds a DataFrame
    # from the mocked session, which fails on a Mock. The DDL has already been
    # captured by that point, so the tail of read() is irrelevant here.
    with pytest.raises(TypeError):
        client.read("SNOWPARK_TEMP_TABLE_X")
    assert captured, "expected read() to register the UDTF before failing"
    return captured[0]


def test_jdbc_read_udtf_executes_query_lazily():
    """The read UDTF must not touch the database until the returned Stream is pulled.

    Snowflake's Java UDF handler timeout (``JAVA_UDF_HANDLER_TIMEOUT_SECONDS``,
    600s by default) only measures the time until ``process()`` returns. Running
    ``executeQuery`` eagerly charges the external source's whole query time
    against that budget, so a slow but healthy source query is killed at 600s.
    """
    ddl = _render_jdbc_ddls(query_timeout=240, fetch_size=100)

    # The statement work must be emitted *after* the Stream.generate call, i.e.
    # inside the lazily evaluated supplier. Match the full call sites rather than
    # bare identifiers, which also appear in the surrounding comments.
    assert ddl.index("stmt.executeQuery(query)") > ddl.index("Stream.generate")
    assert ddl.index("getConnection().createStatement()") > ddl.index("Stream.generate")
    assert ddl.index("stmt.setQueryTimeout(") > ddl.index("Stream.generate")

    # Lambda capture requires effectively-final holders.
    assert "final Statement[] stmtRef" in ddl
    assert "final ResultSet[] rsRef" in ddl

    # The parameters must still be applied, and the timeout must precede the
    # session-init statements so they inherit it.
    assert "stmt.setQueryTimeout(240);" in ddl
    assert "stmt.setFetchSize(100);" in ddl


def _render_jdbc_infer_schema_sql(table_or_query, is_query=True):
    """Return the SQL that runs the infer-schema UDTF, without a live session."""
    session = Mock()
    captured = []

    def fake_sql(sql, **kwargs):
        captured.append(sql)
        result = Mock()
        result.collect.return_value = []
        return result

    session.sql.side_effect = fake_sql
    client = JDBC(
        session=session,
        url="jdbc:postgresql://host:5432/db",
        table_or_query=table_or_query,
        external_access_integration="EAI",
        imports=[],
        is_query=is_query,
        secret="cred",
    )
    client.schema
    # captured[0] registers the UDTF, captured[1] calls it.
    infer_sql = captured[1]
    match = re.fullmatch(r"SELECT \* FROM TABLE\((\w+)\((.*)\)\)", infer_sql, re.S)
    assert match, infer_sql
    return client, match.group(2)


def _strip_infer_schema_wrapper(infer_sql):
    """Recover the user table/query from JDBC.infer_schema_sql() output."""
    match = re.fullmatch(
        r"SELECT (?:(\w+)\.)?\* FROM (?:\((.*)\n\) \1|(.*)) WHERE 1 = 0",
        infer_sql,
        re.S,
    )
    assert match, infer_sql
    return match.group(2) if match.group(2) is not None else match.group(3)


def _decode_sql_string_literal(literal):
    """Decode a single-quoted Snowflake string literal the way Snowflake does."""
    assert literal.startswith("'") and literal.endswith("'"), literal
    body, out, i = literal[1:-1], [], 0
    while i < len(body):
        ch = body[i]
        if ch == "\\":
            nxt = body[i + 1]
            out.append({"n": "\n", "t": "\t", "\\": "\\", "'": "'"}.get(nxt, nxt))
            i += 2
        elif ch == "'":
            assert body[i + 1] == "'", f"unescaped quote in {literal}"
            out.append("'")
            i += 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM T WHERE STATUS = 'P'",
        "SELECT * FROM T WHERE NAME = 'O''Brien'",
        "SELECT * FROM T WHERE PATH LIKE 'a\\b%'",
        "SELECT *\nFROM T\nWHERE STATUS = 'P'",
        "SELECT ''''",
    ],
)
def test_jdbc_infer_schema_sql_escapes_query(query):
    """SNOW-4522827: the infer-schema UDTF must receive the user query verbatim."""
    _, literal = _render_jdbc_infer_schema_sql(query)
    assert _strip_infer_schema_wrapper(_decode_sql_string_literal(literal)) == query


@pytest.mark.parametrize(
    "table_or_query,is_query",
    [("SELECT A, B FROM T", True), ("MY_SCHEMA.MY_TABLE", False)],
)
def test_jdbc_infer_schema_sql_unchanged_without_special_chars(
    table_or_query, is_query
):
    """Queries without quotes or backslashes are not double-escaped."""
    _, literal = _render_jdbc_infer_schema_sql(table_or_query, is_query)
    assert literal.startswith("'SELECT ") and literal.endswith(" WHERE 1 = 0'")
    assert "''" not in literal
    # Only the newline before the closing parenthesis of a query is escaped.
    assert literal.count("\\") == (1 if is_query else 0)
    decoded = _decode_sql_string_literal(literal)
    assert _strip_infer_schema_wrapper(decoded) == table_or_query


@pytest.mark.parametrize(
    "url, expected",
    [
        ("jdbc:postgresql://u:pw@host:5432/db", "jdbc:postgresql://host:5432/db"),
        (
            "jdbc:postgresql://host:5432/db?user=u&password=pw",
            "jdbc:postgresql://host:5432/db",
        ),
        (
            "jdbc:postgresql://host:5432/db?sslmode=require&password=pw&ssl=true",
            "jdbc:postgresql://host:5432/db?sslmode=require&ssl=true",
        ),
        (
            "jdbc:mysql://host:3306/db?PASSWORD=pw&useSSL=true",
            "jdbc:mysql://host:3306/db?useSSL=true",
        ),
        (
            "jdbc:sqlserver://host:1433;databaseName=d;user=u;password=pw;encrypt=true",
            "jdbc:sqlserver://host:1433;databaseName=d;encrypt=true",
        ),
        ("jdbc:oracle:thin:u/pw@//host:1521/svc", "jdbc:oracle:thin:@//host:1521/svc"),
        ("jdbc:oracle:thin:@//host:1521/svc", "jdbc:oracle:thin:@//host:1521/svc"),
        (
            "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(HOST=h)(PORT=1521)))",
            "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(HOST=h)(PORT=1521)))",
        ),
    ],
)
def test_jdbc_secret_detector_strips_url_credentials(url, expected):
    """SNOW-4537765: the URL is embedded in the UDTF DDL, so credentials in any
    common JDBC URL form must be removed while other parameters are kept."""
    client = JDBC(
        session=Mock(),
        url=url,
        table_or_query="SELECT 1",
        external_access_integration="EAI",
        imports=[],
        is_query=True,
        secret="cred",
    )
    assert client.url == expected


@pytest.fixture(scope="module")
def compiled_jdbc_handler(tmp_path_factory):
    """Execute the generated ingestion handler against JDBC proxies, without Snowflake."""
    if not shutil.which("javac") or not shutil.which("java"):
        pytest.skip("JDK required to execute generated JDBC handlers")
    directory = tmp_path_factory.mktemp("jdbc_read")
    with patch.object(
        JDBC,
        "generate_create_connection",
        return_value="return JdbcHandlerHarness.connect();",
    ):
        ddl = _render_jdbc_ddls()
    source = ddl.split("$$")[1]
    source = re.sub(r"import com\.snowflake\.[^;]+;", "", source)
    (directory / "DataLoader.java").write_text(source)
    harness = (
        Path(__file__).parents[1]
        / "resources/test_data_source_dir/JdbcHandlerHarness.java"
    )
    shutil.copy2(harness, directory)
    result = subprocess.run(
        ["javac", str(directory / "DataLoader.java"), str(directory / harness.name)],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    return directory


@pytest.mark.parametrize("failure", ["", "close"])
def test_jdbc_handler_exhaustion_and_close_errors(compiled_jdbc_handler, failure):
    directory = compiled_jdbc_handler
    result = subprocess.run(
        [
            "java",
            "-cp",
            str(directory),
            "JdbcHandlerHarness",
            "exhaust",
            failure,
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    "scenario", ["repeat", "partial", "end", "interleaved", "interleaved-error"]
)
def test_jdbc_handler_lifecycle(compiled_jdbc_handler, scenario):
    directory = compiled_jdbc_handler
    result = subprocess.run(
        ["java", "-cp", str(directory), "JdbcHandlerHarness", scenario],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    "failure",
    [
        "createStatement",
        "setQueryTimeout",
        "setFetchSize",
        "executeQuery",
        "next",
        "getString",
    ],
)
def test_jdbc_handler_error_cleanup(compiled_jdbc_handler, failure):
    directory = compiled_jdbc_handler
    result = subprocess.run(
        [
            "java",
            "-cp",
            str(directory),
            "JdbcHandlerHarness",
            "error",
            failure,
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_jdbc_read_casts_partition_argument_to_varchar():
    """The partition table can inherit DEFAULT_DDL_COLLATION; the collated column
    must be cast to plain VARCHAR to match the read UDTF's `query VARCHAR`."""
    session = Mock()
    captured = []
    session.sql.side_effect = lambda sql, **kwargs: (captured.append(sql), Mock())[1]
    client = JDBC(
        session=session,
        url="jdbc:postgresql://host:5432/db",
        table_or_query="SELECT 1",
        external_access_integration="EAI",
        imports=[],
        is_query=True,
        secret="cred",
    )
    client.__dict__["schema"] = StructType([StructField("A", StringType())])
    with pytest.raises(TypeError):
        client.read("SNOWPARK_TEMP_TABLE_X")
    select = next(
        sql for sql in captured if "table(" in sql.lower() and "select result" in sql
    )
    assert "(partition::VARCHAR)) AS result" in select


@pytest.mark.parametrize(
    "descriptor",
    [
        '(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=host)(PORT=1521))(SECURITY=(SSL_SERVER_CERT_DN="CN=host,OU=engineering (test),O=company")))',
        '(DESCRIPTION=(CONNECT_DATA=(SERVICE_NAME="service@host?name")))',
        pytest.param(
            '(DESCRIPTION= (ADDRESS=(HOST=host)) \t(CONNECT_DATA=(SERVICE_NAME="svc" \t))) \t',
            id="coverage-gate-descriptor-whitespace",
        ),
    ],
)
def test_jdbc_security_preserves_quoted_descriptor_leaf(descriptor):
    url = "jdbc:oracle:thin:@" + descriptor
    assert _jdbc_security_client(url).url == url


@pytest.mark.parametrize(
    "descriptor",
    [
        '(DESCRIPTION=(PASSWORD="SYNTHETIC_CREDENTIAL"))',
        '(DESCRIPTION=(CONNECT_DATA=(SERVICE_NAME="SYNTHETIC_CREDENTIAL)))',
        '(DESCRIPTION=(CONNECT_DATA=(SERVICE_NAME="svc"SYNTHETIC_CREDENTIAL)))',
        "(DESCRIPTION=(HOST=host))SYNTHETIC_CREDENTIAL",
        "(DESCRIPTION=(HOST=host)",
        pytest.param(
            r'(DESCRIPTION=(SERVICE_NAME="SYNTHETIC_CREDENTIAL\path"))',
            id="coverage-gate-quoted-backslash",
        ),
        pytest.param(
            "(DESCRIPTION=(HOST=SYNTHETIC_CREDENTIAL",
            id="coverage-gate-unclosed-leaf",
        ),
        pytest.param(
            "(DESCRIPTION=(HOST=host@SYNTHETIC_CREDENTIAL))",
            id="coverage-gate-ambiguous-unquoted-leaf",
        ),
        pytest.param(
            "(DESCRIPTION=(HOST=host)SYNTHETIC_CREDENTIAL)",
            id="coverage-gate-junk-between-nodes",
        ),
    ],
)
def test_jdbc_security_rejects_ambiguous_descriptor(descriptor):
    session = Mock()
    with pytest.raises(ValueError) as error:
        _jdbc_security_client("jdbc:oracle:thin:@" + descriptor, session=session)
    assert str(error.value) == (
        "Unsupported or malformed JDBC URL; use a supported connection URL "
        "and the secret for credentials"
    )
    assert "SYNTHETIC_CREDENTIAL" not in str(error.value)
    assert error.value.__cause__ is None
    assert error.value.__context__ is None
    session.sql.assert_not_called()


def _jdbc_security_client(url="jdbc:postgresql://host/db", **kwargs):
    return JDBC(
        session=kwargs.pop("session", Mock()),
        url=url,
        table_or_query="SELECT 1",
        external_access_integration="EAI",
        imports=[],
        is_query=True,
        secret="DB.SCHEMA.CREDENTIAL",
        **kwargs,
    )


@pytest.mark.parametrize(
    "url,expected",
    [
        (
            "jdbc:postgresql://host/db?password=LEFT;RIGHT&sslmode=require",
            "jdbc:postgresql://host/db?sslmode=require",
        ),
        (
            "jdbc:mysql://host/db?password=LEFT;RIGHT&useSSL=true",
            "jdbc:mysql://host/db?useSSL=true",
        ),
        (
            "jdbc:mysql://host/db?%75ser=LEFT&%70assword=RIGHT&useSSL=true",
            "jdbc:mysql://host/db?useSSL=true",
        ),
        (
            "jdbc:sqlserver://host; password = {LEFT}};RIGHT&TAIL};encrypt=true",
            "jdbc:sqlserver://host;encrypt=true",
        ),
        (
            "jdbc:sqlserver://host;password=LEFT&RIGHT;encrypt=true",
            "jdbc:sqlserver://host;encrypt=true",
        ),
        (
            "jdbc:sqlserver://host;password=LEFT;password=RIGHT;encrypt=true",
            "jdbc:sqlserver://host;encrypt=true",
        ),
        (
            "jdbc:oracle:thin:u/LEFT@host:1521:SID?password=RIGHT&connectTimeout=10",
            "jdbc:oracle:thin:@host:1521:SID?connectTimeout=10",
        ),
        pytest.param(
            "jdbc:postgresql://host/db?&password=LEFT&&sslmode=require&",
            "jdbc:postgresql://host/db?sslmode=require",
            id="coverage-gate-empty-query-options",
        ),
        pytest.param(
            "jdbc:sqlserver://host;;password={LEFT}};RIGHT} \t;;applicationName={safe;value} \t;encrypt=true;",
            "jdbc:sqlserver://host;applicationName={safe;value} \t;encrypt=true",
            id="coverage-gate-empty-properties-and-braced-whitespace",
        ),
        pytest.param(
            "jdbc:oracle:thin:u/LEFT@(DESCRIPTION=(ADDRESS=(HOST=host))(CONNECT_DATA=(SERVICE_NAME=svc)))",
            "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(HOST=host))(CONNECT_DATA=(SERVICE_NAME=svc)))",
            id="coverage-gate-credentials-before-descriptor",
        ),
    ],
)
def test_jdbc_security_complete_credentials(url, expected):
    client = _jdbc_security_client(url)
    assert client.url == expected
    client.secret_detector()
    assert client.url == expected


_JDBC_CREDENTIAL_ALIASES = [
    "user",
    "username",
    "password",
    "pwd",
    "token",
    "accesskey",
    "secret",
    "apikey",
    "sslpassword",
    "password1",
    "password2",
    "password3",
    "certKeyStorePass",
    "clientCertificateKeyStorePassword",
    "trustCertificateKeyStorePassword",
    "accessToken",
    "trustStorePassword",
    "keyStoreSecret",
    "clientKeyPassword",
    "keyVaultProviderClientKey",
    "AADSecurePrincipalSecret",
    "oracle.jdbc.password",
    "oracle.jdbc.user",
    "oracle.jdbc.accessToken",
    "newPassword",
    "oracle.jdbc.newPassword",
    "clientSecret",
    "oracle.jdbc.clientSecret",
    "clientCertificatePassword",
    "oracle.jdbc.clientCertificatePassword",
    "oracle.net.wallet_password",
    "websocketPassword",
    "oracle.net.websocketPassword",
    "javax.net.ssl.keyStorePassword",
    "javax.net.ssl.trustStorePassword",
    "oracle.net.ldap.ssl.keyStorePassword",
    "oracle.net.ldap.ssl.trustStorePassword",
    "oracle.net.ldap.ssl.walletPassword",
    "oracle.net.ldap.security.credentials",
    "oracle.jdbc.ons.walletpassword",
]


@pytest.mark.parametrize(
    "key",
    [
        "%70assword",
        "%75ser",
        " password ",
        "%20password%20",
        "+password+",
        "\tPaSsWoRd\t",
    ],
)
@pytest.mark.parametrize(
    "base,separator",
    [
        ("jdbc:postgresql://host/db", "?"),
        ("jdbc:mysql://host/db", "?"),
        ("jdbc:sqlserver://host", ";"),
        ("jdbc:oracle:thin:@//host/svc", "?"),
    ],
)
def test_jdbc_security_encoded_and_whitespace_url_names(key, base, separator):
    assert (
        _jdbc_security_client(base + separator + key + "=SYNTHETIC_CREDENTIAL").url
        == base
    )


@pytest.mark.parametrize("key", _JDBC_CREDENTIAL_ALIASES)
@pytest.mark.parametrize(
    "spelling",
    [
        str,
        str.upper,
        lambda key: " \t" + key + " \t",
        lambda key: "%" + format(ord(key[0]), "02x") + key[1:],
    ],
)
def test_jdbc_security_alias_properties(key, spelling):
    properties = {
        spelling(key): "SYNTHETIC_CREDENTIAL",
        "applicationName": "password-manager",
        "connectTimeout": 10,
    }
    original = properties.copy()
    client = _jdbc_security_client(properties=properties)
    assert properties == original
    assert client.properties == {
        "applicationName": "password-manager",
        "connectTimeout": 10,
    }
    assert "SYNTHETIC_CREDENTIAL" not in client.generate_create_connection()


@pytest.mark.parametrize("key", _JDBC_CREDENTIAL_ALIASES)
@pytest.mark.parametrize(
    "base,separator",
    [
        ("jdbc:postgresql://host/db", "?"),
        ("jdbc:mysql://host/db", "?"),
        ("jdbc:sqlserver://host", ";"),
        ("jdbc:oracle:thin:@//host/svc", "?"),
    ],
)
def test_jdbc_security_alias_urls(key, base, separator):
    assert (
        _jdbc_security_client(base + separator + key + "=SYNTHETIC_CREDENTIAL").url
        == base
    )


@pytest.mark.parametrize(
    "url",
    [
        "jdbc:unknown://host/db?credential=SYNTHETIC_CREDENTIAL",
        "jdbc:mysql://host/db?password=SYNTHETIC_CREDENTIAL%ZZ",
        "jdbc:postgresql://host/db?password=SYNTHETIC_CREDENTIAL%",
        "jdbc:mysql://host/db?%2570assword=SYNTHETIC_CREDENTIAL",
        "jdbc:mysql://host/db?password:SYNTHETIC_CREDENTIAL",
        "jdbc:postgresql://host/db;password=SYNTHETIC_CREDENTIAL",
        "jdbc:sqlserver://host;password={SYNTHETIC_CREDENTIAL",
        "jdbc:sqlserver://host;password={LEFT}SYNTHETIC_CREDENTIAL",
        "jdbc:sqlserver://host;password=LEFT;SYNTHETIC_CREDENTIAL",
        'jdbc:oracle:thin:@//host/svc?password="SYNTHETIC_CREDENTIAL',
        "jdbc:oracle:thin:u/LEFT@SYNTHETIC_CREDENTIAL@//host/svc",
        "jdbc:oracle:thin:@(DESCRIPTION=(PASSWORD=SYNTHETIC_CREDENTIAL))",
        None,
        123,
        b"jdbc:mysql://host/db?password=SYNTHETIC_CREDENTIAL",
    ],
)
def test_jdbc_security_rejects_before_sql(url):
    session = Mock()
    with pytest.raises(ValueError) as error:
        _jdbc_security_client(url, session=session).schema
    assert "SYNTHETIC_CREDENTIAL" not in str(error.value)
    assert error.value.__cause__ is None
    assert error.value.__context__ is None
    session.sql.assert_not_called()


@pytest.mark.parametrize(
    "url",
    [
        pytest.param(
            "jdbc:postgresql://@host/db?password=SYNTHETIC_CREDENTIAL",
            id="coverage-gate-empty-userinfo",
        ),
        pytest.param(
            "jdbc:mysql://[SYNTHETIC_CREDENTIAL]@host/db",
            id="coverage-gate-bracketed-userinfo",
        ),
        pytest.param(
            "jdbc:postgresql://host:invalid/db?password=SYNTHETIC_CREDENTIAL",
            id="coverage-gate-invalid-network-authority",
        ),
        pytest.param(
            "jdbc:sqlserver://host/SYNTHETIC_CREDENTIAL;encrypt=true",
            id="coverage-gate-invalid-sqlserver-authority",
        ),
        pytest.param(
            "jdbc:sqlserver://host;password=SYNTHETIC_CREDENTIAL{tail}",
            id="coverage-gate-unquoted-opening-brace",
        ),
        pytest.param(
            "jdbc:sqlserver://host;password=SYNTHETIC_CREDENTIAL}",
            id="coverage-gate-unquoted-closing-brace",
        ),
        pytest.param(
            "jdbc:oracle:thin:SYNTHETIC_CREDENTIAL@//host/svc",
            id="coverage-gate-oracle-missing-password-separator",
        ),
        pytest.param(
            "jdbc:oracle:thin:u/SYNTHETIC_CREDENTIAL@//host/svc/extra",
            id="coverage-gate-invalid-oracle-target",
        ),
        pytest.param(
            "jdbc:oracle:thin:u/SYNTHETIC_CREDENTIAL@(DESCRIPTION=(HOST=host))trailing",
            id="coverage-gate-authenticated-descriptor-trailing-junk",
        ),
    ],
)
def test_jdbc_security_rejects_malformed_url_with_static_error(url):
    session = Mock()
    with pytest.raises(ValueError) as error:
        _jdbc_security_client(url, session=session).schema
    assert str(error.value) == (
        "Unsupported or malformed JDBC URL; use a supported connection URL "
        "and the secret for credentials"
    )
    assert "SYNTHETIC_CREDENTIAL" not in str(error.value)
    assert error.value.__cause__ is None
    assert error.value.__context__ is None
    session.sql.assert_not_called()


@pytest.mark.parametrize(
    "properties",
    [
        [],
        "SYNTHETIC_CREDENTIAL",
        {1: "SYNTHETIC_CREDENTIAL"},
        {None: "SYNTHETIC_CREDENTIAL"},
        {b"password": "SYNTHETIC_CREDENTIAL"},
        {"%ZZ": "SYNTHETIC_CREDENTIAL"},
    ],
)
def test_jdbc_security_invalid_properties(properties):
    session = Mock()
    with pytest.raises(ValueError) as error:
        _jdbc_security_client(properties=properties, session=session)
    assert "SYNTHETIC_CREDENTIAL" not in str(error.value)
    session.sql.assert_not_called()


@pytest.mark.parametrize(
    "url",
    [
        "jdbc:mysql://(host=h,user=LEFT,password=RIGHT)/db",
        "jdbc:mysql://address=(host=h)(user=LEFT)(password=RIGHT)/db",
        "jdbc:mysql://(host=h,%75ser=LEFT,%70assword=RIGHT)/db",
        "jdbc:mysql://h1,LEFT:RIGHT@h2/db",
        "jdbc:mysql://LEFT:RIGHT@[h1,h2]/db",
        'jdbc:oracle:thin:u/"LEFT@RIGHT"@//host/svc',
        'jdbc:oracle:thin:@//host/svc?password="LEFT&RIGHT"',
    ],
)
def test_jdbc_security_complex_strip_or_reject(url):
    session = Mock()
    try:
        client = _jdbc_security_client(url, session=session)
    except ValueError as error:
        assert "LEFT" not in str(error) and "RIGHT" not in str(error)
        session.sql.assert_not_called()
    else:
        assert "LEFT" not in client.url and "RIGHT" not in client.url
        client.secret_detector()
        assert "LEFT" not in client.url and "RIGHT" not in client.url


@pytest.mark.parametrize(
    "url",
    [
        "jdbc:mysql://h1:3306,h2:3306/db?useSSL=true",
        "jdbc:postgresql://[2001:db8::1]:5432/db?ApplicationName=password-manager",
        "jdbc:mysql://host/db?applicationName=a%26b%3Bc&useSSL=true",
        "jdbc:sqlserver://host\\INSTANCE;applicationName={password-manager;safe}}value};encrypt=true",
        "jdbc:sqlserver://host;applicationName=foo&password=benign;encrypt=true",
        "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=host)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=svc)))",
    ],
)
def test_jdbc_security_preserves_nonsecret_url(url):
    assert _jdbc_security_client(url).url == url


@pytest.mark.parametrize(
    "value",
    [
        'quote"',
        r"path\q\t\u0022",
        "line\nnext\r\t",
        "dollar$$",
        "unicode_é",
        "control\x00\x1f",
    ],
)
def test_jdbc_security_java_literals(value):
    client = _jdbc_security_client(
        "jdbc:postgresql://host/db?ApplicationName=" + value,
        properties={"applicationName": value},
        session_init_statement=[value],
    )
    source = (
        client.generate_create_connection() + client.generate_session_init_statement()
    )
    # The same escaped literal must be used for properties and arbitrary init SQL.
    literal = source.split('properties.put("applicationName", ', 1)[1].split(");", 1)[0]
    assert "stmt.execute(" + literal + ");" in source
    assert "$$" not in source
    assert "\n" not in literal and "\r" not in literal
    # Octal escapes are valid Java and avoid the SQL dollar delimiter.
    import json

    decoded = json.loads(
        re.sub(
            r"\\([0-3][0-7]{2})",
            lambda match: json.dumps(chr(int(match[1], 8)))[1:-1],
            literal,
        )
    )
    assert decoded == value


def test_jdbc_security_generated_error_boundaries():
    client, _ = _render_jdbc_infer_schema_sql("SELECT 1")
    inference = client.session.sql.call_args_list[0].args[0]
    ingestion = _render_jdbc_ddls()
    for ddl in (inference, ingestion):
        assert "e.getMessage()" not in ddl
        assert not re.search(r"new RuntimeException\([^;]*, e\)", ddl)
        assert "Failed to create JDBC connection" in ddl
        assert "Ingestion error:" in ddl
    lazy_inference = inference.split("Stream.generate", 1)[1]
    assert "catch (Exception e)" in lazy_inference


def test_jdbc_security_provider_and_sql_boundary():
    client = _jdbc_security_client(
        properties={
            "user": "INPUT_USER",
            "password": "INPUT_PASSWORD",
            "sslpassword": "INPUT_TLS",
            "authentication": "SqlPassword",
        },
        session_init_statement=["SET password = 'EXPLICIT_SQL_LITERAL'"],
    )
    assert client.secret_sql == "SECRETS = ('cred' = DB.SCHEMA.CREDENTIAL)"
    source = client.generate_create_connection()
    assert 'properties.put("user", up.getUsername())' in source
    assert 'properties.put("password", up.getPassword())' in source
    assert 'properties.put("authentication", "SqlPassword")' in source
    assert "INPUT_" not in source
    assert "EXPLICIT_SQL_LITERAL" in client.generate_session_init_statement()


@pytest.mark.parametrize(
    "url",
    [
        "jdbc:postgresql://host/db?password=INPUT_LEFT;INPUT_RIGHT&sslmode=require",
        "jdbc:mysql://host/db?%70assword=INPUT_PASSWORD&useSSL=true",
        "jdbc:sqlserver://host;password={INPUT_LEFT}};INPUT_RIGHT};encrypt=true",
        "jdbc:oracle:thin:INPUT_USER/INPUT_PASSWORD@//host/svc",
    ],
)
def test_jdbc_security_both_registration_sinks(url):
    session = Mock()
    session.sql.return_value.collect.return_value = [
        ("A", "VARCHAR", "java.lang.String", 0, 0, True)
    ]
    client = _jdbc_security_client(
        url,
        session=session,
        properties={"sslpassword": "INPUT_TLS", "applicationName": 'benign"\\q\n$$'},
    )
    client.schema
    # read() ends by projecting the UDTF result; only the registered DDL matters.
    session.sql.return_value.__getitem__ = Mock()
    client.read("PARTITIONS")
    calls = session.sql.call_args_list
    # Inference register/select/drop, then read register/select.
    assert len(calls) == 5
    for index in (0, 3):
        ddl = calls[index].args[0]
        assert "INPUT_" not in ddl
        assert ddl.count("$$") == 2
        assert "SECRETS = ('cred' = DB.SCHEMA.CREDENTIAL)" in ddl
        assert 'properties.put("user", up.getUsername())' in ddl
        assert 'properties.put("password", up.getPassword())' in ddl
        assert r"benign\"\\q\n\044\044" in ddl


def _assert_jdbc_correction_registration(
    url, properties, expected_url, expected_properties
):
    session = Mock()
    session.sql.return_value.collect.return_value = [
        ("A", "VARCHAR", "java.lang.String", 0, 0, True)
    ]
    original = properties.copy()
    client = _jdbc_security_client(url, session=session, properties=properties)
    assert properties == original
    assert (client.url, client.properties) == (expected_url, expected_properties)
    client.secret_detector()
    assert (client.url, client.properties) == (expected_url, expected_properties)
    client.schema
    # read() ends by projecting the UDTF result; only the registered DDL matters.
    session.sql.return_value.__getitem__ = Mock()
    client.read("PARTITIONS")
    # Inference register/select/drop, then read register/select.
    assert session.sql.call_count == 5
    for index in (0, 3):
        ddl = session.sql.call_args_list[index].args[0]
        assert "CORRECTION_SECRET" not in ddl
        assert ddl.count("$$") == 2
        assert 'String url = "' + expected_url.replace("$", r"\044") + '";' in ddl
        for key, value in expected_properties.items():
            assert (
                'properties.put("' + key.replace("$", r"\044") + '", "' + value + '");'
            ) in ddl
        assert 'properties.put("user", up.getUsername())' in ddl
        assert 'properties.put("password", up.getPassword())' in ddl


@pytest.mark.parametrize(
    "key",
    [
        "oracle.jdbc.clientSecret",
        "oracle.jdbc.clientCertificatePassword",
        "oracle.jdbc.accesstoken",
        "oracle.jdbc.newPassword",
    ],
)
@pytest.mark.parametrize(
    "spelling",
    [str, str.upper, lambda key: " " + key + " ", lambda key: "%6f" + key[1:]],
)
@pytest.mark.parametrize("channel", ["url", "properties"])
def test_jdbc_correction_oracle_prefixed_aliases(key, spelling, channel):
    base = "jdbc:oracle:thin:@//host/svc"
    key = spelling(key)
    url = base + ("?" + key + "=CORRECTION_SECRET" if channel == "url" else "")
    properties = {key: "CORRECTION_SECRET"} if channel == "properties" else {}
    _assert_jdbc_correction_registration(url, properties, base, {})


@pytest.mark.parametrize("channel", ["url", "properties"])
def test_jdbc_correction_sqlserver_optional_authority(channel):
    base = "jdbc:sqlserver://"
    properties = {"password": "CORRECTION_SECRET"}
    if channel == "url":
        expected = base + ";serverName=host;databaseName=db"
        url = expected + ";password=CORRECTION_SECRET"
        retained = {}
    else:
        url = expected = base
        retained = {"serverName": "host", "databaseName": "db"}
        properties.update(retained)
    _assert_jdbc_correction_registration(url, properties, expected, retained)


@pytest.mark.parametrize(
    "base,separator,key",
    [
        ("jdbc:sqlserver://host", ";", "applicationName"),
        ("jdbc:oracle:thin:@//host/svc", "?", "v$session.program"),
    ],
)
@pytest.mark.parametrize("value", ["100%complete", "%", "%ZZ", "%26%3B%24"])
@pytest.mark.parametrize("channel", ["url", "properties"])
def test_jdbc_correction_literal_percent_values(base, separator, key, value, channel):
    # SQL Server and Oracle values are literal, not URL-percent-decoded. This
    # deliberately replaces blanket malformed-percent rejection for these drivers.
    properties = {"password": "CORRECTION_SECRET" + value}
    retained = {}
    if channel == "url":
        expected = base + separator + key + "=" + value
        delimiter = ";" if separator == ";" else "&"
        url = expected + delimiter + "password=CORRECTION_SECRET" + value
    else:
        url = expected = base
        retained = {key: value}
        properties.update(retained)
    _assert_jdbc_correction_registration(url, properties, expected, retained)


@pytest.mark.parametrize("key", ["v$session.program", "oracle.jdbc.v$session.program"])
@pytest.mark.parametrize("channel", ["url", "properties"])
def test_jdbc_correction_oracle_dollar_names(key, channel):
    base = "jdbc:oracle:thin:@//host/svc"
    retained = {key: "review"} if channel == "properties" else {}
    url = base + ("?" + key + "=review" if channel == "url" else "")
    _assert_jdbc_correction_registration(
        url, {**retained, "password": "CORRECTION_SECRET"}, url, retained
    )


@pytest.mark.parametrize(
    "query", ["ssl", "ssl&password=CORRECTION_SECRET", "password=CORRECTION_SECRET&ssl"]
)
def test_jdbc_correction_postgres_ssl_flag(query):
    base = "jdbc:postgresql://host/db"
    _assert_jdbc_correction_registration(base + "?" + query, {}, base + "?ssl", {})


@pytest.mark.parametrize(
    "base",
    [
        "jdbc:postgresql://host/db",
        "jdbc:mysql://host/db",
        "jdbc:oracle:thin:@//host/svc",
    ],
)
@pytest.mark.parametrize(
    "query",
    [
        "CORRECTION_SECRET",
        "password",
        "ssl&CORRECTION_SECRET",
        "password=LEFT&CORRECTION_SECRET",
        "ssl;CORRECTION_SECRET",
        "%73sl",
    ],
)
def test_jdbc_correction_rejects_bare_tails(base, query):
    session = Mock()
    with pytest.raises(ValueError) as error:
        _jdbc_security_client(base + "?" + query, session=session)
    assert "CORRECTION_SECRET" not in str(error.value)
    session.sql.assert_not_called()


@pytest.mark.parametrize("base", ["jdbc:mysql://host/db", "jdbc:postgresql://host/db"])
@pytest.mark.parametrize(
    "query",
    ["password=CORRECTION_SECRET%ZZ", "applicationName=%", "%ZZ=CORRECTION_SECRET"],
)
def test_jdbc_correction_preserves_percent_rejection(base, query):
    session = Mock()
    with pytest.raises(ValueError):
        _jdbc_security_client(base + "?" + query, session=session)
    session.sql.assert_not_called()


@pytest.mark.parametrize("key", _JDBC_CREDENTIAL_ALIASES)
def test_jdbc_correction_postgres_bare_secret_names_reject(key):
    session = Mock()
    with pytest.raises(ValueError):
        _jdbc_security_client("jdbc:postgresql://host/db?ssl&" + key, session=session)
    session.sql.assert_not_called()


@pytest.mark.parametrize(
    "key",
    ["oracle.jdbc.clientSecretLabel", "oracle.jdbc.clientCertificatePasswordHint"],
)
@pytest.mark.parametrize("channel", ["url", "properties"])
def test_jdbc_correction_alias_matching_is_exact(key, channel):
    base = "jdbc:oracle:thin:@//host/svc"
    retained = {key: "password-manager"} if channel == "properties" else {}
    url = base + ("?" + key + "=password-manager" if channel == "url" else "")
    _assert_jdbc_correction_registration(
        url, {**retained, "password": "CORRECTION_SECRET"}, url, retained
    )


@pytest.mark.parametrize(
    "base", ["jdbc:mysql://host/db", "jdbc:oracle:thin:@//host/svc"]
)
def test_jdbc_correction_ssl_flag_is_postgres_only(base):
    session = Mock()
    with pytest.raises(ValueError):
        _jdbc_security_client(base + "?ssl", session=session)
    session.sql.assert_not_called()


def test_local_ingestion_raises_when_upload_fails_while_fetch_threads_wait():
    import io
    import queue
    import threading
    import time
    import types

    pd = pytest.importorskip("pandas")

    from snowflake.snowpark._internal.data_source import utils
    from snowflake.snowpark.exceptions import SnowparkDataframeReaderException

    read_calls = []

    class Reader:
        def read(self, partition):
            read_calls.append(partition)
            # More chunks than the parquet queue holds, so the fetch threads block on it.
            for _ in range(50):
                yield [(1,)]

        def data_to_parquet_bytesio(self, data):
            return io.BytesIO(pd.DataFrame(data, columns=["A"]).to_parquet())

    def failing_upload(**kwargs):
        time.sleep(1)
        raise RuntimeError("upload failed")

    created_queues = []
    full_events = []

    class RecordingQueue(queue.Queue):
        def __init__(self, *args, **kwargs) -> None:
            super().__init__(*args, **kwargs)
            created_queues.append(self)

        def put(self, item, block=True, timeout=None):
            try:
                super().put(item, block, timeout)
            except queue.Full:
                full_events.append(item)
                raise

    recording_queue_module = types.SimpleNamespace(
        Queue=RecordingQueue, Empty=queue.Empty, Full=queue.Full
    )

    partitioner = Mock()
    partitioner.reader.side_effect = Reader
    errors = []

    def ingest():
        try:
            utils.local_ingestion(
                Mock(), partitioner.reader, ["q0", "q1"], 2, "stage", "table", {}, {}
            )
        except SnowparkDataframeReaderException as e:
            errors.append(e)

    with patch.object(
        utils, "process_parquet_queue_with_threads", failing_upload
    ), patch.object(utils, "queue", recording_queue_module):
        thread = threading.Thread(target=ingest, daemon=True)
        thread.start()
        thread.join(timeout=30)
        hung = thread.is_alive()
        # If the hang regresses, drain the queues so the blocked fetch threads finish; interpreter shutdown
        # would otherwise wait on them forever.
        deadline = time.monotonic() + 30
        while thread.is_alive() and time.monotonic() < deadline:
            for q in created_queues:
                while not q.empty():
                    q.get_nowait()
            thread.join(timeout=0.1)

    assert not hung, "local_ingestion did not return after the upload failed"
    assert len(errors) == 1 and "upload failed" in str(errors[0])
    # the fetch threads really ran and blocked on the full queue until the upload failure stopped them
    assert len(read_calls) == 2
    assert full_events


@pytest.mark.parametrize(
    "java_type, precision, scale, expected",
    [
        ("java.math.BigDecimal", 0, -127, DecimalType(38, 18)),  # Oracle NUMBER
        ("java.math.BigDecimal", 126, -127, DoubleType()),  # Oracle FLOAT
        ("java.math.BigDecimal", 0, 0, DecimalType(38, 18)),  # Postgres numeric
        ("java.math.BigDecimal", 10, 2, DecimalType(10, 2)),
        ("java.math.BigDecimal", 50, 10, DecimalType(38, 10)),  # keeps the scale
        ("java.math.BigDecimal", 5, -2, DecimalType(38, 0)),  # NUMBER(5, -2)
        ("java.math.BigDecimal", 2, 5, DecimalType(38, 5)),  # NUMBER(2, 5)
        ("java.math.BigDecimal", None, None, DecimalType(38, 0)),
        ("java.math.BigDecimal", None, 4, DecimalType(38, 4)),
        ("java.math.BigDecimal", 50, 40, DecimalType(38, 0)),  # scale above 38
        # integer types never gain a fraction, even without a reported precision
        ("java.lang.Long", 0, 0, DecimalType(38, 0)),
        ("java.math.BigInteger", 0, -127, DecimalType(38, 0)),
        ("java.lang.Integer", 10, 0, DecimalType(10, 0)),
    ],
)
def test_jdbc_numeric_type_mapping(java_type, precision, scale, expected):
    """SNOW-4537763: unconstrained numerics used to be truncated to DECIMAL(38, 0)."""
    client = JDBC(
        session=Mock(),
        url="jdbc:oracle:thin:@host:1521/db",
        table_or_query="T",
        external_access_integration="EAI",
        imports=[],
        is_query=False,
        secret="cred",
    )
    client.raw_schema = [("N", "NUMERIC", java_type, precision, scale, True)]
    assert client.to_snow_type().fields[0].datatype == expected


@pytest.mark.parametrize(
    "value, literal",
    [
        ("plain", '"plain"'),
        ('a"b', '"a\\"b"'),
        ("a\\b", '"a\\\\b"'),
        ("l1\nl2\r\tx", '"l1\\nl2\\r\\tx"'),
        ("a$$b", '"a\\044\\044b"'),
        ("a\x7fb", '"a\x7fb"'),
        ("\\u0022", '"\\\\u0022"'),
        ("日本", '"日本"'),
    ],
)
def test_java_string_literal(value, literal):
    assert _java_string_literal(value) == literal


def test_jdbc_session_init_strings_are_java_escaped():
    """Session-init SQL must stay inside the generated Java UDTF body."""
    ddl = _render_jdbc_ddls(
        session_init_statement=['SET search_path TO "public"; -- $$\n'],
    )
    assert 'stmt.execute("SET search_path TO \\"public\\"; -- \\044\\044\\n");' in ddl
    # Only the two DDL delimiters remain.
    assert ddl.count("$$") == 2


def test_java_literals_roundtrip(tmp_path):
    if not shutil.which("javac") or not shutil.which("java"):
        pytest.skip("JDK required for Java literal roundtrip")
    values = [
        'quotes" and slash\\',
        "\n\r\t\b\f\x00",
        "a\x7fb",
        "$$",
        r"\u0022",
        r"\\u000a",
        "\u65e5\u672c",
        "\U0001f600",
        "\\$$\\\n",
    ]
    literals = ",".join(_java_string_literal(value) for value in values)
    assert "$$" not in literals
    source = (
        "import java.nio.charset.StandardCharsets; import java.util.Base64; "
        "class LiteralRoundtrip { public static void main(String[] args) { "
        f"for (String value : new String[] {{{literals}}}) "
        "System.out.println(Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8))); }}"
    )
    java_file = tmp_path / "LiteralRoundtrip.java"
    java_file.write_text(source, encoding="utf-8")
    compiled = subprocess.run(
        ["javac", "--release", "11", "-encoding", "UTF-8", str(java_file)],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert compiled.returncode == 0, compiled.stderr
    result = subprocess.run(
        ["java", "-cp", str(tmp_path), "LiteralRoundtrip"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert [
        base64.b64decode(line).decode("utf-8") for line in result.stdout.splitlines()
    ] == values


def test_jdbc_inference_initialization_order():
    session = Mock()
    session.sql.return_value.collect.return_value = []
    client = JDBC(
        session,
        "jdbc:postgresql://host/db",
        "SELECT 1",
        "EAI",
        [],
        True,
        "cred",
        query_timeout=7,
        session_init_statement=["SET search_path TO public", "SELECT 1"],
    )
    client.schema
    ddl = session.sql.call_args_list[0].args[0]
    assert ddl.index("stmt.setQueryTimeout(7)") < ddl.index(
        'stmt.execute("SET search_path TO public")'
    )
    assert ddl.index('stmt.execute("SET search_path TO public")') < ddl.index(
        'stmt.execute("SELECT 1")'
    )
    assert ddl.index('stmt.execute("SELECT 1")') < ddl.index("stmt.executeQuery(query)")


@pytest.mark.parametrize("source_name", ['"quoted"', '"a"b"', 'a"b', "my col"])
def test_jdbc_literal_quotes_in_column_names(source_name):
    client = JDBC(
        session=Mock(),
        url="jdbc:postgresql://host/db",
        table_or_query="T",
        external_access_integration="EAI",
        imports=[],
        is_query=False,
        secret="cred",
    )
    client.raw_schema = [(source_name, "INTEGER", "java.lang.Integer", 10, 0, True)]
    assert client.to_snow_type().names == ['"' + source_name.replace('"', '""') + '"']


def test_jdbc_udtf_uses_positional_column_names():
    """SNOW-4537772: source names never appear as Java identifiers or UDTF columns."""
    session = Mock()
    captured = []
    session.sql.side_effect = lambda sql, **kwargs: (captured.append(sql), Mock())[1]
    client = JDBC(
        session=session,
        url="jdbc:postgresql://host:5432/db",
        table_or_query="T",
        external_access_integration="EAI",
        imports=[],
        is_query=False,
        secret="cred",
    )
    client.raw_schema = [
        ("my col", "INTEGER", "java.lang.Integer", 10, 0, True),
        ("class", "VARCHAR", "java.lang.String", 10, 0, True),
    ]
    client.__dict__["schema"] = client.to_snow_type()
    assert client.generate_select_sql() == "SELECT * FROM T"
    assert client.create_output_row_class() == "public String C0;\npublic String C1;\n"
    assert "row.C1 = rs.getString(2);" in client.create_output_row_java_code()


def _jdbc_reader():
    from snowflake.snowpark.dataframe_reader import DataFrameReader

    reader = DataFrameReader.__new__(DataFrameReader)
    reader._session = Mock()
    return reader


@pytest.mark.parametrize(
    "missing", ["external_access_integration", "secret", "imports"]
)
def test_jdbc_missing_udtf_config_raises_value_error(missing):
    """SNOW-4537774: a missing key used to raise a bare KeyError for imports."""
    configs = {"external_access_integration": "E", "secret": "S", "imports": ["@s/j"]}
    del configs[missing]
    with pytest.raises(ValueError, match="must be specified in udtf configs"):
        _jdbc_reader().jdbc(url="jdbc:x://h/d", udtf_configs=configs, query="q")


def test_jdbc_requires_num_partitions_with_column():
    configs = {"external_access_integration": "E", "secret": "S", "imports": ["@s/j"]}
    with pytest.raises(ValueError, match="must be specified together"):
        _jdbc_reader().jdbc(
            url="jdbc:x://h/d",
            udtf_configs=configs,
            query="q",
            column="ID",
            lower_bound=0,
            upper_bound=10,
        )


@pytest.mark.parametrize("predicates", [None, ["ID < 5"]])
@pytest.mark.parametrize("provided", range(1, 15))
def test_jdbc_incomplete_partition_options_fail_before_registration(
    provided, predicates
):
    names = ("column", "lower_bound", "upper_bound", "num_partitions")
    values = ("ID", 0, 10, 2)
    options = {
        name: value
        for index, (name, value) in enumerate(zip(names, values))
        if provided & (1 << index)
    }
    reader = _jdbc_reader()
    configs = {"external_access_integration": "E", "secret": "S", "imports": []}
    with patch("snowflake.snowpark.dataframe_reader.JDBC") as client:
        with pytest.raises(ValueError, match="must be specified together"):
            reader.jdbc(
                url="jdbc:postgresql://host/db",
                udtf_configs=configs,
                table="T",
                predicates=predicates,
                **options,
            )
    client.assert_not_called()
    reader._session.sql.assert_not_called()
    reader._session.create_dataframe.assert_not_called()


@pytest.mark.parametrize("num_partitions", [-10, -1, 0, 1, False, True, 2])
def test_jdbc_partition_counts_match_dbapi(num_partitions):
    from snowflake.snowpark._internal.data_source.datasource_partitioner import (
        DataSourcePartitioner,
    )

    reader = _jdbc_reader()
    configs = {"external_access_integration": "E", "secret": "S", "imports": []}
    schema = StructType([StructField("ID", IntegerType())])
    partitions = []

    class StopAfterPartitions(Exception):
        pass

    def check_partitions(**kwargs):
        client = JDBC(**kwargs)
        client.schema = schema
        client.raw_schema = [("ID", "INTEGER", "java.lang.Integer", 10, 0, True)]
        partitions.extend(client.partitions)
        raise StopAfterPartitions

    with patch(
        "snowflake.snowpark.dataframe_reader.JDBC", side_effect=check_partitions
    ):
        with pytest.raises(StopAfterPartitions):
            reader.jdbc(
                url="jdbc:postgresql://host/db",
                udtf_configs=configs,
                table="T",
                column="ID",
                lower_bound=0,
                upper_bound=10,
                num_partitions=num_partitions,
                predicates=["ID < 5"],
            )
    expected = DataSourcePartitioner.generate_partitions(
        "SELECT * FROM T", schema, ["ID < 5"], "ID", 0, 10, num_partitions
    )
    # JDBC quotes the partition column with the source database's syntax.
    assert [p.replace('"ID"', "ID") for p in partitions] == expected
    if num_partitions <= 1:
        assert partitions == ["SELECT * FROM T"]


@pytest.mark.parametrize("query_timeout", [True, False, -1, 2**31, 1.5, "3", "1 + 2"])
def test_jdbc_invalid_timeout_fails_before_registration(query_timeout):
    reader = _jdbc_reader()
    configs = {"external_access_integration": "E", "secret": "S", "imports": []}
    with patch("snowflake.snowpark.dataframe_reader.JDBC") as client:
        with pytest.raises(ValueError, match="query_timeout must be an integer"):
            reader.jdbc(
                url="jdbc:postgresql://host/db",
                udtf_configs=configs,
                table="T",
                query_timeout=query_timeout,
            )
    client.assert_not_called()
    reader._session.sql.assert_not_called()
    reader._session.create_dataframe.assert_not_called()


@pytest.mark.parametrize(
    "query_timeout, expected", [(None, 0), (0, 0), (1, 1), (2**31 - 1, 2**31 - 1)]
)
def test_jdbc_valid_timeout_reaches_java(query_timeout, expected):
    configs = {"external_access_integration": "E", "secret": "S", "imports": []}

    class StopAtClient(Exception):
        pass

    with patch(
        "snowflake.snowpark.dataframe_reader.JDBC", side_effect=StopAtClient
    ) as client:
        with pytest.raises(StopAtClient):
            _jdbc_reader().jdbc(
                url="jdbc:postgresql://host/db",
                udtf_configs=configs,
                table="T",
                query_timeout=query_timeout,
            )
    value = client.call_args.kwargs["query_timeout"]
    assert type(value) is int
    assert value == expected
    assert f"stmt.setQueryTimeout({expected});" in _render_jdbc_ddls(
        query_timeout=value
    )


def test_jdbc_timeout_normalizes_integer_subclasses():
    from enum import IntEnum

    class Timeout(IntEnum):
        SHORT = 3

    class CustomInteger(int):
        def __str__(self):
            return "1 + 2"

    for value in (Timeout.SHORT, CustomInteger(3)):
        test_jdbc_valid_timeout_reaches_java(value, 3)


@pytest.mark.parametrize(
    "packages, expected",
    [
        (
            ["org.example:lib:1.0"],
            ["org.example:lib:1.0", "com.snowflake:snowpark:latest"],
        ),
        (["com.snowflake:snowpark:1.15.0"], ["com.snowflake:snowpark:1.15.0"]),
        (["com.snowflake:snowpark"], ["com.snowflake:snowpark"]),
    ],
)
def test_jdbc_packages_not_mutated_and_pin_respected(packages, expected):
    original = list(packages)
    client = JDBC(
        session=Mock(),
        url="jdbc:postgresql://host/db",
        table_or_query="SELECT 1",
        external_access_integration="EAI",
        imports=[],
        is_query=True,
        secret="cred",
        packages=packages,
    )
    assert packages == original
    assert client.packages == expected


@pytest.mark.parametrize(
    "custom_schema", ["ID STRING, NOPE STRING", "NOPE STRING", '"id" STRING']
)
def test_jdbc_custom_schema_matches_dbapi(custom_schema):
    session = Mock()
    client = JDBC(
        session=session,
        url="jdbc:postgresql://host/db",
        table_or_query="SELECT 1",
        external_access_integration="EAI",
        imports=[],
        is_query=True,
        secret="cred",
        custom_schema=custom_schema,
    )
    session.sql.return_value.collect.return_value = [
        ("ID", "INTEGER", "java.lang.Integer", 10, 0, True)
    ]
    from snowflake.snowpark._internal.data_source.datasource_partitioner import (
        DataSourcePartitioner,
    )

    partitioner = DataSourcePartitioner.__new__(DataSourcePartitioner)
    partitioner.custom_schema = custom_schema
    partitioner.table_or_query = "SELECT 1"
    partitioner.is_query = True
    partitioner._query_input_alias = None
    partitioner.driver = Mock()
    partitioner.driver.infer_schema_from_description_with_error_control.return_value = (
        StructType([StructField("ID", IntegerType())])
    )
    assert client.schema == partitioner.schema
    assert len(client.schema.fields) == 1


@pytest.mark.parametrize("packages", [None, [], ["com.snowflake:snowpark:1.15.0"]])
def test_jdbc_reader_preserves_packages(packages):
    configs = {
        "external_access_integration": "E",
        "secret": "S",
        "imports": [],
        "packages": packages,
    }
    original = None if packages is None else list(packages)

    # Stop at the JDBC boundary rather than mocking the downstream DataFrame API.
    class StopAtClient(Exception):
        pass

    with patch(
        "snowflake.snowpark.dataframe_reader.JDBC", side_effect=StopAtClient
    ) as client:
        with pytest.raises(StopAtClient):
            _jdbc_reader().jdbc(
                url="jdbc:postgresql://host/db", udtf_configs=configs, query="SELECT 1"
            )
    assert client.call_args.kwargs["packages"] == original
    assert configs["packages"] == original


@pytest.mark.parametrize(
    "query",
    ["SELECT 1 AS s", "SELECT 1 AS s;", "  SELECT 1 AS s ; \n", "SELECT 1 AS s;;"],
)
def test_jdbc_query_trailing_semicolon_is_stripped(query):
    """SNOW-4537775: a trailing ';' is a syntax error inside the wrapping subquery."""
    client = JDBC(
        session=Mock(),
        url="jdbc:postgresql://host/db",
        table_or_query=query,
        external_access_integration="EAI",
        imports=[],
        is_query=True,
        secret="cred",
    )
    assert client.table_or_query == "SELECT 1 AS s"
    client.raw_schema = []
    assert re.match(
        r"SELECT (\w+)\.\* FROM \(SELECT 1 AS s\n\) \1$", client.generate_select_sql()
    )


@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT 1; -- note", "SELECT 1 -- note"),
        ("SELECT 1; /* note */", "SELECT 1 /* note */"),
        (
            "SELECT 1; /* outer /* inner */ outer */ -- end",
            "SELECT 1 /* outer /* inner */ outer */ -- end",
        ),
        ("SELECT 1; \n ; -- end", "SELECT 1 \n  -- end"),
        (
            "SELECT '; -- not a comment' AS s; -- end",
            "SELECT '; -- not a comment' AS s -- end",
        ),
        ('SELECT 1 AS "x; -- y"; -- end', 'SELECT 1 AS "x; -- y" -- end'),
        ("SELECT 1 AS `x; -- y`; -- end", "SELECT 1 AS `x; -- y` -- end"),
        ("SELECT 1 AS [x; -- y]; -- end", "SELECT 1 AS [x; -- y] -- end"),
        ("SELECT $tag$; -- value$tag$; -- end", "SELECT $tag$; -- value$tag$ -- end"),
        (
            "SELECT q'[it's; -- text]' FROM DUAL; -- end",
            "SELECT q'[it's; -- text]' FROM DUAL -- end",
        ),
        ("SELECT 1; SELECT 2; -- end", "SELECT 1; SELECT 2 -- end"),
        ("SELECT '/* not comment; */'", "SELECT '/* not comment; */'"),
    ],
)
def test_jdbc_semicolon_before_comments(query, expected):
    client = JDBC(
        session=Mock(),
        url="jdbc:postgresql://host/db",
        table_or_query=query,
        external_access_integration="EAI",
        imports=[],
        is_query=True,
        secret="cred",
    )
    assert client.table_or_query == expected


def test_jdbc_query_trailing_comment_does_not_hide_closing_paren():
    client = JDBC(
        session=Mock(),
        url="jdbc:postgresql://host/db",
        table_or_query="SELECT 1 AS s -- note",
        external_access_integration="EAI",
        imports=[],
        is_query=True,
        secret="cred",
    )
    client.raw_schema = []
    for sql in (client.generate_select_sql(), client.infer_schema_sql()):
        assert "-- note\n) " in sql


@pytest.mark.parametrize("query", [";", " ; ;\n"])
def test_jdbc_query_only_semicolons_raises(query):
    with pytest.raises(ValueError, match="query must not be empty"):
        JDBC(
            session=Mock(),
            url="jdbc:postgresql://host/db",
            table_or_query=query,
            external_access_integration="EAI",
            imports=[],
            is_query=True,
            secret="cred",
        )


@pytest.mark.parametrize(
    "url, lower_literal",
    [
        ("jdbc:oracle:thin:@//host:1521/svc", "TIMESTAMP '2024-01-11 00:00:00'"),
        ("jdbc:postgresql://host/db", "'2024-01-11 00:00:00'"),
        ("jdbc:sqlserver://host", "CAST('2024-01-11 00:00:00' AS DATETIME2)"),
    ],
)
def test_jdbc_partitions_on_timestamp_column(url, lower_literal):
    """SNOW-4537771: TIMESTAMP partition columns (incl. Oracle DATE) were rejected."""
    client = JDBC(
        session=Mock(),
        url=url,
        table_or_query="T",
        external_access_integration="EAI",
        imports=[],
        is_query=False,
        secret="cred",
        column="D",
        lower_bound="2024-01-01",
        upper_bound="2024-01-31",
        num_partitions=3,
    )
    client.__dict__["schema"] = StructType(
        [StructField("D", TimestampType(TimestampTimeZone.NTZ))]
    )
    client.raw_schema = []
    partitions = client.partitions
    assert len(partitions) == 3
    # The SELECT list depends on raw_schema; only the bounds matter here.
    assert partitions[1].endswith(
        f" FROM T WHERE D >= {lower_literal} AND D < "
        + lower_literal.replace("2024-01-11", "2024-01-21")
    )


@pytest.mark.parametrize(
    "url, name, column, expected",
    [
        ("jdbc:postgresql://h/d", "MixedCase", "MixedCase", '"MixedCase"'),
        ("jdbc:postgresql://h/d", "a", '"a"', '"a"'),
        ("jdbc:mysql://h/d", "my col", '"my col"', "`my col`"),
        ("jdbc:mysql://h/d", "a`b", '"a`b"', "`a``b`"),
        ("jdbc:sqlserver://h", "a]b", '"a]b"', "[a]]b]"),
        ("jdbc:oracle:thin:@h", 'a"b', '"a""b"', '"a""b"'),
    ],
)
def test_jdbc_partition_source_identifiers(url, name, column, expected):
    client = JDBC(
        session=Mock(),
        url=url,
        table_or_query="T",
        external_access_integration="EAI",
        imports=[],
        is_query=False,
        secret="cred",
        column=column,
        lower_bound=0,
        upper_bound=10,
        num_partitions=2,
    )
    client.raw_schema = [(name, "INTEGER", "java.lang.Integer", 10, 0, True)]
    client.__dict__["schema"] = client.to_snow_type()
    assert f"WHERE {expected} < '5' OR {expected} is null" in client.partitions[0]


@pytest.mark.parametrize(
    "timezone", [TimestampTimeZone.NTZ, TimestampTimeZone.TZ, TimestampTimeZone.LTZ]
)
def test_jdbc_timestamp_partition_precision_and_offsets(timezone):
    client = JDBC(
        session=Mock(),
        url="jdbc:postgresql://h/d",
        table_or_query="T",
        external_access_integration="EAI",
        imports=[],
        is_query=False,
        secret="cred",
        column="D",
        lower_bound="2024-01-01 00:00:00.100000",
        upper_bound="2024-01-01 00:00:00.900000",
        num_partitions=2,
    )
    if timezone != TimestampTimeZone.NTZ:
        client.lower_bound += "+05:30"
        client.upper_bound += "+05:30"
    client.raw_schema = [("D", "TIMESTAMP", "java.sql.Timestamp", 0, 0, True)]
    client.__dict__["schema"] = StructType([StructField("D", TimestampType(timezone))])
    partitions = client.partitions
    assert len(partitions) == 2
    expected = (
        "2024-01-01 00:00:00.500000"
        if timezone == TimestampTimeZone.NTZ
        else "2023-12-31 18:30:00.500000+00:00"
    )
    assert expected in partitions[0]


@pytest.mark.parametrize(
    "timezone, bound",
    [
        (TimestampTimeZone.NTZ, "2024-01-01 00:00:00+00:00"),
        (TimestampTimeZone.TZ, "2024-01-01"),
        (TimestampTimeZone.LTZ, "2024-01-01"),
    ],
)
def test_timestamp_partition_rejects_ambiguous_offsets(timezone, bound):
    from snowflake.snowpark._internal.data_source.datasource_partitioner import (
        to_internal_value,
    )

    with pytest.raises(ValueError, match="offset"):
        to_internal_value(bound, TimestampType(timezone))


def test_dbapi_partitioner_still_rejects_timestamp_column():
    from snowflake.snowpark._internal.data_source import DataSourcePartitioner

    with pytest.raises(ValueError, match="unsupported type"):
        DataSourcePartitioner.generate_partitions(
            "SELECT * FROM T",
            StructType([StructField("D", TimestampType())]),
            column="D",
            lower_bound="2024-01-01",
            upper_bound="2024-01-31",
            num_partitions=3,
        )


@pytest.mark.parametrize(
    "url, expected",
    [
        ("jdbc:oracle:thin:@//host:1521/svc", "TIMESTAMP '2024-01-01 00:00:00 +05:30'"),
        ("jdbc:postgresql://host/db", "'2024-01-01 00:00:00+05:30'"),
        (
            "jdbc:sqlserver://host",
            "CAST('2024-01-01 00:00:00+05:30' AS DATETIMEOFFSET)",
        ),
    ],
)
def test_jdbc_partition_bound_literal_with_offset(url, expected):
    client = JDBC(
        session=Mock(),
        url=url,
        table_or_query="T",
        external_access_integration="EAI",
        imports=[],
        is_query=False,
        secret="cred",
    )
    value = datetime.datetime(
        2024, 1, 1, tzinfo=datetime.timezone(datetime.timedelta(hours=5, minutes=30))
    )
    assert client._partition_bound_literal(value) == expected


@pytest.mark.parametrize(
    "datatype, lower_bound, upper_bound",
    [
        (IntegerType(), 0, 1),
        (
            TimestampType(TimestampTimeZone.NTZ),
            "2024-01-01",
            "2024-01-01 00:00:00.000001",
        ),
    ],
)
def test_partitioner_unit_range_returns_unfiltered_query(
    datatype, lower_bound, upper_bound
):
    from snowflake.snowpark._internal.data_source import DataSourcePartitioner

    assert DataSourcePartitioner.generate_partitions(
        "SELECT * FROM T",
        StructType([StructField("C", datatype)]),
        column="C",
        lower_bound=lower_bound,
        upper_bound=upper_bound,
        num_partitions=5,
        allow_timestamp_column=True,
    ) == ["SELECT * FROM T"]


def _jdbc_reader():
    from snowflake.snowpark.dataframe_reader import DataFrameReader

    reader = DataFrameReader.__new__(DataFrameReader)
    reader._session = Mock()
    return reader


@pytest.mark.parametrize("failure", ["save", "read", "projection", "telemetry", None])
@pytest.mark.parametrize("cleanup_fails", [False, True])
@pytest.mark.parametrize("use_scoped", [False, True])
def test_jdbc_reader_cleans_up_failed_setup(failure, cleanup_fails, use_scoped):
    reader = _jdbc_reader()
    reader._session._use_scoped_temp_objects = use_scoped
    client = Mock()
    client.partitions = ["SELECT 1"]
    operations = {
        "save": reader._session.create_dataframe.return_value.write.save_as_table,
        "read": client.read,
        "projection": client.to_result_snowpark_df,
        "telemetry": reader._session._conn._telemetry_client.send_data_source_perf_telemetry,
    }
    if failure:
        operations[failure].side_effect = RuntimeError("original failure")
    if cleanup_fails:

        def sql(text, **kwargs):
            if text.startswith("DROP"):
                raise RuntimeError("cleanup failure")
            return Mock()

        reader._session.sql.side_effect = sql
    with patch("snowflake.snowpark.dataframe_reader.JDBC", return_value=client):
        if failure:
            with pytest.raises(RuntimeError, match="original failure"):
                reader.jdbc(
                    url="jdbc:postgresql://h/d",
                    query="SELECT 1",
                    udtf_configs={
                        "external_access_integration": "E",
                        "secret": "S",
                        "imports": [],
                    },
                )
            client.cleanup_read_udtf.assert_called_once()
            assert reader._session.sql.call_args.args[0].startswith(
                "DROP TABLE IF EXISTS "
            )
        else:
            reader.jdbc(
                url="jdbc:postgresql://h/d",
                query="SELECT 1",
                udtf_configs={
                    "external_access_integration": "E",
                    "secret": "S",
                    "imports": [],
                },
            )
            client.cleanup_read_udtf.assert_not_called()
            reader._session.sql.assert_called_once()
        temp_type = "SCOPED TEMPORARY" if use_scoped else "TEMPORARY"
        assert (
            reader._session.sql.call_args_list[0]
            .args[0]
            .startswith(f"CREATE {temp_type} TABLE ")
        )
        if not cleanup_fails:
            reader._session.sql.return_value.collect.assert_any_call(
                statement_params={STATEMENT_PARAMS_DATA_SOURCE_JDBC: "1"}
            )


@pytest.mark.parametrize("cleanup_fails", [False, True])
def test_jdbc_read_projection_failure_drops_function(cleanup_fails):
    session = Mock()
    executed = []

    def sql(text, **kwargs):
        executed.append(text)
        if text.startswith("DROP") and cleanup_fails:
            raise RuntimeError("cleanup failure")
        return Mock()

    session.sql.side_effect = sql
    client = JDBC(
        session=session,
        url="jdbc:postgresql://h/d",
        table_or_query="T",
        external_access_integration="E",
        imports=[],
        is_query=False,
        secret="S",
    )
    client.__dict__["schema"] = StructType([StructField("A", StringType())])
    with pytest.raises(TypeError):
        client.read("P")
    assert executed[-1].startswith("DROP FUNCTION IF EXISTS ")


@pytest.mark.parametrize("inference_fails", [False, True])
@pytest.mark.parametrize(
    "use_scoped, temp_type", [(True, "SCOPED TEMPORARY"), (False, "TEMPORARY")]
)
def test_jdbc_infer_schema_udtf_is_dropped(inference_fails, use_scoped, temp_type):
    """SNOW-4537773: the inference UDTF used to live until the session ended."""
    session = Mock()
    session._use_scoped_temp_objects = use_scoped
    executed = []

    def sql(text, **kwargs):
        executed.append(text)
        result = Mock()
        if text.startswith("SELECT * FROM TABLE(") and inference_fails:
            result.collect.side_effect = RuntimeError("source down")
        else:
            result.collect.return_value = [
                ("ID", "INTEGER", "java.lang.Integer", 10, 0, True)
            ]
        return result

    session.sql.side_effect = sql
    client = JDBC(
        session=session,
        url="jdbc:postgresql://host/db",
        table_or_query="T",
        external_access_integration="EAI",
        imports=[],
        is_query=False,
        secret="cred",
    )
    if inference_fails:
        with pytest.raises(RuntimeError, match="source down"):
            client.schema
    else:
        client.schema
    create, _, drop = executed
    name = re.search(rf"CREATE OR REPLACE {temp_type} FUNCTION (\w+)\(", create)
    assert name, create
    assert drop == f"DROP FUNCTION IF EXISTS {name.group(1)}(VARCHAR)"


@pytest.mark.parametrize("read", [False, True])
def test_jdbc_failed_udtf_registration_is_dropped(read):
    """A CREATE that fails client-side may still have created the function."""
    session = Mock()
    executed = []

    def sql(text, **kwargs):
        executed.append(text)
        result = Mock()
        if "CREATE OR REPLACE" in text:
            result.collect.side_effect = RuntimeError("registration failed")
        return result

    session.sql.side_effect = sql
    client = JDBC(
        session=session,
        url="jdbc:postgresql://h/d",
        table_or_query="T",
        external_access_integration="E",
        imports=[],
        is_query=False,
        secret="S",
    )
    if read:
        client.__dict__["schema"] = StructType([StructField("A", StringType())])
    with pytest.raises(RuntimeError, match="registration failed"):
        client.read("P") if read else client.schema
    create, drop = executed
    name = re.search(r"FUNCTION (\w+)\(", create).group(1)
    assert drop == f"DROP FUNCTION IF EXISTS {name}(VARCHAR)"
