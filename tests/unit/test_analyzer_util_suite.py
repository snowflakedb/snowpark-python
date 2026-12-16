#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import pytest
from unittest import mock

from snowflake.snowpark._internal.analyzer.analyzer_utils import (
    copy_into_table,
    CHANGE_TRACKING,
    COPY_GRANTS,
    CREATE,
    DATA_RETENTION_TIME_IN_DAYS,
    ENABLE_SCHEMA_EVOLUTION,
    EQUALS,
    EXISTS,
    IF,
    MAX_DATA_EXTENSION_TIME_IN_DAYS,
    NOT,
    OR,
    REPLACE,
    create_or_replace_view_statement,
    format_uuid,
    convert_value_to_sql_option,
    create_file_format_statement,
    create_or_replace_dynamic_table_statement,
    create_table_as_select_statement,
    create_table_statement,
    file_operation_statement,
    iceberg_table_properties_clause,
    join_statement,
    project_statement,
    table_function_statement,
    filter_statement,
    aggregate_statement,
    sort_statement,
    join_table_function_statement,
    lateral_statement,
    lateral_join_statement,
    pivot_statement,
    unpivot_statement,
    sample_by_statement,
    get_options_statement,
)
from snowflake.snowpark._internal.analyzer.binary_plan_node import (
    Inner,
    LeftAnti,
    UsingJoin,
)
from snowflake.snowpark._internal.utils import (
    EMPTY_STRING,
    mask_credentials_in_query,
)

import snowflake.snowpark._internal.analyzer.analyzer_utils as analyzer_utils


@pytest.fixture(autouse=True)
def setup():
    original_new_line = analyzer_utils.NEW_LINE
    original_tab = analyzer_utils.TAB
    analyzer_utils.NEW_LINE = "\n"
    analyzer_utils.TAB = "    "
    yield
    analyzer_utils.NEW_LINE = original_new_line
    analyzer_utils.TAB = original_tab


def test_format_uuid():
    uuid_str = "123e4567-e89b-12d3-a456-426614174000"
    expected = f"-- {uuid_str}"
    result = format_uuid(uuid_str, with_new_line=False)
    assert result == expected

    result_with_newline = format_uuid(uuid_str, with_new_line=True)
    expected_with_newline = f"\n-- {uuid_str}\n"
    assert result_with_newline == expected_with_newline

    empty_result = format_uuid(None, with_new_line=False)
    assert empty_result == ""

    empty_result_with_newline = format_uuid(None, with_new_line=True)
    assert empty_result_with_newline == ""


def test_create_table_as_select_statement_child_uuid():
    from snowflake.snowpark._internal.utils import get_line_numbers, remove_comments

    child_uuid = "123e4567-e89b-12d3-a456-426614174000"
    child = "SELECT\n    a\nFROM t"
    marked = create_table_as_select_statement(
        "table", child, None, child_uuid=child_uuid
    )
    unmarked = create_table_as_select_statement("table", child, None)
    assert remove_comments(marked, [child_uuid]) == remove_comments(unmarked, [])
    intervals = get_line_numbers(marked, [child_uuid], "parent")
    lines = remove_comments(marked, [child_uuid]).split("\n")
    child_lines = [
        line
        for interval in intervals
        if interval.uuid == child_uuid
        for line in lines[interval.start : interval.end + 1]
    ]
    assert child_lines == child.split("\n")


def test_generate_scoped_temp_objects():
    temp_file_format_name = "SNOWPARK_TEMP_FILE_FORMAT_E0ZW8Z9WMY"
    assert (
        create_file_format_statement(
            temp_file_format_name,
            "csv",
            {},
            if_not_exist=True,
            temp=True,
            use_scoped_temp_objects=True,
            is_generated=True,
        )
        == f" CREATE SCOPED TEMPORARY FILE  FORMAT  If  NOT  EXISTS {temp_file_format_name} TYPE  = csv   "
    )

    assert (
        create_file_format_statement(
            temp_file_format_name,
            "csv",
            {},
            if_not_exist=True,
            temp=True,
            use_scoped_temp_objects=False,
            is_generated=True,
        )
        == f" CREATE TEMPORARY FILE  FORMAT  If  NOT  EXISTS {temp_file_format_name} TYPE  = csv   "
    )

    assert (
        create_file_format_statement(
            temp_file_format_name,
            "csv",
            {},
            if_not_exist=True,
            temp=True,
            use_scoped_temp_objects=True,
            is_generated=False,
        )
        == f" CREATE TEMPORARY FILE  FORMAT  If  NOT  EXISTS {temp_file_format_name} TYPE  = csv   "
    )

    assert (
        create_file_format_statement(
            temp_file_format_name,
            "csv",
            {},
            if_not_exist=True,
            temp=False,
            use_scoped_temp_objects=True,
            is_generated=True,
        )
        == f" CREATE  FILE  FORMAT  If  NOT  EXISTS {temp_file_format_name} TYPE  = csv   "
    )

    temp_table_name = "SNOWPARK_TEMP_FILE_FORMAT_E0ZW8Z9WMY"
    temp_schema_name = "TEST_SCHEMA"
    assert (
        create_table_statement(
            temp_table_name,
            temp_schema_name,
            table_type="temp",
            use_scoped_temp_objects=True,
            is_generated=True,
        )
        == f" CREATE  SCOPED TEMPORARY  TABLE {temp_table_name}({temp_schema_name})  "
    )

    assert (
        create_table_statement(
            temp_table_name,
            temp_schema_name,
            table_type="temporary",
            use_scoped_temp_objects=True,
            is_generated=True,
        )
        == f" CREATE  SCOPED TEMPORARY  TABLE {temp_table_name}({temp_schema_name})  "
    )

    assert (
        create_table_statement(
            temp_table_name,
            temp_schema_name,
            table_type="temporary",
            use_scoped_temp_objects=False,
            is_generated=True,
        )
        == f" CREATE  TEMPORARY  TABLE {temp_table_name}({temp_schema_name})  "
    )

    assert (
        create_table_statement(
            temp_table_name,
            temp_schema_name,
            table_type="temporary",
            use_scoped_temp_objects=True,
            is_generated=False,
        )
        == f" CREATE  TEMPORARY  TABLE {temp_table_name}({temp_schema_name})  "
    )

    assert (
        create_table_statement(
            temp_table_name,
            temp_schema_name,
            table_type="temporary",
            use_scoped_temp_objects=False,
            is_generated=False,
        )
        == f" CREATE  TEMPORARY  TABLE {temp_table_name}({temp_schema_name})  "
    )

    assert (
        create_table_statement(
            temp_table_name,
            temp_schema_name,
            table_type="transient",
            use_scoped_temp_objects=True,
            is_generated=True,
        )
        == f" CREATE  TRANSIENT  TABLE {temp_table_name}({temp_schema_name})  "
    )

    assert (
        create_table_statement(
            temp_table_name,
            temp_schema_name,
            table_type="",
            use_scoped_temp_objects=True,
            is_generated=True,
        )
        == f" CREATE    TABLE {temp_table_name}({temp_schema_name})  "
    )


@pytest.mark.parametrize(
    "create_table_stmt_function",
    [
        lambda kwargs: create_table_statement("table", "schema", **kwargs),
        lambda kwargs: create_table_as_select_statement(
            "table", "select * from foo", None, **kwargs
        ),
    ],
)
@pytest.mark.parametrize(
    "replace,error", [(True, False), (False, True), (False, False)]
)
@pytest.mark.parametrize("enable_schema_evolution", [True, False, None])
@pytest.mark.parametrize("data_retention_time", [None, 1])
@pytest.mark.parametrize("max_data_extension_time", [None, 3])
@pytest.mark.parametrize("change_tracking", [None, True, False])
@pytest.mark.parametrize("copy_grants", [True, False])
def test_create_table_statement(
    create_table_stmt_function,
    replace,
    error,
    enable_schema_evolution,
    data_retention_time,
    max_data_extension_time,
    change_tracking,
    copy_grants,
):
    replace_sql = (CREATE + OR + REPLACE) if replace else EMPTY_STRING
    if_not_exists_sql = (
        (IF + NOT + EXISTS) if not replace and not error else EMPTY_STRING
    )
    enable_schema_evolution_sql = EMPTY_STRING
    data_retention_time_sql = EMPTY_STRING
    max_data_extension_time_sql = EMPTY_STRING
    change_tracking_sql = EMPTY_STRING
    copy_grants_sql = COPY_GRANTS if copy_grants else EMPTY_STRING

    if enable_schema_evolution is not None:
        enable_schema_evolution_sql = (
            f"{ENABLE_SCHEMA_EVOLUTION}{EQUALS}{enable_schema_evolution}"
        )
    if data_retention_time is not None:
        data_retention_time_sql = (
            f"{DATA_RETENTION_TIME_IN_DAYS}{EQUALS}{data_retention_time}"
        )
    if max_data_extension_time is not None:
        max_data_extension_time_sql = (
            f"{MAX_DATA_EXTENSION_TIME_IN_DAYS}{EQUALS}{max_data_extension_time}"
        )
    if change_tracking is not None:
        change_tracking_sql = f"{CHANGE_TRACKING}{EQUALS}{change_tracking}"

    kwargs = {
        "replace": replace,
        "error": error,
        "copy_grants": copy_grants,
        "enable_schema_evolution": enable_schema_evolution,
        "data_retention_time": data_retention_time,
        "max_data_extension_time": max_data_extension_time,
        "change_tracking": change_tracking,
    }
    create_table_stmt = create_table_stmt_function(kwargs)
    assert enable_schema_evolution_sql in create_table_stmt
    assert data_retention_time_sql in create_table_stmt
    assert max_data_extension_time_sql in create_table_stmt
    assert change_tracking_sql in create_table_stmt
    assert copy_grants_sql in create_table_stmt
    assert replace_sql in create_table_stmt
    assert if_not_exists_sql in create_table_stmt


def test_create_or_replace_view_statement():
    assert create_or_replace_view_statement(
        name="my_view",
        child="select * from foo",
        is_temp=False,
        comment=None,
        replace=True,
        copy_grants=True,
    ) == "\n".join(
        [
            " CREATE  OR  REPLACE  VIEW my_view COPY GRANTS  AS  SELECT  * ",
            " FROM (",
            "select * from foo",
            ")",
        ]
    )

    assert create_or_replace_view_statement(
        name="my_view",
        child="select * from foo",
        is_temp=True,
        comment="A frosty winter wonderland with glistening snowflakes and icy views",
        replace=False,
        copy_grants=False,
    ) == "\n".join(
        [
            " CREATE  TEMPORARY  VIEW my_view COMMENT  = 'A frosty winter wonderland with glistening snowflakes and icy views' AS  SELECT  * ",
            " FROM (",
            "select * from foo",
            ")",
        ]
    )


def test_create_or_replace_dynamic_table_statement():
    dt_name = "my_dt"
    warehouse = "my_warehouse"
    comment = "my_comment"
    refresh_mode = "INCREMENTAL"
    initialize = "ON_SCHEDULE"
    cluster_by = ["col1"]
    data_retention_time = "2"
    max_data_extension_time = "4"
    assert create_or_replace_dynamic_table_statement(
        name=dt_name,
        warehouse=warehouse,
        lag="1 minute",
        comment=None,
        replace=True,
        if_not_exists=False,
        refresh_mode=None,
        initialize=None,
        clustering_keys=None,
        is_transient=False,
        data_retention_time=None,
        max_data_extension_time=None,
        child="select * from foo",
        copy_grants=True,
    ) == (
        f" CREATE  OR  REPLACE  DYNAMIC  TABLE {dt_name} LAG  = '1 minute' WAREHOUSE  = {warehouse}     "
        "COPY GRANTS  AS  SELECT  * \n FROM (\nselect * from foo\n)"
    )

    assert create_or_replace_dynamic_table_statement(
        name=dt_name,
        warehouse=warehouse,
        lag="1 minute",
        comment=None,
        replace=False,
        if_not_exists=False,
        refresh_mode=None,
        initialize=None,
        clustering_keys=None,
        is_transient=False,
        data_retention_time=None,
        max_data_extension_time=None,
        child="select * from foo",
    ) == (
        f" CREATE  DYNAMIC  TABLE {dt_name} LAG  = '1 minute' WAREHOUSE  = {warehouse}     "
        "AS  SELECT  * \n FROM (\nselect * from foo\n)"
    )
    assert create_or_replace_dynamic_table_statement(
        name=dt_name,
        warehouse=warehouse,
        lag="1 minute",
        comment=None,
        replace=False,
        if_not_exists=True,
        refresh_mode=None,
        initialize=None,
        clustering_keys=None,
        is_transient=False,
        data_retention_time=None,
        max_data_extension_time=None,
        child="select * from foo",
    ) == (
        f" CREATE  DYNAMIC  TABLE  If  NOT  EXISTS {dt_name} LAG  = '1 minute' WAREHOUSE  = {warehouse}     "
        "AS  SELECT  * \n FROM (\nselect * from foo\n)"
    )
    assert create_or_replace_dynamic_table_statement(
        name=dt_name,
        warehouse=warehouse,
        lag="1 minute",
        comment=comment,
        replace=True,
        if_not_exists=False,
        refresh_mode=refresh_mode,
        initialize=initialize,
        clustering_keys=cluster_by,
        is_transient=True,
        data_retention_time=data_retention_time,
        max_data_extension_time=max_data_extension_time,
        child="select * from foo",
    ) == (
        f" CREATE  OR  REPLACE  TRANSIENT  DYNAMIC  TABLE {dt_name} LAG  = '1 minute' WAREHOUSE  = {warehouse}  "
        f"REFRESH_MODE  = '{refresh_mode}'  INITIALIZE  = '{initialize}'  CLUSTER BY ({cluster_by[0]})  "
        f"DATA_RETENTION_TIME_IN_DAYS  = '{data_retention_time}'  MAX_DATA_EXTENSION_TIME_IN_DAYS  = "
        f"'{max_data_extension_time}'  COMMENT  = '{comment}' AS  SELECT  * \n"
        " FROM (\nselect * from foo\n)"
    )


def test_convert_value_to_sql_option():
    assert convert_value_to_sql_option(True) == "True"
    assert convert_value_to_sql_option("hello world") == "'hello world'"
    assert convert_value_to_sql_option("'hello world'") == "'hello world'"
    assert convert_value_to_sql_option("hello'world") == "'hello''world'"
    assert convert_value_to_sql_option("''") == "''"
    assert convert_value_to_sql_option("'") == "''''"
    assert convert_value_to_sql_option("") == "''"
    assert convert_value_to_sql_option(1) == "1"
    assert convert_value_to_sql_option(None) == "None"
    assert convert_value_to_sql_option(None, parse_none_as_string=True) == "'None'"
    assert convert_value_to_sql_option((1,)) == "(1)"
    assert convert_value_to_sql_option((1, 2)) == "(1, 2)"
    assert (
        convert_value_to_sql_option({"col1": "METADATA$FILENAME"})
        == "(col1 = METADATA$FILENAME)"
    )
    assert (
        convert_value_to_sql_option(
            {
                "col1": "METADATA$FILENAME",
                "col2": "METADATA$FILE_ROW_NUMBER",
            }
        )
        == "(col1 = METADATA$FILENAME, col2 = METADATA$FILE_ROW_NUMBER)"
    )


def test_file_operation_negative():
    with pytest.raises(ValueError, match="Unsupported file operation type"):
        file_operation_statement("xxx", "", "", {})


def test_join_statement_negative():
    join_type = UsingJoin(LeftAnti(), [])
    with pytest.raises(
        ValueError, match=f"Unexpected using clause in {join_type.tpe} join"
    ):
        join_statement("", "", join_type, "", "", False)

    join_type = UsingJoin(Inner(), ["cond1"])
    with pytest.raises(
        ValueError, match="A join should either have using clause or a join condition"
    ):
        join_statement("", "", join_type, "cond2", "", False)


def test_create_iceberg_table_statement():
    assert create_table_statement(
        table_name="test_table",
        schema="test_col varchar",
        iceberg_config={
            "external_volume": "example_volume",
            "catalog": "example_catalog",
            "base_location": "/root",
            "target_file_size": "128MB",
            "catalog_sync": "integration_name",
            "storage_serialization_policy": "OPTIMIZED",
            "partition_by": ["country", "bucket(10, user_id)"],
        },
    ) == (
        " CREATE    ICEBERG  TABLE test_table(test_col varchar) "
        " PARTITION BY (country, bucket(10, user_id))  EXTERNAL_VOLUME  = 'example_volume' "
        " CATALOG  = 'example_catalog'  BASE_LOCATION  = '/root'  TARGET_FILE_SIZE  = '128MB' "
        " CATALOG_SYNC  = 'integration_name'  STORAGE_SERIALIZATION_POLICY  = 'OPTIMIZED' "
    )


def test_create_iceberg_table_as_select_statement():
    assert create_table_as_select_statement(
        table_name="test_table",
        child="select * from foo",
        column_definition=None,
        iceberg_config={
            "external_volume": "example_volume",
            "catalog": "example_catalog",
            "base_location": "/root",
            "catalog_sync": "integration_name",
            "storage_serialization_policy": "OPTIMIZED",
            "partition_by": ["HOUR(timestamp)", "TRUNCATE(3, category)"],
        },
    ) == (
        " CREATE    ICEBERG  TABLE  test_table "
        " PARTITION BY (HOUR(timestamp), TRUNCATE(3, category)) "
        " EXTERNAL_VOLUME  = 'example_volume'  CATALOG  = "
        "'example_catalog'  BASE_LOCATION  = '/root'  CATALOG_SYNC  = 'integration_name'  "
        "STORAGE_SERIALIZATION_POLICY  = 'OPTIMIZED'   AS  SELECT  * \n"
        " FROM (\nselect * from foo\n)"
    )


def test_iceberg_table_properties_clause():
    # Absent / empty / no table_properties key -> nothing emitted.
    assert iceberg_table_properties_clause(None) == ""
    assert iceberg_table_properties_clause({}) == ""
    assert iceberg_table_properties_clause({"catalog": "SNOWFLAKE"}) == ""
    assert iceberg_table_properties_clause({"table_properties": {}}) == ""

    # Keys are preserved verbatim (not lowercased); the top-level config key
    # is matched case-insensitively; keys/values are escaped single-quoted
    # literals.
    assert (
        iceberg_table_properties_clause(
            {
                "table_properties": {
                    "write.metadata.compression-codec": "gzip",
                    "custom": "it's ok",
                }
            }
        )
        == "  TABLE_PROPERTIES = ('write.metadata.compression-codec'='gzip', 'custom'='it''s ok')"
    )
    assert (
        iceberg_table_properties_clause({"TABLE_PROPERTIES": {"a": "b"}})
        == "  TABLE_PROPERTIES = ('a'='b')"
    )

    # Values/keys cannot inject additional SQL: a crafted value that starts and
    # ends with a quote is still fully escaped into a single literal (it must
    # not add a second property to the clause).
    assert (
        iceberg_table_properties_clause(
            {"table_properties": {"k": "'x', 'injected'='surprise'"}}
        )
        == "  TABLE_PROPERTIES = ('k'='''x'', ''injected''=''surprise''')"
    )
    assert (
        iceberg_table_properties_clause({"table_properties": {"k')=(": "v"}})
        == "  TABLE_PROPERTIES = ('k'')=('='v')"
    )
    # Backslash must also be escaped: a bare backslash can escape the quote that
    # follows and break out of the literal, so it is doubled too.
    assert (
        iceberg_table_properties_clause(
            {"table_properties": {"k": r"x\') COPY GRANTS --"}}
        )
        == r"  TABLE_PROPERTIES = ('k'='x\\'') COPY GRANTS --')"
    )


def test_create_iceberg_table_statement_with_table_properties():
    assert create_table_statement(
        table_name="test_table",
        schema="test_col varchar",
        iceberg_config={
            "catalog": "SNOWFLAKE",
            "base_location": "/root",
            "table_properties": {
                "read.split.target-size": "134217728",
                "comment": "hi",
            },
        },
    ) == (
        " CREATE    ICEBERG  TABLE test_table(test_col varchar)  CATALOG  = 'SNOWFLAKE' "
        " BASE_LOCATION  = '/root'   TABLE_PROPERTIES = ('read.split.target-size'='134217728', 'comment'='hi')"
    )


def test_create_iceberg_table_as_select_statement_with_table_properties():
    assert create_table_as_select_statement(
        table_name="test_table",
        child="select * from foo",
        column_definition=None,
        iceberg_config={
            "catalog": "SNOWFLAKE",
            "table_properties": {"read.split.target-size": "134217728"},
        },
    ) == (
        " CREATE    ICEBERG  TABLE  test_table  CATALOG  = 'SNOWFLAKE' "
        "  TABLE_PROPERTIES = ('read.split.target-size'='134217728')  AS  SELECT  * \n"
        " FROM (\nselect * from foo\n)"
    )


def test_create_dynamic_iceberg_table():
    dt_name = "my_dt"
    warehouse = "my_warehouse"

    assert create_or_replace_dynamic_table_statement(
        name=dt_name,
        warehouse=warehouse,
        lag="1 minute",
        comment=None,
        replace=True,
        if_not_exists=False,
        refresh_mode=None,
        initialize=None,
        clustering_keys=None,
        is_transient=False,
        data_retention_time=None,
        max_data_extension_time=None,
        child="select * from foo",
        iceberg_config={
            "external_volume": "example_volume",
            "catalog": "example_catalog",
            "base_location": "/root",
            "target_file_size": "32MB",
            "catalog_sync": "integration_name",
            "storage_serialization_policy": "OPTIMIZED",
        },
    ) == (
        " CREATE  OR  REPLACE  DYNAMIC  ICEBERG  TABLE my_dt LAG  = '1 minute' WAREHOUSE  = "
        "my_warehouse    EXTERNAL_VOLUME  = 'example_volume'  CATALOG  = 'example_catalog'  "
        "BASE_LOCATION  = '/root'  TARGET_FILE_SIZE  = '32MB'  CATALOG_SYNC  = 'integration_name'  STORAGE_SERIALIZATION_POLICY "
        " = 'OPTIMIZED' AS  SELECT  * \n"
        " FROM (\nselect * from foo\n)"
    )


def test_project_statement_formatting():
    assert project_statement(["col1", "col2"], "table1") == (
        " SELECT \n" "    col1, \n" "    col2\n" " FROM (\n" "table1\n" ")"
    )

    assert project_statement(["col1 as a", "col2 as b"], "table1") == (
        " SELECT \n" "    col1 as a, \n" "    col2 as b\n" " FROM (\n" "table1\n" ")"
    )

    assert project_statement(
        ["CASE WHEN col1 > 0 THEN 1 ELSE 0 END as flag", "COUNT(*) as cnt"], "table1"
    ) == (
        " SELECT \n"
        "    CASE WHEN col1 > 0 THEN 1 ELSE 0 END as flag, \n"
        "    COUNT(*) as cnt\n"
        " FROM (\n"
        "table1\n"
        ")"
    )

    child_query = "SELECT a, b\nFROM table1\nWHERE x > 0"
    assert project_statement(["col1", "col2"], child_query) == (
        " SELECT \n"
        "    col1, \n"
        "    col2\n"
        " FROM (\n"
        "SELECT a, b\n"
        "FROM table1\n"
        "WHERE x > 0\n"
        ")"
    )

    assert project_statement([], "table1") == (
        " SELECT  * \n" " FROM (\n" "table1\n" ")"
    )

    assert project_statement(["col1", "col2"], "table1", is_distinct=True) == (
        " SELECT  DISTINCT \n" "    col1, \n" "    col2\n" " FROM (\n" "table1\n" ")"
    )

    # Test ilike_pattern with star projection
    assert project_statement([], "table1", ilike_pattern="%id%") == (
        " SELECT  *  ILIKE '%id%'\n" " FROM (\n" "table1\n" ")"
    )

    # Test ilike_pattern with specific pattern
    assert project_statement([], "table1", ilike_pattern="user%", is_distinct=True) == (
        " SELECT  DISTINCT  *  ILIKE 'user%'\n" " FROM (\n" "table1\n" ")"
    )


def test_nested_query_formatting():
    nested_query = project_statement(
        ["t.col1", "t.col2"],
        project_statement(["inner.a as col1", "inner.b as col2"], "base_table inner"),
    )
    assert nested_query == (
        " SELECT \n"
        "    t.col1, \n"
        "    t.col2\n"
        " FROM (\n"
        " SELECT \n"
        "    inner.a as col1, \n"
        "    inner.b as col2\n"
        " FROM (\n"
        "base_table inner\n"
        ")\n"
        ")"
    )


def test_table_function_statement_formatting():
    assert table_function_statement("my_table_func()") == (
        " SELECT  * \n" " FROM (\n" " TABLE (my_table_func())\n" ")"
    )

    assert table_function_statement("my_table_func()", ["col1", "col2"]) == (
        " SELECT \n"
        "    col1, \n"
        "    col2\n"
        " FROM (\n"
        " TABLE (my_table_func())\n"
        ")"
    )


def test_filter_statement_formatting():
    # Test with is_having=False (WHERE clause)
    assert filter_statement("x > 0 AND y < 10", False, "my_table") == (
        " SELECT  * \n" " FROM (\n" "my_table\n" ")\n" " WHERE x > 0 AND y < 10"
    )

    # Test with is_having=True (HAVING clause)
    assert filter_statement("COUNT(*) > 5", True, "my_table") == (
        "my_table\n" " HAVING COUNT(*) > 5"
    )

    # Test with complex child query and is_having=False
    child_query = "SELECT a, b, COUNT(*) as cnt\nFROM table1\nGROUP BY a, b"
    assert filter_statement("cnt > 10", False, child_query) == (
        " SELECT  * \n"
        " FROM (\n"
        "SELECT a, b, COUNT(*) as cnt\n"
        "FROM table1\n"
        "GROUP BY a, b\n"
        ")\n"
        " WHERE cnt > 10"
    )

    # Test with complex child query and is_having=True
    assert filter_statement("SUM(amount) > 1000", True, child_query) == (
        "SELECT a, b, COUNT(*) as cnt\n"
        "FROM table1\n"
        "GROUP BY a, b\n"
        " HAVING SUM(amount) > 1000"
    )


@mock.patch(
    "snowflake.snowpark._internal.analyzer.analyzer_utils.random_name_for_temp_object",
    return_value="SNOWPARK_TEMP_COLUMN_T9IE0TMCWC",
)
def test_sample_by_statement_formatting(mock_random_name):
    sample = sample_by_statement(
        child="my_table", col="category", fractions={"A": 0.1, "B": 0.5, "C": 1.0}
    )
    expected = (
        " SELECT SNOWPARK_LEFT.* EXCLUDE SNOWPARK_TEMP_COLUMN_T9IE0TMCWC FROM (\n"
        " SELECT  * , PERCENT_RANK() OVER (PARTITION BY category ORDER BY RANDOM()) AS SNOWPARK_TEMP_COLUMN_T9IE0TMCWC FROM (\n"
        "my_table\n"
        ")\n"
        ") AS SNOWPARK_LEFT JOIN (\n"
        'SELECT KEY, VALUE FROM TABLE(FLATTEN(input => parse_json(\'{"A": 0.1, "B": 0.5, "C": 1.0}\')))\n'
        ") AS SNOWPARK_RIGHT ON SNOWPARK_LEFT.category = SNOWPARK_RIGHT.KEY WHERE SNOWPARK_LEFT.SNOWPARK_TEMP_COLUMN_T9IE0TMCWC <= SNOWPARK_RIGHT.VALUE"
    )
    assert sample == expected

    sample = sample_by_statement(child="my_table", col="category", fractions={})
    expected = (
        " SELECT SNOWPARK_LEFT.* EXCLUDE SNOWPARK_TEMP_COLUMN_T9IE0TMCWC FROM (\n"
        " SELECT  * , PERCENT_RANK() OVER (PARTITION BY category ORDER BY RANDOM()) AS SNOWPARK_TEMP_COLUMN_T9IE0TMCWC FROM (\n"
        "my_table\n"
        ")\n"
        ") AS SNOWPARK_LEFT JOIN (\n"
        "SELECT KEY, VALUE FROM TABLE(FLATTEN(input => parse_json('{}')))\n"
        ") AS SNOWPARK_RIGHT ON SNOWPARK_LEFT.category = SNOWPARK_RIGHT.KEY WHERE SNOWPARK_LEFT.SNOWPARK_TEMP_COLUMN_T9IE0TMCWC <= SNOWPARK_RIGHT.VALUE"
    )
    assert sample == expected


def test_aggregate_statement_formatting():
    assert aggregate_statement([], ["COUNT(*) as cnt"], "my_table") == (
        " SELECT \n" "    COUNT(*) as cnt\n" " FROM (\n" "my_table\n" ") LIMIT 1"
    )

    assert aggregate_statement(["dept", "title"], ["COUNT(*) as cnt"], "my_table") == (
        " SELECT \n"
        "    COUNT(*) as cnt\n"
        " FROM (\n"
        "my_table\n"
        ")\n"
        " GROUP BY \n"
        "    dept, \n"
        "    title"
    )


def test_sort_statement_formatting():
    assert sort_statement(["col1 ASC"], False, "my_table") == (
        " SELECT  * \n" " FROM (\n" "my_table\n" ")\n" " ORDER BY \n" "    col1 ASC"
    )

    assert sort_statement(["col1 ASC", "col2 DESC"], False, "my_table") == (
        " SELECT  * \n"
        " FROM (\n"
        "my_table\n"
        ")\n"
        " ORDER BY \n"
        "    col1 ASC, \n"
        "    col2 DESC"
    )

    # Test with is_order_by_append=True
    assert sort_statement(["col1 ASC"], True, "my_table") == (
        "my_table\n" " ORDER BY \n" "    col1 ASC"
    )

    assert sort_statement(["col1 ASC", "col2 DESC"], True, "my_table") == (
        "my_table\n" " ORDER BY \n" "    col1 ASC, \n" "    col2 DESC"
    )


def test_join_table_function_statement_formatting():
    assert join_table_function_statement(
        "split_to_table(col1, ' ')",
        "my_table",
        ["id", "name"],
        ["seq", "index", "value"],
        True,
    ) == (
        " SELECT \n"
        "    T_LEFT.id, \n"
        "    T_LEFT.name, \n"
        "    T_RIGHT.seq, \n"
        "    T_RIGHT.index, \n"
        "    T_RIGHT.value\n"
        " FROM (\n"
        "my_table\n"
        ") AS T_LEFT\n"
        " JOIN \n"
        " TABLE (split_to_table(col1, ' ')) AS T_RIGHT"
    )


def test_lateral_statement_formatting():
    assert lateral_statement("TABLE(split_to_table(col1, ' '))", "my_table") == (
        " SELECT  * \n"
        " FROM (\n"
        "my_table\n"
        "), \n"
        " LATERAL TABLE(split_to_table(col1, ' '))"
    )


def test_lateral_join_statement_formatting():
    # Inner lateral join without condition
    assert lateral_join_statement(
        "SELECT * FROM table1", "SELECT * FROM table2", "", True
    ) == (
        " SELECT  * \n"
        " FROM (\n"
        "SELECT * FROM table1\n"
        ") AS SNOWPARK_LEFT\n"
        " INNER  JOIN  LATERAL \n"
        "(SELECT * FROM table2) AS SNOWPARK_RIGHT"
    )

    # Inner lateral join with condition
    assert lateral_join_statement(
        "SELECT * FROM table1",
        "SELECT * FROM table2",
        '"A" = "B"',
        True,
    ) == (
        " SELECT  * \n"
        " FROM (\n"
        "SELECT * FROM table1\n"
        ") AS SNOWPARK_LEFT\n"
        " INNER  JOIN  LATERAL \n"
        "(\n"
        ' SELECT  *  FROM (SELECT * FROM table2) WHERE "A" = "B"\n'
        ") AS SNOWPARK_RIGHT"
    )


def test_pivot_statement_formatting():
    assert pivot_statement(
        "month", ["JAN", "FEB", "MAR"], "sum(amount)", None, "sales_data", True
    ) == (
        ' SELECT  *  EXCLUDE ("JAN", "FEB", "MAR"), "JAN" AS "JAN_sum(amount)", "FEB" AS "FEB_sum(amount)", "MAR" AS "MAR_sum(amount)" FROM (\n'
        "sales_data\n"
        ")\n"
        " PIVOT (\n"
        "    sum(amount) FOR month IN (JAN, FEB, MAR)\n"
        ")"
    )

    assert pivot_statement("month", None, "sum(amount)", "0", "sales_data", False) == (
        " SELECT  *  FROM (\n"
        "sales_data\n"
        ")\n"
        " PIVOT (\n"
        "    sum(amount) FOR month IN ( ANY ) DEFAULT ON NULL (0)\n"
        ")"
    )


def test_unpivot_statement_formatting():
    assert unpivot_statement(
        "sales_amount", "month", ["JAN", "FEB", "MAR"], False, "sales_data"
    ) == (
        " SELECT  *  FROM (\n"
        "sales_data\n"
        ")\n"
        " UNPIVOT (\n"
        "    sales_amount FOR month IN (JAN, FEB, MAR)\n)"
    )

    assert unpivot_statement(
        "sales_amount", "month", ["JAN", "FEB", "MAR"], True, "sales_data"
    ) == (
        " SELECT  *  FROM (\n"
        "sales_data\n"
        ")\n"
        " UNPIVOT  INCLUDE NULLS (\n"
        "    sales_amount FOR month IN (JAN, FEB, MAR)\n)"
    )


def test_get_options_statement():
    # basic rendering and ordering
    assert get_options_statement({"A": 1, "B": "x"}) == " A = 1 B = 'x' "
    # skip None by default
    assert get_options_statement({"A": None, "B": 2}) == " B = 2 "
    # include None when skip_none=False
    assert get_options_statement({"A": None}, skip_none=False) == " A = None "
    # include None and quote it when parse_none_as_string=True
    assert (
        get_options_statement({"A": None}, skip_none=False, parse_none_as_string=True)
        == " A = 'None' "
    )
    # list/tuple handling
    assert (
        get_options_statement({"FILES": ["a", "b"], "COLS": (1, 2)})
        == " FILES = ('a', 'b') COLS = (1, 2) "
    )
    # already single-quoted string should pass through unchanged
    assert get_options_statement({"P": "'abc'"}) == " P = 'abc' "
    # dict handling (e.g. INCLUDE_METADATA)
    assert (
        get_options_statement(
            {
                "INCLUDE_METADATA": {
                    "col1": "METADATA$FILENAME",
                    "col2": "METADATA$FILE_ROW_NUMBER",
                }
            }
        )
        == " INCLUDE_METADATA = (col1 = METADATA$FILENAME, col2 = METADATA$FILE_ROW_NUMBER) "
    )


# ---------------------------------------------------------------------------
# Regression tests for escaping special characters in SQL string literals.
#
# These cover four sinks that build single-quoted SQL string literals from
# user-provided values:
#   * get_comment_sql      (COMMENT clauses)
#   * collate_expression   (Column.collate)
#   * subfield_expression  (Column.__getitem__)
#   * flatten_expression   (DataFrame/Session.flatten PATH)
# All four route through the dedicated helper escape_quotes_and_backslashes,
# which escapes backslashes first (`\` -> `\\`) then single quotes (`'` -> `''`)
# so a value containing those characters does not terminate the literal early.
# Verified against live Snowflake: values round-trip exactly and produce valid
# SQL.
#
# The shared escape_single_quotes helper is intentionally LEFT UNCHANGED
# (quote-only) so that unrelated callers (e.g. the udf COMMENT ON path) are
# unaffected.
# ---------------------------------------------------------------------------


def test_escape_single_quotes_is_quote_only_and_unchanged():
    # This helper must remain quote-only so that unrelated call sites are not
    # affected. Backslashes are deliberately NOT escaped here.
    from snowflake.snowpark._internal.utils import escape_single_quotes

    assert escape_single_quotes("O'Brien") == r"O\'Brien"
    # backslash left untouched
    assert escape_single_quotes("a\\b") == "a\\b"
    assert escape_single_quotes("\\'") == r"\\'"


def test_escape_quotes_and_backslashes():
    from snowflake.snowpark._internal.utils import escape_quotes_and_backslashes

    # single quotes are doubled
    assert escape_quotes_and_backslashes("O'Brien") == "O''Brien"
    # lone backslash must be doubled so it cannot escape a following quote
    assert escape_quotes_and_backslashes("a\\b") == r"a\\b"
    # value with neither quote nor backslash is returned byte-identical
    assert escape_quotes_and_backslashes("plain text 123") == "plain text 123"
    # a backslash immediately followed by a quote previously became `\\'`
    # (decoding to a literal backslash followed by a quote that ends the literal
    # early); it must now become `\\''` (escaped backslash + doubled quote).
    assert escape_quotes_and_backslashes("\\'") == r"\\" + "''"
    # a value mixing both characters is fully escaped
    value = "a'b\\c (draft), v2 --"
    escaped = escape_quotes_and_backslashes(value)
    assert escaped == "a''b" + "\\\\" + "c (draft), v2 --"


def test_get_comment_sql_no_special_characters_unchanged():
    # A comment with no quote/backslash must produce byte-identical SQL to the
    # previous behavior.
    from snowflake.snowpark._internal.analyzer.analyzer_utils import get_comment_sql

    assert (
        get_comment_sql("A frosty winter wonderland with glistening snowflakes")
        == " COMMENT  = 'A frosty winter wonderland with glistening snowflakes'"
    )
    # empty / None comment yields nothing
    assert get_comment_sql(None) == ""
    assert get_comment_sql("") == ""


def test_get_comment_sql_escapes_special_characters():
    from snowflake.snowpark._internal.analyzer.analyzer_utils import get_comment_sql

    # apostrophes are escaped by doubling
    assert get_comment_sql("O'Brien's data") == " COMMENT  = 'O''Brien''s data'"
    # a comment containing a backslash followed by a quote is escaped so it
    # stays inside the literal
    sql = get_comment_sql("O'Brien\\notes (draft), v2 --")
    assert sql == " COMMENT  = 'O''Brien" + "\\\\" + "notes (draft), v2 --'"


def test_collate_expression_no_special_characters_unchanged():
    # Collation specs (quoted OR unquoted, no interior special chars) must
    # produce byte-identical SQL to the previous single_quote() behavior.
    from snowflake.snowpark._internal.analyzer.analyzer_utils import collate_expression

    assert collate_expression('"NAME"', "en_US") == "\"NAME\" COLLATE 'en_US'"
    # pre-quoted spec is still passed through (outer quotes stripped, re-wrapped)
    assert collate_expression('"NAME"', "'en_US'") == "\"NAME\" COLLATE 'en_US'"
    assert collate_expression('"NAME"', "en_US-ci") == "\"NAME\" COLLATE 'en_US-ci'"
    assert collate_expression('"NAME"', "en_US-trim") == "\"NAME\" COLLATE 'en_US-trim'"


def test_collate_expression_escapes_special_characters():
    from snowflake.snowpark._internal.analyzer.analyzer_utils import collate_expression

    # A pre-quoted spec whose interior contains a quote: the outer quotes are
    # stripped but the interior quote is escaped, so the value stays inside the
    # literal.
    spec = "'en'); notes --"
    out = collate_expression('"NAME"', spec)
    assert out.startswith('"NAME" COLLATE \'')
    assert out.endswith("'")
    # every interior single quote is escaped (doubled)
    inner = out[len('"NAME" COLLATE \'') : -1]
    assert "'" not in inner.replace("''", "")
    # a spec with quotes and parentheses is escaped
    spec2 = "en') = 'x' (note) --"
    out2 = collate_expression('"NAME"', spec2)
    assert out2 == "\"NAME\" COLLATE 'en'') = ''x'' (note) --'"


def test_subfield_expression_no_special_characters_unchanged():
    # A key with no quote/backslash must produce byte-identical SQL to before.
    from snowflake.snowpark._internal.analyzer.analyzer_utils import subfield_expression

    assert subfield_expression("col", "plainkey") == "col['plainkey']"
    # integer subfields are unaffected
    assert subfield_expression("col", 3) == "col[3]"


def test_subfield_expression_escapes_special_characters():
    from snowflake.snowpark._internal.analyzer.analyzer_utils import subfield_expression

    # key with an apostrophe is escaped (doubled)
    assert subfield_expression("col", "O'Brien") == "col['O''Brien']"
    # key mixing quotes, backslashes, parentheses, commas and trailing dashes is
    # escaped so it stays inside the bracket literal
    key = "a'b\\c (x), y --"
    out = subfield_expression("col", key)
    assert out.startswith("col['")
    assert out.endswith("']")
    inner = out[len("col['") : -len("']")]
    assert "'" not in inner.replace("\\\\", "").replace("''", "")


def test_escape_subfield_key_preserves_already_doubled_quotes():
    # Non-breaking contract: a key whose single quotes are already doubled (the
    # historically-documented way to pass a quote in a subfield key) is preserved
    # unchanged, so it is not double-escaped.
    from snowflake.snowpark._internal.utils import escape_subfield_key

    assert escape_subfield_key("date with '' and .") == "date with '' and ."
    assert escape_subfield_key("plainkey") == "plainkey"
    # a lone (unescaped) quote is fully escaped instead
    assert escape_subfield_key("date with ' and .") == "date with '' and ."
    # backslashes are always escaped so they are applied literally, even when the
    # quotes are already doubled
    assert escape_subfield_key("a\\b") == r"a\\b"
    assert escape_subfield_key("o''clock\\t") == r"o''clock\\t"


def test_subfield_expression_pre_doubled_quote_is_non_breaking():
    # Regression for the historical contract exercised by
    # tests/integ/scala/test_column_suite.py::test_subfield: a caller that
    # already doubled the quote must get byte-identical SQL to before this fix.
    from snowflake.snowpark._internal.analyzer.analyzer_utils import subfield_expression

    assert (
        subfield_expression("col", "date with '' and .") == "col['date with '' and .']"
    )
    # a raw (single) apostrophe now also works and lands on the same SQL literal
    assert (
        subfield_expression("col", "date with ' and .") == "col['date with '' and .']"
    )


def test_flatten_expression_no_special_characters_unchanged():
    # A path with no quote/backslash must produce byte-identical SQL to before.
    from snowflake.snowpark._internal.analyzer.analyzer_utils import flatten_expression

    out = flatten_expression("col", "request.headers", False, False, "BOTH")
    assert " PATH  => 'request.headers'," in out
    # None / empty path -> empty literal
    out_none = flatten_expression("col", None, False, False, "BOTH")
    assert " PATH  => ''," in out_none


def test_flatten_expression_escapes_special_characters():
    from snowflake.snowpark._internal.analyzer.analyzer_utils import flatten_expression

    # a path containing quotes/parentheses/commas/dashes is escaped so it stays
    # inside the PATH literal
    path = "a'b (x), y --"
    out = flatten_expression("col", path, False, False, "BOTH")
    assert " PATH  => 'a''b (x), y --'," in out


def test_copy_into_table_external_location():
    sql = copy_into_table(
        "t",
        "'s3://bucket/path/'",
        "CSV",
        {},
        {},
        None,
        storage_integration="my_int",
        credentials={"AWS_KEY_ID": "id", "AWS_SECRET_KEY": "secret"},
        encryption={"TYPE": "AWS_SSE_KMS", "KMS_KEY_ID": "k"},
    )
    sql = " ".join(sql.split())
    assert "FROM 's3://bucket/path/'" in sql
    assert "STORAGE_INTEGRATION = my_int" in sql
    assert "CREDENTIALS = (" in sql and "AWS_SECRET_KEY = 'secret'" in sql
    assert "ENCRYPTION = (" in sql and "KMS_KEY_ID = 'k'" in sql
    assert (
        sql.index("FROM") < sql.index("STORAGE_INTEGRATION") < sql.index("FILE_FORMAT")
    )


def test_mask_credentials_in_query():
    sql = "COPY INTO t FROM 's3://b' CREDENTIALS = ( AWS_SECRET_KEY = 'secret' ) FILE_FORMAT = (TYPE = CSV)"
    masked = mask_credentials_in_query(sql)
    assert "secret" not in masked
    assert "FILE_FORMAT" in masked
