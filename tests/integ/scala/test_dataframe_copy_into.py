#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import datetime
import json
from decimal import Decimal
from io import BytesIO
from textwrap import dedent

import pytest

from snowflake.snowpark import Row, Session
from snowflake.snowpark._internal.utils import TempObjectType, parse_table_name
from snowflake.snowpark.exceptions import (
    SnowparkDataframeException,
    SnowparkDataframeReaderException,
    SnowparkSQLException,
)
from snowflake.snowpark.functions import (
    bucket,
    builtin,
    col,
    get,
    lit,
    sql_expr,
    xmlget,
)
from snowflake.snowpark.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)
from tests.utils import (
    IS_IN_STORED_PROC,
    TestFiles,
    Utils,
    iceberg_supported,
)

test_file_csv = "testCSV.csv"
test_file2_csv = "test2CSV.csv"
test_file_csv_colon = "testCSVcolon.csv"
test_file_csv_quotes = "testCSVquotes.csv"
test_file_json = "testJson.json"
test_file_csv_special_format = "testCSVspecialFormat.csv"
test_file_json_special_format = "testJSONspecialFormat.json.gz"
test_file_avro = "test.avro"
test_file_parquet = "test.parquet"
test_file_all_data_types_parquet = "test_all_data_types.parquet"
test_file_with_special_characters_parquet = "test_file_with_special_characters.parquet"
test_file_orc = "test.orc"
test_file_xml = "test.xml"
test_broken_csv = "broken.csv"
test_file_csv_header = "testCSVheader.csv"

user_fields = [
    StructField("A", LongType()),
    StructField("B", StringType()),
    StructField("C", DoubleType()),
]
user_schema = StructType(user_fields)


def create_df_for_file_format(
    session: Session, file_format: str, file_location: str, infer_schema: bool = False
):
    df_reader = session.read
    if not infer_schema and file_format not in ("json", "xml"):
        df_reader.option("INFER_SCHEMA", False)
    if "json" == file_format:
        df = df_reader.json(file_location)
    elif "parquet" == file_format:
        df = df_reader.parquet(file_location)
    elif "avro" == file_format:
        df = df_reader.avro(file_location)
    elif "orc" == file_format:
        df = df_reader.orc(file_location)
    else:  # "xml" == file_format:
        df = df_reader.xml(file_location)
    return df


@pytest.fixture(scope="module")
def tmp_stage_name1(session, local_testing_mode):
    stage_name = Utils.random_stage_name()
    if not local_testing_mode:
        Utils.create_stage(session, stage_name)
    try:
        yield stage_name
    finally:
        if not local_testing_mode:
            Utils.drop_stage(session, stage_name)


@pytest.fixture(scope="module")
def tmp_stage_name2(session, local_testing_mode):
    stage_name = Utils.random_stage_name()
    if not local_testing_mode:
        Utils.create_stage(session, stage_name)
    try:
        yield stage_name
    finally:
        if not local_testing_mode:
            Utils.drop_stage(session, stage_name)


@pytest.fixture(scope="module")
def tmp_table_name(session):
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    session.create_dataframe(
        [],
        StructType(
            [
                StructField("a", IntegerType()),
                StructField("b", StringType()),
                StructField("c", DoubleType()),
            ]
        ),
    ).write.save_as_table(table_name)
    try:
        yield table_name
    finally:
        session.table(table_name).drop_table()


@pytest.fixture(scope="module", autouse=True)
def upload_files(session, tmp_stage_name1, tmp_stage_name2, resources_path):
    test_files = TestFiles(resources_path)
    Utils.upload_to_stage(
        session, "@" + tmp_stage_name1, test_files.test_file_csv, compress=False
    )
    Utils.upload_to_stage(
        session,
        "@" + tmp_stage_name1,
        test_files.test_file2_csv,
        compress=False,
    )
    Utils.upload_to_stage(
        session,
        "@" + tmp_stage_name1,
        test_files.test_file_csv_colon,
        compress=False,
    )
    Utils.upload_to_stage(
        session,
        "@" + tmp_stage_name1,
        test_files.test_file_csv_quotes,
        compress=False,
    )
    Utils.upload_to_stage(
        session,
        "@" + tmp_stage_name1,
        test_files.test_file_json,
        compress=False,
    )
    Utils.upload_to_stage(
        session,
        "@" + tmp_stage_name1,
        test_files.test_file_csv_special_format,
        compress=False,
    )
    Utils.upload_to_stage(
        session,
        "@" + tmp_stage_name1,
        test_files.test_file_json_special_format,
        compress=False,
    )
    Utils.upload_to_stage(
        session,
        "@" + tmp_stage_name1,
        test_files.test_file_avro,
        compress=False,
    )
    Utils.upload_to_stage(
        session,
        "@" + tmp_stage_name1,
        test_files.test_file_parquet,
        compress=False,
    )
    Utils.upload_to_stage(
        session,
        "@" + tmp_stage_name1,
        test_files.test_file_all_data_types_parquet,
        compress=False,
    )
    Utils.upload_to_stage(
        session,
        "@" + tmp_stage_name1,
        test_files.test_file_with_special_characters_parquet,
        compress=False,
    )
    Utils.upload_to_stage(
        session, "@" + tmp_stage_name1, test_files.test_file_orc, compress=False
    )
    Utils.upload_to_stage(
        session, "@" + tmp_stage_name1, test_files.test_file_csv_header, compress=False
    )
    Utils.upload_to_stage(
        session, "@" + tmp_stage_name1, test_files.test_file_xml, compress=False
    )
    Utils.upload_to_stage(
        session,
        "@" + tmp_stage_name1,
        test_files.test_broken_csv,
        compress=False,
    )
    Utils.upload_to_stage(
        session, "@" + tmp_stage_name2, test_files.test_file_csv, compress=False
    )


pytestmark = [
    pytest.mark.skipif(
        "config.getoption('local_testing_mode', default=False)",
        reason="SNOW-952138 DataFrame.copy_into_table is not supported in Local Testing",
    )
]


def test_copy_csv_basic(session, tmp_stage_name1, tmp_table_name):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    assert session.table(tmp_table_name).count() == 0
    df = session.read.schema(user_schema).csv(test_file_on_stage)
    df.copy_into_table(tmp_table_name)
    Utils.check_answer(
        session.table(tmp_table_name),
        [Row(1, "one", 1.2), Row(2, "two", 2.2)],
    )

    # run COPY again, the loaded files will be skipped by default
    df.copy_into_table(tmp_table_name)
    Utils.check_answer(
        session.table(tmp_table_name),
        [Row(1, "one", 1.2), Row(2, "two", 2.2)],
    )

    # Copy again with FORCE = TRUE, loaded file are NOT skipped.
    df.copy_into_table(tmp_table_name, force=True)
    Utils.check_answer(
        session.table(tmp_table_name),
        [
            Row(1, "one", 1.2),
            Row(2, "two", 2.2),
            Row(1, "one", 1.2),
            Row(2, "two", 2.2),
        ],
    )

    # test statement params
    df.copy_into_table(tmp_table_name, statement_params={"SF_PARTNER": "FAKE_PARTNER"})
    Utils.check_answer(
        session.table(tmp_table_name),
        [
            Row(1, "one", 1.2),
            Row(2, "two", 2.2),
            Row(1, "one", 1.2),
            Row(2, "two", 2.2),
        ],
    )


def test_copy_into_csv_iceberg(
    session, tmp_stage_name1, tmp_table_name, local_testing_mode
):
    if not iceberg_supported(session, local_testing_mode):
        pytest.skip("Test requires iceberg support.")
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    df = session.read.schema(user_schema).csv(test_file_on_stage)

    test_table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    df.copy_into_table(
        test_table_name,
        iceberg_config={
            "external_volume": "PYTHON_CONNECTOR_ICEBERG_EXVOL",
            "CATALOG": "SNOWFLAKE",
            "BASE_LOCATION": "snowpark_python_tests",
            "partition_by": ["b", bucket(10, "a"), "", "truncate(3, b)"],
        },
    )
    try:
        # Check that table is an iceberg table with correct properties set
        ddl = session._run_query(f"select get_ddl('table', '{test_table_name}')")
        assert (
            ddl[0][0]
            == f"create or replace ICEBERG TABLE {test_table_name} (\n\tA LONG,\n\tB STRING,\n\tC DOUBLE\n)\n PARTITION BY (B, BUCKET(10, A), TRUNCATE(3, B))\n EXTERNAL_VOLUME = 'PYTHON_CONNECTOR_ICEBERG_EXVOL'\n ICEBERG_VERSION = 2\n CATALOG = 'SNOWFLAKE'\n BASE_LOCATION = 'snowpark_python_tests/';"
        )
        # Check that a copy_into works on the newly created table.
        df.copy_into_table(test_table_name)
    finally:
        Utils.drop_table(session, test_table_name)


def test_copy_csv_create_table_if_not_exists(session, tmp_stage_name1):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    df = session.read.schema(user_schema).csv(test_file_on_stage)
    test_table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    df.copy_into_table(test_table_name)
    try:
        df2 = session.table(test_table_name)
        Utils.check_answer(df2, [Row(1, "one", 1.2), Row(2, "two", 2.2)])
        assert df2.schema.names == [f.name for f in user_fields]
    finally:
        Utils.drop_table(session, test_table_name)


def test_save_as_table_not_affect_copy_into(session, tmp_stage_name1):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "c1 Int, c2 String, c3 Double")
    try:
        assert session.table(table_name).count() == 0
        df = session.read.schema(user_schema).csv(test_file_on_stage)
        df.copy_into_table(table_name)
        Utils.check_answer(
            session.table(table_name), [Row(1, "one", 1.2), Row(2, "two", 2.2)]
        )

        # Write data with save_as_table(), loaded file are NOT skipped.
        df.write.save_as_table(table_name, mode="append")
        Utils.check_answer(
            session.table(table_name).collect(),
            [
                Row(1, "one", 1.2),
                Row(2, "two", 2.2),
                Row(1, "one", 1.2),
                Row(2, "two", 2.2),
            ],
        )

        # Write data with save_as_table() again, loaded file are NOT skipped.
        df.write.save_as_table(table_name, mode="append")
        Utils.check_answer(
            session.table(table_name),
            [
                Row(1, "one", 1.2),
                Row(2, "two", 2.2),
                Row(1, "one", 1.2),
                Row(2, "two", 2.2),
                Row(1, "one", 1.2),
                Row(2, "two", 2.2),
            ],
        )
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.parametrize(
    "trans_columns", [([col("$1"), col("$2"), col("$3")]), (["$1", "$2", "$3"])]
)
def test_copy_csv_transformation(session, tmp_stage_name1, trans_columns):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "c1 String, c2 String, c3 String")
    try:
        assert session.table(table_name).count() == 0
        df = session.read.schema(user_schema).csv(test_file_on_stage)
        # copy data with $1, $2, $3
        df.copy_into_table(table_name, transformations=trans_columns)
        Utils.check_answer(
            session.table(table_name), [Row("1", "one", "1.2"), Row("2", "two", "2.2")]
        )
        # Copy data in order of $3, $2, $1 with FORCE = TRUE
        df.copy_into_table(
            table_name,
            transformations=trans_columns[::-1],
            force=True,
        )
        Utils.check_answer(
            session.table(table_name),
            [
                Row("1", "one", "1.2"),
                Row("1.2", "one", "1"),
                Row("2", "two", "2.2"),
                Row("2.2", "two", "2"),
            ],
            sort=True,
        )
        # Copy data in order of $2, $3, $1 with FORCE = TRUE and skip_header = 1
        df.copy_into_table(
            table_name,
            transformations=[trans_columns[1], trans_columns[2], trans_columns[0]],
            format_type_options={"SKIP_HEADER": 1},
            force=True,
        )
        Utils.check_answer(
            session.table(table_name),
            [
                Row("1", "one", "1.2"),
                Row("1.2", "one", "1"),
                Row("2", "two", "2.2"),
                Row("2.2", "two", "2"),
                Row("two", "2.2", "2"),
            ],
            sort=True,
        )
    finally:
        Utils.drop_table(session, table_name)


def test_copy_csv_negative(session, tmp_stage_name1, tmp_table_name):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    df = session.read.schema(user_schema).csv(test_file_on_stage)
    # case 1: copy into a non-existing table with transformation but doesn't match the provided schema
    with pytest.raises(SnowparkDataframeReaderException) as exec_info:
        table_name_not_exist = Utils.random_name_for_temp_object(TempObjectType.TABLE)
        df.copy_into_table(
            table_name_not_exist, transformations=[col("$1").as_("c1_alias")]
        )
    assert (
        f"Cannot create the target table {table_name_not_exist} because Snowpark cannot determine the column names to use. You should create the table before calling copy_into_table()"
        in str(exec_info)
    )

    # case 2: copy into an existing table table with unmatched transformations
    with pytest.raises(SnowparkSQLException) as exec_info:
        df.copy_into_table(tmp_table_name, transformations=[col("$s1").as_("c1_alias")])
    assert "Insert value list does not match column list expecting 3 but got 1" in str(
        exec_info.value
    )


def test_copy_csv_copy_transformation_with_column_names(session, tmp_stage_name1):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"

    # create target table
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "c1 String, c2 String, c3 String")
    try:
        assert session.table(table_name).count() == 0
        df = session.read.schema(user_schema).csv(test_file_on_stage)
        df.copy_into_table(
            table_name,
            target_columns=["c1", "c2"],
            transformations=[col("$1"), col("$2")],
        )
        Utils.check_answer(
            session.table(table_name).sort(["c1", "c2", "c3"]),
            [Row("1", "one", None), Row("2", "two", None)],
        )

        # Copy data in order of $3, $2 to column c3 and c2 with FORCE = TRUE
        df.copy_into_table(
            table_name,
            target_columns=["c3", "c2"],
            transformations=[col("$3"), col("$2")],
            force=True,
        )
        Utils.check_answer(
            session.table(table_name).sort(["c1", "c2", "c3"]),
            [
                Row(None, "one", "1.2"),
                Row(None, "two", "2.2"),
                Row("1", "one", None),
                Row("2", "two", None),
            ],
        )

        #     // Copy data $1 to column c3 with FORCE = TRUE and skip_header = 1
        df.copy_into_table(
            table_name,
            target_columns=["c3"],
            transformations=[col("$1")],
            force=True,
            format_type_options={"skip_header": 1},
        )
        Utils.check_answer(
            session.table(table_name).sort(["c1", "c2", "c3"]),
            [
                Row(None, None, "2"),
                Row(None, "one", "1.2"),
                Row(None, "two", "2.2"),
                Row("1", "one", None),
                Row("2", "two", None),
            ],
        )
    finally:
        Utils.drop_table(session, table_name)


def test_copy_csv_copy_into_columns_without_transformation(session, tmp_stage_name1):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"

    # create target table
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(
        session, table_name, "c1 String, c2 String, c3 String, c4 String"
    )
    try:
        assert session.table(table_name).count() == 0
        df = session.read.schema(user_schema).csv(test_file_on_stage)
        # copy data to column c1, c2, c3
        df.copy_into_table(table_name, target_columns=["c1", "c2", "c3"])
        Utils.check_answer(
            session.table(table_name),
            [Row("1", "one", "1.2", None), Row("2", "two", "2.2", None)],
        )

        # more target table columns than CSV data columns
        df.copy_into_table(
            table_name, target_columns=["c1", "c2", "c3", "c4"], force=True
        )
        Utils.check_answer(
            session.table(table_name),
            [
                Row("1", "one", "1.2", None),
                Row("2", "two", "2.2", None),
                Row("1", "one", "1.2", None),
                Row("2", "two", "2.2", None),
            ],
        )
    finally:
        Utils.drop_table(session, table_name)


def test_copy_json_write_with_column_names(session, tmp_stage_name1):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_json}"
    df = session.read.json(test_file_on_stage)

    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "c1 String, c2 Variant, c3 String")
    try:
        df.copy_into_table(
            table_name,
            target_columns=["c1", "c2"],
            transformations=[sql_expr("$1:color"), sql_expr("$1:fruit")],
        )
        Utils.check_answer(session.table(table_name), [Row("Red", '"Apple"', None)])
    finally:
        Utils.drop_table(session, table_name)


special_format_schema = StructType(
    [
        StructField("ID", IntegerType()),
        StructField("USERNAME", StringType()),
        StructField("FIRSTNAME", StringType()),
        StructField("LASTNAME", StringType()),
    ]
)


def test_csv_read_format_name(session, tmp_stage_name1):
    temp_file_fmt_name = Utils.random_name_for_temp_object(TempObjectType.FILE_FORMAT)
    session.sql(
        f"create temporary file format {temp_file_fmt_name} type = csv skip_header=1 "
        "null_if = ('none','NA');"
    ).collect()
    df = (
        session.read.schema(special_format_schema)
        .option("format_name", temp_file_fmt_name)
        .csv(
            f"@{tmp_stage_name1}/{test_file_csv_special_format}",
        )
        .sort("ID")
        .collect()
    )

    Utils.check_answer(
        df,
        [
            Row(0, "admin", None, None),
            Row(1, "test_user", "test", "user"),
        ],
    )


def test_copy_into_csv_format_name(session, tmp_stage_name1):
    temp_table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    file_fmt_name = Utils.random_name_for_temp_object(TempObjectType.FILE_FORMAT)
    session.sql(
        dedent(
            f"""create temporary table {temp_table_name}
                (ID number not null, username varchar, firstname varchar, lastname varchar);
            """
        )
    ).collect()
    session.sql(
        f"create temporary file format {file_fmt_name} type = csv skip_header=1 "
        "null_if = 'none';"
    ).collect()
    session.read.option("format_name", file_fmt_name).schema(
        StructType(
            [
                StructField("ID", IntegerType()),
                StructField("USERNAME", StringType()),
                StructField("FIRSTNAME", StringType()),
                StructField("LASTNAME", StringType()),
            ]
        )
    ).csv(f"@{tmp_stage_name1}/{test_file_csv_special_format}",).copy_into_table(
        temp_table_name
    )

    Utils.check_answer(
        session.table(temp_table_name).sort("ID"),
        [
            Row(0, "admin", None, None),
            Row(1, "test_user", "test", "user"),
        ],
    )


def test_json_read_format_name(session, tmp_stage_name1):
    file_fmt_name = Utils.random_name_for_temp_object(TempObjectType.FILE_FORMAT)
    session.sql(
        f"create temporary file format {file_fmt_name} type = json compression=gzip;"
    ).collect()
    sf_df = session.read.option("format_name", file_fmt_name).json(
        f"@{tmp_stage_name1}/{test_file_json_special_format}",
    )

    assert any(
        "CREATE SCOPED TEMPORARY FILE  FORMAT" in q
        and "TYPE = 'json' NULL_IF = '' COMPRESSION = 'gzip'" in q
        for q in sf_df.queries["queries"]
    )

    df = sf_df.collect()

    assert json.loads(df[0][0]) == [
        {
            "id": 10,
            "log": "user xyz logged in",
            "ts": "20:57:01.123456789",
        },
    ]


def test_copy_into_json_format_name(session, tmp_stage_name1):
    file_fmt_name = Utils.random_name_for_temp_object(TempObjectType.FILE_FORMAT)
    temp_table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    session.sql(f"create temporary table {temp_table_name} (src variant);").collect()
    session.sql(
        f"create temporary file format {file_fmt_name} type = json compression=gzip;"
    ).collect()
    session.read.option("format_name", file_fmt_name).json(
        f"@{tmp_stage_name1}/{test_file_json_special_format}",
    ).copy_into_table(temp_table_name)

    assert json.loads(session.table(temp_table_name).collect()[0][0]) == [
        {
            "id": 10,
            "log": "user xyz logged in",
            "ts": "20:57:01.123456789",
        },
    ]


def test_copy_json_negative_test_with_column_names(session, tmp_stage_name1):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_json}"
    df = session.read.json(test_file_on_stage)

    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "c1 String, c2 Variant, c3 String")
    try:
        with pytest.raises(SnowparkSQLException) as exec_info:
            df.copy_into_table(table_name, target_columns=["c1", "c2"])
        assert (
            "JSON file format can produce one and only one column of type"
            in exec_info.value.message
        )
    finally:
        Utils.drop_table(session, table_name)


def test_copy_csv_negative_test_with_column_names(session, tmp_stage_name1):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "c1 String, c2 Variant, c3 String")
    try:
        df = session.read.schema(user_schema).csv(test_file_on_stage)
        # case 1: the number of column names does not match the number of transformations
        # table has 3 column, transformation has 2 columns, column name has 1
        with pytest.raises(ValueError) as exec_info:
            df.copy_into_table(
                table_name,
                target_columns=["c1"],
                transformations=[col("$1"), col("$2")],
            )
        assert (
            "Number of column names provided to copy into does not match the number of transformations provided. Number of column names: 1, number of transformations: 2"
            in str(exec_info)
        )

        # case 2: column names contains unknown columns
        with pytest.raises(SnowparkSQLException) as exec_info:
            df.copy_into_table(
                table_name,
                target_columns=["c1", "c2", "c3", "c4"],
                transformations=[col("$1"), col("$2"), col("$3"), col("$4")],
            )
        assert "invalid identifier 'C4'" in str(exec_info.value)
    finally:
        Utils.drop_table(session, table_name)


def test_transormation_as_clause_no_effect(session, tmp_stage_name1):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "c1 String, c2 String")
    try:
        df = session.read.schema(user_schema).csv(test_file_on_stage)
        df.copy_into_table(
            table_name, transformations=[col("$1").as_("aaa"), col("$2").as_("bbb")]
        )
        Utils.check_answer(
            session.table(table_name), [Row("1", "one"), Row("2", "two")]
        )
    finally:
        Utils.drop_table(session, table_name)


def test_copy_with_wrong_dataframe(session):
    with pytest.raises(SnowparkDataframeException) as exec_info:
        session.table("a_table_name").copy_into_table("a_table_name")
    assert (
        "To copy into a table, the DataFrame must be created from a DataFrameReader and specify a file path."
        in str(exec_info)
    )


@pytest.mark.parametrize(
    "file_format, file_name, assert_data, infer_schema",
    [
        (
            "json",
            test_file_json,
            [Row('{\n  "color": "Red",\n  "fruit": "Apple",\n  "size": "Large"\n}')],
            False,
        ),
        (
            "parquet",
            test_file_parquet,
            [
                Row('{\n  "num": 1,\n  "str": "str1"\n}'),
                Row('{\n  "num": 2,\n  "str": "str2"\n}'),
            ],
            True,
        ),
        (
            "parquet",
            test_file_parquet,
            [
                Row('{\n  "num": 1,\n  "str": "str1"\n}'),
                Row('{\n  "num": 2,\n  "str": "str2"\n}'),
            ],
            False,
        ),
        (
            "avro",
            test_file_avro,
            [
                Row('{\n  "num": 1,\n  "str": "str1"\n}'),
                Row('{\n  "num": 2,\n  "str": "str2"\n}'),
            ],
            True,
        ),
        (
            "avro",
            test_file_avro,
            [
                Row('{\n  "num": 1,\n  "str": "str1"\n}'),
                Row('{\n  "num": 2,\n  "str": "str2"\n}'),
            ],
            False,
        ),
        (
            "orc",
            test_file_orc,
            [
                Row('{\n  "num": 1,\n  "str": "str1"\n}'),
                Row('{\n  "num": 2,\n  "str": "str2"\n}'),
            ],
            True,
        ),
        (
            "orc",
            test_file_orc,
            [
                Row('{\n  "num": 1,\n  "str": "str1"\n}'),
                Row('{\n  "num": 2,\n  "str": "str2"\n}'),
            ],
            False,
        ),
        (
            "xml",
            test_file_xml,
            [
                Row("<test>\n  <num>1</num>\n  <str>str1</str>\n</test>"),
                Row("<test>\n  <num>2</num>\n  <str>str2</str>\n</test>"),
            ],
            False,
        ),
    ],
)
def test_copy_non_csv_basic(
    session, tmp_stage_name1, file_format, file_name, assert_data, infer_schema
):
    test_file_on_stage = f"@{tmp_stage_name1}/{file_name}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "c1 Variant")
    try:
        df = create_df_for_file_format(
            session, file_format, test_file_on_stage, infer_schema
        )
        #  copy file in table
        df.copy_into_table(table_name, transformations=[col("$1").as_("A")])
        Utils.check_answer(session.table(table_name), assert_data)
        # Copy again. Loaded file is skipped.
        df.copy_into_table(table_name, transformations=[col("$1").as_("A")])
        Utils.check_answer(session.table(table_name), assert_data)

        # Copy again with force
        df.copy_into_table(table_name, transformations=[col("$1").as_("A")], force=True)
        Utils.check_answer(session.table(table_name), assert_data * 2)
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.skipif(
    IS_IN_STORED_PROC,
    reason="SNOW-645154 Need to enable ENABLE_SCHEMA_DETECTION_COLUMN_ORDER",
)
@pytest.mark.parametrize(
    "file_format, file_name, schema, transformations, assert_data, infer_schema",
    [
        (
            "json",
            test_file_json,
            "c1 String, c2 Variant, c3 String",
            [
                sql_expr("$1:color").as_("color"),
                sql_expr("$1:fruit").as_("fruit"),
                sql_expr("$1:size").as_("size"),
            ],
            [Row("Red", '"Apple"', "Large")],
            False,
        ),
        (
            "parquet",
            test_file_parquet,
            "NUM Bigint, STR variant, str_length bigint",
            [
                sql_expr("$1:num").cast(IntegerType()).as_("num"),
                sql_expr("$1:str").as_("str"),
                builtin("length")(sql_expr("$1:str")).as_("str_length"),
            ],
            [Row(1, '"str1"', 4), Row(2, '"str2"', 4)],
            True,
        ),
        (
            "parquet",
            test_file_parquet,
            "NUM Bigint, STR variant, str_length bigint",
            [
                sql_expr("$1:num").cast(IntegerType()).as_("num"),
                sql_expr("$1:str").as_("str"),
                builtin("length")(sql_expr("$1:str")).as_("str_length"),
            ],
            [Row(1, '"str1"', 4), Row(2, '"str2"', 4)],
            False,
        ),
        (
            "avro",
            test_file_avro,
            "NUM Bigint, STR variant, str_length bigint",
            [
                sql_expr("$1:num").cast(IntegerType()).as_("num"),
                sql_expr("$1:str").as_("str"),
                builtin("length")(sql_expr("$1:str")).as_("str_length"),
            ],
            [Row(1, '"str1"', 4), Row(2, '"str2"', 4)],
            True,
        ),
        (
            "avro",
            test_file_avro,
            "NUM Bigint, STR variant, str_length bigint",
            [
                sql_expr("$1:num").cast(IntegerType()).as_("num"),
                sql_expr("$1:str").as_("str"),
                builtin("length")(sql_expr("$1:str")).as_("str_length"),
            ],
            [Row(1, '"str1"', 4), Row(2, '"str2"', 4)],
            False,
        ),
        (
            "orc",
            test_file_orc,
            "NUM Bigint, STR variant, str_length bigint",
            [
                sql_expr("$1:num").cast(IntegerType()).as_("num"),
                sql_expr("$1:str").as_("str"),
                builtin("length")(sql_expr("$1:str")).as_("str_length"),
            ],
            [Row(1, '"str1"', 4), Row(2, '"str2"', 4)],
            True,
        ),
        (
            "orc",
            test_file_orc,
            "NUM Bigint, STR variant, str_length bigint",
            [
                sql_expr("$1:num").cast(IntegerType()).as_("num"),
                sql_expr("$1:str").as_("str"),
                builtin("length")(sql_expr("$1:str")).as_("str_length"),
            ],
            [Row(1, '"str1"', 4), Row(2, '"str2"', 4)],
            False,
        ),
        (
            "xml",
            test_file_xml,
            "NUM Bigint, STR variant, str_length bigint",
            [
                get(xmlget(col("$1"), lit("num"), lit(0)), lit("$"))
                .cast(IntegerType())
                .as_("num"),
                get(xmlget(col("$1"), lit("str"), lit(0)), lit("$")).as_("str"),
                builtin("length")(
                    get(xmlget(col("$1"), lit("str"), lit(0)), lit("$"))
                ).as_("str_length"),
            ],
            [Row(1, '"str1"', 4), Row(2, '"str2"', 4)],
            False,
        ),
    ],
)
def test_copy_non_csv_transformation(
    session,
    tmp_stage_name1,
    file_format,
    file_name,
    schema,
    transformations,
    assert_data,
    infer_schema,
):
    test_file_on_stage = f"@{tmp_stage_name1}/{file_name}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, schema)
    try:
        df = create_df_for_file_format(
            session, file_format, test_file_on_stage, infer_schema
        )
        df.copy_into_table(table_name, transformations=transformations)
        Utils.check_answer(session.table(table_name), assert_data)

        df.copy_into_table(
            table_name,
            transformations=[
                transformations[2],
                transformations[1],
                transformations[0],
            ],
            force=True,
        )

        Utils.check_answer(
            session.table(table_name),
            [*assert_data, *[Row(data[2], data[1], data[0]) for data in assert_data]],
        )
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.skipif(
    IS_IN_STORED_PROC,
    reason="SNOW-645154 Need to enable ENABLE_SCHEMA_DETECTION_COLUMN_ORDER",
)
@pytest.mark.parametrize(
    "file_format, file_name, assert_data",
    [
        (
            "parquet",
            test_file_parquet,
            [Row("str1", 1), Row("str2", 2)],
        ),
        (
            "parquet",
            test_file_all_data_types_parquet,
            [
                Row(
                    N=Decimal("10.123456"),
                    F=1.2,
                    I=1,
                    S="string",
                    C="a",
                    D=datetime.date(2022, 4, 1),
                    T=datetime.time(11, 11, 11),
                    TS_NTZ=datetime.datetime(
                        2022, 4, 1, 11, 11, 11, tzinfo=datetime.timezone.utc
                    )
                    .astimezone()
                    .replace(tzinfo=None),
                    TS=datetime.datetime(
                        2022, 4, 1, 11, 11, 11, tzinfo=datetime.timezone.utc
                    )
                    .astimezone()
                    .replace(tzinfo=None),
                    V='{"key":"value"}',
                )
            ],
        ),
        (
            "parquet",
            test_file_with_special_characters_parquet,
            [
                Row(
                    "mstephenson@fernandez.com",
                    "835 Frank Tunnel\nWrightmouth, MI 82180-9605",
                    "Violet",
                    34.49726772511229,
                    12.655651149166752,
                    39.57766801952616,
                    4.082620632952961,
                    587.9510539684005,
                ),
                Row(
                    "hduke@hotmail.com",
                    "4547 Archer Common\nDiazchester, CA 06566-8576",
                    "DarkGreen",
                    31.92627202636016,
                    11.109460728682564,
                    37.268958868297744,
                    2.66403418213262,
                    392.2049334443264,
                ),
                Row(
                    "pallen@yahoo.com",
                    "24645 Valerie Unions Suite 582\nCobbborough, DC 99414-7564",
                    "Bisque",
                    33.000914755642675,
                    11.330278057777512,
                    37.11059744212085,
                    4.104543202376424,
                    487.54750486747207,
                ),
                Row(
                    "riverarebecca@gmail.com",
                    "1414 David Throughway\nPort Jason, OH 22070-1220",
                    "SaddleBrown",
                    34.30555662975554,
                    13.717513665142508,
                    36.72128267790313,
                    3.120178782748092,
                    581.8523440352178,
                ),
                Row(
                    "mstephens@davidson-herman.com",
                    "14023 Rodriguez Passage\nPort Jacobville, PR 37242-1057",
                    "MediumAquaMarine",
                    33.33067252364639,
                    12.795188551078114,
                    37.53665330059473,
                    4.446308318351435,
                    599.4060920457634,
                ),
            ],
        ),
        (
            "avro",
            test_file_avro,
            [Row("str1", 1), Row("str2", 2)],
        ),
        (
            "orc",
            test_file_orc,
            [Row("str1", 1), Row("str2", 2)],
        ),
    ],
)
def test_copy_non_csv_auto_transformation(
    session,
    tmp_stage_name1,
    file_format,
    file_name,
    assert_data,
):
    test_file_on_stage = f"@{tmp_stage_name1}/{file_name}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    try:
        df = create_df_for_file_format(session, file_format, test_file_on_stage, True)
        df.copy_into_table(table_name)
        Utils.check_answer(session.table(table_name).limit(5), assert_data)
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.parametrize(
    "file_format, file_name, infer_schema",
    [
        ("json", test_file_json, False),
        ("parquet", test_file_parquet, True),
        ("parquet", test_file_parquet, False),
        ("avro", test_file_avro, True),
        ("avro", test_file_avro, False),
        ("orc", test_file_orc, True),
        ("orc", test_file_orc, False),
        ("xml", test_file_xml, False),
    ],
)
def test_copy_non_csv_negative_test(
    session, tmp_stage_name1, file_format, file_name, infer_schema
):
    test_file_on_stage = f"@{tmp_stage_name1}/{file_name}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    df = create_df_for_file_format(
        session, file_format, test_file_on_stage, infer_schema
    )
    # For parquet, avro, and orc, this now works
    if file_format in ("json", "xml") or not infer_schema:
        with pytest.raises(SnowparkDataframeReaderException) as exec_info:
            df.copy_into_table(table_name)
        assert (
            f"Cannot create the target table {table_name} because Snowpark cannot determine the column names to use. You should create the table before calling copy_into_table()"
            in str(exec_info)
        )

    with pytest.raises(SnowparkDataframeReaderException) as exec_info:
        df.copy_into_table(table_name, transformations=[col("$1").as_("A")])
    assert (
        f"Cannot create the target table {table_name} because Snowpark cannot determine the column names to use. You should create the table before calling copy_into_table()"
        in str(exec_info)
    )

    Utils.create_table(session, table_name, "c1 String")
    try:
        with pytest.raises(SnowparkSQLException) as exec_info:
            df.copy_into_table(
                table_name, transformations=[col("$1").as_("c1"), col("$2").as_("c2")]
            )
        assert (
            "Insert value list does not match column list expecting 1 but got 2"
            in str(exec_info.value)
        )
    finally:
        Utils.drop_table(session, table_name)


def test_copy_into_with_validation_mode(session, tmp_stage_name1, tmp_table_name):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    df = session.read.schema(user_schema).csv(test_file_on_stage)
    rows = df.copy_into_table(tmp_table_name, validation_mode="RETURN_2_ROWS")
    assert rows == [Row(1, "one", 1.2), Row(2, "two", 2.2)]


@pytest.mark.parametrize(
    "pattern, result",
    [
        (r".*estCSV\.csv", [Row(1, "one", 1.2), Row(2, "two", 2.2)]),
        (r".*asdf\.csv", []),  # no files match
    ],
)
def test_copy_into_with_pattern(
    session, tmp_stage_name1, tmp_table_name, pattern, result
):
    test_file_on_stage = f"@{tmp_stage_name1}/"
    df = session.read.schema(user_schema).csv(test_file_on_stage)
    rows = df.copy_into_table(
        tmp_table_name, pattern=pattern, validation_mode="RETURN_2_ROWS"
    )
    assert rows == result


def test_copy_into_with_files(session, tmp_stage_name1, tmp_table_name):
    test_file_on_stage = f"@{tmp_stage_name1}/"
    df = session.read.schema(user_schema).csv(test_file_on_stage)
    rows = df.copy_into_table(
        tmp_table_name, files=["testCSV.csv"], validation_mode="RETURN_2_ROWS"
    )
    assert rows == [Row(1, "one", 1.2), Row(2, "two", 2.2)]


def test_copy_into_with_files_no_match(session, tmp_stage_name1, tmp_table_name):
    test_file_on_stage = f"@{tmp_stage_name1}/"
    df = session.read.schema(user_schema).csv(test_file_on_stage)
    rows = df.copy_into_table(
        tmp_table_name, files=["asdf.csv"], validation_mode="RETURN_ERRORS"
    )
    assert (
        "The file might not exist." in rows[0]["ERROR"]
        and rows[0]["FILE"] == "asdf.csv"
    )


# This is not in scala test, but we should cover it
def test_copy_into_new_table_no_commit(session, tmp_stage_name1):
    test_file_on_stage = f"@{tmp_stage_name1}/"
    new_table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)

    try:
        session.sql("begin").collect()
        df = session.read.schema(user_schema).csv(test_file_on_stage)
        assert Utils.is_active_transaction(session)
        df.copy_into_table(
            new_table_name, files=["testCSV.csv"], validation_mode="RETURN_2_ROWS"
        )
        assert Utils.is_active_transaction(session)

        session.sql("commit").collect()
        assert not Utils.is_active_transaction(session)
    finally:
        Utils.drop_table(session, new_table_name)


@pytest.mark.parametrize(
    "trans_columns", [([col("$1"), col("$2"), col("$3")]), (["$1", "$2", "$3"])]
)
def test_copy_into_table_csv_using_options(session, trans_columns, tmp_stage_name1):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "c1 String, c2 String, c3 String")
    try:
        assert session.table(table_name).count() == 0
        df = session.read.schema(user_schema)
        # copy data with $1, $2, $3
        df.csv(test_file_on_stage).copy_into_table(
            table_name, transformations=trans_columns
        )
        Utils.check_answer(
            session.table(table_name),
            [Row("1", "one", "1.2"), Row("2", "two", "2.2")],
            sort=True,
        )
        # Copy data in order of $3, $2, $1 with FORCE = TRUE
        df.option("transformations", trans_columns[::-1]).option("force", True).csv(
            test_file_on_stage
        ).copy_into_table(
            table_name,
        )
        Utils.check_answer(
            session.table(table_name),
            [
                Row("1", "one", "1.2"),
                Row("1.2", "one", "1"),
                Row("2", "two", "2.2"),
                Row("2.2", "two", "2"),
            ],
            sort=True,
        )
        # Copy data in order of $2, $3, $1 with FORCE = TRUE and skip_header = 1
        df.option(
            "transformations", [trans_columns[1], trans_columns[2], trans_columns[0]]
        ).option("force", True).option("skip_header", 1).csv(
            test_file_on_stage
        ).copy_into_table(
            table_name,
        )
        Utils.check_answer(
            session.table(table_name),
            [
                Row("1", "one", "1.2"),
                Row("1.2", "one", "1"),
                Row("2", "two", "2.2"),
                Row("2.2", "two", "2"),
                Row("two", "2.2", "2"),
            ],
            sort=True,
        )
    finally:
        Utils.drop_table(session, table_name)


def test_copy_into_table_non_csv_using_options(session, tmp_stage_name1):
    file_name = test_file_json
    test_file_on_stage = f"@{tmp_stage_name1}/{file_name}"
    assert_data = [
        Row('{\n  "color": "Red",\n  "fruit": "Apple",\n  "size": "Large"\n}')
    ]
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "c1 Variant")
    try:
        reader = session.read.option("transformations", [col("$1").as_("A")]).json(
            test_file_on_stage
        )
        #  copy file in table
        reader.copy_into_table(table_name)
        Utils.check_answer(session.table(table_name), assert_data)
        # Copy again. Loaded file is skipped.
        reader = session.read.option("transformations", [col("$1").as_("A")]).json(
            test_file_on_stage
        )
        reader.copy_into_table(table_name, transformations=[col("$1").as_("A")])
        Utils.check_answer(session.table(table_name), assert_data)

        # Copy again with force
        reader = (
            session.read.option("transformations", [col("$1").as_("A")])
            .option("force", True)
            .json(test_file_on_stage)
        )
        reader.copy_into_table(
            table_name, transformations=[col("$1").as_("A")], force=True
        )
        Utils.check_answer(session.table(table_name), assert_data * 2)
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.skipif(
    IS_IN_STORED_PROC,
    reason="use schema is not allowed in stored proc (owner mode)",
)
def test_copy_into_table_names(session, db_parameters, tmp_stage_name1):
    database = session.get_current_database().replace('"', "")
    current_schema = session.get_current_schema().replace('"', "")
    schema = f"schema_{Utils.random_alphanumeric_str(10)}"
    double_quoted_schema = f'"{schema}.{schema}"'
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"

    def create_and_append_check_answer(table_name_input):
        parsed_table_name_array = (
            parse_table_name(table_name_input)
            if isinstance(table_name_input, str)
            else table_name_input
        )
        full_table_name_str = (
            ".".join(table_name_input)
            if not isinstance(table_name_input, str)
            else table_name_input
        )
        try:
            assert session._table_exists(parsed_table_name_array) is False
            Utils.create_table(
                session, full_table_name_str, "a Int, b String, c Double"
            )
            assert session._table_exists(parsed_table_name_array) is True
            assert session.table(full_table_name_str).count() == 0

            df = session.read.schema(user_schema).csv(test_file_on_stage)
            df.copy_into_table(table_name_input)
            Utils.check_answer(
                session.table(table_name_input),
                [Row(1, "one", 1.2), Row(2, "two", 2.2)],
            )
        finally:
            session._run_query(f"drop table if exists {full_table_name_str}")

    try:
        Utils.create_schema(session, schema)
        Utils.create_schema(session, double_quoted_schema)
        session._run_query(f"use schema {current_schema}")
        # basic scenario
        table_name = f"{Utils.random_table_name()}"
        create_and_append_check_answer(table_name)

        # schema.table
        create_and_append_check_answer(f"{schema}.{Utils.random_table_name()}")

        # database.schema.table
        create_and_append_check_answer(
            f"{database}.{schema}.{Utils.random_table_name()}"
        )

        # database..table
        create_and_append_check_answer(f"{database}..{Utils.random_table_name()}")

        # table name containing dot (.)
        table_name = f'"{Utils.random_table_name()}.{Utils.random_table_name()}"'
        create_and_append_check_answer(table_name)

        # table name containing quotes
        table_name = f'"""{Utils.random_table_name()}"""'
        create_and_append_check_answer(table_name)

        # table name containing quotes and dot
        table_name = f'"""{Utils.random_table_name()}...{Utils.random_table_name()}"""'
        create_and_append_check_answer(table_name)

        # quoted schema and quoted table

        # "schema"."table"
        table_name = f'"{Utils.random_table_name()}.{Utils.random_table_name()}"'
        full_table_name = f"{double_quoted_schema}.{table_name}"
        create_and_append_check_answer(full_table_name)

        # db."schema"."table"
        table_name = f'"{Utils.random_table_name()}.{Utils.random_table_name()}"'
        full_table_name = f"{database}.{double_quoted_schema}.{table_name}"
        create_and_append_check_answer(full_table_name)

        # db.."table"
        table_name = f'"{Utils.random_table_name()}.{Utils.random_table_name()}"'
        full_table_name = f"{database}..{table_name}"
        create_and_append_check_answer(full_table_name)

        # schema + table name containing dots and quotes
        table_name = f'"""{Utils.random_table_name()}...{Utils.random_table_name()}"""'
        full_table_name = f"{schema}.{table_name}"
        create_and_append_check_answer(full_table_name)

        # test list of input table name
        # table
        create_and_append_check_answer([f"{Utils.random_table_name()}"])

        # schema table
        create_and_append_check_answer([schema, f"{Utils.random_table_name()}"])

        # database schema table
        create_and_append_check_answer(
            [database, schema, f"{Utils.random_table_name()}"]
        )

        # database schema table
        create_and_append_check_answer([database, "", f"{Utils.random_table_name()}"])

        # quoted table
        create_and_append_check_answer(
            [f'"{Utils.random_table_name()}.{Utils.random_table_name()}"']
        )

        # quoted schema and quoted table
        create_and_append_check_answer(
            [
                f"{double_quoted_schema}",
                f'"{Utils.random_table_name()}.{Utils.random_table_name()}"',
            ]
        )

        # db, quoted schema and quoted table
        create_and_append_check_answer(
            [
                database,
                f"{double_quoted_schema}",
                f'"{Utils.random_table_name()}.{Utils.random_table_name()}"',
            ]
        )

        # db, missing schema, quoted table
        create_and_append_check_answer(
            [database, "", f'"{Utils.random_table_name()}.{Utils.random_table_name()}"']
        )

        # db, missing schema, quoted table with escaping quotes
        create_and_append_check_answer(
            [
                database,
                "",
                f'"""{Utils.random_table_name()}.{Utils.random_table_name()}"""',
            ]
        )
    finally:
        # drop schema
        Utils.drop_schema(session, schema)
        Utils.drop_schema(session, double_quoted_schema)


def test_copy_into_table_include_metadata_requires_match_by_column_name(
    session, tmp_stage_name1
):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    df = session.read.schema(user_schema).csv(test_file_on_stage)
    with pytest.raises(
        ValueError,
        match="INCLUDE_METADATA can only be used with the MATCH_BY_COLUMN_NAME copy option.",
    ):
        df.copy_into_table(
            table_name,
            INCLUDE_METADATA={"filename_col": "METADATA$FILENAME"},
        )


def test_copy_into_table_include_metadata_with_error_on_column_count_mismatch(
    session, tmp_stage_name1
):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    df = session.read.schema(user_schema).csv(test_file_on_stage)
    with pytest.raises(
        ValueError,
        match="ERROR_ON_COLUMN_COUNT_MISMATCH must be False when INCLUDE_METADATA is used with CSV files",
    ):
        df.copy_into_table(
            table_name,
            format_type_options={"ERROR_ON_COLUMN_COUNT_MISMATCH": True},
            INCLUDE_METADATA={"filename_col": "METADATA$FILENAME"},
            MATCH_BY_COLUMN_NAME="CASE_INSENSITIVE",
        )


def test_copy_into_table_include_metadata_requires_supported_metadata_column(
    session, tmp_stage_name1
):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    df = session.read.schema(user_schema).csv(test_file_on_stage)
    with pytest.raises(
        ValueError,
        match="Metadata column NON_EXISTING_COLUMN is not supported",
    ):
        df.copy_into_table(
            table_name,
            INCLUDE_METADATA={"filename_col": "NON_EXISTING_COLUMN"},
        )


def test_copy_into_table_include_metadata_csv(session, tmp_stage_name1):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv_special_format}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(
        session,
        table_name,
        "id String, username String, firstname String, lastname String, filename_col String, row_num_col Int",
    )
    try:
        df = (
            session.read.schema(special_format_schema)
            .option("PARSE_HEADER", True)
            .csv(test_file_on_stage)
        )
        df.copy_into_table(
            table_name,
            MATCH_BY_COLUMN_NAME="CASE_INSENSITIVE",
            INCLUDE_METADATA={
                "filename_col": '"metadata$filename"',
                "ROW_NUM_COL": "METADATA$FILE_ROW_NUMBER",
            },
            force=True,
        )
        result = session.table(table_name).sort("ID").collect()
        assert len(result) > 0
        for i, row in enumerate(result):
            assert all(v is not None for v in row)
            assert len(row) == 6
            assert row["FILENAME_COL"] == test_file_csv_special_format
            assert row["ROW_NUM_COL"] == i + 1
    finally:
        Utils.drop_table(session, table_name)


def test_copy_into_table_merges_reader_and_kwarg_options(session, tmp_stage_name1):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "a int, b int, c double")
    try:
        # reader copy option ON_ERROR must survive a copy option kwarg; with it,
        # the rows with a non-numeric "b" are skipped instead of failing the load.
        # reader format option SKIP_HEADER must survive format_type_options.
        df = (
            session.read.schema(user_schema)
            .option("on_error", "CONTINUE")
            .option("SKIP_HEADER", 1)
            .csv(test_file_on_stage)
        )
        df.copy_into_table(
            table_name, format_type_options={"TRIM_SPACE": True}, FORCE=True
        )
        assert session.table(table_name).count() == 0

        # SKIP_HEADER from the reader is kept next to the format_type_options kwarg
        Utils.drop_table(session, table_name)
        Utils.create_table(session, table_name, "a int, b string, c double")
        df.copy_into_table(
            table_name, format_type_options={"TRIM_SPACE": True}, FORCE=True
        )
        assert session.table(table_name).count() == 1
    finally:
        Utils.drop_table(session, table_name)


def test_copy_into_table_kwargs_override_reader_options_case_insensitive(
    session, tmp_stage_name1
):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    try:
        df = (
            session.read.schema(user_schema)
            .option("SKIP_HEADER", 1)
            .csv(test_file_on_stage)
        )
        df.copy_into_table(
            table_name, format_type_options={"skip_header": 0}, force=True
        )
        assert session.table(table_name).count() == 2
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.parametrize(
    "option", ["LOAD_MODE", "INFER_NESTED_TYPES", "CLUSTER_AT_INGEST_TIME"]
)
def test_copy_into_table_reader_copy_options_not_in_file_format(
    session, tmp_stage_name1, option
):
    from snowflake.snowpark._internal.utils import get_copy_into_table_options

    format_options, copy_options = get_copy_into_table_options({option: "X"})
    assert copy_options == {option: "X"}
    assert format_options == {}


def test_copy_into_table_reader_load_mode(session, tmp_stage_name1):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "a int, b string, c double")
    try:
        df = (
            session.read.schema(user_schema)
            .option("LOAD_MODE", "FULL_INGEST")
            .csv(test_file_on_stage)
        )
        df.copy_into_table(table_name, force=True)
        assert session.table(table_name).count() == 2
    finally:
        Utils.drop_table(session, table_name)


def test_copy_into_table_include_metadata_kwarg_case_insensitive(
    session, tmp_stage_name1
):
    test_file_on_stage = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    df = session.read.schema(user_schema).csv(test_file_on_stage)
    with pytest.raises(
        ValueError,
        match="INCLUDE_METADATA can only be used with the MATCH_BY_COLUMN_NAME copy option.",
    ):
        df.copy_into_table(
            table_name, include_metadata={"filename_col": "METADATA$FILENAME"}
        )
    with pytest.raises(
        ValueError,
        match="ERROR_ON_COLUMN_COUNT_MISMATCH must be False when INCLUDE_METADATA is used with CSV files",
    ):
        df.copy_into_table(
            table_name,
            format_type_options={"error_on_column_count_mismatch": True},
            include_metadata={"filename_col": "METADATA$FILENAME"},
            match_by_column_name="CASE_INSENSITIVE",
        )


@pytest.mark.parametrize(
    "reader_options, kwargs",
    [
        (
            {"PARSE_HEADER": True},
            {"format_type_options": {"skip_header": 1}},
        ),
        (
            {"SKIP_HEADER": 1},
            {
                "format_type_options": {"PARSE_HEADER": True},
                "match_by_column_name": "CASE_INSENSITIVE",
            },
        ),
    ],
)
def test_copy_into_table_header_kwarg_overrides_conflicting_reader_option(
    session, tmp_stage_name1, reader_options, kwargs
):
    stage_file = f"@{tmp_stage_name1}/{test_file_csv_header}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "id int, name string, rating double")
    try:
        df = session.read.schema(user_schema).options(reader_options).csv(stage_file)
        df.copy_into_table(table_name, force=True, **kwargs)
        Utils.check_answer(
            session.table(table_name), [Row(1, "one", 1.2), Row(2, "two", 2.2)]
        )
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.parametrize(
    "header, skip_header, loaded_rows",
    [
        (False, None, 3),
        ("false", None, 3),
        ("FALSE", None, 3),
        ("true", None, 2),
        ("TRUE", None, 2),
        (True, 0, 2),
        (True, "0", 2),
        (False, 2, 1),
    ],
)
def test_copy_into_table_select_reader_header_values(
    session, tmp_stage_name1, header, skip_header, loaded_rows
):
    stage_file = f"@{tmp_stage_name1}/{test_file_csv_header}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "a string, b string, c string")
    try:
        reader = session.read.schema(user_schema).option("header", header)
        if skip_header is not None:
            reader = reader.option("SKIP_HEADER", skip_header)
        reader.csv(stage_file).copy_into_table(
            table_name, transformations=[col("$1"), col("$2"), col("$3")]
        )
        lines = [("id", "name", "rating"), ("1", "one", "1.2"), ("2", "two", "2.2")]
        Utils.check_answer(
            session.table(table_name), [Row(*line) for line in lines[-loaded_rows:]]
        )
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.parametrize(
    "options_in_reader, kwargs, error",
    [
        (
            {"PARSE_HEADER": True, "SKIP_HEADER": 1},
            {},
            "SKIP_HEADER and PARSE_HEADER are not compatible",
        ),
        (
            {},
            {"format_type_options": {"PARSE_HEADER": True, "SKIP_HEADER": 1}},
            "SKIP_HEADER and PARSE_HEADER are not compatible",
        ),
        (
            {"PARSE_HEADER": True, "SKIP_HEADER": 3},
            {"transformations": [col("$1"), col("$2"), col("$3")]},
            "SKIP_HEADER and PARSE_HEADER are not compatible",
        ),
        (
            {"PARSE_HEADER": "yes"},
            {"transformations": [col("$1"), col("$2"), col("$3")]},
            "PARSE_HEADER",
        ),
    ],
)
def test_copy_into_table_header_options_left_for_server_to_reject(
    session, tmp_stage_name1, options_in_reader, kwargs, error
):
    stage_file = f"@{tmp_stage_name1}/{test_file_csv_header}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "a int, b string, c double")
    try:
        reader = session.read.schema(user_schema)
        for key, value in options_in_reader.items():
            reader = reader.option(key, value)
        with pytest.raises(SnowparkSQLException, match=error):
            reader.csv(stage_file).copy_into_table(table_name, **kwargs)
        assert session.table(table_name).count() == 0
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.parametrize(
    "reader_options",
    [
        {},
        {"MATCH_BY_COLUMN_NAME": "CASE_INSENSITIVE", "INFER_NESTED_TYPES": True},
        {"INFER_NESTED_TYPES": False},
    ],
)
@pytest.mark.parametrize(
    "kwargs",
    [
        {},  # the SELECT is generated by schema inference
        {"force": True},
        {"format_type_options": {"TRIM_SPACE": True}},
        {"transformations": [col("$1"), col("$2"), col("$3")]},
        {"target_columns": ['"id"', '"name"', '"rating"'], "force": True},
    ],
)
def test_copy_into_table_select_ignores_reader_options(
    session, tmp_stage_name1, reader_options, kwargs
):
    stage_file = f"@{tmp_stage_name1}/{test_file_csv_header}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, '"id" int, "name" string, "rating" double')
    try:
        df = session.read.options({"header": True, **reader_options}).csv(stage_file)
        df.copy_into_table(table_name, **kwargs)
        Utils.check_answer(
            session.table(table_name), [Row(1, "one", 1.2), Row(2, "two", 2.2)]
        )
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.parametrize("in_reader", [True, False])
@pytest.mark.parametrize(
    "infer_schema, kwargs",
    [
        (True, {}),
        (True, {"force": True}),
        (False, {"transformations": [col("$1"), col("$2")], "force": True}),
        (False, {"target_columns": ['"id"', '"name"']}),
    ],
)
def test_copy_into_table_include_metadata_with_select_or_column_list(
    session, tmp_stage_name1, in_reader, infer_schema, kwargs
):
    stage_file = f"@{tmp_stage_name1}/{test_file_csv_header}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, '"id" int, "name" string, file string')
    options = {
        "MATCH_BY_COLUMN_NAME": "CASE_INSENSITIVE",
        "INCLUDE_METADATA": {"file": "METADATA$FILENAME"},
    }
    try:
        reader = session.read.option("PARSE_HEADER", True)
        if not infer_schema:
            reader = reader.schema(user_schema)
        if in_reader:
            reader = reader.options(options)
        else:
            kwargs = {**kwargs, **options}
        df = reader.csv(stage_file)
        # fails before loading, instead of loading NULL into the metadata column
        with pytest.raises(
            ValueError,
            match="INCLUDE_METADATA can't be used with transformations, target_columns or an inferred schema",
        ):
            df.copy_into_table(table_name, **kwargs)
        assert session.table(table_name).count() == 0
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"force": True, "FORCE": False},
        {"format_type_options": {"SKIP_HEADER": 1, "skip_header": 0}},
    ],
)
def test_copy_into_table_conflicting_duplicate_arguments(
    session, tmp_stage_name1, kwargs
):
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    df = session.read.schema(user_schema).csv(f"@{tmp_stage_name1}/{test_file_csv}")
    with pytest.raises(ValueError, match="Conflicting values are given for"):
        df.copy_into_table(table_name, **kwargs)


def test_copy_into_table_equal_duplicate_arguments(session, tmp_stage_name1):
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "a int, b string, c double")
    try:
        df = session.read.schema(user_schema).csv(f"@{tmp_stage_name1}/{test_file_csv}")
        df.copy_into_table(
            table_name,
            format_type_options={"SKIP_HEADER": 1, "skip_header": 1},
            force=True,
            FORCE=True,
            Force=None,
        )
        Utils.check_answer(session.table(table_name), [Row(2, "two", 2.2)])
    finally:
        Utils.drop_table(session, table_name)


def test_copy_into_table_match_by_column_name_argument_with_transformations(
    session, tmp_stage_name1
):
    stage_file = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "a int, b string, c double")
    try:
        df = session.read.schema(user_schema).csv(stage_file)
        with pytest.raises(
            SnowparkSQLException,
            match="match_by_column_name is not supported with copy transform",
        ):
            df.copy_into_table(
                table_name,
                transformations=[col("$1"), col("$2"), col("$3")],
                match_by_column_name="CASE_INSENSITIVE",
            )
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.parametrize(
    "reader_option, value, kwargs, truncated",
    [
        ("TRUNCATECOLUMNS", True, {"enforce_length": True}, False),
        ("TRUNCATECOLUMNS", False, {"ENFORCE_LENGTH": False}, True),
        ("ENFORCE_LENGTH", True, {"truncatecolumns": True}, True),
        ("ENFORCE_LENGTH", False, {"TRUNCATECOLUMNS": False}, False),
        # None counts as not given
        ("ENFORCE_LENGTH", False, {"TRUNCATECOLUMNS": None}, True),
        ("ENFORCE_LENGTH", False, {"ENFORCE_LENGTH": None}, True),
    ],
)
def test_copy_into_table_length_option_kwarg_overrides_reader_option(
    session, tmp_stage_name1, reader_option, value, kwargs, truncated
):
    stage_file = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "a int, b string(2), c double")
    try:
        df = (
            session.read.schema(user_schema)
            .option(reader_option, value)
            .csv(stage_file)
        )
        if truncated:
            df.copy_into_table(table_name, **kwargs)
            Utils.check_answer(
                session.table(table_name), [Row(1, "on", 1.2), Row(2, "tw", 2.2)]
            )
        else:
            with pytest.raises(SnowparkSQLException, match="exceeded by string"):
                df.copy_into_table(table_name, **kwargs)
            assert session.table(table_name).count() == 0
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.parametrize(
    "reader_option, value, format_type_options",
    [
        ("IGNORE_UTF8_ERRORS", True, {"replace_invalid_characters": True}),
        ("REPLACE_INVALID_CHARACTERS", True, {"IGNORE_UTF8_ERRORS": True}),
        # an option that is turned off doesn't conflict, so the reader option is kept
        ("IGNORE_UTF8_ERRORS", True, {"REPLACE_INVALID_CHARACTERS": False}),
        ("REPLACE_INVALID_CHARACTERS", True, {"IGNORE_UTF8_ERRORS": False}),
    ],
)
def test_copy_into_table_invalid_utf8_argument_overrides_reader_option(
    session, tmp_stage_name1, reader_option, value, format_type_options
):
    stage_file = f"@{tmp_stage_name1}/invalid_utf8/data.json"
    session.file.put_stream(
        BytesIO(b'{"a": "x\xff"}'), stage_file, auto_compress=False, overwrite=True
    )
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "v variant")
    try:
        df = session.read.option(reader_option, value).json(stage_file)
        df.copy_into_table(table_name, format_type_options=format_type_options)
        Utils.check_answer(
            session.table(table_name).select(col("v")["a"].cast("string")),
            [Row("x\ufffd")],
        )
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.parametrize(
    "reader_option, value, format_type_options",
    [
        ("SNAPPY_COMPRESSION", True, {"compression": "AUTO"}),
        ("COMPRESSION", "SNAPPY", {"SNAPPY_COMPRESSION": False}),
    ],
)
def test_copy_into_table_compression_argument_overrides_reader_option(
    session, tmp_stage_name1, reader_option, value, format_type_options
):
    stage_file = f"@{tmp_stage_name1}/{test_file_parquet}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, '"str" string, "num" int')
    try:
        df = session.read.option(reader_option, value).parquet(stage_file)
        df.copy_into_table(table_name, format_type_options=format_type_options)
        Utils.check_answer(session.table(table_name), [Row("str1", 1), Row("str2", 2)])
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.parametrize("key", ["FORMAT_NAME", "format_name"])
def test_copy_into_table_format_name(session, tmp_stage_name1, key):
    stage_file = f"@{tmp_stage_name1}/{test_file_csv}"
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    all_rows, skip_first = (
        Utils.random_name_for_temp_object(TempObjectType.FILE_FORMAT) for _ in range(2)
    )
    session.sql(f"create temp file format {all_rows} type = csv").collect()
    session.sql(
        f"create temp file format {skip_first} type = csv skip_header = 1"
    ).collect()
    one, two = Row(1, "one", 1.2), Row(2, "two", 2.2)
    # unlike FORMAT_NAME, a lower case format_name is combined with other options
    combined = (
        [({}, {key: all_rows, "skip_header": 1}, [two])] if key == "format_name" else []
    )
    try:
        for reader_options, format_type_options, expected in combined + [
            # the argument wins over the named file format and the options of the reader
            ({key: all_rows}, {key: skip_first}, [two]),
            ({"SKIP_HEADER": 1}, {key: all_rows}, [one, two]),
            # the named file format of the reader ignores other format options
            ({key: all_rows}, {"SKIP_HEADER": 1}, [one, two]),
        ]:
            Utils.create_table(session, table_name, "a int, b string, c double")
            df = session.read.schema(user_schema).options(reader_options)
            df.csv(stage_file).copy_into_table(
                table_name, format_type_options=format_type_options, force=True
            )
            Utils.check_answer(session.table(table_name), expected)
    finally:
        Utils.drop_table(session, table_name)


@pytest.mark.parametrize("format_name_in_reader", [True, False])
def test_copy_into_table_include_metadata_with_format_name(
    session, tmp_stage_name1, format_name_in_reader
):
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    format_name = Utils.random_name_for_temp_object(TempObjectType.FILE_FORMAT)
    session.sql(
        f"create temp file format {format_name} type = csv parse_header = true "
        "error_on_column_count_mismatch = false"
    ).collect()
    Utils.create_table(session, table_name, "id int, name string, row_num int")
    try:
        # the reader option isn't sent with a named file format, so it must not raise
        reader = session.read.schema(user_schema).option(
            "ERROR_ON_COLUMN_COUNT_MISMATCH", True
        )
        format_type_options = {"FORMAT_NAME": format_name}
        if format_name_in_reader:
            reader = reader.options(format_type_options)
            format_type_options = None
        df = reader.csv(f"@{tmp_stage_name1}/{test_file_csv_header}")
        df.copy_into_table(
            table_name,
            format_type_options=format_type_options,
            match_by_column_name="CASE_INSENSITIVE",
            include_metadata={"row_num": "METADATA$FILE_ROW_NUMBER"},
        )
        Utils.check_answer(
            session.table(table_name).select("id", "name"),
            [Row(1, "one"), Row(2, "two")],
        )
        assert session.table(table_name).where(col("row_num").is_null()).count() == 0
    finally:
        Utils.drop_table(session, table_name)


def test_copy_into_table_reader_force_and_purge_with_copy_option_argument(
    session, tmp_stage_name1
):
    path = f"@{tmp_stage_name1}/force_purge/"
    session.file.put_stream(
        BytesIO(b"1,one,1.2"), f"{path}data.csv", auto_compress=False
    )
    table_name = Utils.random_name_for_temp_object(TempObjectType.TABLE)
    Utils.create_table(session, table_name, "a int, b string, c double")
    try:
        df = session.read.schema(user_schema).option("FORCE", True).csv(path)
        df.copy_into_table(table_name, on_error="CONTINUE")
        df.copy_into_table(table_name, on_error="CONTINUE")
        assert session.table(table_name).count() == 2

        df = session.read.schema(user_schema).option("PURGE", True).csv(path)
        df.copy_into_table(table_name, force=True)
        assert session.table(table_name).count() == 3
        assert session.sql(f"ls {path}").collect() == []
    finally:
        Utils.drop_table(session, table_name)
