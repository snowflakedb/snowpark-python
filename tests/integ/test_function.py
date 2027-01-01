#!/usr/bin/env python3
#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import datetime
import decimal
import json
import math
import os
import re
from itertools import chain

import pytest

from snowflake.snowpark import Row
from snowflake.snowpark.exceptions import SnowparkSQLException
from snowflake.snowpark.functions import (
    bitmap_absolute_position,
    bitmap_and,
    bitmap_and_agg,
    bitmap_bit_position,
    bitmap_bucket_number,
    bitmap_construct_agg,
    bitmap_count,
    bitmap_or,
    bitmap_or_agg,
    bitmap_to_array,
    _concat_ws_ignore_nulls,
    abs,
    build_scoped_file_url,
    build_stage_file_url,
    get_absolute_path,
    get_presigned_url,
    get_relative_path,
    get_stage_location,
    ai_parse_document,
    array_agg,
    array_append,
    array_cat,
    array_compact,
    array_construct,
    array_construct_compact,
    array_contains,
    array_distinct,
    array_flatten,
    array_generate_range,
    array_insert,
    array_intersection,
    array_max,
    array_min,
    array_position,
    array_prepend,
    array_size,
    array_slice,
    array_sort,
    array_to_string,
    array_union_agg,
    array_unique_agg,
    arrays_overlap,
    arrays_zip,
    as_array,
    as_binary,
    as_char,
    as_date,
    as_decimal,
    as_double,
    as_integer,
    as_number,
    as_object,
    as_real,
    as_time,
    as_timestamp_ltz,
    as_timestamp_ntz,
    as_timestamp_tz,
    as_varchar,
    asc,
    asc_nulls_first,
    asc_nulls_last,
    bitshiftright,
    bround,
    builtin,
    call_builtin,
    cast,
    ceil,
    char,
    check_json,
    check_xml,
    coalesce,
    col,
    concat,
    concat_ws,
    contains,
    count_distinct,
    create_map,
    current_date,
    current_time,
    current_timestamp,
    date_add,
    date_sub,
    dateadd,
    datediff,
    daydiff,
    desc,
    desc_nulls_first,
    desc_nulls_last,
    exp,
    floor,
    format_number,
    format_string_template,
    get,
    greatest,
    is_array,
    is_binary,
    is_char,
    is_date,
    is_decimal,
    is_double,
    is_integer,
    is_null_value,
    is_object,
    is_real,
    is_time,
    is_timestamp_ltz,
    is_timestamp_ntz,
    is_timestamp_tz,
    is_varchar,
    json_extract_path_text,
    least,
    lit,
    ln,
    log,
    month,
    months_between,
    negate,
    not_,
    object_agg,
    object_construct,
    object_construct_keep_null,
    object_delete,
    object_insert,
    object_pick,
    parse_json,
    parse_xml,
    pow,
    random,
    regexp_extract,
    regexp_replace,
    reverse,
    search,
    sequence,
    size,
    snowflake_cortex_sentiment,
    snowflake_cortex_summarize,
    split,
    sqrt,
    startswith,
    strip_null_value,
    strtok_split_to_table,
    strtok_to_array,
    struct,
    substring,
    substring_index,
    sum as sum_,
    to_array,
    to_binary,
    to_boolean,
    to_char,
    to_date,
    to_decfloat,
    to_decimal,
    to_double,
    fl_filter_pages,
    to_file,
    to_json,
    to_object,
    to_timestamp,
    to_timestamp_ltz,
    to_timestamp_tz,
    to_varchar,
    to_variant,
    to_xml,
    translate,
    trim,
    try_cast,
    try_to_binary,
    try_to_boolean,
    try_to_date,
    try_to_decfloat,
    try_to_decimal,
    try_to_double,
    try_to_file,
    try_to_number,
    try_to_numeric,
    try_to_time,
    try_to_timestamp,
    try_to_timestamp_ltz,
    try_to_timestamp_ntz,
    try_to_timestamp_tz,
    uniform,
    to_uuid,
    try_to_uuid,
    upper,
    vector_avg,
    vector_cosine_distance,
    vector_cosine_similarity,
    vector_inner_product,
    vector_l1_distance,
    vector_l2_distance,
    vector_max,
    vector_min,
    vector_normalize,
    vector_sum,
    vector_truncate,
    year,
    approx_top_k,
    approx_top_k_accumulate,
    approx_top_k_combine,
    approx_top_k_estimate,
    approximate_jaccard_index,
    approximate_similarity,
    datasketches_hll,
    datasketches_hll_accumulate,
    datasketches_hll_combine,
    datasketches_hll_estimate,
    hll_accumulate,
    hll_combine,
    hll_estimate,
    hll_export,
    hll_import,
    minhash,
    minhash_combine,
)
import functools
from snowflake.snowpark.functions import udf, vectorized
from snowflake.snowpark.udf import UserDefinedFunction
from snowflake.snowpark.types import (
    ArrayType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampTimeZone,
    TimestampType,
    VariantType,
)
from tests.utils import (
    IS_IN_STORED_PROC,
    TestData,
    Utils,
    installed_pandas,
    running_on_jenkins,
    structured_types_enabled_session,
    structured_types_supported,
)


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="querying qualified name is not supported in local testing",
)
def test_col_is_qualified_name(session):
    # 2-level deep
    df = session.sql(
        'select parse_json(\'{"firstname": "John", "lastname": "Doe"}\') as name'
    )
    Utils.check_answer(
        df.select(
            col("name.firstname", _is_qualified_name=True),
            col("name.lastname", _is_qualified_name=True),
        ),
        [Row('"John"', '"Doe"')],
    )
    Utils.check_answer(
        df.select(
            col('name."firstname"', _is_qualified_name=True),
            col('NAME."lastname"', _is_qualified_name=True),
        ),
        [Row('"John"', '"Doe"')],
    )
    Utils.check_answer(
        df.select(col("name.FIRSTNAME", _is_qualified_name=True)), [Row(None)]
    )

    # 3-level deep
    with pytest.raises(SnowparkSQLException, match="invalid identifier"):
        df.select(col("name:firstname", _is_qualified_name=True)).collect()

    with pytest.raises(SnowparkSQLException, match="invalid identifier"):
        df.select(col("name.firstname")).collect()

    df = session.sql('select parse_json(\'{"l1": {"l2": "xyz"}}\') as value')
    Utils.check_answer(
        df.select(col("value.l1.l2", _is_qualified_name=True)), Row('"xyz"')
    )
    Utils.check_answer(
        df.select(col('value."l1"."l2"', _is_qualified_name=True)), Row('"xyz"')
    )
    Utils.check_answer(
        df.select(col("value.L1.l2", _is_qualified_name=True)), Row(None)
    )
    Utils.check_answer(
        df.select(col("value.l1.L2", _is_qualified_name=True)), Row(None)
    )

    with pytest.raises(SnowparkSQLException, match="invalid identifier"):
        df.select(col("value:l1.l2", _is_qualified_name=True)).collect()

    with pytest.raises(SnowparkSQLException, match="invalid identifier"):
        df.select(col("value.l1.l2")).collect()

    # dots inside quotes should not be treated as separators
    df = session.sql('select parse_json(\'{"a.b": {"b.c": "xyz"}}\') as value')
    Utils.check_answer(
        df.select(col('value."a.b"."b.c"', _is_qualified_name=True)), Row('"xyz"')
    )
    Utils.check_answer(
        df.select(col("value.a.b.b.c", _is_qualified_name=True)).collect(), Row(None)
    )


def test_order(session):
    null_data1 = TestData.null_data1(session)
    assert null_data1.sort(asc(null_data1["A"])).collect() == [
        Row(None),
        Row(None),
        Row(1),
        Row(2),
        Row(3),
    ]
    assert null_data1.sort(asc_nulls_first(null_data1["A"])).collect() == [
        Row(None),
        Row(None),
        Row(1),
        Row(2),
        Row(3),
    ]
    assert null_data1.sort(asc_nulls_last(null_data1["A"])).collect() == [
        Row(1),
        Row(2),
        Row(3),
        Row(None),
        Row(None),
    ]
    assert null_data1.sort(desc(null_data1["A"])).collect() == [
        Row(3),
        Row(2),
        Row(1),
        Row(None),
        Row(None),
    ]
    assert null_data1.sort(desc_nulls_last(null_data1["A"])).collect() == [
        Row(3),
        Row(2),
        Row(1),
        Row(None),
        Row(None),
    ]
    assert null_data1.sort(desc_nulls_first(null_data1["A"])).collect() == [
        Row(None),
        Row(None),
        Row(3),
        Row(2),
        Row(1),
    ]


def test_current_date_and_time(session):
    max_delta = 1
    df = (
        session.create_dataframe([1, 2])
        .to_df(["a"])
        .select("a", current_date(), current_time(), current_timestamp())
    )
    rows = df.collect()

    assert len(rows) == 2, "df should contain 2 rows"
    for row in rows:
        assert isinstance(
            row[1], datetime.date
        ), f"current_date ({row[1]}) should be datetime.date type"
        assert isinstance(
            row[2], datetime.time
        ), f"current_time ({row[2]}) should be datetime.time type"
        assert isinstance(
            row[3], datetime.datetime
        ), f"current_timestamp ({row[3]}) should be datetime.datetime type"
        _, date, time, timestamp = row
        time1 = datetime.datetime.combine(date, time).timestamp()
        time2 = timestamp.timestamp()

        assert time1 == pytest.approx(
            time2, max_delta
        ), f"Times should be within {max_delta} seconds of each other."


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: regexp_replace function not supported",
)
@pytest.mark.parametrize("col_a", ["a", col("a")])
def test_regexp_replace(session, col_a):
    df = session.create_dataframe(
        [["It was the best of times, it was the worst of times"]], schema=["a"]
    )
    res = df.select(regexp_replace(col_a, lit("( ){1,}"), lit(""))).collect()
    assert res[0][0] == "Itwasthebestoftimes,itwastheworstoftimes"

    df2 = session.create_dataframe(
        [["It was the best of times, it was the worst of times"]], schema=["a"]
    )
    res = df2.select(regexp_replace(col_a, "times", "days", 1, 2, "i")).collect()
    assert res[0][0] == "It was the best of times, it was the worst of days"

    df3 = session.create_dataframe([["firstname middlename lastname"]], schema=["a"])
    res = df3.select(
        regexp_replace(col_a, lit("(.*) (.*) (.*)"), lit("\\3, \\1 \\2"))
    ).collect()
    assert res[0][0] == "lastname, firstname middlename"


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: regexp_extract function not supported",
)
def test_regexp_extract(session):
    df = session.createDataFrame([["id_20_30", 10], ["id_40_50", 30]], ["id", "age"])
    res = df.select(regexp_extract("id", r"(\d+)", 1).alias("RES")).collect()
    assert res[0]["RES"] == "20" and res[1]["RES"] == "40"
    res = df.select(regexp_extract("id", r"(\d+)_(\d+)", 2).alias("RES")).collect()
    assert res[0]["RES"] == "30" and res[1]["RES"] == "50"


@pytest.mark.parametrize(
    "col_a, col_b, col_c", [("a", "b", "c"), (col("a"), col("b"), col("c"))]
)
def test_concat(session, col_a, col_b, col_c):
    df = session.create_dataframe([["1", "2", "3"]], schema=["a", "b", "c"])
    res = df.select(concat(col_a, col_b, col_c)).collect()
    assert res[0][0] == "123"


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="Local testing replaces plan SQL with MOCK_TEST_FAKE_QUERY(); CHR(34) assertion needs real SQL.",
)
def test_concat_rewrites_lit_double_quote_to_chr_sql(session):
    df = session.create_dataframe([["fn"]], schema=["a"])
    out = df.select(concat(lit('"'), col("a")).alias("q"))
    sql = out.queries["queries"][0].upper()
    assert "CHR(34)" in sql
    assert "CONCAT(" in sql
    rows = out.collect()
    assert len(rows) == 1 and rows[0][0] == '"fn'


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="Local testing replaces plan SQL with MOCK_TEST_FAKE_QUERY(); literal SQL assertions need real SQL.",
)
def test_concat_preserves_other_string_literals_sql(session):
    df = session.create_dataframe([["x"]], schema=["a"])
    out = df.select(concat(lit("##"), col("a")).alias("q"))
    sql = out.queries["queries"][0]
    assert "##" in sql
    assert "CHR(34)" not in sql.upper()


@pytest.mark.parametrize(
    "col_a, col_b, col_c", [("a", "b", "c"), (col("a"), col("b"), col("c"))]
)
def test_concat_ws(session, col_a, col_b, col_c):
    df = session.create_dataframe([["1", "2", "3"]], schema=["a", "b", "c"])
    res = df.select(concat_ws(lit(","), col_a, col_b, col_c)).collect()
    assert res[0][0] == "1,2,3"


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="lambda function not supported",
)
@pytest.mark.parametrize("structured_type_semantics", [True, False])
def test__concat_ws_ignore_nulls(session, structured_type_semantics):
    data = [
        (["a", "b"], ["c"], "d", "e", 1, 2),  # no nulls column
        (
            ["Hello", None, "world"],
            [None, "!", None],
            "bye",
            "world",
            3,
            None,
        ),  # some nulls column
        ([None, None], ["R", "H"], None, "TD", 4, 5),  # some nulls column
        (None, [None], None, None, None, None),  # all nulls column
        (None, None, None, None, None, None),  # all nulls column
    ]
    cols = ["arr1", "arr2", "str1", "str2", "int1", "int2"]

    def check_concat_ws_ignore_nulls_output(session):
        df = session.create_dataframe(data, schema=cols)

        # single character delimiter
        Utils.check_answer(
            df.select(_concat_ws_ignore_nulls(",", *cols)),
            [
                Row("a,b,c,d,e,1,2"),
                Row("Hello,world,!,bye,world,3"),
                Row("R,H,TD,4,5"),
                Row(""),
                Row(""),
            ],
        )

        # multi-character delimiter
        Utils.check_answer(
            df.select(_concat_ws_ignore_nulls(" : ", *cols)),
            [
                Row("a : b : c : d : e : 1 : 2"),
                Row("Hello : world : ! : bye : world : 3"),
                Row("R : H : TD : 4 : 5"),
                Row(""),
                Row(""),
            ],
        )

        df = session.create_dataframe(
            [(datetime.date(2021, 12, 21),), (datetime.date(1969, 12, 31),)],
            schema=["year_month"],
        )

        Utils.check_answer(
            df.select(
                _concat_ws_ignore_nulls("-", year("year_month"), month("year_month"))
            ),
            [
                Row("2021-12"),
                Row("1969-12"),
            ],
        )

        Utils.check_answer(
            df.select(
                _concat_ws_ignore_nulls(
                    "-", year("year_month"), month("year_month")
                ).alias("year_month")
            ),
            [
                Row(YEAR_MONTH="2021-12"),
                Row(YEAR_MONTH="1969-12"),
            ],
        )

    if structured_type_semantics:
        if not structured_types_supported(session, False):
            pytest.skip("Structured type support required.")
        with structured_types_enabled_session(session) as session:
            check_concat_ws_ignore_nulls_output(session)
    else:
        check_concat_ws_ignore_nulls_output(session)


def test_concat_edge_cases(session):
    df = session.create_dataframe(
        [[None, 1, 2, 3], [4, None, 6, 7], [8, 9, None, 11], [12, 13, 14, None]]
    ).to_df(["a", "b", "c", "d"])

    single = df.select(concat("a")).collect()
    single_ws = df.select(concat_ws(lit(","), "a")).collect()
    assert single == single_ws == [Row(None), Row("4"), Row("8"), Row("12")]

    nulls = df.select(concat("a", "b", "c")).collect()
    nulls_ws = df.select(concat_ws(lit(","), "a", "b", "c")).collect()
    assert nulls == [Row(None), Row(None), Row(None), Row("121314")]
    assert nulls_ws == [Row(None), Row(None), Row(None), Row("12,13,14")]


@pytest.mark.parametrize(
    "col_a",
    ["a", col("a")],
)
@pytest.mark.parametrize(
    "data, fmt, expected",
    [
        (1, None, "1"),  # IntegerType
        (12345.6789, None, "12345.6789"),  # FloatType
        (
            decimal.Decimal("12345.6789"),
            None,
            "12345.678900000000000000",
        ),  # DecimalType
        ("abc", None, "abc"),  # StringType
        (True, None, "true"),  # BooleanType
        (None, None, None),  # NullType
        (b"123", None, "313233"),  # BinaryType + default hex encoding
        (b"123", "hex", "313233"),  # BinaryType + hex encoding
        (b"123", "base64", "MTIz"),  # BinaryType + base64 encoding
        (b"123", "utf-8", "123"),  # BinaryType + utf-8 encoding
    ],
)
@pytest.mark.parametrize("convert_func", [to_char, to_varchar])
def test_primitive_to_char(session, col_a, data, fmt, expected, convert_func):
    df = session.create_dataframe([[data]], schema=["a"])
    res = df.select(convert_func(col_a, fmt)).collect()
    assert res[0][0] == expected


@pytest.mark.parametrize("convert_func", [to_char, to_varchar])
def test_date_or_time_to_char(session, convert_func):
    # DateType
    df = session.create_dataframe(
        [datetime.date(2021, 12, 21), datetime.date(1969, 12, 31)], schema=["a"]
    )
    assert df.select(convert_func(col("a"), "mm-dd-yyyy")).collect() == [
        Row("12-21-2021"),
        Row("12-31-1969"),
    ]
    assert df.select(convert_func(col("a"))).collect() == [
        Row("2021-12-21"),
        Row("1969-12-31"),
    ]

    # TimeType
    df = session.create_dataframe(
        [datetime.time(9, 12, 56), datetime.time(22, 33, 44)], schema=["a"]
    )
    assert df.select(convert_func(col("a"), "mi:hh24:ss")).collect() == [
        Row("12:09:56"),
        Row("33:22:44"),
    ]
    assert df.select(convert_func(col("a"), "mi:hh12:ss AM")).collect() == [
        Row("12:09:56 AM"),
        Row("33:10:44 PM"),
    ]
    assert df.select(convert_func(col("a"))).collect() == [
        Row("09:12:56"),
        Row("22:33:44"),
    ]

    # TimestampType
    df = session.create_dataframe(
        [
            datetime.datetime(2021, 12, 21, 9, 12, 56),
            datetime.datetime(1969, 1, 1, 1, 1, 1),
        ],
        schema=StructType([StructField("a", TimestampType(TimestampTimeZone.NTZ))]),
    )
    assert df.select(convert_func(col("a"), "mm-dd-yyyy mi:ss:hh24")).collect() == [
        Row("12-21-2021 12:56:09"),
        Row("01-01-1969 01:01:01"),
    ]
    # we explicitly set format here because in some test env the default output format is changed
    # leading to different result
    assert df.select(convert_func(col("a"), "yyyy-mm-dd hh24:mi:ss.FF3")).collect() == [
        Row("2021-12-21 09:12:56.000"),
        Row("1969-01-01 01:01:01.000"),
    ]


@pytest.mark.parametrize("convert_func", [to_char, to_varchar])
def test_semi_structure_to_char(session, convert_func):
    assert session.create_dataframe([1]).select(
        convert_func(to_array(lit("Example"))),  # ArrayType
        convert_func(to_variant(lit("Example"))),  # VariantType
        convert_func(to_variant(lit(123))),  # VariantType
        convert_func(to_variant(lit("123"))),  # VariantType
        convert_func(to_object(parse_json(lit('{"Tree": "Pine"}')))),  # MapType
    ).collect() == [Row('["Example"]', "Example", "123", "123", '{"Tree":"Pine"}')]


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: round function not supported",
)
def test_format_number(session):
    # Create a dataframe with a column of numbers
    data = [
        (1, decimal.Decimal(3.14159)),
        (2, decimal.Decimal(2.71828)),
        (3, decimal.Decimal(1.41421)),
    ]
    df = session.createDataFrame(data, ["id", "value"])
    # Use the format_number function to format the numbers to two decimal places
    df = df.select("id", format_number("value", 2).alias("value_formatted"))
    res = df.collect()
    assert res[0].VALUE_FORMATTED == "3.14"
    assert res[1].VALUE_FORMATTED == "2.72"
    assert res[2].VALUE_FORMATTED == "1.41"


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: months_between function not supported",
)
@pytest.mark.parametrize("col_a, col_b", [("a", "b"), (col("a"), col("b"))])
def test_months_between(session, col_a, col_b):
    df = session.create_dataframe(
        [[datetime.date(2021, 12, 20), datetime.date(2021, 11, 20)]], schema=["a", "b"]
    )
    res = df.select(months_between(col_a, col_b)).collect()
    assert res[0][0] == 1.0


@pytest.mark.parametrize("col_a", ["a", col("a")])
def test_cast(session, col_a):
    df = session.create_dataframe([["2018-01-01"]], schema=["a"])
    cast_res = df.select(cast(col_a, "date")).collect()
    try_cast_res = df.select(try_cast(col_a, "date")).collect()
    assert cast_res[0][0] == try_cast_res[0][0] == datetime.date(2018, 1, 1)


@pytest.mark.parametrize("number_word", ["decimal", "number", "numeric"])
def test_cast_decimal(session, number_word):
    df = session.create_dataframe([[5.2354]], schema=["a"])
    Utils.check_answer(
        df.select(cast(df["a"], f" {number_word} ( 3, 2 ) ")), [Row(5.24)]
    )


def test_cast_map_type(session):
    df = session.create_dataframe([['{"key": "1"}']], schema=["a"])
    result = df.select(cast(parse_json(df["a"]), "object")).collect()
    assert json.loads(result[0][0]) == {"key": "1"}


def test_cast_array_type(session):
    df = session.create_dataframe([["[1,2,3]"]], schema=["a"])
    result = df.select(cast(parse_json(df["a"]), "array")).collect()
    assert json.loads(result[0][0]) == [1, 2, 3]


def test_cast_variant_type(session):
    df = session.create_dataframe([[True, 1]], schema=["a", "b"])
    Utils.check_answer(
        df.select(cast(df["a"], "variant"), cast(df["b"], "variant")),
        [Row("true", "1")],
    )


def test_to_boolean(session):
    df = session.create_dataframe(
        [[True, 1, "yes", True], [False, 0, "no", False]],
        schema=StructType(
            [
                StructField("b", BooleanType()),
                StructField("n", IntegerType()),
                StructField("s", StringType()),
                StructField("v", VariantType()),
            ]
        ),
    )
    Utils.check_answer(
        df.select(*[to_boolean(col) for col in df.columns]),
        [Row(True, True, True, True), Row(False, False, False, False)],
        sort=False,
    )

    # Invalid coercion type
    with pytest.raises(SnowparkSQLException):
        df = session.create_dataframe(
            [
                [datetime.datetime.now()],
            ],
            schema=StructType(
                [
                    StructField("t", TimestampType()),
                ]
            ),
        )
        df.select(to_boolean("t")).collect()


def test_startswith(session):
    Utils.check_answer(
        TestData.string4(session).select(col("a").startswith(lit("a"))),
        [Row(True), Row(False), Row(False)],
        sort=False,
    )


def test_struct(session):
    df = session.createDataFrame([("Bob", 80), ("Alice", None)], ["name", "age"])
    # case sensitive
    res = df.select(struct("age", "name").alias("struct")).collect(case_sensitive=True)
    #     [Row(STRUCT='{\n  "age": 80,\n  "name": "Bob"\n}'), Row(STRUCT='{\n  "age": null,\n  "name": "Alice"\n}')]
    assert len(res) == 2
    assert re.sub(r"\s", "", res[0].STRUCT) == '{"age":80,"name":"Bob"}'
    assert re.sub(r"\s", "", res[1].STRUCT) == '{"age":null,"name":"Alice"}'
    with pytest.raises(AttributeError) as field_error:
        # when case sensitive attribute will be .NAME
        print(res[0].sTruct)
    assert "Row object has no attribute sTruct" in str(field_error)
    # case insensitive
    res = df.select(struct("age", "name").alias("struct")).collect(case_sensitive=False)
    res = df.select(struct([df.AGE, df.nAme]).alias("struct")).collect(
        case_sensitive=False
    )
    print(res[0].sTruct)
    #    [Row(STRUCT='{\n  "AGE": 80,\n  "NAME": "Bob"\n}'), Row(STRUCT='{\n  "AGE": null,\n  "NAME": "Alice"\n}')]
    assert len(res) == 2
    assert re.sub(r"\s", "", res[0].STRUCT) == '{"AGE":80,"NAME":"Bob"}'
    assert re.sub(r"\s", "", res[1].STRUCT) == '{"AGE":null,"NAME":"Alice"}'
    #   [Row(STRUCT='{\n  "A": 80,\n  "B": "Bob"\n}'), Row(STRUCT='{\n  "A": null,\n  "B": "Alice"\n}')]
    res = df.select(
        struct(df.age.alias("A"), df.name.alias("B")).alias("struct")
    ).collect()
    assert len(res) == 2
    assert re.sub(r"\s", "", res[0].STRUCT) == '{"A":80,"B":"Bob"}'
    assert re.sub(r"\s", "", res[1].STRUCT) == '{"A":null,"B":"Alice"}'


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: strtok_to_array function not supported",
)
def test_strtok_to_array(session):
    # Create a dataframe
    data = [("a.b.c")]
    df = session.createDataFrame(data, ["value"])
    res = json.loads(df.select(strtok_to_array("VALUE", lit("."))).collect()[0][0])
    assert res[0] == "a" and res[1] == "b" and res[2] == "c"


def test_column_ilike_like_any_all(session):
    df = session.create_dataframe(
        [["Jane Doe"], ["JANE SMITH"], ["John Doe"], ["50% off"], [None]],
        schema=["name"],
    )

    def names(c):
        return sorted(r[0] for r in df.filter(c).collect())

    assert names(col("name").ilike("jane%")) == ["JANE SMITH", "Jane Doe"]
    assert names(~col("name").ilike("jane%")) == ["50% off", "John Doe"]
    # escape characters
    assert names(col("name").ilike("50!% OFF", escape="!")) == ["50% off"]
    assert names(col("name").ilike("50_% OFF")) == ["50% off"]
    assert names(col("name").ilike("50!_% OFF", escape="!")) == []
    # pattern as a column
    df_pat = session.create_dataframe([["abc", "A%"], ["abc", "B%"]], schema=["s", "p"])
    assert [r[0] for r in df_pat.filter(col("s").ilike(col("p"))).collect()] == ["abc"]

    assert names(col("name").like_any("Jane%", "%Smith")) == ["Jane Doe"]
    assert names(col("name").ilike_any("jane%", "%SMITH")) == ["JANE SMITH", "Jane Doe"]
    assert names(~col("name").ilike_any("jane%", "%SMITH")) == ["50% off", "John Doe"]
    assert names(col("name").like_all("%Doe", "J%")) == ["Jane Doe", "John Doe"]
    assert names(col("name").like_all("%Doe", "Jane%")) == ["Jane Doe"]
    assert names(~col("name").like_all("%Doe", "Jane%")) == [
        "50% off",
        "JANE SMITH",
        "John Doe",
    ]
    assert names(col("name").like_any("50!%%", escape="!")) == ["50% off"]
    assert names(col("name").like_any(["Jane%", "John%"])) == [
        "Jane Doe",
        "John Doe",
    ]


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: search function not supported in local testing",
)
def test_search(session):
    df = session.create_dataframe(
        [
            [1, "the king and queen", "castle"],
            [2, "the king", "queen of hearts"],
            [3, "a knight", "Horse"],
        ],
        schema=["id", "a", "b"],
    )

    def ids(c):
        return [r[0] for r in df.filter(c).sort("id").select("id").collect()]

    assert ids(search("a", "KING")) == [1, 2]
    assert ids(search("a", "king queen")) == [1, 2]
    assert ids(search("a", "king queen", search_mode="AND")) == [1]
    assert ids(search("a", "king the", search_mode="PHRASE")) == []
    assert ids(search("a", "the king", search_mode="PHRASE")) == [1, 2]
    assert ids(search("a", "the king", search_mode="EXACT")) == [1, 2]
    # column list
    assert ids(search(["a", "b"], "queen")) == [1, 2]
    assert ids(search([col("a"), "b"], "queen hearts", search_mode="AND")) == [2]
    # In the AND mode, all tokens must match in the same column.
    assert ids(search([col("a"), "b"], "queen castle", search_mode="AND")) == []
    # wildcard
    assert ids(search("*", "knight")) == [3]
    assert ids(search(df["*"], "knight")) == [3]
    # analyzers
    assert ids(search("b", "horse")) == [3]
    assert ids(search("b", "horse", analyzer="NO_OP_ANALYZER")) == []
    assert ids(search("b", "Horse", analyzer="NO_OP_ANALYZER")) == [3]
    assert ids(search("b", "horse", analyzer="UNICODE_ANALYZER")) == [3]
    # negation
    assert ids(~search("a", "king")) == [3]


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: format_string_template function not supported in local testing",
)
def test_format_string_template(session):
    df = session.create_dataframe(
        [["Widget", 19.99, 100], ["Gadget", 49.95, 50]],
        schema=["name", "price", "qty"],
    )
    res = df.select(
        format_string_template(
            "{} costs ${:.2f} ({} in stock)", col("name"), col("price"), col("qty")
        )
    ).collect()
    assert [r[0] for r in res] == [
        "Widget costs $19.99 (100 in stock)",
        "Gadget costs $49.95 (50 in stock)",
    ]
    # literal values
    assert (
        session.range(1)
        .select(format_string_template("Hello, {}!", "World"))
        .collect()[0][0]
        == "Hello, World!"
    )
    # placeholder / value count mismatch
    with pytest.raises(SnowparkSQLException):
        session.range(1).select(format_string_template("{} {}", "a")).collect()


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: strtok_split_to_table function not supported in local testing",
)
def test_strtok_split_to_table(session):
    df = session.create_dataframe(
        [[1, "a,b;c", ",;"], [2, "x y", " "], [3, "", ","], [4, None, ","]],
        schema=["id", "text", "delim"],
    )
    res = (
        df.select("id", strtok_split_to_table("text", "delim"))
        .select("id", "index", "value")
        .sort("id", "index")
        .collect()
    )
    assert [tuple(r) for r in res] == [
        (1, 1, "a"),
        (1, 2, "b"),
        (1, 3, "c"),
        (2, 1, "x"),
        (2, 2, "y"),
    ]
    # default delimiter (a single space) and constant delimiters
    assert [
        r[0]
        for r in session.create_dataframe([["a b"]], schema=["t"])
        .select(strtok_split_to_table("t"))
        .sort("index")
        .select("value")
        .collect()
    ] == ["a", "b"]
    assert [
        r[0]
        for r in session.table_function(strtok_split_to_table(lit("p-q.r"), lit("-.")))
        .sort("index")
        .select("value")
        .collect()
    ] == ["p", "q", "r"]


@pytest.mark.parametrize("use_col", [True, False])
@pytest.mark.parametrize(
    "values,expected",
    [
        ([1, 2, 3], 3),
        ([1, None, 3], None),
        ([None, 2.0, 3], None),
        (["1.0", 2, 3], 3.0),
        ([3.1, 2, 1], 3.1),
        ([None, None, None], None),
        (["abc", "cde", "bcd"], "cde"),
    ],
)
def test_greatest(session, use_col, values, expected):
    df = session.create_dataframe([values], schema=["a", "b", "c"])
    cols = [col(c) if use_col else c for c in df.columns]
    res = df.select(greatest(*cols)).collect()
    assert res[0][0] == expected


@pytest.mark.parametrize("use_col", [True, False])
@pytest.mark.parametrize(
    "values,expected",
    [
        ([1, 2, 3], 1),
        ([1, None, 3], None),
        ([None, 2.0, 3], None),
        (["1.0", 2, 3], 1.0),
        ([3.1, 2, 1], 1.0),
        ([None, None, None], None),
        (["abc", "cde", "bcd"], "abc"),
    ],
)
def test_least(session, use_col, values, expected):
    df = session.create_dataframe([values], schema=["a", "b", "c"])
    cols = [col(c) if use_col else c for c in df.columns]
    res = df.select(least(*cols)).collect()
    assert res[0][0] == expected


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: hash function not supported",
)
@pytest.mark.parametrize("col_a, col_b", [("a", "b"), (col("a"), col("b"))])
def test_hash(session, col_a, col_b):
    df = session.create_dataframe([[10, "10"]], schema=["a", "b"])
    from snowflake.snowpark.functions import hash as snow_hash

    res = df.select(snow_hash(col_a), snow_hash(col_b)).collect()
    assert res[0][0] == 1599627706822963068
    assert res[0][1] == 3622494980440108984


def test_basic_numerical_operations_negative(session, local_testing_mode):
    # sqrt
    df = session.create_dataframe([4], schema=["a"])
    with pytest.raises(TypeError) as ex_info:
        df.select(sqrt([1])).collect()
    assert "'SQRT' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(SnowparkSQLException) as ex_info:
        df.select(sqrt(lit(-1))).collect()
    if not local_testing_mode:
        assert "Invalid floating point operation: sqrt(-1)" in str(ex_info.value)

    # abs
    with pytest.raises(TypeError) as ex_info:
        df.select(abs([None])).collect()
    assert "'ABS' expected Column or str, got: <class 'list'>" in str(ex_info)

    # exp
    with pytest.raises(TypeError) as ex_info:
        df.select(exp([None])).collect()
    assert "'EXP' expected Column or str, got: <class 'list'>" in str(ex_info)

    # log
    with pytest.raises(TypeError) as ex_info:
        df.select(log([None], "a")).collect()
    assert "'LOG' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(log("a", [123])).collect()
    assert "'LOG' expected Column or str, got: <class 'list'>" in str(ex_info)

    # pow
    with pytest.raises(TypeError) as ex_info:
        df.select(pow([None], "a")).collect()
    assert "'POW' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(pow("a", [123])).collect()
    assert "'POW' expected Column or str, got: <class 'list'>" in str(ex_info)

    # floor
    with pytest.raises(TypeError) as ex_info:
        df.select(floor([None])).collect()
    assert "'FLOOR' expected Column or str, got: <class 'list'>" in str(ex_info)

    # ceil
    with pytest.raises(TypeError) as ex_info:
        df.select(ceil([None])).collect()
    assert "'CEIL' expected Column or str, got: <class 'list'>" in str(ex_info)


def test_basic_string_operations(session, local_testing_mode):
    # Substring
    df = session.create_dataframe(["a not that long string"], schema=["a"])
    with pytest.raises(SnowparkSQLException) as ex_info:
        df.select(substring("a", "b", 1)).collect()
    assert local_testing_mode or "Numeric value 'b' is not recognized" in str(
        ex_info.value
    )

    # substring - negative length yields empty string
    res = df.select(substring("a", 6, -1)).collect()
    assert len(res) == 1
    assert len(res[0]) == 1
    assert res[0][0] == ""

    with pytest.raises(SnowparkSQLException) as ex_info:
        df.select(substring("a", 1, "c")).collect()
    assert local_testing_mode or "Numeric value 'c' is not recognized" in str(
        ex_info.value
    )

    # Split is not yet supported by local testing mode
    if not local_testing_mode:
        # split
        res = df.select(split("a", lit("not"))).collect()
        assert res == [Row("""[\n  "a ",\n  " that long string"\n]""")]

        with pytest.raises(TypeError) as ex_info:
            df.select(split([1, 2, 3], "b")).collect()
        assert "'SPLIT' expected Column or str, got: <class 'list'>" in str(ex_info)

        with pytest.raises(TypeError) as ex_info:
            df.select(split("a", [1, 2, 3])).collect()
        assert "'SPLIT' expected Column or str, got: <class 'list'>" in str(ex_info)

    # upper
    with pytest.raises(TypeError) as ex_info:
        df.select(upper([1])).collect()
    assert "'UPPER' expected Column or str, got: <class 'list'>" in str(ex_info)

    # contains
    with pytest.raises(TypeError) as ex_info:
        df.select(contains("a", [1])).collect()
    assert "'CONTAINS' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(contains([1], "b")).collect()
    assert "'CONTAINS' expected Column or str, got: <class 'list'>" in str(ex_info)

    # startswith
    with pytest.raises(TypeError) as ex_info:
        df.select(startswith("a", [1])).collect()
    assert "'STARTSWITH' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(startswith([1], "b")).collect()
    assert "'STARTSWITH' expected Column or str, got: <class 'list'>" in str(ex_info)

    # char
    with pytest.raises(TypeError) as ex_info:
        df.select(char([1])).collect()
    assert "'CHAR' expected Column or str, got: <class 'list'>" in str(ex_info)

    # translate
    with pytest.raises(TypeError) as ex_info:
        df.select(translate("a", "b", [1])).collect()
    assert "'TRANSLATE' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(translate("a", [1], "c")).collect()
    assert "'TRANSLATE' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(translate([1], "a", "c")).collect()
    assert "'TRANSLATE' expected Column or str, got: <class 'list'>" in str(ex_info)

    # trim
    with pytest.raises(TypeError) as ex_info:
        df.select(trim("a", [1])).collect()
    assert "'TRIM' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(trim([1], "b")).collect()
    assert "'TRIM' expected Column or str, got: <class 'list'>" in str(ex_info)

    # reverse
    with pytest.raises(TypeError) as ex_info:
        df.select(reverse([1])).collect()
    assert "'REVERSE' expected Column or str, got: <class 'list'>" in str(ex_info)


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: array_to_string function not supported",
)
def test_substring_index(session):
    """test calling substring_index with delimiter as string"""
    df = session.create_dataframe([[0, "a.b.c.d"], [1, ""], [2, None]], ["id", "s"])
    # substring_index when count is positive
    respos = df.select(substring_index("s", ".", 2), "id").order_by("id").collect()
    assert respos[0][0] == "a.b"
    assert respos[1][0] == ""
    assert respos[2][0] is None
    # substring_index when count is negative
    resneg = df.select(substring_index("s", ".", -3), "id").order_by("id").collect()
    assert resneg[0][0] == "b.c.d"
    assert respos[1][0] == ""
    assert respos[2][0] is None
    # substring_index when count is 0, result should be empty string
    reszero = df.select(substring_index("s", ".", 0), "id").order_by("id").collect()
    assert reszero[0][0] == ""
    assert respos[1][0] == ""
    assert respos[2][0] is None


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: array_to_string function not supported",
)
def test_substring_index_col(session):
    """test calling substring_index with delimiter as column"""
    df = session.create_dataframe([["a,b,c,d", ","]], ["s", "delimiter"])
    res = df.select(substring_index(col("s"), df["delimiter"], 2)).collect()
    assert res[0][0] == "a,b"
    res = df.select(substring_index(col("s"), col("delimiter"), 3)).collect()
    assert res[0][0] == "a,b,c"
    reslit = df.select(substring_index("s", lit(","), -3)).collect()
    assert reslit[0][0] == "b,c,d"


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: bitshitright function not supported",
)
def test_bitshiftright(session):
    # Create a dataframe
    data = [(65504), (1), (4)]
    df = session.createDataFrame(data, ["value"])
    res = df.select(bitshiftright("VALUE", 1)).collect()
    assert res[0][0] == 32752 and res[1][0] == 0 and res[2][0] == 2


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: round function not supported",
)
def test_bround(session):
    # Create a dataframe
    data = [(decimal.Decimal(1.235)), decimal.Decimal(3.5)]
    df = session.createDataFrame(data, ["VALUE"])
    res = df.select(bround("VALUE", 1)).collect()
    assert str(res[0][0]) == "1.2" and str(res[1][0]) == "3.5"
    res = df.select(bround("VALUE", 0)).collect()
    assert str(res[0][0]) == "1" and str(res[1][0]) == "4"


def test_count_distinct(session):
    df = session.create_dataframe(
        [["a", 1, 1], ["b", 2, 2], ["c", 1, None], ["d", 5, None]]
    ).to_df(["id", "value", "other"])

    res = df.select(
        count_distinct(df["id"]),
        count_distinct(df["value"]),
        count_distinct(df["other"]),
    ).collect()
    assert res == [Row(4, 3, 2)]

    res = df.select(count_distinct(df["id"], df["value"])).collect()
    assert res == [Row(4)]

    # Pass invalid type - list of numbers
    with pytest.raises(TypeError) as ex_info:
        df.select(count_distinct(123, 456))
    assert "'COUNT_DISTINCT' expected Column or str, got: <class 'int'>" in str(ex_info)

    assert df.select(count_distinct(df["*"])).collect() == [Row(2)]


def test_builtin_avg_from_range(session):
    """Tests the builtin functionality, using avg()."""
    avg = builtin("avg")

    df = session.range(1, 10, 2).select(avg(col("id")))
    res = df.collect()
    expected = [Row(5.000)]
    assert res == expected

    df = session.range(1, 10, 2).filter(col("id") > 2).select(avg(col("id")))
    res = df.collect()
    expected = [Row(6.000)]
    assert res == expected

    # Add extra select on existing column
    df = (
        session.range(1, 10, 2)
        .select("id")
        .filter(col("id") > 2)
        .select(avg(col("id")))
    )
    res = df.collect()
    expected = [Row(6.000)]
    assert res == expected

    # Add extra selects on existing column
    df = (
        session.range(1, 10, 2)
        .select("id")
        .select("id")
        .select("id")
        .select("id")
        .filter(col("id") > 2)
        .select(avg(col("id")))
    )
    res = df.collect()
    expected = [Row(6.000)]
    assert res == expected


def test_call_builtin_avg_from_range(session):
    """Tests the builtin functionality, using avg()."""
    df = session.range(1, 10, 2).select(call_builtin("avg", col("id")))
    res = df.collect()
    expected = [Row(5.000)]
    assert res == expected

    df = (
        session.range(1, 10, 2)
        .filter(col("id") > 2)
        .select(call_builtin("avg", col("id")))
    )
    res = df.collect()
    expected = [Row(6.000)]
    assert res == expected

    # Add extra select on existing column
    df = (
        session.range(1, 10, 2)
        .select("id")
        .filter(col("id") > 2)
        .select(call_builtin("avg", col("id")))
    )
    res = df.collect()
    expected = [Row(6.000)]
    assert res == expected

    # Add extra selects on existing column
    df = (
        session.range(1, 10, 2)
        .select("id")
        .select("id")
        .select("id")
        .select("id")
        .filter(col("id") > 2)
        .select(call_builtin("avg", col("id")))
    )
    res = df.collect()
    expected = [Row(6.000)]
    assert res == expected


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: is_array function not supported",
)
def test_is_negative(session):
    td = TestData.string1(session)

    # Test negative input types for __to_col_if_str
    with pytest.raises(TypeError) as ex_info:
        td.select(is_array(["a"])).collect()
    assert "'IS_ARRAY' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(is_binary(["a"])).collect()
    assert "'IS_BINARY' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(is_char(["a"])).collect()
    assert "'IS_CHAR' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(is_varchar(["a"])).collect()
    assert "'IS_CHAR' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(is_date(["a"])).collect()
    assert "'IS_DATE' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(is_decimal(["a"])).collect()
    assert "'IS_DECIMAL' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(is_double(["a"])).collect()
    assert "'IS_DOUBLE' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(is_real(["a"])).collect()
    assert "'IS_REAL' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(is_integer(["a"])).collect()
    assert "'IS_INTEGER' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(is_null_value(["a"])).collect()
    assert "'IS_NULL_VALUE' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(is_object(["a"])).collect()
    assert "'IS_OBJECT' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(is_time(["a"])).collect()
    assert "'IS_TIME' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(is_timestamp_ltz(["a"])).collect()
    assert "'IS_TIMESTAMP_LTZ' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    with pytest.raises(TypeError) as ex_info:
        td.select(is_timestamp_ntz(["a"])).collect()
    assert "'IS_TIMESTAMP_NTZ' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    with pytest.raises(TypeError) as ex_info:
        td.select(is_timestamp_tz(["a"])).collect()
    assert "'IS_TIMESTAMP_TZ' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    # Test that we can only use these with variants
    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_array("a")).collect()
    assert "Invalid argument types for function 'IS_ARRAY'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_binary("a")).collect()
    assert "Invalid argument types for function 'IS_BINARY'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_char("a")).collect()
    assert "Invalid argument types for function 'IS_CHAR'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_varchar("a")).collect()
    assert "Invalid argument types for function 'IS_CHAR'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_date("a")).collect()
    assert "Invalid argument types for function 'IS_DATE'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_decimal("a")).collect()
    assert "Invalid argument types for function 'IS_DECIMAL'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_double("a")).collect()
    assert "Invalid argument types for function 'IS_DOUBLE'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_real("a")).collect()
    assert "Invalid argument types for function 'IS_REAL'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_integer("a")).collect()
    assert "Invalid argument types for function 'IS_INTEGER'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_null_value("a")).collect()
    assert "Invalid argument types for function 'IS_NULL_VALUE'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_object("a")).collect()
    assert "Invalid argument types for function 'IS_OBJECT'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_time("a")).collect()
    assert "Invalid argument types for function 'IS_TIME'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_timestamp_ltz("a")).collect()
    assert "Invalid argument types for function 'IS_TIMESTAMP_LTZ'" in str(
        ex_info.value
    )

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_timestamp_ntz("a")).collect()
    assert "Invalid argument types for function 'IS_TIMESTAMP_NTZ'" in str(
        ex_info.value
    )

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(is_timestamp_tz("a")).collect()
    assert "Invalid argument types for function 'IS_TIMESTAMP_TZ'" in str(ex_info.value)


def test_parse_json(session):
    assert TestData.null_json1(session).select(parse_json(col("v"))).collect() == [
        Row('{\n  "a": null\n}'),
        Row('{\n  "a": "foo"\n}'),
        Row(None),
    ]

    # same as above, but pass str instead of Column
    assert TestData.null_json1(session).select(parse_json("v")).collect() == [
        Row('{\n  "a": null\n}'),
        Row('{\n  "a": "foo"\n}'),
        Row(None),
    ]


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: as_array function not supported",
)
def test_as_negative(session):
    td = TestData.string1(session)

    # Test negative input types for __to_col_if_str
    with pytest.raises(TypeError) as ex_info:
        td.select(as_array(["a"])).collect()
    assert "'AS_ARRAY' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(as_binary(["a"])).collect()
    assert "'AS_BINARY' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(as_char(["a"])).collect()
    assert "'AS_CHAR' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(as_varchar(["a"])).collect()
    assert "'AS_VARCHAR' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(as_date(["a"])).collect()
    assert "'AS_DATE' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(as_decimal(["a"])).collect()
    assert "'AS_DECIMAL' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        # as_number is an alias to as_decimal.
        td.select(as_number(["a"])).collect()
    assert "'AS_DECIMAL' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(as_double(["a"])).collect()
    assert "'AS_DOUBLE' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(as_real(["a"])).collect()
    assert "'AS_REAL' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(as_integer(["a"])).collect()
    assert "'AS_INTEGER' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(as_object(["a"])).collect()
    assert "'AS_OBJECT' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(as_time(["a"])).collect()
    assert "'AS_TIME' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        td.select(as_timestamp_ltz(["a"])).collect()
    assert "'AS_TIMESTAMP_LTZ' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    with pytest.raises(TypeError) as ex_info:
        td.select(as_timestamp_ntz(["a"])).collect()
    assert "'AS_TIMESTAMP_NTZ' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    with pytest.raises(TypeError) as ex_info:
        td.select(as_timestamp_tz(["a"])).collect()
    assert "'AS_TIMESTAMP_TZ' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    # Test that we can only use these with variants
    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_array("a")).collect()
    assert "Invalid argument types for function 'AS_ARRAY'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_binary("a")).collect()
    assert "Invalid argument types for function 'AS_BINARY'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_char("a")).collect()
    assert "Invalid argument types for function 'AS_CHAR'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_varchar("a")).collect()
    assert "Invalid argument types for function 'AS_VARCHAR'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_date("a")).collect()
    assert "Invalid argument types for function 'AS_DATE'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_decimal("a")).collect()
    assert (
        "invalid type [VARCHAR(5)] for parameter 'AS_DECIMAL(variantValue...)'"
        in str(ex_info.value)
    )

    with pytest.raises(ValueError) as ex_info:
        td.select(as_decimal("a", None, 3)).collect()
    assert "Cannot define scale without precision" in str(ex_info)

    with pytest.raises(SnowparkSQLException) as ex_info:
        TestData.variant1(session).select(as_decimal(col("decimal1"), -1)).collect()
    assert "invalid value [-1] for parameter 'AS_DECIMAL(?, precision...)'" in str(
        ex_info.value
    )

    with pytest.raises(SnowparkSQLException) as ex_info:
        TestData.variant1(session).select(as_decimal(col("decimal1"), 6, -1)).collect()
    assert "invalid value [-1] for parameter 'AS_DECIMAL(?, ?, scale)'" in str(
        ex_info.value
    )

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_number("a")).collect()
    assert (
        "invalid type [VARCHAR(5)] for parameter 'AS_DECIMAL(variantValue...)'"
        in str(ex_info.value)
    )

    with pytest.raises(ValueError) as ex_info:
        td.select(as_number("a", None, 3)).collect()
    assert "Cannot define scale without precision" in str(ex_info)

    with pytest.raises(SnowparkSQLException) as ex_info:
        TestData.variant1(session).select(as_number(col("decimal1"), -1)).collect()
    assert "invalid value [-1] for parameter 'AS_DECIMAL(?, precision...)'" in str(
        ex_info.value
    )

    with pytest.raises(SnowparkSQLException) as ex_info:
        TestData.variant1(session).select(as_number(col("decimal1"), 6, -1)).collect()
    assert "invalid value [-1] for parameter 'AS_DECIMAL(?, ?, scale)'" in str(
        ex_info.value
    )

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_double("a")).collect()
    assert "Invalid argument types for function 'AS_DOUBLE'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_real("a")).collect()
    assert "Invalid argument types for function 'AS_REAL'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_integer("a")).collect()
    assert (
        "invalid type [VARCHAR(5)] for parameter 'AS_INTEGER(variantValue...)'"
        in str(ex_info.value)
    )

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_object("a")).collect()
    assert "Invalid argument types for function 'AS_OBJECT'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_time("a")).collect()
    assert "Invalid argument types for function 'AS_TIME'" in str(ex_info.value)

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_timestamp_ltz("a")).collect()
    assert (
        "invalid type [VARCHAR(5)] for parameter 'AS_TIMESTAMP_LTZ(variantValue...)'"
        in str(ex_info.value)
    )

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_timestamp_ntz("a")).collect()
    assert (
        "invalid type [VARCHAR(5)] for parameter 'AS_TIMESTAMP_NTZ(variantValue...)'"
        in str(ex_info.value)
    )

    with pytest.raises(SnowparkSQLException) as ex_info:
        td.select(as_timestamp_tz("a")).collect()
    assert (
        "invalid type [VARCHAR(5)] for parameter 'AS_TIMESTAMP_TZ(variantValue...)'"
        in str(ex_info.value)
    )


def test_to_date_to_array_to_variant_to_object(session, local_testing_mode):
    df = (
        session.create_dataframe(
            [["2013-05-17", 1, 3.14, '{"a":1}'], [None, None, None, None]]
        )
        .to_df("date", "array", "var", "obj")
        .with_column("json", parse_json("obj"))
    )

    df1 = df.select(
        to_date("date"), to_array("array"), to_variant("var"), to_object("json")
    )

    expected_pi_repr = "3.14" if local_testing_mode else "3.140000000000000e+00"

    expected = [
        Row(
            datetime.date(2013, 5, 17), "[\n  1\n]", expected_pi_repr, '{\n  "a": 1\n}'
        ),
        Row(None, None, None, None),
    ]

    res1 = df1.collect()
    Utils.assert_rows(res1, expected)

    assert df1.schema.fields[0].datatype == DateType()
    assert df1.schema.fields[1].datatype == ArrayType()
    assert df1.schema.fields[2].datatype == VariantType()
    assert df1.schema.fields[3].datatype == MapType()


def test_to_binary(session):
    res = (
        TestData.test_data1(session)
        .to_df("a", "b", "c")
        .select(to_binary(col("c"), "utf-8"))
        .collect()
    )
    assert res == [Row(bytearray(b"a")), Row(bytearray(b"b"))]

    res = (
        TestData.test_data1(session)
        .to_df("a", "b", "c")
        .select(to_binary("c", "utf-8"))
        .collect()
    )
    assert res == [Row(bytearray(b"a")), Row(bytearray(b"b"))]

    # For NULL input, the output is NULL
    res = TestData.all_nulls(session).to_df("a").select(to_binary(col("a"))).collect()
    assert res == [Row(None), Row(None), Row(None), Row(None)]


def test_to_binary_fmt_literal_and_column(session, local_testing_mode):
    df = session.create_dataframe(
        [["41", "HEX"], ["QQ==", "BASE64"], ["abc", "UTF-8"]], schema=["v", "f"]
    )
    # literal fmt, applied to every row
    res = df.where(col("f") == "HEX").select(to_binary("v", "HEX")).collect()
    assert res == [Row(bytearray(b"A"))]
    res = df.where(col("f") == "UTF-8").select(to_binary(col("v"), "UTF-8")).collect()
    assert res == [Row(bytearray(b"abc"))]
    # an empty fmt is passed to Snowflake, which rejects it
    with pytest.raises(SnowparkSQLException, match="Invalid binary format"):
        df.select(to_binary("v", "")).collect()
    with pytest.raises(SnowparkSQLException, match="Invalid binary format"):
        df.select(to_binary("v", "FOO")).collect()
    # Column fmt with different formats per row
    if local_testing_mode:
        with pytest.raises(NotImplementedError):
            df.select(to_binary("v", col("f"))).collect()
        return
    res = df.select(to_binary("v", col("f"))).collect()
    assert res == [Row(bytearray(b"A")), Row(bytearray(b"A")), Row(bytearray(b"abc"))]


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="try_to_binary is not implemented in Local Testing",
)
def test_try_to_binary_fmt_literal_and_column(session):
    df = session.create_dataframe(
        [["41", "HEX"], ["QQ==", "BASE64"], ["zz", "HEX"], [None, "HEX"]],
        schema=["v", "f"],
    )
    res = df.select(try_to_binary("v", "HEX")).collect()
    assert res == [Row(bytearray(b"A")), Row(None), Row(None), Row(None)]
    res = df.select(try_to_binary("v", col("f"))).collect()
    assert res == [Row(bytearray(b"A")), Row(bytearray(b"A")), Row(None), Row(None)]
    # an empty fmt is passed to Snowflake, which returns NULL even for valid input
    res = df.select(try_to_binary("v", "")).collect()
    assert res == [Row(None), Row(None), Row(None), Row(None)]


@pytest.mark.parametrize("convert_func", [to_char, to_varchar])
def test_to_char_column_format(session, convert_func):
    df = session.create_dataframe(
        [
            [datetime.date(2021, 12, 21), "mm-dd-yyyy"],
            [datetime.date(1969, 12, 31), "yyyy/mm/dd"],
        ],
        schema=StructType(
            [StructField("a", DateType()), StructField("f", StringType())]
        ),
    )
    assert df.select(convert_func(col("a"), "mm-dd-yyyy")).collect() == [
        Row("12-21-2021"),
        Row("12-31-1969"),
    ]
    assert df.select(convert_func("a", col("f"))).collect() == [
        Row("12-21-2021"),
        Row("1969/12/31"),
    ]


def test_to_timestamp_fmt_variants(session):
    df = session.create_dataframe(
        [["2021-12-21 09:12:56", "YYYY-MM-DD HH24:MI:SS", "21/12/2021 09:12:56"]],
        schema=["a", "f", "b"],
    )
    expected = datetime.datetime(2021, 12, 21, 9, 12, 56)
    assert df.select(to_timestamp("a", "YYYY-MM-DD HH24:MI:SS")).collect() == [
        Row(expected)
    ]
    assert df.select(to_timestamp("a", col("f"))).collect() == [Row(expected)]
    assert df.select(to_timestamp("b", "DD/MM/YYYY HH24:MI:SS")).collect() == [
        Row(expected)
    ]
    # int scale
    secs = session.create_dataframe([[1640077976]], schema=["a"])
    millis = session.create_dataframe([[1640077976000]], schema=["a"])
    assert secs.select(to_timestamp("a", lit(0))).collect()[0][0] == expected
    assert secs.select(to_timestamp("a", 0)).collect()[0][0] == expected
    assert millis.select(to_timestamp("a", lit(3))).collect()[0][0] == expected


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: array_construct function not supported",
)
def test_array_min_max_functions(session):
    # array_min
    df = session.create_dataframe([1]).select(
        array_construct(lit(20), lit(0), lit(None), lit(10)).alias("a")
    )
    res = df.select(array_min(df["a"]).as_("min_a")).collect()
    assert res == [Row(MIN_A="0")]

    df = session.create_dataframe([1]).select(array_construct().alias("A"))
    res = df.select(array_min(df.a).as_("min_a")).collect()
    assert res == [Row(MIN_A=None)]

    df = session.create_dataframe([1]).select(
        array_construct(lit(None), lit(None), lit(None)).alias("a")
    )
    res = df.select(array_min(df.a).as_("min_a")).collect()
    assert res == [Row(MIN_A=None)]

    df = session.create_dataframe([[[None, None, None]]], schema=["a"])
    res = df.select(array_min(df.a).as_("min_a")).collect()
    assert res == [Row(MIN_A="null")]

    # array_max
    df = session.create_dataframe([1]).select(
        array_construct(lit(20), lit(0), lit(None), lit(10)).alias("a")
    )
    res = df.select(array_max(df.a).as_("max_a")).collect()
    assert res == [Row(MAX_A="20")]

    df = session.create_dataframe([1]).select(array_construct().alias("A"))
    res = df.select(array_max(df.a).as_("max_a")).collect()
    assert res == [Row(MAX_A=None)]

    df = session.create_dataframe([1]).select(
        array_construct(lit(None), lit(None), lit(None)).alias("A")
    )
    res = df.select(array_max(df.a).as_("max_a")).collect()
    assert res == [Row(MAX_A=None)]

    df = session.create_dataframe([[[None, None, None]]], schema=["A"])
    res = df.select(array_max(df.a).as_("max_a")).collect()
    assert res == [Row(MAX_A="null")]


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: array_flatten function not supported",
)
def test_array_flatten(session):
    df = session.create_dataframe(
        [
            [[[1, 2, 3], [None], [4, 5]]],
        ],
        schema=["a"],
    )
    df = df.select(array_flatten(df.a).as_("flatten_a"))
    Utils.check_answer(
        df,
        [Row(FLATTEN_A="[\n  1,\n  2,\n  3,\n  null,\n  4,\n  5\n]")],
    )

    df = session.create_dataframe(
        [
            [[[[1, 2], [3]]]],
        ],
        schema=["a"],
    )
    df = df.select(array_flatten(df.a).as_("flatten_a"))
    Utils.check_answer(
        df,
        [Row(FLATTEN_A="[\n  [\n    1,\n    2\n  ],\n  [\n    3\n  ]\n]")],
    )

    df = session.sql("select [[1, 2], null, [3]] as A")
    df = df.select(array_flatten(df.a).as_("flatten_a"))
    Utils.check_answer(
        df,
        [Row(FLATTEN_A=None)],
    )


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: arrays_zip function not supported",
)
@pytest.mark.parametrize(
    "data, expected",
    [
        (
            [([1, 2], ["a", "b"])],
            [
                Row(
                    ZIPPED='[\n  {\n    "$1": 1,\n    "$2": "a"\n  },\n  {\n    "$1": 2,\n    "$2": "b"\n  }\n]'
                )
            ],
        ),
        (
            [([1, 2], ["a", "b", "c"])],
            [
                Row(
                    ZIPPED='[\n  {\n    "$1": 1,\n    "$2": "a"\n  },\n  {\n    "$1": 2,\n    "$2": "b"\n  },\n  {\n    "$1": null,\n    "$2": "c"\n  }\n]'
                )
            ],
        ),
        (
            [([1, 2], ["a", "b"], [10.1, 10.2])],
            [
                Row(
                    ZIPPED='[\n  {\n    "$1": 1,\n    "$2": "a",\n    "$3": 10.1\n  },\n  {\n    "$1": 2,\n    "$2": "b",\n    "$3": 10.2\n  }\n]'
                )
            ],
        ),
    ],
)
def test_arrays_zip(session, data, expected):
    df = session.create_dataframe(data)
    df = df.select(arrays_zip(*df.columns).as_("zipped"))

    Utils.check_answer(df, expected)


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: array_construct function not supported",
)
def test_array_sort(session):
    # Behavior with SQL nulls:
    df = session.create_dataframe([1]).select(
        array_construct(lit(20), lit(0), lit(None), lit(10)).alias("a")
    )

    res = df.select(array_sort(df.a).as_("sorted_a")).collect()
    Utils.check_answer(res, [Row(SORTED_A="[\n  0,\n  10,\n  20,\n  undefined\n]")])

    res = df.select(array_sort(df.a, False).as_("sorted_a")).collect()
    Utils.check_answer(res, [Row(SORTED_A="[\n  20,\n  10,\n  0,\n  undefined\n]")])

    res = df.select(array_sort(df.a, False, True).as_("sorted_a")).collect()
    Utils.check_answer(res, [Row(SORTED_A="[\n  undefined,\n  20,\n  10,\n  0\n]")])

    # Behavior with JSON nulls:
    df = session.create_dataframe([[[20, 0, None, 10]]], schema=["a"])
    res = df.select(array_sort(df.a, False, False).as_("sorted_a")).collect()
    Utils.check_answer(res, [Row(SORTED_A="[\n  null,\n  20,\n  10,\n  0\n]")])
    res = df.select(array_sort(df.a, False, True).as_("sorted_a")).collect()
    Utils.check_answer(res, [Row(SORTED_A="[\n  null,\n  20,\n  10,\n  0\n]")])


def _vector_to_list(value):
    if isinstance(value, str):
        value = json.loads(value)
    return [float(x) for x in value]


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="vector functions are not supported in local testing",
)
@pytest.mark.parametrize("elem_type", ["int", "float"])
def test_vector_similarity_and_manipulation(session, elem_type):
    df = session.sql(
        f"select [1,2,3]::vector({elem_type},3) as a, [2,4,6]::vector({elem_type},3) as b"
    )
    res = df.select(
        vector_cosine_similarity(df.a, df.b).as_("cos"),
        vector_l1_distance(df.a, df.b).as_("l1"),
    ).collect()
    assert res[0]["COS"] == pytest.approx(1.0, abs=1e-3)
    assert res[0]["L1"] == pytest.approx(6.0, abs=1e-3)

    res = df.select(vector_normalize(df.a).as_("n")).collect()
    expected = [x / 14**0.5 for x in (1, 2, 3)]
    assert _vector_to_list(res[0]["N"]) == pytest.approx(expected, abs=1e-3)

    for dim in (2, lit(2)):
        res = df.select(vector_truncate(df.a, dim).as_("t")).collect()
        assert _vector_to_list(res[0]["T"]) == [1, 2]

    # NULL input
    null_df = session.sql(f"select null::vector({elem_type},3) as a")
    assert null_df.select(vector_normalize("a")).collect()[0][0] is None


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="vector functions are not supported in local testing",
)
@pytest.mark.parametrize("elem_type", ["int", "float"])
def test_vector_aggregates(session, elem_type):
    df = session.sql(
        f"""select 'x' as k, [1,4]::vector({elem_type},2) as v
        union all select 'x', [3,2]::vector({elem_type},2)
        union all select 'y', [5,6]::vector({elem_type},2)"""
    )

    to_list = _vector_to_list

    res = (
        df.group_by("k")
        .agg(
            vector_avg("v").as_("avg"),
            vector_sum("v").as_("sum"),
            vector_min("v").as_("min"),
            vector_max("v").as_("max"),
        )
        .sort("k")
        .collect()
    )
    assert to_list(res[0]["AVG"]) == pytest.approx([2, 3])
    assert to_list(res[0]["SUM"]) == pytest.approx([4, 6])
    assert to_list(res[0]["MIN"]) == pytest.approx([1, 2])
    assert to_list(res[0]["MAX"]) == pytest.approx([3, 4])
    assert to_list(res[1]["AVG"]) == pytest.approx([5, 6])
    assert to_list(res[1]["SUM"]) == pytest.approx([5, 6])

    # no group by
    res = df.agg(vector_sum("v").as_("sum")).collect()
    assert to_list(res[0]["SUM"]) == pytest.approx([9, 12])


@pytest.mark.xfail(reason="SNOW-974852 vectors are not yet rolled out", strict=False)
def test_vector_distances(session):
    df = session.sql("select [1,2,3]::vector(int,3) as a, [2,3,4]::vector(int,3) as b")

    res = df.select(vector_cosine_distance(df.a, df.b).as_("distance")).collect()
    Utils.check_answer(
        res, [Row(DISTANCE=20 / ((1 + 4 + 9) ** 0.5 * (4 + 9 + 16) ** 0.5))]
    )

    res = df.select(vector_l2_distance(df.a, df.b).as_("distance")).collect()
    Utils.check_answer(res, [Row(DISTANCE=(1 + 1 + 1) ** 0.5)])

    res = df.select(vector_inner_product(df.a, df.b).as_("distance")).collect()
    Utils.check_answer(res, [Row(DISTANCE=20)])

    df = session.sql(
        "select [1.1,2.2]::vector(float,2) as a, [2.2,3.3]::vector(float,2) as b"
    )
    res = df.select(vector_cosine_distance(df.a, df.b).as_("distance")).collect()
    inner_product = 1.1 * 2.2 + 2.2 * 3.3
    Utils.check_answer(
        res,
        [
            Row(
                DISTANCE=inner_product
                / ((1.1**2 + 2.2**2) ** 0.5 * (2.2**2 + 3.3**2) ** 0.5)
            )
        ],
        float_equality_threshold=0.0005,
    )

    res = df.select(vector_l2_distance(df.a, df.b).as_("distance")).collect()
    Utils.check_answer(
        res,
        [Row(DISTANCE=(1.1**2 + 1.1**2) ** 0.5)],
        float_equality_threshold=0.0005,
    )

    res = df.select(vector_inner_product(df.a, df.b).as_("distance")).collect()
    Utils.check_answer(
        res, [Row(DISTANCE=inner_product)], float_equality_threshold=0.0005
    )


def test_coalesce(session):
    # Taken from FunctionSuite.scala
    Utils.check_answer(
        TestData.null_data2(session).select(coalesce("A", "B", "C")),
        [Row(1), Row(2), Row(3), Row(None), Row(1), Row(1), Row(1)],
        sort=False,
    )

    # single input column
    with pytest.raises(SnowparkSQLException) as ex_info:
        TestData.null_data2(session).select(coalesce(col("A"))).collect()
    assert "not enough arguments for function [COALESCE" in str(ex_info.value)

    with pytest.raises(TypeError) as ex_info:
        TestData.null_data2(session).select(coalesce(["A", "B", "C"]))
    assert "'COALESCE' expected Column or str, got: <class 'list'>" in str(ex_info)


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: uniform function not supported",
)
def test_uniform(session):
    df = session.create_dataframe([1], schema=["a"])

    # both intervals are ints
    int_uniform = df.select(uniform(1, 100, random()).alias("X")).collect()[0]
    assert isinstance(int_uniform.as_dict()["X"], int)

    # both intervals are decimals
    float_uniform0 = df.select(uniform(1.0, 100.0, random()).alias("X")).collect()[0]
    assert isinstance(float_uniform0.as_dict()["X"], float)

    # min interval is decimal
    float_uniform1 = df.select(uniform(1.0, 100, random()).alias("X")).collect()[0]
    assert isinstance(float_uniform1.as_dict()["X"], float)

    # max interval is decimal
    float_uniform2 = df.select(uniform(1, 100.0, random()).alias("X")).collect()[0]
    assert isinstance(float_uniform2.as_dict()["X"], float)

    # float intervals are same explicit float interval queries
    explicit = df.select(
        uniform(
            lit(-1.0).cast(FloatType()), lit(1.0).cast(FloatType()), col("a")
        ).alias("X")
    ).collect()[0]
    non_explicit = df.select(uniform(-1.0, 1.0, col("a")).alias("X")).collect()[0]
    assert explicit == non_explicit

    # mix of decimal and int give same result as decimal and decimal
    decimal_int = df.select(uniform(-10.0, 10, col("a")).alias("X")).collect()[0]
    decimal_decimal = df.select(uniform(-10.0, 10.0, col("a")).alias("X")).collect()[0]
    assert decimal_int == decimal_decimal


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: uniform function not supported",
)
def test_uniform_negative(session):
    df = session.create_dataframe([1], schema=["a"])
    with pytest.raises(SnowparkSQLException) as ex_info:
        df.select(uniform(lit("z"), 11, random())).collect()
    assert "Numeric value 'z' is not recognized" in str(ex_info.value)


def test_negate_and_not_negative(session):
    with pytest.raises(TypeError) as ex_info:
        TestData.null_data2(session).select(negate(["A", "B", "C"]))
    assert "'NEGATE' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        TestData.null_data2(session).select(not_(["A", "B", "C"]))
    assert "'NOT_' expected Column or str, got: <class 'list'>" in str(ex_info)


def test_random_negative(session, local_testing_mode):
    df = session.create_dataframe([1], schema=["a"])

    with pytest.raises(SnowparkSQLException) as ex_info:
        df.select(random("abc")).collect()
    err_str = (
        "Error executing mocked function 'random'"
        if local_testing_mode
        else "Numeric value 'abc' is not recognized"
    )
    assert err_str in str(ex_info.value)


def test_check_functions_negative(session):
    df = session.create_dataframe([1], schema=["a"])

    # check_json
    with pytest.raises(TypeError) as ex_info:
        df.select(check_json([1])).collect()
    assert "'CHECK_JSON' expected Column or str, got: <class 'list'>" in str(ex_info)

    # check_xml
    with pytest.raises(TypeError) as ex_info:
        df.select(check_xml([1])).collect()
    assert "'CHECK_XML' expected Column or str, got: <class 'list'>" in str(ex_info)


def test_parse_functions_negative(session):
    df = session.create_dataframe([1], schema=["a"])

    # parse_json
    with pytest.raises(TypeError) as ex_info:
        df.select(parse_json([1])).collect()
    assert "'PARSE_JSON' expected Column or str, got: <class 'list'>" in str(ex_info)

    # parse_xml
    with pytest.raises(TypeError) as ex_info:
        df.select(parse_xml([1])).collect()
    assert "'PARSE_XML' expected Column or str, got: <class 'list'>" in str(ex_info)


def test_json_functions_negative(session):
    df = session.create_dataframe([1], schema=["a"])

    # json_extract_path_text
    with pytest.raises(TypeError) as ex_info:
        df.select(json_extract_path_text([1], "a")).collect()
    assert (
        "'JSON_EXTRACT_PATH_TEXT' expected Column or str, got: <class 'list'>"
        in str(ex_info)
    )

    # strip_null_value
    with pytest.raises(TypeError) as ex_info:
        df.select(strip_null_value([1])).collect()
    assert "'STRIP_NULL_VALUE' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )


def test_to_filetype_negative(session):
    df = session.create_dataframe([1], schema=["a"])
    # to_json
    with pytest.raises(TypeError) as ex_info:
        df.select(to_json([1])).collect()
    assert "'TO_JSON' expected Column or str, got: <class 'list'>" in str(ex_info)

    # to_xml
    with pytest.raises(TypeError) as ex_info:
        df.select(to_xml([1])).collect()
    assert "'TO_XML' expected Column or str, got: <class 'list'>" in str(ex_info)


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: array_construct function not supported",
)
def test_array_distinct(session):
    df = session.create_dataframe([1], schema=["a"])
    df = df.withColumn(
        "array", array_construct(lit(1), lit(1), lit(1), lit(2), lit(3), lit(2), lit(2))
    )
    res = df.withColumn("array_d", array_distinct("ARRAY")).collect()
    assert len(res) == 1
    array = eval(res[0][2])
    assert len(array) == 3
    assert array[0] == 1 and array[1] == 2 and array[2] == 3


def test_array_negative(session):
    df = session.create_dataframe([1], schema=["a"])

    with pytest.raises(TypeError) as ex_info:
        df.select(array_agg([1])).collect()
    assert "'ARRAY_AGG' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(array_append([1], "column")).collect()
    assert "'ARRAY_APPEND' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(array_cat([1], "column")).collect()
    assert "'ARRAY_CAT' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(array_compact([1])).collect()
    assert "'ARRAY_COMPACT' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(array_construct([1])).collect()
    assert "'ARRAY_CONSTRUCT' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    with pytest.raises(TypeError) as ex_info:
        df.select(array_construct_compact([1])).collect()
    assert (
        "'ARRAY_CONSTRUCT_COMPACT' expected Column or str, got: <class 'list'>"
        in str(ex_info)
    )

    with pytest.raises(TypeError) as ex_info:
        df.select(array_contains([1], "column")).collect()
    assert "'ARRAY_CONTAINS' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    with pytest.raises(TypeError) as ex_info:
        df.select(array_insert([1], lit(3), "column")).collect()
    assert "'ARRAY_INSERT' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(array_generate_range([1], "column")).collect()
    assert "'ARRAY_GENERATE_RANGE' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    with pytest.raises(TypeError) as ex_info:
        df.select(array_position([1], "column")).collect()
    assert "'ARRAY_POSITION' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    with pytest.raises(TypeError) as ex_info:
        df.select(array_prepend([1], "column")).collect()
    assert "'ARRAY_PREPEND' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(array_size([1])).collect()
    assert "'ARRAY_SIZE' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(
        TypeError, match="'SIZE' expected Column or str, got: <class 'list'>"
    ):
        df.select(size([1])).collect()

    with pytest.raises(TypeError) as ex_info:
        df.select(array_slice([1], "col1", "col2")).collect()
    assert "'ARRAY_SLICE' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(array_to_string([1], "column")).collect()
    assert "'ARRAY_TO_STRING' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    with pytest.raises(TypeError) as ex_info:
        df.select(arrays_overlap([1], "column")).collect()
    assert "'ARRAYS_OVERLAP' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    with pytest.raises(TypeError) as ex_info:
        df.select(array_intersection([1], "column")).collect()
    assert "'ARRAY_INTERSECTION' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    with pytest.raises(TypeError) as ex_info:
        df.select(array_unique_agg([1])).collect()
    assert "'ARRAY_UNIQUE_AGG' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    with pytest.raises(TypeError) as ex_info:
        df.select(array_union_agg([1])).collect()
    assert "'ARRAY_UNION_AGG' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )


def test_object_negative(session):
    df = session.create_dataframe([1], schema=["a"])

    with pytest.raises(TypeError) as ex_info:
        df.select(object_agg([1], "column")).collect()
    assert "'OBJECT_AGG' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(object_construct([1])).collect()
    assert "'OBJECT_CONSTRUCT' expected Column or str, got: <class 'list'>" in str(
        ex_info
    )

    with pytest.raises(TypeError) as ex_info:
        df.select(object_construct_keep_null([1], "column")).collect()
    assert (
        "'OBJECT_CONSTRUCT_KEEP_NULL' expected Column or str, got: <class 'list'>"
        in str(ex_info)
    )

    with pytest.raises(TypeError) as ex_info:
        df.select(object_delete([1], "column", "col1", "col2")).collect()
    assert "'OBJECT_DELETE' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(object_insert([1], "key", "key1")).collect()
    assert "'OBJECT_INSERT' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(object_pick([1], "key", "key1")).collect()
    assert "'OBJECT_PICK' expected Column or str, got: <class 'list'>" in str(ex_info)


def test_date_operations_negative(session):
    df = session.create_dataframe([1], schema=["a"])

    with pytest.raises(TypeError) as ex_info:
        df.select(datediff("year", [1], "col")).collect()
    assert "'DATEDIFF' expected Column or str, got: <class 'list'>" in str(ex_info)

    with pytest.raises(TypeError) as ex_info:
        df.select(dateadd("year", [1], "col")).collect()
    assert "'DATEADD' expected Column or str, got: <class 'list'>" in str(ex_info)


def test_date_add_date_sub(session):
    df = session.createDataFrame(
        [
            ("2019-01-23"),
            ("2019-06-24"),
            ("2019-09-20"),
            (None),
        ],
        ["date"],
    )
    df = df.withColumn("date", to_date("date"))
    assert df.withColumn("date", date_add("date", 4)).collect() == [
        Row(datetime.date(2019, 1, 27)),
        Row(datetime.date(2019, 6, 28)),
        Row(datetime.date(2019, 9, 24)),
        Row(None),
    ]
    assert df.withColumn("date", date_sub("date", 4)).collect() == [
        Row(datetime.date(2019, 1, 19)),
        Row(datetime.date(2019, 6, 20)),
        Row(datetime.date(2019, 9, 16)),
        Row(None),
    ]


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: datediff function not supported",
)
def test_daydiff(session):
    df = session.createDataFrame([("2015-04-08", "2015-05-10")], ["d1", "d2"])
    res = df.select(daydiff(to_date(df.d2), to_date(df.d1)).alias("diff")).collect()
    assert res[0].DIFF == 32


def test_get_negative(session):
    df = session.create_dataframe([1], schema=["a"])

    with pytest.raises(TypeError) as ex_info:
        df.select(get([1], 1)).collect()
    assert "'GET' expected Column, int or str, got: <class 'list'>" in str(ex_info)


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: array_generate_range function not supported",
)
def test_array_generate_range(session):
    df = session.createDataFrame([(-2, 2)], ["C1", "C2"])
    Utils.check_answer(
        df.select(array_generate_range("C1", "C2").alias("r")),
        [Row(R="[\n  -2,\n  -1,\n  0,\n  1\n]")],
        sort=False,
    )

    df = session.createDataFrame([(4, -4, -2)], ["C1", "C2", "C3"])
    Utils.check_answer(
        df.select(array_generate_range("C1", "C2", "C3").alias("r")),
        [Row(R="[\n  4,\n  2,\n  0,\n  -2\n]")],
        sort=False,
    )

    df = session.createDataFrame([(2, -2)], ["C1", "C2"])
    Utils.check_answer(
        df.select(array_generate_range("C1", "C2").alias("r")),
        [Row(R="[]")],
        sort=False,
    )

    df = session.createDataFrame([(-2.0, 3.3)], ["C1", "C2"])
    Utils.check_answer(
        df.select(array_generate_range("C1", "C2").alias("r")),
        [Row(R="[\n  -2,\n  -1,\n  0,\n  1,\n  2\n]")],
        sort=False,
    )


def test_sequence_negative(session):
    df = session.create_dataframe([1], schema=["a"])

    with pytest.raises(TypeError) as ex_info:
        df.select(sequence([1], 1)).collect()
    assert "'SEQUENCE' expected Column or str, got: <class 'list'>" in str(ex_info)


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: array_generate_range function not supported",
)
def test_sequence(session):
    df = session.createDataFrame([(-2, 2)], ["C1", "C2"])
    Utils.check_answer(
        df.select(sequence("C1", "C2").alias("r")),
        [Row(R="[\n  -2,\n  -1,\n  0,\n  1,\n  2\n]")],
        sort=False,
    )

    df = session.createDataFrame([(4, -4, -2)], ["C1", "C2", "C3"])
    Utils.check_answer(
        df.select(sequence("C1", "C2", "C3").alias("r")),
        [Row(R="[\n  4,\n  2,\n  0,\n  -2,\n  -4\n]")],
        sort=False,
    )

    df = session.createDataFrame([(0, 5, 4)], ["C1", "C2", "C3"])
    Utils.check_answer(
        df.select(sequence("C1", "C2", "C3").alias("r")),
        [Row(R="[\n  0,\n  4\n]")],
        sort=False,
    )

    df = session.createDataFrame([(-5, 0, 4)], ["C1", "C2", "C3"])
    Utils.check_answer(
        df.select(sequence("C1", "C2", "C3").alias("r")),
        [Row(R="[\n  -5,\n  -1\n]")],
        sort=False,
    )

    df = session.createDataFrame([(2, -2)], ["C1", "C2"])
    Utils.check_answer(
        df.select(sequence("C1", "C2").alias("r")),
        [Row(R="[\n  2,\n  1,\n  0,\n  -1,\n  -2\n]")],
        sort=False,
    )

    df = session.createDataFrame([(-2.0, 3.3)], ["C1", "C2"])
    Utils.check_answer(
        df.select(sequence("C1", "C2").alias("r")),
        [Row(R="[\n  -2,\n  -1,\n  0,\n  1,\n  2,\n  3\n]")],
        sort=False,
    )

    df = session.createDataFrame([(-2, -2)], ["C1", "C2"])
    Utils.check_answer(
        df.select(sequence("C1", "C2").alias("r")),
        [Row(R="[\n  -2\n]")],
        sort=False,
    )


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: array_unqite_agg function not supported",
)
def test_array_unique_agg(session):
    def _result_str2lst(result):
        col_str = result[0][0]
        col_lst = [int(i) for i in re.sub(r"[\[|\]|,]", " ", col_str).strip().split()]
        col_lst.sort()
        return col_lst

    df1 = session.create_dataframe([[1], [2], [5], [2], [1]], schema=["a"])
    result_str = df1.select(array_unique_agg("a").alias("result")).collect()
    result_list = _result_str2lst(result_str)
    expected_result = [1, 2, 5]
    assert (
        result_list == expected_result
    ), f"Unexpected result: {result_list}, expected: {expected_result}"

    result_col = df1.select(array_unique_agg(col("a")).alias("result")).collect()
    result_list = _result_str2lst(result_col)
    assert (
        result_list == expected_result
    ), f"Unexpected result: {result_list}, expected: {expected_result}"

    df2 = session.create_dataframe([[1], [2], [None], [2], [None]], schema=["a"])
    result_str = df2.select(array_unique_agg("a").alias("result")).collect()
    result_list = _result_str2lst(result_str)
    expected_result = [1, 2]
    assert (
        result_list == expected_result
    ), f"Unexpected result: {result_list}, expected: {expected_result}"


def test_create_map(session):
    df = session.create_dataframe(
        [("Sales", 6500, "USA"), ("Legal", 3000, None)],
        ("department", "salary", "location"),
    )

    # Case 1: create_map with column names
    Utils.check_answer(
        df.select(create_map("department", "salary").alias("map")),
        [Row(MAP='{\n  "Sales": 6500\n}'), Row(MAP='{\n  "Legal": 3000\n}')],
        sort=False,
    )

    # Case 2: create_map with column objects
    Utils.check_answer(
        df.select(create_map(df.department, df.salary).alias("map")),
        [Row(MAP='{\n  "Sales": 6500\n}'), Row(MAP='{\n  "Legal": 3000\n}')],
        sort=False,
    )

    # Case 3: create_map with a list of column names
    Utils.check_answer(
        df.select(create_map(["department", "salary"]).alias("map")),
        [Row(MAP='{\n  "Sales": 6500\n}'), Row(MAP='{\n  "Legal": 3000\n}')],
        sort=False,
    )

    # Case 4: create_map with a list of column objects
    Utils.check_answer(
        df.select(create_map([df.department, df.salary]).alias("map")),
        [Row(MAP='{\n  "Sales": 6500\n}'), Row(MAP='{\n  "Legal": 3000\n}')],
        sort=False,
    )

    # Case 5: create_map with constant values
    Utils.check_answer(
        df.select(
            create_map(
                lit("department"), col("department"), lit("salary"), col("salary")
            ).alias("map")
        ),
        [
            Row(MAP='{\n  "department": "Sales",\n  "salary": 6500\n}'),
            Row(MAP='{\n  "department": "Legal",\n  "salary": 3000\n}'),
        ],
        sort=False,
    )

    # Case 6: create_map with a nested map
    Utils.check_answer(
        df.select(
            create_map(
                col("department"), create_map(lit("salary"), col("salary"))
            ).alias("map")
        ),
        [
            Row(MAP='{\n  "Sales": {\n    "salary": 6500\n  }\n}'),
            Row(MAP='{\n  "Legal": {\n    "salary": 3000\n  }\n}'),
        ],
        sort=False,
    )

    # Case 7: create_map with None values
    Utils.check_answer(
        df.select(create_map("department", "location").alias("map")),
        [Row(MAP='{\n  "Sales": "USA"\n}'), Row(MAP='{\n  "Legal": null\n}')],
        sort=False,
    )

    # Case 8: create_map dynamic creation
    Utils.check_answer(
        df.select(
            create_map(
                list(chain(*((lit(name), col(name)) for name in df.columns)))
            ).alias("map")
        ),
        [
            Row(
                MAP='{\n  "DEPARTMENT": "Sales",\n  "LOCATION": "USA",\n  "SALARY": 6500\n}'
            ),
            Row(
                MAP='{\n  "DEPARTMENT": "Legal",\n  "LOCATION": null,\n  "SALARY": 3000\n}'
            ),
        ],
        sort=False,
    )

    # Case 9: create_map without columns
    Utils.check_answer(
        df.select(create_map().alias("map")),
        [Row(MAP="{}"), Row(MAP="{}")],
        sort=False,
    )


def test_create_map_negative(session):
    df = session.create_dataframe(
        [("Sales", 6500, "USA"), ("Legal", 3000, None)],
        ("department", "salary", "location"),
    )

    # Case 1: create_map with odd number of columns
    with pytest.raises(ValueError) as ex_info:
        df.select(create_map("department").alias("map"))
    assert (
        "The 'create_map' function requires an even number of parameters but the actual number is 1"
        in str(ex_info)
    )

    # Case 2: create_map with odd number of columns (list)
    with pytest.raises(ValueError) as ex_info:
        df.select(create_map([df.department, df.salary, df.location]).alias("map"))
    assert (
        "The 'create_map' function requires an even number of parameters but the actual number is 3"
        in str(ex_info)
    )


def test_to_double(session, local_testing_mode):

    # Test supported input type
    df = session.create_dataframe(
        [[decimal.Decimal("12.34"), "12", "12.34", "-inf", "3.45e-4", None]],
        schema=StructType(
            [
                StructField("decimal_col", DecimalType(26, 12)),
                StructField("str_col1", StringType()),
                StructField("str_col2", StringType()),
                StructField("str_col3", StringType()),
                StructField("str_col4", StringType()),
                StructField("str_col5", StringType()),
            ]
        ),
    )

    Utils.check_answer(
        df.select([to_double(c) for c in df.columns]),
        [Row(12.34, 12.0, 12.34, -float("inf"), 3.45e-4, None)],
    )

    # Test unsupported input type
    df = session.create_dataframe(
        [[False], [True]], schema=StructType([StructField("bool_col", BooleanType())])
    )

    with pytest.raises(SnowparkSQLException):
        df.select([to_double(c) for c in df.columns]).collect()

    # Test variant conversion
    df = session.create_dataframe(
        [[decimal.Decimal("56.78"), 90.12, "6.78e-10", True, False, None]],
        StructType(
            [
                StructField("variant_col1", VariantType()),
                StructField("variant_col2", VariantType()),
                StructField("variant_col3", VariantType()),
                StructField("variant_col4", VariantType()),
                StructField("variant_col5", VariantType()),
                StructField("variant_col6", VariantType()),
            ]
        ),
    )
    Utils.check_answer(
        df.select([to_double(c) for c in df.columns]).collect(),
        [Row(56.78, 90.12, 6.78e-10, 1.0, 0.0, None)],
    )

    # Test specifying fmt, TODO: not supported in Local Testing
    if not local_testing_mode:
        # Local testing only covers partial implementation of to_double
        df = session.create_dataframe([["1.2", "2.34-", "9.99MI"]]).to_df(
            ["a", "b", "fmt"]
        )

        Utils.check_answer(
            df.select(
                to_double("a"), to_double("b", "9.99MI"), to_double("b", col("fmt"))
            ),
            [Row(1.2, -2.34, -2.34)],
            sort=False,
        )


def test_to_decfloat(session, local_testing_mode):
    # Test supported input type
    with decimal.localcontext() as ctx:
        # by default, decimal.Decimal uses 28 digits of precision
        # we need to set the local context to use 38 digits so that the connector will return the precision stored in the DB
        ctx.prec = 38
        long_dec = (
            "12345678901234567890123456789012345678"  # ensure 38 digits are preserved
        )
        df = session.create_dataframe(
            [[long_dec, False, 12e6, "3.45e-4", decimal.Decimal("12.34"), None]],
            schema=StructType(
                [
                    StructField("str_col1", StringType()),
                    StructField("bool_col", BooleanType()),
                    StructField("float_col", FloatType()),
                    StructField("str_col2", StringType()),
                    StructField("number_col", DecimalType(scale=2)),
                    StructField("str_col3", StringType()),
                ]
            ),
        )

        Utils.check_answer(
            df.select([to_decfloat(c) for c in df.columns]),
            [
                Row(
                    decimal.Decimal(long_dec),
                    decimal.Decimal("0"),
                    decimal.Decimal("12000000"),
                    decimal.Decimal("3.45e-4"),
                    decimal.Decimal("12.34"),
                    None,
                )
            ],
        )

        # Test unsupported input type
        df = session.create_dataframe(
            [[datetime.date.today()]],
            schema=StructType([StructField("date_col", DateType())]),
        )

        with pytest.raises(SnowparkSQLException):
            df.select([to_decfloat(c) for c in df.columns]).collect()


def test_to_decimal(session, local_testing_mode):
    # Supported input type
    df = session.create_dataframe(
        [[decimal.Decimal("12.34"), 12.345678, "3.14E-6", True, None]],
        schema=StructType(
            [
                StructField("decimal_col", DecimalType(26, 12)),
                StructField("float_col", DoubleType()),
                StructField("str_col", StringType()),
                StructField("bool_col1", BooleanType()),
                StructField("bool_col2", BooleanType()),
            ]
        ),
    )
    # Test when scale is 0
    Utils.check_answer(
        df.select([to_decimal(c, 38, 0) for c in df.columns]),
        [
            Row(
                decimal.Decimal("12"),
                decimal.Decimal("12"),
                decimal.Decimal("0"),
                decimal.Decimal("1"),
                None,
            )
        ],
    )

    # Test when scale is 2
    Utils.check_answer(
        df.select([to_decimal(c, 38, 2) for c in df.columns]),
        [
            Row(
                decimal.Decimal("12.34"),
                decimal.Decimal("12.35"),
                decimal.Decimal("0"),
                decimal.Decimal("1"),
                None,
            )
        ],
    )

    # Test when scale is 6
    Utils.check_answer(
        df.select([to_decimal(c, 38, 6) for c in df.columns]),
        [
            Row(
                decimal.Decimal("12.34"),
                decimal.Decimal("12.345678"),
                decimal.Decimal("0.000003"),
                decimal.Decimal("1"),
                None,
            )
        ],
    )

    # Unsupported input
    df = session.create_dataframe(
        [[-math.inf, datetime.date.today()]],
        schema=StructType(
            [StructField("float_col", FloatType()), StructField("date_col", DateType())]
        ),
    )

    # Test when input type is not supported
    with pytest.raises(SnowparkSQLException):
        df.select([to_decimal(df.date_col, 38, 0)]).collect()

    # Test when input value is not supported
    with pytest.raises(SnowparkSQLException):
        df.select([to_decimal(df.float_col, 38, 0)]).collect()


def test_negative_function_call(session):
    df = session.create_dataframe(["a", "b"], schema=["a"])

    with pytest.raises(SnowparkSQLException) as ex_info:
        df.select(sum_(col("a"))).collect()
    assert "is not recognized" in str(ex_info.value)


def test_ln(session):
    from math import e

    df = session.create_dataframe([[e]], schema=["ln_value"])
    res = df.select(ln(col("ln_value")).alias("result")).collect()
    assert res[0][0] == 1.0


@pytest.mark.skipif(
    IS_IN_STORED_PROC, reason="Snowflake Cortex functions not supported in SP"
)
@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: snowflake_cortex functions not supported",
)
@pytest.mark.skipif(
    running_on_jenkins(),
    reason="TODO: SNOW-1859087 snowflake.cortex.summarize SSL error",
)
def test_snowflake_cortex_summarize(session):

    content = """In Snowpark, the main way in which you query and process data is through a DataFrame. This topic explains how to work with DataFrames.

To retrieve and manipulate data, you use the DataFrame class. A DataFrame represents a relational dataset that is evaluated lazily: it only executes when a specific action is triggered. In a sense, a DataFrame is like a query that needs to be evaluated in order to retrieve data.

To retrieve data into a DataFrame:

Construct a DataFrame, specifying the source of the data for the dataset.

For example, you can create a DataFrame to hold data from a table, an external CSV file, from local data, or the execution of a SQL statement.

Specify how the dataset in the DataFrame should be transformed.

For example, you can specify which columns should be selected, how the rows should be filtered, how the results should be sorted and grouped, etc.

Execute the statement to retrieve the data into the DataFrame.

In order to retrieve the data into the DataFrame, you must invoke a method that performs an action (for example, the collect() method).

The next sections explain these steps in more detail.
"""
    df = session.create_dataframe([[content]], schema=["content"])
    summary_from_col = df.select(snowflake_cortex_summarize(col("content"))).collect()[
        0
    ][0]
    summary_from_str = df.select(snowflake_cortex_summarize(content)).collect()[0][0]
    # this length check is to get around the fact that this function may not be deterministic
    assert 0 < len(summary_from_col) < len(content)
    assert 0 < len(summary_from_str) < len(content)


@pytest.mark.skipif(
    IS_IN_STORED_PROC, reason="Snowflake Cortex functions not supported in SP"
)
@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FEAT: snowflake_cortex functions not supported",
)
@pytest.mark.skipif(
    running_on_jenkins(),
    reason="TODO: SNOW-1859087 snowflake.cortex.sentiment SSL error",
)
def test_snowflake_cortex_sentiment(session):
    content = "A very very bad review!"
    df = session.create_dataframe([[content]], schema=["content"])

    sentiment_from_col = df.select(
        snowflake_cortex_sentiment(col("content"))
    ).collect()[0][0]
    sentiment_from_str = df.select(snowflake_cortex_sentiment(content)).collect()[0][0]

    assert -1 <= sentiment_from_col <= 0
    assert -1 <= sentiment_from_str <= 0


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="Vectorized UDF is not supported in Local Testing",
)
@pytest.mark.skipif(
    not installed_pandas, reason="pandas required for vectorized UDF tests"
)
def test_vectorized_local_noop(session):
    import pandas as pd

    @vectorized(input=pd.DataFrame, max_batch_size=10)
    def add_one_to_inputs(df):
        return df[0] + df[1] + 1

    # Local call should be a no-op wrapper; just verify Python behavior
    import pandas as pd

    df = pd.DataFrame({0: [1, 3], 1: [2, 4]})
    result = add_one_to_inputs(df)
    # Expect pandas Series [4, 8]
    assert list(result.values) == [4, 8]


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="Vectorized UDF is not supported in Local Testing",
)
@pytest.mark.skipif(
    not installed_pandas, reason="pandas required for vectorized UDF tests"
)
def test_udf_with_vectorized_behaves_like_pandas_udf(session):
    import pandas as pd

    @udf(return_type=IntegerType(), input_types=[IntegerType(), IntegerType()])
    @vectorized(input=pd.DataFrame, max_batch_size=10)
    def add_one_to_inputs(df):
        return df[0] + df[1] + 1

    df = session.create_dataframe([[1, 2], [3, 4]], schema=["a", "b"])
    res = df.select(add_one_to_inputs("a", "b")).collect()
    # Row order preserved; expect 4 and 8
    assert [row[0] for row in res] == [4, 8]


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="Vectorized UDF is not supported in Local Testing",
)
@pytest.mark.skipif(
    not installed_pandas, reason="pandas required for vectorized UDF tests"
)
def test_udf_with_vectorized_series_inputs(session):
    import pandas as pd

    # Vectorized function that takes two Series inputs
    @udf(return_type=IntegerType(), input_types=[IntegerType(), IntegerType()])
    @vectorized(input=pd.Series, max_batch_size=5)
    def add_two_series(s1, s2):
        return s1 + s2

    df = session.create_dataframe([[1, 2], [3, 4], [10, 20]], schema=["a", "b"])
    res = df.select(add_two_series("a", "b").alias("result")).collect()
    assert [row.RESULT for row in res] == [3, 7, 30]


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="Vectorized UDF is not supported in Local Testing",
)
@pytest.mark.skipif(
    not installed_pandas, reason="pandas required for vectorized UDF tests"
)
def test_udf_with_vectorized_nested_decorators_dataframe(session):
    import pandas as pd

    def outer_wrap(func):
        @functools.wraps(func)
        def _inner(*args, **kwargs):
            return func(*args, **kwargs)

        return _inner

    @udf(return_type=IntegerType(), input_types=[IntegerType(), IntegerType()])
    @outer_wrap
    @vectorized(input=pd.DataFrame, max_batch_size=3)
    def add_df(df):
        return df[0] + df[1]

    df = session.create_dataframe([[1, 2], [3, 4], [5, 6]], schema=["a", "b"])
    res = df.select(add_df("a", "b").alias("result")).collect()
    assert [row.RESULT for row in res] == [3, 7, 11]


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="Vectorized UDF is not supported in Local Testing",
)
@pytest.mark.skipif(
    not installed_pandas, reason="pandas required for vectorized UDF tests"
)
def test_udf_with_vectorized_nested_decorators_series(session):
    import pandas as pd

    def outer_wrap(func):
        @functools.wraps(func)
        def _inner(*args, **kwargs):
            return func(*args, **kwargs)

        return _inner

    @udf(return_type=IntegerType(), input_types=[IntegerType(), IntegerType()])
    @outer_wrap
    @vectorized(input=pd.Series, max_batch_size=4)
    def add_series(s1, s2):
        return s1 + s2

    df = session.create_dataframe(
        [[1, 2], [10, 20], [100, 200], [7, 8]], schema=["a", "b"]
    )
    res = df.select(add_series("a", "b").alias("result")).collect()
    assert [row.RESULT for row in res] == [3, 30, 300, 15]


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="UDF init_once is not supported in Local Testing",
)
def test_udf_init_once_register_from_file(session):
    """A handler file using @udf_init_once registers successfully via register_from_file.

    ``@udf_init_once`` is a client-side API-parity shim: it validates the target
    and returns it unchanged, mirroring the ``_snowflake.udf_init_once`` signature
    so handler files import cleanly both locally and on the server. Server-side
    pre-fork execution of the decorated init function is not yet GA, so this test
    only verifies that a handler file importing ``udf_init_once`` can be registered
    via ``register_from_file``; it intentionally does not invoke the UDF to assert
    the init function's effect.
    """
    multiply_udf = session.udf.register_from_file(
        file_path="tests/resources/test_udf_dir/test_udf_init_once_file.py",
        func_name="multiply",
        return_type=IntegerType(),
        input_types=[IntegerType()],
    )
    assert isinstance(multiply_udf, UserDefinedFunction)
    assert multiply_udf.name


def _str_df(session, rows, *names):
    return session.create_dataframe(
        rows, schema=StructType([StructField(n, StringType()) for n in names])
    )


def test_try_to_boolean(session):
    df = _str_df(session, [["true"], ["no"], ["bogus"], [None]], "a")
    Utils.check_answer(
        df.select(try_to_boolean("a")),
        [Row(True), Row(False), Row(None), Row(None)],
    )


def test_try_to_date_time(session, local_testing_mode):
    df = _str_df(
        session,
        [["2024-01-15", "10:30:45"], ["not a date", "not a time"], [None, None]],
        "d",
        "t",
    )
    Utils.check_answer(
        df.select(try_to_date("d"), try_to_time(col("t"))),
        [
            Row(datetime.date(2024, 1, 15), datetime.time(10, 30, 45)),
            Row(None, None),
            Row(None, None),
        ],
    )

    if not local_testing_mode:
        df = _str_df(
            session,
            [
                ["15/01/2024", "10-30-45", "DD/MM/YYYY", "HH24-MI-SS"],
                ["bad", "bad", "DD/MM/YYYY", "HH24-MI-SS"],
            ],
            "d",
            "t",
            "dfmt",
            "tfmt",
        )
        Utils.check_answer(
            df.select(
                try_to_date("d", "DD/MM/YYYY"),
                try_to_time("t", "HH24-MI-SS"),
                try_to_date("d", col("dfmt")),
                try_to_time("t", col("tfmt")),
            ),
            [
                Row(
                    datetime.date(2024, 1, 15),
                    datetime.time(10, 30, 45),
                    datetime.date(2024, 1, 15),
                    datetime.time(10, 30, 45),
                ),
                Row(None, None, None, None),
            ],
        )


_NO_LOCAL_TESTING_IP = pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="IPADDRESS functions are not supported in local testing",
)


@_NO_LOCAL_TESTING_IP
def test_to_ipaddress_and_try_to_ipaddress(session):
    import pandas as pd

    from snowflake.snowpark.functions import to_ipaddress, try_to_ipaddress

    df = session.create_dataframe(
        [["192.0.2.1"], ["2001:0db8:0000:0000:0000:0000:0000:0001"], [None]],
        schema=["a"],
    )
    rows = df.select(to_ipaddress("a"), try_to_ipaddress(col("a"))).collect()
    assert [tuple(r) for r in rows] == [
        ("192.0.2.1", "192.0.2.1"),
        ("2001:db8::1", "2001:db8::1"),
        (None, None),
    ]

    bad = session.create_dataframe([["not an ip"], ["1.2.3.456"]], schema=["a"])
    assert [r[0] for r in bad.select(try_to_ipaddress("a")).collect()] == [None, None]
    with pytest.raises(SnowparkSQLException):
        bad.select(to_ipaddress("a")).collect()

    # The connector reports IPADDRESS as text: values are str in collect and to_pandas.
    result = df.select(to_ipaddress("a").alias("ip"))
    assert isinstance(result.collect()[0][0], str)
    pdf = result.to_pandas()
    ips = list(pdf["IP"])
    assert ips[:2] == ["192.0.2.1", "2001:db8::1"]
    assert pd.isna(ips[2])


@_NO_LOCAL_TESTING_IP
def test_ipaddress_trunc(session):
    from snowflake.snowpark.functions import ipaddress_trunc, to_ipaddress

    df = session.create_dataframe(
        [["192.168.129.255", 17], ["2001:db8:abcd:1234::1", 49], [None, 8]],
        schema=["a", "n"],
    )
    ip = to_ipaddress("a")
    rows = df.select(ipaddress_trunc(ip, "n"), ipaddress_trunc(ip, col("n"))).collect()
    expected = [("192.168.128.0",) * 2, ("2001:db8:abcd::",) * 2, (None, None)]
    assert [tuple(r) for r in rows] == expected
    assert [r[0] for r in df.select(ipaddress_trunc(ip, 16)).collect()] == [
        "192.168.0.0",
        "2001::",
        None,
    ]
    with pytest.raises(SnowparkSQLException, match="Invalid prefix length"):
        df.select(ipaddress_trunc(ip, 40)).collect()


@_NO_LOCAL_TESTING_IP
def test_parse_ip(session):
    from snowflake.snowpark.functions import parse_ip

    df = session.create_dataframe(
        [["192.168.1.0/24"], ["fe80::20c:29ff:fe2c:429/64"], ["bad"]], schema=["a"]
    )
    rows = [json.loads(r[0]) for r in df.select(parse_ip("a", "inet", True)).collect()]
    assert rows[0]["family"] == 4 and rows[0]["ipv4_range_start"] == 3232235776
    assert rows[1]["family"] == 6 and rows[1]["hex_ipv6"].startswith("FE80")
    assert list(rows[2]) == ["error"]
    cidr = df.limit(1).select(parse_ip("a", "CIDR", 0)).collect()
    assert json.loads(cidr[0][0])["ip_type"] == "cidr"
    with pytest.raises(SnowparkSQLException):
        df.select(parse_ip("a", "inet")).collect()


@_NO_LOCAL_TESTING_IP
def test_search_ip(session):
    from snowflake.snowpark.functions import search_ip

    df = session.create_dataframe(
        [["192.0.2.146", "x"], ["198.51.100.7", "y"], ["2001:db8::1", None]],
        schema=["src", "dst"],
    )
    rows = df.select(
        search_ip("src", "192.0.2.146"),
        search_ip(["src", "dst"], "198.51.100.0/24"),
        search_ip((col("src"), "dst"), "2001:db8::1"),
    ).collect()
    assert [tuple(r) for r in rows] == [
        (True, False, False),
        (False, True, False),
        (False, None, True),
    ]
    with pytest.raises(SnowparkSQLException):
        df.select(search_ip("src", "1925.0.2.146")).collect()


@_NO_LOCAL_TESTING_IP
def test_search_ip_wildcard_and_empty(session):
    from snowflake.snowpark.functions import search_ip

    # The numeric column does not qualify for the search and is skipped by the server.
    df = session.create_dataframe(
        [["192.0.2.146", "x", 1], ["y", "198.51.100.7", 2], ["z", "w", 3]],
        schema=["src", "dst", "n"],
    )
    for data in ("*", col("*"), ["*"], df["*"], [df["*"]]):
        rows = df.select(search_ip(data, "198.51.100.0/24")).collect()
        assert [r[0] for r in rows] == [False, True, False]
    assert df.filter(search_ip("*", "192.0.2.146")).select("n").collect() == [Row(1)]

    for empty in ([], ()):
        with pytest.raises(ValueError, match="at least one column"):
            search_ip(empty, "192.0.2.146")


@_NO_LOCAL_TESTING_IP
def test_search_ip_df_star_after_removing_columns(session):
    from snowflake.snowpark.functions import search_ip

    # df["*"] searches only the current columns. The removed column "c" has the address in
    # the row where "a" doesn't, so searching it as well would change both results.
    table_name = Utils.random_table_name()
    session.create_dataframe(
        [["192.0.2.1", "198.51.100.7"], ["198.51.100.7", "x"]], schema=["a", "c"]
    ).write.save_as_table(table_name, table_type="temporary")
    table = session.table(table_name)
    for df in (table.select("a"), table.drop("c")):
        found = search_ip(df["*"], "198.51.100.7")
        assert df.filter(found).collect() == [Row("198.51.100.7")]
        assert df.sort(found.desc()).collect() == [
            Row("198.51.100.7"),
            Row("192.0.2.1"),
        ]
        assert df.sort(found).collect() == [Row("192.0.2.1"), Row("198.51.100.7")]


def test_try_to_timestamp(session, local_testing_mode):
    df = _str_df(session, [["2024-01-15 10:30:45"], ["garbage"], [None]], "a")
    ntz = datetime.datetime(2024, 1, 15, 10, 30, 45)
    Utils.check_answer(
        df.select(try_to_timestamp_ntz("a")),
        [Row(ntz), Row(None), Row(None)],
    )

    # Compare with to_timestamp_* of the same string, independent of session timezone
    valid = _str_df(session, [["2024-01-15 10:30:45"]], "a")
    res = valid.select(
        try_to_timestamp("a"),
        try_to_timestamp_ltz("a"),
        try_to_timestamp_tz("a"),
        to_timestamp_ltz("a"),
        to_timestamp_tz("a"),
    ).collect()
    assert res[0][0] is not None
    assert res[0][1] == res[0][3] and res[0][1] is not None
    assert res[0][2] == res[0][4] and res[0][2] is not None
    res = df.select(
        try_to_timestamp("a"), try_to_timestamp_ltz("a"), try_to_timestamp_tz("a")
    ).collect()
    assert all(v is None for v in res[1])
    assert all(v is None for v in res[2])

    if not local_testing_mode:
        df = _str_df(
            session,
            [
                ["15/01/2024 10:30:45", "DD/MM/YYYY HH24:MI:SS"],
                ["bad", "DD/MM/YYYY HH24:MI:SS"],
            ],
            "a",
            "fmt",
        )
        fmt = "DD/MM/YYYY HH24:MI:SS"
        for f in (try_to_timestamp, try_to_timestamp_ntz):
            Utils.check_answer(
                df.select(f("a", fmt), f("a", col("fmt"))),
                [Row(ntz, ntz), Row(None, None)],
            )
        res = df.select(
            try_to_timestamp_ltz("a", fmt), try_to_timestamp_tz("a", col("fmt"))
        ).collect()
        assert all(v is None for v in res[1])
        valid = df.limit(1)
        res = valid.select(
            try_to_timestamp_ltz("a", fmt),
            try_to_timestamp_tz("a", col("fmt")),
            to_timestamp_ltz("a", fmt),
            to_timestamp_tz("a", col("fmt")),
        ).collect()
        assert res[0][0] == res[0][2] and res[0][0] is not None
        assert res[0][1] == res[0][3] and res[0][1] is not None


def test_try_to_decimal(session, local_testing_mode):
    assert try_to_number is try_to_decimal
    assert try_to_numeric is try_to_decimal

    df = _str_df(session, [["12.345"], ["abc"], [None]], "a")
    D = decimal.Decimal
    Utils.check_answer(
        df.select(try_to_decimal("a", 10, 2)),
        [Row(D("12.35")), Row(None), Row(None)],
    )
    Utils.check_answer(
        df.select(try_to_decimal("a", 10)),
        [Row(D("12")), Row(None), Row(None)],
    )
    # scale without precision uses precision 38
    Utils.check_answer(
        df.select(try_to_decimal("a", scale=1)),
        [Row(D("12.3")), Row(None), Row(None)],
    )
    Utils.check_answer(
        df.select(try_to_number("a", 10, 1), try_to_numeric("a", 10, 1)),
        [Row(D("12.3"), D("12.3")), Row(None, None), Row(None, None)],
    )

    if not local_testing_mode:
        df = _str_df(
            session,
            [
                ["$12.34", "$99.99", "9.99MI"],
                ["2.34-", "9.99", "9.99MI"],
                ["bad", "$99.99", "9.99MI"],
            ],
            "a",
            "b",
            "c",
        )
        Utils.check_answer(
            df.select(
                try_to_decimal("a", fmt="$99.99", precision=10, scale=2),
                try_to_decimal("a", fmt=col("b"), precision=10, scale=2),
                try_to_decimal("a", fmt=col("c"), precision=10, scale=2),
            ),
            [
                Row(D("12.34"), D("12.34"), None),
                Row(None, None, D("-2.34")),
                Row(None, None, None),
            ],
        )
    else:
        df = _str_df(session, [["12.34", "99.99"]], "a", "f")
        with pytest.raises(NotImplementedError):
            df.select(try_to_decimal("a", 10, 2, fmt="99.99")).collect()
        with pytest.raises(NotImplementedError):
            df.select(try_to_decimal("a", 10, 2, fmt=col("f"))).collect()


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="sketch functions are not supported in local testing",
)
def test_approx_top_k_family(session):
    df = session.create_dataframe([1, 1, 1, 2, 2, 3], schema=["a"])

    def parse(c):
        return json.loads(c) if isinstance(c, str) else c

    assert parse(df.select(approx_top_k("a")).collect()[0][0]) == [[1, 3]]
    assert parse(df.select(approx_top_k("a", 2)).collect()[0][0]) == [[1, 3], [2, 2]]
    assert parse(df.select(approx_top_k("a", 2, 10)).collect()[0][0]) == [
        [1, 3],
        [2, 2],
    ]
    # two counters can track only two of the three distinct values
    assert len(parse(df.select(approx_top_k("a", 3)).collect()[0][0])) == 3
    assert len(parse(df.select(approx_top_k("a", 3, 2)).collect()[0][0])) == 2

    # accumulate -> estimate equals approx_top_k
    states = df.select(approx_top_k_accumulate("a", 10).as_("s"))
    assert parse(states.select(approx_top_k_estimate("s", 2)).collect()[0][0]) == [
        [1, 3],
        [2, 2],
    ]
    states = df.select(approx_top_k_accumulate("a", 2).as_("s"))
    assert len(parse(states.select(approx_top_k_estimate("s", 3)).collect()[0][0])) == 2

    # accumulate over two halves -> combine -> estimate
    df2 = session.create_dataframe([2, 2, 4], schema=["a"])
    states = df.select(approx_top_k_accumulate("a", 10).as_("s")).union_all(
        df2.select(approx_top_k_accumulate("a", 10).as_("s"))
    )
    combined = states.select(approx_top_k_combine("s").as_("s"))
    assert parse(combined.select(approx_top_k_estimate("s", 2)).collect()[0][0]) == [
        [2, 4],
        [1, 3],
    ]
    # k defaults to 1
    assert parse(combined.select(approx_top_k_estimate("s")).collect()[0][0]) == [
        [2, 4]
    ]
    # the combined state tracks all four distinct values, or as many as `counters` allows
    assert (
        len(parse(combined.select(approx_top_k_estimate("s", 4)).collect()[0][0])) == 4
    )
    combined = states.select(approx_top_k_combine("s", 2).as_("s"))
    assert (
        len(parse(combined.select(approx_top_k_estimate("s", 4)).collect()[0][0])) == 2
    )


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="sketch functions are not supported in local testing",
)
def test_hll_family(session):
    df1 = session.create_dataframe([1, 1, 2, 3], schema=["a"])
    df2 = session.create_dataframe([3, 4, 5], schema=["a"])

    assert df1.select(hll_estimate(hll_accumulate("a"))).collect()[0][0] == 3

    states = df1.select(hll_accumulate("a").as_("s")).union_all(
        df2.select(hll_accumulate("a").as_("s"))
    )
    assert states.select(hll_estimate(hll_combine("s"))).collect()[0][0] == 5

    # export / import round trip
    one = df1.select(hll_accumulate("a").as_("s"))
    assert one.select(hll_estimate(hll_import(hll_export("s")))).collect()[0][0] == 3

    # multiple columns
    df3 = session.create_dataframe([[1, 1], [1, 2], [1, 2]], schema=["a", "b"])
    assert df3.select(hll_estimate(hll_accumulate("a", "b"))).collect()[0][0] == 2


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="sketch functions are not supported in local testing",
)
def test_datasketches_hll_family(session):
    df1 = session.create_dataframe([1, 1, 2, 3], schema=["a"])
    df2 = session.create_dataframe([3, 4, 5], schema=["a"])

    assert df1.select(datasketches_hll("a")).collect()[0][0] == pytest.approx(
        3, abs=0.01
    )
    assert df1.select(datasketches_hll("a", max_log_k=10)).collect()[0][
        0
    ] == pytest.approx(3, abs=0.01)

    one = df1.select(datasketches_hll_accumulate("a", 10).as_("s"))
    assert one.select(datasketches_hll_estimate("s")).collect()[0][0] == pytest.approx(
        3, abs=0.01
    )

    for max_log_k in (None, 14):
        states = df1.select(
            datasketches_hll_accumulate("a", max_log_k).as_("s")
        ).union_all(df2.select(datasketches_hll_accumulate("a", max_log_k).as_("s")))
        combined = states.select(
            datasketches_hll_combine("s", max_log_k=max_log_k).as_("s")
        )
        res = combined.select(datasketches_hll_estimate("s"))
        assert res.collect()[0][0] == pytest.approx(5, abs=0.01)

    # max_log_k must be between 4 and 21, so 22 fails only if it reaches the server
    for invalid in (
        df1.select(datasketches_hll("a", 22)),
        df1.select(datasketches_hll_accumulate("a", 22)),
        one.select(datasketches_hll_combine("s", 22)),
    ):
        with pytest.raises(SnowparkSQLException):
            invalid.collect()


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="sketch functions are not supported in local testing",
)
def test_minhash_family(session):
    def parse(c):
        return json.loads(c) if isinstance(c, str) else c

    df1 = session.create_dataframe([1, 2, 3, 4], schema=["a"])
    df2 = session.create_dataframe([1, 2, 3, 4], schema=["a"])
    df3 = session.create_dataframe([100, 200, 300, 400], schema=["a"])

    same = df1.select(minhash(64, "a").as_("s")).union_all(
        df2.select(minhash(64, "a").as_("s"))
    )
    assert same.select(approximate_similarity("s")).collect()[0][0] == 1.0
    assert same.select(approximate_jaccard_index("s")).collect()[0][0] == 1.0

    different = df1.select(minhash(64, "a").as_("s")).union_all(
        df3.select(minhash(64, "a").as_("s"))
    )
    assert different.select(approximate_similarity("s")).collect()[0][0] < 0.5

    # combining the states of two different sets gives the state of their union
    combined = parse(different.select(minhash_combine("s")).collect()[0][0])
    union = parse(df1.union_all(df3).select(minhash(64, "a")).collect()[0][0])
    assert combined == union
    for state in different.collect():
        assert parse(state[0]) != union

    # multiple columns
    df4 = session.create_dataframe([[1, 2], [3, 4]], schema=["a", "b"])
    one_column, two_columns = (
        parse(c) for c in df4.select(minhash(8, "a"), minhash(8, "a", "b")).collect()[0]
    )
    assert two_columns != one_column

    # states can only be compared if they were created with the same k
    different_k = df1.select(minhash(64, "a").as_("s")).union_all(
        df1.select(minhash(32, "a").as_("s"))
    )
    with pytest.raises(SnowparkSQLException):
        different_k.select(approximate_similarity("s")).collect()


def test_try_to_double_decfloat(session, local_testing_mode):
    df = _str_df(session, [["12.34"], ["3.45e-4"], ["oops"], [None]], "a")
    Utils.check_answer(
        df.select(try_to_double("a")),
        [Row(12.34), Row(3.45e-4), Row(None), Row(None)],
        sort=False,
    )
    Utils.check_answer(
        df.select(try_to_decfloat("a")),
        [
            Row(decimal.Decimal("12.34")),
            Row(decimal.Decimal("3.45e-4")),
            Row(None),
            Row(None),
        ],
        sort=False,
    )

    if not local_testing_mode:
        df = _str_df(
            session,
            [["1.2", "9.99"], ["2.34-", "9.99MI"], ["bad", "9.99"]],
            "a",
            "fmt",
        )
        Utils.check_answer(
            df.select(
                try_to_double("a", "9.99"),
                try_to_double("a", col("fmt")),
                try_to_decfloat("a", col("fmt")),
            ),
            [
                Row(1.2, 1.2, decimal.Decimal("1.2")),
                Row(None, -2.34, decimal.Decimal("-2.34")),
                Row(None, None, None),
            ],
        )
    else:
        df = _str_df(session, [["1.2", "9.99"]], "a", "fmt")
        for f in (try_to_double, try_to_decfloat):
            with pytest.raises(NotImplementedError):
                df.select(f("a", "9.99")).collect()
            with pytest.raises(NotImplementedError):
                df.select(f("a", col("fmt"))).collect()


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="UUID functions are not supported in local testing",
)
def test_to_uuid_try_to_uuid(session):
    valid = "6b8e2c1a-1b2c-4d3e-9f10-abcdef012345"
    df = session.create_dataframe(
        [[valid], [valid.upper()], ["not a uuid"], [None]], schema=["s"]
    )
    # connector reports UUID values as str
    Utils.check_answer(
        df.select(try_to_uuid("s")),
        [Row(valid), Row(valid), Row(None), Row(None)],
    )
    Utils.check_answer(
        df.where(col("s") != "not a uuid").select(to_uuid(col("s"))),
        [Row(valid), Row(valid)],
    )
    with pytest.raises(SnowparkSQLException):
        df.select(to_uuid("s")).collect()
    pdf = df.select(try_to_uuid("s").alias("u")).to_pandas()
    assert list(pdf["U"].dropna()) == [valid, valid]


_NO_LOCAL_TESTING_FILE = pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="FILE type functions are not supported in local testing",
)


@pytest.fixture
def file_stage(session, resources_path):
    stage = Utils.random_stage_name()
    session.sql(
        f"create or replace temp stage {stage} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
    ).collect()
    session.file.put(
        os.path.join(resources_path, "doc.pdf"), f"@{stage}", auto_compress=False
    )
    yield stage


@_NO_LOCAL_TESTING_FILE
def test_bitmap_distinct_count_rollup(session):
    # values span two buckets (bucket size is 32768); 3 is duplicated
    df = session.create_dataframe(
        [[1, "x"], [2, "x"], [3, "x"], [3, "y"], [32769, "y"]], schema=["v", "g"]
    )
    bitmaps = df.group_by("g", bitmap_bucket_number("v").alias("bucket")).agg(
        bitmap_construct_agg(bitmap_bit_position("v")).alias("bm")
    )
    counts = (
        bitmaps.group_by("bucket")
        .agg(
            bitmap_count(bitmap_or_agg("bm")).alias("or_count"),
            bitmap_count(bitmap_and_agg("bm")).alias("and_count"),
        )
        .order_by("bucket")
        .collect()
    )
    # bucket 1: "x" has 1, 2, 3 and "y" has 3; bucket 2: only "y" has a bitmap (32769)
    assert counts == [Row(1, 3, 1), Row(2, 1, 1)]
    # the OR counts of all buckets add up to the number of distinct values
    assert sum(r["OR_COUNT"] for r in counts) == 4


@_NO_LOCAL_TESTING_FILE
def test_bitmap_and_or_to_array(session):
    df = session.create_dataframe([[1, 2], [2, 3]], schema=["a", "b"])
    df = df.select(
        bitmap_construct_agg(bitmap_bit_position("a")).alias("b1"),
        bitmap_construct_agg(bitmap_bit_position("b")).alias("b2"),
    )
    row = df.select(
        bitmap_to_array(bitmap_and("b1", "b2")).alias("and_arr"),
        bitmap_to_array(bitmap_or(col("b1"), col("b2"))).alias("or_arr"),
        bitmap_count("b1").alias("cnt"),
    ).collect()[0]
    assert json.loads(row["AND_ARR"]) == [2]
    assert json.loads(row["OR_ARR"]) == [1, 2, 3]
    assert row["CNT"] == 2


@_NO_LOCAL_TESTING_FILE
def test_bitmap_to_array_bucket_number(session):
    values = [-32769, -1, 0, 1, 32768, 32769, 100000]
    df = session.create_dataframe(values, schema=["v"])
    bitmaps = df.group_by(bitmap_bucket_number("v").alias("bucket")).agg(
        bitmap_construct_agg(bitmap_bit_position("v")).alias("bm")
    )
    # passing the bucket as a column name or Column restores the original values
    for bucket in ("bucket", col("bucket")):
        rows = bitmaps.select(bitmap_to_array("bm", bucket).alias("arr")).collect()
        assert sorted(v for r in rows for v in json.loads(r["ARR"])) == values

    # a constant bucket, and the default (bucket 1) when omitted
    row = (
        bitmaps.filter(col("bucket") == 2)
        .select(
            bitmap_to_array("bm").alias("default"),
            bitmap_to_array("bm", 1).alias("one"),
            bitmap_to_array("bm", 3).alias("three"),
        )
        .collect()[0]
    )
    assert json.loads(row["DEFAULT"]) == [1]
    assert json.loads(row["ONE"]) == [1]
    assert json.loads(row["THREE"]) == [65537]


@_NO_LOCAL_TESTING_FILE
def test_bitmap_absolute_position(session):
    # both sides of every bucket edge around 0, +-32768 and 65536
    values = [-32769, -32768, -32767, -1, 0, 1, 32767, 32768, 32769, 65536, 65537]
    df = session.create_dataframe(values, schema=["v"]).select(
        "v",
        bitmap_bucket_number("v").alias("bucket"),
        bitmap_bit_position("v").alias("pos"),
    )
    rows = df.select(
        "v",
        bitmap_absolute_position("bucket", "pos").alias("by_name"),
        bitmap_absolute_position(col("bucket"), col("pos")).alias("by_col"),
    ).collect()
    assert sorted(r["V"] for r in rows) == values
    for r in rows:
        assert r["BY_NAME"] == r["BY_COL"] == r["V"]

    # integer arguments, alone and mixed with a column (v = 1 has bucket 1, position 0)
    row = (
        df.filter(col("v") == 1)
        .select(
            bitmap_absolute_position(2, 1).alias("ints"),
            bitmap_absolute_position(0, 5).alias("bucket_zero"),
            bitmap_absolute_position(-1, 0).alias("bucket_negative"),
            bitmap_absolute_position("bucket", 9).alias("name_int"),
            bitmap_absolute_position(3, col("pos")).alias("int_col"),
        )
        .collect()[0]
    )
    assert row == Row(32770, -5, -32768, 10, 65537)


@_NO_LOCAL_TESTING_FILE
@pytest.mark.parametrize("func", [to_file, try_to_file])
def test_to_file_forms(session, file_stage, func):

    uri = f"@{file_stage}/doc.pdf"
    df = session.create_dataframe(
        [[f"@{file_stage}", "doc.pdf", uri]], schema=["s", "p", "u"]
    )
    row = df.select(
        func(uri).alias("uri"),
        func(f"@{file_stage}", "doc.pdf").alias("two_args"),
        func(col("s"), col("p")).alias("cols"),
        func(col("u")).alias("col_uri"),
    ).collect()[0]
    for v in row:
        assert json.loads(v)["RELATIVE_PATH"] == "doc.pdf"

    # metadata object form
    meta = json.loads(row[0])
    meta_row = df.select(func(parse_json(lit(json.dumps(meta)))).alias("f")).collect()[
        0
    ]
    assert json.loads(meta_row[0])["RELATIVE_PATH"] == "doc.pdf"


@_NO_LOCAL_TESTING_FILE
def test_try_to_file_null_and_invalid(session, file_stage):
    row = (
        session.range(1)
        .select(
            try_to_file(f"@{file_stage}", "missing.pdf").alias("missing"),
            try_to_file(f"@{file_stage}/missing.pdf").alias("missing_uri"),
            try_to_file(lit(None).cast("string")).alias("null_input"),
            try_to_file(parse_json(lit('{"STAGE": "x"}'))).alias("bad_metadata"),
        )
        .collect()[0]
    )
    assert all(v is None for v in row)

    # to_file raises for the same invalid input
    with pytest.raises(SnowparkSQLException):
        session.range(1).select(to_file(f"@{file_stage}", "missing.pdf")).collect()


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="context functions are not supported in local testing",
)
def test_sys_context_functions(session):
    from snowflake.snowpark.functions import (
        getvariable,
        is_instance_role_in_session,
        is_organization_user_group_in_session,
        sys_context,
    )

    df = session.create_dataframe([1])
    # property, function with argument and cast
    res = df.select(
        sys_context("SNOWFLAKE$ENVIRONMENT", "REGION").alias("region"),
        sys_context("SNOWFLAKE$SESSION", "IS_ROLE_ACTIVATED", "PUBLIC")
        .cast("boolean")
        .alias("public"),
        sys_context("SNOWFLAKE$SESSION", "IS_ROLE_ACTIVATED", lit("NO_SUCH_ROLE_X"))
        .cast("boolean")
        .alias("missing"),
    ).collect()
    assert res[0]["REGION"]
    assert res[0]["PUBLIC"] is True
    assert res[0]["MISSING"] is False

    # without a cast, the value and its type are exactly what Snowflake returns. The type is
    # VARCHAR or BOOLEAN/NUMBER depending on the account's behavior change bundles
    uncast = df.select(
        sys_context("SNOWFLAKE$SESSION", "IS_ROLE_ACTIVATED", "PUBLIC"),
        sys_context(lit("SNOWFLAKE$SESSION"), lit("ID")),
    ).collect()[0]
    expected = session.sql(
        "select sys_context('SNOWFLAKE$SESSION', 'IS_ROLE_ACTIVATED', 'PUBLIC'),"
        " sys_context('SNOWFLAKE$SESSION', 'ID')"
    ).collect()[0]
    assert [(type(v), v) for v in uncast] == [(type(v), v) for v in expected]
    assert str(uncast[0]).upper() == "TRUE"

    # a single role in SNOWFLAKE$CURRENT can be a column
    roles = session.create_dataframe([["PUBLIC"], ["NO_SUCH_ROLE_X"]], schema=["r"])
    activated = sys_context("SNOWFLAKE$CURRENT", "IS_ROLE_ACTIVATED", col("r")).cast(
        "boolean"
    )
    Utils.check_answer(
        roles.select("r", activated),
        [Row("PUBLIC", True), Row("NO_SUCH_ROLE_X", False)],
    )
    Utils.check_answer(roles.filter(activated), [Row("PUBLIC")])

    # session variables set by the SET_SYS_CONTEXT procedure
    namespace = f"snowpark_ns_{Utils.random_alphanumeric_str(6)}"
    assert df.select(sys_context(namespace, "k")).collect()[0][0] is None
    session.call("set_sys_context", namespace, "k", "v1")
    assert df.select(sys_context(namespace, "k")).collect()[0][0] == "v1"
    assert df.select(getvariable(f"{namespace}.k")).collect()[0][0] == "v1"
    assert df.select(sys_context(namespace, "K")).collect()[0][0] is None

    # without a namespace, the key is the whole name of the session variable
    variable = f"snowpark_var_{Utils.random_alphanumeric_str(6)}"
    assert df.select(sys_context(None, variable)).collect()[0][0] is None
    session.call("set_sys_context", None, variable, "v1")
    assert df.select(sys_context(None, variable)).collect()[0][0] == "v1"

    # session attributes
    attributes = "SNOWFLAKE$SESSION_ATTRIBUTES"
    attr = f"a_{Utils.random_alphanumeric_str(6)}"
    session.call("set_sys_context", attributes, attr, "x")
    assert df.select(sys_context(attributes, attr)).collect()[0][0] == "x"

    for role in ("PUBLIC", lit("PUBLIC")):
        group = df.select(is_organization_user_group_in_session(role)).collect()
        assert group[0][0] is False

    # strings are literals, not column names, and are escaped. An instance that does not
    # exist is an error, which shows the call is generated correctly
    for instance in ("no_db.no_schema.inst", lit("no_db.no_schema.inst")):
        with pytest.raises(SnowparkSQLException, match="does not exist"):
            df.select(is_instance_role_in_session(instance, "user")).collect()
    query = df.select(is_instance_role_in_session("a'b", "user")).queries["queries"][-1]
    assert "is_instance_role_in_session('a''b', 'user')" in query


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="context functions are not supported in local testing",
)
def test_is_instance_role_in_session_with_instance(session):
    from snowflake.snowpark.functions import is_instance_role_in_session

    df = session.create_dataframe([1])
    class_name = "SNOWFLAKE.ML.TOP_INSIGHTS"
    instance = (
        f"{session.get_fully_qualified_current_schema()}"
        f".SNOWPARK_INSTANCE_{Utils.random_alphanumeric_str(10).upper()}"
    )
    try:
        session.sql(f"CREATE {class_name} {instance}()").collect()
    except SnowparkSQLException as e:
        pytest.skip(f"cannot create an instance of {class_name}: {e.message}")
    try:
        # the role that creates the instance inherits its instance roles
        for args in ((instance, "mlconsumer"), (lit(instance), lit("MLCONSUMER"))):
            assert df.select(is_instance_role_in_session(*args)).collect()[0][0] is True
        # an instance role that the class does not define is an error, not False
        with pytest.raises(SnowparkSQLException, match="does not have role"):
            df.select(is_instance_role_in_session(instance, "no_such_role")).collect()
    finally:
        session.sql(f"DROP {class_name} {instance}").collect()


@_NO_LOCAL_TESTING_FILE
@pytest.mark.parametrize(
    "pages, expected",
    [
        ([{"start": 0, "end": 1}], 1),
        ([{"start": 1, "end": 3}], 2),
        ([{"start": -1}], 1),
        ([{"start": -2}], 2),
        ([{"end": 2}], 2),
        ([{"start": 1, "end": -1}], 1),
        ([{"end": 1}, {"start": -1}], 2),
        ([{}], 3),
    ],
)
def test_fl_filter_pages(session, file_stage, pages, expected):

    f = fl_filter_pages(to_file(f"@{file_stage}/doc.pdf"), pages)
    result = (
        session.range(1).select(ai_parse_document(f, mode="OCR").alias("r")).collect()
    )
    metadata = json.loads(result[0][0])["metadata"]
    assert metadata["processedPageCount"] == expected


@_NO_LOCAL_TESTING_FILE
def test_fl_filter_pages_columns(session, file_stage):

    df = session.create_dataframe(
        [[f"@{file_stage}/doc.pdf", [{"start": 0, "end": 1}]]],
        schema=["path", "pages"],
    )
    f = fl_filter_pages(to_file(col("path")), col("pages"))
    result = df.select(ai_parse_document(f, mode="OCR").alias("r")).collect()
    assert json.loads(result[0][0])["metadata"]["processedPageCount"] == 1


@pytest.fixture
def dir_stage(session, resources_path):
    stage = Utils.random_stage_name()
    session.sql(
        f"create or replace temp stage {stage} directory = (enable = true) "
        "ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
    ).collect()
    session.file.put(
        os.path.join(resources_path, "testCSV.csv"), f"@{stage}", auto_compress=False
    )
    session.sql(f"alter stage {stage} refresh").collect()
    yield stage


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="stage file path and URL functions are not supported in local testing",
)
def test_stage_path_and_url_functions(session, dir_stage):
    stage = f"@{dir_stage}"
    row = (
        session.range(1)
        .select(
            build_stage_file_url(stage, "testCSV.csv").alias("file_url"),
            build_scoped_file_url(stage, "testCSV.csv").alias("scoped_url"),
            build_scoped_file_url(stage, "testCSV.csv", True).alias("scoped_url_pl"),
            get_presigned_url(stage, "testCSV.csv").alias("presigned"),
            get_presigned_url(stage, "testCSV.csv", 600).alias("presigned_exp"),
            get_absolute_path(stage, "testCSV.csv").alias("abs_path"),
            get_stage_location(stage).alias("location"),
        )
        .collect()[0]
    )
    assert row["FILE_URL"].endswith(f"/{dir_stage.upper()}/testCSV.csv")
    assert row["SCOPED_URL"].startswith("https://")
    assert row["SCOPED_URL_PL"].startswith("https://")
    assert row["PRESIGNED"].startswith("https://")
    assert row["PRESIGNED_EXP"].startswith("https://")
    assert row["LOCATION"].endswith("/")
    assert row["ABS_PATH"] == row["LOCATION"] + "testCSV.csv"

    # round trip, with the paths coming from a column
    df = session.create_dataframe([["testCSV.csv"]], schema=["p"])
    row = df.select(
        get_relative_path(stage, get_absolute_path(stage, col("p"))).alias("rel"),
        get_presigned_url(stage, col("p"), lit(60)).alias("presigned"),
    ).collect()[0]
    assert row["REL"] == "testCSV.csv"
    assert row["PRESIGNED"].startswith("https://")

    with pytest.raises(SnowparkSQLException, match="does not belong to stage"):
        session.range(1).select(get_relative_path(stage, "testCSV.csv")).collect()


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="stage file path and URL functions are not supported in local testing",
)
def test_stage_file_url_functions_with_directory(session, dir_stage):
    stage = f"@{dir_stage}"
    dir_df = session.directory(stage)
    rows = dir_df.select(
        col("RELATIVE_PATH"),
        build_stage_file_url(stage, col("RELATIVE_PATH")).alias("file_url"),
        build_scoped_file_url(stage, col("RELATIVE_PATH")).alias("scoped_url"),
        get_presigned_url(stage, col("RELATIVE_PATH"), 600).alias("presigned"),
        get_relative_path(stage, get_absolute_path(stage, col("RELATIVE_PATH"))).alias(
            "rel"
        ),
    ).collect()
    assert len(rows) == 1
    assert rows[0]["RELATIVE_PATH"] == "testCSV.csv" == rows[0]["REL"]
    assert "/api/files/" in rows[0]["FILE_URL"] and "testCSV" in rows[0]["FILE_URL"]
    assert rows[0]["SCOPED_URL"].startswith("https://")
    assert rows[0]["PRESIGNED"].startswith("https://")


def test_stage_path_and_url_functions_local_testing(session, local_testing_mode):
    if not local_testing_mode:
        pytest.skip("only checks the local testing behavior")
    df = session.create_dataframe([["a"]], schema=["p"])
    with pytest.raises(NotImplementedError):
        df.select(get_stage_location("@s")).collect()
