#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import inspect
import json
from unittest import mock

import pytest

from snowflake.snowpark._internal.data_source.custom import pyspark_compat
from snowflake.snowpark._internal.data_source.custom.conversion import (
    _arrow_type_and_converter,
    _json_dumps,
    convert_row,
    udtf_row_converters,
)
from snowflake.snowpark._internal.data_source.custom.ingestion import (
    _get_partitions,
    _resolve_udtf_packages,
    read_custom_data_source,
)
from snowflake.snowpark._internal.data_source.custom.pyspark_compat import (
    is_pyspark_class,
    is_pyspark_struct_type,
    snowpark_type_to_spark_json,
    spark_json_to_snowpark_schema,
    spark_json_to_snowpark_type,
    uses_pyspark,
    with_spark_timestamp_semantics,
)
from snowflake.snowpark._internal.data_source.datasource_partitioner import (
    DataSourcePartitioner,
)
from snowflake.snowpark.datasource import (
    DataSource,
    DataSourceLike,
    DataSourceReader,
    DataSourceReaderLike,
    DataSourceRegistration,
    _validate_data_source_class,
)
from snowflake.snowpark.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    ByteType,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    DoubleType,
    FloatType,
    GeographyType,
    IntegerType,
    LongType,
    MapType,
    ShortType,
    StringType,
    StructField,
    StructType,
    TimestampTimeZone,
    TimestampType,
    TimeType,
    VariantType,
    YearMonthIntervalType,
)

# Fake classes that look like PySpark's to Snowpark, so that these tests don't need PySpark.
_PYSPARK_MODULE = "pyspark.sql.datasource"


class FakeSparkDataSource:
    def __init__(self, options) -> None:
        self.options = options

    @classmethod
    def name(cls):
        return cls.__name__

    def schema(self):
        raise NotImplementedError

    def reader(self, schema):
        raise NotImplementedError


class FakeSparkReader:
    def partitions(self):
        raise NotImplementedError  # like PySpark 4.0

    def read(self, partition):
        raise NotImplementedError


class FakeSparkInputPartition:
    def __init__(self, value) -> None:
        self.value = value


class FakeSparkStructType:
    def __init__(self, json_value) -> None:
        self._json_value = json_value

    def jsonValue(self):
        return self._json_value


class FakeVariantVal:
    def __init__(self, json_string) -> None:
        self.json_string = json_string

    def toJson(self, zone_id="UTC"):
        return self.json_string


FakeSparkDataSource.__module__ = _PYSPARK_MODULE
FakeSparkReader.__module__ = _PYSPARK_MODULE
FakeSparkInputPartition.__module__ = _PYSPARK_MODULE
FakeSparkInputPartition.__name__ = "InputPartition"
FakeSparkStructType.__module__ = "pyspark.sql.types"
FakeSparkStructType.__name__ = "StructType"
FakeVariantVal.__name__ = "VariantVal"


class UserSparkSource(FakeSparkDataSource):
    @classmethod
    def name(cls):
        return "user_spark_source"

    def schema(self):
        return "userId INT, ts TIMESTAMP"

    def reader(self, schema):
        return UserSparkReader(schema)


class UserSparkReader(FakeSparkReader):
    def __init__(self, schema) -> None:
        self.schema = schema

    def read(self, partition):
        yield (1, None)


SPARK_SCHEMA = {
    "type": "struct",
    "fields": [
        {"name": "userId", "type": "integer", "nullable": False, "metadata": {}},
        {"name": "Mixed Case", "type": "string", "nullable": True, "metadata": {}},
        {"name": "price", "type": "decimal(12,2)", "nullable": True, "metadata": {}},
        {"name": "ts", "type": "timestamp", "nullable": True, "metadata": {}},
        {"name": "ts_ntz", "type": "timestamp_ntz", "nullable": True, "metadata": {}},
        {
            "name": "tags",
            "type": {"type": "array", "elementType": "string", "containsNull": True},
            "nullable": True,
            "metadata": {},
        },
        {
            "name": "attrs",
            "type": {
                "type": "map",
                "keyType": "string",
                "valueType": "long",
                "valueContainsNull": True,
            },
            "nullable": True,
            "metadata": {},
        },
        {
            "name": "nested",
            "type": {
                "type": "struct",
                "fields": [
                    {"name": "x", "type": "double", "nullable": True, "metadata": {}}
                ],
            },
            "nullable": True,
            "metadata": {},
        },
        {"name": "v", "type": "variant", "nullable": True, "metadata": {}},
    ],
}


def test_no_pyspark_import():
    source = inspect.getsource(pyspark_compat)
    assert "import pyspark" not in source
    assert "from pyspark" not in source


def test_detection():
    assert is_pyspark_class(FakeSparkDataSource)
    assert is_pyspark_class(UserSparkSource)
    assert not is_pyspark_class(DataSource)
    assert not is_pyspark_class(UserSparkSource({}))
    assert uses_pyspark([1, UserSparkReader(None)])
    assert not uses_pyspark([1, "a", None])
    assert is_pyspark_struct_type(FakeSparkStructType({}))
    assert not is_pyspark_struct_type(StructType([]))


@pytest.mark.parametrize(
    "spark_type, expected",
    [
        ("string", StringType()),
        ("varchar(10)", StringType(10)),
        ("char(3)", StringType(3)),
        ("binary", BinaryType()),
        ("boolean", BooleanType()),
        ("date", DateType()),
        ("timestamp", TimestampType(TimestampTimeZone.LTZ)),
        ("timestamp_ntz", TimestampType(TimestampTimeZone.NTZ)),
        ("double", DoubleType()),
        ("float", FloatType()),
        ("byte", ByteType()),
        ("short", ShortType()),
        ("integer", IntegerType()),
        ("long", LongType()),
        ("decimal", DecimalType(10, 0)),
        ("decimal(38, 18)", DecimalType(38, 18)),
        ("variant", VariantType()),
        ("time(6)", TimeType()),
        ({"type": "udt", "sqlType": "binary"}, BinaryType()),
        # collations are dropped
        ("string collate UTF8_LCASE", StringType()),
        ("string collate UNICODE_CI", StringType()),
        ("varchar(10) collate UTF8_LCASE", StringType(10)),
        ("char(3) collate UTF8_LCASE", StringType(3)),
    ],
)
def test_spark_json_to_snowpark_type(spark_type, expected):
    assert spark_json_to_snowpark_type(spark_type) == expected


@pytest.mark.parametrize(
    "spark_type",
    [
        "void",
        "calendarinterval",
        "interval",
        "interval second to day",
        "interval year to day",
        "interval day to year",
        {"type": "udt"},
        1,
    ],
)
def test_spark_json_to_snowpark_type_unsupported(spark_type):
    with pytest.raises(NotImplementedError, match="not supported"):
        spark_json_to_snowpark_type(spark_type)


def test_calendar_interval_error_explains():
    with pytest.raises(NotImplementedError, match="CalendarIntervalType.*no Snowflake"):
        spark_json_to_snowpark_type("interval")


_DAY_TIME_SUBTYPES = [
    ("interval day to second", 0, 3),
    ("interval day to minute", 0, 2),
    ("interval day to hour", 0, 1),
    ("interval day", 0, 0),
    ("interval hour to second", 1, 3),
    ("interval hour to minute", 1, 2),
    ("interval hour", 1, 1),
    ("interval minute to second", 2, 3),
    ("interval minute", 2, 2),
    ("interval second", 3, 3),
]
_YEAR_MONTH_SUBTYPES = [
    ("interval year to month", 0, 1),
    ("interval year", 0, 0),
    ("interval month", 1, 1),
]


@pytest.mark.parametrize("name, start, end", _DAY_TIME_SUBTYPES)
def test_day_time_interval_json_round_trip(name, start, end):
    datatype = spark_json_to_snowpark_type(name)
    assert datatype == DayTimeIntervalType(start, end)
    assert snowpark_type_to_spark_json(datatype) == name


@pytest.mark.parametrize("name, start, end", _YEAR_MONTH_SUBTYPES)
def test_year_month_interval_json_round_trip(name, start, end):
    datatype = spark_json_to_snowpark_type(name)
    assert datatype == YearMonthIntervalType(start, end)
    assert snowpark_type_to_spark_json(datatype) == name


def test_spark_json_to_snowpark_schema():
    schema = spark_json_to_snowpark_schema(SPARK_SCHEMA)
    assert [f.name for f in schema.fields] == [
        "USERID",
        '"Mixed Case"',
        "PRICE",
        "TS",
        "TS_NTZ",
        "TAGS",
        "ATTRS",
        "NESTED",
        "V",
    ]
    assert schema.fields[0].nullable is False
    assert schema.fields[2].datatype == DecimalType(12, 2)
    assert schema.fields[5].datatype == ArrayType(StringType())
    assert schema.fields[6].datatype == MapType(StringType(), LongType())
    assert isinstance(schema.fields[7].datatype, StructType)
    with pytest.raises(TypeError, match="struct"):
        spark_json_to_snowpark_schema("string")


def test_round_trip_keeps_names():
    schema = spark_json_to_snowpark_schema(SPARK_SCHEMA)
    assert snowpark_type_to_spark_json(schema) == SPARK_SCHEMA


def test_snowpark_type_to_spark_json():
    schema = DataSourcePartitioner.formatting_custom_schema(
        'userId INT, "Mixed" STRING, t TIME, ts TIMESTAMP_TZ'
    )
    schema.fields.extend(
        [
            StructField("a", ArrayType()),
            StructField("m", MapType(StringType(), LongType())),
        ]
    )
    spark = snowpark_type_to_spark_json(schema)
    assert [(f["name"], f["type"]) for f in spark["fields"]] == [
        ("userId", "integer"),
        ("Mixed", "string"),
        ("t", "time(6)"),
        ("ts", "timestamp"),
        (
            "a",
            {"type": "array", "elementType": "string", "containsNull": True},
        ),
        (
            "m",
            {
                "type": "map",
                "keyType": "string",
                "valueType": "long",
                "valueContainsNull": True,
            },
        ),
    ]
    with pytest.raises(NotImplementedError, match="GeographyType"):
        snowpark_type_to_spark_json(GeographyType())


def test_to_pyspark_struct_type():
    fake_types = mock.MagicMock()
    with mock.patch.dict("sys.modules", {"pyspark.sql.types": fake_types}):
        pyspark_compat.to_pyspark_struct_type(
            StructType([StructField("userId", LongType())])
        )
    fake_types.StructType.fromJson.assert_called_once_with(
        {
            "type": "struct",
            "fields": [
                {"name": "userId", "type": "long", "nullable": True, "metadata": {}}
            ],
        }
    )
    fake_types.StructType.fromJson.side_effect = ValueError("unknown type time(6)")
    with mock.patch.dict("sys.modules", {"pyspark.sql.types": fake_types}):
        with pytest.raises(NotImplementedError, match="time"):
            pyspark_compat.to_pyspark_struct_type(
                StructType([StructField("t", TimeType())])
            )


def test_with_spark_timestamp_semantics():
    schema = DataSourcePartitioner.formatting_custom_schema(
        "userId INT, a TIMESTAMP, b TIMESTAMP_NTZ, c TIMESTAMP_TZ"
    )
    converted = with_spark_timestamp_semantics(schema)
    assert [f.datatype for f in converted.fields] == [
        IntegerType(),
        TimestampType(TimestampTimeZone.LTZ),
        TimestampType(TimestampTimeZone.NTZ),
        TimestampType(TimestampTimeZone.TZ),
    ]
    assert converted.fields[0]._name == "userId"


def test_protocols():
    assert isinstance(FakeSparkDataSource({}), DataSourceLike)
    assert isinstance(FakeSparkReader(), DataSourceReaderLike)
    assert not isinstance(object(), DataSourceReaderLike)


def test_register_duck_typed_data_source():
    registration = DataSourceRegistration(mock.MagicMock())
    registration.register(UserSparkSource)
    assert registration._get("USER_SPARK_SOURCE") is UserSparkSource
    assert _validate_data_source_class(FakeSparkDataSource) == "fakesparkdatasource"
    with pytest.raises(TypeError, match="pyspark.sql.datasource.DataSource"):
        registration.register(FakeSparkReader)


def test_get_partitions():
    class NoPartitions:
        def read(self, partition):
            yield (1,)

    # like in PySpark, a reader that doesn't implement partitions() is read with None
    assert _get_partitions(FakeSparkReader()) == [None]
    assert _get_partitions(NoPartitions()) == [None]
    assert _get_partitions(type("R", (DataSourceReader,), {"read": None})()) == [None]


def test_get_partitions_accepts_pyspark_input_partitions():
    class Subclass(FakeSparkInputPartition):
        pass

    class Reader(FakeSparkReader):
        def partitions(self):
            return [FakeSparkInputPartition(1), Subclass(2)]

    partitions = _get_partitions(Reader())
    assert [p.value for p in partitions] == [1, 2]

    class BadReader(FakeSparkReader):
        def partitions(self):
            return [1]

    with pytest.raises(TypeError, match="must return a list of InputPartition"):
        _get_partitions(BadReader())


def test_resolve_udtf_packages_pyspark():
    assert _resolve_udtf_packages(None, requires_pyspark=True) == [
        "snowflake-snowpark-python",
        "pyspark",
    ]
    assert _resolve_udtf_packages(["pyspark==4.2.0"], requires_pyspark=True) == [
        "pyspark==4.2.0",
        "snowflake-snowpark-python",
    ]


def test_variant_and_spark_row_to_json():
    class FakeSparkRow(tuple):
        def __new__(cls, **kwargs):
            row = tuple.__new__(cls, kwargs.values())
            row.__fields__ = list(kwargs.keys())
            return row

    value = {"v": FakeVariantVal('{"a": [1, null]}'), "r": FakeSparkRow(x=1)}
    assert json.loads(_json_dumps(value)) == {"v": {"a": [1, None]}, "r": {"x": 1}}
    schema = StructType([StructField("V", VariantType())])
    assert convert_row(
        (FakeVariantVal("null"),), udtf_row_converters(schema), schema.fields, 0
    ) == (None,)
    assert _json_dumps(FakeVariantVal("null")) is None


def _read_with_mock_session(data_source_cls, user_schema=None):
    session = mock.MagicMock()
    fake_types = mock.MagicMock()
    fake_types.StructType.fromJson.side_effect = FakeSparkStructType
    with mock.patch.dict("sys.modules", {"pyspark.sql.types": fake_types}), mock.patch(
        "snowflake.snowpark._internal.data_source.custom.ingestion._local_ingestion"
    ) as local_ingestion, mock.patch(
        "snowflake.snowpark._internal.data_source.custom.ingestion.set_api_call_source"
    ):
        read_custom_data_source(session, data_source_cls, {}, user_schema)
    return local_ingestion.call_args.args


def test_read_pyspark_data_source_schema():
    _, reader, partitions, schema, *_ = _read_with_mock_session(UserSparkSource)
    assert partitions == [None]
    assert schema.fields[1].datatype == TimestampType(TimestampTimeZone.LTZ)
    # reader() receives a pyspark.sql.types.StructType with the original field names
    assert isinstance(reader.schema, FakeSparkStructType)
    assert [f["name"] for f in reader.schema.jsonValue()["fields"]] == [
        "userId",
        "ts",
    ]


def test_read_pyspark_data_source_struct_type_schema():
    spark_schema = FakeSparkStructType(SPARK_SCHEMA)

    class StructSchemaSource(UserSparkSource):
        def schema(self):
            return spark_schema

    _, reader, _, schema, *_ = _read_with_mock_session(StructSchemaSource)
    # the StructType returned by schema() is passed to reader() as is
    assert reader.schema is spark_schema
    assert schema == spark_json_to_snowpark_schema(SPARK_SCHEMA)


def test_read_pyspark_data_source_not_implemented():
    with pytest.raises(NotImplementedError, match="only supports batch reads"):
        _read_with_mock_session(FakeSparkDataSource, "id INT")


def test_spark_rows_in_semi_structured_columns():
    class FakeSparkRow(tuple):
        def __new__(cls, **kwargs):
            row = tuple.__new__(cls, kwargs.values())
            row.__fields__ = list(kwargs.keys())
            return row

    def convert(datatype, value):
        return _arrow_type_and_converter(datatype)[1](value)

    struct = StructType([StructField("X", LongType())])
    # a Row with field names is an object, which a struct accepts and an array doesn't
    assert json.loads(convert(struct, FakeSparkRow(X=1))) == {"X": 1}
    with pytest.raises(ValueError, match="which"):
        convert(ArrayType(), FakeSparkRow(X=1))


def test_pyspark_interval_and_collated_schema():
    pyspark_types = pytest.importorskip("pyspark.sql.types")
    spark_schema = pyspark_types.StructType(
        [
            pyspark_types.StructField(
                "a", pyspark_types.StringType("UTF8_LCASE"), False
            ),
            pyspark_types.StructField("b", pyspark_types.DayTimeIntervalType(0, 1)),
            pyspark_types.StructField("c", pyspark_types.YearMonthIntervalType(1, 1)),
        ]
    )
    schema = pyspark_compat.pyspark_struct_type_to_snowpark(spark_schema)
    assert [f.datatype for f in schema.fields] == [
        StringType(),
        DayTimeIntervalType(0, 1),
        YearMonthIntervalType(1, 1),
    ]
    back = pyspark_compat.to_pyspark_struct_type(schema)
    assert back["b"].dataType == pyspark_types.DayTimeIntervalType(0, 1)
    assert back["c"].dataType == pyspark_types.YearMonthIntervalType(1, 1)
    for spark_type in (pyspark_types.CalendarIntervalType(), pyspark_types.NullType()):
        with pytest.raises(NotImplementedError, match="not supported"):
            pyspark_compat.pyspark_struct_type_to_snowpark(
                pyspark_types.StructType([pyspark_types.StructField("x", spark_type)])
            )


def test_time_columns_need_pyspark_4_1():
    schema = StructType(
        [
            StructField("id", LongType()),
            StructField("arr", ArrayType(TimeType())),
        ]
    )
    fake_types = mock.MagicMock(spec=["StructType"])
    with mock.patch.dict("sys.modules", {"pyspark.sql.types": fake_types}):
        with pytest.raises(
            NotImplementedError, match="Column ARR.*PySpark 4.1 or later"
        ):
            pyspark_compat.to_pyspark_struct_type(schema)
        fake_types.StructType.fromJson.assert_not_called()
        # schemas without TIME still convert
        pyspark_compat.to_pyspark_struct_type(
            StructType([StructField("id", LongType())])
        )
    # a PySpark with TimeType converts the schema
    fake_types = mock.MagicMock()
    with mock.patch.dict("sys.modules", {"pyspark.sql.types": fake_types}):
        pyspark_compat.to_pyspark_struct_type(schema)
    fake_types.StructType.fromJson.assert_called_once()


def test_time_columns_with_installed_pyspark():
    pyspark_types = pytest.importorskip("pyspark.sql.types")
    schema = StructType([StructField("t", MapType(StringType(), TimeType()))])
    if hasattr(pyspark_types, "TimeType"):
        pyspark_compat.to_pyspark_struct_type(schema)
    else:
        with pytest.raises(NotImplementedError, match="Column T.*PySpark 4.1"):
            pyspark_compat.to_pyspark_struct_type(schema)


def test_failed_schema_conversion_names_the_error():
    fake_types = mock.MagicMock()
    fake_types.StructType.fromJson.side_effect = ValueError()
    with mock.patch.dict("sys.modules", {"pyspark.sql.types": fake_types}):
        with pytest.raises(NotImplementedError, match="ValueError: .*Spark JSON is"):
            pyspark_compat.to_pyspark_struct_type(
                StructType([StructField("g", LongType())])
            )


def test_reader_errors_are_only_translated_for_the_pyspark_base_class():
    class NoReader(FakeSparkDataSource):
        pass

    with pytest.raises(NotImplementedError, match="only supports batch reads"):
        _read_with_mock_session(NoReader, "id INT")

    class FailingReader(FakeSparkDataSource):
        def reader(self, schema):
            raise NotImplementedError("unsupported option")

    with pytest.raises(NotImplementedError, match="^unsupported option$"):
        _read_with_mock_session(FailingReader, "id INT")

    class SubclassOfImplementer(UserSparkSource):
        pass

    _read_with_mock_session(SubclassOfImplementer)


def test_with_spark_timestamp_semantics_is_recursive():
    ts = TimestampType()
    schema = StructType(
        [
            StructField("a", ArrayType(ts, contains_null=False), False),
            StructField("m", MapType(StringType(), ts, value_contains_null=False)),
            StructField(
                "s",
                StructType(
                    [
                        StructField("ts", ts, False),
                        StructField("ntz", TimestampType(TimestampTimeZone.NTZ)),
                        StructField("inner", ArrayType(MapType(ts, ts))),
                    ]
                ),
            ),
            StructField("plain", ArrayType()),
        ]
    )
    ltz = TimestampType(TimestampTimeZone.LTZ)
    a, m, s, plain = with_spark_timestamp_semantics(schema).fields
    assert a.datatype == ArrayType(ltz, contains_null=False) and a.nullable is False
    assert a.datatype.contains_null is False
    assert m.datatype == MapType(StringType(), ltz, value_contains_null=False)
    assert m.datatype.value_contains_null is False
    fields = s.datatype.fields
    assert [f._name for f in fields] == ["ts", "ntz", "inner"]
    assert fields[0].datatype == ltz and fields[0].nullable is False
    assert fields[1].datatype == TimestampType(TimestampTimeZone.NTZ)
    assert fields[2].datatype == ArrayType(MapType(ltz, ltz))
    assert plain.datatype == ArrayType()


@pytest.mark.parametrize(
    "ddl, expected",
    [
        ("a int, b string", "a int, b string"),
        ("`my col` int, `Mixed` string, b int", '"my col" int, Mixed string, b int'),
        # StructType.toDDL() quotes all names, and plain ones stay plain names, like in Spark
        ("`a` int, `B_1$` string, `x y` int", 'a int, B_1$ string, "x y" int'),
        ("`s` struct<`a`: int, `b c`: int>", 's struct<a: int, "b c": int>'),
        ("`1a` int, `a-b` int", '"1a" int, "a-b" int'),
        ("a string collate UTF8_LCASE, b int", "a string, b int"),
        ("a string COLLATE icu.en_US NOT NULL", "a string NOT NULL"),
        ("a array<string collate UTF8_LCASE>", "a array<string>"),
        ("`collate x` string collate UTF8_LCASE", '"collate x" string'),
        (
            "a int COMMENT 'x collate y', collate int",
            "a int COMMENT 'x collate y', collate int",
        ),
        ("`a``b` int", '"a`b" int'),
        ('`q"r` int', '"q""r" int'),
        ("`x,y: z` int, s struct<`i j`: int>", '"x,y: z" int, s struct<"i j": int>'),
        ("a int COMMENT 'it''s `x`'", "a int COMMENT 'it''s `x`'"),
    ],
)
def test_spark_ddl_backticks(ddl, expected):
    assert pyspark_compat.spark_ddl_to_snowflake_ddl(ddl) == expected


@pytest.mark.parametrize("ddl", ["`a int", "`` int"])
def test_spark_ddl_backticks_invalid(ddl):
    with pytest.raises(ValueError, match="backtick|empty"):
        pyspark_compat.spark_ddl_to_snowflake_ddl(ddl)


def test_read_pyspark_ddl_with_backticks():
    class BacktickSource(UserSparkSource):
        def schema(self):
            return (
                "`my col` int, `Mixed` string, `a``b` int, b int, s struct<`x y`: int>"
            )

    _, reader, _, schema, *_ = _read_with_mock_session(BacktickSource)
    assert [f.name for f in schema.fields] == [
        '"my col"',
        "MIXED",
        '"a`b"',
        "B",
        "S",
    ]
    assert [f["name"] for f in reader.schema.jsonValue()["fields"]] == [
        "my col",
        "Mixed",
        "a`b",
        "b",
        "s",
    ]
    # a user schema string is converted too
    _, reader, _, schema, *_ = _read_with_mock_session(UserSparkSource, "`x y` int")
    assert [f.name for f in schema.fields] == ['"x y"']


def test_backtick_names_that_differ_in_case_are_duplicates():
    class DuplicateSource(UserSparkSource):
        def schema(self):
            return "x int, `X` int"

    with pytest.raises(ValueError, match="more than one column named X"):
        _read_with_mock_session(DuplicateSource)


def test_collated_ddl_string():
    class CollatedSource(UserSparkSource):
        def schema(self):
            return "a string collate UTF8_LCASE, b int"

    _, _, _, schema, *_ = _read_with_mock_session(CollatedSource)
    assert [f.datatype for f in schema.fields] == [StringType(), IntegerType()]


def test_spark_timestamp_semantics_apply_to_ddl_strings_only():
    _, _, _, schema, *_ = _read_with_mock_session(UserSparkSource)
    assert schema.fields[1].datatype == TimestampType(TimestampTimeZone.LTZ)
    _, _, _, schema, *_ = _read_with_mock_session(UserSparkSource, "ts TIMESTAMP")
    assert schema.fields[0].datatype == TimestampType(TimestampTimeZone.LTZ)

    snowpark_schema = StructType(
        [
            StructField("a", TimestampType()),
            StructField("b", TimestampType(TimestampTimeZone.NTZ)),
        ]
    )
    _, _, _, schema, *_ = _read_with_mock_session(UserSparkSource, snowpark_schema)
    assert [f.datatype for f in schema.fields] == [
        TimestampType(TimestampTimeZone.NTZ),
        TimestampType(TimestampTimeZone.NTZ),
    ]

    class StructTypeSource(UserSparkSource):
        def schema(self):
            return FakeSparkStructType(
                {
                    "type": "struct",
                    "fields": [
                        {
                            "name": "t",
                            "type": "timestamp",
                            "nullable": True,
                            "metadata": {},
                        }
                    ],
                }
            )

    _, _, _, schema, *_ = _read_with_mock_session(StructTypeSource)
    assert schema.fields[0].datatype == TimestampType(TimestampTimeZone.LTZ)


def test_reader_not_implemented_message_mentions_streaming_only_for_streaming_sources():
    class NoReader(FakeSparkDataSource):
        pass

    with pytest.raises(NotImplementedError) as info:
        _read_with_mock_session(NoReader, "id INT")
    assert "only supports batch reads of PySpark data sources." in str(info.value)
    assert "streaming" not in str(info.value)

    class StreamingOnly(FakeSparkDataSource):
        def streamReader(self, schema):
            raise NotImplementedError

    with pytest.raises(NotImplementedError, match="only has streaming readers"):
        _read_with_mock_session(StreamingOnly, "id INT")


def _reader_with_schema(schema, *more_schemas):
    from snowflake.snowpark.dataframe_reader import DataFrameReader

    session = mock.MagicMock()
    reader = DataFrameReader(session, _emit_ast=False)
    reader.schema(schema, _emit_ast=False)
    for more in more_schemas:
        reader.schema(more, _emit_ast=False)
    return reader


def _loaded_schema(reader, data_source_cls):
    reader._custom_data_source_cls = data_source_cls
    with mock.patch(
        "snowflake.snowpark._internal.data_source.custom.ingestion.read_custom_data_source"
    ) as read:
        reader._load_custom_data_source(None, _emit_ast=False)
    return read.call_args.args[3]


def test_dataframe_reader_keeps_the_ddl_string_for_pyspark_sources():
    ddl = "`a b` int, ts timestamp"
    reader = _reader_with_schema(ddl)
    # other readers get the schema parsed as before
    assert isinstance(reader._user_schema, StructType)
    assert reader._user_schema_string == ddl
    assert _loaded_schema(reader, UserSparkSource) == ddl
    # a data source that doesn't use PySpark gets the schema parsed by Snowpark

    class NativeSource:
        pass

    assert _loaded_schema(reader, NativeSource) is reader._user_schema
    # a StructType replaces the string
    struct = StructType([StructField("x", LongType())])
    reader = _reader_with_schema(ddl, struct)
    assert reader._user_schema_string is None
    assert _loaded_schema(reader, UserSparkSource) is struct


def test_pyspark_sources_read_ddl_strings_of_dataframe_reader_with_spark_rules():
    for ddl, fields in [
        ("`a b` int, ts timestamp", ['"a b"', "TS"]),
        ("a int, ts timestamp", ["A", "TS"]),
        ("a string collate UTF8_LCASE", ["A"]),
    ]:
        reader = _reader_with_schema(ddl)
        _, _, _, schema, *_ = _read_with_mock_session(
            UserSparkSource, _loaded_schema(reader, UserSparkSource)
        )
        assert [f.name for f in schema.fields] == fields
        if "timestamp" in ddl:
            assert schema.fields[1].datatype == TimestampType(TimestampTimeZone.LTZ)
        if "collate" in ddl:
            assert schema.fields[0].datatype == StringType()


def test_ddl_strings_that_only_spark_accepts_fail_for_other_readers():
    ddl = "a string collate UTF8_LCASE"
    with pytest.raises(ValueError) as expected:
        DataSourcePartitioner.formatting_custom_schema(ddl)
    reader = _reader_with_schema(ddl)  # no error yet
    with pytest.raises(ValueError) as error:
        reader._user_schema
    assert str(error.value) == str(expected.value)

    class NativeSource:
        pass

    with pytest.raises(ValueError, match="not a supported type"):
        _loaded_schema(reader, NativeSource)
    # an invalid string for Spark too raises at once, with the original error
    with pytest.raises(ValueError, match="not a supported type"):
        _reader_with_schema("a nosuchtype collate x")
    # a new schema clears the error
    reader.schema(StructType([StructField("x", LongType())]), _emit_ast=False)
    assert reader._user_schema is not None


def test_interval_ddl_strings():
    schema = DataSourcePartitioner.formatting_custom_schema(
        "a interval day to hour, b interval year, c decimal(10)"
    )
    assert [f.datatype for f in schema.fields] == [
        DayTimeIntervalType(0, 1),
        YearMonthIntervalType(0, 0),
        DecimalType(10, 0),
    ]


@pytest.mark.parametrize(
    "ddl, expected",
    [
        ("a decimal", "a decimal(10, 0)"),
        ("a DEC, b Numeric NOT NULL", "a decimal(10, 0), b decimal(10, 0) NOT NULL"),
        (
            "a array<decimal>, m map<string, decimal>, s struct<x: decimal>",
            "a array<decimal(10, 0)>, m map<string, decimal(10, 0)>, "
            "s struct<x: decimal(10, 0)>",
        ),
        ("a decimal COMMENT 'decimal'", "a decimal(10, 0) COMMENT 'decimal'"),
        (
            "a decimal(5), b decimal(5, 2), c number",
            "a decimal(5), b decimal(5, 2), c number",
        ),
        ("decimal int, `numeric` string", "decimal int, numeric string"),
        ("a int, decimal decimal", "a int, decimal decimal(10, 0)"),
    ],
)
def test_bare_decimals_follow_spark(ddl, expected):
    assert pyspark_compat.spark_ddl_to_snowflake_ddl(ddl) == expected


def test_reader_receives_decimal_10_0_for_bare_decimal():
    class DecimalSource(UserSparkSource):
        def schema(self):
            return "a decimal, b decimal(5, 2)"

    _, reader, _, schema, *_ = _read_with_mock_session(DecimalSource)
    assert [f.datatype for f in schema.fields] == [
        DecimalType(10, 0),
        DecimalType(5, 2),
    ]
    assert [f["type"] for f in reader.schema.jsonValue()["fields"]] == [
        "decimal(10,0)",
        "decimal(5,2)",
    ]


def test_default_timestamps_of_snowpark_schemas_are_ntz_for_pyspark_sources():
    snowpark_schema = StructType(
        [
            StructField("a", TimestampType()),
            StructField("b", ArrayType(TimestampType())),
            StructField("c", TimestampType(TimestampTimeZone.TZ)),
        ]
    )
    _, reader, _, schema, *_ = _read_with_mock_session(UserSparkSource, snowpark_schema)
    ntz = TimestampType(TimestampTimeZone.NTZ)
    assert schema.fields[0].datatype == ntz
    assert schema.fields[1].datatype == ArrayType(ntz)
    assert schema.fields[2].datatype == TimestampType(TimestampTimeZone.TZ)
    # the reader's schema agrees with the column
    types = [f["type"] for f in reader.schema.jsonValue()["fields"]]
    assert types[0] == "timestamp_ntz"
    assert types[1]["elementType"] == "timestamp_ntz"


def test_deferred_ddl_errors_are_not_recorded_in_the_ast():
    from snowflake.snowpark.dataframe_reader import DataFrameReader

    reader = DataFrameReader(mock.MagicMock(), _emit_ast=False)
    with mock.patch(
        "snowflake.snowpark.dataframe_reader.build_proto_from_struct_type"
    ) as build:
        reader._ast = mock.MagicMock()
        # pass _emit_ast, as it defaults to whether AST is enabled, which it's not on most CI jobs
        reader.schema("a string collate UTF8_LCASE", _emit_ast=True)
        build.assert_not_called()
        reader.schema("a int", _emit_ast=True)
        build.assert_called_once()


@pytest.mark.parametrize(
    "ddl, expected",
    [
        ("a\tint", "a int"),
        ("a\n  int,\n\tb   string", "a int, b string"),
        (
            "a real, b REAL not null, c array<real>",
            "a float, b float not null, c array<float>",
        ),
        ("real int, `real` string", "real int, real string"),
        ("'x\ty'", "'x\ty'"),
    ],
)
def test_spark_ddl_whitespace_and_real(ddl, expected):
    assert pyspark_compat.spark_ddl_to_snowflake_ddl(ddl) == expected


def test_spark_ddl_unsupported_types():
    for ddl in ("a void", "a array<void>", "a int, b VOID NOT NULL"):
        with pytest.raises(NotImplementedError, match="void.*not supported"):
            pyspark_compat.spark_ddl_to_snowflake_ddl(ddl)
    for ddl in ("a interval", "a map<string, interval>"):
        with pytest.raises(
            NotImplementedError, match="CalendarIntervalType.*no Snowflake"
        ):
            pyspark_compat.spark_ddl_to_snowflake_ddl(ddl)
    # names are not types
    assert (
        pyspark_compat.spark_ddl_to_snowflake_ddl("void int, interval day")
        == "void int, interval day"
    )
    assert (
        pyspark_compat.spark_ddl_to_snowflake_ddl("a interval day to hour")
        == "a interval day to hour"
    )


def test_pyspark_ddl_errors_name_the_original_text():
    class BadSource(UserSparkSource):
        def schema(self):
            return "t int,\tm interval month to year"

    with pytest.raises(ValueError, match="m interval month to year"):
        _read_with_mock_session(BadSource)

    class TabSource(UserSparkSource):
        def schema(self):
            return "a\tint, r\treal"

    _, _, _, schema, *_ = _read_with_mock_session(TabSource)
    assert [f.datatype for f in schema.fields] == [IntegerType(), FloatType()]

    class VoidSource(UserSparkSource):
        def schema(self):
            return "t void"

    with pytest.raises(NotImplementedError, match="void"):
        _read_with_mock_session(VoidSource)


@pytest.mark.parametrize(
    "ddl, expected",
    [
        ('a int COMMENT "x, y", b string', "a int COMMENT 'x, y', b string"),
        (
            'a int COMMENT "it\'s \\"q\\" a""b  c", b int',
            "a int COMMENT 'it''s \"q\" a\"b  c', b int",
        ),
        ('a int comment "x\\\\y"', "a int comment 'x\\\\y'"),
        # identifiers are not literals
        ('`c"d` int COMMENT "z"', '"c""d" int COMMENT \'z\''),
        (
            'a decimal COMMENT "decimal  collate x"',
            "a decimal(10, 0) COMMENT 'decimal  collate x'",
        ),
    ],
)
def test_spark_ddl_double_quoted_comments(ddl, expected):
    assert pyspark_compat.spark_ddl_to_snowflake_ddl(ddl) == expected
    DataSourcePartitioner.formatting_custom_schema(expected)  # parses


def test_spark_ddl_unterminated_double_quoted_comment():
    with pytest.raises(ValueError, match="COMMENT literal without a closing quote"):
        pyspark_compat.spark_ddl_to_snowflake_ddl('a int COMMENT "x')
