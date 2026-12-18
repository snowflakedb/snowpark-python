#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
"""Data sources written with PySpark, read by Snowpark without changes."""
import datetime
import decimal
import json

import pytest

from snowflake.snowpark import Row as SnowparkRow
from snowflake.snowpark.types import (
    ArrayType,
    DayTimeIntervalType,
    DecimalType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampTimeZone,
    TimestampType,
    VariantType,
    YearMonthIntervalType,
)

try:
    import pyarrow as pa
except ImportError:
    pa = None

pyspark_datasource = pytest.importorskip("pyspark.sql.datasource")

from pyspark.sql import Row  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    ArrayType as SparkArrayType,
    DayTimeIntervalType as SparkDayTimeIntervalType,
    DecimalType as SparkDecimalType,
    IntegerType as SparkIntegerType,
    MapType as SparkMapType,
    StringType as SparkStringType,
    StructField as SparkStructField,
    StructType as SparkStructType,
    TimestampType as SparkTimestampType,
    VariantType as SparkVariantType,
    VariantVal,
    YearMonthIntervalType as SparkYearMonthIntervalType,
)

pytestmark = [
    pytest.mark.skipif(pa is None, reason="pyarrow is not installed"),
    pytest.mark.skipif(
        "config.getoption('local_testing_mode', default=False)",
        reason="feature not available in local testing",
    ),
]

TS = datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)


class SparkUsersDataSource(pyspark_datasource.DataSource):
    """A PySpark data source returning a DDL schema with mixed-case names."""

    @classmethod
    def name(cls):
        return "spark_users"

    def schema(self):
        return "userId INT, userName STRING, createdAt TIMESTAMP"

    def reader(self, schema):
        assert isinstance(schema, SparkStructType)
        return SparkUsersReader(schema, int(self.options.get("n", 4)))


class SparkUsersReader(pyspark_datasource.DataSourceReader):
    def __init__(self, schema, n) -> None:
        self.field_names = schema.fieldNames()
        self.n = n

    def partitions(self):
        return [pyspark_datasource.InputPartition(i) for i in range(0, self.n, 2)]

    def read(self, partition):
        # not an assert, which pytest rewrites to depend on _pytest in the UDTF
        if self.field_names != ["userId", "userName", "createdAt"]:
            raise ValueError(f"unexpected schema {self.field_names}")
        for i in range(partition.value, min(partition.value + 2, self.n)):
            yield Row(userName=f"user {i}", createdAt=TS, userId=i)


class SparkTypesDataSource(pyspark_datasource.DataSource):
    """A PySpark data source returning a StructType schema, with the default partitions()."""

    def schema(self):
        return SparkStructType(
            [
                SparkStructField("id", SparkIntegerType()),
                SparkStructField("price", SparkDecimalType(10, 2)),
                SparkStructField("tags", SparkArrayType(SparkStringType())),
                SparkStructField(
                    "attrs", SparkMapType(SparkStringType(), SparkIntegerType())
                ),
                SparkStructField("v", SparkVariantType()),
                SparkStructField("ts", SparkTimestampType()),
            ]
        )

    def reader(self, schema):
        return SparkTypesReader()


class SparkTypesReader(pyspark_datasource.DataSourceReader):
    def read(self, partition):
        yield (
            1,
            decimal.Decimal("1.25"),
            ["a", "b"],
            {"k": 1},
            VariantVal.parseJson('{"nested": [1, 2]}'),
            TS,
        )
        yield Row(
            id=2,
            price=None,
            tags=None,
            attrs=None,
            v=VariantVal.parseJson("null"),
            ts=None,
        )


@pytest.fixture(scope="module")
def external_access_integration(session):
    integrations = session.sql("show external access integrations").collect()
    if not integrations:
        pytest.skip("no external access integration is available")
    return integrations[0]["name"]


def _expected_users(n):
    return [SnowparkRow(USERID=i, USERNAME=f"user {i}", CREATEDAT=TS) for i in range(n)]


def _check_types(df):
    assert [type(f.datatype) for f in df.schema.fields] == [
        LongType,
        DecimalType,
        ArrayType,
        MapType,
        VariantType,
        TimestampType,
    ]
    assert df.schema.fields[1].datatype == DecimalType(10, 2)
    assert df.schema.fields[5].datatype == TimestampType(TimestampTimeZone.LTZ)
    rows = df.sort("id").collect()
    assert rows[0]["ID"] == 1
    assert rows[0]["PRICE"] == decimal.Decimal("1.25")
    assert json.loads(rows[0]["TAGS"]) == ["a", "b"]
    assert json.loads(rows[0]["ATTRS"]) == {"k": 1}
    assert json.loads(rows[0]["V"]) == {"nested": [1, 2]}
    assert rows[0]["TS"] == TS
    assert list(rows[1]) == [2, None, None, None, None, None]


def _read_users(session, **options):
    session.datasource.register(SparkUsersDataSource)
    try:
        df = session.read.format("spark_users").options(options).load()
        assert df.schema.names == ["USERID", "USERNAME", "CREATEDAT"]
        assert df.schema.fields[2].datatype == TimestampType(TimestampTimeZone.LTZ)
        assert df.sort("userId").collect() == _expected_users(4)
    finally:
        session.datasource.unregister("spark_users")


def test_pyspark_data_source_local_ingestion(session):
    _read_users(session)


def test_pyspark_data_source_types_local_ingestion(session):
    _check_types(session.read.format(SparkTypesDataSource).load())


def test_pyspark_user_schema(session):
    # a Snowpark schema is passed to reader() as a PySpark schema
    schema = StructType(
        [
            StructField("userId", IntegerType()),
            StructField("userName", StringType()),
            StructField("createdAt", TimestampType(TimestampTimeZone.LTZ)),
        ]
    )
    df = session.read.format(SparkUsersDataSource).schema(schema).load()
    assert df.sort("userId").collect() == _expected_users(4)


def test_pyspark_data_source_udtf_ingestion(session, external_access_integration):
    _read_users(
        session,
        **{"snowpark.external_access_integration": external_access_integration},
    )


def test_pyspark_data_source_types_udtf_ingestion(session, external_access_integration):
    _check_types(
        session.read.format(SparkTypesDataSource)
        .option("snowpark.external_access_integration", external_access_integration)
        .load()
    )


class SparkIntervalsDataSource(pyspark_datasource.DataSource):
    """A PySpark data source with a collated string and interval columns."""

    def schema(self):
        return SparkStructType(
            [
                SparkStructField("id", SparkIntegerType()),
                SparkStructField("name", SparkStringType("UTF8_LCASE")),
                SparkStructField("dt", SparkDayTimeIntervalType()),
                SparkStructField("dh", SparkDayTimeIntervalType(0, 1)),
                SparkStructField("ym", SparkYearMonthIntervalType()),
                SparkStructField("m", SparkYearMonthIntervalType(1, 1)),
            ]
        )

    def reader(self, schema):
        assert isinstance(schema["dh"].dataType, SparkDayTimeIntervalType)
        return SparkIntervalsReader()


class SparkIntervalsReader(pyspark_datasource.DataSourceReader):
    def read(self, partition):
        yield (
            1,
            "Mixed",
            datetime.timedelta(days=1, hours=2, microseconds=3),
            datetime.timedelta(days=-2, hours=-3),
            14,
            -14,
        )
        yield (2, None, None, None, None, None)


def _check_intervals(df):
    types = [f.datatype for f in df.schema.fields]
    assert isinstance(types.pop(1), StringType)  # without a collation
    assert types == [
        LongType(),
        DayTimeIntervalType(0, 3),
        DayTimeIntervalType(0, 1),
        YearMonthIntervalType(0, 1),
        YearMonthIntervalType(1, 1),
    ]
    r1, r2 = df.sort("id").collect()
    assert r1["NAME"] == "Mixed"
    assert r1["DT"] == datetime.timedelta(days=1, hours=2, microseconds=3)
    assert r1["DH"] == datetime.timedelta(days=-2, hours=-3)
    assert r1["YM"] == "+1-02"
    assert r1["M"] == "-14"
    assert list(r2)[1:] == [None] * 5


def test_pyspark_intervals_and_collations_local_ingestion(session):
    _check_intervals(session.read.format(SparkIntervalsDataSource).load())


def test_pyspark_intervals_and_collations_udtf_ingestion(
    session, external_access_integration
):
    _check_intervals(
        session.read.format(SparkIntervalsDataSource)
        .option("snowpark.external_access_integration", external_access_integration)
        .load()
    )


class SparkBacktickDataSource(pyspark_datasource.DataSource):
    """A PySpark data source whose DDL schema has backtick-quoted names."""

    def schema(self):
        # like StructType.toDDL(), which quotes all names
        return "`my col` int, `Mixed` string, `b` int"

    def reader(self, schema):
        return SparkBacktickReader(schema.fieldNames())


class SparkBacktickReader(pyspark_datasource.DataSourceReader):
    def __init__(self, names) -> None:
        self.names = names

    def read(self, partition):
        if self.names != ["my col", "Mixed", "b"]:
            raise ValueError(f"unexpected schema {self.names}")
        yield (1, "m", 2)


def test_pyspark_ddl_with_backticks(session, external_access_integration):
    for options in (
        {},
        {"snowpark.external_access_integration": external_access_integration},
    ):
        df = session.read.format(SparkBacktickDataSource).options(options).load()
        assert df.schema.names == ['"my col"', "MIXED", "B"]
        assert df.collect() == [SnowparkRow(**{"my col": 1, "MIXED": "m", "B": 2})]


class SparkSchemaDataSource(pyspark_datasource.DataSource):
    """A PySpark data source whose schema comes from DataFrameReader.schema()."""

    def reader(self, schema):
        return SparkSchemaReader(schema.fieldNames())


class SparkSchemaReader(pyspark_datasource.DataSourceReader):
    def __init__(self, names) -> None:
        self.names = names

    def read(self, partition):
        if self.names != ["a b", "ts"]:
            raise ValueError(f"unexpected schema {self.names}")
        yield (1, TS)


def test_pyspark_ddl_string_schema_follows_spark(session, external_access_integration):
    for options in (
        {},
        {"snowpark.external_access_integration": external_access_integration},
    ):
        df = (
            session.read.format(SparkSchemaDataSource)
            .schema("`a b` int, ts timestamp")
            .options(options)
            .load()
        )
        assert df.schema.names == ['"a b"', "TS"]
        # TIMESTAMP is read as TIMESTAMP_LTZ, like in Spark
        assert df.schema.fields[1].datatype == TimestampType(TimestampTimeZone.LTZ)
        assert df.collect() == [SnowparkRow(**{"a b": 1, "TS": TS})]
