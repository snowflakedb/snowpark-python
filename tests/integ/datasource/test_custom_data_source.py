#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import datetime
import decimal
import json

import pytest

from snowflake.snowpark import Row
from snowflake.snowpark.functions import to_varchar
from snowflake.snowpark.datasource import DataSource, DataSourceReader, InputPartition
from snowflake.snowpark.exceptions import (
    SnowparkDataframeReaderException,
    SnowparkSQLException,
)
from snowflake.snowpark.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    DoubleType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampTimeZone,
    TimestampType,
    TimeType,
    VariantType,
    YearMonthIntervalType,
)
from tests.utils import RUNNING_ON_GH, RUNNING_ON_JENKINS

try:
    import pyarrow as pa
except ImportError:
    pa = None

pytestmark = [
    pytest.mark.skipif(pa is None, reason="pyarrow is not installed"),
    pytest.mark.skipif(
        "config.getoption('local_testing_mode', default=False)",
        reason="feature not available in local testing",
    ),
]

TZ = datetime.timezone(datetime.timedelta(hours=-8))
AWARE = datetime.datetime(2024, 1, 2, 3, 4, 5, 123456, tzinfo=TZ)
NAIVE = datetime.datetime(2024, 1, 2, 3, 4, 5, 123456)


class RangeDataSource(DataSource):
    @classmethod
    def name(cls):
        return "range_source"

    def schema(self):
        return "id INT, label STRING"

    def reader(self, schema):
        return RangeReader(
            int(self.options.get("n", 10)),
            int(self.options.get("step", 3)),
            self.options.get("fail"),
        )


class RangeReader(DataSourceReader):
    def __init__(self, n, step, fail) -> None:
        self.n = n
        self.step = step
        self.fail = fail

    def partitions(self):
        return [InputPartition(i) for i in range(0, self.n, self.step)]

    def read(self, partition):
        if partition is None:
            # the default partition, which is used when partitions() returns no partitions
            return
        for i in range(partition.value, min(partition.value + self.step, self.n)):
            if self.fail is not None and i == int(self.fail):
                raise ValueError(f"cannot read {i}")
            yield (i, f"row {i}")


def _check_range_schema(df):
    assert [(f.name, type(f.datatype)) for f in df.schema.fields] == [
        ("ID", LongType),
        ("LABEL", StringType),
    ]


def _expected_range(n):
    return [Row(ID=i, LABEL=f"row {i}") for i in range(n)]


class ArrowDataSource(DataSource):
    def schema(self):
        return StructType(
            [
                StructField("ID", LongType(), False),
                StructField('"Mixed Case"', StringType()),
            ]
        )

    def reader(self, schema):
        return ArrowReader()


class ArrowReader(DataSourceReader):
    def partitions(self):
        return [InputPartition(0), InputPartition(100)]

    def read(self, partition):
        start = partition.value
        yield pa.record_batch(
            {
                "Mixed Case": pa.array([f"a{start}", f"b{start}"]),
                "id": pa.array([start, start + 1], pa.int32()),
            }
        )
        yield pa.table({"id": [start + 2], "Mixed Case": [None]})
        yield {"ID": start + 3, "Mixed Case": "dict"}


ALL_TYPES_SCHEMA = (
    "i BIGINT, d DECIMAL(10,2), f DOUBLE, b BOOLEAN, bin BINARY, dt DATE, t TIME, "
    "ntz TIMESTAMP_NTZ, ltz TIMESTAMP_LTZ, tz TIMESTAMP_TZ, a ARRAY<INT>, "
    'm MAP<STRING,INT>, o STRUCT<x: INT>, v VARIANT, "Quoted" STRING'
)


ALL_TYPES_SCHEMA_NAMES = [
    "i",
    "d",
    "f",
    "b",
    "bin",
    "dt",
    "t",
    "ntz",
    "ltz",
    "tz",
    "a",
    "m",
    "o",
    "v",
    "Quoted",
]


class AllTypesDataSource(DataSource):
    def schema(self):
        return ALL_TYPES_SCHEMA

    def reader(self, schema):
        return AllTypesReader()


class AllTypesReader(DataSourceReader):
    def partitions(self):
        return [InputPartition("rows"), InputPartition("arrow")]

    def read(self, partition):
        if partition.value == "rows":
            yield (
                1,
                decimal.Decimal("1.234"),
                1.5,
                True,
                b"\x01\x02",
                datetime.date(2024, 1, 2),
                datetime.time(1, 2, 3),
                NAIVE,
                AWARE,
                AWARE,
                [1, 2],
                {"k": 1},
                Row(x=1),
                {"nested": [1, {"a": None}]},
                "q",
            )
            # dicts must have all the schema fields
            yield {
                **dict.fromkeys(ALL_TYPES_SCHEMA_NAMES),
                "i": 2,
                "Quoted": "only quoted",
            }
        else:
            yield pa.record_batch(
                {
                    "i": pa.array([3]),
                    "d": pa.array([decimal.Decimal("1.00")]),
                    "f": pa.array([2.0]),
                    "b": pa.array([False]),
                    "bin": pa.array([b"x"]),
                    "dt": pa.array([datetime.date(2024, 1, 1)]),
                    "t": pa.array([datetime.time(1)]),
                    "ntz": pa.array([NAIVE]),
                    "ltz": pa.array([AWARE]),
                    "tz": pa.array([AWARE]),
                    "a": pa.array([[3]]),
                    "m": pa.array([[("a", 1)]], pa.map_(pa.string(), pa.int64())),
                    "o": pa.array([{"x": 3}]),
                    "v": pa.array(["s"]),
                    "Quoted": pa.array(["q3"]),
                }
            )


def _check_all_types(df):
    assert [f.name for f in df.schema.fields] == [
        "I",
        "D",
        "F",
        "B",
        "BIN",
        "DT",
        "T",
        "NTZ",
        "LTZ",
        "TZ",
        "A",
        "M",
        "O",
        "V",
        '"Quoted"',
    ]
    types = [f.datatype for f in df.schema.fields]
    assert types[:8] == [
        LongType(),
        DecimalType(10, 2),
        DoubleType(),
        BooleanType(),
        BinaryType(),
        DateType(),
        TimeType(),
        TimestampType(TimestampTimeZone.NTZ),
    ]
    assert types[8] == TimestampType(TimestampTimeZone.LTZ)
    assert types[9] == TimestampType(TimestampTimeZone.TZ)
    assert types[13] == VariantType()

    rows = df.sort("I").collect()
    assert len(rows) == 3
    r1, r2, r3 = rows
    assert r1["D"] == decimal.Decimal("1.23")
    assert r1["F"] == 1.5 and r1["B"] is True and bytes(r1["BIN"]) == b"\x01\x02"
    assert r1["DT"] == datetime.date(2024, 1, 2)
    assert r1["T"] == datetime.time(1, 2, 3)
    assert r1["NTZ"] == NAIVE
    assert r1["LTZ"] == AWARE
    assert r1["TZ"] == AWARE and r1["TZ"].utcoffset() == datetime.timedelta(hours=-8)
    assert json.loads(r1["A"]) == [1, 2]
    assert json.loads(r1["M"]) == {"k": 1}
    assert json.loads(r1["O"]) == {"x": 1}
    assert json.loads(r1["V"]) == {"nested": [1, {"a": None}]}
    assert r1["Quoted"] == "q"

    assert r2["Quoted"] == "only quoted"
    assert all(v is None for k, v in r2.as_dict().items() if k not in ("I", "Quoted"))

    assert r3["D"] == decimal.Decimal("1.00") and r3["F"] == 2.0
    assert r3["NTZ"] == NAIVE
    assert r3["LTZ"] == AWARE
    assert r3["TZ"] == AWARE
    assert json.loads(r3["A"]) == [3]
    assert json.loads(r3["M"]) == {"a": 1}
    assert json.loads(r3["O"]) == {"x": 3}
    assert json.loads(r3["V"]) == "s"


INTERVAL_SCHEMA = StructType(
    [
        StructField("ID", LongType()),
        StructField("DT", DayTimeIntervalType()),
        StructField("DH", DayTimeIntervalType(0, 1)),
        StructField("HS", DayTimeIntervalType(1, 3)),
        StructField("YM", YearMonthIntervalType()),
        StructField("Y", YearMonthIntervalType(0, 0)),
        StructField("M", YearMonthIntervalType(1, 1)),
    ]
)
TD = datetime.timedelta


class IntervalDataSource(DataSource):
    def schema(self):
        return INTERVAL_SCHEMA

    def reader(self, schema):
        return IntervalReader()


class IntervalReader(DataSourceReader):
    def partitions(self):
        return [InputPartition("rows"), InputPartition("arrow")]

    def read(self, partition):
        if partition.value == "rows":
            yield (
                1,
                TD(days=3, hours=4, minutes=5, seconds=6, microseconds=123456),
                TD(days=2, hours=10, minutes=30),
                TD(days=2, hours=10, minutes=30, seconds=15),
                14,
                14,
                14,
            )
            yield (
                2,
                TD(microseconds=-1),
                TD(days=-1, hours=-5),
                TD(hours=-1),
                -14,
                -14,
                -14,
            )
            yield (3, TD(0), TD(0), TD(0), 0, 0, 0)
            yield (4, None, None, None, None, None, None)
        else:
            yield pa.record_batch(
                {
                    "id": pa.array([5, 6]),
                    "dt": pa.array([1_500_000, None], pa.duration("us")),
                    "dh": pa.array([90 * 3600, -60], pa.duration("s")),
                    "hs": pa.array([3_723_000, None], pa.duration("ms")),
                    "ym": pa.array([25, None], pa.int32()),
                    "y": pa.array([-30, 12]),
                    "m": pa.array([5, None], pa.int64()),
                }
            )
            yield {
                "ID": 7,
                "DT": TD(days=100000000),
                "DH": None,
                "HS": None,
                "YM": 1,
                "Y": 0,
                "M": 0,
            }


def _check_intervals(df):
    assert [f.datatype for f in df.schema.fields] == [
        LongType(),
        DayTimeIntervalType(0, 3),
        DayTimeIntervalType(0, 1),
        DayTimeIntervalType(1, 3),
        YearMonthIntervalType(0, 1),
        YearMonthIntervalType(0, 0),
        YearMonthIntervalType(1, 1),
    ]
    rows = df.sort("ID").collect()
    assert len(rows) == 7
    r1, r2, r3, r4, r5, r6, r7 = rows
    assert r1["DT"] == TD(days=3, hours=4, minutes=5, seconds=6, microseconds=123456)
    assert r1["DH"] == TD(days=2, hours=10)  # the lower fields are truncated
    assert r1["HS"] == TD(hours=58, minutes=30, seconds=15)
    assert r1["YM"] == "+1-02"
    assert r1["Y"] == "+1"
    assert r1["M"] == "+14"
    assert r2["DT"] == TD(microseconds=-1)
    assert r2["DH"] == TD(days=-1, hours=-5)
    assert r2["HS"] == TD(hours=-1)
    assert r2["YM"] == "-1-02"
    assert r2["Y"] == "-1"
    assert r2["M"] == "-14"
    assert r3["DT"] == TD(0) and r3["YM"] == "+0-00"
    assert all(v is None for k, v in r4.as_dict().items() if k != "ID")
    assert r5["DT"] == TD(seconds=1, microseconds=500000)
    assert r5["DH"] == TD(days=3, hours=18)
    assert r5["HS"] == TD(hours=1, minutes=2, seconds=3)
    assert r5["YM"] == "+2-01" and r5["Y"] == "-2" and r5["M"] == "+5"
    assert r6["DT"] is None and r6["DH"] == TD(0)  # -1 minute truncated to hours
    assert r6["Y"] == "+1"
    assert r7["DT"] == TD(days=100000000)


STRUCT_SCHEMA = StructType(
    [
        StructField("ID", LongType()),
        StructField(
            "S",
            StructType([StructField("Ab", LongType()), StructField("c", StringType())]),
        ),
    ]
)


class StructDataSource(DataSource):
    def schema(self):
        return STRUCT_SCHEMA

    def reader(self, schema):
        return StructReader()


class StructReader(DataSourceReader):
    def partitions(self):
        return [InputPartition("rows"), InputPartition("arrow")]

    def read(self, partition):
        if partition.value == "rows":
            # names are matched case-insensitively and written like the field names of the schema
            yield (1, {"ab": 1, "C": "x"})
            yield (2, Row(AB=2))
            yield (3, (3, "z"))
        else:
            yield pa.record_batch(
                {
                    "id": pa.array([4]),
                    "s": pa.array([{"ab": 4, "c": "w"}]),
                }
            )


def _check_structs(df):
    rows = df.sort("ID").collect()
    assert [json.loads(r["S"]) for r in rows] == [
        {"Ab": 1, "c": "x"},
        {"Ab": 2, "c": None},
        {"Ab": 3, "c": "z"},
        {"Ab": 4, "c": "w"},
    ]


STRUCTURED_SCHEMA = StructType(
    [
        StructField("ID", LongType()),
        StructField(
            "O",
            StructType(
                [StructField("x", LongType()), StructField("Ab", StringType())],
                structured=True,
            ),
        ),
    ]
)


class StructuredDataSource(DataSource):
    def schema(self):
        return STRUCTURED_SCHEMA

    def reader(self, schema):
        return StructuredReader()


class StructuredReader(DataSourceReader):
    def partitions(self):
        return [InputPartition("rows"), InputPartition("arrow")]

    def read(self, partition):
        if partition.value == "rows":
            yield (1, {"X": 1, "ab": "a"})
            yield (2, Row(x=2, AB="b"))
            yield (
                4,
                {"x": 4},
            )  # a missing field is NULL, and written, as structured OBJECTs need
        else:
            yield pa.record_batch(
                {
                    "id": pa.array([3]),
                    "o": pa.array([{"X": 3, "AB": "c"}]),
                }
            )


def _check_structured(df):
    # accounts without structured types report the OBJECT column as a MapType
    assert isinstance(df.schema.fields[1].datatype, (StructType, MapType))
    rows = df.sort("ID").collect()
    assert [json.loads(r["O"]) for r in rows] == [
        {"x": 1, "Ab": "a"},
        {"x": 2, "Ab": "b"},
        {"x": 3, "Ab": "c"},
        {"x": 4, "Ab": None},
    ]


@pytest.fixture(scope="module")
def external_access_integration(session, db_parameters):
    # on CI, the session fixture creates an integration that the test role can use. The role can
    # see other integrations that it can't use.
    if "external_access_integration1" in db_parameters:
        return db_parameters["external_access_integration1"]
    if RUNNING_ON_GH or RUNNING_ON_JENKINS:
        pytest.skip("External Access Integration is not supported on the deployment.")
    integrations = session.sql("show external access integrations").collect()
    if not integrations:
        pytest.skip("no external access integration is available")
    return integrations[0]["name"]


@pytest.fixture(autouse=True)
def register_range_source(session):
    session.datasource.register(RangeDataSource)
    yield
    if "range_source" in session.datasource.registered_names():
        session.datasource.unregister("range_source")


@pytest.mark.parametrize("fetch_with_process", [False, True])
def test_local_ingestion(session, fetch_with_process):
    df = (
        session.read.format("range_source")
        .option("n", 10)
        .option("snowpark.max_workers", 2)
        .option("snowpark.fetch_with_process", fetch_with_process)
        .load()
    )
    _check_range_schema(df)
    assert df.sort("id").collect() == _expected_range(10)


def test_local_ingestion_small_batches(session):
    df = (
        session.read.format(RangeDataSource)
        .options({"n": 7, "step": 7, "snowpark.batch_size": 2})
        .load()
    )
    assert df.sort("id").collect() == _expected_range(7)


def test_load_path_option(session):
    class PathDataSource(DataSource):
        def schema(self):
            return "path STRING"

        def reader(self, schema):
            return PathReader(self.options["path"])

    class PathReader(DataSourceReader):
        def __init__(self, path) -> None:
            self.path = path

        def read(self, partition):
            yield (self.path,)

    assert session.read.format(PathDataSource).load("/some/path").collect() == [
        Row(PATH="/some/path")
    ]


def test_user_schema(session):
    df = (
        session.read.format("range_source")
        .schema(
            StructType(
                [
                    StructField("ID", LongType(), False),
                    StructField("LABEL", StringType()),
                ]
            )
        )
        .option("n", 3)
        .load()
    )
    assert df.schema.fields[0].nullable is False
    assert df.sort("id").collect() == _expected_range(3)


def test_no_partitions_reads_the_default_partition(session):
    df = session.read.format("range_source").option("n", 0).load()
    assert df.collect() == []
    assert df.columns == ["ID", "LABEL"]


def test_arrow_data(session):
    df = session.read.format(ArrowDataSource).load()
    assert df.columns == ["ID", '"Mixed Case"']
    assert df.schema.fields[0].nullable is False
    assert df.sort("id").collect() == [
        Row(0, "a0"),
        Row(1, "b0"),
        Row(2, None),
        Row(3, "dict"),
        Row(100, "a100"),
        Row(101, "b100"),
        Row(102, None),
        Row(103, "dict"),
    ]


def test_all_types_local_ingestion(session):
    _check_all_types(session.read.format(AllTypesDataSource).load())


def test_interval_columns_local_ingestion(session):
    _check_intervals(session.read.format(IntervalDataSource).load())


def test_interval_ddl_schema(session):
    class DdlIntervalDataSource(DataSource):
        def schema(self):
            return "id INT, d INTERVAL DAY TO SECOND"

        def reader(self, schema):
            return DdlIntervalReader()

    class DdlIntervalReader(DataSourceReader):
        def read(self, partition):
            yield (1, TD(hours=1))

    df = session.read.format(DdlIntervalDataSource).load()
    assert df.schema.fields[1].datatype == DayTimeIntervalType(0, 3)
    assert df.collect()[0]["D"] == TD(hours=1)


def test_interval_wrong_values_name_the_column(session):
    class BadIntervalDataSource(DataSource):
        def schema(self):
            return StructType([StructField("D", DayTimeIntervalType())])

        def reader(self, schema):
            return BadIntervalReader()

    class BadIntervalReader(DataSourceReader):
        def read(self, partition):
            yield (5,)

    with pytest.raises(SnowparkDataframeReaderException, match="column D.*timedelta"):
        session.read.format(BadIntervalDataSource).load()


def test_struct_values_local_ingestion(session):
    _check_structs(session.read.format(StructDataSource).load())


def test_structured_target_local_ingestion(session):
    _check_structured(session.read.format(StructuredDataSource).load())


def test_interval_range_of_the_column_type(session):
    class SecondsDataSource(DataSource):
        def schema(self):
            return StructType([StructField("S", DayTimeIntervalType(3, 3))])

        def reader(self, schema):
            return SecondsReader(int(self.options.get("n")))

    class SecondsReader(DataSourceReader):
        def __init__(self, n) -> None:
            self.n = n

        def read(self, partition):
            yield (datetime.timedelta(seconds=self.n),)

    df = session.read.format(SecondsDataSource).option("n", 999_999_999).load()
    assert df.collect()[0]["S"] == datetime.timedelta(seconds=999_999_999)
    with pytest.raises(SnowparkDataframeReaderException, match="9 digits of seconds"):
        session.read.format(SecondsDataSource).option("n", 10**9).load()


def test_unknown_struct_field_is_an_error(session):
    class BadStructDataSource(StructDataSource):
        def reader(self, schema):
            return BadStructReader()

    class BadStructReader(DataSourceReader):
        def read(self, partition):
            yield (1, {"Ab": 1, "zzz": 5})

    with pytest.raises(SnowparkDataframeReaderException, match="zzz"):
        session.read.format(BadStructDataSource).load()


def test_failing_partition(session):
    with pytest.raises(SnowparkDataframeReaderException, match="cannot read 4"):
        session.read.format("range_source").option("n", 10).option("fail", 4).load()


def test_type_mismatch(session):
    class BadDataSource(DataSource):
        def schema(self):
            return "id INT"

        def reader(self, schema):
            return BadReader()

    class BadReader(DataSourceReader):
        def read(self, partition):
            yield ("not a number",)

    with pytest.raises(
        SnowparkDataframeReaderException, match="column ID .* partition 0"
    ):
        session.read.format(BadDataSource).load()


def test_unpicklable_reader(session):
    import threading

    class LockDataSource(DataSource):
        def schema(self):
            return "id INT"

        def reader(self, schema):
            return LockReader()

    class LockReader(DataSourceReader):
        def __init__(self) -> None:
            self.lock = threading.Lock()

        def read(self, partition):
            yield (1,)

    with pytest.raises(TypeError, match="must be picklable"):
        session.read.format(LockDataSource).load()


def test_invalid_engine_option(session):
    with pytest.raises(ValueError, match="Unknown option 'snowpark.foo'"):
        session.read.format("range_source").option("snowpark.foo", 1).load()


def test_udtf_ingestion(session, external_access_integration):
    df = (
        session.read.format("range_source")
        .option("n", 10)
        .option("snowpark.external_access_integration", external_access_integration)
        .load()
    )
    _check_range_schema(df)
    assert df.sort("id").collect() == _expected_range(10)


def test_all_types_udtf_ingestion(session, external_access_integration):
    df = (
        session.read.format(AllTypesDataSource)
        .option("snowpark.external_access_integration", external_access_integration)
        .option("snowpark.packages", ["pyarrow"])
        .load()
    )
    _check_all_types(df)


def test_udtf_ingestion_failing_partition(session, external_access_integration):
    df = (
        session.read.format("range_source")
        .options(
            {
                "n": 10,
                "fail": 4,
                "snowpark.external_access_integration": external_access_integration,
            }
        )
        .load()
    )
    with pytest.raises(SnowparkSQLException, match="partition 1 .*cannot read 4"):
        df.collect()


class OptionsDataSource(DataSource):
    def schema(self):
        return "key STRING, value STRING"

    def reader(self, schema):
        return OptionsReader(self.options)


class OptionsReader(DataSourceReader):
    def __init__(self, options) -> None:
        # a common pattern: the reader keeps the options, a Snowpark CaseInsensitiveDict
        self.options = options

    def read(self, partition):
        yield ("prefix", self.options["PREFIX"])


def test_udtf_ingestion_reader_keeps_options(session, external_access_integration):
    df = (
        session.read.format(OptionsDataSource)
        .option("prefix", "abc")
        .option("snowpark.external_access_integration", external_access_integration)
        .load()
    )
    assert df.collect() == [Row(KEY="prefix", VALUE="abc")]


def test_interval_columns_udtf_ingestion(session, external_access_integration):
    df = (
        session.read.format(IntervalDataSource)
        .option("snowpark.external_access_integration", external_access_integration)
        .option("snowpark.packages", ["pyarrow"])
        .load()
    )
    _check_intervals(df)


def test_struct_values_udtf_ingestion(session, external_access_integration):
    df = (
        session.read.format(StructDataSource)
        .option("snowpark.external_access_integration", external_access_integration)
        .option("snowpark.packages", ["pyarrow"])
        .load()
    )
    _check_structs(df)


def test_structured_target_udtf_ingestion(session, external_access_integration):
    df = (
        session.read.format(StructuredDataSource)
        .option("snowpark.external_access_integration", external_access_integration)
        .option("snowpark.packages", ["pyarrow"])
        .load()
    )
    _check_structured(df)


TS_SCHEMA = StructType(
    [
        StructField("ID", LongType()),
        StructField("NTZ", TimestampType(TimestampTimeZone.NTZ)),
        StructField("LTZ", TimestampType(TimestampTimeZone.LTZ)),
        StructField("TZ", TimestampType(TimestampTimeZone.TZ)),
        StructField("DEF", TimestampType()),
    ]
)


class TimestampsDataSource(DataSource):
    def schema(self):
        return TS_SCHEMA

    def reader(self, schema):
        return TimestampsReader()


class TimestampsReader(DataSourceReader):
    def partitions(self):
        return [InputPartition("rows"), InputPartition("arrow")]

    def read(self, partition):
        if partition.value == "rows":
            yield (1, NAIVE, AWARE, AWARE, NAIVE)
            yield (2, datetime.datetime(1, 1, 1), None, None, None)
            yield (3, datetime.datetime(9999, 12, 31, 23, 59, 59), None, None, None)
        else:
            yield pa.record_batch(
                {
                    "id": pa.array([4]),
                    "ntz": pa.array([1_709_528_767_123_456_789], pa.timestamp("ns")),
                    "ltz": pa.array([AWARE], pa.timestamp("us", tz="UTC")),
                    "tz": pa.array(
                        [AWARE], pa.timestamp("us", tz="America/Los_Angeles")
                    ),
                    "def": pa.array([NAIVE], pa.timestamp("us")),
                }
            )


@pytest.fixture
def custom_timestamp_input_format(session):
    previous = session.sql("show parameters like 'TIMESTAMP_INPUT_FORMAT'").collect()[
        0
    ]["value"]
    session.sql(
        "alter session set timestamp_input_format='DD/MM/YYYY HH24:MI:SS'"
    ).collect()
    yield
    if previous:
        session.sql(f"alter session set timestamp_input_format='{previous}'").collect()
    else:
        session.sql("alter session unset timestamp_input_format").collect()


def _check_timestamps(session, df):
    default_type = (
        session.sql("select to_timestamp('2024-01-01') as t").schema.fields[0].datatype
    )
    assert [f.datatype for f in df.schema.fields] == [
        LongType(),
        TimestampType(TimestampTimeZone.NTZ),
        TimestampType(TimestampTimeZone.LTZ),
        TimestampType(TimestampTimeZone.TZ),
        default_type,
    ]
    r1, r2, r3, r4 = df.sort("ID").collect()
    assert r1["NTZ"] == NAIVE and r1["DEF"] == NAIVE
    assert r1["LTZ"] == AWARE and r1["TZ"] == AWARE
    assert r2["NTZ"] == datetime.datetime(1, 1, 1)
    assert r3["NTZ"] == datetime.datetime(9999, 12, 31, 23, 59, 59)
    assert r4["NTZ"] == datetime.datetime(2024, 3, 4, 5, 6, 7, 123456)
    # the nanoseconds are kept in Snowflake
    nanos = df.filter(df["ID"] == 4).select(
        to_varchar(df["NTZ"], "YYYY-MM-DD HH24:MI:SS.FF9")
    )
    assert nanos.collect()[0][0] == "2024-03-04 05:06:07.123456789"
    assert r4["LTZ"] == AWARE and r4["TZ"] == AWARE
    assert r4["DEF"] == NAIVE


def test_timestamps_ignore_the_timestamp_input_format_of_the_session(
    session, custom_timestamp_input_format
):
    _check_timestamps(session, session.read.format(TimestampsDataSource).load())


def test_timestamps_ignore_the_timestamp_input_format_in_the_udtf(
    session, custom_timestamp_input_format, external_access_integration
):
    df = (
        session.read.format(TimestampsDataSource)
        .option("snowpark.external_access_integration", external_access_integration)
        .option("snowpark.packages", ["pyarrow"])
        .load()
    )
    _check_timestamps(session, df)


class NanDataSource(DataSource):
    def schema(self):
        return StructType(
            [
                StructField("ID", LongType()),
                StructField("A", ArrayType(DoubleType())),
                StructField("V", VariantType()),
            ]
        )

    def reader(self, schema):
        return NanReader()


class NanReader(DataSourceReader):
    def read(self, partition):
        yield (1, [1.0, float("nan"), float("inf"), float("-inf")], {"x": float("nan")})


def _check_nan(df):
    row = df.collect()[0]
    values = json.loads(row["A"])
    assert values[0] == 1.0 and values[1] != values[1]
    assert values[2:] == [float("inf"), float("-inf")]
    assert json.loads(row["V"])["x"] != json.loads(row["V"])["x"]


def test_nan_and_infinity_in_semi_structured_columns(session):
    _check_nan(session.read.format(NanDataSource).load())


def test_nan_and_infinity_in_semi_structured_columns_udtf(
    session, external_access_integration
):
    _check_nan(
        session.read.format(NanDataSource)
        .option("snowpark.external_access_integration", external_access_integration)
        .load()
    )


def test_udtf_uploads_modules_used_through_partials_and_methods(
    session, external_access_integration, tmp_path
):
    import functools
    import sys

    (tmp_path / "cds_partial_lib.py").write_text("def add(a, b):\n    return a + b\n")
    (tmp_path / "cds_method_lib.py").write_text(
        "class Helper:\n    def run(self):\n        return 5\n"
    )
    sys.path.insert(0, str(tmp_path))
    try:
        import cds_method_lib
        import cds_partial_lib

        class PartialDataSource(DataSource):
            def schema(self):
                return "id INT"

            def reader(self, schema):
                return PartialReader(
                    functools.partial(cds_partial_lib.add, 10),
                    cds_method_lib.Helper().run,
                )

        class PartialReader(DataSourceReader):
            def __init__(self, add, run) -> None:
                self.add = add
                self.run = run

            def read(self, partition):
                yield (self.add(self.run()),)

        df = (
            session.read.format(PartialDataSource)
            .option("snowpark.external_access_integration", external_access_integration)
            .load()
        )
        assert df.collect() == [Row(ID=15)]
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop("cds_partial_lib", None)
        sys.modules.pop("cds_method_lib", None)


@pytest.fixture
def session_time_zone(session):
    previous = session.sql("show parameters like 'TIMEZONE' in session").collect()[0][
        "value"
    ]

    def set_time_zone(name):
        session.sql(f"alter session set timezone='{name}'").collect()

    yield set_time_zone
    set_time_zone(previous)


EXTREMES_SCHEMA = StructType(
    [
        StructField("ID", LongType()),
        StructField("NTZ", TimestampType(TimestampTimeZone.NTZ)),
        StructField("LTZ", TimestampType(TimestampTimeZone.LTZ)),
        StructField("TZ", TimestampType(TimestampTimeZone.TZ)),
    ]
)
KOLKATA = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
UTC = datetime.timezone.utc


class ExtremesDataSource(DataSource):
    def schema(self):
        return EXTREMES_SCHEMA

    def reader(self, schema):
        return ExtremesReader()


class ExtremesReader(DataSourceReader):
    def partitions(self):
        return [InputPartition("rows"), InputPartition("arrow")]

    def read(self, partition):
        if partition.value == "rows":
            yield (
                1,
                datetime.datetime(1, 1, 1),
                datetime.datetime(1, 1, 1, tzinfo=UTC),
                datetime.datetime(1, 1, 1, tzinfo=KOLKATA),
            )
            yield (
                2,
                datetime.datetime(9999, 12, 31, 23, 59, 59, 999999),
                datetime.datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC),
                datetime.datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=KOLKATA),
            )
        else:
            nanos = 946_684_800_123_456_789  # 2000-01-01T00:00:00.123456789Z
            yield pa.record_batch(
                {
                    "id": pa.array([3]),
                    "ntz": pa.array([nanos], pa.timestamp("ns")),
                    "ltz": pa.array([nanos], pa.timestamp("ns", tz="UTC")),
                    "tz": pa.array([nanos], pa.timestamp("ns", tz="Asia/Kolkata")),
                }
            )


def _check_extremes(df):
    plain = "YYYY-MM-DD HH24:MI:SS.FF9"
    # the Python connector can't fetch some of these values
    rows = (
        df.select(
            "ID",
            to_varchar(df["NTZ"], plain),
            to_varchar(df["LTZ"], plain + " TZH:TZM"),
            to_varchar(df["TZ"], plain + " TZH:TZM"),
        )
        .sort("ID")
        .collect()
    )
    assert [tuple(r) for r in rows] == [
        (
            1,
            "0001-01-01 00:00:00.000000000",
            "0001-01-01 00:00:00.000000000 Z",
            "0001-01-01 00:00:00.000000000 +05:30",
        ),
        (
            2,
            "9999-12-31 23:59:59.999999000",
            "9999-12-31 23:59:59.999999000 Z",
            "9999-12-31 23:59:59.999999000 +05:30",
        ),
        (
            3,
            "2000-01-01 00:00:00.123456789",
            "2000-01-01 00:00:00.123456789 Z",
            "2000-01-01 05:30:00.123456789 +05:30",
        ),
    ]


def test_extreme_timestamps_and_nanoseconds(session, session_time_zone):
    session_time_zone("UTC")
    _check_extremes(session.read.format(ExtremesDataSource).load())


def test_extreme_timestamps_and_nanoseconds_udtf(
    session, session_time_zone, external_access_integration
):
    session_time_zone("UTC")
    _check_extremes(
        session.read.format(ExtremesDataSource)
        .option("snowpark.external_access_integration", external_access_integration)
        .option("snowpark.packages", ["pyarrow"])
        .load()
    )


def test_timestamp_time_zone_semantics(session, session_time_zone):
    session_time_zone("America/Los_Angeles")

    class ZonesDataSource(DataSource):
        def schema(self):
            return StructType(
                [
                    StructField("NTZ", TimestampType(TimestampTimeZone.NTZ)),
                    StructField("LTZ", TimestampType(TimestampTimeZone.LTZ)),
                ]
            )

        def reader(self, schema):
            return ZonesReader()

    class ZonesReader(DataSourceReader):
        def read(self, partition):
            # an offset into NTZ keeps the wall-clock time, and a naive value into LTZ is read
            # in the session time zone
            yield (
                datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=KOLKATA),
                datetime.datetime(2024, 1, 2, 3, 4, 5),
            )

    df = session.read.format(ZonesDataSource).load()
    row = df.select(
        to_varchar(df["NTZ"], "YYYY-MM-DD HH24:MI:SS"),
        to_varchar(df["LTZ"], "YYYY-MM-DD HH24:MI:SS TZH:TZM"),
    ).collect()[0]
    assert tuple(row) == ("2024-01-02 03:04:05", "2024-01-02 03:04:05 -08:00")
