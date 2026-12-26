#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import datetime
import decimal
import json
import pickle
import queue
import threading
from unittest import mock

import cloudpickle
import pytest

from snowflake.snowpark._internal.data_source.custom import conversion
from snowflake.snowpark._internal.data_source.custom.conversion import (
    FieldMatcher,
    convert_row,
    staging_schema,
    to_row_tuple,
    udtf_output_schema,
    udtf_row_converters,
    validate_schema,
)
from snowflake.snowpark._internal.data_source.custom.ingestion import (
    CustomPartitionReader,
    _build_udtf_handler,
    _dumps,
    _get_partitions,
    _local_ingestion,
    _local_modules_of,
    _pickle_by_value,
    _resolve_udtf_packages,
)
from snowflake.snowpark._internal.data_source.custom.options import (
    DEFAULT_BATCH_SIZE,
    CaseInsensitiveDict,
    split_options,
)
from snowflake.snowpark.datasource import (
    DataSource,
    DataSourceReader,
    DataSourceRegistration,
    InputPartition,
)
from snowflake.snowpark.exceptions import SnowparkDataframeReaderException
from snowflake.snowpark.row import Row
from snowflake.snowpark.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DateType,
    DayTimeIntervalType,
    DecFloatType,
    DecimalType,
    DoubleType,
    GeographyType,
    IntegerType,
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

try:
    import pyarrow as pa

    is_pyarrow_available = True
except ImportError:
    is_pyarrow_available = False

requires_pyarrow = pytest.mark.skipif(
    not is_pyarrow_available, reason="pyarrow is not installed"
)

SCHEMA = StructType(
    [
        StructField("ID", LongType()),
        StructField('"Name"', StringType()),
    ]
)


class SimpleDataSource(DataSource):
    def schema(self):
        return "id INT"

    def reader(self, schema):
        return SimpleReader()


class SimpleReader(DataSourceReader):
    def read(self, partition):
        yield (1,)


def test_case_insensitive_dict():
    d = CaseInsensitiveDict({"Foo": "1"})
    assert d["FOO"] == "1"
    assert "foo" in d
    assert d.get("fOO") == "1"
    d["BAR"] = "2"
    assert list(d.keys()) == ["foo", "bar"]
    assert d.pop("Bar") == "2"
    assert isinstance(d.copy(), CaseInsensitiveDict)
    assert pickle.loads(pickle.dumps(d))["FOO"] == "1"


def test_split_options():
    user, engine = split_options(
        {
            "Path": "/a",
            "flag": True,
            "num": 5,
            "none": None,
            "snowpark.External_Access_Integration": "EAI",
            "snowpark.packages": "requests, pyarrow",
            "snowpark.imports": '["@stage/a.py"]',
            "snowpark.secrets": {"cred": "my_secret"},
            "snowpark.max_workers": "4",
            "snowpark.fetch_with_process": "true",
            "snowpark.batch_size": 10,
        }
    )
    assert dict(user) == {"path": "/a", "flag": "true", "num": "5", "none": None}
    assert engine.external_access_integration == "EAI"
    assert engine.use_udtf_ingestion
    assert engine.packages == ["requests", "pyarrow"]
    assert engine.imports == ["@stage/a.py"]
    assert engine.secrets == {"cred": "my_secret"}
    assert engine.max_workers == 4
    assert engine.fetch_with_process is True
    assert engine.batch_size == 10


def test_split_options_defaults():
    user, engine = split_options({})
    assert dict(user) == {}
    assert not engine.use_udtf_ingestion
    assert engine.max_workers >= 1
    assert engine.fetch_with_process is False
    assert engine.batch_size == DEFAULT_BATCH_SIZE


@pytest.mark.parametrize(
    "options, error, match",
    [
        ({"snowpark.unknown": 1}, ValueError, "Unknown option 'snowpark.unknown'"),
        ({"snowpark.max_workers": 0}, ValueError, "positive integer"),
        ({"snowpark.max_workers": "abc"}, TypeError, "must be an integer"),
        ({"snowpark.max_workers": 2.9}, ValueError, "snowpark.max_workers.*integer"),
        ({"snowpark.batch_size": float("nan")}, ValueError, "snowpark.batch_size"),
        ({"snowpark.batch_size": True}, TypeError, "must be an integer"),
        ({"snowpark.batch_size": decimal.Decimal("2.9")}, ValueError, "integer"),
        ({"snowpark.batch_size": decimal.Decimal("NaN")}, ValueError, "integer"),
        ({"snowpark.batch_size": float("inf")}, ValueError, "integer"),
        ({"snowpark.fetch_with_process": "yes"}, TypeError, "must be a boolean"),
        ({"snowpark.packages": 1}, TypeError, "list of strings"),
        ({"snowpark.packages": [1]}, TypeError, "list of strings"),
        ({"snowpark.secrets": {"a": 1}}, TypeError, "dictionary of strings"),
        ({1: "a"}, TypeError, "Option names must be strings"),
    ],
)
def test_split_options_invalid(options, error, match):
    with pytest.raises(error, match=match):
        split_options(options)


def test_split_options_integral_values():
    for value in (2, 2.0, "2", " 2 ", decimal.Decimal("2")):
        assert split_options({"snowpark.max_workers": value})[1].max_workers == 2


def test_split_options_rejects_non_integral_numpy_floats():
    np = pytest.importorskip("numpy")
    for value in (np.float32(2.9), np.float64(2.5)):
        with pytest.raises(ValueError, match="must be an integer"):
            split_options({"snowpark.max_workers": value})
    assert split_options({"snowpark.max_workers": np.float32(2)})[1].max_workers == 2
    assert split_options({"snowpark.max_workers": np.int64(2)})[1].max_workers == 2


def test_input_partition():
    assert InputPartition(1) == InputPartition(1)
    assert InputPartition(1) != InputPartition(2)
    assert repr(InputPartition(1)) == "InputPartition(value=1)"
    # like in PySpark, the base class doesn't implement partitions()
    with pytest.raises(NotImplementedError):
        SimpleReader().partitions()


def test_data_source_defaults():
    class NoSchema(DataSource):
        pass

    ds = NoSchema({"a": "1"})
    assert ds.options == {"a": "1"}
    assert NoSchema.name() == "NoSchema"
    with pytest.raises(NotImplementedError, match="schema"):
        ds.schema()
    with pytest.raises(NotImplementedError, match="reader"):
        ds.reader(SCHEMA)


def test_registration():
    registration = DataSourceRegistration(mock.MagicMock())
    registration.register(SimpleDataSource)
    assert registration.registered_names() == ["simpledatasource"]
    assert registration._get(" SIMPLEDATASOURCE ") is SimpleDataSource
    assert registration._get("other") is None
    registration.unregister("SimpleDataSource")
    assert registration.registered_names() == []
    with pytest.raises(KeyError, match="not registered"):
        registration.unregister("SimpleDataSource")


def test_registration_invalid():
    registration = DataSourceRegistration(mock.MagicMock())

    class Csv(SimpleDataSource):
        @classmethod
        def name(cls):
            return "CSV"

    class Empty(SimpleDataSource):
        @classmethod
        def name(cls):
            return " "

    with pytest.raises(TypeError, match="subclass"):
        registration.register(SimpleReader)
    with pytest.raises(TypeError, match="subclass"):
        registration.register(SimpleDataSource({}))
    with pytest.raises(ValueError, match="reserved"):
        registration.register(Csv)
    with pytest.raises(ValueError, match="non-empty string"):
        registration.register(Empty)


def test_registration_thread_safe():
    registration = DataSourceRegistration(mock.MagicMock())
    classes = [type(f"Source{i}", (SimpleDataSource,), {}) for i in range(50)]
    threads = [
        threading.Thread(target=registration.register, args=(c,)) for c in classes
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(registration.registered_names()) == 50


def test_validate_schema():
    validate_schema(SCHEMA)
    with pytest.raises(ValueError, match="at least one field"):
        validate_schema(StructType([]))
    with pytest.raises(NotImplementedError, match="GeographyType"):
        validate_schema(StructType([StructField("G", GeographyType())]))
    with pytest.raises(NotImplementedError, match="DecFloat"):
        validate_schema(StructType([StructField("D", DecFloatType())]))


def test_staging_and_udtf_schema():
    schema = StructType(
        [
            StructField("A", ArrayType(LongType())),
            StructField("M", MapType(StringType(), LongType())),
            StructField("V", VariantType()),
            StructField("T", TimestampType(TimestampTimeZone.TZ), False),
            StructField("I", LongType()),
        ]
    )
    assert [f.datatype for f in staging_schema(schema).fields] == [
        StringType(),
        StringType(),
        StringType(),
        StringType(),
        LongType(),
    ]
    udtf_schema = udtf_output_schema(schema)
    assert [f.datatype for f in udtf_schema.fields] == [
        StringType(),
        StringType(),
        StringType(),
        StringType(),
        LongType(),
    ]
    assert udtf_schema.fields[3].nullable is False


def test_field_matcher():
    matcher = FieldMatcher(SCHEMA)
    assert matcher.names == ["ID", "Name"]
    assert matcher.match(["Name", "id"]) == ([1, 0], "")
    assert matcher.match(["ID", "Name"]) == ([0, 1], "")
    indices, problems = matcher.match(["name", "id"])
    assert indices == [1, None]
    assert "missing the schema fields ['Name']" in problems
    assert "has the names ['name']" in problems
    indices, problems = matcher.match(["ID", "id", "Name"])
    assert indices == [0, 2]
    assert "same schema field: [['ID', 'id']]" in problems
    with pytest.raises(TypeError, match="must be strings"):
        matcher.match([1])
    # a name that matches two fields
    matcher = FieldMatcher(
        StructType([StructField("A", LongType()), StructField('"A"', LongType())])
    )
    assert "several schema fields: ['A']" in matcher.match(["A"])[1]


def test_to_row_tuple():
    matcher = FieldMatcher(SCHEMA)
    assert to_row_tuple((1, "a"), matcher) == (1, "a")
    assert to_row_tuple([1, "a"], matcher) == (1, "a")
    assert to_row_tuple(Row(1, "a"), matcher) == (1, "a")
    assert to_row_tuple(Row(Name="a", id=1), matcher) == (1, "a")
    assert to_row_tuple({"Name": "a", "id": 1}, matcher) == (1, "a")
    assert to_row_tuple({"Name": "a", "id": None}, matcher) == (None, "a")
    with pytest.raises(ValueError, match="2 fields"):
        to_row_tuple((1,), matcher)
    with pytest.raises(ValueError, match=r"is missing the schema fields \['Name'\]"):
        to_row_tuple(Row(id=1, name="a"), matcher)
    with pytest.raises(TypeError, match="must yield"):
        to_row_tuple(1, matcher)


def test_to_row_tuple_pyspark_row_like():
    class FakeSparkRow(tuple):
        def __new__(cls, **kwargs):
            row = tuple.__new__(cls, kwargs.values())
            row.__fields__ = list(kwargs.keys())
            return row

    matcher = FieldMatcher(SCHEMA)
    assert to_row_tuple(FakeSparkRow(Name="a", ID=1), matcher) == (1, "a")
    # like PySpark, the names must be exactly the schema fields
    with pytest.raises(ValueError, match="must be exactly the schema fields"):
        to_row_tuple(FakeSparkRow(Name="a", ID=1, extra=2), matcher)
    with pytest.raises(ValueError, match="missing the schema fields"):
        to_row_tuple(FakeSparkRow(Name="a"), matcher)


def test_convert_row():
    ts = datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)
    schema = StructType(
        [
            StructField("I", LongType()),
            StructField("TS", TimestampType()),
            StructField("N", StringType()),
        ]
    )
    converters = udtf_row_converters(schema)
    assert convert_row((1, ts, None), converters, schema.fields, 0) == (
        1,
        "2024-01-02T03:04:05.000000000+00:00",
        None,
    )
    # semi-structured values are returned as JSON strings, like they are staged
    schema = StructType(
        [StructField("V", VariantType()), StructField("A", ArrayType())]
    )
    assert convert_row(
        (Row(a=Row(1, 2)), None), udtf_row_converters(schema), schema.fields, 0
    ) == ('{"a": [1, 2]}', None)


def test_convert_row_date_time_decimal():
    # the same values as in local ingestion
    schema = StructType(
        [
            StructField("D", DateType()),
            StructField("T", TimeType()),
            StructField("N", DecimalType(10, 2)),
            StructField("F", DecimalType(10, 2)),
        ]
    )
    converters = udtf_row_converters(schema)
    row = convert_row(
        ("2024-01-02", "03:04:05", decimal.Decimal("1.235"), 2.5),
        converters,
        schema.fields,
        0,
    )
    assert row == (
        datetime.date(2024, 1, 2),
        datetime.time(3, 4, 5),
        decimal.Decimal("1.24"),
        decimal.Decimal("2.50"),
    )
    assert convert_row(
        (datetime.datetime(2024, 1, 2, 3), None, None, None),
        converters,
        schema.fields,
        0,
    ) == (datetime.date(2024, 1, 2), None, None, None)
    with pytest.raises(
        SnowparkDataframeReaderException, match="column D .*partition 4"
    ):
        convert_row(("20240102", None, None, None), converters, schema.fields, 4)


@requires_pyarrow
def test_rows_to_arrow_table():
    schema = StructType(
        [
            StructField("I", LongType()),
            StructField("D", conversion.DecimalType(5, 2)),
            StructField("DT", conversion.DateType()),
            StructField("TS", TimestampType()),
            StructField("V", VariantType()),
            StructField("A", ArrayType(LongType())),
        ]
    )
    matcher = FieldMatcher(schema)
    ts = datetime.datetime(2024, 1, 2, 3, 4, 5)
    table = conversion.rows_to_arrow_table(
        [
            (1, 1.235, "2024-01-02", ts, {"a": Row(x=1)}, [1, 2]),
            (None, None, None, None, None, None),
        ],
        matcher,
        0,
    )
    assert table.column_names == ["I", "D", "DT", "TS", "V", "A"]
    assert table.to_pylist()[0] == {
        "I": 1,
        "D": decimal.Decimal("1.24"),
        "DT": datetime.date(2024, 1, 2),
        "TS": "2024-01-02T03:04:05.000000000",
        "V": '{"a": {"x": 1}}',
        "A": "[1, 2]",
    }
    assert set(table.to_pylist()[1].values()) == {None}


@requires_pyarrow
def test_rows_to_arrow_table_conversion_error():
    matcher = FieldMatcher(SCHEMA)
    with pytest.raises(
        SnowparkDataframeReaderException, match="column ID .* partition 3"
    ):
        conversion.rows_to_arrow_table([("x", "a")], matcher, 3)


@requires_pyarrow
def test_arrow_to_staged_table():
    schema = StructType(
        [
            StructField("ID", LongType()),
            StructField("M", MapType(StringType(), LongType())),
            StructField("TS", TimestampType()),
            StructField("S", StringType()),
        ]
    )
    matcher = FieldMatcher(schema)
    batch = pa.record_batch(
        {
            "s": pa.array(["1"]),
            "m": pa.array([[("a", 1)]], pa.map_(pa.string(), pa.int64())),
            "ts": pa.array([datetime.datetime(2024, 1, 2)]),
            "id": pa.array([1], pa.int32()),
        }
    )
    table = conversion.arrow_to_staged_table(batch, matcher, 0)
    assert table.column_names == ["ID", "M", "TS", "S"]
    assert table.schema.field("ID").type == pa.int64()
    # timestamps are staged as ISO strings, like those of rows
    assert table.schema.field("TS").type == pa.string()
    assert table.to_pylist() == [
        {"ID": 1, "M": '{"a": 1}', "TS": "2024-01-02T00:00:00.000000000", "S": "1"}
    ]
    with pytest.raises(
        SnowparkDataframeReaderException, match="partition 3 .*is missing the schema"
    ):
        conversion.arrow_to_staged_table(
            pa.record_batch({"id": pa.array([1])}), matcher, 3
        )


@requires_pyarrow
def test_arrow_columns_are_matched_by_name_only():
    schema = StructType(
        [StructField("A", StringType()), StructField("B", StringType())]
    )
    matcher = FieldMatcher(schema)
    # no fallback to positions, whether some or none of the names match
    for names in (["b", "x"], ["x", "y"]):
        batch = pa.record_batch({names[0]: ["B"], names[1]: ["X"]})
        with pytest.raises(
            SnowparkDataframeReaderException, match=r"missing the schema fields.*'A'"
        ):
            conversion.arrow_to_staged_table(batch, matcher, 0)
    # extra columns are rejected
    batch = pa.record_batch({"a": ["A"], "b": ["B"], "x": ["X"]})
    with pytest.raises(
        SnowparkDataframeReaderException,
        match=r"partition 7.*\['a', 'b', 'x'\].*has the names \['x'\]",
    ):
        conversion.arrow_to_staged_table(batch, matcher, 7)
    # two columns can't match the same field
    batch = pa.record_batch([["A"], ["a"], ["B"]], names=["a", "A", "b"])
    with pytest.raises(
        SnowparkDataframeReaderException, match=r"same schema field: \[\['a', 'A'\]\]"
    ):
        conversion.arrow_to_staged_table(batch, matcher, 0)
    # quoted names are matched exactly
    quoted = FieldMatcher(StructType([StructField('"a"', StringType())]))
    with pytest.raises(SnowparkDataframeReaderException, match="missing"):
        conversion.arrow_to_staged_table(pa.record_batch({"A": ["x"]}), quoted, 0)


_NONE_PARTITIONS = cloudpickle.dumps([None] * 5)


@requires_pyarrow
def test_arrow_timestamp_keeps_offset():
    schema = StructType(
        [
            StructField("TS", TimestampType(TimestampTimeZone.TZ)),
            StructField("I", LongType()),
        ]
    )
    ts = datetime.datetime(
        2024, 1, 2, 3, 4, 5, tzinfo=datetime.timezone(datetime.timedelta(hours=8))
    )
    batch = pa.record_batch(
        {
            "ts": pa.array([ts, None], pa.timestamp("us", tz="Asia/Shanghai")),
            "i": [1, 2],
        }
    )
    table = conversion.arrow_to_staged_table(batch, FieldMatcher(schema), 0)
    assert table.column("TS").to_pylist() == [
        "2024-01-02T03:04:05.000000000+08:00",
        None,
    ]


@requires_pyarrow
def test_arrow_decimals_are_cast_without_rounding():
    schema = StructType([StructField("N", DecimalType(10, 2))])
    matcher = FieldMatcher(schema)

    def staged(column):
        return conversion.arrow_to_staged_table(
            pa.record_batch({"n": column}), matcher, 0
        )

    table = staged(pa.array([decimal.Decimal("1.2"), None], pa.decimal128(5, 1)))
    assert table.schema.field("N").type == pa.decimal128(10, 2)
    assert table.column("N").to_pylist() == [decimal.Decimal("1.20"), None]
    assert staged(pa.array([1, 2, None])).column("N").to_pylist() == [
        decimal.Decimal("1.00"),
        decimal.Decimal("2.00"),
        None,
    ]
    # the cast raises instead of rounding or overflowing
    for column in (
        pa.array([decimal.Decimal("1.235")], pa.decimal128(5, 3)),
        pa.array([decimal.Decimal("123456789.12")], pa.decimal128(11, 2)),
        pa.array([10**9]),
    ):
        with pytest.raises(SnowparkDataframeReaderException, match="column N"):
            staged(column)
    # floats are not decimals
    with pytest.raises(SnowparkDataframeReaderException, match="can't be converted"):
        staged(pa.array([1.5]))
    # an integer column fits NUMBER(38, 0)
    number = FieldMatcher(StructType([StructField("N", DecimalType(38, 0))]))
    table = conversion.arrow_to_staged_table(
        pa.record_batch({"n": pa.array([2**62, -5], pa.int64())}), number, 0
    )
    assert table.column("N").to_pylist() == [
        decimal.Decimal(2**62),
        decimal.Decimal(-5),
    ]


@requires_pyarrow
def test_integral_columns_reject_fractions():
    schema = StructType([StructField("I", LongType())])
    matcher = FieldMatcher(schema)
    table = conversion.rows_to_arrow_table([(2.0,), (3,), (None,)], matcher, 0)
    assert table.column("I").to_pylist() == [2, 3, None]
    for bad in (1.7, float("nan")):
        with pytest.raises(SnowparkDataframeReaderException, match="column I"):
            conversion.rows_to_arrow_table([(bad,)], matcher, 0)
    # the same as for Arrow data
    with pytest.raises(SnowparkDataframeReaderException, match="column I"):
        conversion.arrow_to_staged_table(pa.record_batch({"i": [1.7]}), matcher, 0)


class _BatchReader(DataSourceReader):
    def __init__(self, items, fail_after=None) -> None:
        self.items = items
        self.fail_after = fail_after

    def read(self, partition):
        for i, item in enumerate(self.items):
            if self.fail_after is not None and i == self.fail_after:
                raise ConnectionError("boom")
            yield item


def _partition_reader(reader, batch_size=2):
    return CustomPartitionReader(cloudpickle.dumps(reader), SCHEMA, batch_size)


@requires_pyarrow
def test_custom_partition_reader_batches():
    reader = _partition_reader(
        _BatchReader(
            [
                (1, "a"),
                (2, "b"),
                (3, "c"),
                pa.record_batch({"id": pa.array([4]), "Name": pa.array(["d"])}),
                (5, "e"),
            ]
        )
    )
    tables = list(reader.read((0, cloudpickle.dumps(InputPartition(None)))))
    assert [t.num_rows for t in tables] == [2, 1, 1, 1]
    assert [r["ID"] for t in tables for r in t.to_pylist()] == [1, 2, 3, 4, 5]
    assert reader.data_to_parquet_bytesio(tables[0]) is not None
    assert reader.data_to_parquet_bytesio(tables[0].slice(0, 0)) is None


@requires_pyarrow
def test_empty_arrow_tables_dont_make_retries_unsafe():
    class Reader(DataSourceReader):
        def read(self, partition):
            yield pa.table(
                {"id": pa.array([], pa.int64()), "Name": pa.array([], pa.string())}
            )
            raise ConnectionError("transient")

    reader = _partition_reader(Reader())
    with pytest.raises(
        Exception, match="partition 2 of the custom data source"
    ) as info:
        list(reader.read((2, cloudpickle.dumps(None))))
    assert not isinstance(info.value, SnowparkDataframeReaderException)
    assert isinstance(info.value.__cause__, ConnectionError)


@requires_pyarrow
def test_custom_partition_reader_errors():
    # failures before any output are retryable
    reader = _partition_reader(_BatchReader([(1, "a")], fail_after=0))
    # the error names the partition, and is not a SnowparkDataframeReaderException, so it is retried
    with pytest.raises(
        Exception, match="partition 4 of the custom data source"
    ) as info:
        list(reader.read((4, cloudpickle.dumps(None))))
    assert not isinstance(info.value, SnowparkDataframeReaderException)
    assert isinstance(info.value.__cause__, ConnectionError)
    # failures after output are not, to avoid duplicates
    reader = _partition_reader(
        _BatchReader([(1, "a"), (2, "b"), (3, "c")], fail_after=2)
    )
    with pytest.raises(
        SnowparkDataframeReaderException, match="partition 7 .* after part of it"
    ):
        list(reader.read((7, cloudpickle.dumps(None))))
    # invalid data is not retryable
    reader = _partition_reader(_BatchReader([(1,)]))
    with pytest.raises(SnowparkDataframeReaderException, match="partition 1"):
        list(reader.read((1, cloudpickle.dumps(None))))


@requires_pyarrow
@pytest.mark.parametrize(
    "item, match",
    [
        ({1: "a"}, "must be strings"),
        (pa.array([1, 2]), "Wrap a pyarrow.Array"),
        (object(), "must yield"),
    ],
)
def test_custom_partition_reader_invalid_items_are_not_retried(item, match):
    reader = _partition_reader(_BatchReader([item]))
    # not a ValueError or TypeError, which would be retried
    with pytest.raises(SnowparkDataframeReaderException, match=match):
        list(reader.read((0, cloudpickle.dumps(None))))


class _FlakyReader(DataSourceReader):
    def __init__(self, error, fail_times, fail_after_output, counter_path) -> None:
        self.error = error
        self.fail_times = fail_times
        self.fail_after_output = fail_after_output
        # every attempt gets a fresh copy of the reader, so the calls are counted in a file
        self.counter_path = counter_path

    def read(self, partition):
        with open(self.counter_path, "a") as f:
            f.write("x")
        with open(self.counter_path) as f:
            calls = len(f.read())
        if self.fail_after_output:
            # a full batch is output before the failure
            yield (1, "a")
            yield (3, "c")
        if calls <= self.fail_times:
            raise self.error
        yield (2, "b")


@requires_pyarrow
@pytest.mark.parametrize("error", [TypeError("bad"), ValueError("bad"), KeyError("k")])
def test_custom_partition_reader_user_errors_before_output_are_retried(error, tmp_path):
    from snowflake.snowpark._internal.data_source.utils import (
        _task_fetch_data_from_source_with_retry,
    )

    counter = tmp_path / "calls"

    def run(fail_times, fail_after_output=False):
        counter.write_text("")
        reader = _partition_reader(
            _FlakyReader(error, fail_times, fail_after_output, str(counter))
        )
        results = queue.Queue()
        _task_fetch_data_from_source_with_retry(
            reader, (0, cloudpickle.dumps(None)), 0, results
        )
        return reader, results

    # a failure before any output is retried, and all the rows are loaded
    reader, results = run(fail_times=1)
    assert len(counter.read_text()) == 2
    assert results.qsize() == 2  # a parquet file and the completion signal
    # failing every attempt raises after 3 attempts
    with pytest.raises(SnowparkDataframeReaderException, match="3 attempts") as info:
        run(fail_times=10)
    assert "partition 0 of the custom data source" in str(info.value)
    # a failure after output is not retried, to avoid duplicate rows
    with pytest.raises(SnowparkDataframeReaderException, match="after part of it"):
        run(fail_times=1, fail_after_output=True)


def test_custom_partition_reader_pickle():
    reader = _partition_reader(_BatchReader([(1, "a")]))
    restored = pickle.loads(pickle.dumps(reader))
    assert restored.batch_size == 2


def test_dumps_unpicklable():
    class LockReader(DataSourceReader):
        def __init__(self) -> None:
            self.lock = threading.Lock()

        def read(self, partition):
            yield (1,)

    with pytest.raises(TypeError, match="must be picklable"):
        _dumps(LockReader(), "DataSourceReader")


def test_pickle_by_value():
    with _pickle_by_value():
        registered = cloudpickle.list_registry_pickle_by_value()
        assert "snowflake.snowpark.datasource" in registered
        assert conversion.__name__ in registered
        assert CaseInsensitiveDict.__module__ in registered
        data = cloudpickle.dumps(InputPartition(1))
    assert "snowflake.snowpark.datasource" not in (
        cloudpickle.list_registry_pickle_by_value()
    )
    assert cloudpickle.loads(data).value == 1


def test_pickle_by_value_requires_cloudpickle_2(monkeypatch):
    monkeypatch.delattr(cloudpickle, "register_pickle_by_value")
    with pytest.raises(ImportError, match=r"require cloudpickle>=2\.0"):
        with _pickle_by_value():
            pass


def test_udtf_handler_module_not_found_message():
    schema = StructType([StructField("I", LongType())])

    class Missing:
        def __reduce__(self):
            return (__import__, ("not_installed_module_xyz",))

    handler = _build_udtf_handler(pickle.dumps(Missing()), _NONE_PARTITIONS, schema)
    with pytest.raises(ModuleNotFoundError) as exc_info:
        handler()
    message = str(exc_info.value)
    assert "snowpark.packages" in message
    assert "snowpark.imports" in message


def test_resolve_udtf_packages():
    assert _resolve_udtf_packages(None) == ["snowflake-snowpark-python"]
    assert _resolve_udtf_packages(["requests"]) == [
        "requests",
        "snowflake-snowpark-python",
    ]
    assert _resolve_udtf_packages(["snowflake-snowpark-python==1.40.0"]) == [
        "snowflake-snowpark-python==1.40.0"
    ]
    assert _resolve_udtf_packages(["Snowflake-Snowpark-Python>=1.40"]) == [
        "Snowflake-Snowpark-Python>=1.40"
    ]


def test_local_modules_of():
    import sys
    import types

    local_module = types.ModuleType("my_local_source")
    local_module.__file__ = "/tmp/my_project/my_local_source.py"
    exec(
        "from snowflake.snowpark.datasource import DataSourceReader\n"
        "class LocalReader(DataSourceReader):\n"
        "    def read(self, partition):\n"
        "        yield (1,)\n",
        local_module.__dict__,
    )
    with mock.patch.dict(sys.modules, {"my_local_source": local_module}):
        reader = local_module.LocalReader()
        assert _local_modules_of([reader, reader, InputPartition(1)]) == [local_module]
    # Snowpark, the standard library and builtins are pickled by reference
    assert _local_modules_of([InputPartition(1), decimal.Decimal(1), 1]) == []


def test_local_modules_of_collects_imported_local_modules(tmp_path):
    import sys

    (tmp_path / "cds_helper_leaf.py").write_text("def leaf():\n    return 1\n")
    (tmp_path / "cds_helper_mid.py").write_text(
        "from cds_helper_leaf import leaf\n" "def mid():\n    return leaf()\n"
    )
    (tmp_path / "cds_helper_cls.py").write_text("class Helper:\n    pass\n")
    (tmp_path / "cds_source.py").write_text(
        "import cds_helper_mid\n"
        "import snowflake.snowpark.datasource\n"
        "from cds_helper_cls import Helper\n"
        "from snowflake.snowpark.datasource import DataSourceReader\n"
        "class SourceReader(DataSourceReader):\n"
        "    def read(self, partition):\n        yield (1,)\n"
    )
    names = ["cds_helper_leaf", "cds_helper_mid", "cds_helper_cls", "cds_source"]
    sys.path.insert(0, str(tmp_path))
    try:
        import cds_source

        modules = _local_modules_of([cds_source.SourceReader()])
        assert sorted(m.__name__ for m in modules) == sorted(names)
    finally:
        sys.path.remove(str(tmp_path))
        for name in names:
            sys.modules.pop(name, None)


def test_local_modules_of_scans_main_globals(tmp_path):
    import sys
    import types

    (tmp_path / "cds_main_helper.py").write_text("def helper():\n    return 1\n")
    sys.path.insert(0, str(tmp_path))
    main = types.ModuleType("__main__")
    try:
        import cds_main_helper

        exec(
            "import cds_main_helper\n"
            "from snowflake.snowpark.datasource import DataSourceReader\n"
            "class MainReader(DataSourceReader):\n"
            "    def read(self, partition):\n        yield (cds_main_helper.helper(),)\n",
            main.__dict__,
        )
        main.MainReader.__module__ = "__main__"
        with mock.patch.dict(sys.modules, {"__main__": main}):
            modules = _local_modules_of([main.MainReader()])
        # __main__ itself is pickled by value by cloudpickle
        assert modules == [cds_main_helper]
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop("cds_main_helper", None)


def test_decimal_converter_with_38_digits():
    convert = conversion._decimal_converter(38, 2)
    assert convert(decimal.Decimal("1" * 36 + ".005")) == decimal.Decimal(
        "1" * 36 + ".01"
    )
    assert conversion._decimal_converter(38, 10)(
        decimal.Decimal("12345678901234567890123456.1234567890")
    ) == decimal.Decimal("12345678901234567890123456.1234567890")
    assert conversion._decimal_converter(38, 0)(decimal.Decimal(10**35)) == 10**35
    schema = StructType([StructField("N", DecimalType(38, 0))])
    # the UDTF
    handler = _build_udtf_handler(
        cloudpickle.dumps(_BatchReader([(10**35,)])), _NONE_PARTITIONS, schema
    )
    assert list(handler().process(0)) == [(10**35,)]


@requires_pyarrow
def test_decimal_38_digits_rows_and_arrow():
    schema = StructType([StructField("N", DecimalType(38, 2))])
    matcher = FieldMatcher(schema)
    value = decimal.Decimal("1" * 36 + ".005")
    table = conversion.rows_to_arrow_table([(value,)], matcher, 0)
    assert table.column("N").to_pylist() == [decimal.Decimal("1" * 36 + ".01")]
    batch = pa.record_batch(
        {"n": pa.array([decimal.Decimal("1" * 36 + ".12")], pa.decimal128(38, 2))}
    )
    table = conversion.arrow_to_staged_table(batch, matcher, 0)
    assert table.column("N").to_pylist() == [decimal.Decimal("1" * 36 + ".12")]


def test_udtf_value_parity():
    schema = StructType(
        [
            StructField("I", LongType()),
            StructField("N", DecimalType(10, 2)),
        ]
    )
    handler = _build_udtf_handler(
        cloudpickle.dumps(_BatchReader([(2.0, decimal.Decimal("1.005"))])),
        _NONE_PARTITIONS,
        schema,
    )
    assert list(handler().process(0)) == [(2, decimal.Decimal("1.01"))]
    bad = _build_udtf_handler(
        cloudpickle.dumps(_BatchReader([(1.7, None)])), _NONE_PARTITIONS, schema
    )
    with pytest.raises(RuntimeError, match="not an integer"):
        list(bad().process(0))


@pytest.mark.parametrize(
    "value, expected",
    [
        (3, 3),
        (True, 1),
        (2.0, 2),
        (decimal.Decimal("2"), 2),
        (decimal.Decimal("2.0"), 2),
        (-0.0, 0),
    ],
)
def test_to_integer_accepts_integral_values(value, expected):
    result = conversion._to_integer(value)
    assert result == expected
    assert isinstance(result, int)


@pytest.mark.parametrize(
    "value",
    [
        1.7,
        decimal.Decimal("1.5"),
        float("nan"),
        float("inf"),
        -float("inf"),
        decimal.Decimal("NaN"),
        decimal.Decimal("Infinity"),
    ],
)
def test_to_integer_rejects_non_integral_values(value):
    with pytest.raises(ValueError, match="not an integer"):
        conversion._to_integer(value)


def test_to_integer_numpy():
    np = pytest.importorskip("numpy")
    assert conversion._to_integer(np.float32(2.0)) == 2
    assert conversion._to_integer(np.int64(5)) == 5
    with pytest.raises(ValueError, match="not an integer"):
        conversion._to_integer(np.float32(1.5))
    with pytest.raises(ValueError, match="not an integer"):
        conversion._to_integer(np.float64("nan"))


def test_ddl_names_are_matched_like_in_schemas():
    from snowflake.snowpark._internal.data_source.datasource_partitioner import (
        DataSourcePartitioner,
    )

    schema = DataSourcePartitioner.formatting_custom_schema(
        'camelCase STRING, "my col" INT, "QuotedCase" INT, plain tinyint'
    )
    matcher = FieldMatcher(schema)
    assert to_row_tuple(
        {"camelCase": "x", "my col": 1, "QuotedCase": 3, "plain": 2}, matcher
    ) == ("x", 1, 3, 2)
    # unquoted names are matched case-insensitively, and quoted names exactly
    assert to_row_tuple(
        {"CAMELcase": "x", "my col": 1, "QuotedCase": 3, "PLAIN": 2}, matcher
    ) == ("x", 1, 3, 2)
    with pytest.raises(ValueError, match="missing the schema fields"):
        to_row_tuple(
            {"CAMELcase": "x", "MY COL": 1, "quotedcase": 3, "PLAIN": 2}, matcher
        )


@pytest.mark.parametrize("value", ["5", b"5"])
def test_to_integer_rejects_strings(value):
    with pytest.raises(ValueError, match="not an integer"):
        conversion._to_integer(value)


def test_to_float():
    assert conversion._to_float(decimal.Decimal("1.5")) == 1.5
    with pytest.raises(ValueError, match="not a number"):
        conversion._to_float(True)
    assert conversion._to_float(2) == 2.0
    assert conversion._to_float(1.5) == 1.5
    with pytest.raises(ValueError, match="not a number"):
        conversion._to_float("1.5")


@requires_pyarrow
def test_rows_to_arrow_table_value_parity():
    schema = StructType([StructField("F", DoubleType()), StructField("I", LongType())])
    matcher = FieldMatcher(schema)
    table = conversion.rows_to_arrow_table([(decimal.Decimal("1.5"), True)], matcher, 0)
    assert table.to_pylist() == [{"F": 1.5, "I": 1}]
    with pytest.raises(SnowparkDataframeReaderException, match="column I"):
        conversion.rows_to_arrow_table([(1.0, "5")], matcher, 0)


@requires_pyarrow
def test_not_null_columns_reject_nulls():
    schema = StructType([StructField("I", LongType(), nullable=False)])
    matcher = FieldMatcher(schema)
    with pytest.raises(SnowparkDataframeReaderException, match="NOT NULL column"):
        conversion.rows_to_arrow_table([(1,), (None,)], matcher, 0)
    with pytest.raises(SnowparkDataframeReaderException, match="NOT NULL column"):
        conversion.arrow_to_staged_table(
            pa.record_batch({"i": pa.array([1, None])}), matcher, 0
        )


def test_local_modules_of_skips_imported_modules(tmp_path):
    import sys

    (tmp_path / "cds_uploaded.py").write_text("class Up:\n    pass\n")
    (tmp_path / "cds_not_uploaded.py").write_text("class NotUp:\n    pass\n")
    sys.path.insert(0, str(tmp_path))
    try:
        import cds_not_uploaded
        import cds_uploaded

        objects = [cds_uploaded.Up(), cds_not_uploaded.NotUp()]
        assert len(_local_modules_of(objects)) == 2
        for imports in (
            [str(tmp_path / "cds_uploaded.py")],
            [(str(tmp_path / "cds_uploaded.py"), None)],
            ["@stage/x.py", str(tmp_path / "cds_uploaded.py")],
        ):
            assert _local_modules_of(objects, imports) == [cds_not_uploaded]
        # an uploaded directory
        assert _local_modules_of(objects, [str(tmp_path)]) == []
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop("cds_uploaded", None)
        sys.modules.pop("cds_not_uploaded", None)


def test_dumps_error_mentions_module_level_variables():
    class Unpicklable:
        def __reduce__(self):
            raise TypeError("nope")

    with pytest.raises(TypeError, match="module-level variables"):
        _dumps(Unpicklable(), "DataSourceReader")


def test_udtf_ingestion_falls_back_to_pickling_modules_by_reference(tmp_path):
    import sys

    from snowflake.snowpark._internal.data_source.custom import ingestion
    from snowflake.snowpark._internal.data_source.custom.options import EngineOptions

    (tmp_path / "cds_lock_mod.py").write_text(
        "import threading\n"
        "from snowflake.snowpark.datasource import DataSourceReader\n"
        "_lock = threading.Lock()\n"
        "class LockReader(DataSourceReader):\n"
        "    def read(self, partition):\n"
        "        with _lock:\n"
        "            yield (1,)\n"
    )
    sys.path.insert(0, str(tmp_path))
    try:
        import cds_lock_mod

        reader = cds_lock_mod.LockReader()
        # the module-level lock can't be pickled by value
        with pytest.raises(TypeError, match="module-level variables"):
            with _pickle_by_value(_local_modules_of([reader])):
                _dumps(reader, "DataSourceReader")

        used_modules = []
        original = ingestion._pickle_by_value

        def spy(modules=()):
            used_modules.append(list(modules))
            return original(modules)

        session = mock.MagicMock()
        schema = StructType([StructField("I", LongType())])
        with mock.patch.object(ingestion, "_pickle_by_value", spy), mock.patch.object(
            ingestion.BaseDriver, "keep_nullable_attributes"
        ), mock.patch.object(ingestion, "cast_udtf_output_columns"):
            ingestion._udtf_ingestion(
                session, reader, [InputPartition(0)], schema, EngineOptions(), {}
            )
        assert [m.__name__ for m in used_modules[0]] == ["cds_lock_mod"]
        # then by reference, for the pickling and for registering the UDTF
        assert used_modules[1:] == [[], []]
        session.udtf.register.assert_called_once()
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop("cds_lock_mod", None)


def test_udtf_handler_rejects_nulls_in_not_null_columns():
    schema = StructType([StructField("I", LongType(), nullable=False)])
    handler = _build_udtf_handler(
        cloudpickle.dumps(_BatchReader([(None,)])), _NONE_PARTITIONS, schema
    )
    with pytest.raises(RuntimeError, match="column I .*NOT NULL column"):
        list(handler().process(0))


@requires_pyarrow
@pytest.mark.parametrize(
    "datatype, column",
    [
        (TimestampType(), pa.array([1700000000])),
        (TimestampType(), pa.array([1.5])),
        (DateType(), pa.array([19000])),
        (TimeType(), pa.array([3600])),
        (LongType(), pa.array(["5"])),
        (LongType(), pa.array([b"5"])),
        (DoubleType(), pa.array(["1.5"])),
        (BooleanType(), pa.array(["true"])),
        (BooleanType(), pa.array([1])),
    ]
    + [
        (datatype, column)
        for datatype in (LongType(), DoubleType(), DecimalType(10, 2))
        for column in (
            pa.array([datetime.datetime(2020, 1, 2, 3, 4, 5)]),
            pa.array([datetime.date(2020, 1, 2)]),
            pa.array([datetime.time(1, 2, 3)]),
            pa.array([datetime.timedelta(seconds=5)]),
        )
    ]
    + [
        (StringType(), column)
        for column in (
            pa.array([True]),
            pa.array([datetime.datetime(2020, 1, 2, 3, 4, 5)]),
            pa.array([datetime.date(2020, 1, 2)]),
            pa.array([datetime.time(1, 2, 3)]),
            pa.array([datetime.timedelta(seconds=5)]),
        )
    ],
)
def test_arrow_rejects_conversions_that_rows_reject(datatype, column):
    matcher = FieldMatcher(StructType([StructField("C", datatype)]))
    with pytest.raises(
        SnowparkDataframeReaderException, match="column C .* partition 4"
    ):
        conversion.arrow_to_staged_table(pa.record_batch({"c": column}), matcher, 4)


@requires_pyarrow
def test_arrow_accepts_lossless_widenings():
    def staged(datatype, column):
        matcher = FieldMatcher(StructType([StructField("A", datatype)]))
        table = conversion.arrow_to_staged_table(pa.table({"A": column}), matcher, 0)
        return table.column(0).to_pylist()

    for arrow_type in (pa.int8(), pa.uint8(), pa.int16(), pa.uint32(), pa.int64()):
        assert staged(LongType(), pa.array([1, None], arrow_type)) == [1, None]
    for arrow_type in (pa.float16(), pa.float32(), pa.float64()):
        assert staged(DoubleType(), pa.array([1.5, None], arrow_type)) == [1.5, None]
    assert staged(DecimalType(10, 2), pa.array([1], pa.int8())) == [
        decimal.Decimal("1.00")
    ]
    assert staged(DecimalType(10, 2), pa.array([decimal.Decimal("1.5")])) == [
        decimal.Decimal("1.50")
    ]
    for arrow_type in (pa.string(), pa.large_string()):
        assert staged(StringType(), pa.array(["a"], arrow_type)) == ["a"]
    for arrow_type in (pa.binary(), pa.large_binary(), pa.binary(1)):
        assert staged(BinaryType(), pa.array([b"a"], arrow_type)) == [b"a"]
    assert staged(BooleanType(), pa.array([True, None])) == [True, None]
    for arrow_type in (pa.date32(), pa.date64()):
        assert staged(
            DateType(), pa.array([datetime.date(2024, 1, 2)], arrow_type)
        ) == [datetime.date(2024, 1, 2)]
    for arrow_type in (
        pa.time32("s"),
        pa.time32("ms"),
        pa.time64("us"),
        pa.time64("ns"),
    ):
        assert staged(TimeType(), pa.array([datetime.time(1, 2, 3)], arrow_type)) == [
            datetime.time(1, 2, 3)
        ]
    for arrow_type in (pa.timestamp("s"), pa.timestamp("us", tz="UTC")):
        assert staged(
            TimestampType(), pa.array([datetime.datetime(2024, 1, 2)], arrow_type)
        )[0].startswith("2024-01-02T00:00:00")
    # null columns fit any type
    for datatype in (
        LongType(),
        DecimalType(5, 2),
        StringType(),
        TimestampType(),
        TimeType(),
        VariantType(),
        MapType(StringType(), LongType()),
    ):
        assert staged(datatype, pa.array([None, None], pa.null())) == [None, None]
    assert staged(LongType(), pa.array([1, 2]).dictionary_encode()) == [1, 2]


@requires_pyarrow
@pytest.mark.parametrize(
    "datatype, column",
    [
        (StringType(), pa.array([1])),
        (StringType(), pa.array([1.5])),
        (StringType(), pa.array([True])),
        (StringType(), pa.array([b"a"])),
        (StringType(), pa.array([datetime.date(2024, 1, 2)])),
        (LongType(), pa.array([1.0])),
        (LongType(), pa.array([True])),
        (LongType(), pa.array([decimal.Decimal("1")])),
        (DoubleType(), pa.array([1])),
        (DoubleType(), pa.array([decimal.Decimal("1.5")])),
        (DecimalType(10, 2), pa.array([1.5])),
        (DecimalType(10, 2), pa.array(["1.5"])),
        (DateType(), pa.array(["2024-01-02"])),
        (TimeType(), pa.array(["01:02:03"])),
        (TimestampType(), pa.array(["2024-01-02 03:04:05"])),
        (TimestampType(), pa.array([datetime.date(2024, 1, 2)])),
        (BinaryType(), pa.array(["abc"])),
        (BooleanType(), pa.array([1])),
        (ArrayType(), pa.array([1])),
        (MapType(StringType(), LongType()), pa.array([[1]])),
        (StructType([StructField("A", LongType())]), pa.array([[1]])),
    ],
)
def test_arrow_rejects_other_types(datatype, column):
    matcher = FieldMatcher(StructType([StructField("A", datatype)]))
    with pytest.raises(
        SnowparkDataframeReaderException, match="column A .*can't be converted"
    ):
        conversion.arrow_to_staged_table(pa.table({"A": column}), matcher, 0)


@requires_pyarrow
def test_arrow_safe_casts_raise():
    def staged(datatype, column):
        matcher = FieldMatcher(StructType([StructField("A", datatype)]))
        return conversion.arrow_to_staged_table(pa.table({"A": column}), matcher, 0)

    with pytest.raises(SnowparkDataframeReaderException, match="column A"):
        staged(LongType(), pa.array([2**63], pa.uint64()))
    with pytest.raises(SnowparkDataframeReaderException, match="column A"):
        staged(TimeType(), pa.array([1], pa.time64("ns")))
    assert staged(TimeType(), pa.array([1000], pa.time64("ns"))).column(
        0
    ).to_pylist() == [datetime.time(0, 0, 0, 1)]


@pytest.mark.parametrize("value", [True, False])
def test_to_bool_accepts_booleans(value):
    assert conversion._to_bool(value) is value


@pytest.mark.parametrize("value", ["true", 1, 0, 1.0, object()])
def test_to_bool_rejects_other_values(value):
    with pytest.raises(ValueError, match="not a boolean"):
        conversion._to_bool(value)


def test_to_bool_numpy():
    np = pytest.importorskip("numpy")
    assert conversion._to_bool(np.bool_(True)) is True


@requires_pyarrow
def test_boolean_columns_accept_only_booleans():
    schema = StructType([StructField("B", BooleanType())])
    matcher = FieldMatcher(schema)
    assert conversion.rows_to_arrow_table(
        [(True,), (None,)], matcher, 0
    ).to_pylist() == [
        {"B": True},
        {"B": None},
    ]
    with pytest.raises(SnowparkDataframeReaderException, match="column B"):
        conversion.rows_to_arrow_table([("true",)], matcher, 0)
    handler = _build_udtf_handler(
        cloudpickle.dumps(_BatchReader([("true",)])), _NONE_PARTITIONS, schema
    )
    with pytest.raises(RuntimeError, match="not a boolean"):
        list(handler().process(0))


@requires_pyarrow
def test_decimal_columns_accept_numpy_numbers():
    np = pytest.importorskip("numpy")
    schema = StructType([StructField("N", DecimalType(10, 2))])
    matcher = FieldMatcher(schema)
    values = [np.int64(3), np.float32(1.5), np.float64(2.345), np.int32(-4)]
    expected = [
        decimal.Decimal("3.00"),
        decimal.Decimal("1.50"),
        decimal.Decimal("2.35"),
        decimal.Decimal("-4.00"),
    ]
    table = conversion.rows_to_arrow_table([(v,) for v in values], matcher, 0)
    assert [r["N"] for r in table.to_pylist()] == expected


def test_semi_structured_values_accept_numpy_scalars():
    np = pytest.importorskip("numpy")
    value = {
        "i": np.int64(1),
        "f": [np.float32(1.5), np.float64(2.5)],
        "b": np.bool_(True),
        "n": (np.int8(3),),
    }
    assert json.loads(conversion._json_dumps(value)) == {
        "i": 1,
        "f": [1.5, 2.5],
        "b": True,
        "n": [3],
    }
    assert conversion._to_json_compatible(np.int64(1)) == 1
    assert type(conversion._to_json_compatible(np.int64(1))) is int
    # Decimals are encoded as before
    assert conversion._json_dumps(decimal.Decimal("1.5")) == json.dumps(
        decimal.Decimal("1.5"), cls=conversion.PythonObjJSONEncoder
    )


@pytest.mark.parametrize(
    "datatype, value",
    [
        (DateType(), 5),
        (DateType(), 5.5),
        (DateType(), True),
        (TimeType(), 5),
        (TimeType(), True),
        (TimeType(), datetime.datetime(2024, 1, 1, 3)),
        (TimeType(), datetime.date(2024, 1, 1)),
        (TimestampType(), 5),
        (TimestampType(), b"2024-01-01"),
        (BinaryType(), 5),
        (LongType(), 2**63),
        (LongType(), -(2**63) - 1),
        (LongType(), 1e30),
        (LongType(), decimal.Decimal(2**70)),
        (DecimalType(5, 2), decimal.Decimal("12345.67")),
        (DecimalType(5, 2), 1000),
        (DecimalType(5, 2), decimal.Decimal("NaN")),
        (DecimalType(5, 2), float("inf")),
        (DecimalType(5, 2), True),
    ],
)
def test_converters_reject_values_that_staging_rejects(datatype, value):
    schema = StructType([StructField("A", datatype)])
    converter = conversion._arrow_type_and_converter(datatype)[1]
    with pytest.raises(ValueError):
        converter(value)
    # staging rows fails with an error that names the column
    with pytest.raises(SnowparkDataframeReaderException, match="column A"):
        conversion.rows_to_arrow_table([(value,)], FieldMatcher(schema), 0)


def test_converters_accept_values_that_staging_accepts():
    day = datetime.date(2024, 1, 2)

    def convert(datatype, value):
        return conversion._arrow_type_and_converter(datatype)[1](value)

    assert convert(DateType(), "2024-01-02") == day
    assert convert(DateType(), datetime.datetime(2024, 1, 2, 3)) == day
    assert convert(TimeType(), "01:02:03") == datetime.time(1, 2, 3)
    assert convert(BinaryType(), "abc") == b"abc"
    assert convert(BinaryType(), bytearray(b"abc")) == b"abc"
    assert convert(LongType(), 2**63 - 1) == 2**63 - 1
    assert convert(LongType(), -(2**63)) == -(2**63)
    assert convert(DecimalType(5, 2), "123.455") == decimal.Decimal("123.46")
    assert convert(TimestampType(), day) == "2024-01-02T00:00:00.000000000"
    now = datetime.datetime(2024, 1, 2, 3)
    assert convert(TimestampType(), now) == "2024-01-02T03:00:00.000000000"
    assert (
        convert(TimestampType(), "2024-01-02 03:04:05")
        == "2024-01-02T03:04:05.000000000"
    )


@requires_pyarrow
def test_arrow_conversions():
    import pyarrow as pa

    def staged(datatype, column):
        schema = StructType([StructField("A", datatype)])
        table = conversion.arrow_to_staged_table(
            pa.table({"A": column}), FieldMatcher(schema), 0
        )
        return table.column(0).to_pylist()

    # casts that stay safe
    with pytest.raises(SnowparkDataframeReaderException, match="column A"):
        staged(LongType(), pa.array([1.5]))
    # sources that rows reject
    for datatype in (TimestampType(), DateType(), TimeType()):
        with pytest.raises(
            SnowparkDataframeReaderException, match="can't be converted"
        ):
            staged(datatype, pa.array([b"2024-01-02"]))
    for column in (
        pa.array([datetime.datetime(2024, 1, 1)], pa.timestamp("us")),
        pa.array([datetime.datetime(2024, 1, 1)], pa.timestamp("us", tz="UTC")),
    ):
        with pytest.raises(
            SnowparkDataframeReaderException, match="can't be converted"
        ):
            staged(TimeType(), column)
    # decimals follow the precision of the column
    with pytest.raises(SnowparkDataframeReaderException, match="does not fit"):
        staged(DecimalType(5, 2), pa.array([decimal.Decimal("12345.67")]))
    assert staged(BinaryType(), pa.array([b"abc"])) == [b"abc"]


@requires_pyarrow
def test_string_length_is_enforced():
    schema = StructType([StructField("S", StringType(3))])
    matcher = FieldMatcher(schema)
    table = conversion.rows_to_arrow_table([("abc",), (None,), ("é",)], matcher, 0)
    assert table.column("S").to_pylist() == ["abc", None, "é"]
    # the length of the converted string counts
    assert conversion.rows_to_arrow_table([(123,), (1.5,)], matcher, 0).num_rows == 2
    for value in ("abcd", 1234, b"ab", True, False):
        with pytest.raises(
            SnowparkDataframeReaderException, match="column S .*partition 5.*at most 3"
        ):
            conversion.rows_to_arrow_table([(value,)], matcher, 5)
    for column in (
        pa.array(["abc", None]),
        pa.array(["abc"], pa.large_string()),
        pa.array(["abc"]).dictionary_encode(),
    ):
        batch = pa.record_batch({"s": column})
        assert conversion.arrow_to_staged_table(batch, matcher, 0).num_rows > 0
    for column in (
        pa.array(["abcd"]),
        pa.array(["ab", "abcd"], pa.large_string()),
        pa.array(["abcd"]).dictionary_encode(),
    ):
        with pytest.raises(
            SnowparkDataframeReaderException, match="column S .*partition 6.*at most 3"
        ):
            conversion.arrow_to_staged_table(pa.record_batch({"s": column}), matcher, 6)
    # no limit without a length
    unbounded = FieldMatcher(StructType([StructField("S", StringType())]))
    assert conversion.rows_to_arrow_table([("a" * 1000,)], unbounded, 0).num_rows == 1


@pytest.mark.parametrize(
    "value, expected",
    [
        ("2024-01-02", datetime.date(2024, 1, 2)),
        (datetime.date(2024, 1, 2), datetime.date(2024, 1, 2)),
        (datetime.datetime(2024, 1, 2, 3), datetime.date(2024, 1, 2)),
    ],
)
def test_to_date_accepts(value, expected):
    assert conversion._to_date(value) == expected


@pytest.mark.parametrize(
    "value",
    ["20240102", "2024-W01-1", "2024-01-02T03:04:05", " 2024-01-02", "2024-1-2", "", 5],
)
def test_to_date_rejects_the_same_strings_on_every_python_version(value):
    with pytest.raises(ValueError):
        conversion._to_date(value)


@pytest.mark.parametrize(
    "value, expected",
    [
        ("03:04", datetime.time(3, 4)),
        ("03:04:05", datetime.time(3, 4, 5)),
        ("03:04:05.123", datetime.time(3, 4, 5, 123000)),
        ("03:04:05.123456", datetime.time(3, 4, 5, 123456)),
        (datetime.time(3, 4), datetime.time(3, 4)),
    ],
)
def test_to_time_accepts(value, expected):
    assert conversion._to_time(value) == expected


@pytest.mark.parametrize(
    "value",
    [
        "030405",
        "03",
        "03:04:05Z",
        "03:04:05+01:00",
        "03:04:05.1",
        "25:00",
        "03:04:05.1234567",
        "",
        5,
    ],
)
def test_to_time_rejects_the_same_strings_on_every_python_version(value):
    with pytest.raises(ValueError):
        conversion._to_time(value)


@requires_pyarrow
def test_dictionary_encoded_columns_are_decoded():
    def staged(datatype, column):
        matcher = FieldMatcher(StructType([StructField("A", datatype)]))
        table = conversion.arrow_to_staged_table(
            pa.record_batch({"a": column}), matcher, 0
        )
        return table.column(0).to_pylist()

    assert staged(
        TimeType(), pa.array([datetime.time(1, 2, 3), None]).dictionary_encode()
    ) == [datetime.time(1, 2, 3), None]
    assert staged(LongType(), pa.array([1, 2, 1]).dictionary_encode()) == [1, 2, 1]
    assert staged(StringType(), pa.array(["a", "b"]).dictionary_encode()) == ["a", "b"]
    assert staged(VariantType(), pa.array(["a"]).dictionary_encode()) == ['"a"']
    # the source type checks see the decoded type
    with pytest.raises(SnowparkDataframeReaderException, match="can't be converted"):
        staged(TimeType(), pa.array([1, 2]).dictionary_encode())
    # tables have chunked columns
    matcher = FieldMatcher(StructType([StructField("A", StringType())]))
    table = pa.table({"a": pa.array(["01:02:03"]).dictionary_encode()})
    assert conversion.arrow_to_staged_table(table, matcher, 0).column(
        0
    ).to_pylist() == ["01:02:03"]
    # dictionaries of nested types, which cast() can't decode
    maps = pa.array([[("a", 1)], [("b", 2)]], pa.map_(pa.string(), pa.int64()))
    encoded = pa.DictionaryArray.from_arrays(pa.array([0, 1, None, 0], pa.int8()), maps)
    expected = ['{"a": 1}', '{"b": 2}', None, '{"a": 1}']
    assert staged(VariantType(), encoded) == expected
    assert staged(MapType(StringType(), LongType()), encoded) == expected
    matcher = FieldMatcher(StructType([StructField("A", VariantType())]))
    table = pa.Table.from_batches([pa.record_batch({"a": encoded})] * 2)
    assert (
        conversion.arrow_to_staged_table(table, matcher, 0).column(0).to_pylist()
        == expected * 2
    )


@requires_pyarrow
def test_arrow_times_must_be_within_a_day():
    matcher = FieldMatcher(StructType([StructField("A", TimeType())]))
    last = pa.array([86400 * 10**6 - 1, None], pa.time64("us"))
    assert conversion.arrow_to_staged_table(
        pa.record_batch({"a": last}), matcher, 0
    ).column(0).to_pylist() == [datetime.time(23, 59, 59, 999999), None]
    for column in (
        pa.array([86400 * 10**9 + 1000], pa.time64("ns")),
        pa.array([86400], pa.time32("s")),
        pa.array([-1], pa.time64("us")),
    ):
        with pytest.raises(SnowparkDataframeReaderException, match="between 00:00:00"):
            conversion.arrow_to_staged_table(pa.record_batch({"a": column}), matcher, 0)


@requires_pyarrow
def test_rows_reject_nat_for_timestamps():
    pd = pytest.importorskip("pandas")
    matcher = FieldMatcher(StructType([StructField("A", TimestampType())]))
    with pytest.raises(SnowparkDataframeReaderException, match="use None for NULL"):
        conversion.rows_to_arrow_table([(pd.NaT,)], matcher, 0)
    assert conversion.rows_to_arrow_table(
        [(pd.Timestamp("2024-01-01 10:00"),)], matcher, 0
    ).column(0).to_pylist() == ["2024-01-01T10:00:00.000000000"]


def test_integers_reject_huge_decimals_without_computing_them():
    assert conversion._to_integer(decimal.Decimal("0E+100")) == 0
    assert conversion._to_integer(decimal.Decimal("9223372036854775807")) == 2**63 - 1
    for value in ("1E+19", "1E+1000000", "-1E+1000000"):
        with pytest.raises(ValueError, match="out of range"):
            conversion._to_integer(decimal.Decimal(value))


@requires_pyarrow
def test_booleans_in_numeric_columns():
    np = pytest.importorskip("numpy")
    ints = FieldMatcher(StructType([StructField("A", LongType())]))
    for value in (True, np.bool_(True)):
        assert conversion.rows_to_arrow_table([(value,)], ints, 0).column(
            0
        ).to_pylist() == [1]
    with pytest.raises(SnowparkDataframeReaderException, match="can't be converted"):
        conversion.arrow_to_staged_table(
            pa.record_batch({"a": pa.array([True, False, None])}), ints, 0
        )
    for datatype in (DoubleType(), DecimalType(5, 2)):
        matcher = FieldMatcher(StructType([StructField("A", datatype)]))
        for value in (True, np.bool_(False)):
            with pytest.raises(
                SnowparkDataframeReaderException, match="column A .*not a number"
            ):
                conversion.rows_to_arrow_table([(value,)], matcher, 0)
        with pytest.raises(
            SnowparkDataframeReaderException, match="column A .*can't be converted"
        ):
            conversion.arrow_to_staged_table(
                pa.record_batch({"a": pa.array([True])}), matcher, 0
            )


def _reader_with_datasource(*classes):
    from snowflake.snowpark.dataframe_reader import DataFrameReader

    session = mock.MagicMock()
    session.datasource = DataSourceRegistration(session)
    for cls in classes:
        session.datasource.register(cls)
    return DataFrameReader(session)


def _loaded_args(reader, *args):
    with mock.patch(
        "snowflake.snowpark._internal.data_source.custom.ingestion.read_custom_data_source"
    ) as read:
        reader.load(*args)
    return read.call_args


def test_reader_format_accepts_class_with_reserved_name():
    class Csv(SimpleDataSource):
        @classmethod
        def name(cls):
            return "csv"

    reader = _reader_with_datasource().format(Csv)
    call = _loaded_args(reader)
    assert call.args[1] is Csv


def test_reader_format_unregistered_name():
    reader = _reader_with_datasource()
    with pytest.raises(ValueError, match="Invalid format 'unregistered'") as info:
        reader.format("unregistered")
    assert "session.datasource.register()" in str(info.value)
    reader = _reader_with_datasource(SimpleDataSource)
    with pytest.raises(ValueError, match="registered custom data sources") as info:
        reader.format("unregistered")
    assert "simpledatasource" in str(info.value)


def test_reader_options_are_case_insensitive_and_path_overrides():
    reader = _reader_with_datasource(SimpleDataSource).format("SimpleDataSource")
    reader.option("Key", 1).option("KEY", 2).option("key", 3).option("PATH", "old")
    call = _loaded_args(reader, "new")
    # the explicit path comes last, so it wins once the options are case-insensitive
    assert list(call.args[2].items()) == [("key", 3), ("PATH", "old"), ("path", "new")]
    assert split_options(call.args[2])[0] == {"key": "3", "path": "new"}
    call = _loaded_args(reader)
    assert call.args[2] == {"key": 3, "PATH": "old"}


def _view_types():
    if not (
        hasattr(pa.types, "is_string_view") and hasattr(pa, "string_view")
    ):  # pragma: no cover
        pytest.skip("this pyarrow has no view types")


def _stage(datatype, column):
    matcher = FieldMatcher(StructType([StructField("C", datatype)]))
    return conversion.arrow_to_staged_table(pa.table({"c": column}), matcher, 0)


@requires_pyarrow
@pytest.mark.parametrize("datatype", [LongType(), DoubleType()])
def test_arrow_view_text_is_rejected_for_numbers(datatype):
    _view_types()
    for column in (
        pa.array(["5"], pa.string_view()),
        pa.array([b"5"], pa.binary_view()),
    ):
        with pytest.raises(SnowparkDataframeReaderException, match="column C"):
            _stage(datatype, column)


@requires_pyarrow
@pytest.mark.parametrize(
    "datatype, value",
    [
        (StringType(), "abc"),
    ],
)
def test_arrow_string_view_matches_string(datatype, value):
    _view_types()
    expected = _stage(datatype, pa.array([value, None], pa.string()))
    actual = _stage(datatype, pa.array([value, None], pa.string_view()))
    assert actual.equals(expected)
    assert actual.column(0).to_pylist()[0] is not None


@requires_pyarrow
def test_arrow_binary_view_into_binary():
    _view_types()
    table = _stage(BinaryType(), pa.array([b"ab", None], pa.binary_view()))
    assert table.column(0).to_pylist() == [b"ab", None]


@requires_pyarrow
def test_arrow_map_in_fixed_size_list_is_staged_as_object():
    map_type = pa.map_(pa.string(), pa.int64())
    matcher = FieldMatcher(StructType([StructField("A", ArrayType())]))
    for list_type in (pa.list_(map_type, 1), pa.list_(map_type)):
        column = pa.array([[[("a", 1)]]], list_type)
        table = conversion.arrow_to_staged_table(pa.table({"a": column}), matcher, 0)
        assert table.column(0).to_pylist() == ['[{"a": 1}]']


def test_default_partition_is_none():
    class NoPartitions:
        def __init__(self) -> None:
            self.calls = []

        def read(self, partition):
            self.calls.append(partition)
            return iter(())

    class NotImplementedPartitions(NoPartitions):
        def partitions(self):
            raise NotImplementedError

    class EmptyPartitions(NoPartitions):
        def partitions(self):
            return []

    class NotImplementedInGenerator(NoPartitions):
        def partitions(self):
            yield InputPartition(1)
            raise NotImplementedError

    for reader in (
        NoPartitions(),
        NotImplementedPartitions(),
        EmptyPartitions(),
        NotImplementedInGenerator(),
    ):
        partitions = _get_partitions(reader)
        assert partitions == [None]
        reader.read(partitions[0])
        assert reader.calls == [None]
    # the base class of readers has the same default
    assert _get_partitions(_BatchReader([])) == [None]


@requires_pyarrow
@pytest.mark.parametrize("value", [b"5", bytearray(b"5"), memoryview(b"5")])
def test_decimal_rejects_binary(value):
    with pytest.raises(ValueError, match="binary"):
        conversion._decimal_converter(10, 2)(value)
    matcher = FieldMatcher(StructType([StructField("C", DecimalType(10, 2))]))
    with pytest.raises(SnowparkDataframeReaderException, match="column C"):
        conversion.rows_to_arrow_table([(value,)], matcher, 0)
    for arrow_type in (pa.binary(), pa.large_binary()):
        with pytest.raises(SnowparkDataframeReaderException, match="column C"):
            _stage(DecimalType(10, 2), pa.array([b"5"], arrow_type))


@requires_pyarrow
@pytest.mark.parametrize(
    "value, expected",
    [
        (True, "true"),
        (False, "false"),
        (1, "1"),
        (1.0, "1.0"),
        (decimal.Decimal("1.50"), "1.50"),
        (datetime.date(2024, 1, 2), "2024-01-02"),
        (datetime.datetime(2024, 1, 2, 3, 4, 5), "2024-01-02 03:04:05"),
        (b"ab", "b'ab'"),
        ("x", "x"),
    ],
)
def test_rows_into_string_columns_use_str(value, expected):
    matcher = FieldMatcher(StructType([StructField("S", StringType())]))
    table = conversion.rows_to_arrow_table([(value,), (None,)], matcher, 0)
    assert table.column("S").to_pylist() == [expected, None]


def test_rows_into_string_columns_use_str_for_numpy():
    np = pytest.importorskip("numpy")
    convert = conversion._string_converter(None)
    assert convert(np.int64(3)) == "3"
    assert convert(np.float64(1.5)) == "1.5"


@pytest.mark.parametrize(
    "item",
    [
        {"ID": 1},
        {"ID": 1, "Name": "a", "extra": 0},
        {"ID": 1, "id": 2, "Name": "a"},
        Row(ID=1),
        Row(ID=1, Name="a", extra=0),
        Row(ID=1, id=2, Name="a"),
    ],
)
def test_dicts_and_named_rows_must_match_the_schema_exactly(item):
    with pytest.raises(ValueError, match="must be exactly the schema fields"):
        to_row_tuple(item, FieldMatcher(SCHEMA))


def test_named_values_error_lists_the_names():
    matcher = FieldMatcher(SCHEMA)
    with pytest.raises(ValueError, match=r"missing the schema fields \['Name'\]"):
        to_row_tuple({"id": 1}, matcher)
    with pytest.raises(ValueError, match=r"has the names \['extra'\]"):
        to_row_tuple({"id": 1, "Name": "a", "extra": 0}, matcher)
    with pytest.raises(ValueError, match=r"\[\['ID', 'id'\]\]"):
        to_row_tuple({"ID": 1, "id": 2, "Name": "a"}, matcher)
    assert to_row_tuple(Row(id=1, Name="a"), matcher) == (1, "a")


@pytest.mark.parametrize(
    "value, expected",
    [
        ("2024-01-02", "2024-01-02T00:00:00.000000000"),
        ("2024-01-02 03:04", "2024-01-02T03:04:00.000000000"),
        ("2024-01-02T03:04", "2024-01-02T03:04:00.000000000"),
        ("2024-01-02 03:04:05", "2024-01-02T03:04:05.000000000"),
        ("2024-01-02T03:04:05.1", "2024-01-02T03:04:05.100000000"),
        ("2024-01-02 03:04:05.123456789", "2024-01-02T03:04:05.123456789"),
        ("2024-01-02 03:04:05Z", "2024-01-02T03:04:05.000000000+00:00"),
        ("2024-01-02T03:04:05+08:00", "2024-01-02T03:04:05.000000000+08:00"),
        ("2024-01-02 03:04-05:30", "2024-01-02T03:04:00.000000000-05:30"),
        (
            "2024-01-02 03:04:05.123456789+01:00",
            "2024-01-02T03:04:05.123456789+01:00",
        ),
        ("2024-02-29", "2024-02-29T00:00:00.000000000"),
        ("0001-01-01", "0001-01-01T00:00:00.000000000"),
    ],
)
def test_timestamp_strings_accept(value, expected):
    # staged in a fixed format, which is converted with explicit formats
    assert conversion._to_timestamp_string(value) == expected
    assert len(expected) == (35 if expected[-6] in "+-" else 29)
    assert (
        len(expected) - 6 * (expected[-6] in "+-") == conversion.TIMESTAMP_STRING_LENGTH
    )


@pytest.mark.parametrize(
    "value",
    [
        "",
        "yesterday",
        "2024-13-01",
        "2024-02-30",
        "2023-02-29",
        "2024-01-02 25:00",
        "2024-01-02 03:60",
        "2024-01-02 03:04:61",
        "2024-1-2",
        "20240102",
        "2024-01-02 03",
        "2024-01-02 03:04:05.",
        "2024-01-02 03:04:05.1234567890",
        "2024-01-02Z",
        "2024-01-02+01:00",
        "2024-01-02 03:04:05+0100",
        "2024-01-02 03:04:05+24:00",
        "2024-01-02 03:04:05+01:60",
        " 2024-01-02",
        "2024-01-02 ",
        "2024-01-02  03:04",
        "２０２４-01-02",
    ],
)
def test_timestamp_strings_reject(value):
    with pytest.raises(ValueError, match="is not a timestamp string"):
        conversion._to_timestamp_string(value)


@requires_pyarrow
def test_invalid_timestamp_strings_name_the_column():
    matcher = FieldMatcher(StructType([StructField("T", TimestampType())]))
    with pytest.raises(
        SnowparkDataframeReaderException, match="column T .*partition 2"
    ):
        conversion.rows_to_arrow_table([("2024-13-01",)], matcher, 2)


def test_json_dumps_keeps_decimals_exact():
    assert (
        conversion._json_dumps({"a": decimal.Decimal("0.12345678901234567")})
        == '{"a": 0.12345678901234567}'
    )
    assert (
        conversion._json_dumps([decimal.Decimal("9007199254740993"), 1])
        == "[9007199254740993, 1]"
    )
    # written without an exponent, which Snowflake may read as a float
    assert conversion._json_dumps(decimal.Decimal("1E+2")) == "100"
    assert conversion._json_dumps(decimal.Decimal("1.2345E-7")) == "0.00000012345"
    assert conversion._json_dumps(decimal.Decimal("0E-10")) == "0.0000000000"
    assert conversion._json_dumps(decimal.Decimal("1E+101")) == "1E+101"
    assert conversion._json_dumps(decimal.Decimal("1E-101")) == "1E-101"
    assert len(conversion._json_dumps(decimal.Decimal("1E+999999999"))) < 20
    assert conversion._json_dumps(decimal.Decimal("-0.50")) == "-0.50"
    value = {
        "d": decimal.Decimal("1.10"),
        "t": datetime.datetime(2024, 1, 2, 3),
        "b": b"\x01",
        3: [datetime.date(2024, 1, 2), (None, True, 1.5, "x")],
        "n": {"x": [decimal.Decimal("2")]},
    }
    assert json.loads(conversion._json_dumps(value)) == {
        "d": 1.1,
        "t": "2024-01-02T03:00:00",
        "b": "01",
        "3": ["2024-01-02", [None, True, 1.5, "x"]],
        "n": {"x": [2]},
    }
    for bad in (decimal.Decimal("NaN"), [decimal.Decimal("Infinity")]):
        with pytest.raises(ValueError, match="not a finite number"):
            conversion._json_dumps(bad)
    with pytest.raises(TypeError):
        conversion._json_dumps([decimal.Decimal("1"), object()])


def test_json_dumps_without_decimals_is_unchanged():
    value = {
        "t": datetime.datetime(2024, 1, 2, 3),
        "b": b"\x01",
        "f": [1.5, float("nan")],
        "u": "é",
        1: None,
    }
    assert conversion._json_dumps(value) == json.dumps(
        value, cls=conversion.PythonObjJSONEncoder
    )


@requires_pyarrow
def test_arrow_nested_dictionary_encoded_maps():
    maps = pa.array([[("a", 1)]], type=pa.map_(pa.string(), pa.int64()))
    encoded = pa.DictionaryArray.from_arrays(pa.array([0], type=pa.int32()), maps)
    nested = pa.ListArray.from_arrays(pa.array([0, 1], type=pa.int32()), encoded)
    source = pa.Table.from_arrays([nested], names=["V"])
    matcher = FieldMatcher(StructType([StructField("V", VariantType())]))
    assert (
        conversion.arrow_to_staged_table(source, matcher, 0).column(0)[0].as_py()
        == '[{"a": 1}]'
    )


def test_decimal_converter_ignores_the_context_of_the_caller():
    convert = conversion._decimal_converter(10, 2)
    with decimal.localcontext() as ctx:
        ctx.prec = 3
        ctx.rounding = decimal.ROUND_DOWN
        for trap in (
            decimal.Rounded,
            decimal.Inexact,
            decimal.Clamped,
            decimal.Subnormal,
        ):
            ctx.traps[trap] = True
        assert convert(decimal.Decimal("1.0")) == decimal.Decimal("1.00")
        assert convert(decimal.Decimal("12345.675")) == decimal.Decimal("12345.68")
        assert convert("1.005") == decimal.Decimal("1.01")
        assert convert(2) == decimal.Decimal("2.00")
        assert convert(0.125) == decimal.Decimal("0.13")
        ctx.traps[decimal.InvalidOperation] = False
        with pytest.raises(ValueError):
            convert("abc")
    assert conversion._decimal_converter(1, 0)(decimal.Decimal("1.0")) == 1


def test_decimal_converter_rejects_huge_exponents_without_computing_them():
    convert = conversion._decimal_converter(38, 2)
    with pytest.raises(ValueError, match="doesn't fit into 38 digits"):
        convert(decimal.Decimal("1E+999999999"))
    assert convert(decimal.Decimal("0E+999999999")) == decimal.Decimal("0.00")
    assert convert(decimal.Decimal("1E-999999999")) == decimal.Decimal("0.00")
    with pytest.raises(ValueError, match="doesn't fit into 2 digits"):
        conversion._decimal_converter(2, 2)(decimal.Decimal("1.0"))


class _FailingParquetWriter:
    """Makes the n-th call of the Parquet writer raise, once."""

    def __init__(self, fail_on_call) -> None:
        self.fail_on_call = fail_on_call
        self.calls = 0
        self.real = conversion.arrow_table_to_parquet_bytesio

    def __call__(self, table):
        self.calls += 1
        if self.calls == self.fail_on_call:
            raise OSError("disk full")
        return self.real(table)


@requires_pyarrow
def test_parquet_failure_after_a_queued_batch_is_not_retried():
    from snowflake.snowpark._internal.data_source.utils import (
        _task_fetch_data_from_source_with_retry,
    )

    def run(fail_on_call):
        reader = _partition_reader(_BatchReader([(0, "a"), (1, "b"), (2, "c")]), 1)
        writer = _FailingParquetWriter(fail_on_call)
        results = queue.Queue()
        with mock.patch(
            "snowflake.snowpark._internal.data_source.custom.ingestion.arrow_table_to_parquet_bytesio",
            writer,
        ):
            _task_fetch_data_from_source_with_retry(
                reader, (4, cloudpickle.dumps(None)), 4, results
            )
        return writer, results

    # the failure after a queued batch isn't retried, because it would duplicate the first rows
    with pytest.raises(SnowparkDataframeReaderException, match="partition 4") as info:
        run(fail_on_call=2)
    assert "attempts" not in str(info.value)
    assert isinstance(info.value.__cause__, OSError)
    # a failure on the first batch is retried, and every row is loaded once
    writer, results = run(fail_on_call=1)
    assert writer.calls == 4
    assert results.qsize() == 4  # 3 Parquet files and the completion signal


@requires_pyarrow
def test_parquet_buffer_state_is_reset_for_each_partition():
    reader = _partition_reader(_BatchReader([(0, "a")]), 1)
    partition = (0, cloudpickle.dumps(None))
    table = next(iter(reader.read(partition)))
    assert reader.data_to_parquet_bytesio(table) is not None
    assert reader._produced_buffer
    writer = _FailingParquetWriter(1)
    with mock.patch(
        "snowflake.snowpark._internal.data_source.custom.ingestion.arrow_table_to_parquet_bytesio",
        writer,
    ):
        # the next partition didn't produce a buffer yet, so its failure stays retryable
        next(iter(reader.read((1, cloudpickle.dumps(None)))))
        assert not reader._produced_buffer
        with pytest.raises(OSError):
            reader.data_to_parquet_bytesio(table)


def test_numpy_and_pandas_values_in_semi_structured_values():
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    dumps = conversion._json_dumps
    assert dumps(np.datetime64("2024-01-02")) == '"2024-01-02"'
    assert dumps(np.datetime64("2024-01-02T03:04:05")) == '"2024-01-02T03:04:05"'
    assert dumps([np.datetime64("2024-01-02T03:04:05.123", "ms")]) == (
        '["2024-01-02T03:04:05.123000"]'
    )
    assert dumps(np.datetime64("2024-01-02T03:04:05.123456789")) == (
        '"2024-01-02T03:04:05.123456789"'
    )
    assert dumps({"a": np.datetime64("NaT")}) == '{"a": null}'
    assert dumps(np.datetime64("NaT")) is None
    for value in (np.timedelta64(5, "ns"), [np.timedelta64(1, "D")]):
        with pytest.raises(ValueError, match="time delta"):
            dumps(value)
    assert dumps({"a": pd.NaT, "b": [pd.NaT]}) == '{"a": null, "b": [null]}'
    assert dumps(np.array([1, 2])) == "[1, 2]"
    assert dumps(np.array([[1.5], [2.5]])) == "[[1.5], [2.5]]"


@requires_pyarrow
def test_semi_structured_rows_are_type_checked():
    np = pytest.importorskip("numpy")
    import array

    def staged(datatype, value):
        matcher = FieldMatcher(StructType([StructField("A", datatype)]))
        return (
            conversion.rows_to_arrow_table([(value,)], matcher, 0).column(0)[0].as_py()
        )

    struct = StructType(
        [StructField("X", LongType()), StructField('"y"', StringType())]
    )
    for value in (
        [1, 2],
        (1, 2),
        array.array("i", [1, 2]),
        np.array([1, 2]),
        Row(1, 2),
    ):
        assert staged(ArrayType(), value) == "[1, 2]"
    assert staged(MapType(StringType(), LongType()), {"a": 1}) == '{"a": 1}'
    assert staged(struct, {"X": 1, "y": "a"}) == '{"X": 1, "y": "a"}'
    assert staged(struct, Row(X=1, y="a")) == '{"X": 1, "y": "a"}'
    # a sequence is converted to an object keyed by the field names
    for value in ((1, "a"), [1, "a"], Row(1, "a")):
        assert staged(struct, value) == '{"X": 1, "y": "a"}'
    for value in (1, "x", {"a": 1}.items(), {1, 2}, Row(a=1)):
        with pytest.raises(SnowparkDataframeReaderException, match="column A"):
            staged(ArrayType(), value)
    for value in (1, [1], "x", Row(1, 2)):
        with pytest.raises(SnowparkDataframeReaderException, match="column A"):
            staged(MapType(StringType(), LongType()), value)
    for value in (1, "x", (1,), [1, 2, 3], Row(1, 2, 3), {1, 2}):
        with pytest.raises(SnowparkDataframeReaderException, match="column A"):
            staged(struct, value)
    # variants accept anything, and nulls are always accepted
    assert staged(VariantType(), 5) == "5"
    assert staged(ArrayType(), None) is None


def test_validate_schema_rejects_duplicates_bad_decimals_and_nested_types():
    validate_schema(
        StructType(
            [
                StructField("A", DecimalType(38, 37)),
                StructField("B", ArrayType()),
                StructField("C", MapType(StringType(), ArrayType(LongType()))),
                StructField("D", StructType([StructField("X", DateType())])),
            ]
        )
    )
    for fields in (
        [StructField("a", LongType()), StructField('"A"', LongType())],
        [StructField("a", LongType()), StructField("A", LongType())],
    ):
        with pytest.raises(ValueError, match="more than one column named A"):
            validate_schema(StructType(fields))
    # quoted names with different cases are different columns
    validate_schema(
        StructType([StructField('"a"', LongType()), StructField('"A"', LongType())])
    )
    for precision, scale in ((0, 0), (39, 0), (10, 11), (10, -1)):
        with pytest.raises(ValueError, match="Column C .*precision"):
            validate_schema(
                StructType([StructField("C", DecimalType(precision, scale))])
            )
    for datatype in (
        ArrayType(GeographyType()),
        MapType(GeographyType(), StringType()),
        MapType(StringType(), GeographyType()),
        StructType([StructField("X", ArrayType(DecFloatType()))]),
        ArrayType(ArrayType(GeographyType())),
    ):
        with pytest.raises(NotImplementedError, match="of column C .*don't support"):
            validate_schema(StructType([StructField("C", datatype)]))
    with pytest.raises(ValueError, match="precision"):
        validate_schema(StructType([StructField("C", ArrayType(DecimalType(40, 0)))]))


@pytest.mark.parametrize(
    "result",
    [None, "ab", b"ab", {"a": InputPartition(1)}, 5, [1], [InputPartition(1), None]],
)
def test_partitions_must_be_input_partitions(result):
    class Reader:
        def partitions(self):
            return result

        def read(self, partition):
            return iter(())

    with pytest.raises(TypeError, match="must return a list of InputPartition"):
        _get_partitions(Reader())


def test_partitions_accepts_tuples_and_generators():
    class Reader:
        def __init__(self, make) -> None:
            self.make = make

        def partitions(self):
            return self.make()

    first, second = InputPartition(1), InputPartition(2)
    assert _get_partitions(Reader(lambda: (first, second))) == [first, second]
    assert _get_partitions(Reader(lambda: (p for p in [first]))) == [first]


def test_to_float_rejects_values_beyond_the_float_range():
    for value in (decimal.Decimal("1e999"), decimal.Decimal("-1e999")):
        with pytest.raises(ValueError, match="out of range"):
            conversion._to_float(value)
    with pytest.raises(OverflowError):
        conversion._to_float(10**400)
    assert conversion._to_float(decimal.Decimal("1e300")) == 1e300
    assert conversion._to_float(float("inf")) == float("inf")
    assert conversion._to_float(decimal.Decimal("Infinity")) == float("inf")


class _StatefulReader(DataSourceReader):
    def __init__(self) -> None:
        self.seen = 0

    def read(self, partition):
        self.seen += 1
        yield (self.seen, "a")


@requires_pyarrow
def test_each_partition_gets_a_fresh_reader():
    reader = _partition_reader(_StatefulReader())
    for partition_idx in range(3):
        tables = list(reader.read((partition_idx, cloudpickle.dumps(None))))
        assert tables[0].column("ID").to_pylist() == [1]


@requires_pyarrow
@pytest.mark.parametrize("result", [None, 5, object()])
def test_read_must_return_an_iterable(result):
    from snowflake.snowpark._internal.data_source.utils import (
        _task_fetch_data_from_source_with_retry,
    )

    class Reader(DataSourceReader):
        def read(self, partition):
            return result

    class Counting(Reader):
        calls = 0

    reader = _partition_reader(Reader())
    with pytest.raises(
        SnowparkDataframeReaderException,
        match="read\\(\\) must return an iterator.*partition 3",
    ) as info:
        _task_fetch_data_from_source_with_retry(
            reader, (3, cloudpickle.dumps(None)), 3, queue.Queue()
        )
    assert "attempts" not in str(info.value)


@requires_pyarrow
def test_read_may_return_a_list():
    class Reader(DataSourceReader):
        def read(self, partition):
            return [(1, "a"), (2, "b")]

    reader = _partition_reader(Reader())
    tables = list(reader.read((0, cloudpickle.dumps(None))))
    assert [r["ID"] for t in tables for r in t.to_pylist()] == [1, 2]


@requires_pyarrow
def test_reader_stops_for_every_item_when_the_stop_event_is_set():
    from snowflake.snowpark._internal.data_source.utils import (
        _task_fetch_data_from_source,
    )

    stop_event = threading.Event()
    consumed = []

    class Reader(DataSourceReader):
        def read(self, partition):
            for i in range(1000):
                consumed.append(i)
                if i == 3:
                    stop_event.set()
                yield (i, "a")

    reader = CustomPartitionReader(b"", SCHEMA, 100000)
    results = queue.Queue()
    # the unpickled reader would be a copy of the stop event, so the reader is not pickled
    with mock.patch(
        "snowflake.snowpark._internal.data_source.custom.ingestion.cloudpickle.loads",
        side_effect=[Reader(), None],
    ):
        _task_fetch_data_from_source(reader, (0, b""), 0, results, stop_event)
    # the read stopped quietly after the item that set the event, instead of at the end of the batch
    assert consumed == [0, 1, 2, 3]
    assert all(item[1] is None for item in list(results.queue))  # no Parquet data
    # the stop event is optional
    reader = CustomPartitionReader(
        cloudpickle.dumps(_BatchReader([(1, "a")])), SCHEMA, 2
    )
    results = queue.Queue()
    _task_fetch_data_from_source(reader, (0, cloudpickle.dumps(None)), 0, results)
    assert results.qsize() == 2


def _staged_values(datatype, item, nullable=True):
    matcher = FieldMatcher(StructType([StructField("A", datatype, nullable)]))
    if conversion.is_arrow_data(item):
        table = conversion.arrow_to_staged_table(item, matcher, 0)
    else:
        table = conversion.rows_to_arrow_table([item], matcher, 0)
    return table.column(0).to_pylist()


def _udtf_values(datatype, item, nullable=True):
    schema = StructType([StructField("A", datatype, nullable)])
    handler = _build_udtf_handler(
        cloudpickle.dumps(_BatchReader([item])), _NONE_PARTITIONS, schema
    )
    return [row[0] for row in handler().process(0)]


@requires_pyarrow
def test_udtf_converts_values_like_staged_reads():
    np = pytest.importorskip("numpy")
    cases = [
        (StringType(3), ["abc", b"abc", bytearray(b"ab"), "abcd", b"abcd", 123]),
        (StringType(3), [True, 1.5, 12345, np.int64(7)]),
        (
            StringType(),
            ["a" * 1000, b"\xff", True, False, 1.0, datetime.date(2024, 1, 2)],
        ),
        (DateType(), ["2024-01-02", "20240102", datetime.datetime(2024, 1, 2, 3), 5]),
        (TimeType(), ["03:04", "03:04:05.123", "03:04:05Z", "03:04:05.1"]),
        (DoubleType(), [1, decimal.Decimal("1.5"), True, np.bool_(True), "1"]),
        (DoubleType(), [datetime.date(2024, 1, 2), np.float32(1.5)]),
        (DecimalType(5, 2), [1.005, "1.234", np.int64(3), True, 12345.6]),
        (DecimalType(5, 2), [datetime.date(2024, 1, 2), float("nan")]),
        (LongType(), [True, np.bool_(False), 2.0, np.int64(3), 1.7, 2**63]),
        (LongType(), [datetime.date(2024, 1, 2), "5"]),
        (BinaryType(), ["abc", b"x", memoryview(b"y"), 5]),
        (BooleanType(), [np.bool_(True), "true", 1]),
        (
            TimestampType(),
            [
                datetime.date(2024, 1, 2),
                "2024-01-02 03:04:05",
                "2024-01-02T03:04:05.123456789+08:00",
                "2024-13-01",
                "yesterday",
                5,
            ],
        ),
        (VariantType(), [{"a": [1, decimal.Decimal("1.5")]}, "s"]),
        (ArrayType(), [[1, 2], (1, 2), np.array([1, 2]), 5, "x", {"a": 1}, Row(a=1)]),
        (MapType(StringType(), LongType()), [{"a": 1}, [1], "x"]),
        (
            StructType([StructField("X", LongType()), StructField('"y"', LongType())]),
            [(1, 2), [1, 2], Row(1, 2), {"X": 1}, Row(X=1), (1,), 5],
        ),
        (
            VariantType(),
            [np.datetime64("2024-01-02T03:04:05.123456789"), np.timedelta64(1, "D")],
        ),
        (DoubleType(), [decimal.Decimal("1e999"), decimal.Decimal("1e300")]),
    ]
    for datatype, values in cases:
        for value in values:
            try:
                expected = _staged_values(datatype, (value,))
            except SnowparkDataframeReaderException:
                with pytest.raises(RuntimeError, match="column A"):
                    _udtf_values(datatype, (value,))
            else:
                assert _udtf_values(datatype, (value,)) == expected, (datatype, value)
    for nullable in (True, False):
        try:
            expected = _staged_values(LongType(), (None,), nullable)
        except SnowparkDataframeReaderException:
            with pytest.raises(RuntimeError, match="column A .*NOT NULL"):
                _udtf_values(LongType(), (None,), nullable)
        else:
            assert _udtf_values(LongType(), (None,), nullable) == expected


@requires_pyarrow
def test_udtf_converts_arrow_data_like_staged_reads():
    cases = [
        (StringType(3), pa.array(["abc", None])),
        (StringType(3), pa.array(["abcd"]).dictionary_encode()),
        (TimeType(), pa.array(["01:02:03", None]).dictionary_encode()),
        (DateType(), pa.array(["20240102"])),
        (LongType(), pa.array([True, False, None])),
        (DoubleType(), pa.array([True])),
        (DecimalType(5, 2), pa.array([1.005])),
        (
            TimestampType(),
            pa.array([datetime.datetime(2024, 1, 2, 3)], pa.timestamp("ns")),
        ),
        (VariantType(), pa.array([{"x": 1}])),
        (BinaryType(), pa.array(["abc"])),
        (StringType(), pa.array([1])),
        (TimestampType(), pa.array(["2024-01-02 03:04:05"])),
        (DecimalType(10, 2), pa.array([1])),
        (DecimalType(10, 2), pa.array([decimal.Decimal("1.234")], pa.decimal128(5, 3))),
        (TimeType(), pa.array([1], pa.time64("ns"))),
        (TimeType(), pa.array([-1], pa.time64("us"))),
        (DoubleType(), pa.array([1])),
        (
            VariantType(),
            pa.DictionaryArray.from_arrays(
                pa.array([0], pa.int32()),
                pa.array([[("a", 1)]], pa.map_(pa.string(), pa.int64())),
            ),
        ),
    ]
    for datatype, column in cases:
        batch = pa.record_batch({"a": column})
        try:
            expected = _staged_values(datatype, batch)
        except SnowparkDataframeReaderException:
            with pytest.raises(RuntimeError, match="column A"):
                _udtf_values(datatype, batch)
        else:
            assert _udtf_values(datatype, batch) == expected, (datatype, column)


def test_local_modules_of_follows_instance_state(tmp_path):
    import sys

    (tmp_path / "cds_state_cfg.py").write_text("class Cfg:\n    pass\n")
    (tmp_path / "cds_state_slot.py").write_text("class Slot:\n    pass\n")
    (tmp_path / "cds_state_part.py").write_text(
        "class Part:\n    def __init__(self, v):\n        self.v = v\n"
    )
    (tmp_path / "cds_state_reader.py").write_text(
        "from snowflake.snowpark.datasource import DataSourceReader\n"
        "class Reader(DataSourceReader):\n"
        "    __slots__ = ('slot',)\n"
        "    def __init__(self, cfgs, slot):\n"
        "        self.cfgs = cfgs\n"
        "        self.slot = slot\n"
        "    def read(self, partition):\n        yield (1,)\n"
    )
    names = [
        "cds_state_cfg",
        "cds_state_slot",
        "cds_state_part",
        "cds_state_reader",
    ]
    sys.path.insert(0, str(tmp_path))
    try:
        import cds_state_cfg
        import cds_state_part
        import cds_state_reader
        import cds_state_slot

        cyclic = {"cfg": [cds_state_cfg.Cfg()]}
        cyclic["self"] = cyclic
        reader = cds_state_reader.Reader(cyclic, cds_state_slot.Slot())
        partition = InputPartition(cds_state_part.Part(1))
        modules = _local_modules_of([reader, partition])
        assert sorted(m.__name__ for m in modules) == sorted(names)
        # objects of installed packages are not searched
        assert _local_modules_of([InputPartition({"a": [decimal.Decimal(1)]})]) == []
    finally:
        sys.path.remove(str(tmp_path))
        for name in names:
            sys.modules.pop(name, None)


def test_udtf_ingestion_fallback_logs_a_warning(tmp_path, caplog):
    import logging
    import sys

    from snowflake.snowpark._internal.data_source.custom import ingestion
    from snowflake.snowpark._internal.data_source.custom.options import EngineOptions

    (tmp_path / "cds_warn_mod.py").write_text(
        "import threading\n"
        "from snowflake.snowpark.datasource import DataSourceReader\n"
        "_lock = threading.Lock()\n"
        "class WarnReader(DataSourceReader):\n"
        "    def read(self, partition):\n"
        "        with _lock:\n"
        "            yield (1,)\n"
    )
    sys.path.insert(0, str(tmp_path))
    try:
        import cds_warn_mod

        with mock.patch.object(
            ingestion.BaseDriver, "keep_nullable_attributes"
        ), mock.patch.object(ingestion, "cast_udtf_output_columns"), caplog.at_level(
            logging.WARNING, logger=ingestion.logger.name
        ):
            ingestion._udtf_ingestion(
                mock.MagicMock(),
                cds_warn_mod.WarnReader(),
                [InputPartition(0)],
                StructType([StructField("I", LongType())]),
                EngineOptions(),
                {},
            )
        assert "cds_warn_mod" in caplog.text
        assert "snowpark.imports" in caplog.text
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop("cds_warn_mod", None)


@requires_pyarrow
def test_udtf_matches_arrow_columns_and_dicts_like_staged_reads():
    schema = StructType([StructField("A", LongType()), StructField("B", LongType())])

    def run(item):
        handler = _build_udtf_handler(
            cloudpickle.dumps(_BatchReader([item])), _NONE_PARTITIONS, schema
        )
        return list(handler().process(0))

    assert run(pa.record_batch({"a": [1], "B": [2]})) == [(1, 2)]
    assert run({"a": 1, "b": 2}) == [(1, 2)]
    for item in (
        pa.record_batch({"x": [1], "y": [2]}),
        pa.record_batch({"a": [1], "b": [2], "c": [3]}),
        pa.record_batch({"a": [1], "A": [2], "b": [3]}),
        {"a": 1},
        {"a": 1, "b": 2, "c": 3},
        {"a": 1, "A": 2, "b": 3},
    ):
        with pytest.raises(RuntimeError, match="schema fields"):
            run(item)


@requires_pyarrow
def test_udtf_handler_gives_each_partition_a_fresh_reader():
    handler = _build_udtf_handler(
        cloudpickle.dumps(_StatefulReader()), _NONE_PARTITIONS, SCHEMA
    )()
    for partition_idx in range(3):
        assert list(handler.process(partition_idx)) == [(1, "a")]


@requires_pyarrow
def test_udtf_handler_reads_the_default_partition_and_checks_the_result_of_read():
    class Reader(DataSourceReader):
        def read(self, partition):
            assert partition is None
            return [(1, "a")]

    handler = _build_udtf_handler(
        cloudpickle.dumps(Reader()), _NONE_PARTITIONS, SCHEMA
    )()
    assert list(handler.process(0)) == [(1, "a")]

    class NoneReader(DataSourceReader):
        def read(self, partition):
            return None

    handler = _build_udtf_handler(
        cloudpickle.dumps(NoneReader()), _NONE_PARTITIONS, SCHEMA
    )()
    with pytest.raises(RuntimeError, match="must return an iterator.*partition 2"):
        list(handler.process(2))


@pytest.mark.parametrize(
    "value, expected",
    [
        ("pandas>=1.5,<2.0", ["pandas>=1.5,<2.0"]),
        ("requests[socks,security]", ["requests[socks,security]"]),
        ("a>=1,<2, b[x,y]==3", ["a>=1,<2", "b[x,y]==3"]),
        ("requests, pyarrow", ["requests", "pyarrow"]),
        ("a,b,", ["a", "b"]),
        ("a,,b", ["a", "b"]),
        ("a>=1,<2 , b ,", ["a>=1,<2", "b"]),
        (",", []),
        ('["a>=1,<2", "b"]', ["a>=1,<2", "b"]),
        (["a>=1,<2", "b"], ["a>=1,<2", "b"]),
    ],
)
def test_split_options_packages(value, expected):
    assert split_options({"snowpark.packages": value})[1].packages == expected


def test_split_options_imports_accept_pairs():
    pair = ("/tmp/x.py", "a.x")
    assert split_options({"snowpark.imports": ["/tmp/y.py", pair]})[1].imports == [
        "/tmp/y.py",
        pair,
    ]
    assert split_options({"snowpark.imports": '["/tmp/y.py", ["/tmp/x.py", "a.x"]]'})[
        1
    ].imports == ["/tmp/y.py", pair]
    assert split_options({"snowpark.imports": "/tmp/a.py, /tmp/b.py"})[1].imports == [
        "/tmp/a.py",
        "/tmp/b.py",
    ]
    with pytest.raises(TypeError, match="pairs"):
        split_options({"snowpark.imports": [("a", "b", "c")]})
    with pytest.raises(TypeError, match="pairs"):
        split_options({"snowpark.imports": [("a", 1)]})


@pytest.mark.parametrize(
    "value, error",
    [
        (["EAI_A", "EAI_B"], TypeError),
        (True, TypeError),
        (1, TypeError),
        ("", ValueError),
        ("  ", ValueError),
    ],
)
def test_split_options_external_access_integration_invalid(value, error):
    with pytest.raises(error, match="external_access_integration"):
        split_options({"snowpark.external_access_integration": value})


def test_local_ingestion_requires_pyarrow():
    with mock.patch.dict("sys.modules", {"pyarrow": None}):
        with pytest.raises(ImportError, match="pyarrow is required"):
            _local_ingestion(
                session=mock.MagicMock(),
                reader=mock.MagicMock(),
                partitions=[None],
                schema=StructType([]),
                engine_options=mock.MagicMock(),
                statement_params={},
                telemetry_json_string={},
                _emit_ast=False,
            )


@requires_pyarrow
@pytest.mark.parametrize("tz", [None, "UTC", "Asia/Shanghai"])
def test_arrow_timestamp_ns_without_pandas(tz):
    schema = StructType([StructField("TS", TimestampType(TimestampTimeZone.NTZ))])
    values = [1_600_000_000_123_456_789, None, 0, -1, 1_600_000_000_123_456_000]
    table = pa.table({"TS": pa.array(values, pa.timestamp("ns", tz=tz))})
    with mock.patch.dict("sys.modules", {"pandas": None}):
        staged = conversion.arrow_to_staged_table(table, FieldMatcher(schema), 0)
    suffix = {None: "", "UTC": "+00:00", "Asia/Shanghai": "+08:00"}[tz]
    hour = "20" if tz == "Asia/Shanghai" else "12"
    expected = [
        f"2020-09-13T{hour}:26:40.123456789{suffix}",
        None,
        (
            "1970-01-01T08:00:00.000000000"
            if tz == "Asia/Shanghai"
            else "1970-01-01T00:00:00.000000000"
        )
        + suffix,
        ("1970-01-01T07:59:59" if tz == "Asia/Shanghai" else "1969-12-31T23:59:59")
        + f".999999999{suffix}",
        f"2020-09-13T{hour}:26:40.123456000{suffix}",
    ]
    assert staged.column("TS").to_pylist() == expected


class _StateReader(DataSourceReader):
    def read(self, partition):
        yield (1,)


def test_local_modules_of_subclasses_of_containers(tmp_path):
    import sys

    (tmp_path / "cds_nt_conf.py").write_text(
        "from typing import NamedTuple\nclass Conf(NamedTuple):\n    a: int\n"
    )
    sys.path.insert(0, str(tmp_path))
    try:
        import cds_nt_conf

        reader = _StateReader()
        reader.conf = cds_nt_conf.Conf(1)
        modules = _local_modules_of([reader])
        assert "cds_nt_conf" in [m.__name__ for m in modules]
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop("cds_nt_conf", None)


def test_local_modules_of_state_bound(tmp_path, caplog):
    import logging
    import sys

    from snowflake.snowpark._internal.data_source.custom import ingestion

    (tmp_path / "cds_bound_mod.py").write_text("class Late:\n    pass\n")
    sys.path.insert(0, str(tmp_path))
    try:
        import cds_bound_mod

        reader = _StateReader()
        # primitive values don't count towards the bound
        reader.paths = [f"file_{i}" for i in range(ingestion._MAX_STATE_VALUES + 10)]
        reader.late = cds_bound_mod.Late()
        assert "cds_bound_mod" in [m.__name__ for m in _local_modules_of([reader])]
        # a state with more objects than the bound logs a warning
        reader.objs = [[] for _ in range(ingestion._MAX_STATE_VALUES + 10)]
        with caplog.at_level(logging.WARNING, logger=ingestion.logger.name):
            _local_modules_of([reader])
        assert "snowpark.imports" in caplog.text
        assert "_StateReader" in caplog.text
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop("cds_bound_mod", None)


def test_udtf_ingestion_qualifies_columns():
    from snowflake.snowpark._internal.data_source.custom import ingestion
    from snowflake.snowpark._internal.data_source.custom.options import EngineOptions

    session = mock.MagicMock()
    schema = StructType(
        [
            StructField(ingestion._PARTITION_IDX_COLUMN, LongType()),
            StructField("order", LongType()),
            StructField('"a b"', StringType()),
        ]
    )
    with mock.patch.object(
        ingestion.BaseDriver, "keep_nullable_attributes"
    ), mock.patch.object(ingestion, "cast_udtf_output_columns"):
        ingestion._udtf_ingestion(
            session,
            _StateReader(),
            [InputPartition(0)],
            schema,
            EngineOptions(external_access_integration="EAI"),
            {},
        )
    query = session.sql.call_args[0][0]
    select = query.split(" FROM ")[0]
    # quoted, so that the keyword ORDER is a valid column name
    assert select == (
        f'SELECT {ingestion._UDTF_ALIAS}."{ingestion._PARTITION_IDX_COLUMN}", '
        f'{ingestion._UDTF_ALIAS}."ORDER", {ingestion._UDTF_ALIAS}."a b"'
    )
    # only the indices of the partitions are in the table
    df_args = session.create_dataframe.call_args
    assert df_args[0][0] == [[0]]
    assert [f.name for f in df_args[1]["schema"].fields] == [
        ingestion._PARTITION_IDX_COLUMN
    ]
    assert f"AS {ingestion._PARTITIONS_ALIAS}" in query
    assert f"AS {ingestion._UDTF_ALIAS}" in query


def test_partitions_are_pickled_once_together(tmp_path):
    import sys

    from snowflake.snowpark._internal.data_source.custom.ingestion import (
        _dumps_reader_and_partitions,
    )

    (tmp_path / "cds_once_mod.py").write_text(
        "import dataclasses\n"
        "@dataclasses.dataclass\n"
        "class Part:\n"
        "    path: str\n"
        "    def describe(self):\n"
        "        return 'a long method body that makes the class definition big ' * 20\n"
    )
    sys.path.insert(0, str(tmp_path))
    try:
        import cds_once_mod

        def size(n):
            partitions = [InputPartition(cds_once_mod.Part(f"f{i}")) for i in range(n)]
            modules = _local_modules_of([_StateReader()] + partitions)
            with _pickle_by_value(modules):
                reader, pickled = _dumps_reader_and_partitions(
                    _StateReader(), partitions
                )
            assert len(cloudpickle.loads(pickled)) == n
            return len(pickled)

        # the definition of the class is pickled once, not once per partition
        assert size(200) - size(1) < 200 * 100
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop("cds_once_mod", None)


def test_unpicklable_partition_error_names_the_partition():
    from snowflake.snowpark._internal.data_source.custom.ingestion import (
        _dumps_reader_and_partitions,
    )

    partitions = [InputPartition(1), InputPartition(threading.Lock())]
    with pytest.raises(TypeError, match="InputPartition at index 1"):
        _dumps_reader_and_partitions(_StateReader(), partitions)


def test_pickled_state_size_limit():
    from snowflake.snowpark._internal.data_source.custom import ingestion

    partitions = [InputPartition("x" * 1000)]
    with mock.patch.object(ingestion, "_MAX_PICKLED_STATE_BYTES", 500):
        with pytest.raises(
            SnowparkDataframeReaderException, match="should describe the data to read"
        ):
            ingestion._dumps_reader_and_partitions(_StateReader(), partitions)
    ingestion._dumps_reader_and_partitions(_StateReader(), partitions)


def test_udtf_handler_unpickles_the_partitions_once():
    from snowflake.snowpark._internal.data_source.custom import ingestion

    class Reader(DataSourceReader):
        def read(self, partition):
            yield (partition.value, "a")

    schema = StructType([StructField("I", LongType()), StructField("S", StringType())])
    pickled_partitions = cloudpickle.dumps([InputPartition(i) for i in range(4)])
    handler_cls = _build_udtf_handler(
        cloudpickle.dumps(Reader()), pickled_partitions, schema
    )
    real_loads = cloudpickle.loads
    with mock.patch.object(
        ingestion.cloudpickle, "loads", side_effect=real_loads
    ) as loads:
        for idx in range(4):
            assert list(handler_cls().process(idx)) == [(idx, "a")]
    partition_loads = [c for c in loads.call_args_list if c[0][0] == pickled_partitions]
    assert len(partition_loads) == 1
    # another UDTF in the same process doesn't share the partitions
    other = _build_udtf_handler(
        cloudpickle.dumps(Reader()),
        cloudpickle.dumps([InputPartition(10)]),
        schema,
    )
    assert list(other().process(0)) == [(10, "a")]


def test_udtf_handler_gives_each_read_a_fresh_partition():
    class Reader(DataSourceReader):
        def read(self, partition):
            partition.value += 1
            yield (partition.value, "a")

    schema = StructType([StructField("I", LongType()), StructField("S", StringType())])
    handler_cls = _build_udtf_handler(
        cloudpickle.dumps(Reader()), cloudpickle.dumps([InputPartition(0)]), schema
    )
    handler = handler_cls()
    assert list(handler.process(0)) == [(1, "a")]
    assert list(handler.process(0)) == [(1, "a")]
    # a retry in another handler instance of the same process
    assert list(handler_cls().process(0)) == [(1, "a")]


def test_ignored_server_side_options_warn(caplog):
    import logging

    from snowflake.snowpark._internal.data_source.custom import ingestion
    from snowflake.snowpark._internal.data_source.custom.options import (
        ignored_server_side_options,
    )

    assert ignored_server_side_options(split_options({})[1]) == []
    options = {"snowpark.packages": "requests", "snowpark.secrets": {"a": "b"}}
    assert ignored_server_side_options(split_options(options)[1]) == [
        "snowpark.packages",
        "snowpark.secrets",
    ]
    options["snowpark.external_access_integration"] = "EAI"
    assert ignored_server_side_options(split_options(options)[1]) == []

    def load(options):
        with mock.patch.object(ingestion, "_local_ingestion"), caplog.at_level(
            logging.WARNING, logger=ingestion.logger.name
        ):
            ingestion.read_custom_data_source(
                mock.MagicMock(), SimpleDataSource, options, None, _emit_ast=False
            )

    load({"snowpark.packages": "requests", "snowpark.imports": ["/tmp/a.py"]})
    assert len(caplog.records) == 1
    assert "snowpark.packages" in caplog.text
    assert "snowpark.imports" in caplog.text
    assert "snowpark.external_access_integration" in caplog.text
    caplog.clear()
    load({"key": "value"})
    assert "ignored" not in caplog.text


def _udtf_ingestion_with_mocks(reader):
    from snowflake.snowpark._internal.data_source.custom import ingestion
    from snowflake.snowpark._internal.data_source.custom.options import EngineOptions

    session = mock.MagicMock()
    with mock.patch.object(
        ingestion.BaseDriver, "keep_nullable_attributes"
    ), mock.patch.object(ingestion, "cast_udtf_output_columns"):
        ingestion._udtf_ingestion(
            session,
            reader,
            [InputPartition(0)],
            StructType([StructField("I", LongType())]),
            EngineOptions(external_access_integration="EAI"),
            {},
        )
    return session


def test_udtf_ingestion_unpicklable_reader_doesnt_fall_back(tmp_path, caplog):
    import logging
    import sys

    (tmp_path / "cds_lock_reader_mod.py").write_text(
        "import threading\n"
        "from snowflake.snowpark.datasource import DataSourceReader\n"
        "class LockReader(DataSourceReader):\n"
        "    def __init__(self):\n"
        "        self.lock = threading.Lock()\n"
        "    def read(self, partition):\n"
        "        yield (1,)\n"
    )
    sys.path.insert(0, str(tmp_path))
    try:
        import cds_lock_reader_mod

        with caplog.at_level(logging.WARNING):
            with pytest.raises(TypeError, match="DataSourceReader.*must be picklable"):
                _udtf_ingestion_with_mocks(cds_lock_reader_mod.LockReader())
        assert "by reference" not in caplog.text
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop("cds_lock_reader_mod", None)


def test_udtf_ingestion_suppresses_the_snowpark_version_warning():
    session = _udtf_ingestion_with_mocks(_StateReader())
    register = session.udtf.register.call_args.kwargs
    assert register["_suppress_local_package_warnings"] is True
    assert register["packages"] == ["snowflake-snowpark-python"]

    from snowflake.snowpark._internal.data_source.custom import ingestion
    from snowflake.snowpark._internal.data_source.custom.options import EngineOptions

    session = mock.MagicMock()
    with mock.patch.object(
        ingestion.BaseDriver, "keep_nullable_attributes"
    ), mock.patch.object(ingestion, "cast_udtf_output_columns"):
        ingestion._udtf_ingestion(
            session,
            _StateReader(),
            [InputPartition(0)],
            StructType([StructField("I", LongType())]),
            EngineOptions(external_access_integration="EAI", packages=["requests"]),
            {},
        )
    # the packages of the user are still checked
    assert (
        session.udtf.register.call_args.kwargs["_suppress_local_package_warnings"]
        is False
    )


def test_modules_of_distributions_outside_site_packages_are_installed(tmp_path):
    import sys

    target = tmp_path / "target"
    project = tmp_path / "project"
    target.mkdir()
    project.mkdir()

    def make_package(directory, name, dist_info, direct_url=None):
        (directory / name).mkdir()
        (directory / name / "__init__.py").write_text("")
        (directory / dist_info).mkdir()
        (directory / dist_info / "METADATA").write_text(
            f"Metadata-Version: 2.1\nName: {name}\nVersion: 1.0\n"
        )
        (directory / dist_info / "top_level.txt").write_text(name + "\n")
        if direct_url:
            (directory / dist_info / "direct_url.json").write_text(direct_url)

    make_package(target, "cds_target_pkg", "cds_target_pkg-1.0.dist-info")
    make_package(
        project,
        "cds_editable_pkg",
        "cds_editable_pkg-1.0.dist-info",
        '{"url": "file:///x", "dir_info": {"editable": true}}',
    )
    make_package(project, "cds_develop_pkg", "cds_develop_pkg.egg-info")
    (project / "cds_plain_mod.py").write_text("")
    sys.path[:0] = [str(target), str(project)]
    try:
        import cds_develop_pkg
        import cds_editable_pkg
        import cds_plain_mod
        import cds_target_pkg
        from snowflake.snowpark._internal.data_source.custom import ingestion

        paths = ingestion._installed_package_paths()
        # editable installs and plain files on the path are the user's code
        is_local = lambda m: ingestion._is_local_module(m, paths)  # noqa: E731
        assert not is_local(cds_target_pkg)
        assert is_local(cds_editable_pkg)
        assert is_local(cds_develop_pkg)
        assert is_local(cds_plain_mod)
    finally:
        sys.path.remove(str(target))
        sys.path.remove(str(project))
        for name in (
            "cds_target_pkg",
            "cds_editable_pkg",
            "cds_develop_pkg",
            "cds_plain_mod",
        ):
            sys.modules.pop(name, None)


def test_user_modules_next_to_distributions_stay_local(tmp_path):
    import sys

    from snowflake.snowpark._internal.data_source.custom import ingestion

    def write(path, text=""):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def make_dist(name, files=()):
        info = tmp_path / f"{name}-1.0.dist-info"
        write(info / "METADATA", f"Metadata-Version: 2.1\nName: {name}\nVersion: 1.0\n")
        write(info / "RECORD", "".join(f"{f},,\n" for f in files))

    write(tmp_path / "cds_user_mod.py")
    # a distribution that owns no module here, one with a RECORD, and one without a RECORD
    make_dist("cds_unrelated")
    write(tmp_path / "cds_owned_pkg" / "__init__.py")
    make_dist("cds_owned_pkg", ["cds_owned_pkg/__init__.py"])
    write(tmp_path / "cds_norecord_mod.py")
    make_dist("cds_norecord_mod")
    sys.path.insert(0, str(tmp_path))
    try:
        import cds_norecord_mod
        import cds_owned_pkg
        import cds_user_mod

        paths = ingestion._installed_package_paths()
        is_local = lambda m: ingestion._is_local_module(m, paths)  # noqa: E731
        assert is_local(cds_user_mod)
        assert not is_local(cds_owned_pkg)
        assert not is_local(cds_norecord_mod)
    finally:
        sys.path.remove(str(tmp_path))
        for name in ("cds_user_mod", "cds_owned_pkg", "cds_norecord_mod"):
            sys.modules.pop(name, None)


def test_udtf_ingestion_error_names_the_unpicklable_partition(tmp_path):
    import sys

    (tmp_path / "cds_lock_glob_mod.py").write_text(
        "import threading\n"
        "from snowflake.snowpark.datasource import DataSourceReader\n"
        "_lock = threading.Lock()\n"
        "class GlobReader(DataSourceReader):\n"
        "    def read(self, partition):\n"
        "        with _lock:\n"
        "            yield (1,)\n"
    )
    sys.path.insert(0, str(tmp_path))
    try:
        import cds_lock_glob_mod

        from snowflake.snowpark._internal.data_source.custom import ingestion
        from snowflake.snowpark._internal.data_source.custom.options import (
            EngineOptions,
        )

        with mock.patch.object(
            ingestion.BaseDriver, "keep_nullable_attributes"
        ), mock.patch.object(ingestion, "cast_udtf_output_columns"):
            with pytest.raises(TypeError, match="InputPartition at index 1"):
                ingestion._udtf_ingestion(
                    mock.MagicMock(),
                    cds_lock_glob_mod.GlobReader(),
                    [InputPartition(0), InputPartition(threading.Lock())],
                    StructType([StructField("I", LongType())]),
                    EngineOptions(external_access_integration="EAI"),
                    {},
                )
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop("cds_lock_glob_mod", None)


_INTERVAL_SCHEMA = StructType(
    [
        StructField("D", DayTimeIntervalType()),
        StructField(
            "H", DayTimeIntervalType(DayTimeIntervalType.DAY, DayTimeIntervalType.HOUR)
        ),
        StructField("Y", YearMonthIntervalType()),
        StructField("M", YearMonthIntervalType(YearMonthIntervalType.MONTH)),
        StructField("I", LongType()),
    ]
)


def test_interval_schemas_and_validation():
    validate_schema(_INTERVAL_SCHEMA)
    assert [f.datatype for f in staging_schema(_INTERVAL_SCHEMA).fields] == [
        StringType(),
        StringType(),
        StringType(),
        StringType(),
        LongType(),
    ]
    assert [f.datatype for f in udtf_output_schema(_INTERVAL_SCHEMA).fields] == [
        StringType(),
        StringType(),
        StringType(),
        StringType(),
        LongType(),
    ]
    for nested in (
        ArrayType(DayTimeIntervalType()),
        MapType(StringType(), YearMonthIntervalType()),
        StructType([StructField("X", DayTimeIntervalType())]),
        ArrayType(ArrayType(YearMonthIntervalType())),
    ):
        with pytest.raises(
            NotImplementedError, match="yet in arrays, maps and structs"
        ):
            validate_schema(StructType([StructField("N", nested)]))
    with pytest.raises(NotImplementedError, match="A key of column N"):
        validate_schema(
            StructType([StructField("N", MapType(DayTimeIntervalType(), StringType()))])
        )


def _day_time(value):
    return conversion._value_converter(DayTimeIntervalType())(value)


def _year_month(value):
    return conversion._value_converter(YearMonthIntervalType())(value)


@pytest.mark.parametrize(
    "value, expected",
    [
        (datetime.timedelta(0), "0 00:00:00.000000"),
        (
            datetime.timedelta(
                days=3, hours=4, minutes=5, seconds=6, microseconds=123456
            ),
            "3 04:05:06.123456",
        ),
        (datetime.timedelta(microseconds=1), "0 00:00:00.000001"),
        # Python normalizes -1us to days=-1, seconds=86399, microseconds=999999
        (datetime.timedelta(microseconds=-1), "-0 00:00:00.000001"),
        (datetime.timedelta(days=-2, hours=-3), "-2 03:00:00.000000"),
        (datetime.timedelta(days=-1, seconds=1), "-0 23:59:59.000000"),
        (datetime.timedelta.max, "999999999 23:59:59.999999"),
        (datetime.timedelta.min, "-999999999 00:00:00.000000"),
    ],
)
def test_day_time_interval_converter(value, expected):
    assert _day_time(value) == expected


@pytest.mark.parametrize(
    "value", [True, 1, 1.5, "1 00:00:00", b"1", datetime.time(1), (1,)]
)
def test_day_time_interval_converter_rejects(value):
    with pytest.raises(ValueError, match="timedelta"):
        _day_time(value)


@pytest.mark.parametrize(
    "value, expected",
    [
        (0, "+0-00"),
        (14, "+1-02"),
        (-14, "-1-02"),
        (11, "+0-11"),
        (-1, "-0-01"),
        (12 * 999_999_999 + 11, "+999999999-11"),
    ],
)
def test_year_month_interval_converter(value, expected):
    assert _year_month(value) == expected


@pytest.mark.parametrize(
    "value", [True, 1.0, "1-02", datetime.timedelta(days=1), decimal.Decimal(1)]
)
def test_year_month_interval_converter_rejects(value):
    with pytest.raises(ValueError, match="months"):
        _year_month(value)


def test_interval_leading_field_is_limited_to_9_digits():
    with pytest.raises(ValueError, match="9 digits of years"):
        _year_month(12 * 10**9)
    with pytest.raises(ValueError, match="9 digits of years"):
        _year_month(-12 * 10**9)


def test_numpy_and_pandas_intervals():
    np = pytest.importorskip("numpy")
    assert _year_month(np.int32(-14)) == "-1-02"
    assert _year_month(np.int64(3)) == "+0-03"
    with pytest.raises(ValueError, match="months"):
        _year_month(np.bool_(True))
    with pytest.raises(ValueError, match="months"):
        _year_month(np.float64(1))
    assert _day_time(np.timedelta64(90, "m")) == "0 01:30:00.000000"
    assert _day_time(np.timedelta64(-1, "D")) == "-1 00:00:00.000000"
    assert _day_time(np.timedelta64(1, "W")) == "7 00:00:00.000000"
    assert _day_time(np.timedelta64(1500, "ms")) == "0 00:00:01.500000"
    assert _day_time(np.timedelta64(1, "ns")) == "0 00:00:00.000000001"
    assert _day_time(np.timedelta64(-1, "ns")) == "-0 00:00:00.000000001"
    assert _day_time(np.timedelta64(2000, "ns")) == "0 00:00:00.000002"
    with pytest.raises(ValueError, match="use None"):
        _day_time(np.timedelta64("NaT"))
    with pytest.raises(ValueError, match="unit"):
        _day_time(np.timedelta64(1, "M"))
    with pytest.raises(ValueError, match="9 digits of days"):
        _day_time(np.timedelta64(10**9 + 1, "D"))
    pd = pytest.importorskip("pandas")
    assert (
        _day_time(pd.Timedelta("1 days 00:00:00.000000001")) == "1 00:00:00.000000001"
    )
    assert _day_time(pd.Timedelta(-1, "ns")) == "-0 00:00:00.000000001"
    assert _day_time(pd.Timedelta(hours=1)) == "0 01:00:00.000000"
    with pytest.raises(ValueError, match="use None"):
        _day_time(pd.NaT)


def test_interval_rows_are_converted_in_udtf_and_report_the_column():
    converters = udtf_row_converters(_INTERVAL_SCHEMA)
    row = convert_row(
        (
            datetime.timedelta(days=1, seconds=1),
            datetime.timedelta(hours=-5),
            14,
            -1,
            7,
        ),
        converters,
        _INTERVAL_SCHEMA.fields,
        0,
    )
    assert row == ("1 00:00:01.000000", "-0 05:00:00.000000", "+1-02", "-0-01", 7)
    with pytest.raises(SnowparkDataframeReaderException, match="column D"):
        convert_row((1, None, None, None, 1), converters, _INTERVAL_SCHEMA.fields, 0)


@requires_pyarrow
@pytest.mark.parametrize(
    "unit, values, expected",
    [
        ("s", [1, -1, None], ["0 00:00:01.000000", "-0 00:00:01.000000", None]),
        ("ms", [1500, None], ["0 00:00:01.500000", None]),
        (
            "us",
            [1, -1, 86400 * 10**6],
            ["0 00:00:00.000001", "-0 00:00:00.000001", "1 00:00:00.000000"],
        ),
        (
            "ns",
            [1, -1, 1000, 86400 * 10**9 + 5, None],
            [
                "0 00:00:00.000000001",
                "-0 00:00:00.000000001",
                "0 00:00:00.000001",
                "1 00:00:00.000000005",
                None,
            ],
        ),
    ],
)
def test_arrow_durations_are_staged_as_interval_strings(unit, values, expected):
    schema = StructType([StructField("D", DayTimeIntervalType())])
    table = pa.table({"d": pa.array(values, pa.duration(unit))})
    # no pandas, which UDTFs often don't have
    with mock.patch.dict("sys.modules", {"pandas": None}):
        staged = conversion.arrow_to_staged_table(table, FieldMatcher(schema), 0)
    assert staged.schema.field("D").type == pa.string()
    assert staged.column("D").to_pylist() == expected


@requires_pyarrow
def test_arrow_year_month_intervals_and_type_checks():
    schema = StructType(
        [
            StructField("Y", YearMonthIntervalType()),
            StructField("D", DayTimeIntervalType()),
        ]
    )
    matcher = FieldMatcher(schema)
    staged = conversion.arrow_to_staged_table(
        pa.table(
            {
                "y": pa.array([14, -14, None, 0], pa.int32()),
                "d": pa.array([None, None, None, None], pa.null()),
            }
        ),
        matcher,
        0,
    )
    assert staged.column("Y").to_pylist() == ["+1-02", "-1-02", None, "+0-00"]
    assert staged.column("D").to_pylist() == [None] * 4
    with pytest.raises(SnowparkDataframeReaderException, match="Y"):
        conversion.arrow_to_staged_table(
            pa.table({"y": pa.array([1.0]), "d": pa.array([1], pa.duration("s"))}),
            matcher,
            0,
        )
    with pytest.raises(SnowparkDataframeReaderException, match="D"):
        conversion.arrow_to_staged_table(
            pa.table({"y": pa.array([1]), "d": pa.array([1])}), matcher, 0
        )
    with pytest.raises(SnowparkDataframeReaderException, match="9 digits"):
        conversion.arrow_to_staged_table(
            pa.table(
                {"y": pa.array([12 * 10**9]), "d": pa.array([1], pa.duration("s"))}
            ),
            matcher,
            0,
        )


@requires_pyarrow
def test_interval_rows_are_staged_as_strings():
    matcher = FieldMatcher(_INTERVAL_SCHEMA)
    table = conversion.rows_to_arrow_table(
        [
            (datetime.timedelta(days=1), datetime.timedelta(hours=2), 14, 5, 1),
            (None, None, None, None, None),
        ],
        matcher,
        0,
    )
    assert table.column("D").to_pylist() == ["1 00:00:00.000000", None]
    assert table.column("H").to_pylist() == ["0 02:00:00.000000", None]
    assert table.column("Y").to_pylist() == ["+1-02", None]
    assert table.column("M").to_pylist() == ["+0-05", None]
    assert table.schema.field("D").type == pa.string()


def test_cast_staged_columns_casts_in_two_steps():
    for func in (conversion.cast_staged_columns, conversion.cast_udtf_output_columns):
        df = mock.MagicMock()
        func(df, _INTERVAL_SCHEMA)
        sql = [str(c._expression) for c in df.select.call_args[0][0]]
        assert len(sql) == 5
    # a table without intervals is returned as is
    df = mock.MagicMock()
    assert (
        conversion.cast_staged_columns(df, StructType([StructField("I", LongType())]))
        is df
    )


_STRUCT = StructType(
    [
        StructField("Ab", LongType()),
        StructField("c", StringType()),
        StructField('"q"', LongType()),
    ]
)


def _struct_json(value, datatype=_STRUCT):
    return json.loads(conversion._semi_structured_converter(datatype)(value))


def test_struct_values_use_the_schema_spelling():
    # Ab and c are unquoted, so they match case-insensitively, and are written as the schema has
    # them, which structured OBJECT types require
    assert _struct_json({"ab": 1, "C": "x", "q": 3}) == {"Ab": 1, "c": "x", "q": 3}
    # missing fields are NULL, and written, because structured OBJECTs need all their keys
    assert _struct_json({"AB": 1}) == {"Ab": 1, "c": None, "q": None}
    assert _struct_json(Row(ab=1, c=None)) == {"Ab": 1, "c": None, "q": None}
    assert _struct_json((1, "x", 3)) == {"Ab": 1, "c": "x", "q": 3}
    assert _struct_json([1, None, None]) == {"Ab": 1, "c": None, "q": None}


def test_struct_values_of_ddl_schemas_keep_the_written_case():
    from snowflake.snowpark._internal.data_source.datasource_partitioner import (
        DataSourcePartitioner,
    )

    schema = DataSourcePartitioner.formatting_custom_schema(
        'o STRUCT<x: INT, Ab: INT, "Mixed": INT>'
    )
    datatype = schema.fields[0].datatype
    assert _struct_json({"X": 1, "AB": 2, "Mixed": 3}, datatype) == {
        "x": 1,
        "Ab": 2,
        "Mixed": 3,
    }
    with pytest.raises(ValueError, match="not schema fields"):
        _struct_json({"mixed": 3}, datatype)  # quoted names match exactly


@pytest.mark.parametrize(
    "value",
    [
        {"Ab": 1, "zzz": 5},
        Row(Ab=1, d=3),
        {"Q": 1},  # the quoted field "q" matches exactly
        {"ab": 1, "AB": 2},
        (1, 2),
        5,
        "x",
    ],
)
def test_struct_values_are_checked(value):
    with pytest.raises(ValueError, match="column|fields|not a dict|which"):
        _struct_json(value)


def test_nested_struct_values_are_checked_recursively():
    inner = StructType([StructField("X", LongType()), StructField("Y", StringType())])
    schema = StructType(
        [
            StructField("A", ArrayType(inner)),
            StructField("M", MapType(StringType(), inner)),
            StructField("S", StructType([StructField("In", inner)])),
        ]
    )
    converter = conversion._semi_structured_converter(schema)
    assert json.loads(
        converter(
            {
                "a": [{"x": 1}, None, (2, "b")],
                "m": {"k": Row(y="z")},
                "s": {"IN": {"X": 3}},
            }
        )
    ) == {
        "A": [{"X": 1, "Y": None}, None, {"X": 2, "Y": "b"}],
        "M": {"k": {"X": None, "Y": "z"}},
        "S": {"In": {"X": 3, "Y": None}},
    }
    for bad in (
        {"a": [{"zzz": 1}]},
        {"m": {"k": {"zzz": 1}}},
        {"s": {"in": {"X": 1, "w": 2}}},
        {"a": [5]},
        {"a": 5},
    ):
        with pytest.raises(ValueError):
            converter(bad)


@requires_pyarrow
def test_arrow_struct_columns_use_the_schema_spelling():
    matcher = FieldMatcher(StructType([StructField("S", _STRUCT)]))
    column = pa.array(
        [{"ab": 1, "c": "x", "Q": None}, None],
        pa.struct([("ab", pa.int64()), ("c", pa.string()), ("Q", pa.int64())]),
    )
    # the Arrow field Q doesn't match the quoted field "q"
    with pytest.raises(SnowparkDataframeReaderException, match="not schema fields"):
        conversion.arrow_to_staged_table(pa.table({"s": column}), matcher, 0)
    column = pa.array(
        [{"ab": 1, "c": "x", "q": 7}, None],
        pa.struct([("ab", pa.int64()), ("c", pa.string()), ("q", pa.int64())]),
    )
    staged = conversion.arrow_to_staged_table(pa.table({"s": column}), matcher, 0)
    assert [
        None if v is None else json.loads(v) for v in staged.column("S").to_pylist()
    ] == [
        {"Ab": 1, "c": "x", "q": 7},
        None,
    ]


def test_interval_range_depends_on_the_first_field_of_the_column_type():
    def check(datatype, value, error=None):
        converter = conversion._value_converter(datatype)
        if error is None:
            return converter(value)
        with pytest.raises(ValueError, match=error):
            converter(value)

    second = DayTimeIntervalType(DayTimeIntervalType.SECOND)
    hour_to_second = DayTimeIntervalType(
        DayTimeIntervalType.HOUR, DayTimeIntervalType.SECOND
    )
    assert (
        check(second, datetime.timedelta(seconds=999_999_999))
        == "11574 01:46:39.000000"
    )
    check(second, datetime.timedelta(seconds=1_000_000_000), "9 digits of seconds")
    check(second, datetime.timedelta(days=100000), "9 digits of seconds")
    check(second, datetime.timedelta(seconds=-1_000_000_000), "9 digits of seconds")
    # a fraction is not a unit
    check(second, datetime.timedelta(seconds=999_999_999, microseconds=999999))
    assert check(hour_to_second, datetime.timedelta(hours=999_999_999))
    check(hour_to_second, datetime.timedelta(hours=1_000_000_000), "9 digits of hours")
    check(
        DayTimeIntervalType(DayTimeIntervalType.MINUTE),
        datetime.timedelta(minutes=1_000_000_000),
        "9 digits of minutes",
    )
    check(DayTimeIntervalType(), datetime.timedelta(days=999_999_999))
    month = YearMonthIntervalType(YearMonthIntervalType.MONTH)
    assert check(month, 999_999_999) == "+83333333-03"
    check(month, 1_000_000_000, "9 digits of months")
    check(month, -1_000_000_000, "9 digits of months")
    check(YearMonthIntervalType(), 12 * 999_999_999)
    check(YearMonthIntervalType(), 12 * 1_000_000_000, "9 digits of years")


@requires_pyarrow
def test_arrow_interval_range_depends_on_the_column_type():
    schema = StructType(
        [
            StructField("D", DayTimeIntervalType(DayTimeIntervalType.SECOND)),
            StructField("M", YearMonthIntervalType(YearMonthIntervalType.MONTH)),
        ]
    )
    with pytest.raises(SnowparkDataframeReaderException, match="column D.*seconds"):
        conversion.arrow_to_staged_table(
            pa.table({"d": pa.array([10**9], pa.duration("s")), "m": [1]}),
            FieldMatcher(schema),
            0,
        )
    with pytest.raises(SnowparkDataframeReaderException, match="column M.*months"):
        conversion.arrow_to_staged_table(
            pa.table({"d": pa.array([1], pa.duration("s")), "m": [10**9]}),
            FieldMatcher(schema),
            0,
        )


def test_decimal_scale_is_at_most_37():
    validate_schema(StructType([StructField("D", DecimalType(38, 37))]))
    validate_schema(StructType([StructField("D", DecimalType(10, 10))]))
    with pytest.raises(ValueError, match="scale"):
        validate_schema(StructType([StructField("D", DecimalType(38, 38))]))


def test_nested_field_names_that_differ_only_in_case_are_rejected():
    inner = StructType([StructField("A", LongType()), StructField("a", LongType())])
    for datatype in (inner, ArrayType(inner), MapType(StringType(), inner)):
        with pytest.raises(ValueError, match="more than one field named A"):
            validate_schema(StructType([StructField("S", datatype)]))
    # quoted names are different fields
    validate_schema(
        StructType(
            [
                StructField(
                    "S",
                    StructType(
                        [StructField("A", LongType()), StructField('"a"', LongType())]
                    ),
                )
            ]
        )
    )


def test_struct_fast_paths_are_equivalent_to_the_matching_rules():
    schema = StructType(
        [
            StructField("Ab", LongType()),
            StructField("c", StringType()),
            StructField("D", ArrayType(StructType([StructField("x", LongType())]))),
        ]
    )
    expected = {"Ab": 1, "c": "x", "D": [{"x": 2}]}
    values = [
        {"Ab": 1, "c": "x", "D": [{"x": 2}]},
        {"D": [{"x": 2}], "c": "x", "Ab": 1},  # another order
        {"ab": 1, "C": "x", "d": [{"X": 2}]},  # other cases
        Row(Ab=1, c="x", D=[Row(x=2)]),
        Row(ab=1, c="x", d=[{"x": 2}]),
        (1, "x", [(2,)]),
    ]
    for value in values * 2:  # twice, for the caches
        assert _struct_json(value, schema) == expected
    # the fast paths don't hide missing, unknown and None values
    assert _struct_json({"Ab": None, "c": "x", "D": None}, schema) == {
        "Ab": None,
        "c": "x",
        "D": None,
    }
    assert _struct_json({"Ab": 1}, schema) == {"Ab": 1, "c": None, "D": None}
    for bad in ({"Ab": 1, "c": "x", "D": None, "e": 1}, Row(Ab=1, c=2, zz=3)):
        for _ in range(2):
            with pytest.raises(ValueError):
                _struct_json(bad, schema)


@pytest.mark.parametrize(
    "datatype",
    [
        DateType(),
        TimeType(),
        TimestampType(),
        LongType(),
        IntegerType(),
        DecimalType(10, 2),
        DoubleType(),
        DayTimeIntervalType(),
        YearMonthIntervalType(),
    ],
)
def test_pandas_missing_value_markers_are_rejected(datatype):
    pd = pytest.importorskip("pandas")
    converters = [
        conversion._value_converter(datatype),
        conversion._udtf_converter(datatype),
    ]
    for converter in converters:
        for marker in (pd.NaT, pd.NA):
            with pytest.raises(ValueError, match="use None for NULL values"):
                converter(marker)
    # also through the rows of the UDTF, which name the column
    schema = StructType([StructField("C", datatype)])
    with pytest.raises(SnowparkDataframeReaderException, match="column C"):
        convert_row((pd.NaT,), udtf_row_converters(schema), schema.fields, 0)


def test_nan_and_infinity_are_written_to_semi_structured_columns():
    # Snowflake's parse_json accepts them, like json.dumps writes them
    converter = conversion._semi_structured_converter(ArrayType(DoubleType()))
    assert (
        converter([1.0, float("nan"), float("inf"), float("-inf")])
        == "[1.0, NaN, Infinity, -Infinity]"
    )
    assert conversion._json_dumps({"a": float("nan")}) == '{"a": NaN}'
    # next to decimals, which are written by another code path
    assert (
        conversion._semi_structured_converter(ArrayType())(
            [decimal.Decimal(1), float("nan")]
        )
        == "[1, NaN]"
    )


def test_invalid_decimal_strings_are_reported_clearly():
    schema = StructType([StructField("D", DecimalType(10, 2))])
    for converter in (
        conversion._value_converter(DecimalType(10, 2)),
        conversion._udtf_converter(DecimalType(10, 2)),
    ):
        assert converter("1.5") == decimal.Decimal("1.50")
        for bad in ("abc", "", "1,5"):
            with pytest.raises(ValueError, match="is not a decimal number"):
                converter(bad)
    with pytest.raises(
        SnowparkDataframeReaderException, match="column D.*not a decimal"
    ):
        convert_row(("abc",), udtf_row_converters(schema), schema.fields, 0)


def test_pandas_timestamps_keep_nanoseconds_when_staged():
    pd = pytest.importorskip("pandas")
    assert (
        conversion._to_timestamp_string(pd.Timestamp("2024-01-02 03:04:05.123456789"))
        == "2024-01-02T03:04:05.123456789"
    )
    assert (
        conversion._to_timestamp_string(
            pd.Timestamp("2024-01-02 03:04:05.5", tz="Asia/Shanghai")
        )
        == "2024-01-02T03:04:05.500000000+08:00"
    )


def test_time_zone_offsets_with_seconds_are_rejected():
    aware = datetime.datetime(
        2024, 1, 1, tzinfo=datetime.timezone(datetime.timedelta(hours=1, seconds=30))
    )
    for value in (
        aware,
        "2024-01-01T00:00:00+01:00:30",
        "2024-01-01 00:00:00.5-05:30:15",
    ):
        with pytest.raises(ValueError, match="offset with seconds"):
            conversion._to_timestamp_string(value)
    schema = StructType([StructField("T", TimestampType())])
    with pytest.raises(
        SnowparkDataframeReaderException, match="column T.*offset with seconds"
    ):
        convert_row((aware,), udtf_row_converters(schema), schema.fields, 0)
    # whole-minute offsets are fine
    assert (
        conversion._to_timestamp_string(
            datetime.datetime(
                2024,
                1,
                1,
                tzinfo=datetime.timezone(datetime.timedelta(hours=-5, minutes=-30)),
            )
        )
        == "2024-01-01T00:00:00.000000000-05:30"
    )


@requires_pyarrow
def test_arrow_timestamps_with_historic_offsets_with_seconds_are_rejected():
    schema = StructType([StructField("T", TimestampType())])
    # Shanghai's offset was +08:05:43 before 1901
    column = pa.array(
        [datetime.datetime(1900, 1, 1)], pa.timestamp("us", tz="Asia/Shanghai")
    )
    # some time zone databases give it +08:00
    if column[0].as_py().utcoffset().seconds % 60 == 0:
        pytest.skip("this time zone database has no offsets with seconds")
    with pytest.raises(
        SnowparkDataframeReaderException, match="column T.*offset with seconds"
    ):
        conversion.arrow_to_staged_table(
            pa.table({"t": column}), FieldMatcher(schema), 0
        )


def test_numpy_datetime64_values_are_timestamps_and_dates():
    np = pytest.importorskip("numpy")
    ts = conversion._to_timestamp_string
    assert (
        ts(np.datetime64("2024-01-02T03:04:05.123456789"))
        == "2024-01-02T03:04:05.123456789"
    )
    assert (
        ts(np.datetime64("2024-01-02T03:04:05", "s")) == "2024-01-02T03:04:05.000000000"
    )
    assert ts(np.datetime64("2024-01-02", "D")) == "2024-01-02T00:00:00.000000000"
    assert ts(np.datetime64(1500, "ms")) == "1970-01-01T00:00:01.500000000"
    assert (
        ts(np.datetime64("1969-12-31T23:59:59.999999999"))
        == "1969-12-31T23:59:59.999999999"
    )
    with pytest.raises(ValueError, match="NaT"):
        ts(np.datetime64("NaT"))
    with pytest.raises(ValueError, match="is not a timestamp"):
        ts(np.datetime64("12024-01-01"))
    to_date = conversion._to_date
    assert to_date(np.datetime64("2024-01-02T23:59:59.999999999")) == datetime.date(
        2024, 1, 2
    )
    assert to_date(np.datetime64("1969-12-31T23:59:59.999999999")) == datetime.date(
        1969, 12, 31
    )
    assert to_date(np.datetime64("2024-01-02", "D")) == datetime.date(2024, 1, 2)
    with pytest.raises(ValueError, match="NaT"):
        to_date(np.datetime64("NaT"))
    assert to_date(np.datetime64("2024-01")) == datetime.date(2024, 1, 1)
    # also through the UDTF converters
    for datatype in (TimestampType(), DateType()):
        assert (
            conversion._udtf_converter(datatype)(np.datetime64("2024-01-02"))
            is not None
        )


def test_numpy_datetime64_years_and_months_are_timestamps():
    np = pytest.importorskip("numpy")
    ts = conversion._to_timestamp_string
    assert ts(np.datetime64("2024-05")) == "2024-05-01T00:00:00.000000000"
    assert ts(np.datetime64("2024")) == "2024-01-01T00:00:00.000000000"
    array = np.array(["2024-05-17"], dtype="datetime64[D]").astype("datetime64[M]")
    assert ts(array[0]) == "2024-05-01T00:00:00.000000000"
    assert conversion._to_date(np.datetime64("2024-05")) == datetime.date(2024, 5, 1)
    # the units that are not points in time of fixed length
    for value in (np.datetime64(5, "ps"), np.datetime64(5, "fs")):
        with pytest.raises(ValueError, match="units from years to nanoseconds"):
            ts(value)


def test_year_0_and_negative_years_are_rejected():
    np = pytest.importorskip("numpy")
    for value in (
        np.datetime64("0000-01-01"),
        np.datetime64("0000"),
        np.datetime64("-0001-01-01"),
        np.datetime64("10000-01-01"),
        "0000-01-01",
        "0000-01-01 03:04:05+08:00",
    ):
        with pytest.raises(ValueError, match="between 0001-01-01 and 9999-12-31"):
            conversion._to_timestamp_string(value)
    assert conversion._to_timestamp_string("0001-01-01").startswith("0001-01-01T")
    assert conversion._to_timestamp_string("9999-12-31").startswith("9999-12-31T")


@pytest.mark.parametrize(
    "value, expected",
    [
        (datetime.datetime(2024, 1, 2, 3, 4, 5, 6), "2024-01-02T03:04:05.000006000"),
        (datetime.datetime(1, 1, 1), "0001-01-01T00:00:00.000000000"),
        (
            datetime.datetime(2024, 1, 2, tzinfo=datetime.timezone.utc),
            "2024-01-02T00:00:00.000000000+00:00",
        ),
        (
            datetime.datetime(
                2024,
                1,
                2,
                tzinfo=datetime.timezone(datetime.timedelta(hours=-5, minutes=-30)),
            ),
            "2024-01-02T00:00:00.000000000-05:30",
        ),
        (datetime.date(2024, 1, 2), "2024-01-02T00:00:00.000000000"),
        ("2024-01-02t03:04", None),  # lowercase t is not accepted
        (" 2024-01-02", None),
        ("2024-01-02 ", None),
        ("2024-01-02z", None),
        ("2024-01-02Z", None),  # an offset needs a time
        ("2024-01-02 03:04z", None),
        ("2024-02-30", None),
        ("2024-01-02 03:04:05.1234567890", None),
    ],
)
def test_timestamp_conversion_fast_paths_and_strict_strings(value, expected):
    if expected is None:
        with pytest.raises(ValueError):
            conversion._to_timestamp_string(value)
    else:
        assert conversion._to_timestamp_string(value) == expected


def test_aware_datetimes_of_fixed_and_named_zones_keep_their_offsets():
    zoneinfo = pytest.importorskip("zoneinfo")
    value = datetime.datetime(2024, 7, 1, 12, tzinfo=zoneinfo.ZoneInfo("Asia/Kolkata"))
    assert (
        conversion._to_timestamp_string(value) == "2024-07-01T12:00:00.000000000+05:30"
    )
    # a tzinfo that has no offset for the value is naive

    class NoOffset(datetime.tzinfo):
        def utcoffset(self, dt):
            return None

    naive = datetime.datetime(2024, 1, 2, tzinfo=NoOffset())
    assert conversion._to_timestamp_string(naive) == "2024-01-02T00:00:00.000000000"
