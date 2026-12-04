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
    staging_schema,
    to_row_tuple,
    validate_schema,
)
from snowflake.snowpark._internal.data_source.custom.ingestion import (
    CustomPartitionReader,
    _dumps,
    _get_partitions,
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
    DecFloatType,
    DecimalType,
    DoubleType,
    GeographyType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampTimeZone,
    TimestampType,
    TimeType,
    VariantType,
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
            "snowpark.max_workers": "4",
            "snowpark.fetch_with_process": "true",
            "snowpark.batch_size": 10,
        }
    )
    assert dict(user) == {"path": "/a", "flag": "true", "num": "5", "none": None}
    assert engine.max_workers == 4
    assert engine.fetch_with_process is True
    assert engine.batch_size == 10


@pytest.mark.parametrize(
    "option",
    [
        "snowpark.External_Access_Integration",
        "snowpark.packages",
        "snowpark.imports",
        "snowpark.artifact_repository",
        "snowpark.secrets",
    ],
)
def test_split_options_server_side_options_are_not_supported(option):
    with pytest.raises(NotImplementedError, match="server-side reads"):
        split_options({option: "a"})


def test_split_options_defaults():
    user, engine = split_options({})
    assert dict(user) == {}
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
    assert SimpleReader().partitions() == [InputPartition(None)]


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


def test_staging_schema():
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
        TimestampType(TimestampTimeZone.TZ),
        LongType(),
    ]


def test_field_matcher():
    matcher = FieldMatcher(SCHEMA)
    assert matcher.names == ["ID", "Name"]
    assert matcher.match(["name", "id"]) == [1, None]
    assert matcher.match(["Name", "id"]) == [1, 0]
    assert matcher.match(["ID", "id", "Name"]) == [0, 2]


def test_to_row_tuple():
    matcher = FieldMatcher(SCHEMA)
    assert to_row_tuple((1, "a"), matcher) == (1, "a")
    assert to_row_tuple([1, "a"], matcher) == (1, "a")
    assert to_row_tuple(Row(1, "a"), matcher) == (1, "a")
    assert to_row_tuple(Row(Name="a", id=1), matcher) == (1, "a")
    assert to_row_tuple({"Name": "a"}, matcher) == (None, "a")
    assert to_row_tuple({"id": 1, "Name": "a", "extra": 0}, matcher) == (1, "a")
    with pytest.raises(ValueError, match="2 fields"):
        to_row_tuple((1,), matcher)
    with pytest.raises(ValueError, match="without the schema fields"):
        to_row_tuple(Row(id=1, name="a"), matcher)
    with pytest.raises(TypeError, match="must yield"):
        to_row_tuple(1, matcher)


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
        "TS": "2024-01-02T03:04:05",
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
            "s": pa.array([1]),
            "m": pa.array([[("a", 1)]], pa.map_(pa.string(), pa.int64())),
            "ts": pa.array([datetime.date(2024, 1, 2)]),
            "id": pa.array([1], pa.int32()),
        }
    )
    table = conversion.arrow_to_staged_table(batch, matcher, 0)
    assert table.column_names == ["ID", "M", "TS", "S"]
    assert table.schema.field("ID").type == pa.int64()
    # timestamps are staged as ISO strings, like those of rows
    assert table.schema.field("TS").type == pa.string()
    assert table.to_pylist() == [
        {"ID": 1, "M": '{"a": 1}', "TS": "2024-01-02T00:00:00", "S": "1"}
    ]
    # positional fallback when the column count matches
    positional = pa.record_batch(
        [pa.array([1]), pa.array([None], pa.null()), pa.array(["x"]), pa.array(["s"])],
        names=["a", "b", "c", "d"],
    )
    assert conversion.arrow_to_staged_table(positional, matcher, 0).to_pylist() == [
        {"ID": 1, "M": None, "TS": "x", "S": "s"}
    ]
    with pytest.raises(
        SnowparkDataframeReaderException, match="partition 3 .*don't include"
    ):
        conversion.arrow_to_staged_table(
            pa.record_batch({"id": pa.array([1])}), matcher, 3
        )


@requires_pyarrow
def test_arrow_partial_name_match_does_not_fall_back_to_positions():
    schema = StructType(
        [StructField("A", StringType()), StructField("B", StringType())]
    )
    matcher = FieldMatcher(schema)
    batch = pa.record_batch({"b": ["B"], "x": ["X"]})
    with pytest.raises(SnowparkDataframeReaderException, match=r"include.*\['A'\]"):
        conversion.arrow_to_staged_table(batch, matcher, 0)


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
    assert table.column("TS").to_pylist() == ["2024-01-02T03:04:05+08:00", None]


@requires_pyarrow
def test_arrow_decimal_rounds_half_up():
    schema = StructType([StructField("N", DecimalType(10, 2))])
    matcher = FieldMatcher(schema)
    for values in (
        pa.array([decimal.Decimal("1.234"), decimal.Decimal("1.235"), None]),
        pa.array([1.234, 1.235, None]),
        pa.array([1, 2, None]),
    ):
        table = conversion.arrow_to_staged_table(
            pa.record_batch({"n": values}), matcher, 0
        )
        assert table.schema.field("N").type == pa.decimal128(10, 2)
    table = conversion.arrow_to_staged_table(
        pa.record_batch({"n": pa.array([decimal.Decimal("1.235")])}), matcher, 0
    )
    assert table.column("N").to_pylist() == [decimal.Decimal("1.24")]
    table = conversion.arrow_to_staged_table(
        pa.record_batch({"n": pa.array([1.999])}), matcher, 0
    )
    assert table.column("N").to_pylist() == [decimal.Decimal("2.00")]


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
    def __init__(self, error, fail_times, fail_after_output) -> None:
        self.error = error
        self.fail_times = fail_times
        self.fail_after_output = fail_after_output
        self.calls = 0

    def read(self, partition):
        self.calls += 1
        if self.fail_after_output:
            # a full batch is output before the failure
            yield (1, "a")
            yield (3, "c")
        if self.calls <= self.fail_times:
            raise self.error
        yield (2, "b")


@requires_pyarrow
@pytest.mark.parametrize("error", [TypeError("bad"), ValueError("bad"), KeyError("k")])
def test_custom_partition_reader_user_errors_before_output_are_retried(error):
    from snowflake.snowpark._internal.data_source.utils import (
        _task_fetch_data_from_source_with_retry,
    )

    def run(fail_times, fail_after_output=False):
        reader = _partition_reader(_FlakyReader(error, fail_times, fail_after_output))
        results = queue.Queue()
        _task_fetch_data_from_source_with_retry(
            reader, (0, cloudpickle.dumps(None)), 0, results
        )
        return reader, results

    # a failure before any output is retried, and all the rows are loaded
    reader, results = run(fail_times=1)
    assert reader._reader.calls == 2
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
    reader._reader = threading.Lock()  # an unpicklable cached reader
    restored = pickle.loads(pickle.dumps(reader))
    assert restored._reader is None
    assert restored.batch_size == 2


def test_dumps_unpicklable():
    class LockReader(DataSourceReader):
        def __init__(self) -> None:
            self.lock = threading.Lock()

        def read(self, partition):
            yield (1,)

    with pytest.raises(TypeError, match="must be picklable"):
        _dumps(LockReader(), "DataSourceReader")


def test_decimal_converter_with_38_digits():
    convert = conversion._decimal_converter(38, 2)
    assert convert(decimal.Decimal("1" * 36 + ".005")) == decimal.Decimal(
        "1" * 36 + ".01"
    )
    assert conversion._decimal_converter(38, 10)(
        decimal.Decimal("12345678901234567890123456.1234567890")
    ) == decimal.Decimal("12345678901234567890123456.1234567890")
    assert conversion._decimal_converter(38, 0)(decimal.Decimal(10**35)) == 10**35


@requires_pyarrow
def test_decimal_38_digits_rows_and_arrow():
    schema = StructType([StructField("N", DecimalType(38, 2))])
    matcher = FieldMatcher(schema)
    value = decimal.Decimal("1" * 36 + ".005")
    table = conversion.rows_to_arrow_table([(value,)], matcher, 0)
    assert table.column("N").to_pylist() == [decimal.Decimal("1" * 36 + ".01")]
    batch = pa.record_batch(
        {"n": pa.array([decimal.Decimal("1" * 33 + ".1234")], pa.decimal128(38, 4))}
    )
    table = conversion.arrow_to_staged_table(batch, matcher, 0)
    assert table.column("N").to_pylist() == [decimal.Decimal("1" * 33 + ".12")]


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
        {"CAMELcase": "x", "MY COL": 1, "quotedcase": 3, "PLAIN": 2}, matcher
    ) == ("x", None, None, 2)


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


def test_dumps_error_mentions_module_level_variables():
    class Unpicklable:
        def __reduce__(self):
            raise TypeError("nope")

    with pytest.raises(TypeError, match="module-level variables"):
        _dumps(Unpicklable(), "DataSourceReader")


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
def test_arrow_integers_are_cast_to_strings():
    matcher = FieldMatcher(StructType([StructField("C", StringType())]))
    table = conversion.arrow_to_staged_table(
        pa.record_batch({"c": pa.array([1, None])}), matcher, 0
    )
    assert table.to_pylist() == [{"C": "1"}, {"C": None}]


@requires_pyarrow
def test_arrow_accepts_compatible_types():
    schema = StructType(
        [
            StructField("B", BooleanType()),
            StructField("D", DecimalType(10, 2)),
            StructField("DT", DateType()),
            StructField("I", LongType()),
        ]
    )
    batch = pa.record_batch(
        {
            "b": pa.array([True, None]),
            "d": pa.array(["1.005", None]),
            "dt": pa.array(["2024-01-02", None]),
            "i": pa.array([None, None], pa.null()),
        }
    )
    table = conversion.arrow_to_staged_table(batch, FieldMatcher(schema), 0)
    assert table.to_pylist()[0] == {
        "B": True,
        "D": decimal.Decimal("1.01"),
        "DT": datetime.date(2024, 1, 2),
        "I": None,
    }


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
    assert convert(TimestampType(), day) == "2024-01-02"
    now = datetime.datetime(2024, 1, 2, 3)
    assert convert(TimestampType(), now) == "2024-01-02T03:00:00"
    assert convert(TimestampType(), "2024-01-02 03:04:05") == "2024-01-02 03:04:05"


@requires_pyarrow
def test_arrow_conversions_match_rows():
    import pyarrow as pa

    def staged(datatype, column):
        schema = StructType([StructField("A", datatype)])
        table = conversion.arrow_to_staged_table(
            pa.table({"A": column}), FieldMatcher(schema), 0
        )
        return table.column(0).to_pylist()

    # strings are staged as times, like the strings of rows
    assert staged(TimeType(), pa.array(["12:34:56"])) == [datetime.time(12, 34, 56)]
    assert staged(TimeType(), pa.array(["12:34:56"], pa.large_string())) == [
        datetime.time(12, 34, 56)
    ]
    # lossy casts that rows accept
    assert staged(DoubleType(), pa.array([2**60 + 1])) == [float(2**60 + 1)]
    assert staged(TimeType(), pa.array([1], pa.time64("ns"))) == [datetime.time(0)]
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
    with pytest.raises(SnowparkDataframeReaderException, match="doesn't fit"):
        staged(DecimalType(5, 2), pa.array([decimal.Decimal("12345.67")]))
    assert staged(BinaryType(), pa.array(["abc"])) == [b"abc"]


@requires_pyarrow
def test_string_length_is_enforced():
    schema = StructType([StructField("S", StringType(3))])
    matcher = FieldMatcher(schema)
    table = conversion.rows_to_arrow_table([("abc",), (None,), ("é",)], matcher, 0)
    assert table.column("S").to_pylist() == ["abc", None, "é"]
    assert conversion.rows_to_arrow_table([(b"abc",)], matcher, 0).num_rows == 1
    for value in ("abcd", b"abcd"):
        with pytest.raises(
            SnowparkDataframeReaderException, match="column S .*partition 5.*at most 3"
        ):
            conversion.rows_to_arrow_table([(value,)], matcher, 5)
    for column in (
        pa.array(["abc", None]),
        pa.array(["abc"], pa.large_string()),
        pa.array([123]),
        pa.array(["abc"]).dictionary_encode(),
    ):
        batch = pa.record_batch({"s": column})
        assert conversion.arrow_to_staged_table(batch, matcher, 0).num_rows > 0
    for column in (
        pa.array(["abcd"]),
        pa.array(["ab", "abcd"], pa.large_string()),
        pa.array([1234]),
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
def test_arrow_strings_into_dates_and_times_match_rows():
    for datatype, good, expected, bad in [
        (DateType(), "2024-01-02", datetime.date(2024, 1, 2), "20240102"),
        (TimeType(), "03:04", datetime.time(3, 4), "03:04:05Z"),
    ]:
        matcher = FieldMatcher(StructType([StructField("A", datatype)]))
        for column in (
            pa.array([good, None]),
            pa.array([good, None], pa.large_string()),
            pa.array([good, None]).dictionary_encode(),
        ):
            table = conversion.arrow_to_staged_table(
                pa.record_batch({"a": column}), matcher, 0
            )
            assert table.column(0).to_pylist() == [expected, None]
        assert conversion.rows_to_arrow_table([(good,)], matcher, 0).column(
            0
        ).to_pylist() == [expected]
        with pytest.raises(SnowparkDataframeReaderException, match="column A"):
            conversion.arrow_to_staged_table(
                pa.record_batch({"a": pa.array([bad])}), matcher, 0
            )
        with pytest.raises(SnowparkDataframeReaderException, match="column A"):
            conversion.rows_to_arrow_table([(bad,)], matcher, 0)


@requires_pyarrow
def test_dictionary_encoded_columns_are_decoded():
    def staged(datatype, column):
        matcher = FieldMatcher(StructType([StructField("A", datatype)]))
        table = conversion.arrow_to_staged_table(
            pa.record_batch({"a": column}), matcher, 0
        )
        return table.column(0).to_pylist()

    assert staged(TimeType(), pa.array(["01:02:03", None]).dictionary_encode()) == [
        datetime.time(1, 2, 3),
        None,
    ]
    assert staged(
        TimestampType(), pa.array(["2024-01-02 03:04:05", None]).dictionary_encode()
    ) == ["2024-01-02 03:04:05", None]
    assert staged(LongType(), pa.array([1, 2, 1]).dictionary_encode()) == [1, 2, 1]
    assert staged(StringType(), pa.array(["a", "b"]).dictionary_encode()) == ["a", "b"]
    assert staged(VariantType(), pa.array(["a"]).dictionary_encode()) == ['"a"']
    # the source type checks see the decoded type
    with pytest.raises(SnowparkDataframeReaderException, match="can't be converted"):
        staged(TimeType(), pa.array([1, 2]).dictionary_encode())
    # tables have chunked columns
    matcher = FieldMatcher(StructType([StructField("A", TimeType())]))
    table = pa.table({"a": pa.array(["01:02:03"]).dictionary_encode()})
    assert conversion.arrow_to_staged_table(table, matcher, 0).column(
        0
    ).to_pylist() == [datetime.time(1, 2, 3)]


@requires_pyarrow
def test_booleans_in_numeric_columns():
    np = pytest.importorskip("numpy")
    ints = FieldMatcher(StructType([StructField("A", LongType())]))
    for value in (True, np.bool_(True)):
        assert conversion.rows_to_arrow_table([(value,)], ints, 0).column(
            0
        ).to_pylist() == [1]
    assert conversion.arrow_to_staged_table(
        pa.record_batch({"a": pa.array([True, False, None])}), ints, 0
    ).column(0).to_pylist() == [1, 0, None]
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
        (DateType(), "2020-01-02"),
        (TimeType(), "01:02:03"),
        (TimestampType(), "2020-01-02 03:04:05"),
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


def test_default_partition_is_input_partition_none():
    class NoPartitions:
        def __init__(self) -> None:
            self.calls = []

        def read(self, partition):
            self.calls.append(partition)
            return iter(())

    class NotImplementedPartitions(NoPartitions):
        def partitions(self):
            raise NotImplementedError

    for reader in (NoPartitions(), NotImplementedPartitions()):
        partitions = _get_partitions(reader)
        assert partitions == [InputPartition(None)]
        reader.read(partitions[0])
        assert reader.calls == [InputPartition(None)]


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
