#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
"""Converts the rows and Arrow data yielded by ``DataSourceReader.read()`` into the
format staged for ``COPY INTO``, or into the rows returned by the UDTF of server-side reads."""

import datetime
import decimal
import array
import json
import math
import numbers
import re
from io import BytesIO
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Iterable,
    Iterator,
    List,
    Optional,
    Sequence,
    Tuple,
)

from snowflake.snowpark._internal.analyzer.analyzer_utils import unquote_if_quoted
from snowflake.snowpark._internal.utils import PythonObjJSONEncoder
from snowflake.snowpark.exceptions import SnowparkDataframeReaderException
from snowflake.snowpark.row import Row
from snowflake.snowpark.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DataType,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampTimeZone,
    TimestampType,
    TimeType,
    VariantType,
    YearMonthIntervalType,
    _AnsiIntervalType,
    _FractionalType,
    _IntegralType,
)

if TYPE_CHECKING:
    import pyarrow

    import snowflake.snowpark

_SEMI_STRUCTURED_TYPES = (VariantType, ArrayType, MapType, StructType)
_SUPPORTED_TYPES = (
    (
        _IntegralType,
        _FractionalType,
        StringType,
        BinaryType,
        BooleanType,
        DateType,
        TimeType,
        TimestampType,
    )
    + _SEMI_STRUCTURED_TYPES
    + (YearMonthIntervalType, DayTimeIntervalType)
)

# Snowflake's INTERVAL types hold at most 9 digits in their leading field
_MAX_INTERVAL_LEADING_FIELD = 999_999_999


def _validate_datatype(
    datatype: Optional[DataType], description: str, nested: bool = False
) -> None:
    from snowflake.snowpark.types import DecFloatType

    if not isinstance(datatype, _SUPPORTED_TYPES) or isinstance(datatype, DecFloatType):
        raise NotImplementedError(
            f"{description} has type {datatype}, which custom data sources don't support yet."
        )
    if nested and isinstance(datatype, _AnsiIntervalType):
        # nested values are staged as JSON, which can't hold intervals
        raise NotImplementedError(
            f"{description} has type {datatype}, which custom data sources don't support yet "
            "in arrays, maps and structs."
        )
    if isinstance(datatype, DecimalType):
        if not 1 <= datatype.precision <= 38 or not 0 <= datatype.scale <= min(
            datatype.precision, 37
        ):
            raise ValueError(
                f"{description} has type {datatype}, but the precision of a decimal must be between "
                "1 and 38, and its scale between 0 and the precision, and at most 37."
            )
    # the description of the enclosing type within a sentence, e.g. "an element of column A"
    inner = description[0].lower() + description[1:]
    if isinstance(datatype, ArrayType):
        if datatype.element_type is not None:
            _validate_datatype(datatype.element_type, f"An element of {inner}", True)
    elif isinstance(datatype, MapType):
        if datatype.key_type is not None:
            _validate_datatype(datatype.key_type, f"A key of {inner}", True)
        if datatype.value_type is not None:
            _validate_datatype(datatype.value_type, f"A value of {inner}", True)
    elif isinstance(datatype, StructType):
        seen = set()
        for field in datatype.fields:
            name = unquote_if_quoted(field.name)
            if name in seen:
                raise ValueError(
                    f"{description} has more than one field named {name}, and field names "
                    "are case-insensitive unless they are quoted."
                )
            seen.add(name)
            _validate_datatype(field.datatype, f"Field {field.name} of {inner}", True)


def validate_schema(schema: StructType) -> None:
    if not schema.fields:
        raise ValueError(
            "The schema of a custom data source must have at least one field."
        )
    seen = set()
    for field in schema.fields:
        name = unquote_if_quoted(field.name)
        if name in seen:
            raise ValueError(
                f"The schema of a custom data source has more than one column named {name}, "
                "and column names are case-insensitive unless they are quoted."
            )
        seen.add(name)
        _validate_datatype(field.datatype, f"Column {field.name}")


def is_semi_structured(datatype: DataType) -> bool:
    return isinstance(datatype, _SEMI_STRUCTURED_TYPES)


def is_staged_as_string(datatype: DataType) -> bool:
    return (
        is_semi_structured(datatype)
        or isinstance(datatype, _AnsiIntervalType)
        or isinstance(datatype, TimestampType)
    )


def staging_schema(schema: StructType) -> StructType:
    """The schema of the temporary table that staged Parquet files are copied into.
    Semi-structured columns are staged as JSON strings and parsed when the table is read. COPY INTO
    can't load Parquet data into INTERVAL columns, so intervals are staged as strings too and cast.
    Timestamps are staged as strings in a fixed format and converted with explicit formats, because
    COPY INTO would read them with the TIMESTAMP_INPUT_FORMAT of the session."""
    return StructType(
        [
            StructField(
                field.name,
                StringType() if is_staged_as_string(field.datatype) else field.datatype,
                field.nullable,
            )
            for field in schema.fields
        ]
    )


def udtf_output_schema(schema: StructType) -> StructType:
    """The output schema of the UDTF of server-side reads. Like in staged reads, semi-structured
    columns are returned as JSON strings, interval columns as strings, and timestamp columns as ISO
    strings with their offsets. A UDTF can only return a naive datetime for TIMESTAMP_LTZ, which Snowflake reads
    in the session time zone, so an aware value would lose its offset.
    :func:`cast_udtf_output_columns` converts them to the target types."""
    return staging_schema(schema)


def is_arrow_data(item: Any) -> bool:
    """Whether ``item`` is a ``pyarrow.RecordBatch`` or ``pyarrow.Table``, checked
    without importing pyarrow. A ``pyarrow.Array`` is not Arrow data, because it has no columns.
    """
    return (
        type(item).__module__.startswith("pyarrow")
        and hasattr(item, "to_pylist")
        and hasattr(item, "column")
    )


class FieldMatcher:
    """Matches input names (dict keys, Row fields, Arrow column names) to schema fields.
    Unquoted schema field names match case-insensitively; quoted names match exactly."""

    def __init__(self, schema: StructType) -> None:
        self.fields = schema.fields
        self.names = [unquote_if_quoted(f.name) for f in schema.fields]
        self._exact = {}
        self._lower = {}
        for idx, (name, field) in enumerate(zip(self.names, self.fields)):
            self._exact.setdefault(name, []).append(idx)
            if not field.name.startswith('"'):
                self._lower.setdefault(name.lower(), []).append(idx)

    def match(
        self, input_names: Sequence[str], allow_missing: bool = False
    ) -> Tuple[List[Optional[int]], str]:
        """Matches the input names to the schema fields, which must correspond exactly.

        Returns, for each schema field, the index of the matching input name or ``None``, and
        a description of the problems: schema fields without a match, input names without a
        match, and input names that match the same field or several fields. It is empty if
        the names correspond exactly to the schema fields. With ``allow_missing``, schema fields
        without a match are not a problem."""
        matched = [[] for _ in self.fields]
        unexpected = []
        ambiguous = []
        for i, name in enumerate(input_names):
            if not isinstance(name, str):
                raise TypeError(
                    f"The names of the values yielded by DataSourceReader.read() must be strings, "
                    f"got {type(name).__name__}: {name!r}"
                )
            # an exact match takes precedence, so "a" matches the quoted field "a" and not A
            claimed = self._exact.get(name) or self._lower.get(name.lower(), [])
            if not claimed:
                unexpected.append(name)
            elif len(claimed) > 1:
                ambiguous.append(name)
            for idx in claimed:
                matched[idx].append(i)
        problems = []
        missing = [n for n, m in zip(self.names, matched) if not m]
        if missing and not allow_missing:
            problems.append(f"is missing the schema fields {missing}")
        if unexpected:
            problems.append(f"has the names {unexpected}, which are not schema fields")
        duplicates = [[input_names[i] for i in m] for m in matched if len(m) > 1]
        if duplicates:
            problems.append(f"has names that match the same schema field: {duplicates}")
        if ambiguous:
            problems.append(f"has names that match several schema fields: {ambiguous}")
        return [m[0] if m else None for m in matched], "; ".join(problems)


def to_row_tuple(item: Any, matcher: FieldMatcher) -> Tuple:
    """Converts one item yielded by ``read()`` (other than Arrow data) into a tuple in schema order."""
    num_fields = len(matcher.fields)
    if isinstance(item, Row):
        if item._fields:
            return _match_named_values(list(item._fields), list(item), matcher)
        values = tuple(item)
    elif isinstance(item, dict):
        return _match_named_values(list(item.keys()), list(item.values()), matcher)
    elif isinstance(item, (tuple, list)):
        fields = getattr(item, "__fields__", None)  # pyspark.sql.Row
        if fields:
            return _match_named_values(list(fields), list(item), matcher)
        values = tuple(item)
    else:
        hint = (
            " Wrap a pyarrow.Array into a pyarrow.RecordBatch or pyarrow.Table."
            if type(item).__module__.startswith("pyarrow")
            else ""
        )
        raise TypeError(
            "DataSourceReader.read() must yield tuples, lists, Rows, dicts, pyarrow.RecordBatch "
            f"or pyarrow.Table objects, got {type(item).__name__}: {item!r}.{hint}"
        )
    if len(values) != num_fields:
        raise ValueError(
            f"DataSourceReader.read() yielded a row with {len(values)} values, but the schema "
            f"has {num_fields} fields: {item!r}"
        )
    return values


def _match_named_values(
    names: List[str], values: List[Any], matcher: FieldMatcher
) -> Tuple:
    indices, problems = matcher.match(names)
    if problems:
        raise ValueError(
            f"The names of a row yielded by DataSourceReader.read() must be exactly the schema "
            f"fields, but the row {problems}: {dict(zip(names, values))!r}"
        )
    return tuple(values[i] for i in indices)


def _numpy_scalar_to_python(value: Any) -> Any:
    # numpy is optional, so numpy scalars are detected by their module instead of importing it
    if type(value).__module__ == "numpy" and hasattr(value, "item"):
        import numpy

        if isinstance(value, numpy.datetime64):
            if numpy.isnat(value):
                return None
            item = value.item()
            if isinstance(item, (datetime.date, datetime.datetime)):
                return item
            # nanoseconds don't fit into datetime objects, and item() returns integers for them
            return str(numpy.datetime_as_string(value))
        if isinstance(value, numpy.timedelta64):
            raise ValueError(
                f"{value!r} is a time delta, which has no JSON representation"
            )
        if isinstance(value, numpy.generic):
            return value.item()
    return value


def _is_numpy_array(value: Any) -> bool:
    return type(value).__module__ == "numpy" and type(value).__name__ == "ndarray"


_JSON_LEAF_TYPES = (str, int, float, bool, type(None))


def _to_json_compatible(value: Any) -> Any:
    if type(value) in _JSON_LEAF_TYPES:
        return value
    # json encodes tuples (and so Rows) as arrays without calling the encoder, so Rows with
    # field names are converted to dicts first
    if isinstance(value, Row):
        if value._fields:
            return {k: _to_json_compatible(v) for k, v in zip(value._fields, value)}
        return [_to_json_compatible(v) for v in value]
    if isinstance(value, dict):
        return {k: _to_json_compatible(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        fields = getattr(value, "__fields__", None)  # pyspark.sql.Row
        if fields:
            return {k: _to_json_compatible(v) for k, v in zip(fields, value)}
        return [_to_json_compatible(v) for v in value]
    if _is_numpy_array(value):
        return [_to_json_compatible(v) for v in value]
    if type(value).__name__ == "VariantVal" and callable(
        getattr(value, "toJson", None)
    ):  # pyspark.sql.types.VariantVal
        return json.loads(value.toJson())
    if type(value).__name__ == "NaTType":
        # pandas.NaT is a datetime, whose isoformat() is 'NaT'
        return None
    return _numpy_scalar_to_python(value)


def _contains_decimal(value: Any) -> bool:
    if type(value) in _JSON_LEAF_TYPES:
        return False
    if isinstance(value, decimal.Decimal):
        return True
    if isinstance(value, dict):
        return any(_contains_decimal(v) for v in value.values())
    if isinstance(value, (list, tuple)):
        return any(_contains_decimal(v) for v in value)
    return False


def _json_key(key: Any) -> str:
    # the keys that json accepts, converted like json does
    if isinstance(key, str):
        return key
    if key is None or isinstance(key, (bool, int, float)):
        return json.dumps(key)
    raise TypeError(
        f"keys must be str, int, float, bool or None, not {type(key).__name__}"
    )


def _json_dumps_exact_decimals(value: Any) -> str:
    """Like ``json.dumps(value, cls=PythonObjJSONEncoder)``, but Decimals are written as JSON
    numbers with all their digits instead of floats. The encoder of the json module writes floats
    with ``float.__repr__`` and can't write other number texts, so containers are written here."""
    if isinstance(value, decimal.Decimal):
        if not value.is_finite():
            raise ValueError(f"{value!r} is not a finite number")
        # Snowflake may read JSON numbers with an exponent as floats
        if abs(value.adjusted()) <= 100:
            return format(value, "f")
        return str(value)
    if isinstance(value, dict):
        items = (
            f"{json.dumps(_json_key(k))}: {_json_dumps_exact_decimals(v)}"
            for k, v in value.items()
        )
        return "{" + ", ".join(items) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(_json_dumps_exact_decimals(v) for v in value) + "]"
    if value is None or isinstance(value, (str, int, float)):
        return json.dumps(value)
    # the other types are converted by the encoder, whose result may contain decimals
    return _json_dumps_exact_decimals(PythonObjJSONEncoder().default(value))


def _json_dumps(value: Any) -> Optional[str]:
    value = _to_json_compatible(value)
    # including a VariantVal of JSON null, which is loaded as SQL NULL
    if value is None:
        return None
    if _contains_decimal(value):
        return _json_dumps_exact_decimals(value)
    return json.dumps(value, cls=PythonObjJSONEncoder)


# The formats of Python 3.10's fromisoformat(), which are the only ones that every supported Python
# version accepts (3.11 accepts more), so that the accepted strings don't depend on the version.
_DATE_PATTERN = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})", re.ASCII)
_TIME_PATTERN = re.compile(
    r"([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:\.([0-9]{6}|[0-9]{3}))?)?", re.ASCII
)


_TIMESTAMP_PATTERN = re.compile(
    r"([0-9]{4})-([0-9]{2})-([0-9]{2})"
    r"(?:[T ]([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:\.([0-9]{1,9}))?)?(Z|[+-][0-9]{2}:[0-9]{2})?)?",
    re.ASCII,
)


def _reject_missing_marker(value: Any, kind: str) -> None:
    """pandas.NaT is a datetime, which would be staged as a date or timestamp, and pandas.NA and
    NaT are not numbers, so they can't be accepted or mistaken for NULL."""
    if type(value).__name__ in ("NaTType", "NAType") and type(
        value
    ).__module__.startswith("pandas"):
        raise ValueError(f"{value!r} is not {kind}, use None for NULL values")


def _to_date(value: Any) -> Any:
    _reject_missing_marker(value, "a date")
    if _is_numpy_datetime64(value):
        _check_numpy_datetime64(value)
        # like datetimes, the time is dropped
        return value.astype("datetime64[D]").item()
    # integers and floats are not days since the epoch
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    if isinstance(value, str):
        match = _DATE_PATTERN.fullmatch(value)
        if match is None:
            raise ValueError(f"{value!r} is not a date string in the format YYYY-MM-DD")
        return datetime.date(*(int(g) for g in match.groups()))
    raise ValueError(f"{value!r} is not a date, datetime or ISO date string")


def _to_time(value: Any) -> Any:
    _reject_missing_marker(value, "a time")
    # datetimes (timestamps), integers and floats are not times
    if isinstance(value, datetime.time):
        return value
    if isinstance(value, str):
        match = _TIME_PATTERN.fullmatch(value)
        if match is None:
            raise ValueError(
                f"{value!r} is not a time string in the format HH:MM, HH:MM:SS or HH:MM:SS.ffffff"
            )
        hour, minute, second, fraction = match.groups()
        return datetime.time(
            int(hour),
            int(minute),
            int(second or 0),
            int((fraction or "0").ljust(6, "0")),
        )
    raise ValueError(f"{value!r} is not a time or ISO time string")


def _to_binary(value: Any) -> Any:
    # strings are staged as their UTF-8 bytes
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, (bytes, bytearray)):
        return value
    if isinstance(value, memoryview):
        return bytes(value)
    raise ValueError(f"{value!r} is not binary data or a string")


_OFFSET_WITH_SECONDS = re.compile(
    r"(?<=[0-9])[+-][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?$", re.ASCII
)


def _offset_with_seconds_error(value: Any) -> ValueError:
    return ValueError(
        f"{value!r} has a time zone offset with seconds, which Snowflake doesn't support"
    )


def _is_numpy_datetime64(value: Any) -> bool:
    return type(value).__module__ == "numpy" and type(value).__name__ == "datetime64"


# the units of numpy.datetime64 values that are points in time
_NUMPY_DATETIME_UNITS = frozenset(("Y", "M", "W", "D", "h", "m", "s", "ms", "us", "ns"))


def _check_numpy_datetime64(value: Any) -> None:
    import numpy

    unit = numpy.datetime_data(value.dtype)[0]
    if numpy.isnat(value):
        raise ValueError(f"{value!r} is not a timestamp, use None for NULL values")
    if unit not in _NUMPY_DATETIME_UNITS:
        raise ValueError(
            f"{value!r} has the unit {unit!r}, which is not supported: the units from years "
            "to nanoseconds are"
        )


# The fixed formats of the staged timestamp strings, which are converted with these explicit
# formats, because the TIMESTAMP_INPUT_FORMAT of the session applies to every other format.
TIMESTAMP_FORMAT = 'YYYY-MM-DD"T"HH24:MI:SS.FF9'
TIMESTAMP_TZ_FORMAT = TIMESTAMP_FORMAT + "TZH:TZM"
# the length of a staged timestamp without an offset
TIMESTAMP_STRING_LENGTH = 29


def _canonical_timestamp(text: str, value: Any) -> str:
    """Validates a timestamp string and returns it as ``YYYY-MM-DDTHH:MM:SS.fffffffff``, with
    ``+HH:MM`` if it has an offset. ``value`` is what the user returned, for the errors."""
    match = _TIMESTAMP_PATTERN.fullmatch(text)
    if match is None:
        if _OFFSET_WITH_SECONDS.search(text):
            raise _offset_with_seconds_error(value)
        if isinstance(value, str):
            raise ValueError(
                f"{value!r} is not a timestamp string in the format "
                "YYYY-MM-DD[ HH:MM[:SS[.fffffffff]][Z|+HH:MM]]"
            )
        raise ValueError(
            f"{value!r} is not a timestamp between 0001-01-01 and 9999-12-31"
        )
    year, month, day, hour, minute, second, fraction, offset = match.groups()
    error = ValueError(
        f"{value!r} is not a timestamp string in the format "
        "YYYY-MM-DD[ HH:MM[:SS[.fffffffff]][Z|+HH:MM]]"
    )
    if year == "0000":
        raise ValueError(
            f"{value!r} is not a timestamp between 0001-01-01 and 9999-12-31"
        )
    try:
        datetime.datetime(
            int(year),
            int(month),
            int(day),
            int(hour or 0),
            int(minute or 0),
            int(second or 0),
        )
        if offset and offset != "Z":
            if int(offset[4:6]) >= 60:
                raise ValueError("invalid offset")
            datetime.timezone(
                datetime.timedelta(hours=int(offset[1:3]), minutes=int(offset[4:6]))
            )
    except ValueError:
        raise error from None
    result = (
        f"{year}-{month}-{day}T{hour or '00'}:{minute or '00'}:{second or '00'}."
        f"{(fraction or '').ljust(9, '0')}"
    )
    if offset:
        result += "+00:00" if offset == "Z" else offset
    return result


def _format_datetime(value: datetime.datetime) -> str:
    result = (
        f"{value.year:04d}-{value.month:02d}-{value.day:02d}T{value.hour:02d}:"
        f"{value.minute:02d}:{value.second:02d}.{value.microsecond:06d}000"
    )
    offset = value.utcoffset() if value.tzinfo is not None else None
    if offset is None:
        return result
    seconds = offset.days * 86400 + offset.seconds
    if seconds % 60 or offset.microseconds:
        raise _offset_with_seconds_error(value)
    minutes = abs(seconds) // 60
    return (
        f"{result}{'-' if seconds < 0 else '+'}{minutes // 60:02d}:{minutes % 60:02d}"
    )


def _to_timestamp_string(value: Any) -> Any:
    # timestamps are staged as strings in a fixed format that keeps the nanoseconds and the time
    # zone offset for TIMESTAMP_TZ, and that is interpreted in the session time zone for
    # TIMESTAMP_LTZ if it has no offset
    kind = type(value)
    # the common types, without regular expressions
    if kind is datetime.datetime:
        return _format_datetime(value)
    if kind is datetime.date:
        return f"{value.year:04d}-{value.month:02d}-{value.day:02d}T00:00:00.000000000"
    if kind is str:
        return _canonical_timestamp(value, value)
    _reject_missing_marker(value, "a timestamp")
    if isinstance(value, str):
        return _canonical_timestamp(value, value)
    if _is_numpy_datetime64(value):
        import numpy

        _check_numpy_datetime64(value)
        return _canonical_timestamp(
            str(numpy.datetime_as_string(value, unit="ns")), value
        )
    if isinstance(value, datetime.date):
        # subclasses, such as pandas timestamps, which have nanoseconds
        return _canonical_timestamp(value.isoformat(), value)
    raise ValueError(
        f"{value!r} is not a datetime, date, numpy.datetime64 or timestamp string"
    )


_DAY_TIME_FIELD_NANOS = {
    DayTimeIntervalType.DAY: 86400 * 10**9,
    DayTimeIntervalType.HOUR: 3600 * 10**9,
    DayTimeIntervalType.MINUTE: 60 * 10**9,
    DayTimeIntervalType.SECOND: 10**9,
}
_DAY_TIME_FIELD_NAMES = {0: "days", 1: "hours", 2: "minutes", 3: "seconds"}


def _format_day_time_interval(
    nanos: int, start_field: int = DayTimeIntervalType.DAY
) -> str:
    """The string of an interval of ``nanos`` nanoseconds that Snowflake casts to INTERVAL DAY TO
    SECOND, like ``-3 04:05:06.123456``. Nanoseconds are only written if the value has them.
    The number of units of the first field of the column type, which are the days if it is the
    full type, is checked, because Snowflake allows 9 digits for it."""
    leading = abs(nanos) // _DAY_TIME_FIELD_NANOS[start_field]
    if leading > _MAX_INTERVAL_LEADING_FIELD:
        raise ValueError(
            f"{leading} {_DAY_TIME_FIELD_NAMES[start_field]} are out of range for the column type, "
            f"which has at most 9 digits of {_DAY_TIME_FIELD_NAMES[start_field]}"
        )
    days, rest = divmod(abs(nanos), 86400 * 10**9)
    seconds, fraction = divmod(rest, 10**9)
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    fraction_text = f"{fraction:09d}" if fraction % 1000 else f"{fraction // 1000:06d}"
    sign = "-" if nanos < 0 else ""
    return f"{sign}{days} {hours:02d}:{minutes:02d}:{seconds:02d}.{fraction_text}"


def _format_year_month_interval(
    months: int, start_field: int = YearMonthIntervalType.YEAR
) -> str:
    """The number of units of the first field of the column type is checked, because Snowflake
    allows 9 digits for it."""
    leading = (
        abs(months) // 12 if start_field == YearMonthIntervalType.YEAR else abs(months)
    )
    if leading > _MAX_INTERVAL_LEADING_FIELD:
        unit = "years" if start_field == YearMonthIntervalType.YEAR else "months"
        raise ValueError(
            f"{leading} {unit} are out of range for the column type, which has at most 9 digits of {unit}"
        )
    years, months_of_year = divmod(abs(months), 12)
    sign = "-" if months < 0 else "+"
    return f"{sign}{years}-{months_of_year:02d}"


_NUMPY_TIMEDELTA_UNIT_NANOS = {
    "W": 7 * 86400 * 10**9,
    "D": 86400 * 10**9,
    "h": 3600 * 10**9,
    "m": 60 * 10**9,
    "s": 10**9,
    "ms": 10**6,
    "us": 10**3,
    "ns": 1,
}


def _to_day_time_nanos(value: Any) -> int:
    _reject_missing_marker(value, "a time delta")
    if isinstance(value, datetime.timedelta):
        micros = (value.days * 86400 + value.seconds) * 10**6 + value.microseconds
        # pandas.Timedelta has nanoseconds, which are the sub-microsecond part of the value
        return micros * 1000 + (getattr(value, "nanoseconds", 0) or 0)
    if type(value).__module__ == "numpy" and type(value).__name__ == "timedelta64":
        import numpy

        unit = numpy.datetime_data(value.dtype)[0]
        if numpy.isnat(value):
            raise ValueError(f"{value!r} is not a time delta, use None for NULL values")
        nanos_per_unit = _NUMPY_TIMEDELTA_UNIT_NANOS.get(unit)
        if nanos_per_unit is None:
            raise ValueError(
                f"{value!r} has the unit {unit!r}, which has no fixed length of time or is "
                "finer than nanoseconds"
            )
        return int(value.astype("int64")) * nanos_per_unit
    raise ValueError(
        f"{value!r} is not a datetime.timedelta or numpy.timedelta64, which "
        "day-time interval columns require"
    )


def _to_months(value: Any) -> int:
    _reject_missing_marker(value, "a number of months")
    if isinstance(value, numbers.Integral) and not _is_bool(value):
        return int(value)
    raise ValueError(
        f"{value!r} is not an int, the total number of months, which year-month interval columns require"
    )


def _is_bool(value: Any) -> bool:
    return isinstance(value, bool) or type(value).__name__ in ("bool_", "bool")


def _decimal_converter(precision: int, scale: int) -> Callable[[Any], Any]:
    quantum = decimal.Decimal((0, (1,), -scale))
    # the context of the caller (precision, rounding, traps) doesn't apply. The default precision
    # of 28 digits is less than the 38 digits of a Snowflake decimal.
    context = decimal.Context(
        prec=decimal.MAX_PREC,
        rounding=decimal.ROUND_HALF_UP,
        Emin=decimal.MIN_EMIN,
        Emax=decimal.MAX_EMAX,
        traps=[decimal.InvalidOperation],
    )

    def convert(value: Any) -> Any:
        _reject_missing_marker(value, "a number")
        if _is_bool(value):
            raise ValueError(f"{value!r} is not a number")
        if isinstance(value, (bytes, bytearray, memoryview)):
            raise ValueError(f"{value!r} is binary data, not a number")
        if isinstance(value, numbers.Integral):
            # includes numpy integers, which pyarrow doesn't accept for decimals
            value = context.create_decimal(int(value))
        elif isinstance(value, numbers.Real):
            value = context.create_decimal(str(float(value)))
        elif isinstance(value, str):
            try:
                value = context.create_decimal(value)
            except decimal.InvalidOperation:
                raise ValueError(f"{value!r} is not a decimal number") from None
        if isinstance(value, decimal.Decimal):
            if not value.is_finite():
                raise ValueError(f"{value!r} is not a finite number")
            too_large = ValueError(
                f"{value!r} doesn't fit into {precision} digits, "
                f"{scale} of them after the decimal point"
            )
            # checked before quantize(), which would compute all the digits of values like 1E+999999999
            if value and value.adjusted() >= precision - scale:
                raise too_large
            value = value.quantize(quantum, context=context)
            if len(value.as_tuple().digits) > precision:
                raise too_large
        return value

    return convert


def _check_int64(original: Any, result: int) -> int:
    # integral columns are staged as 64-bit integers
    if not -(2**63) <= result < 2**63:
        raise ValueError(f"{original!r} is out of range for a 64-bit integer column")
    return result


def _to_integer(value: Any) -> Any:
    # pyarrow silently truncates fractions like 1.7 when it converts them to integers, and
    # rejects strings. Booleans (also numpy's) are loaded as 0 and 1.
    _reject_missing_marker(value, "an integer")
    if isinstance(value, (str, bytes)):
        raise ValueError(f"{value!r} is not an integer")
    if _is_bool(value):
        return int(bool(value))
    if isinstance(value, int):
        return _check_int64(value, int(value))
    if isinstance(value, decimal.Decimal) and value.is_finite() and value:
        # checked before int(), which would compute all the digits of values like 1E+1000000
        if value.adjusted() >= 19:
            raise ValueError(f"{value!r} is out of range for a 64-bit integer column")
    if isinstance(value, (decimal.Decimal, numbers.Real)):
        try:
            integral = value == int(value)  # int() raises for NaN and infinity
        except (ValueError, OverflowError):
            integral = False
        if not integral:
            raise ValueError(f"{value!r} is not an integer")
        return _check_int64(value, int(value))
    return value


def _string_converter(length: Optional[int]) -> Callable[[Any], str]:
    # like PySpark, which converts all values with str(), and booleans to lower case
    def convert(value: Any) -> str:
        text = str(value).lower() if isinstance(value, bool) else str(value)
        # COPY INTO fails with an opaque error for values that are longer than the column
        if length and len(text) > length:
            raise ValueError(
                f"The value has {len(text)} characters, but the column holds at most {length}"
            )
        return text

    return convert


def _check_arrow_time_range(column: Any) -> None:
    import pyarrow as pa
    import pyarrow.compute as pc

    # Arrow doesn't check that times are within a day, and to_pylist() wraps them around
    bounds = pc.min_max(column.cast(pa.int64())).as_py()
    if bounds["min"] is not None and not (
        0 <= bounds["min"] and bounds["max"] < 86400 * 10**6
    ):
        raise ValueError("A time value is not between 00:00:00 and 23:59:59.999999")


def _dictionary_decode(column: Any) -> Any:
    import pyarrow as pa

    if isinstance(column, pa.ChunkedArray):
        return pa.chunked_array(
            [chunk.dictionary_decode() for chunk in column.chunks],
            type=column.type.value_type,
        )
    return column.dictionary_decode()


def _check_arrow_string_length(column: Any, length: int) -> None:
    import pyarrow.compute as pc

    longest = pc.max(pc.utf8_length(column)).as_py()
    if longest is not None and longest > length:
        raise ValueError(
            f"A value has {longest} characters, but the column holds at most {length}"
        )


def _to_bool(value: Any) -> Any:
    # pyarrow rejects integers and strings for booleans
    if _is_bool(value):
        return bool(value)
    raise ValueError(f"{value!r} is not a boolean")


def _to_float(value: Any) -> Any:
    # pyarrow rejects decimals and strings, and booleans are not numbers here
    _reject_missing_marker(value, "a number")
    if isinstance(value, (str, bytes)) or _is_bool(value):
        raise ValueError(f"{value!r} is not a number")
    if isinstance(value, (decimal.Decimal, numbers.Real)) and not isinstance(
        value, float
    ):
        result = float(value)
        if math.isinf(result) and not (
            isinstance(value, decimal.Decimal) and not value.is_finite()
        ):
            raise ValueError(f"{value!r} is out of range for a double column")
        return result
    return value


def _row_fields(value: Any) -> Optional[List[str]]:
    """The field names of a Row or a ``pyspark.sql.Row``, or ``None`` if it has none."""
    if isinstance(value, Row):
        return list(value._fields or ()) or None
    if isinstance(value, tuple):
        return getattr(value, "__fields__", None) or None  # pyspark.sql.Row
    return None


def _identity(value: Any) -> Any:
    return value


def _nested_converter(datatype: DataType) -> Callable[[Any], Any]:
    """Converts a non-NULL value of a semi-structured type, recursively, into the objects that are
    written as JSON, and checks it against the Python types of the type like PySpark does. The
    names of struct values are matched to the fields like the names of rows, case-insensitively
    unless they are quoted, and written with the field names as written in the schema. Unknown names are errors,
    and missing fields are NULL, like in Spark."""
    if isinstance(datatype, ArrayType):
        expected = "a list, tuple, array.array or numpy.ndarray"
        element = (
            _nested_converter(datatype.element_type)
            if datatype.element_type is not None
            else None
        )

        def accepts(value: Any) -> bool:
            if _row_fields(value):
                return False
            return isinstance(value, (list, tuple, array.array)) or _is_numpy_array(
                value
            )

        def to_object(value: Any) -> Any:
            if element is None:
                return value
            return [None if v is None else element(v) for v in value]

    elif isinstance(datatype, MapType):
        expected = "a dict"
        item = (
            _nested_converter(datatype.value_type)
            if datatype.value_type is not None
            else None
        )

        def accepts(value: Any) -> bool:
            return isinstance(value, dict)

        def to_object(value: Any) -> Any:
            if item is None:
                return value
            return {k: None if v is None else item(v) for k, v in value.items()}

    elif isinstance(datatype, StructType):
        matcher = FieldMatcher(datatype)
        # the keys keep the case of the field names as written, which structured OBJECT types
        # require, while the matching uses the column naming conventions
        keys = [
            unquote_if_quoted(f._name) if f._name else name
            for f, name in zip(datatype.fields, matcher.names)
        ]
        children = [_nested_converter(f.datatype) for f in datatype.fields]
        # the converters of values that are written as they are are skipped
        steps = [(None if c is _identity else c) for c in children]
        key_set = set(keys)
        key_tuple = tuple(keys)
        # the indices of the matched names of values with names that are not the keys, by names
        indices_cache = {}
        expected = (
            "a dict, a Row with field names, or a tuple, list or Row without field names "
            f"with {len(keys)} values"
        )

        def accepts(value: Any) -> bool:
            if _row_fields(value):
                return True
            if isinstance(value, (dict, list, tuple)):
                return isinstance(value, dict) or len(value) == len(keys)
            return False

        def to_object(value: Any) -> Any:
            # the common case: names that are exactly the keys, in any order
            if type(value) is dict and value.keys() == key_set:
                return {
                    key: None
                    if value[key] is None
                    else (value[key] if step is None else step(value[key]))
                    for key, step in zip(keys, steps)
                }
            if (
                type(value) is Row
                and value._fields
                and tuple(value._fields) == key_tuple
            ):
                return {
                    key: None if v is None else (v if step is None else step(v))
                    for key, step, v in zip(keys, steps, value)
                }
            fields = _row_fields(value)
            if fields or isinstance(value, dict):
                names = tuple(fields or value.keys())
                values = list(value) if fields else list(value.values())
                indices = indices_cache.get(names)
                if indices is None:
                    indices, problems = matcher.match(names, allow_missing=True)
                    if problems:
                        raise ValueError(
                            f"The names of {value!r} must be fields of {datatype}, but it "
                            f"{problems}"
                        )
                    if len(indices_cache) < 64:
                        indices_cache[names] = indices
                # all the fields are written, because a structured OBJECT needs all its keys
                return {
                    key: None
                    if i is None or values[i] is None
                    else (values[i] if step is None else step(values[i]))
                    for key, step, i in zip(keys, steps, indices)
                }
            return {
                key: None if v is None else (v if step is None else step(v))
                for key, step, v in zip(keys, steps, value)
            }

    else:
        return _identity

    def convert(value: Any) -> Any:
        if not accepts(value):
            raise ValueError(
                f"{value!r} is not {expected}, which {datatype} columns require"
            )
        return to_object(value)

    return convert


def _semi_structured_converter(datatype: DataType) -> Callable[[Any], Any]:
    """Like PySpark, rows are checked against the Python types of the column type."""
    if isinstance(datatype, VariantType):
        return _json_dumps
    nested = _nested_converter(datatype)
    return lambda value: _json_dumps(nested(value))


def _value_converter(datatype: DataType) -> Optional[Callable[[Any], Any]]:
    """The converter of the Python values of a column before they are staged, or ``None``. The
    UDTF of server-side reads uses it too, through :func:`udtf_row_converters`."""
    if isinstance(datatype, _IntegralType):
        return _to_integer
    if isinstance(datatype, DecimalType):
        return _decimal_converter(datatype.precision, datatype.scale)
    if isinstance(datatype, _FractionalType):
        return _to_float
    if isinstance(datatype, StringType):
        return _string_converter(datatype.length)
    if isinstance(datatype, BinaryType):
        return _to_binary
    if isinstance(datatype, BooleanType):
        return _to_bool
    if isinstance(datatype, DateType):
        return _to_date
    if isinstance(datatype, TimeType):
        return _to_time
    if isinstance(datatype, TimestampType):
        return _to_timestamp_string
    if is_semi_structured(datatype):
        return _semi_structured_converter(datatype)
    if isinstance(datatype, DayTimeIntervalType):
        start = datatype.start_field
        return lambda value: _format_day_time_interval(_to_day_time_nanos(value), start)
    if isinstance(datatype, YearMonthIntervalType):
        start = datatype.start_field
        return lambda value: _format_year_month_interval(_to_months(value), start)
    raise NotImplementedError(f"Unsupported type {datatype}")  # pragma: no cover


def _arrow_type_and_converter(
    datatype: DataType,
) -> Tuple["pyarrow.DataType", Optional[Callable[[Any], Any]]]:
    import pyarrow as pa

    if isinstance(datatype, _IntegralType):
        arrow_type = pa.int64()
    elif isinstance(datatype, DecimalType):
        arrow_type = pa.decimal128(datatype.precision, datatype.scale)
    elif isinstance(datatype, _FractionalType):
        arrow_type = pa.float64()
    elif isinstance(datatype, BinaryType):
        arrow_type = pa.binary()
    elif isinstance(datatype, BooleanType):
        arrow_type = pa.bool_()
    elif isinstance(datatype, DateType):
        arrow_type = pa.date32()
    elif isinstance(datatype, TimeType):
        arrow_type = pa.time64("us")
    else:  # strings, and timestamps and semi-structured values, which are staged as strings
        arrow_type = pa.string()
    return arrow_type, _value_converter(datatype)


def _udtf_converter(datatype: DataType) -> Optional[Callable[[Any], Any]]:
    converter = _value_converter(datatype)
    if isinstance(datatype, (_IntegralType, _FractionalType)):
        # the number converters return the values they don't convert, such as datetimes, which
        # pyarrow rejects when they are staged
        if isinstance(datatype, _IntegralType):
            result_type = int
        elif isinstance(datatype, DecimalType):
            result_type = decimal.Decimal
        else:
            result_type = float

        def convert(value: Any) -> Any:
            result = converter(value)
            if not isinstance(result, result_type):
                raise ValueError(f"{value!r} is not a number")
            return result

        return convert
    return converter


def udtf_row_converters(schema: StructType) -> List[Optional[Callable[[Any], Any]]]:
    """For each schema field, the converter of the values of rows (not Arrow data) returned by
    the UDTF of server-side reads, or ``None``. They are the converters of staged reads, and also
    reject the values that pyarrow rejects when it stages them, so that both modes accept the
    same values and return the same results."""
    return [_udtf_converter(field.datatype) for field in schema.fields]


def convert_row(
    row: Tuple,
    converters: Sequence[Optional[Callable[[Any], Any]]],
    fields: Sequence[StructField],
    partition_idx: int,
) -> Tuple:
    """Converts the values of a row in schema order for the UDTF of server-side reads, and checks
    the NOT NULL columns, like :func:`rows_to_arrow_table`. Errors name the column and partition
    like the errors of staged reads."""
    result = []
    for value, converter, field in zip(row, converters, fields):
        try:
            if value is None:
                if not field.nullable:
                    raise ValueError("NULL values in a NOT NULL column")
            elif converter is not None:
                value = converter(value)
        except Exception as exc:
            raise _conversion_error(field, partition_idx, exc) from exc
        result.append(value)
    return tuple(result)


def _conversion_error(
    field: StructField, partition_idx: int, exc: Exception
) -> SnowparkDataframeReaderException:
    return SnowparkDataframeReaderException(
        f"Failed to convert the values of column {field.name} ({field.datatype}) read from "
        f"partition {partition_idx}: {exc!r}"
    )


def rows_to_arrow_table(
    rows: List[Tuple], matcher: FieldMatcher, partition_idx: int
) -> "pyarrow.Table":
    """Converts rows in schema order into an Arrow table with the staging column types."""
    import pyarrow as pa

    arrays = []
    for col_idx, field in enumerate(matcher.fields):
        arrow_type, converter = _arrow_type_and_converter(field.datatype)
        try:
            values = [row[col_idx] for row in rows]
            if not field.nullable and any(v is None for v in values):
                raise ValueError("NULL values in a NOT NULL column")
            if converter is not None:
                values = [None if v is None else converter(v) for v in values]
            arrays.append(pa.array(values, type=arrow_type))
        except Exception as exc:
            raise _conversion_error(field, partition_idx, exc) from exc
    return pa.Table.from_arrays(arrays, names=matcher.names)


def _arrow_column_indices(
    column_names: List[str], matcher: FieldMatcher, partition_idx: int
) -> List[int]:
    indices, problems = matcher.match(column_names)
    if problems:
        raise SnowparkDataframeReaderException(
            f"The Arrow columns of partition {partition_idx} yielded by DataSourceReader.read() must "
            f"be exactly the schema fields, but the Arrow data with the columns {column_names} {problems}."
        )
    return indices


def _is_list_like(arrow_type: "pyarrow.DataType") -> bool:
    import pyarrow as pa

    # older pyarrow versions have no list view types
    return any(
        getattr(pa.types, name)(arrow_type)
        for name in (
            "is_list",
            "is_large_list",
            "is_fixed_size_list",
            "is_list_view",
            "is_large_list_view",
        )
        if hasattr(pa.types, name)
    )


def _arrow_column_to_pylist(column: Any) -> List[Any]:
    """Like ``to_pylist()``, but converts Arrow map values to dicts instead of lists of tuples."""
    import pyarrow as pa

    def has_map(arrow_type: "pyarrow.DataType") -> bool:
        if pa.types.is_map(arrow_type):
            return True
        if pa.types.is_struct(arrow_type):
            return any(
                has_map(arrow_type.field(i).type) for i in range(arrow_type.num_fields)
            )
        if pa.types.is_dictionary(arrow_type):
            return has_map(arrow_type.value_type)
        if _is_list_like(arrow_type):
            return has_map(arrow_type.value_type)
        return False

    def convert(value: Any, arrow_type: "pyarrow.DataType") -> Any:
        if value is None:
            return None
        if pa.types.is_map(arrow_type):
            return {k: convert(v, arrow_type.item_type) for k, v in value}
        if pa.types.is_struct(arrow_type):
            return {
                f.name: convert(value[f.name], f.type)
                for f in (arrow_type.field(i) for i in range(arrow_type.num_fields))
            }
        if pa.types.is_dictionary(arrow_type):
            # to_pylist() has decoded the values
            return convert(value, arrow_type.value_type)
        if _is_list_like(arrow_type):
            return [convert(v, arrow_type.value_type) for v in value]
        return value

    values = column.to_pylist()
    if not has_map(column.type):
        return values
    return [convert(v, column.type) for v in values]


def _arrow_source_type_allowed(
    arrow_type: "pyarrow.DataType", datatype: DataType
) -> bool:
    """Whether Arrow data of this type can be loaded into a column of the schema type. Like
    PySpark, Arrow data is not converted between kinds of types, only widened without loss."""
    import pyarrow.types as pat

    if pat.is_null(arrow_type) or isinstance(datatype, VariantType):
        return True
    if isinstance(datatype, _IntegralType):
        return pat.is_integer(arrow_type)
    if isinstance(datatype, DecimalType):
        return pat.is_decimal(arrow_type) or pat.is_integer(arrow_type)
    if isinstance(datatype, _FractionalType):
        return pat.is_floating(arrow_type)
    if isinstance(datatype, StringType):
        return pat.is_string(arrow_type) or pat.is_large_string(arrow_type)
    if isinstance(datatype, BinaryType):
        return (
            pat.is_binary(arrow_type)
            or pat.is_large_binary(arrow_type)
            or pat.is_fixed_size_binary(arrow_type)
        )
    if isinstance(datatype, BooleanType):
        return pat.is_boolean(arrow_type)
    if isinstance(datatype, DateType):
        return pat.is_date(arrow_type)
    if isinstance(datatype, TimeType):
        return pat.is_time(arrow_type)
    if isinstance(datatype, TimestampType):
        return pat.is_timestamp(arrow_type)
    if isinstance(datatype, DayTimeIntervalType):
        return pat.is_duration(arrow_type)
    if isinstance(datatype, YearMonthIntervalType):
        return pat.is_integer(arrow_type)
    if isinstance(datatype, ArrayType):
        return _is_list_like(arrow_type)
    if isinstance(datatype, MapType):
        return pat.is_map(arrow_type)
    if isinstance(datatype, StructType):
        return pat.is_struct(arrow_type)
    return False  # pragma: no cover


def _check_arrow_source_type(
    arrow_type: "pyarrow.DataType", datatype: DataType
) -> None:
    if not _arrow_source_type_allowed(arrow_type, datatype):
        raise ValueError(f"Arrow type {arrow_type} can't be converted to {datatype}")


def _arrow_timestamp_to_pylist(column: "pyarrow.ChunkedArray") -> List[Any]:
    """Like ``to_pylist()``, but keeps the nanoseconds of ``timestamp[ns]`` columns as the
    ISO strings of pandas timestamps do, without needing pandas, which UDTFs often don't have."""
    import pyarrow as pa

    if column.type.unit != "ns":
        return column.to_pylist()
    tz = column.type.tz
    nanos = column.cast(pa.int64()).to_pylist()
    # floor division, so that the sub-microsecond part is never negative
    micros = pa.array(
        [None if n is None else n // 1000 for n in nanos], type=pa.int64()
    ).cast(pa.timestamp("us", tz=tz))
    result = []
    for dt, n in zip(micros.to_pylist(), nanos):
        if n is None or n % 1000 == 0:
            result.append(dt)
        else:
            # datetime has no nanoseconds: format the value, then add the 3 digits
            iso = dt.isoformat(timespec="microseconds")
            result.append(iso[:26] + f"{n % 1000:03d}" + iso[26:])
    return result


_ARROW_DURATION_UNIT_NANOS = {"s": 10**9, "ms": 10**6, "us": 10**3, "ns": 1}


def _arrow_duration_to_strings(
    column: "pyarrow.ChunkedArray", start_field: int
) -> List[Optional[str]]:
    """Formats the ``duration`` values of a column as day-time interval strings, keeping the
    nanoseconds of ``duration[ns]`` columns without needing pandas."""
    import pyarrow as pa

    nanos_per_unit = _ARROW_DURATION_UNIT_NANOS[column.type.unit]
    return [
        None
        if n is None
        else _format_day_time_interval(n * nanos_per_unit, start_field)
        for n in column.cast(pa.int64()).to_pylist()
    ]


def arrow_to_staged_table(
    data: Any, matcher: FieldMatcher, partition_idx: int
) -> "pyarrow.Table":
    """Converts a ``pyarrow.RecordBatch`` or ``pyarrow.Table`` into an Arrow table with the
    staging column types."""
    import pyarrow as pa

    indices = _arrow_column_indices(list(data.schema.names), matcher, partition_idx)
    arrays = []
    for field, col_idx in zip(matcher.fields, indices):
        column = data.column(col_idx)
        try:
            if pa.types.is_dictionary(column.type):
                # decode before the checks and casts, which don't expect dictionaries. cast() can't
                # decode dictionaries of nested types like maps
                column = _dictionary_decode(column)
            # view types behave like their regular counterparts. Older pyarrow has no view types
            is_string_view = getattr(pa.types, "is_string_view", None)
            is_binary_view = getattr(pa.types, "is_binary_view", None)
            if is_string_view is not None and is_string_view(column.type):
                column = column.cast(pa.string())
            elif is_binary_view is not None and is_binary_view(column.type):
                column = column.cast(pa.binary())
            if not field.nullable and column.null_count:
                raise ValueError("NULL values in a NOT NULL column")
            _check_arrow_source_type(column.type, field.datatype)
            arrow_type, _ = _arrow_type_and_converter(field.datatype)
            if pa.types.is_null(column.type):
                column = column.cast(arrow_type)
            elif is_semi_structured(field.datatype):
                convert = _semi_structured_converter(field.datatype)
                column = pa.array(
                    [
                        None if v is None else convert(v)
                        for v in _arrow_column_to_pylist(column)
                    ],
                    type=pa.string(),
                )
            elif isinstance(field.datatype, DayTimeIntervalType):
                column = pa.array(
                    _arrow_duration_to_strings(column, field.datatype.start_field),
                    type=pa.string(),
                )
            elif isinstance(field.datatype, YearMonthIntervalType):
                column = pa.array(
                    [
                        None
                        if v is None
                        else _format_year_month_interval(v, field.datatype.start_field)
                        for v in column.to_pylist()
                    ],
                    type=pa.string(),
                )
            elif isinstance(field.datatype, TimestampType):
                # staged as ISO strings like the timestamps of rows, to keep the time zone offset
                column = pa.array(
                    [
                        None if v is None else _to_timestamp_string(v)
                        for v in _arrow_timestamp_to_pylist(column)
                    ],
                    type=pa.string(),
                )
            elif column.type != arrow_type:
                if isinstance(field.datatype, DecimalType) and pa.types.is_integer(
                    column.type
                ):
                    # pyarrow checks the precision of the integer type instead of the values
                    column = column.cast(pa.decimal128(38, 0))
                # safe casts raise instead of overflowing, rounding or truncating
                column = column.cast(arrow_type, safe=True)
            if isinstance(field.datatype, StringType) and field.datatype.length:
                _check_arrow_string_length(column, field.datatype.length)
            if isinstance(field.datatype, TimeType):
                _check_arrow_time_range(column)
        except Exception as exc:
            raise _conversion_error(field, partition_idx, exc) from exc
        arrays.append(column)
    return pa.Table.from_arrays(arrays, names=matcher.names)


def arrow_table_to_parquet_bytesio(table: "pyarrow.Table") -> Optional[BytesIO]:
    import pyarrow.parquet as pq

    if table.num_rows == 0:
        return None
    buffer = BytesIO()
    pq.write_table(table, buffer)
    buffer.seek(0)
    return buffer


def iterate_read_result(result: Any, partition_idx: int) -> Iterator[Any]:
    """Returns an iterator over what ``read()`` returned. A non-iterable is an error that a retry
    won't fix."""
    try:
        return iter(result)
    except TypeError:
        raise SnowparkDataframeReaderException(
            f"DataSourceReader.read() must return an iterator, such as a generator, or a list of "
            f"rows or Arrow data, but it returned {result!r} for partition {partition_idx}."
        ) from None


def udtf_rows(
    items: Iterable[Any],
    matcher: FieldMatcher,
    converters: Sequence[Optional[Callable[[Any], Any]]],
    partition_idx: int,
) -> Iterator[Tuple]:
    """Converts everything yielded by ``read()`` into the rows returned by the UDTF of
    server-side reads, in schema order. Arrow data is converted by :func:`arrow_to_staged_table`
    and rows by :func:`convert_row` with :func:`udtf_row_converters`, so that the values are
    checked and converted like in staged reads."""
    for item in items:
        if is_arrow_data(item):
            table = arrow_to_staged_table(item, matcher, partition_idx)
            yield from zip(*(column.to_pylist() for column in table.columns))
        else:
            yield convert_row(
                to_row_tuple(item, matcher), converters, matcher.fields, partition_idx
            )


def _cast_staged_column(
    column: "snowflake.snowpark.Column", datatype: DataType
) -> "snowflake.snowpark.Column":
    """Casts a column of staged strings to the target type: JSON strings are parsed, timestamp
    strings are converted with explicit formats, and interval strings are cast to the interval
    type with all fields first. Snowflake only casts a string to a subtype, such as
    INTERVAL DAY TO HOUR, if the string has just the fields of that subtype."""
    if isinstance(datatype, TimestampType):
        from snowflake.snowpark.functions import (
            length,
            lit,
            to_timestamp,
            to_timestamp_ltz,
            to_timestamp_ntz,
            to_timestamp_tz,
            when,
        )

        convert = {
            TimestampTimeZone.NTZ: to_timestamp_ntz,
            TimestampTimeZone.LTZ: to_timestamp_ltz,
            TimestampTimeZone.TZ: to_timestamp_tz,
        }.get(datatype.tz, to_timestamp)
        # the formats are explicit, because the TIMESTAMP_INPUT_FORMAT of the session applies to
        # the others, and the offset is the only difference of the two formats
        return when(
            length(column) == TIMESTAMP_STRING_LENGTH,
            convert(column, lit(TIMESTAMP_FORMAT)),
        ).otherwise(convert(column, lit(TIMESTAMP_TZ_FORMAT)))
    if isinstance(datatype, _AnsiIntervalType):
        full_type = type(datatype)()
        column = column.cast(full_type)
        if (datatype.start_field, datatype.end_field) != (
            full_type.start_field,
            full_type.end_field,
        ):
            column = column.cast(datatype)
        return column
    from snowflake.snowpark.functions import parse_json

    column = parse_json(column)
    return column if isinstance(datatype, VariantType) else column.cast(datatype)


def cast_udtf_output_columns(
    df: "snowflake.snowpark.DataFrame", schema: StructType, _emit_ast: bool = False
) -> "snowflake.snowpark.DataFrame":
    """Projects the output of the UDTF of server-side reads to the target schema, casting the
    timestamp columns, parsing the semi-structured JSON columns and casting the interval strings."""
    from snowflake.snowpark.functions import col

    if not any(is_staged_as_string(f.datatype) for f in schema.fields):
        return df
    columns = []
    for field in schema.fields:
        column = col(field.name)
        if is_staged_as_string(field.datatype):
            column = _cast_staged_column(column, field.datatype)
        columns.append(column.alias(field.name))
    return df.select(columns, _emit_ast=_emit_ast)


def cast_staged_columns(
    df: "snowflake.snowpark.DataFrame", schema: StructType, _emit_ast: bool = False
) -> "snowflake.snowpark.DataFrame":
    """Projects the staged table back to the target schema, parsing semi-structured JSON columns
    and casting the interval strings."""
    from snowflake.snowpark.functions import col

    if not any(is_staged_as_string(f.datatype) for f in schema.fields):
        return df
    columns = []
    for field in schema.fields:
        column = col(field.name)
        if is_staged_as_string(field.datatype):
            column = _cast_staged_column(column, field.datatype)
        columns.append(column.alias(field.name))
    return df.select(columns, _emit_ast=_emit_ast)
