#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
"""Converts the rows and Arrow data yielded by ``DataSourceReader.read()`` into the
format staged for ``COPY INTO``, or into the rows returned by the UDTF of server-side reads."""

import datetime
import decimal
import json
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
    DecimalType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
    TimeType,
    VariantType,
    _FractionalType,
    _IntegralType,
)

if TYPE_CHECKING:
    import pyarrow

    import snowflake.snowpark

_SEMI_STRUCTURED_TYPES = (VariantType, ArrayType, MapType, StructType)
_SUPPORTED_TYPES = (
    _IntegralType,
    _FractionalType,
    StringType,
    BinaryType,
    BooleanType,
    DateType,
    TimeType,
    TimestampType,
) + _SEMI_STRUCTURED_TYPES


def validate_schema(schema: StructType) -> None:
    from snowflake.snowpark.types import DecFloatType

    if not schema.fields:
        raise ValueError(
            "The schema of a custom data source must have at least one field."
        )
    for field in schema.fields:
        if not isinstance(field.datatype, _SUPPORTED_TYPES) or isinstance(
            field.datatype, DecFloatType
        ):
            raise NotImplementedError(
                f"Column {field.name} has type {field.datatype}, which custom data sources don't support yet."
            )


def is_semi_structured(datatype: DataType) -> bool:
    return isinstance(datatype, _SEMI_STRUCTURED_TYPES)


def staging_schema(schema: StructType) -> StructType:
    """The schema of the temporary table that staged Parquet files are copied into.
    Semi-structured columns are staged as JSON strings and parsed when the table is read."""
    return StructType(
        [
            StructField(
                field.name,
                StringType() if is_semi_structured(field.datatype) else field.datatype,
                field.nullable,
            )
            for field in schema.fields
        ]
    )


def udtf_output_schema(schema: StructType) -> StructType:
    """The output schema of the UDTF of server-side reads. Like in staged reads, semi-structured
    columns are returned as JSON strings, and timestamp columns are returned as ISO strings,
    because UDTFs can't return time zone aware values for TIMESTAMP_LTZ.
    :func:`cast_udtf_output_columns` converts them to the target types."""
    return StructType(
        [
            StructField(
                field.name,
                StringType()
                if isinstance(field.datatype, TimestampType)
                else field.datatype,
                field.nullable,
            )
            for field in staging_schema(schema).fields
        ]
    )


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
        self._case_insensitive = [not f.name.startswith('"') for f in schema.fields]

    def match(self, input_names: Sequence[str]) -> List[Optional[int]]:
        """Returns, for each schema field, the index of the matching input name or ``None``."""
        exact = {}
        lower = {}
        for i, name in enumerate(input_names):
            if not isinstance(name, str):
                raise TypeError(
                    f"The names of the values yielded by DataSourceReader.read() must be strings, "
                    f"got {type(name).__name__}: {name!r}"
                )
            exact.setdefault(name, i)
            lower.setdefault(name.lower(), i)
        result = []
        for name, case_insensitive in zip(self.names, self._case_insensitive):
            idx = exact.get(name)
            if idx is None and case_insensitive:
                idx = lower.get(name.lower())
            result.append(idx)
        return result


def to_row_tuple(item: Any, matcher: FieldMatcher) -> Tuple:
    """Converts one item yielded by ``read()`` (other than Arrow data) into a tuple in schema order."""
    num_fields = len(matcher.fields)
    if isinstance(item, Row):
        if item._fields:
            return _match_named_values(list(item._fields), list(item), matcher, True)
        values = tuple(item)
    elif isinstance(item, dict):
        return _match_named_values(
            list(item.keys()), list(item.values()), matcher, False
        )
    elif isinstance(item, (tuple, list)):
        fields = getattr(item, "__fields__", None)  # pyspark.sql.Row
        if fields:
            return _match_named_values(list(fields), list(item), matcher, True)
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
    names: List[str], values: List[Any], matcher: FieldMatcher, strict: bool
) -> Tuple:
    indices = matcher.match(names)
    if strict:
        missing = [n for n, i in zip(matcher.names, indices) if i is None]
        if missing:
            raise ValueError(
                f"DataSourceReader.read() yielded a row without the schema fields {missing}: "
                f"{dict(zip(names, values))!r}"
            )
    return tuple(None if i is None else values[i] for i in indices)


def _numpy_scalar_to_python(value: Any) -> Any:
    # numpy is optional, so numpy scalars are detected by their module instead of importing it
    if type(value).__module__ == "numpy" and hasattr(value, "item"):
        import numpy

        if isinstance(value, numpy.generic):
            return value.item()
    return value


def _to_json_compatible(value: Any) -> Any:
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
    if type(value).__name__ == "VariantVal" and callable(
        getattr(value, "toJson", None)
    ):  # pyspark.sql.types.VariantVal
        return json.loads(value.toJson())
    return _numpy_scalar_to_python(value)


def _json_dumps(value: Any) -> Optional[str]:
    value = _to_json_compatible(value)
    # including a VariantVal of JSON null, which is loaded as SQL NULL
    if value is None:
        return None
    return json.dumps(value, cls=PythonObjJSONEncoder)


# The formats of Python 3.10's fromisoformat(), which are the only ones that every supported Python
# version accepts (3.11 accepts more), so that the accepted strings don't depend on the version.
_DATE_PATTERN = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})", re.ASCII)
_TIME_PATTERN = re.compile(
    r"([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:\.([0-9]{6}|[0-9]{3}))?)?", re.ASCII
)


def _to_date(value: Any) -> Any:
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


def _check_timestamp_input(value: Any) -> None:
    if not isinstance(value, (str, datetime.date)):
        raise ValueError(f"{value!r} is not a datetime, date or timestamp string")


def _to_timestamp_string(value: Any) -> Any:
    # timestamps are staged as ISO strings so that COPY INTO keeps the time zone offset for
    # TIMESTAMP_TZ and interprets naive values in the session time zone for TIMESTAMP_LTZ
    _check_timestamp_input(value)
    if isinstance(value, datetime.date):
        return value.isoformat()
    return value


def _is_bool(value: Any) -> bool:
    return isinstance(value, bool) or type(value).__name__ in ("bool_", "bool")


def _decimal_converter(precision: int, scale: int) -> Callable[[Any], Any]:
    quantum = decimal.Decimal(1).scaleb(-scale)

    def convert(value: Any) -> Any:
        if _is_bool(value):
            raise ValueError(f"{value!r} is not a number")
        if isinstance(value, (bytes, bytearray, memoryview)):
            raise ValueError(f"{value!r} is binary data, not a number")
        if isinstance(value, numbers.Integral):
            # includes numpy integers, which pyarrow doesn't accept for decimals
            value = decimal.Decimal(int(value))
        elif isinstance(value, numbers.Real):
            value = decimal.Decimal(str(float(value)))
        elif isinstance(value, str):
            value = decimal.Decimal(value)
        if isinstance(value, decimal.Decimal):
            # the default precision of 28 digits is less than the 38 digits of a Snowflake decimal
            with decimal.localcontext() as ctx:
                ctx.prec = decimal.MAX_PREC
                if not value.is_finite():
                    raise ValueError(f"{value!r} is not a finite number")
                value = value.quantize(quantum, rounding=decimal.ROUND_HALF_UP)
            if len(value.as_tuple().digits) > precision:
                raise ValueError(
                    f"{value!r} doesn't fit into {precision} digits, "
                    f"{scale} of them after the decimal point"
                )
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
    if isinstance(value, (str, bytes)):
        raise ValueError(f"{value!r} is not an integer")
    if _is_bool(value):
        return int(bool(value))
    if isinstance(value, int):
        return _check_int64(value, int(value))
    if isinstance(value, (decimal.Decimal, numbers.Real)):
        try:
            integral = value == int(value)  # int() raises for NaN and infinity
        except (ValueError, OverflowError):
            integral = False
        if not integral:
            raise ValueError(f"{value!r} is not an integer")
        return _check_int64(value, int(value))
    return value


def _to_string(value: Any) -> Any:
    """Converts the values of string columns returned by the UDTF of server-side reads. Like
    pyarrow when it stages them, it accepts only strings and UTF-8 bytes."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).decode("utf-8")
    if isinstance(value, str):
        return value
    raise ValueError(f"{value!r} is not a string")


def _string_length_checker(length: int) -> Callable[[Any], Any]:
    # COPY INTO fails with an opaque error for values that are longer than the column
    def check(value: Any) -> Any:
        text = value.decode("utf-8") if isinstance(value, (bytes, bytearray)) else value
        if isinstance(text, str) and len(text) > length:
            raise ValueError(
                f"The value has {len(text)} characters, but the column holds at most {length}"
            )
        return value

    return check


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
    if isinstance(value, (str, bytes)) or _is_bool(value):
        raise ValueError(f"{value!r} is not a number")
    if isinstance(value, (decimal.Decimal, numbers.Real)) and not isinstance(
        value, float
    ):
        return float(value)
    return value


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
        return _string_length_checker(datatype.length) if datatype.length else None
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
        return _json_dumps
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
    if isinstance(datatype, StringType):
        if converter is None:
            return _to_string
        return lambda value: converter(_to_string(value))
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
    indices = matcher.match(column_names)
    if all(i is not None for i in indices):
        return indices
    # columns are matched by position only if none of the names match
    if all(i is None for i in indices) and len(column_names) == len(matcher.fields):
        return list(range(len(column_names)))
    missing = [n for n, i in zip(matcher.names, indices) if i is None]
    raise SnowparkDataframeReaderException(
        f"DataSourceReader.read() yielded Arrow data for partition {partition_idx} with columns "
        f"{column_names}, which don't include the schema fields {missing}."
    )


def _arrow_column_to_pylist(column: Any) -> List[Any]:
    """Like ``to_pylist()``, but converts Arrow map values to dicts instead of lists of tuples."""
    import pyarrow as pa

    list_checks = [
        getattr(pa.types, name)
        for name in (
            "is_list",
            "is_large_list",
            "is_fixed_size_list",
            "is_list_view",
            "is_large_list_view",
        )
        if hasattr(pa.types, name)
    ]

    def is_list_like(arrow_type: "pyarrow.DataType") -> bool:
        return any(check(arrow_type) for check in list_checks)

    def has_map(arrow_type: "pyarrow.DataType") -> bool:
        if pa.types.is_map(arrow_type):
            return True
        if pa.types.is_struct(arrow_type):
            return any(
                has_map(arrow_type.field(i).type) for i in range(arrow_type.num_fields)
            )
        if is_list_like(arrow_type):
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
        if is_list_like(arrow_type):
            return [convert(v, arrow_type.value_type) for v in value]
        return value

    values = column.to_pylist()
    if not has_map(column.type):
        return values
    return [convert(v, column.type) for v in values]


def _check_arrow_source_type(
    arrow_type: "pyarrow.DataType", datatype: DataType
) -> None:
    """Rejects the conversions that rows don't support, instead of letting ``cast`` accept them,
    for example integers as timestamps, or strings as numbers."""
    import pyarrow as pa

    is_binary = pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type)
    is_text = (
        pa.types.is_string(arrow_type)
        or pa.types.is_large_string(arrow_type)
        or is_binary
    )
    if isinstance(datatype, (TimestampType, DateType, TimeType)):
        # rows don't convert numbers or binary data to these types, and timestamps are not times
        rejected = (
            pa.types.is_integer(arrow_type)
            or pa.types.is_floating(arrow_type)
            or pa.types.is_binary(arrow_type)
            or pa.types.is_large_binary(arrow_type)
            or (isinstance(datatype, TimeType) and pa.types.is_timestamp(arrow_type))
        )
    elif isinstance(datatype, BooleanType):
        rejected = not (pa.types.is_boolean(arrow_type) or pa.types.is_null(arrow_type))
    elif isinstance(datatype, (_IntegralType, _FractionalType)):
        # rows convert strings to decimals. Booleans are loaded as 0 and 1 into integer columns only,
        # and temporal values are not numbers
        rejected = (
            (is_text and not isinstance(datatype, DecimalType))
            or (is_binary and isinstance(datatype, DecimalType))
            or (
                pa.types.is_boolean(arrow_type)
                and isinstance(datatype, _FractionalType)
            )
            or pa.types.is_temporal(arrow_type)
        )
    elif isinstance(datatype, StringType):
        # rows don't convert booleans or temporal values to strings
        rejected = pa.types.is_boolean(arrow_type) or pa.types.is_temporal(arrow_type)
    else:
        rejected = False
    if rejected:
        raise ValueError(f"Arrow type {arrow_type} can't be converted to {datatype}")


def _lossy_cast_allowed(arrow_type: "pyarrow.DataType", datatype: DataType) -> bool:
    """Whether rows accept the precision loss of converting integers to floats, or of
    truncating times to microseconds, so ``cast`` shouldn't raise for it. Timestamp columns
    are staged as strings and never get here, and timestamps are rejected for time columns."""
    import pyarrow as pa

    if isinstance(datatype, _FractionalType):
        return pa.types.is_integer(arrow_type)
    if isinstance(datatype, TimeType):
        return pa.types.is_time(arrow_type)
    return False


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
                # decode before the checks and casts, which don't expect dictionaries
                column = column.cast(column.type.value_type)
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
            if is_semi_structured(field.datatype):
                column = pa.array(
                    [_json_dumps(v) for v in _arrow_column_to_pylist(column)],
                    type=pa.string(),
                )
            elif isinstance(field.datatype, TimestampType):
                # staged as ISO strings like the timestamps of rows, to keep the time zone offset
                if not (
                    pa.types.is_string(column.type)
                    or pa.types.is_large_string(column.type)
                ):
                    if not pa.types.is_timestamp(column.type):
                        column = column.cast(pa.timestamp("us"))
                    column = pa.array(
                        [
                            None if v is None else _to_timestamp_string(v)
                            for v in column.to_pylist()
                        ],
                        type=pa.string(),
                    )
            else:
                arrow_type, converter = _arrow_type_and_converter(field.datatype)
                if column.type != arrow_type:
                    if isinstance(field.datatype, DecimalType) or (
                        isinstance(field.datatype, (TimeType, DateType))
                        and (
                            pa.types.is_string(column.type)
                            or pa.types.is_large_string(column.type)
                        )
                    ):
                        # decimals round half-up like the decimals of rows, instead of raising or
                        # truncating, and the strings of dates and times are parsed like in rows
                        column = pa.array(
                            [
                                None if v is None else converter(v)
                                for v in column.to_pylist()
                            ],
                            type=arrow_type,
                        )
                    else:
                        column = column.cast(
                            arrow_type,
                            safe=not _lossy_cast_allowed(column.type, field.datatype),
                        )
                if isinstance(field.datatype, StringType) and field.datatype.length:
                    _check_arrow_string_length(column, field.datatype.length)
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


def _parse_semi_structured(
    column: "snowflake.snowpark.Column", datatype: DataType
) -> "snowflake.snowpark.Column":
    from snowflake.snowpark.functions import parse_json

    column = parse_json(column)
    return column if isinstance(datatype, VariantType) else column.cast(datatype)


def cast_udtf_output_columns(
    df: "snowflake.snowpark.DataFrame", schema: StructType, _emit_ast: bool = False
) -> "snowflake.snowpark.DataFrame":
    """Projects the output of the UDTF of server-side reads to the target schema, casting the
    timestamp columns and parsing the semi-structured JSON columns."""
    from snowflake.snowpark.functions import col

    if not any(
        isinstance(f.datatype, TimestampType) or is_semi_structured(f.datatype)
        for f in schema.fields
    ):
        return df
    columns = []
    for field in schema.fields:
        column = col(field.name)
        if isinstance(field.datatype, TimestampType):
            column = column.cast(field.datatype)
        elif is_semi_structured(field.datatype):
            column = _parse_semi_structured(column, field.datatype)
        columns.append(column.alias(field.name))
    return df.select(columns, _emit_ast=_emit_ast)


def parse_semi_structured_columns(
    df: "snowflake.snowpark.DataFrame", schema: StructType, _emit_ast: bool = False
) -> "snowflake.snowpark.DataFrame":
    """Projects the staged table back to the target schema, parsing semi-structured JSON columns."""
    from snowflake.snowpark.functions import col

    if not any(is_semi_structured(f.datatype) for f in schema.fields):
        return df
    columns = []
    for field in schema.fields:
        column = col(field.name)
        if is_semi_structured(field.datatype):
            column = _parse_semi_structured(column, field.datatype)
        columns.append(column.alias(field.name))
    return df.select(columns, _emit_ast=_emit_ast)
