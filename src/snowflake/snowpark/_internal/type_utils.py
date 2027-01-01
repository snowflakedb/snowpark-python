#!/usr/bin/env python3
#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

# Code in this file may constitute partial or total reimplementation, or modification of
# existing code originally distributed by the Apache Software Foundation as part of the
# Apache Spark project, under the Apache License, Version 2.0.
import ast
import copy
import ctypes
import datetime
import decimal
import functools
import re
import sys
import typing  # noqa: F401
from array import array
from typing import (  # noqa: F401
    TYPE_CHECKING,
    Any,
    Dict,
    Generator,
    Iterator,
    List,
    NewType,
    Optional,
    Tuple,
    Type,
    Union,
    get_args,
    get_origin,
)

import snowflake.snowpark.context as context
import snowflake.snowpark.types  # type: ignore
from snowflake.connector.constants import FIELD_ID_TO_NAME
from snowflake.connector.cursor import ResultMetadata
from snowflake.snowpark._internal.options import installed_pandas, pandas
from snowflake.snowpark._internal.utils import quote_name
from snowflake.snowpark.row import Row
from snowflake.snowpark.types import (
    LTZ,
    NTZ,
    TZ,
    ArrayType,
    BinaryType,
    BooleanType,
    ByteType,
    DataType,
    DateType,
    DayTimeInterval,
    DayTimeIntervalType,
    DecFloatType,
    DecimalType,
    DoubleType,
    FloatType,
    Geography,
    GeographyType,
    Geometry,
    GeometryType,
    IntegerType,
    LongType,
    MapType,
    NullType,
    ShortType,
    StringType,
    StructField,
    StructType,
    Timestamp,
    TimestampTimeZone,
    TimestampType,
    TimeType,
    Variant,
    VariantType,
    VectorType,
    YearMonthInterval,
    YearMonthIntervalType,
    _FractionalType,
    _IntegralType,
    _NumericType,
    FileType,
    File,
)

from collections.abc import Iterable  # noqa: F401

if installed_pandas:
    from snowflake.snowpark.types import (
        PandasDataFrameType,
        PandasSeriesType,
    )

if TYPE_CHECKING:
    import snowflake.snowpark.column

    try:
        from snowflake.connector.cursor import ResultMetadataV2
    except ImportError:
        ResultMetadataV2 = ResultMetadata

_MAX_ICEBERG_STRING_SIZE = 134217728


def convert_metadata_to_sp_type(
    metadata: Union[ResultMetadata, "ResultMetadataV2"],
    max_string_size: int,
) -> DataType:
    column_type_name = FIELD_ID_TO_NAME[metadata.type_code]
    if column_type_name == "VECTOR":
        if not hasattr(metadata, "fields") or not hasattr(metadata, "vector_dimension"):
            raise NotImplementedError(
                "Vectors are not supported by your connector: Please update it to a newer version"
            )

        if metadata.fields is None:
            raise ValueError(
                "Invalid result metadata for vector type: expected sub-field metadata"
            )
        if len(metadata.fields) != 1:
            raise ValueError(
                "Invalid result metadata for vector type: expected a single sub-field metadata"
            )
        element_type_name = FIELD_ID_TO_NAME[metadata.fields[0].type_code]

        if metadata.vector_dimension is None:
            raise ValueError(
                "Invalid result metadata for vector type: expected a dimension"
            )

        if element_type_name == "FIXED":
            return VectorType(int, metadata.vector_dimension)
        elif element_type_name == "REAL":
            return VectorType(float, metadata.vector_dimension)
        else:
            raise ValueError(
                f"Invalid result metadata for vector type: invalid element type: {element_type_name}"
            )
    elif column_type_name in {"ARRAY", "MAP", "OBJECT"} and getattr(
        metadata, "fields", None
    ):
        # If fields is not defined or empty then the legacy type can be returned instead
        if column_type_name == "ARRAY":
            assert (
                len(metadata.fields) == 1
            ), "ArrayType columns should have one metadata field."
            return ArrayType(
                convert_metadata_to_sp_type(metadata.fields[0], max_string_size),
                structured=True,
                contains_null=metadata.fields[0]._is_nullable,
            )
        elif column_type_name == "MAP":
            assert (
                len(metadata.fields) == 2
            ), "MapType columns should have two metadata fields."
            return MapType(
                convert_metadata_to_sp_type(metadata.fields[0], max_string_size),
                convert_metadata_to_sp_type(metadata.fields[1], max_string_size),
                structured=True,
                value_contains_null=metadata.fields[1]._is_nullable,
            )
        else:
            assert all(
                getattr(field, "name", None) for field in metadata.fields
            ), "All fields of a StructType should be named."
            return StructType(
                [
                    StructField(
                        (
                            field.name
                            if context._should_use_structured_type_semantics()
                            else quote_name(field.name, keep_case=True)
                        ),
                        convert_metadata_to_sp_type(field, max_string_size),
                        nullable=field.is_nullable,
                        _is_column=False,
                    )
                    for field in metadata.fields
                ],
                structured=True,
            )
    else:
        return convert_sf_to_sp_type(
            column_type_name,
            metadata.precision or 0,
            metadata.scale,
            metadata.internal_size or 0,
            max_string_size,
        )


def convert_sf_to_sp_type(
    column_type_name: str,
    precision: int,
    scale: Optional[int],
    internal_size: int,
    max_string_size: int,
) -> DataType:
    """Convert the Snowflake logical type to the Snowpark type."""
    semi_structured_fill = (
        None if context._should_use_structured_type_semantics() else StringType()
    )
    if column_type_name == "ARRAY":
        return ArrayType(semi_structured_fill)
    if column_type_name == "VARIANT":
        return VariantType()
    if context._should_use_structured_type_semantics() and column_type_name == "OBJECT":
        return StructType()
    if column_type_name in {"OBJECT", "MAP"}:
        return MapType(semi_structured_fill, semi_structured_fill)
    if column_type_name == "GEOGRAPHY":
        return GeographyType()
    if column_type_name == "GEOMETRY":
        return GeometryType()
    if column_type_name == "FILE":
        return FileType()
    if column_type_name == "BOOLEAN":
        return BooleanType()
    if column_type_name == "BINARY":
        return BinaryType()
    if column_type_name == "INTERVAL_YEAR_MONTH":
        if scale == 0:
            return YearMonthIntervalType(
                YearMonthIntervalType.YEAR, YearMonthIntervalType.MONTH
            )
        elif scale == 1:
            return YearMonthIntervalType(YearMonthIntervalType.YEAR)
        elif scale == 2:
            return YearMonthIntervalType(YearMonthIntervalType.MONTH)
        else:
            raise ValueError(
                f"Invalid scale value {scale} for YearMonthIntervalType. Expected 0, 1, or 2."
            )
    if column_type_name == "INTERVAL_DAY_TIME":
        if scale == 3:
            return DayTimeIntervalType(
                DayTimeIntervalType.DAY, DayTimeIntervalType.SECOND
            )
        elif scale == 4:
            return DayTimeIntervalType(
                DayTimeIntervalType.DAY, DayTimeIntervalType.MINUTE
            )
        elif scale == 5:
            return DayTimeIntervalType(
                DayTimeIntervalType.DAY, DayTimeIntervalType.HOUR
            )
        elif scale == 6:
            return DayTimeIntervalType(DayTimeIntervalType.DAY)
        elif scale == 7:
            return DayTimeIntervalType(
                DayTimeIntervalType.HOUR, DayTimeIntervalType.SECOND
            )
        elif scale == 8:
            return DayTimeIntervalType(
                DayTimeIntervalType.HOUR, DayTimeIntervalType.MINUTE
            )
        elif scale == 9:
            return DayTimeIntervalType(DayTimeIntervalType.HOUR)
        elif scale == 10:
            return DayTimeIntervalType(
                DayTimeIntervalType.MINUTE, DayTimeIntervalType.SECOND
            )
        elif scale == 11:
            return DayTimeIntervalType(DayTimeIntervalType.MINUTE)
        elif scale == 12:
            return DayTimeIntervalType(DayTimeIntervalType.SECOND)
        else:
            raise ValueError(
                f"Invalid scale value {scale} for DayTimeIntervalType. Expected between 3 and 12."
            )
    if column_type_name == "TEXT":
        if internal_size > 0:
            return StringType(
                internal_size,
                internal_size == max_string_size
                or internal_size == _MAX_ICEBERG_STRING_SIZE,
            )
        elif internal_size == 0:
            return StringType()
        raise ValueError("Negative value is not a valid input for StringType")
    if column_type_name == "TIME":
        return TimeType()
    if column_type_name == "TIMESTAMP":
        return TimestampType(timezone=TimestampTimeZone.DEFAULT)
    if column_type_name == "TIMESTAMP_NTZ":
        return TimestampType(timezone=TimestampTimeZone.NTZ)
    if column_type_name == "TIMESTAMP_LTZ":
        return TimestampType(timezone=TimestampTimeZone.LTZ)
    if column_type_name == "TIMESTAMP_TZ":
        return TimestampType(timezone=TimestampTimeZone.TZ)
    if column_type_name == "DATE":
        return DateType()
    if column_type_name == "FIXED" and scale is None:
        return DecFloatType()
    if column_type_name == "DECIMAL" or (
        (column_type_name == "FIXED" or column_type_name == "NUMBER") and scale != 0
    ):
        if precision != 0 or scale != 0:
            if precision > DecimalType._MAX_PRECISION:
                return DecimalType(
                    DecimalType._MAX_PRECISION,
                    scale + precision - DecimalType._MAX_SCALE,
                )
            else:
                return DecimalType(precision, scale)
        else:
            return DecimalType(38, 18)
    if column_type_name == "REAL":
        return DoubleType()
    if (column_type_name == "FIXED" or column_type_name == "NUMBER") and scale == 0:
        return LongType(_precision=precision)
    raise NotImplementedError(
        "Unsupported type: {}, precision: {}, scale: {}".format(
            column_type_name, precision, scale
        )
    )


def convert_sp_to_sf_type(
    datatype: DataType,
    nullable_override=None,
    is_iceberg: Optional[bool] = False,
    for_udf: bool = False,
) -> str:
    """Convert a Snowpark DataType to the corresponding Snowflake SQL type string.

    Args:
        datatype: The Snowpark DataType to convert.
        nullable_override: Override nullability for structured types.
        is_iceberg: Whether to use Iceberg-compatible type strings.
        for_udf: When True, ``TimestampType()`` with the session-default timezone
            (``TimestampTimeZone.DEFAULT``) is emitted as ``TIMESTAMP_NTZ`` instead
            of the ambiguous ``TIMESTAMP`` keyword.  Plain ``TIMESTAMP`` in a UDF or
            UDTF signature is resolved by the server according to the session's
            ``TIMESTAMP_TYPE_MAPPING`` parameter, so a session with
            ``TIMESTAMP_TYPE_MAPPING = TIMESTAMP_LTZ`` would silently change the
            UDF's return type, causing Python ``datetime`` values without timezone
            info to be mis-converted by the connector.  Explicitly writing
            ``TIMESTAMP_NTZ`` avoids this: Python's native timezone-unaware
            ``datetime`` represents a wall-clock time with no timezone, which is
            the semantics of ``TIMESTAMP_NTZ``.  If you intentionally want
            ``TIMESTAMP_LTZ`` or ``TIMESTAMP_TZ`` semantics, use
            ``TimestampType(TimestampTimeZone.LTZ)`` or
            ``TimestampType(TimestampTimeZone.TZ)`` respectively.
    """
    if context._is_snowpark_connect_compatible_mode:
        if isinstance(datatype, _IntegralType) and datatype._precision is not None:
            return f"NUMBER({datatype._precision}, 0)"
    if isinstance(datatype, DecimalType):
        return f"NUMBER({datatype.precision}, {datatype.scale})"
    if isinstance(datatype, IntegerType):
        return "INT"
    if isinstance(datatype, ShortType):
        return "SMALLINT"
    if isinstance(datatype, ByteType):
        return "BYTEINT"
    if isinstance(datatype, LongType):
        return "BIGINT"
    if isinstance(datatype, FloatType):
        return "FLOAT"
    if isinstance(datatype, DoubleType):
        return "DOUBLE"
    if isinstance(datatype, DecFloatType):
        return "DECFLOAT"
    # We regard NullType as String, which is required when creating
    # a dataframe from local data with all None values
    if isinstance(datatype, StringType):
        if is_iceberg:
            return f"STRING({_MAX_ICEBERG_STRING_SIZE})"
        if datatype.length:
            return f"STRING({datatype.length})"
        return "STRING"
    if isinstance(datatype, NullType):
        return "STRING"
    if isinstance(datatype, BooleanType):
        return "BOOLEAN"
    if isinstance(datatype, DateType):
        return "DATE"
    if isinstance(datatype, TimeType):
        return "TIME"
    if isinstance(datatype, YearMonthIntervalType):
        return datatype.simple_string().upper()
    if isinstance(datatype, DayTimeIntervalType):
        return datatype.simple_string().upper()
    if isinstance(datatype, TimestampType):
        if datatype.tz == TimestampTimeZone.NTZ:
            return "TIMESTAMP_NTZ"
        elif datatype.tz == TimestampTimeZone.LTZ:
            return "TIMESTAMP_LTZ"
        elif datatype.tz == TimestampTimeZone.TZ:
            return "TIMESTAMP_TZ"
        else:
            # TimestampTimeZone.DEFAULT: the plain TIMESTAMP keyword is resolved by
            # the server's TIMESTAMP_TYPE_MAPPING session parameter.  In UDF/UDTF/
            # sproc DDL this is fragile: if TIMESTAMP_TYPE_MAPPING is TIMESTAMP_LTZ
            # the function's signature becomes TIMESTAMP_LTZ, and Python datetime
            # values without tzinfo are mis-converted (the connector treats them as
            # local time, shifting the wall-clock value during DST transitions).
            # Python's timezone-unaware datetime naturally maps to TIMESTAMP_NTZ, so
            # we emit TIMESTAMP_NTZ when building UDF/UDTF/sproc signatures.
            return "TIMESTAMP_NTZ" if for_udf else "TIMESTAMP"
    if isinstance(datatype, BinaryType):
        return "BINARY"
    if isinstance(datatype, ArrayType):
        if datatype.structured:
            nullable = (
                "" if datatype.contains_null or nullable_override else " NOT NULL"
            )
            return f"ARRAY({convert_sp_to_sf_type(datatype.element_type)}{nullable})"
        else:
            return "ARRAY"
    if isinstance(datatype, MapType):
        if datatype.structured:
            nullable = (
                "" if datatype.value_contains_null or nullable_override else " NOT NULL"
            )
            return f"MAP({convert_sp_to_sf_type(datatype.key_type)}, {convert_sp_to_sf_type(datatype.value_type)}{nullable})"
        else:
            return "OBJECT"
    if isinstance(datatype, StructType):
        if datatype.structured:
            fields = ", ".join(
                f"{field.case_sensitive_name} {convert_sp_to_sf_type(field.datatype)}"
                for field in datatype.fields
            )
            return f"OBJECT({fields})"
        else:
            return "OBJECT"
    if isinstance(datatype, VariantType):
        return "VARIANT"
    if isinstance(datatype, GeographyType):
        return "GEOGRAPHY"
    if isinstance(datatype, GeometryType):
        return "GEOMETRY"
    if isinstance(datatype, FileType):
        return "FILE"
    if isinstance(datatype, VectorType):
        return f"VECTOR({datatype.element_type},{datatype.dimension})"
    raise TypeError(f"Unsupported data type: {datatype.__class__.__name__}")


# Mapping Python types to DataType
NoneType = type(None)
PYTHON_TO_SNOW_TYPE_MAPPINGS = {
    NoneType: NullType,
    bool: BooleanType,
    int: LongType,
    float: FloatType,
    str: StringType,
    bytearray: BinaryType,
    decimal.Decimal: DecimalType,
    datetime.date: DateType,
    datetime.datetime: TimestampType,
    datetime.time: TimeType,
    bytes: BinaryType,
}


_numpy_type_mappings_added = False
_pandas_type_mappings_added = False


def _add_lazy_type_mappings() -> bool:
    """Adds the numpy and pandas entries to ``PYTHON_TO_SNOW_TYPE_MAPPINGS`` once those
    modules are imported, so that importing this module does not import pandas.

    A value whose type is one of these can only exist once the module has been imported, so
    callers only need to call this after a lookup misses, and retry if it returns True.
    """
    global _numpy_type_mappings_added, _pandas_type_mappings_added
    if not installed_pandas or (
        _numpy_type_mappings_added and _pandas_type_mappings_added
    ):
        return False
    added = False
    if not _numpy_type_mappings_added and "numpy" in sys.modules:
        PYTHON_TO_SNOW_TYPE_MAPPINGS[sys.modules["numpy"].float64] = DecimalType
        _numpy_type_mappings_added = added = True
    if not _pandas_type_mappings_added and "pandas" in sys.modules:
        PYTHON_TO_SNOW_TYPE_MAPPINGS[type(sys.modules["pandas"].NaT)] = TimestampType
        _pandas_type_mappings_added = added = True
    return added


class _PandasNaTMeta(type):
    def __instancecheck__(cls, obj) -> bool:
        pd = sys.modules.get("pandas")
        return pd is not None and isinstance(obj, type(pd.NaT))


class _PandasNaT(metaclass=_PandasNaTMeta):
    """Stands in for ``type(pandas.NaT)`` in ``isinstance`` checks without importing pandas."""


# TODO: these tuples of types can be used with isinstance, but not as a type-hints
VALID_PYTHON_TYPES_FOR_LITERAL_VALUE = (
    *PYTHON_TO_SNOW_TYPE_MAPPINGS.keys(),
    *((_PandasNaT,) if installed_pandas else ()),
    list,
    tuple,
    dict,
)
VALID_SNOWPARK_TYPES_FOR_LITERAL_VALUE = (
    *PYTHON_TO_SNOW_TYPE_MAPPINGS.values(),
    _NumericType,
    ArrayType,
    MapType,
    VariantType,
    FileType,
)

# Mapping Python array types to DataType
ARRAY_SIGNED_INT_TYPECODE_CTYPE_MAPPINGS = {
    "b": ctypes.c_byte,
    "h": ctypes.c_short,
    "i": ctypes.c_int,
    "l": ctypes.c_long,
    "q": ctypes.c_longlong,
}

ARRAY_UNSIGNED_INT_TYPECODE_CTYPE_MAPPINGS = {
    "B": ctypes.c_ubyte,
    "H": ctypes.c_ushort,
    "I": ctypes.c_uint,
    "L": ctypes.c_ulong,
    "Q": ctypes.c_ulonglong,
}


def int_size_to_type(size: int) -> Type[DataType]:
    """
    Return the Catalyst datatype from the size of integers.
    """
    if size <= 8:
        return ByteType
    if size <= 16:
        return ShortType
    if size <= 32:
        return IntegerType
    if size <= 64:
        return LongType


# The list of all supported array typecodes, is stored here
ARRAY_TYPE_MAPPINGS = {
    # Warning: Actual properties for float and double in C is not specified in C.
    # On almost every system supported by both python and JVM, they are IEEE 754
    # single-precision binary floating-point format and IEEE 754 double-precision
    # binary floating-point format. And we do assume the same thing here for now.
    "f": FloatType,
    "d": DoubleType,
}

# compute array typecode mappings for signed integer types
for _typecode in ARRAY_SIGNED_INT_TYPECODE_CTYPE_MAPPINGS.keys():
    size = ctypes.sizeof(ARRAY_SIGNED_INT_TYPECODE_CTYPE_MAPPINGS[_typecode]) * 8
    dt = int_size_to_type(size)
    if dt is not None:
        ARRAY_TYPE_MAPPINGS[_typecode] = dt

# compute array typecode mappings for unsigned integer types
for _typecode in ARRAY_UNSIGNED_INT_TYPECODE_CTYPE_MAPPINGS.keys():
    # JVM does not have unsigned types, so use signed types that is at least 1
    # bit larger to store
    size = ctypes.sizeof(ARRAY_UNSIGNED_INT_TYPECODE_CTYPE_MAPPINGS[_typecode]) * 8 + 1
    dt = int_size_to_type(size)
    if dt is not None:
        ARRAY_TYPE_MAPPINGS[_typecode] = dt

# Type code 'u' in Python's array is deprecated since version 3.3, and will be
# removed in version 4.0. See: https://docs.python.org/3/library/array.html
if sys.version_info[0] < 4:
    ARRAY_TYPE_MAPPINGS["u"] = StringType


def infer_type(obj: Any) -> DataType:
    """Infer the DataType from obj"""
    if obj is None:
        return NullType()

    datatype = PYTHON_TO_SNOW_TYPE_MAPPINGS.get(type(obj))
    if datatype is None and _add_lazy_type_mappings():
        datatype = PYTHON_TO_SNOW_TYPE_MAPPINGS.get(type(obj))
    if datatype is DecimalType:
        # the precision and scale of `obj` may be different from row to row.
        return DecimalType(38, 18)
    elif datatype is TimestampType and obj.tzinfo is not None:
        # infer tz-aware datetime to TIMESTAMP_TZ
        return datatype(TimestampTimeZone.TZ)

    elif datatype is not None:
        return datatype()

    if isinstance(obj, dict):
        for key, value in obj.items():
            if key is not None and value is not None:
                return MapType(infer_type(key), infer_type(value))
        return MapType(NullType(), NullType())
    elif isinstance(obj, Row) and context._should_use_structured_type_semantics():
        return infer_schema(obj)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            if v is not None:
                return ArrayType(infer_type(obj[0]))
        return ArrayType(NullType())
    elif isinstance(obj, array):
        if obj.typecode in ARRAY_TYPE_MAPPINGS:
            return ArrayType(ARRAY_TYPE_MAPPINGS[obj.typecode]())
        else:
            raise TypeError("not supported type: array(%s)" % obj.typecode)
    else:
        raise TypeError("not supported type: %s" % type(obj))


def infer_schema(
    row: Union[Dict, List, Tuple], names: Optional[List] = None
) -> StructType:
    if row is None or (isinstance(row, (tuple, list, dict)) and not row):
        items = zip(names if names else ["_1"], [None])
    else:
        if isinstance(row, dict):
            items = row.items()
        elif isinstance(row, (tuple, list)):
            row_fields = getattr(row, "_fields", None)
            if row_fields:  # Row or namedtuple
                items = zip(row_fields, row)
            else:
                if names is None:
                    names = [f"_{i}" for i in range(1, len(row) + 1)]
                elif len(names) < len(row):
                    names.extend(f"_{i}" for i in range(len(names) + 1, len(row) + 1))
                items = zip(names, row)
        elif isinstance(row, VALID_PYTHON_TYPES_FOR_LITERAL_VALUE):
            items = zip(names if names else ["_1"], [row])
        else:
            raise TypeError("Can not infer schema for type: %s" % type(row))

    fields = []
    for k, v in items:
        try:
            fields.append(StructField(k, infer_type(v), v is None))
        except TypeError as e:
            raise TypeError(f"Unable to infer the type of the field {k}.") from e
    return StructType(fields)


def merge_type(a: DataType, b: DataType, name: Optional[str] = None) -> DataType:
    # null type
    if isinstance(a, NullType):
        return b
    elif isinstance(b, NullType):
        return a
    elif type(a) is not type(b):
        err_msg = f"Cannot merge type {type(a)} and {type(b)}"
        if name:
            err_msg = f"{name}: {err_msg}"
        raise TypeError(err_msg)

    # same type
    if isinstance(a, StructType):
        name_to_datatype_b = {f.name: f.datatype for f in b.fields}
        name_to_nullable_b = {f.name: f.nullable for f in b.fields}
        fields = [
            StructField(
                f.name,
                merge_type(
                    f.datatype,
                    name_to_datatype_b.get(f.name, NullType()),
                    name=f"field {f.name} in {name}" if name else f"field {f.name}",
                ),
                f.nullable or name_to_nullable_b.get(f.name, True),
            )
            for f in a.fields
        ]
        names = {f.name for f in fields}
        for n in name_to_datatype_b:
            if n not in names:
                fields.append(StructField(n, name_to_datatype_b[n], True))
        return StructType(fields)

    elif isinstance(a, ArrayType):
        return ArrayType(
            merge_type(
                a.element_type, b.element_type, name="element in array %s" % name
            )
        )

    elif isinstance(a, MapType):
        return MapType(
            merge_type(a.key_type, b.key_type, name="key of map %s" % name),
            merge_type(a.value_type, b.value_type, name="value of map %s" % name),
        )
    else:
        return a


# Default values of UDF arguments are statically reconstructed into strings from
# the source file passed to ``register_from_file``. ``safe_eval_default_value``
# below evaluates such a string by walking its AST and computing the result
# directly, instead of using a bare ``eval`` (which would evaluate arbitrary
# expressions rather than just the documented default-value forms).
#
# A UDF argument value can only be one of the documented SQL<->Python types (see
# https://docs.snowflake.com/en/developer-guide/udf-stored-procedure-data-type-mapping
# #sql-python-data-type-mappings): int, float, bool, str, list, dict plus
# decimal.Decimal, datetime.date/time/datetime and bytes/bytearray. The collections
# below permit those values written either as literals (handled directly by
# ``evaluate``) or via their constructors (e.g. ``int('5')``, ``decimal.Decimal(...)``,
# ``datetime.date(...)``); anything else raises ``TypeError`` instead of being
# evaluated.
#
# Everything the evaluator supports is derived from these two collections:
#
# 1. ``_SAFE_BUILTINS`` -- builtin value constructors. Their literal forms are
#    handled directly by ``evaluate``; listing them here also allows the explicit
#    spelling (``int('5')``, ``list((1, 2))``).
# 2. ``_SAFE_TYPES`` -- the documented non-literal default types. They are
#    constructible (``datetime.date(...)``) and expose only pure date/decimal
#    helpers, so their methods may be called too (``datetime.datetime.now()``,
#    ``decimal.Decimal('1').sqrt()``) and instances of them may be referenced
#    (``datetime.timezone.utc``).
#
# ``pandas``/``numpy``/other modules are intentionally absent: they are not part of
# the documented default-value type mapping.
_SAFE_BUILTINS = (int, float, bool, str, bytes, bytearray, tuple, list, dict)
_SAFE_TYPES = (
    decimal.Decimal,
    datetime.date,
    datetime.datetime,
    datetime.time,
    datetime.timezone,
    datetime.timedelta,
)
# Root identifiers ``resolve`` may start from: the ``datetime``/``decimal`` modules
# and the builtin constructors. Everything else is reached via attribute access.
_SAFE_DEFAULT_VALUE_NAMES: Dict[str, Any] = {
    "datetime": datetime,
    "decimal": decimal,
    **{builtin.__name__: builtin for builtin in _SAFE_BUILTINS},
}


def safe_eval_default_value(value: str) -> Any:
    """Safely evaluate a UDF default-value expression reconstructed from source.

    Only literals, containers, the builtin value constructors (``int``, ``str``,
    ``list``, ...), the documented non-literal constructors (``decimal``/
    ``datetime`` types and ``bytes``/``bytearray``) and non-dunder methods of those
    ``datetime``/``decimal`` types (e.g. ``datetime.datetime.now()``,
    ``decimal.Decimal('1').sqrt()``) are permitted. Any other expression raises
    ``TypeError`` instead of being evaluated.
    """

    def resolve(node: ast.expr) -> Any:
        # Best-effort value of a reference/expression, or ``None`` if it is not
        # reachable from the safe namespace. A ``name`` is looked up in the safe
        # namespace; ``base.attr`` reads a (non-dunder) attribute of the resolved
        # base; anything else (e.g. a nested call receiver) is evaluated.
        if isinstance(node, ast.Name):
            return _SAFE_DEFAULT_VALUE_NAMES.get(node.id)
        if isinstance(node, ast.Attribute):
            if node.attr.startswith("_"):
                return None
            base = resolve(node.value)
            return None if base is None else getattr(base, node.attr, None)
        return evaluate(node)

    def evaluate(node: ast.expr) -> Any:
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, ast.List):
            return [evaluate(elt) for elt in node.elts]
        if isinstance(node, ast.Tuple):
            return tuple(evaluate(elt) for elt in node.elts)
        if isinstance(node, ast.Set):
            return {evaluate(elt) for elt in node.elts}
        if isinstance(node, ast.Dict):
            return {evaluate(k): evaluate(v) for k, v in zip(node.keys, node.values)}
        if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.UAdd, ast.USub)):
            operand = evaluate(node.operand)
            return +operand if isinstance(node.op, ast.UAdd) else -operand
        if isinstance(node, ast.Call):
            args = [evaluate(arg) for arg in node.args]
            kwargs = {kw.arg: evaluate(kw.value) for kw in node.keywords}
            # A constructor, e.g. ``int('5')`` or ``datetime.date(...)``.
            func = resolve(node.func)
            if func in _SAFE_BUILTINS or func in _SAFE_TYPES:
                return func(*args, **kwargs)
            # A non-dunder method on a supported datetime/decimal class or instance,
            # e.g. ``datetime.datetime.now()`` or ``decimal.Decimal('1').sqrt()``.
            if isinstance(node.func, ast.Attribute) and not node.func.attr.startswith(
                "_"
            ):
                receiver = resolve(node.func.value)
                if receiver in _SAFE_TYPES or isinstance(receiver, _SAFE_TYPES):
                    return getattr(receiver, node.func.attr)(*args, **kwargs)
            raise TypeError(f"disallowed call in default value: {value!r}")
        if isinstance(node, (ast.Name, ast.Attribute)):
            # A bare reference is only allowed if it is an instance of a supported
            # type, e.g. ``datetime.timezone.utc`` or ``datetime.date.max``.
            obj = resolve(node)
            if isinstance(obj, _SAFE_TYPES):
                return obj
            raise TypeError(f"disallowed reference in default value: {value!r}")
        raise TypeError(f"invalid default value: {value!r}")

    try:
        tree = ast.parse(value, mode="eval")
    except (ValueError, SyntaxError, RecursionError) as e:
        raise TypeError(f"invalid default value: {value!r}") from e
    return evaluate(tree.body)


def python_value_str_to_object(value, tp: Optional[DataType]) -> Any:
    if tp is None:
        return None

    if isinstance(tp, StringType):
        return value

    if isinstance(
        tp,
        (
            _IntegralType,
            _FractionalType,
            BooleanType,
            BinaryType,
            TimeType,
            DateType,
            TimestampType,
        ),
    ):
        return safe_eval_default_value(value)

    if isinstance(tp, ArrayType):
        curr_list = safe_eval_default_value(value)
        if curr_list is None:
            return None
        element_tp = tp.element_type or StringType()
        return [python_value_str_to_object(val, element_tp) for val in curr_list]

    if isinstance(tp, MapType):
        curr_dict: dict = safe_eval_default_value(value)
        if curr_dict is None:
            return None
        key_tp = tp.key_type or StringType()
        val_tp = tp.value_type or StringType()
        return {
            python_value_str_to_object(k, key_tp): python_value_str_to_object(v, val_tp)
            for k, v in curr_dict.items()
        }

    if isinstance(
        tp,
        (
            GeometryType,
            GeographyType,
            VariantType,
            FileType,
            YearMonthIntervalType,
            DayTimeIntervalType,
        ),
    ):
        if value.strip() == "None":
            return None
        return value

    raise TypeError(
        f"Unsupported data type: {tp}, value {value} by python_value_str_to_object()"
    )


def python_type_str_to_object(
    tp_str: str, is_return_type_for_sproc: bool = False
) -> Type:
    # handle several special cases, which we want to support currently
    if tp_str == "Decimal":
        return decimal.Decimal
    elif tp_str == "date":
        return datetime.date
    elif tp_str == "time":
        return datetime.time
    elif tp_str == "datetime":
        return datetime.datetime
    elif tp_str == "timedelta":
        return datetime.timedelta
    elif tp_str == "YearMonthInterval":
        return YearMonthInterval
    # This check is to handle special case when stored procs are registered using
    # register_from_file where type hints are read as strings and we don't know if
    # the DataFrame is a snowflake.snowpark.DataFrame or not. Here, the assumption
    # is that when stored procedures are involved, the return type cannot be a
    # pandas.DataFrame, so we return snowpark DataFrame.
    elif tp_str == "DataFrame" and is_return_type_for_sproc:
        return snowflake.snowpark.DataFrame
    elif tp_str in ["Series", "pd.Series"] and installed_pandas:
        return pandas.Series
    elif tp_str in ["DataFrame", "pd.DataFrame"] and installed_pandas:
        return pandas.DataFrame
    else:
        # PandasSeries and PandasDataFrame are only defined on access, so they are not module globals.
        lazy_names = {}
        if installed_pandas:
            for name in ("PandasSeries", "PandasDataFrame"):
                if name in tp_str:
                    lazy_names[name] = getattr(snowflake.snowpark.types, name)
        return eval(tp_str, globals(), lazy_names)


def python_type_to_snow_type(
    tp: Union[str, Type], is_return_type_of_sproc: bool = False
) -> Tuple[DataType, bool]:
    """Converts a Python type or a Python type string to a Snowpark type.
    Returns a Snowpark type and whether it's nullable.
    """
    from snowflake.snowpark.dataframe import DataFrame

    # convert a type string to a type object
    if isinstance(tp, str):
        tp = python_type_str_to_object(tp, is_return_type_of_sproc)

    if tp is decimal.Decimal:
        return DecimalType(38, 18), False
    elif tp is datetime.timedelta:
        return DayTimeIntervalType(), False
    elif tp in PYTHON_TO_SNOW_TYPE_MAPPINGS or (
        _add_lazy_type_mappings() and tp in PYTHON_TO_SNOW_TYPE_MAPPINGS
    ):
        return PYTHON_TO_SNOW_TYPE_MAPPINGS[tp](), False

    tp_origin = get_origin(tp)
    tp_args = get_args(tp)

    # only typing.Optional[X], i.e., typing.Union[X, None] is accepted
    if (
        tp_origin
        and tp_origin == Union
        and tp_args
        and len(tp_args) == 2
        and tp_args[1] == NoneType
    ):
        return python_type_to_snow_type(tp_args[0], is_return_type_of_sproc)[0], True

    # typing.List, typing.Tuple, list, tuple
    list_tps = [list, tuple, List, Tuple]
    if tp in list_tps or (tp_origin and tp_origin in list_tps):
        element_type = (
            python_type_to_snow_type(tp_args[0], is_return_type_of_sproc)[0]
            if tp_args
            else None
        )
        return ArrayType(element_type), False

    # typing.Dict, dict
    dict_tps = [dict, Dict]
    if tp in dict_tps or (tp_origin and tp_origin in dict_tps):
        key_type = (
            python_type_to_snow_type(tp_args[0], is_return_type_of_sproc)[0]
            if tp_args
            else None
        )
        value_type = (
            python_type_to_snow_type(tp_args[1], is_return_type_of_sproc)[0]
            if tp_args
            else None
        )
        if (
            key_type is None or value_type is None
        ) and context._should_use_structured_type_semantics():
            return StructType(), False
        return MapType(key_type, value_type), False

    if installed_pandas and "pandas" in sys.modules:
        # A pandas type hint implies pandas is already imported.
        pandas_series_tps = [snowflake.snowpark.types.PandasSeries, pandas.Series]
        if tp in pandas_series_tps or (tp_origin and tp_origin in pandas_series_tps):
            return (
                PandasSeriesType(
                    python_type_to_snow_type(tp_args[0], is_return_type_of_sproc)[0]
                    if tp_args
                    else None
                ),
                False,
            )

        pandas_dataframe_tps = [
            snowflake.snowpark.types.PandasDataFrame,
            pandas.DataFrame,
        ]
        if tp in pandas_dataframe_tps or (
            tp_origin and tp_origin in pandas_dataframe_tps
        ):
            return (
                PandasDataFrameType(
                    [
                        python_type_to_snow_type(tp_arg, is_return_type_of_sproc)[0]
                        for tp_arg in tp_args
                    ]
                    if tp_args
                    else ()
                ),
                False,
            )

    if tp == DataFrame:
        return StructType(), False

    if tp == Variant:
        return VariantType(), False

    if tp == Geography:
        return GeographyType(), False

    if tp == Geometry:
        return GeometryType(), False

    if tp == File:
        return FileType(), False

    if tp == YearMonthInterval:
        return YearMonthIntervalType(), False

    if tp == DayTimeInterval:
        return DayTimeIntervalType(), False

    if tp == Timestamp or tp_origin == Timestamp:
        if not tp_args:
            timezone = TimestampTimeZone.DEFAULT
        elif tp_args[0] == NTZ:
            timezone = TimestampTimeZone.NTZ
        elif tp_args[0] == LTZ:
            timezone = TimestampTimeZone.LTZ
        elif tp_args[0] == TZ:
            timezone = TimestampTimeZone.TZ
        else:
            raise TypeError(
                f"Only Timestamp, Timestamp[NTZ], Timestamp[LTZ] and Timestamp[TZ] are allowed, but got {tp}"
            )
        return TimestampType(timezone), False

    raise TypeError(f"invalid type {tp}")


def snow_type_to_dtype_str(snow_type: DataType) -> str:
    if isinstance(
        snow_type,
        (
            BinaryType,
            BooleanType,
            FloatType,
            DoubleType,
            DecFloatType,
            DateType,
            TimestampType,
            TimeType,
            YearMonthIntervalType,
            DayTimeIntervalType,
            GeographyType,
            GeometryType,
            VariantType,
            FileType,
        ),
    ):
        return snow_type.__class__.__name__[:-4].lower()
    if isinstance(snow_type, StringType):
        if snow_type.length:
            return f"string({snow_type.length})"
        return "string"
    if isinstance(snow_type, ByteType):
        return "tinyint"
    if isinstance(snow_type, ShortType):
        return "smallint"
    if isinstance(snow_type, IntegerType):
        return "int"
    if isinstance(snow_type, LongType):
        return "bigint"
    if isinstance(snow_type, ArrayType):
        return f"array<{snow_type_to_dtype_str(snow_type.element_type)}>"
    if isinstance(snow_type, DecimalType):
        return f"decimal({snow_type.precision},{snow_type.scale})"
    if isinstance(snow_type, MapType):
        return f"map<{snow_type_to_dtype_str(snow_type.key_type)},{snow_type_to_dtype_str(snow_type.value_type)}>"
    if isinstance(snow_type, StructType):
        return f"struct<{','.join([snow_type_to_dtype_str(field.datatype) for field in snow_type.fields])}>"
    if isinstance(snow_type, VectorType):
        return f"vector<{snow_type.element_type},{snow_type.dimension}>"

    raise TypeError(f"invalid DataType {snow_type}")


def retrieve_func_defaults_from_source(
    file_path: str,
    func_name: str,
    class_name: Optional[str] = None,
    _source: Optional[str] = None,
) -> Optional[List[Optional[str]]]:
    """
    Retrieve default values assigned to optional arguments of a function from a
    source file, or a source string (test only).

    Returns list of str(default value) if the function is found, None otherwise.
    """

    def parse_default_value(
        value: ast.expr, enquote_string: bool = False
    ) -> Optional[str]:
        # recursively parse the default value if it is tuple or list
        if isinstance(value, (ast.Tuple, ast.List)):
            return f"{[parse_default_value(e) for e in value.elts]}"
        # recursively parse the default keys and values if it is dict
        if isinstance(value, ast.Dict):
            key_val_tuples = [
                (parse_default_value(k), parse_default_value(v))
                for k, v in zip(value.keys, value.values)
            ]
            return f"{dict(key_val_tuples)}"
        # recursively parse the default value.value and extract value.attr
        if isinstance(value, ast.Attribute):
            return f"{parse_default_value(value.value)}.{value.attr}"
        # recursively parse value.value and extract value.arg
        if isinstance(value, ast.keyword):
            return f"{value.arg}={parse_default_value(value.value)}"
        # extract constant value
        if isinstance(value, ast.Constant):
            if isinstance(value.value, str) and enquote_string:
                return f"'{value.value}'"
            if value.value is None:
                return None
            return f"{value.value}"
        # extract value.id from Name
        if isinstance(value, ast.Name):
            return value.id
        # recursively parse value.func and extract value.args and value.keywords
        if isinstance(value, ast.Call):
            parsed_args = ", ".join(
                parse_default_value(arg, True) for arg in value.args
            )
            parsed_kwargs = ", ".join(
                parse_default_value(kw, True) for kw in value.keywords
            )
            combined_parsed_input = (
                f"{parsed_args}, {parsed_kwargs}"
                if parsed_args and parsed_kwargs
                else parsed_args or parsed_kwargs
            )
            return f"{parse_default_value(value.func)}({combined_parsed_input})"
        raise TypeError(f"invalid default value: {value}")

    class FuncNodeVisitor(ast.NodeVisitor):
        default_values = []
        func_exist = False

        def visit_FunctionDef(self, node):
            if node.name == func_name:
                for value in node.args.defaults:
                    self.default_values.append(parse_default_value(value))
                self.func_exist = True

    if not _source:
        with open(file_path) as f:
            _source = f.read()

    if class_name:

        class ClassNodeVisitor(ast.NodeVisitor):
            class_node = None

            def visit_ClassDef(self, node):
                if node.name == class_name:
                    self.class_node = node

        class_visitor = ClassNodeVisitor()
        class_visitor.visit(ast.parse(_source))
        if class_visitor.class_node is None:
            return None
        to_visit_node_for_func = class_visitor.class_node
    else:
        to_visit_node_for_func = ast.parse(_source)

    visitor = FuncNodeVisitor()
    visitor.visit(to_visit_node_for_func)
    if not visitor.func_exist:
        return None
    return visitor.default_values


def retrieve_func_type_hints_from_source(
    file_path: str,
    func_name: str,
    class_name: Optional[str] = None,
    _source: Optional[str] = None,
) -> Optional[Dict[str, str]]:
    """
    Retrieve type hints of a function from a source file, or a source string (test only).
    Returns None if the function is not found.
    """

    def parse_arg_annotation(annotation: ast.expr) -> str:
        if isinstance(annotation, (ast.Tuple, ast.List)):
            return ", ".join([parse_arg_annotation(e) for e in annotation.elts])
        if isinstance(annotation, ast.Attribute):
            return f"{parse_arg_annotation(annotation.value)}.{annotation.attr}"
        if isinstance(annotation, ast.Subscript):
            return f"{parse_arg_annotation(annotation.value)}[{parse_arg_annotation(annotation.slice)}]"
        if isinstance(annotation, ast.Index):
            return parse_arg_annotation(annotation.value)
        if isinstance(annotation, ast.Constant) and annotation.value is None:
            return "NoneType"
        if isinstance(annotation, ast.Name):
            return annotation.id
        raise TypeError(f"invalid type annotation: {annotation}")

    class FuncNodeVisitor(ast.NodeVisitor):
        type_hints = {}
        func_exist = False

        def visit_FunctionDef(self, node):
            if node.name == func_name:
                for arg in node.args.args:
                    if arg.annotation:
                        self.type_hints[arg.arg] = parse_arg_annotation(arg.annotation)
                if node.returns:
                    self.type_hints["return"] = parse_arg_annotation(node.returns)
                self.func_exist = True

    if not _source:
        with open(file_path) as f:
            _source = f.read()

    if class_name:

        class ClassNodeVisitor(ast.NodeVisitor):
            class_node = None

            def visit_ClassDef(self, node):
                if node.name == class_name:
                    self.class_node = node

        class_visitor = ClassNodeVisitor()
        class_visitor.visit(ast.parse(_source))
        if class_visitor.class_node is None:
            return None
        to_visit_node_for_func = class_visitor.class_node
    else:
        to_visit_node_for_func = ast.parse(_source)

    visitor = FuncNodeVisitor()
    visitor.visit(to_visit_node_for_func)
    if not visitor.func_exist:
        return None
    return visitor.type_hints


def retrieve_func_arg_names_from_source(
    file_path: str,
    func_name: str,
    class_name: Optional[str] = None,
    _source: Optional[str] = None,
) -> Optional[List[str]]:
    """
    Retrieve argument names of a function from a source file, or a source string (test only).
    Returns None if the function is not found.
    """

    class FuncNodeVisitor(ast.NodeVisitor):
        arg_names: List[str] = []
        func_exist = False

        def visit_FunctionDef(self, node):
            if node.name == func_name:
                self.arg_names = [arg.arg for arg in node.args.args]
                self.func_exist = True

    if not _source:
        with open(file_path) as f:
            _source = f.read()

    if class_name:

        class ClassNodeVisitor(ast.NodeVisitor):
            class_node = None

            def visit_ClassDef(self, node):
                if node.name == class_name:
                    self.class_node = node

        class_visitor = ClassNodeVisitor()
        class_visitor.visit(ast.parse(_source))
        if class_visitor.class_node is None:
            return None
        to_visit_node_for_func = class_visitor.class_node
    else:
        to_visit_node_for_func = ast.parse(_source)

    visitor = FuncNodeVisitor()
    visitor.visit(to_visit_node_for_func)
    if not visitor.func_exist:
        return None
    return visitor.arg_names


# Get a mapping from type string to type object, for cast() function
def get_data_type_string_object_mappings(
    to_fill_dict: Dict[str, Type[DataType]],
    data_type: Optional[Type[DataType]] = None,
) -> None:
    if data_type is None:
        get_data_type_string_object_mappings(to_fill_dict, DataType)
        return
    for child in data_type.__subclasses__():
        if not child.__name__.startswith("_") and child is not DecimalType:
            to_fill_dict[child.__name__[:-4].lower()] = child
        get_data_type_string_object_mappings(to_fill_dict, child)


DATA_TYPE_STRING_OBJECT_MAPPINGS = {}
get_data_type_string_object_mappings(DATA_TYPE_STRING_OBJECT_MAPPINGS)
# Add additional mappings to match snowflake db data types
DATA_TYPE_STRING_OBJECT_MAPPINGS["int"] = IntegerType
DATA_TYPE_STRING_OBJECT_MAPPINGS["smallint"] = ShortType
DATA_TYPE_STRING_OBJECT_MAPPINGS["byteint"] = ByteType
DATA_TYPE_STRING_OBJECT_MAPPINGS["tinyint"] = ByteType
DATA_TYPE_STRING_OBJECT_MAPPINGS["float4"] = FloatType
DATA_TYPE_STRING_OBJECT_MAPPINGS["float8"] = DoubleType
DATA_TYPE_STRING_OBJECT_MAPPINGS["real"] = DoubleType
DATA_TYPE_STRING_OBJECT_MAPPINGS["bigint"] = LongType
DATA_TYPE_STRING_OBJECT_MAPPINGS["number"] = DecimalType
DATA_TYPE_STRING_OBJECT_MAPPINGS["numeric"] = DecimalType
DATA_TYPE_STRING_OBJECT_MAPPINGS["decimal"] = DecimalType
DATA_TYPE_STRING_OBJECT_MAPPINGS["dec"] = DecimalType
DATA_TYPE_STRING_OBJECT_MAPPINGS["object"] = MapType
DATA_TYPE_STRING_OBJECT_MAPPINGS["array"] = ArrayType
DATA_TYPE_STRING_OBJECT_MAPPINGS["timestamp_ntz"] = functools.partial(
    TimestampType, timezone=TimestampTimeZone.NTZ
)
DATA_TYPE_STRING_OBJECT_MAPPINGS["timestamp_tz"] = functools.partial(
    TimestampType, timezone=TimestampTimeZone.TZ
)
DATA_TYPE_STRING_OBJECT_MAPPINGS["timestamp_ltz"] = functools.partial(
    TimestampType, timezone=TimestampTimeZone.LTZ
)
DATA_TYPE_STRING_OBJECT_MAPPINGS["interval_year_to_month"] = YearMonthIntervalType
DATA_TYPE_STRING_OBJECT_MAPPINGS["intervalyeartomonth"] = YearMonthIntervalType
DATA_TYPE_STRING_OBJECT_MAPPINGS["interval_year_month"] = YearMonthIntervalType
DATA_TYPE_STRING_OBJECT_MAPPINGS["interval_day_to_second"] = DayTimeIntervalType
DATA_TYPE_STRING_OBJECT_MAPPINGS["intervaldaytosecond"] = DayTimeIntervalType
DATA_TYPE_STRING_OBJECT_MAPPINGS["interval_day_time"] = DayTimeIntervalType
DATA_TYPE_STRING_OBJECT_MAPPINGS["str"] = StringType
DATA_TYPE_STRING_OBJECT_MAPPINGS["varchar"] = StringType
# CHAR and CHARACTER without a length are CHAR(1) in Snowflake
DATA_TYPE_STRING_OBJECT_MAPPINGS["char"] = functools.partial(StringType, 1)
DATA_TYPE_STRING_OBJECT_MAPPINGS["character"] = functools.partial(StringType, 1)


DECIMAL_RE = re.compile(
    r"(?i)^\s*(numeric|number|decimal|dec)\s*\(\s*(\s*)(\d*)\s*,\s*(\d*)\s*\)\s*$"
)
# support type string format like "  decimal  (  2  ,  1  )  "

STRING_RE = re.compile(
    r"(?i)^\s*(varchar|string|text|char|character)\s*\(\s*(\d*)\s*\)\s*$"
)
# support type string format like "  string  (  23  )  "

ARRAY_RE = re.compile(r"(?i)^\s*array\s*<")
# support type string format like starting with "array<..."

MAP_RE = re.compile(r"(?i)^\s*map\s*<")
# support type string format like starting with "map<..."

STRUCT_RE = re.compile(r"(?i)^\s*struct\s*<")
# support type string format like starting with "struct<..."

_NOT_NULL_PATTERN = re.compile(r"^(?P<base>.*?)\s+not\s+null\s*$", re.IGNORECASE)

# a trailing column comment like "COMMENT 'the id'", where a quote is escaped by
# doubling it or by a backslash
_COMMENT_PATTERN = re.compile(
    r"^(?P<base>.*?)(?:\s+|(?<=[)>]))comment\s*'(?:[^'\\]|\\.|'')*'\s*$",
    re.IGNORECASE | re.DOTALL,
)


def get_number_precision_scale(type_str: str) -> Optional[Tuple[int, int]]:
    decimal_matches = DECIMAL_RE.match(type_str)
    if decimal_matches:
        return int(decimal_matches.group(3)), int(decimal_matches.group(4))


def get_string_length(type_str: str) -> Optional[int]:
    string_matches = STRING_RE.match(type_str)
    if string_matches:
        return int(string_matches.group(2))


def extract_bracket_content(type_str: str, keyword: str) -> str:
    """
    Given a string that starts with e.g. "array<", returns the content inside the top-level <...>.
    e.g., "array<int>" => "int". It also parses the nested array like "array<array<...>>".
    Raises ValueError on mismatched or missing bracket.
    """
    type_str = type_str.strip()
    prefix_pattern = rf"(?i)^\s*{keyword}\s*<"
    match = re.match(prefix_pattern, type_str)
    if not match:
        raise ValueError(
            f"'{type_str}' does not match expected '{keyword}<...>' syntax."
        )

    start_index = match.end() - 1  # position at '<'
    bracket_depth = 0
    inside_chars: List[str] = []
    i = start_index
    while i < len(type_str):
        c = type_str[i]
        if c == "'" and _follows_comment_keyword(type_str, i):
            # copy the string literal of a column comment, which may contain brackets
            end = _scan_quoted_string_literal(type_str, i)
            inside_chars.append(type_str[i:end])
            i = end
            continue
        if c == "<":
            bracket_depth += 1
            # we don't store the opening bracket in 'inside_chars'
            # if bracket_depth was 0 -> 1, to skip the outer bracket
            if bracket_depth > 1:
                inside_chars.append(c)
        elif c == ">":
            bracket_depth -= 1
            if bracket_depth < 0:
                raise ValueError(f"Mismatched '>' in '{type_str}'")
            if bracket_depth == 0:
                if i != len(type_str) - 1:
                    raise ValueError(
                        f"Unexpected characters after closing '>' in '{type_str}'"
                    )
                # done
                return "".join(inside_chars).strip()
            inside_chars.append(c)
        else:
            inside_chars.append(c)
        i += 1

    raise ValueError(f"Missing closing '>' in '{type_str}'.")


def extract_nullable_keyword(type_str: str) -> Tuple[str, bool]:
    """
    Checks if `type_str` ends with something like 'NOT NULL' (ignoring
    case and allowing arbitrary space between NOT and NULL). If found,
    return the type substring minus that part, along with nullable=False.
    Otherwise, return (type_str, True). A column comment, COMMENT '...', is removed
    too, before or after NOT NULL.
    """
    trimmed = type_str.strip()
    nullable = True
    has_comment = False
    while True:
        comment_match = None if has_comment else _COMMENT_PATTERN.match(trimmed)
        if comment_match:
            trimmed = comment_match.group("base").strip()
            has_comment = True
            continue
        match = _NOT_NULL_PATTERN.match(trimmed) if nullable else None
        if match:
            # Group 'base' is everything before 'not null'
            trimmed = match.group("base").strip()
            nullable = False
            continue
        # By default, the field is nullable
        return trimmed, nullable


def find_top_level_colon(field_def: str) -> int:
    """
    Returns the index of the first top-level colon in 'field_def',
    or -1 if there is no top-level colon. A colon is considered top-level
    if it is not enclosed in <...>, (...), or "...".

    Example:
      'a struct<i: integer>'  => returns -1 (colon is nested).
      'x: struct<i: integer>' => returns index of the colon after 'x'.
      '"px:name": string'     => returns index of the colon after the closing '"'.
    """
    bracket_depth = 0
    in_quotes = False
    i = 0
    while i < len(field_def):
        ch = field_def[i]
        if ch == '"':
            in_quotes = not in_quotes
        elif in_quotes:
            pass
        elif ch == "'" and _follows_comment_keyword(field_def, i):
            # skip the string literal of a column comment
            i = _scan_quoted_string_literal(field_def, i)
            continue
        elif ch in ("<", "("):
            bracket_depth += 1
        elif ch in (">", ")"):
            bracket_depth -= 1
        elif ch == ":" and bracket_depth == 0:
            return i
        i += 1
    return -1


def parse_struct_field_list(fields_str: str) -> Optional[StructType]:
    """
    Parse something like "a: int, b: string, c: array<int>"
    into StructType([StructField('a', IntegerType()), ...]).
    """
    fields = []
    field_defs = split_top_level_comma_fields(fields_str)
    for field_def in field_defs:
        # Find first top-level colon (if any)
        colon_index = find_top_level_colon(field_def)
        if colon_index != -1:
            # We found a top-level colon => split on it
            left = field_def[:colon_index]
            right = field_def[colon_index + 1 :]
        else:
            # No top-level colon => fallback to whitespace-based split, where a name
            # in double quotes can contain whitespace
            if field_def.lstrip().startswith('"'):
                try:
                    left, right = _split_object_field(field_def)
                except ValueError:
                    raise ValueError(
                        f"Cannot parse struct field definition: '{field_def}'"
                    )
            else:
                parts = field_def.split(None, 1)
                if len(parts) != 2:
                    raise ValueError(
                        f"Cannot parse struct field definition: '{field_def}'"
                    )
                left, right = parts[0], parts[1]

        field_name = left.strip()
        type_part = right.strip()
        if not field_name:
            raise ValueError(f"Struct field missing name in '{field_def}'")

        # 1) Check for trailing "NOT NULL" => sets nullable=False
        base_type_str, nullable = extract_nullable_keyword(type_part)
        # 2) Parse the base type
        try:
            field_type = type_string_to_type_object(base_type_str)
        except ValueError as ex:
            # Spark supports both `x: int` and `x int`. In our original implementation, we don't support x int,
            # and will raise this error. However, handling space is tricky because we need to handle something like
            # decimal(10, 2) containing space too, as a valid schema string (without a column name).
            # Therefore, if this error is raised, we just catch it and return None, then in next step,
            # we can process it again as a structured schema string (x int).
            if "is not a supported type" in str(ex):
                return None
            raise ex
        fields.append(StructField(field_name, field_type, nullable=nullable))

    return StructType(fields)


def split_top_level_comma_fields(s: str) -> List[str]:
    """
    Splits 's' by commas not enclosed in matching brackets or inside quoted
    identifiers.

    Example: "int, array<long>, decimal(10,2)" => ["int", "array<long>", "decimal(10,2)"].

    Quoted-identifier-aware: ``,`` ``(`` ``)`` ``<`` ``>`` characters that
    appear inside a ``"..."`` quoted span (e.g. an OBJECT field name like
    ``"a, b"`` or ``"x<y>z"``) are skipped over and do not affect the
    bracket counter or split positions. Snowflake uses ``""`` as the only
    in-band escape inside a quoted identifier.
    """
    parts = []
    bracket_depth = 0
    start_idx = 0
    i = 0
    while i < len(s):
        c = s[i]
        if c == '"':
            i = _scan_quoted_identifier(s, i)
            continue
        if c == "'" and _follows_comment_keyword(s, i):
            i = _scan_quoted_string_literal(s, i)
            continue
        if c in ("<", "("):
            bracket_depth += 1
        elif c in (">", ")"):
            bracket_depth -= 1
            if bracket_depth < 0:
                raise ValueError(f"Mismatched bracket in '{s}'.")
        elif c == "," and bracket_depth == 0:
            parts.append(s[start_idx:i].strip())
            start_idx = i + 1
        i += 1
    parts.append(s[start_idx:].strip())
    return parts


def is_likely_struct(s: str) -> bool:
    """
    Return True if there's a top-level colon, comma, or space.
    e.g. "arr array<integer>" => top-level space => struct
         "arr: array<int>" => colon => struct
         "a: int, b: string" => comma => struct
    """
    bracket_depth = 0
    top_level_space_found = False
    i = 0
    while i < len(s):
        ch = s[i]
        if ch == "'" and _follows_comment_keyword(s, i):
            i = _scan_quoted_string_literal(s, i)
            continue
        i += 1
        if ch in ("<", "("):
            bracket_depth += 1
        elif ch in (">", ")"):
            bracket_depth -= 1
        elif bracket_depth == 0:
            if ch in [":", ","]:
                return True
            elif ch == " ":
                top_level_space_found = True

    return top_level_space_found


# ---------------------------------------------------------------------------
# Structured-type INFER_SCHEMA parser
#
# These helpers parse Snowflake type strings as returned by the server's
# INFER_SCHEMA function, including the structured forms
# ``OBJECT(field type, ...)``, ``MAP(key, value)``, ``ARRAY(element)`` with
# arbitrary nesting and ``NOT NULL`` annotations.
#
# Used by ``DataFrameReader._infer_schema_for_file_format`` when the session
# flag ``Session._use_structured_type_infer_schema`` is enabled.
# ---------------------------------------------------------------------------

_STRUCTURED_TYPE_KEYWORDS = frozenset({"OBJECT", "MAP", "ARRAY"})

_SF_EXTRA_TYPE_MAPPINGS = {
    "text": StringType,
    "fixed": LongType,
}


def _lookup_simple_type(name: str, original: str) -> DataType:
    """Look up a simple Snowflake type name in the standard and extra mappings.

    ``name`` is the candidate keyword to look up (lower-cased and
    whitespace-stripped before lookup). ``original`` is the caller's full
    type string, used verbatim in the error message so that parenthesized
    inputs like ``"FOO(1)"`` show up correctly when ``"FOO"`` isn't found.

    Raises ``ValueError`` if the name isn't recognized.
    """
    normalized = name.replace(" ", "").lower()
    if normalized in DATA_TYPE_STRING_OBJECT_MAPPINGS:
        return DATA_TYPE_STRING_OBJECT_MAPPINGS[normalized]()
    if normalized in _SF_EXTRA_TYPE_MAPPINGS:
        return _SF_EXTRA_TYPE_MAPPINGS[normalized]()
    raise ValueError(f"'{original}' is not a supported type")


def _scan_quoted_identifier(s: str, start: int) -> int:
    """Return the index just past a quoted identifier that begins at ``s[start] == '"'``.

    Snowflake's identifier grammar (``SFSqlLexer.g`` ``QuotedString`` rule) allows
    any character inside ``"..."`` and uses ``""`` as the only in-band escape for a
    literal ``"``. The canonical inverse is
    ``SqlIdentifierUtils.java::quote()`` which doubles every embedded ``"``
    and nothing else.

    Raises ``ValueError`` if the closing quote is missing.

    Precondition: ``s[start] == '"'``. All current callers guard on this; we
    do not re-check here because asserts are stripped under ``python -O`` and
    promoting to ``raise`` would be overkill for a private helper.
    """
    i = start + 1
    while i < len(s):
        if s[i] == '"':
            if i + 1 < len(s) and s[i + 1] == '"':
                i += 2  # escaped "" inside the name; keep scanning
                continue
            return i + 1  # index just past the closing quote
        i += 1
    raise ValueError(f"Unterminated quoted identifier in: {s!r}")


_COMMENT_KEYWORD_PATTERN = re.compile(r"(?i)(?:^|\s|(?<=[)>]))comment\s*$")


def _follows_comment_keyword(s: str, quote_index: int) -> bool:
    """Whether the quote at ``s[quote_index]`` starts the string literal of a ``COMMENT``, so
    that other apostrophes, like in ``it's INT``, are not treated as quotes."""
    return _COMMENT_KEYWORD_PATTERN.search(s, 0, quote_index) is not None


def _scan_quoted_string_literal(s: str, start: int) -> int:
    """Return the index just past a single-quoted string literal (such as a column
    comment) that begins at ``s[start] == "'"``. A quote is escaped by doubling it or by a
    backslash. An unterminated literal is not skipped, so that a stray quote is ignored.
    """
    i = start + 1
    while i < len(s):
        if s[i] == "\\":
            i += 2
            continue
        if s[i] == "'":
            if i + 1 < len(s) and s[i + 1] == "'":
                i += 2
                continue
            return i + 1
        i += 1
    return start + 1


def _split_object_field(field_def: str) -> Tuple[str, str]:
    """Split a single OBJECT field definition into ``(name_token, remainder)``.

    Quoted-identifier-aware:
      ``foo NUMBER``                  -> (``foo``, ``NUMBER``)
      ``"col with space" NUMBER``     -> (``"col with space"``, ``NUMBER``)
      ``"a, b" NUMBER``               -> (``"a, b"``, ``NUMBER``)

    The returned ``name_token`` still carries any surrounding quotes so the
    caller can decide whether to unquote (via ``_strip_quoted_identifier``)
    while preserving the raw form for diagnostics.
    """
    field_def = field_def.lstrip()
    if not field_def:
        raise ValueError("Empty OBJECT field definition")
    if field_def[0] == '"':
        end = _scan_quoted_identifier(field_def, 0)
        name_token = field_def[:end]
        remainder = field_def[end:].lstrip()
        if not remainder:
            raise ValueError(f"Cannot parse OBJECT field definition: {field_def!r}")
        return name_token, remainder
    parts = field_def.split(None, 1)
    if len(parts) != 2:
        raise ValueError(f"Cannot parse OBJECT field definition: {field_def!r}")
    return parts[0], parts[1]


def _extract_paren_content(type_str: str) -> Optional[Tuple[str, str]]:
    """Extract the base keyword and content inside matching parentheses.

    Returns (base, inner_content) if matching parens are found.
    Returns None if ``type_str`` contains no ``(`` at all (normal for simple
    types like ``VARCHAR`` or ``BOOLEAN``).

    Raises ``ValueError`` if ``type_str`` contains a ``(`` that is never
    closed. Reaching this branch implies a malformed type string from the
    backend (``INFER_SCHEMA``), so we fail loudly rather than silently
    degrade to ``VariantType``.

    Quoted-identifier-aware: ``(`` and ``)`` characters appearing inside a
    ``"..."`` quoted name (``OBJECT("a(b)c" TEXT)``) are skipped over and do
    not affect the depth counter.

    E.g. "OBJECT(city VARCHAR, zip NUMBER(38,0))" -> ("OBJECT", "city VARCHAR, zip NUMBER(38,0)")
    """
    paren_idx = type_str.find("(")
    if paren_idx == -1:
        return None
    base = type_str[:paren_idx].strip()
    depth = 0
    i = paren_idx
    while i < len(type_str):
        c = type_str[i]
        if c == '"':
            i = _scan_quoted_identifier(type_str, i)
            continue
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                return base, type_str[paren_idx + 1 : i]
        i += 1
    raise ValueError(f"Unbalanced parentheses in type string: '{type_str}'")


def _sf_type_to_type_object(type_str: str) -> DataType:
    """Parse a Snowflake SQL type string directly into a Snowpark DataType.

    Handles both simple types and structured types returned by INFER_SCHEMA:
    - Simple: VARCHAR, NUMBER(38,0), BOOLEAN, TIMESTAMP_NTZ, etc.
    - ARRAY(element_type [NOT NULL])
    - MAP(key_type, value_type [NOT NULL])
    - OBJECT(field1 type1, field2 type2 NOT NULL, ...)
    - Nested combinations of the above

    NOT NULL annotations are respected:
    - On ARRAY elements: sets ArrayType.contains_null = False
    - On MAP values: sets MapType.value_contains_null = False
    - On OBJECT fields: sets StructField.nullable = False
    """
    type_str = type_str.strip()
    if not type_str:
        raise ValueError("Empty type string")

    # Strip a trailing top-level NOT NULL if present and discard the bool:
    # top-level column nullability is carried by INFER_SCHEMA row metadata
    # (handled in _infer_schema_for_file_format), not by the type string.
    # Nested NOT NULL (inside ARRAY/MAP/OBJECT) is already consumed by those
    # branches below before they recurse into this function, so the bool is
    # redundant here.
    type_str, _ = extract_nullable_keyword(type_str)

    result = _extract_paren_content(type_str)
    if result is None:
        return _lookup_simple_type(type_str, type_str)

    base, inner = result
    base_upper = base.upper()

    if base_upper == "ARRAY":
        element_str, element_nullable = extract_nullable_keyword(inner)
        element_type = _sf_type_to_type_object(element_str)
        return ArrayType(element_type, structured=True, contains_null=element_nullable)

    if base_upper == "MAP":
        parts = split_top_level_comma_fields(inner)
        if len(parts) != 2:
            raise ValueError(f"Invalid MAP type definition: '{type_str}'")
        key_type = _sf_type_to_type_object(parts[0])
        value_str, value_nullable = extract_nullable_keyword(parts[1])
        value_type = _sf_type_to_type_object(value_str)
        return MapType(
            key_type, value_type, structured=True, value_contains_null=value_nullable
        )

    if base_upper == "OBJECT":
        # OBJECT() with no inner content is valid per the Snowflake grammar:
        # "a structured OBJECT that contains no keys."
        if not inner.strip():
            return StructType([], structured=True)
        fields = split_top_level_comma_fields(inner)
        struct_fields = []
        for field_def in fields:
            field_def = field_def.strip()
            if not field_def:
                # A trailing comma or empty fragment is not valid Snowflake
                # SQL grammar for OBJECT types; raise so backend bugs or
                # malformed input surface loudly.
                raise ValueError(f"Empty field in OBJECT type: '{type_str}'")
            # Quoted-identifier-aware split so OBJECT field names containing
            # spaces, commas, parens, or other non-bare characters survive
            # round-trip through INFER_SCHEMA. The name token is passed to
            # ``StructField`` with its surrounding quotes intact so
            # ``ColumnIdentifier``'s ``ALREADY_QUOTED`` branch preserves
            # mixed-case names verbatim (without quotes the bare-identifier
            # rule would case-fold ``"Foo"`` to ``"FOO"``).
            name_token, type_remainder = _split_object_field(field_def)
            type_part, nullable = extract_nullable_keyword(type_remainder)
            field_type = _sf_type_to_type_object(type_part)
            struct_fields.append(StructField(name_token, field_type, nullable=nullable))
        return StructType(struct_fields, structured=True)

    precision_scale = get_number_precision_scale(type_str)
    if precision_scale:
        return DecimalType(*precision_scale)
    length = get_string_length(type_str)
    if length:
        return StringType(length)

    return _lookup_simple_type(base_upper, type_str)


def _parse_structured_type_str(type_str: str, max_string_size: int) -> DataType:
    """Parse a Snowflake type string from INFER_SCHEMA into a Snowpark DataType.

    For structured types (OBJECT, MAP, ARRAY), uses the recursive parser.
    For simple types, delegates to convert_sf_to_sp_type for precision/scale.
    """
    type_str = type_str.strip()
    if not type_str:
        return VariantType()

    result = _extract_paren_content(type_str)
    base_upper = result[0].upper() if result else type_str.upper()

    if base_upper in _STRUCTURED_TYPE_KEYWORDS:
        if result is not None:
            return _sf_type_to_type_object(type_str)
        # Bare structured keyword (e.g. "OBJECT", "MAP", "ARRAY") without
        # inner type details — older backends may return these.  Return
        # VariantType so column names are preserved and callers (e.g. SAS)
        # can apply their own structured-type discovery.
        return VariantType()

    if result is None:
        return convert_sf_to_sp_type(base_upper, 0, 0, 0, max_string_size)

    inner = result[1]
    parts = inner.split(",")
    try:
        precision = int(parts[0].strip())
        scale = int(parts[1].strip()) if len(parts) > 1 else 0
    except (ValueError, IndexError):
        precision = 0
        scale = 0
    return convert_sf_to_sp_type(base_upper, precision, scale, 0, max_string_size)


def _check_comment_literals_are_single_quoted(type_str: str) -> None:
    """Raises a ValueError for ``COMMENT "..."``. Double quotes are identifiers in type strings."""
    i = 0
    while i < len(type_str):
        c = type_str[i]
        if c == "'" and _follows_comment_keyword(type_str, i):
            i = _scan_quoted_string_literal(type_str, i)
            continue
        if c == '"':
            if _follows_comment_keyword(type_str, i):
                raise ValueError(
                    "COMMENT literals in schema strings must be single-quoted, "
                    f"got: {type_str!r}"
                )
            try:
                i = _scan_quoted_identifier(type_str, i)
            except ValueError:  # reported when the string is parsed
                return
            continue
        i += 1


def type_string_to_type_object(type_str: str) -> DataType:
    type_str = type_str.strip()
    if not type_str:
        raise ValueError("Empty type string")
    _check_comment_literals_are_single_quoted(type_str)

    # First check if this might be a top-level multi-field struct
    #    (e.g. "a: int, b: string") even if not written as "struct<...>"
    if is_likely_struct(type_str):
        result = parse_struct_field_list(type_str)
        if result is not None:
            return result

    # Check for array<...>
    if ARRAY_RE.match(type_str):
        inner = extract_bracket_content(type_str, "array")
        element_type = type_string_to_type_object(inner)
        return ArrayType(element_type)

    # Check for map<key, value>
    if MAP_RE.match(type_str):
        inner = extract_bracket_content(type_str, "map")
        parts = split_top_level_comma_fields(inner)
        if len(parts) != 2:
            raise ValueError(f"Invalid map type definition: '{type_str}'")
        key_type = type_string_to_type_object(parts[0])
        val_type = type_string_to_type_object(parts[1])
        return MapType(key_type, val_type)

    # Check for explicit struct<...>
    if STRUCT_RE.match(type_str):
        inner = extract_bracket_content(type_str, "struct")
        return parse_struct_field_list(inner)

    precision_scale = get_number_precision_scale(type_str)
    if precision_scale:
        return DecimalType(*precision_scale)
    length = get_string_length(type_str)
    if length:
        return StringType(length)
    type_str = type_str.replace(" ", "")
    type_str = type_str.lower()
    try:
        return DATA_TYPE_STRING_OBJECT_MAPPINGS[type_str]()
    except KeyError:
        raise ValueError(f"'{type_str}' is not a supported type")


def most_permissive_type(datatype: DataType) -> DataType:
    """
    Coerces a datatype to the most permissive type that can hold similar data. String types have
    length removed. Numerics are cast to DoubleType. All relevant types will allow nulls.
    """
    if isinstance(datatype, StructType):
        return StructType(
            None
            if datatype.fields is None
            else [
                StructField(
                    field.name,
                    most_permissive_type(field.datatype),
                    True,
                    _is_column=field._is_column,
                )
                for field in datatype.fields
            ],
            structured=datatype.structured,
        )
    elif isinstance(datatype, ArrayType):
        return ArrayType(
            None
            if datatype.element_type is None
            else most_permissive_type(datatype.element_type),
            structured=datatype.structured,
            contains_null=True,
        )
    elif isinstance(datatype, MapType):
        return MapType(
            None
            if datatype.key_type is None
            else most_permissive_type(datatype.key_type),
            None
            if datatype.value_type is None
            else most_permissive_type(datatype.value_type),
            structured=datatype.structured,
            value_contains_null=True,
        )
    elif isinstance(datatype, StringType):
        return StringType()
    elif isinstance(datatype, _NumericType):
        return DoubleType()
    else:
        return copy.deepcopy(datatype)


def format_year_month_interval_for_display(
    cell: str, start_field: int, end_field: int
) -> str:
    """
    Format a YearMonthIntervalType string for display in _show_string_spark().

    Args:
        cell: The string representation of the interval (e.g., "+1-6", "-2-03", "24")
        start_field: Start field constant from YearMonthIntervalType (YEAR=0, MONTH=1)
        end_field: End field constant from YearMonthIntervalType (YEAR=0, MONTH=1)

    Returns:
        Formatted interval string (e.g., "INTERVAL '1-6' YEAR TO MONTH", "INTERVAL '24' MONTH")
    """
    # Handle different input formats
    # Check for compound format (year-month) vs simple number
    has_internal_dash = (cell.startswith("+") or cell.startswith("-")) and "-" in cell[
        1:
    ]

    # Default initialization
    years = "0"
    months = "0"
    is_negative = cell.startswith("-")
    # Remove the sign prefix and parse the remaining part
    remaining = cell[1:]  # Remove the "+" or "-" prefix: "1-6"

    if has_internal_dash:
        # Format like "+1-03" or "-1-03" or "-1-6" (compound year-month)
        if "-" in remaining:
            parts = remaining.split("-", 1)  # Split only on first dash: ["1", "6"]
            years = str(int(parts[0]))
            months = str(int(parts[1]))
    else:
        # Format like "+2" or "-3" — a single number without a year-month dash.
        # When start_field is YEAR the value represents years (connector >=4.3.0
        # omits the "-0" suffix when months=0). Only treat as months when the
        # interval type starts at MONTH.
        if start_field == YearMonthIntervalType.YEAR:
            years = str(int(remaining))
        else:
            months = str(int(remaining))

    # Format based on start/end field
    sign_prefix = "-" if is_negative else ""

    if (
        start_field == YearMonthIntervalType.YEAR
        and end_field == YearMonthIntervalType.MONTH
    ):
        # Full range: YEAR TO MONTH
        return f"INTERVAL '{sign_prefix}{years}-{months}' YEAR TO MONTH"
    elif (
        start_field == YearMonthIntervalType.YEAR
        and end_field == YearMonthIntervalType.YEAR
    ):
        # Years only: YEAR
        return f"INTERVAL '{sign_prefix}{years}' YEAR"
    elif (
        start_field == YearMonthIntervalType.MONTH
        and end_field == YearMonthIntervalType.MONTH
    ):
        # Months only: MONTH - calculate total months
        total_months = int(years) * 12 + int(months)
        return f"INTERVAL '{sign_prefix}{total_months}' MONTH"


def format_day_time_interval_for_display(
    cell: Union[str, datetime.timedelta], start_field: int, end_field: int
) -> str:
    """
    Format a DayTimeIntervalType value for display in _show_string_spark().

    Args:
        cell: Either a datetime.timedelta object or string representation
        start_field: Start field constant from DayTimeIntervalType (DAY=0, HOUR=1, MINUTE=2, SECOND=3)
        end_field: End field constant from DayTimeIntervalType (DAY=0, HOUR=1, MINUTE=2, SECOND=3)

    Returns:
        Formatted interval string (e.g., "INTERVAL '01:30:45' HOUR TO SECOND")
    """
    if isinstance(cell, datetime.timedelta):
        # Heuristic: Use Decimal for extreme values near 64-bit boundary, float for normal values
        total_seconds_approx = cell.total_seconds()

        # Check if we're approaching values where float precision becomes problematic
        # Be conservative: use Decimal for large values to ensure precision
        # This corresponds to roughly 3 million years - normal use cases are well below this
        if (
            abs(total_seconds_approx) > 1e11
        ):  # ~100 gigaseconds, very conservative threshold
            # Use Decimal arithmetic for precise conversion to avoid floating-point precision loss
            total_seconds_value = (
                decimal.Decimal(cell.days) * decimal.Decimal(86400)
                + decimal.Decimal(cell.seconds)
                + decimal.Decimal(cell.microseconds) / decimal.Decimal(1_000_000)
            )
        else:
            # Use fast float path for normal values
            total_seconds_value = cell.total_seconds()

        interval_str = format_day_time_interval(
            total_seconds_value, start_field, end_field
        )
    elif isinstance(cell, str):
        # Raw string that needs to be formatted (e.g., "1 01:01:01.7878")
        interval_str = cell

    field_names = {
        DayTimeIntervalType.DAY: "DAY",
        DayTimeIntervalType.HOUR: "HOUR",
        DayTimeIntervalType.MINUTE: "MINUTE",
        DayTimeIntervalType.SECOND: "SECOND",
    }

    start_name = field_names.get(start_field, "DAY")
    end_name = field_names.get(end_field, "SECOND")

    if start_field == end_field:
        return f"INTERVAL '{interval_str}' {start_name}"
    else:
        return f"INTERVAL '{interval_str}' {start_name} TO {end_name}"


def format_day_time_interval(
    total_seconds_value: Union[float, decimal.Decimal], start_field: int, end_field: int
) -> str:
    """
    Format a DayTimeIntervalType value for display in _show_string_spark().

    Args:
        total_seconds_value: Total seconds as either float or Decimal (can be negative)
        start_field: Start field constant from DayTimeIntervalType (DAY=0, HOUR=1, MINUTE=2, SECOND=3)
        end_field: End field constant from DayTimeIntervalType (DAY=0, HOUR=1, MINUTE=2, SECOND=3)

    Returns:
        Formatted interval string (e.g., "01:30:45", "2 12:30", "05", etc.)
    """
    is_negative = total_seconds_value < 0
    abs_total_seconds = abs(total_seconds_value)

    # Determine if we're working with Decimal for high-precision arithmetic
    use_decimal = isinstance(total_seconds_value, decimal.Decimal)

    days = int(abs_total_seconds) // 86400
    remaining_seconds = abs_total_seconds - (days * 86400)
    hours = int(remaining_seconds) // 3600
    remaining_after_hours = remaining_seconds - (hours * 3600)
    minutes = int(remaining_after_hours) // 60

    # Calculate seconds more precisely to avoid floating-point accumulation errors
    # Use the original total and subtract the calculated day/hour/minute components
    if use_decimal:
        total_non_second_time = (
            decimal.Decimal(days * 86400)
            + decimal.Decimal(hours * 3600)
            + decimal.Decimal(minutes * 60)
        )
    else:
        total_non_second_time = (days * 86400) + (hours * 3600) + (minutes * 60)
    seconds = abs_total_seconds - total_non_second_time

    sign = "-" if is_negative else ""

    def format_with_leading_zero(value: int) -> str:
        """Format integer with leading zero if < 10, otherwise as-is"""
        return f"{value:02d}" if value < 10 else f"{value}"

    def format_seconds_with_precision(
        seconds_value: Union[float, decimal.Decimal]
    ) -> str:
        """Format seconds with full precision, preserving trailing zeros for proper padding"""
        # Unified formatting logic for both Decimal and float types
        if seconds_value == int(seconds_value):
            return f"{int(seconds_value):02d}"
        else:
            # For fractional seconds, ensure proper leading zero padding
            integer_part = int(seconds_value)
            if integer_part < 10:
                # Format with leading zero for the integer part
                formatted = f"{seconds_value:.6f}".rstrip("0")
                if formatted.endswith("."):
                    return f"{integer_part:02d}"
                # Replace the integer part with zero-padded version
                decimal_part = formatted.split(".", 1)[1]
                return f"{integer_part:02d}.{decimal_part}"
            else:
                # For >= 10, use normal formatting
                formatted = f"{seconds_value:.6f}".rstrip("0")
                if formatted.endswith("."):
                    return f"{integer_part}"
                return formatted

    # For single field intervals, extract just that component
    if start_field == end_field:
        if start_field == DayTimeIntervalType.DAY:
            return f"{sign}{days}"
        elif start_field == DayTimeIntervalType.HOUR:
            total_hours = int(abs_total_seconds) // 3600
            return f"{sign}{format_with_leading_zero(total_hours)}"
        elif start_field == DayTimeIntervalType.MINUTE:
            total_minutes = int(abs_total_seconds) // 60
            return f"{sign}{format_with_leading_zero(total_minutes)}"
        elif start_field == DayTimeIntervalType.SECOND:
            # Handle fractional seconds - use total seconds, not just remainder
            if abs_total_seconds == int(abs_total_seconds):
                total_secs_int = int(abs_total_seconds)
                return f"{sign}{format_with_leading_zero(total_secs_int)}"
            else:
                # Use unified formatting that handles both float and Decimal
                return f"{sign}{format_seconds_with_precision(abs_total_seconds)}"

    # For multi-field intervals, format based on start/end fields
    if start_field == DayTimeIntervalType.DAY:
        hours_str = format_with_leading_zero(hours)
        # DAY TO X format: truncate based on end_field
        if end_field == DayTimeIntervalType.HOUR:
            # DAY TO HOUR: "D HH"
            return f"{sign}{days} {hours_str}"
        elif end_field == DayTimeIntervalType.MINUTE:
            # DAY TO MINUTE: "D HH:MM"
            return f"{sign}{days} {hours_str}:{minutes:02d}"
        else:
            # DAY TO SECOND: "D HH:MM:SS"
            if seconds == int(seconds):
                return f"{sign}{days} {hours_str}:{minutes:02d}:{int(seconds):02d}"
            else:
                return f"{sign}{days} {hours_str}:{minutes:02d}:{format_seconds_with_precision(seconds)}"
    elif start_field == DayTimeIntervalType.HOUR:
        # HOUR TO X format: "HH:MM:SS" (no days)
        total_hours = int(abs_total_seconds) // 3600
        remaining_after_hours = abs_total_seconds - (total_hours * 3600)
        mins = int(remaining_after_hours) // 60
        secs = remaining_after_hours - (mins * 60)

        if end_field == DayTimeIntervalType.MINUTE:
            return f"{sign}{format_with_leading_zero(total_hours)}:{mins:02d}"
        else:  # TO SECOND
            if secs == int(secs):
                return f"{sign}{format_with_leading_zero(total_hours)}:{mins:02d}:{int(secs):02d}"
            else:
                return f"{sign}{format_with_leading_zero(total_hours)}:{mins:02d}:{format_seconds_with_precision(secs)}"
    elif start_field == DayTimeIntervalType.MINUTE:
        # MINUTE TO X format: "MM:SS" (no days or hours)
        total_minutes = int(abs_total_seconds) // 60
        remaining_secs = abs_total_seconds - (total_minutes * 60)

        minutes_str = format_with_leading_zero(total_minutes)
        if remaining_secs == int(remaining_secs):
            return f"{sign}{minutes_str}:{int(remaining_secs):02d}"
        else:
            return (
                f"{sign}{minutes_str}:{format_seconds_with_precision(remaining_secs)}"
            )


# Type hints
ColumnOrName = Union["snowflake.snowpark.column.Column", str]
ColumnOrLiteralStr = Union["snowflake.snowpark.column.Column", str]
ColumnOrSqlExpr = Union["snowflake.snowpark.column.Column", str]
LiteralType = Union[VALID_PYTHON_TYPES_FOR_LITERAL_VALUE]
ColumnOrLiteral = Union["snowflake.snowpark.column.Column", LiteralType]
