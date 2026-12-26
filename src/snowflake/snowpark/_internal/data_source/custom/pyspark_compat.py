#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
"""Interoperability with data sources written against ``pyspark.sql.datasource``.

Snowpark doesn't depend on PySpark. PySpark objects are recognized by duck typing, and schemas
are converted through Spark's JSON schema format, which only needs the ``pyspark.sql.types``
module that the user's data source has already imported."""
import re
import sys
from typing import Any, Dict, Iterable, Optional

from snowflake.snowpark._internal.analyzer.analyzer_utils import unquote_if_quoted
from snowflake.snowpark.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    ByteType,
    DataType,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    DoubleType,
    FloatType,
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

PYSPARK_PACKAGE = "pyspark"
_PYSPARK_TYPES_MODULE = "pyspark.sql.types"

_SPARK_SIMPLE_TYPES = {
    "string": StringType,
    "binary": BinaryType,
    "boolean": BooleanType,
    "date": DateType,
    "double": DoubleType,
    "float": FloatType,
    "byte": ByteType,
    "short": ShortType,
    "integer": IntegerType,
    "long": LongType,
    "variant": VariantType,
}
_SPARK_DECIMAL = re.compile(r"decimal\(\s*(\d+)\s*,\s*(-?\d+)\s*\)")
_SPARK_CHAR = re.compile(r"(?:var)?char\(\s*(\d+)\s*\)")
_SPARK_TIME = re.compile(r"time(?:\(\s*\d+\s*\))?")
# Collations aren't kept: the values are the same, only their comparisons differ
_SPARK_COLLATION = re.compile(r"\s+collate\s+\S+")
_SPARK_INTERVAL = re.compile(
    r"interval\s+(year|month|day|hour|minute|second)(?:\s+to\s+(year|month|day|hour|minute|second))?"
)
_YEAR_MONTH_FIELDS = {
    "year": YearMonthIntervalType.YEAR,
    "month": YearMonthIntervalType.MONTH,
}
_DAY_TIME_FIELDS = {
    "day": DayTimeIntervalType.DAY,
    "hour": DayTimeIntervalType.HOUR,
    "minute": DayTimeIntervalType.MINUTE,
    "second": DayTimeIntervalType.SECOND,
}


def _is_pyspark_module(module_name: Optional[str]) -> bool:
    return isinstance(module_name, str) and (
        module_name == PYSPARK_PACKAGE or module_name.startswith(PYSPARK_PACKAGE + ".")
    )


def is_pyspark_class(cls: Any) -> bool:
    """Whether ``cls`` is a PySpark class or a subclass of one, checked without importing PySpark."""
    return isinstance(cls, type) and any(
        _is_pyspark_module(c.__module__) for c in cls.__mro__
    )


def uses_pyspark(objects: Iterable[Any]) -> bool:
    """Whether any of ``objects`` is an instance of a PySpark class or of a subclass of one."""
    return any(is_pyspark_class(type(obj)) for obj in objects)


def is_pyspark_input_partition(obj: Any) -> bool:
    """Whether ``obj`` is a ``pyspark.sql.datasource.InputPartition`` or an instance of a subclass."""
    return any(
        c.__name__ == "InputPartition" and _is_pyspark_module(c.__module__)
        for c in type(obj).__mro__
    )


def is_pyspark_struct_type(obj: Any) -> bool:
    return (
        _is_pyspark_module(type(obj).__module__)
        and type(obj).__name__ == "StructType"
        and callable(getattr(obj, "jsonValue", None))
    )


_CALENDAR_INTERVAL_ERROR = (
    "Spark type 'interval' (CalendarIntervalType) is not supported by Snowpark custom "
    "data sources, because it has no Snowflake equivalent. Use DayTimeIntervalType "
    "or YearMonthIntervalType."
)


def _unsupported(spark_type: Any) -> NotImplementedError:
    return NotImplementedError(
        f"Spark type {spark_type!r} is not supported by Snowpark custom data sources."
    )


def _spark_interval_to_snowpark_type(name: str) -> Optional[DataType]:
    match = _SPARK_INTERVAL.fullmatch(name)
    if match is None:
        return None
    start, end = match.group(1), match.group(2) or match.group(1)
    for fields, interval_type in (
        (_YEAR_MONTH_FIELDS, YearMonthIntervalType),
        (_DAY_TIME_FIELDS, DayTimeIntervalType),
    ):
        if start in fields and end in fields and fields[start] <= fields[end]:
            return interval_type(fields[start], fields[end])
    return None


def spark_json_to_snowpark_type(spark_type: Any) -> DataType:
    """Converts a type in Spark's JSON schema format (``DataType.jsonValue()``) to a Snowpark type."""
    if isinstance(spark_type, str):
        name = _SPARK_COLLATION.sub("", spark_type.strip().lower())
        if name in _SPARK_SIMPLE_TYPES:
            return _SPARK_SIMPLE_TYPES[name]()
        if name == "timestamp":
            # Spark's TIMESTAMP has local time zone semantics
            return TimestampType(TimestampTimeZone.LTZ)
        if name == "timestamp_ntz":
            return TimestampType(TimestampTimeZone.NTZ)
        if name == "decimal":
            return DecimalType(10, 0)
        match = _SPARK_DECIMAL.fullmatch(name)
        if match:
            return DecimalType(int(match.group(1)), int(match.group(2)))
        match = _SPARK_CHAR.fullmatch(name)
        if match:
            return StringType(int(match.group(1)))
        if _SPARK_TIME.fullmatch(name):
            return TimeType()
        interval_type = _spark_interval_to_snowpark_type(name)
        if interval_type is not None:
            return interval_type
        if name == "interval":
            raise NotImplementedError(_CALENDAR_INTERVAL_ERROR)
        raise _unsupported(spark_type)
    if isinstance(spark_type, dict):
        kind = spark_type.get("type")
        if kind == "struct":
            return spark_json_to_snowpark_schema(spark_type)
        if kind == "array":
            return ArrayType(
                spark_json_to_snowpark_type(spark_type["elementType"]),
                contains_null=spark_type.get("containsNull", True),
            )
        if kind == "map":
            return MapType(
                spark_json_to_snowpark_type(spark_type["keyType"]),
                spark_json_to_snowpark_type(spark_type["valueType"]),
                value_contains_null=spark_type.get("valueContainsNull", True),
            )
        if kind == "udt" and "sqlType" in spark_type:
            return spark_json_to_snowpark_type(spark_type["sqlType"])
    raise _unsupported(spark_type)


def spark_json_to_snowpark_schema(spark_schema: Dict[str, Any]) -> StructType:
    if not isinstance(spark_schema, dict) or spark_schema.get("type") != "struct":
        raise TypeError(f"Expected a Spark struct type, got {spark_schema!r}.")
    # field names keep their original spelling in StructField._name and are matched
    # case-insensitively unless they need quoting, like unquoted names in Spark
    return StructType(
        [
            StructField(
                field["name"],
                spark_json_to_snowpark_type(field["type"]),
                field.get("nullable", True),
            )
            for field in spark_schema.get("fields", [])
        ]
    )


def pyspark_struct_type_to_snowpark(schema: Any) -> StructType:
    return spark_json_to_snowpark_schema(schema.jsonValue())


def _field_name(field: StructField) -> str:
    # the name as written by the user, e.g. "userId" instead of USERID
    return unquote_if_quoted(field._name) if field._name else field.name


def snowpark_type_to_spark_json(datatype: DataType) -> Any:
    """Converts a Snowpark type to Spark's JSON schema format."""
    if isinstance(datatype, StructType):
        return {
            "type": "struct",
            "fields": [
                {
                    "name": _field_name(field),
                    "type": snowpark_type_to_spark_json(field.datatype),
                    "nullable": field.nullable,
                    "metadata": {},
                }
                for field in datatype.fields
            ],
        }
    if isinstance(datatype, ArrayType):
        element_type = datatype.element_type or StringType()
        return {
            "type": "array",
            "elementType": snowpark_type_to_spark_json(element_type),
            "containsNull": getattr(datatype, "contains_null", True),
        }
    if isinstance(datatype, MapType):
        return {
            "type": "map",
            "keyType": snowpark_type_to_spark_json(datatype.key_type or StringType()),
            "valueType": snowpark_type_to_spark_json(
                datatype.value_type or StringType()
            ),
            "valueContainsNull": getattr(datatype, "value_contains_null", True),
        }
    if isinstance(datatype, DecimalType):
        return f"decimal({datatype.precision},{datatype.scale})"
    if isinstance(datatype, TimestampType):
        return "timestamp_ntz" if datatype.tz == TimestampTimeZone.NTZ else "timestamp"
    if isinstance(datatype, TimeType):
        return "time(6)"
    if isinstance(datatype, (YearMonthIntervalType, DayTimeIntervalType)):
        return datatype.simple_string()
    for name, snowpark_type in _SPARK_SIMPLE_TYPES.items():
        if type(datatype) is snowpark_type:
            return name
    raise NotImplementedError(
        f"Snowpark type {datatype} can't be converted to a Spark type."
    )


def to_pyspark_struct_type(schema: StructType) -> Any:
    """Converts a Snowpark schema to a ``pyspark.sql.types.StructType``, using the PySpark
    module already imported by the data source."""
    types_module = sys.modules.get(_PYSPARK_TYPES_MODULE)
    if types_module is None:  # pragma: no cover
        raise ImportError(
            "pyspark.sql.types must be imported to read a data source written with PySpark."
        )
    version = getattr(sys.modules.get(PYSPARK_PACKAGE), "__version__", "")
    if not hasattr(types_module, "TimeType"):
        for field in schema.fields:
            if _contains_time_type(field.datatype):
                raise NotImplementedError(
                    f"Column {field.name} has type {field.datatype}, which contains a TIME type. "
                    f"TIME columns need PySpark 4.1 or later, and this is PySpark {version}."
                )
    spark_json = snowpark_type_to_spark_json(schema)
    try:
        return types_module.StructType.fromJson(spark_json)
    except Exception as exc:
        raise NotImplementedError(
            f"The schema {schema} can't be converted to a PySpark schema with PySpark "
            f"{version}: {type(exc).__name__}: {exc}. The Spark JSON is {spark_json}"
        ) from exc


def _contains_time_type(datatype: DataType) -> bool:
    if isinstance(datatype, TimeType):
        return True
    if isinstance(datatype, ArrayType):
        return datatype.element_type is not None and _contains_time_type(
            datatype.element_type
        )
    if isinstance(datatype, MapType):
        return any(
            t is not None and _contains_time_type(t)
            for t in (datatype.key_type, datatype.value_type)
        )
    if isinstance(datatype, StructType):
        return any(_contains_time_type(f.datatype) for f in datatype.fields)
    return False


def defines_reader_in_pyspark(cls: type) -> bool:
    """Whether the ``reader`` of a data source class is the one of a PySpark base class, which
    means that the data source didn't implement it."""
    for c in cls.__mro__:
        if "reader" in vars(c):
            return _is_pyspark_module(c.__module__)
    return False


def defines_streaming_reader(cls: type) -> bool:
    """Whether a data source class defines ``streamReader()`` or ``simpleStreamReader()`` itself,
    instead of inheriting the ones of the PySpark base class."""
    return any(
        name in vars(c) and not _is_pyspark_module(c.__module__)
        for c in cls.__mro__
        for name in ("streamReader", "simpleStreamReader")
    )


_PLAIN_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*", re.ASCII)
_SPARK_DDL_COLLATE = re.compile(r"(?<=[A-Za-z0-9_)>])\s+collate\s+\w+(?:\.\w+)*", re.I)


# DECIMAL, DEC and NUMERIC without precision are DECIMAL(10, 0) in Spark, but (38, 0) in Snowflake.
# They are types, and not names, if nothing that starts a type follows them.
_TYPE_END = r"(?=\s*(?:$|,|>|\)|not\b|comment\b))"
_SPARK_BARE_DECIMAL = re.compile(
    r"(?<![\w$.])(?:decimal|dec|numeric)" + _TYPE_END, re.I
)
# REAL is a FLOAT in Spark, and a DOUBLE in Snowflake
_SPARK_REAL = re.compile(r"(?<![\w$.])real" + _TYPE_END, re.I)
_COMMENT_BEFORE = re.compile(r"(?<![\w$])comment\s*$", re.I)
_SPARK_VOID = re.compile(r"(?<![\w$.])void" + _TYPE_END, re.I)
_SPARK_CALENDAR_INTERVAL = re.compile(r"(?<![\w$.])interval" + _TYPE_END, re.I)


def spark_ddl_to_snowflake_ddl(ddl: str) -> str:
    """Converts a Spark DDL string to the syntax that the DDL parser of Snowpark understands.

    Names quoted with backticks, like ```my col` int``` (``StructType.toDDL()`` quotes all names),
    are written unquoted if they are plain identifiers, like Spark's unquoted names, and as
    double-quoted names that keep their spelling otherwise. A doubled backtick inside a name is a
    literal backtick. Collations, such as ``string collate UTF8_LCASE``, are removed, like in the
    JSON path, ``decimal`` without a precision is ``decimal(10, 0)``, and ``real`` is ``float``. Whitespace is
    normalized, and the types that are not supported raise the errors of the JSON path. Quotes inside string literals are not identifiers."""
    result = []
    plain = (
        []
    )  # the text outside quoted names and literals, which is searched for collations

    def flush() -> None:
        # Spark accepts any whitespace between a name and its type
        text = re.sub(r"\s+", " ", "".join(plain))
        if _SPARK_VOID.search(text):
            raise _unsupported("void")
        if _SPARK_CALENDAR_INTERVAL.search(text):
            raise NotImplementedError(_CALENDAR_INTERVAL_ERROR)
        text = _SPARK_DDL_COLLATE.sub("", text)
        text = _SPARK_REAL.sub("float", text)
        result.append(_SPARK_BARE_DECIMAL.sub("decimal(10, 0)", text))
        plain.clear()

    i = 0
    while i < len(ddl):
        char = ddl[i]
        if char == "'":
            end = i + 1
            while end < len(ddl):
                if ddl[end] == "\\":
                    end += 2
                elif ddl[end] == "'":
                    if ddl[end + 1 : end + 2] == "'":
                        end += 2
                    else:
                        break
                else:
                    end += 1
            flush()
            result.append(ddl[i : end + 1])
            i = end + 1
        elif char == '"' and _COMMENT_BEFORE.search("".join(plain)):
            # a double-quoted COMMENT literal, which Spark accepts, is a single-quoted literal
            text = []
            i += 1
            while True:
                if i >= len(ddl):
                    raise ValueError(
                        f"The DDL schema {ddl!r} has a COMMENT literal without a closing quote."
                    )
                if ddl[i] == "\\" and i + 1 < len(ddl):
                    nxt = ddl[i + 1]
                    text.append(nxt if nxt in "\"'\\" else "\\" + nxt)
                    i += 2
                elif ddl[i] == '"':
                    if ddl[i + 1 : i + 2] == '"':
                        text.append('"')
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    text.append(ddl[i])
                    i += 1
            literal = "".join(text).replace("\\", "\\\\").replace("'", "''")
            flush()
            result.append("'" + literal + "'")
        elif char == "`":
            name = []
            i += 1
            while True:
                if i >= len(ddl):
                    raise ValueError(
                        f"The DDL schema {ddl!r} has a backtick-quoted name without a closing backtick."
                    )
                if ddl[i] == "`":
                    if ddl[i + 1 : i + 2] == "`":
                        name.append("`")
                        i += 2
                        continue
                    i += 1
                    break
                name.append(ddl[i])
                i += 1
            name = "".join(name)
            if not name:
                raise ValueError(f"The DDL schema {ddl!r} has an empty quoted name.")
            flush()
            if _PLAIN_IDENTIFIER.fullmatch(name):
                result.append(name)
            else:
                result.append('"' + name.replace('"', '""') + '"')
        else:
            plain.append(char)
            i += 1
    flush()
    return "".join(result)


def with_spark_timestamp_semantics(
    schema: StructType, default_tz: TimestampTimeZone = TimestampTimeZone.LTZ
) -> StructType:
    """Spark's TIMESTAMP has local time zone semantics, so a plain TIMESTAMP in the DDL string
    of a PySpark data source is read as TIMESTAMP_LTZ, also inside arrays, maps and structs.
    ``default_tz`` is the time zone of the types that have none."""

    def convert(datatype: DataType) -> DataType:
        if (
            isinstance(datatype, TimestampType)
            and datatype.tz == TimestampTimeZone.DEFAULT
        ):
            return TimestampType(default_tz)
        if isinstance(datatype, ArrayType) and datatype.element_type is not None:
            return ArrayType(
                convert(datatype.element_type),
                getattr(datatype, "structured", None),
                getattr(datatype, "contains_null", True),
            )
        if (
            isinstance(datatype, MapType)
            and datatype.key_type is not None
            and datatype.value_type is not None
        ):
            return MapType(
                convert(datatype.key_type),
                convert(datatype.value_type),
                getattr(datatype, "structured", None),
                getattr(datatype, "value_contains_null", True),
            )
        if isinstance(datatype, StructType):
            return StructType(
                [
                    StructField(f._name, convert(f.datatype), f.nullable)
                    for f in datatype.fields
                ],
                getattr(datatype, "structured", False),
            )
        return datatype

    return convert(schema)
