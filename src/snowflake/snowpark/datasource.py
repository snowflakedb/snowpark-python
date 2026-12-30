#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
"""Python custom data sources in Snowpark.

A custom data source lets you read data from any external system, such as a REST API, a
SaaS application, or a proprietary file format, into a Snowpark :class:`~snowflake.snowpark.DataFrame`.
The API follows `PySpark's Python Data Source API
<https://spark.apache.org/docs/latest/api/python/tutorial/sql/python_data_source.html>`_:
you implement :class:`DataSource` and :class:`DataSourceReader`, register the data source
with :attr:`Session.datasource <snowflake.snowpark.Session.datasource>`, and load it with
:meth:`DataFrameReader.format() <snowflake.snowpark.DataFrameReader.format>`.

Snowpark plans the read on the client by calling :meth:`DataSource.schema`,
:meth:`DataSource.reader` and :meth:`DataSourceReader.partitions`, then calls
:meth:`DataSourceReader.read` once per partition in parallel and loads the results
into a temporary table. ``read()`` runs in one of two places:

- **Local ingestion** (default): ``read()`` runs in threads (or processes) on the client. Data is
  staged as Parquet files and copied into a temporary table when
  :meth:`~snowflake.snowpark.DataFrameReader.load` is called.
- **Server-side ingestion**: when the ``snowpark.external_access_integration`` option is set,
  ``read()`` runs inside Snowflake in a temporary UDTF, one UDTF partition per input partition.
  Data is read lazily when an action is called on the returned DataFrame, and each action reads
  the data source again. To read it once, call :meth:`~snowflake.snowpark.DataFrame.cache_result`
  on the returned DataFrame.

Options whose names start with ``snowpark.`` configure ingestion and are not passed to the data source:

- ``snowpark.external_access_integration``: Name of the external access integration that allows
  the UDTF to reach the external system. Setting it enables server-side ingestion.
- ``snowpark.packages``: List of packages required by ``read()`` in server-side ingestion.
- ``snowpark.imports``: List of stage files or local files and modules to import in server-side ingestion.
- ``snowpark.artifact_repository``: Artifact repository to resolve ``snowpark.packages`` from.
- ``snowpark.secrets``: Dictionary mapping secret aliases to secret names, used in server-side ingestion.
  Read them in ``read()`` with ``_snowflake.get_generic_secret_string(alias)``.
- ``snowpark.max_workers``: Number of threads or processes used in local ingestion. Defaults to the number of CPUs.
- ``snowpark.fetch_with_process``: Whether to use processes instead of threads in local ingestion. Defaults to ``False``.
- ``snowpark.batch_size``: Maximum number of rows staged per Parquet file in local ingestion. Defaults to 100000.
  It only batches rows yielded as tuples, ``Row`` objects or dicts; each Arrow ``RecordBatch`` or ``Table``
  yielded by ``read()`` is staged whole as one Parquet file.

Example::

    >>> from snowflake.snowpark.datasource import DataSource, DataSourceReader, InputPartition
    >>> class RangeDataSource(DataSource):
    ...     @classmethod
    ...     def name(cls):
    ...         return "range_source"
    ...     def schema(self):
    ...         return "id INT, label STRING"
    ...     def reader(self, schema):
    ...         return RangeReader(int(self.options["n"]))
    >>> class RangeReader(DataSourceReader):
    ...     def __init__(self, n):
    ...         self.n = n
    ...     def partitions(self):
    ...         return [InputPartition(start) for start in range(0, self.n, 2)]
    ...     def read(self, partition):
    ...         for i in range(partition.value, min(partition.value + 2, self.n)):
    ...             yield (i, f"row {i}")
    >>> session.datasource.register(RangeDataSource)
    >>> df = session.read.format("range_source").option("n", 5).load()
    >>> df.sort("id").collect()
    [Row(ID=0, LABEL='row 0'), Row(ID=1, LABEL='row 1'), Row(ID=2, LABEL='row 2'), Row(ID=3, LABEL='row 3'), Row(ID=4, LABEL='row 4')]

**PySpark data sources**: Snowpark doesn't depend on PySpark, but it can read data sources
written against ``pyspark.sql.datasource``, such as third-party PySpark data source libraries.
Any class that follows the :class:`DataSourceLike` protocol can be passed to
:meth:`DataSourceRegistration.register` or :meth:`DataFrameReader.format()
<snowflake.snowpark.DataFrameReader.format>`, so a ``pyspark.sql.datasource.DataSource``
subclass works as is. For these data sources:

- ``reader()`` receives the ``pyspark.sql.types.StructType`` that ``schema()`` returned, unchanged.
  A schema from a DDL string, returned by ``schema()`` or passed to
  :meth:`DataFrameReader.schema() <snowflake.snowpark.DataFrameReader.schema>`, follows the
  rules of Spark (names quoted with backticks are plain names if they are identifiers, and
  case-sensitive otherwise) and is converted instead, as is a Snowpark ``StructType`` passed to
  ``DataFrameReader.schema()``. ``CHAR(n)`` and ``VARCHAR(n)`` types of converted schemas are passed
  as plain ``StringType``.
- String collations, such as ``StringType("UTF8_LCASE")``, are not kept: the column is a plain
  ``STRING``, so comparisons in Snowflake don't use the collation. Values longer than the length of a
  ``CHAR(n)`` or ``VARCHAR(n)`` column raise an error.
- ``TIMESTAMP`` in DDL strings and ``pyspark.sql.types.TimestampType`` are read as ``TIMESTAMP_LTZ``,
  following Spark. A ``TimestampType()`` without a time zone in a Snowpark ``StructType`` is
  ``TIMESTAMP_NTZ``, for the column and for the schema that ``reader()`` receives. ``TIME`` columns
  need PySpark 4.1 or later.
- ``DayTimeIntervalType`` and ``YearMonthIntervalType`` are supported, but ``CalendarIntervalType``
  and ``NullType`` aren't.
- ``pyspark.sql.Row`` and ``pyspark.sql.types.VariantVal`` values are supported in ``read()``. A
  ``VariantVal`` holding JSON ``null`` is read as SQL ``NULL``.
- Field names that differ only in case, such as ``a`` and ``A``, are rejected, also in nested
  structs, unlike in Spark, because Snowflake names are case-insensitive unless quoted.
- In server-side ingestion, the ``pyspark`` package is added to ``snowpark.packages`` automatically.
  Installed libraries that define the data source, such as ``pyspark-data-sources``, and their
  dependencies must also be available in the UDTF: add them to ``snowpark.packages`` (with
  ``snowpark.artifact_repository`` for packages from PyPI), or upload them with ``snowpark.imports``.
  Classes defined in your own local modules are uploaded automatically.

Only batch reads are supported. Streaming readers and writers are not. Like
:meth:`DataFrameReader.dbapi() <snowflake.snowpark.DataFrameReader.dbapi>`, custom data sources are
not supported in local testing: :meth:`~snowflake.snowpark.DataFrameReader.load` raises ``NotImplementedError``
in a local testing session, although registering a data source and calling ``format()`` work.
"""

import threading
from abc import ABC, abstractmethod
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterator,
    List,
    Optional,
    Protocol,
    Sequence,
    Tuple,
    Type,
    Union,
    runtime_checkable,
)

from snowflake.snowpark.types import StructType

if TYPE_CHECKING:
    import snowflake.snowpark
    from snowflake.snowpark.row import Row

    try:
        import pyarrow
    except ImportError:  # pragma: no cover
        pass

__all__ = [
    "DataSource",
    "DataSourceLike",
    "DataSourceReader",
    "DataSourceReaderLike",
    "DataSourceRegistration",
    "InputPartition",
]

# Formats implemented by Snowpark itself. A custom data source cannot be registered under these names.
_RESERVED_DATA_SOURCE_NAMES = frozenset(
    [
        "avro",
        "csv",
        "dbapi",
        "documents",
        "jdbc",
        "json",
        "orc",
        "parquet",
        "xml",
    ]
)


class DataSource(ABC):  # noqa: B024 (matches PySpark; no method is required)
    """A base class for custom data sources.

    Subclass it and implement :meth:`schema` and :meth:`reader`. Optionally override
    :meth:`name` to choose the format name used in :meth:`DataFrameReader.format()
    <snowflake.snowpark.DataFrameReader.format>`.

    Snowpark creates one instance per :meth:`~snowflake.snowpark.DataFrameReader.load` call
    with the options set by :meth:`~snowflake.snowpark.DataFrameReader.option`, excluding the
    options that start with ``snowpark.``. The instance isn't pickled, but the reader that it
    creates and the partitions are.

    Args:
        options: A case-insensitive dictionary of the user options. Values are strings,
            following PySpark. Boolean values are converted to ``"true"`` or ``"false"``.
    """

    def __init__(self, options: Dict[str, str]) -> None:
        self.options = options

    @classmethod
    def name(cls) -> str:
        """Returns the format name of this data source. Defaults to the class name."""
        return cls.__name__

    def schema(self) -> Union[StructType, str]:
        """Returns the schema of the data, as a :class:`~snowflake.snowpark.types.StructType`
        or a DDL string such as ``"id INT, name STRING"``.

        This method is not called if a schema is set with
        :meth:`DataFrameReader.schema() <snowflake.snowpark.DataFrameReader.schema>`.
        """
        raise NotImplementedError(
            f"{type(self).__name__}.schema() is not implemented. Implement it or provide "
            "a schema with DataFrameReader.schema()."
        )

    def reader(self, schema: StructType) -> "DataSourceReader":
        """Returns a :class:`DataSourceReader` that reads data for the given schema.

        Args:
            schema: The resolved schema, from :meth:`DataFrameReader.schema()
                <snowflake.snowpark.DataFrameReader.schema>` or :meth:`schema`.
        """
        raise NotImplementedError(f"{type(self).__name__}.reader() is not implemented.")


class InputPartition:
    """A partition of the data to read, passed to :meth:`DataSourceReader.read`.

    The partition must be picklable. Subclass it to carry more partition metadata.

    Args:
        value: Any picklable value that identifies the partition.
    """

    def __init__(self, value: Any) -> None:
        self.value = value

    def __repr__(self) -> str:
        attributes = ", ".join(f"{k}={v!r}" for k, v in self.__dict__.items())
        return f"{type(self).__name__}({attributes})"

    def __eq__(self, other: object) -> bool:
        return type(self) is type(other) and self.__dict__ == other.__dict__


class DataSourceReader(ABC):
    """A base class for data source readers.

    :meth:`partitions` is called once on the client. :meth:`read` is called once per
    partition, on the client or in a Snowflake UDTF, so the reader must be picklable. On the
    client, :meth:`read` is called again for a partition if it fails before yielding any data.
    Open connections or clients inside :meth:`read` rather than in ``__init__``.

    Partitions should be small descriptions of the data to read, such as file paths, page numbers
    or key ranges, not the data itself. In server-side ingestion, the reader and all the partitions
    are pickled into the UDTF.
    """

    def partitions(self) -> Sequence[InputPartition]:
        """Returns the partitions of the data. Each partition is read by a separate
        :meth:`read` call, and partitions are read in parallel. It must return a list of
        :class:`InputPartition` objects.

        Like in PySpark, if this method isn't implemented, raises ``NotImplementedError`` or returns
        an empty list, there is a single partition and :meth:`read` is called with ``None``.
        """
        raise NotImplementedError

    @abstractmethod
    def read(
        self, partition: Optional[InputPartition]
    ) -> Iterator[
        Union[Tuple, "Row", Dict[str, Any], "pyarrow.RecordBatch", "pyarrow.Table"]
    ]:
        """Reads the data of one partition.

        Yields rows, `pyarrow.RecordBatch <https://arrow.apache.org/docs/python/generated/pyarrow.RecordBatch.html>`_
        objects or `pyarrow.Table <https://arrow.apache.org/docs/python/generated/pyarrow.Table.html>`_ objects. A row is one of:

        - a tuple or list with a value for each schema field, in schema order;
        - a :class:`~snowflake.snowpark.Row`, matched to the schema by field name if it has
          field names, otherwise by position;
        - a dict, matched to the schema by field name.

        Field names are matched case-insensitively unless the schema field name is quoted.
        The names of a dict or a named ``Row`` must be exactly the schema field names: a missing,
        extra or duplicated name raises an error. Like in PySpark, values of any type are
        converted into ``STRING`` columns with ``str()``, except that booleans become ``true`` or ``false``.

        Interval columns (``DayTimeIntervalType`` and ``YearMonthIntervalType``, but not inside
        arrays, maps or structs) take ``datetime.timedelta`` or ``numpy.timedelta64`` values for day-time
        intervals, and an ``int`` number of months for year-month intervals. Like casts in Snowflake,
        a value is truncated to the fields of its column type, so 2 days and 10.5 hours are read as 2
        days and 10 hours into ``DayTimeIntervalType(DayTimeIntervalType.DAY, DayTimeIntervalType.HOUR)``.

        Timestamp columns take ``datetime.datetime`` and ``datetime.date`` values, ``numpy.datetime64``
        values, and strings like ``YYYY-MM-DD[ HH:MM[:SS[.f]][Z|±HH:MM]]``, with ``T`` or a space
        between the date and the time and up to 9 fractional digits. ``numpy.datetime64`` values of
        any unit from years to nanoseconds are accepted. The years 1 to 9999 are supported. Arrow ``timestamp`` columns of any
        unit and time zone are accepted too, and keep their nanoseconds. A time zone offset
        with seconds is an error. A value with an offset keeps its wall-clock time in a
        ``TIMESTAMP_NTZ`` column, and a value without one is read in the session ``TIMEZONE`` in a
        ``TIMESTAMP_LTZ`` column. Timestamps inside ``ARRAY``, ``MAP`` and ``STRUCT`` values are ISO
        strings in their JSON.

        For ``ARRAY``, ``MAP`` and ``STRUCT`` columns, also nested ones and the ones in Arrow data,
        Snowpark checks the kind of each value (a list, a dict, or a dict, ``Row`` or tuple for
        structs) and the names of struct fields, but not the types of the elements. Struct field names are
        matched like the names of rows, and written like the schema has them. A name that isn't a
        field is an error, and a field without a value is ``NULL``.

        The columns of a ``RecordBatch`` or ``Table`` are matched to the schema by name only, the
        same way, and must be exactly the schema fields. Like in PySpark, Arrow data is not
        converted between kinds of types, so a column type must match the schema type. Only lossless
        widenings are accepted: integers of any width for integer columns, and also for decimal
        columns if the values fit; floats of any width for float columns; ``string`` or ``large_string``
        for ``STRING``; ``duration`` for day-time intervals; integers (months) for year-month intervals.
        Dictionary and view types are decoded, and a ``null`` column fits any column.

        Args:
            partition: One of the partitions returned by :meth:`partitions`, or ``None`` if there
                is a single default partition.
        """
        pass


@runtime_checkable
class DataSourceReaderLike(Protocol):
    """The protocol of a data source reader. :class:`DataSourceReader` and
    ``pyspark.sql.datasource.DataSourceReader`` implement it.

    ``partitions()`` is optional and defaults to a single partition, and ``read()`` is called with ``None``, like in PySpark.
    """

    def read(self, partition: Any) -> Iterator[Any]:
        ...  # pragma: no cover


@runtime_checkable
class DataSourceLike(Protocol):
    """The protocol of a custom data source class. :class:`DataSource` and
    ``pyspark.sql.datasource.DataSource`` implement it, so Snowpark accepts data sources written
    with PySpark without depending on PySpark.
    """

    def __init__(self, options: Dict[str, str]) -> None:
        ...  # pragma: no cover

    @classmethod
    def name(cls) -> str:
        ...  # pragma: no cover

    def schema(self) -> Any:
        ...  # pragma: no cover

    def reader(self, schema: Any) -> DataSourceReaderLike:
        ...  # pragma: no cover


class DataSourceRegistration:
    """Registers custom data sources for a session. Access an instance with
    :attr:`Session.datasource <snowflake.snowpark.Session.datasource>`.

    Registered data sources are used with :meth:`DataFrameReader.format()
    <snowflake.snowpark.DataFrameReader.format>`. Format names are case-insensitive.
    """

    def __init__(self, session: "snowflake.snowpark.Session") -> None:
        self._session = session
        self._data_sources: Dict[str, Type[DataSourceLike]] = {}
        self._lock = threading.RLock()

    def register(self, data_source: Type[DataSourceLike]) -> None:
        """Registers a custom data source under the name returned by :meth:`DataSource.name`.

        Registering a name that is already registered replaces the previous data source.

        Args:
            data_source: A subclass of :class:`DataSource`, or another class that follows
                :class:`DataSourceLike`, such as a ``pyspark.sql.datasource.DataSource`` subclass.
        """
        name = _validate_data_source_class(data_source)
        with self._lock:
            self._data_sources[name] = data_source

    def unregister(self, name: str) -> None:
        """Unregisters the custom data source with the given name.

        Args:
            name: The format name of the data source.
        """
        key = name.strip().lower()
        with self._lock:
            if key not in self._data_sources:
                raise KeyError(f"Data source '{name}' is not registered.")
            del self._data_sources[key]

    def registered_names(self) -> List[str]:
        """Returns the format names of the registered data sources."""
        with self._lock:
            return list(self._data_sources.keys())

    def _get(self, name: str) -> Optional[Type[DataSourceLike]]:
        with self._lock:
            return self._data_sources.get(name.strip().lower())


def _validate_data_source_class(data_source: Any, allow_reserved: bool = False) -> str:
    """Validates a custom data source class and returns its canonical (lower-case) format name.
    A class that is passed directly to ``format()`` isn't looked up by name, so it may have a
    reserved name."""
    # duck-typed, so that PySpark data sources are accepted without importing PySpark
    if not (
        isinstance(data_source, type)
        and callable(getattr(data_source, "name", None))
        and callable(getattr(data_source, "reader", None))
    ):
        raise TypeError(
            "A custom data source must be a subclass of snowflake.snowpark.datasource.DataSource "
            f"or pyspark.sql.datasource.DataSource, got {data_source!r}."
        )
    name = data_source.name()
    if not isinstance(name, str) or not name.strip():
        raise ValueError(
            f"{data_source.__name__}.name() must return a non-empty string, got {name!r}."
        )
    canonical_name = name.strip().lower()
    if canonical_name in _RESERVED_DATA_SOURCE_NAMES and not allow_reserved:
        raise ValueError(
            f"Data source name '{name}' is reserved by Snowpark. Reserved names are "
            f"{sorted(_RESERVED_DATA_SOURCE_NAMES)}. Override {data_source.__name__}.name() to use another name."
        )
    return canonical_name
