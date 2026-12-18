#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import copy
import datetime
import decimal
import functools
import importlib.metadata
import json
import logging
import os
import pickle
import re
import site
import sys
import sysconfig
import threading
import time
import types
from collections import defaultdict
from contextlib import contextmanager
from io import BytesIO
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterator,
    List,
    Optional,
    Sequence,
    Tuple,
    Type,
    Union,
)

import cloudpickle

import snowflake.snowpark.datasource as datasource_module
from snowflake.snowpark._internal.data_source.custom import conversion
from snowflake.snowpark._internal.data_source.custom import options as options_module
from snowflake.snowpark._internal.data_source.custom.conversion import (
    FieldMatcher,
    arrow_table_to_parquet_bytesio,
    arrow_to_staged_table,
    cast_staged_columns,
    cast_udtf_output_columns,
    is_arrow_data,
    iterate_read_result,
    rows_to_arrow_table,
    staging_schema,
    to_row_tuple,
    udtf_output_schema,
    udtf_row_converters,
    udtf_rows,
    validate_schema,
)
from snowflake.snowpark._internal.data_source.custom.options import (
    EngineOptions,
    ignored_server_side_options,
    split_options,
)
from snowflake.snowpark._internal.data_source.custom.pyspark_compat import (
    PYSPARK_PACKAGE,
    defines_reader_in_pyspark,
    defines_streaming_reader,
    is_pyspark_class,
    is_pyspark_input_partition,
    is_pyspark_struct_type,
    pyspark_struct_type_to_snowpark,
    spark_ddl_to_snowflake_ddl,
    to_pyspark_struct_type,
    uses_pyspark,
    with_spark_timestamp_semantics,
)
from snowflake.snowpark._internal.data_source.drivers.base_driver import BaseDriver
from snowflake.snowpark._internal.data_source.utils import (
    create_data_source_table_and_stage,
    local_ingestion,
)
from snowflake.snowpark._internal.telemetry import set_api_call_source
from snowflake.snowpark._internal.utils import (
    TempObjectType,
    quote_name,
    random_name_for_temp_object,
)
from snowflake.snowpark.datasource import DataSourceLike, InputPartition
from snowflake.snowpark.exceptions import SnowparkDataframeReaderException
from snowflake.snowpark.types import (
    LongType,
    StructField,
    StructType,
    TimestampTimeZone,
)

if TYPE_CHECKING:
    import pyarrow

    import snowflake.snowpark

logger = logging.getLogger(__name__)

DATA_SOURCE_CUSTOM_SIGNATURE = "DataFrameReader.custom_data_source"
STATEMENT_PARAMS_DATA_SOURCE_CUSTOM = "SNOWPARK_PYTHON_DATASOURCE_CUSTOM"
DATA_SOURCE_CUSTOM_SQL_COMMENT = (
    f"/* Python:snowflake.snowpark.{DATA_SOURCE_CUSTOM_SIGNATURE} */"
)
_PARTITION_IDX_COLUMN = "SNOWPARK_DATA_SOURCE_PARTITION_IDX"
_PARTITIONS_ALIAS = "SNOWPARK_DATA_SOURCE_PARTITIONS"
_UDTF_ALIAS = "SNOWPARK_DATA_SOURCE_ROWS"
_SNOWPARK_PACKAGE = "snowflake-snowpark-python"

# Modules pickled by value in server-side ingestion, so that the UDTF does not depend on
# the Snowpark version available in Snowflake having them. options is included because readers
# commonly keep DataSource.options, a CaseInsensitiveDict.
_PICKLE_BY_VALUE_MODULES = (datasource_module, conversion, options_module)
_pickle_by_value_lock = threading.Lock()
# bounds of the search for local modules in the state of the reader and partitions
_MAX_STATE_DEPTH = 20
_MAX_STATE_VALUES = 100_000
# Limit of the pickled reader and partitions in server-side reads. The pickles are embedded as
# hex in the code of the UDTF, which is staged and loaded by the Python interpreter of Snowflake.
_MAX_PICKLED_STATE_BYTES = 16 * 1024 * 1024
# values without attributes or items that can refer to a module
_PRIMITIVE_TYPES = (
    str,
    bytes,
    bytearray,
    int,
    float,
    complex,
    bool,
    type(None),
    decimal.Decimal,
    datetime.date,
    datetime.time,
    datetime.timedelta,
)


def _installed_package_paths() -> List[str]:
    paths = set()
    if hasattr(site, "getsitepackages"):  # not available in some virtualenvs
        paths.update(site.getsitepackages())
    if hasattr(site, "getusersitepackages"):
        paths.add(site.getusersitepackages())
    paths.update(
        sysconfig.get_paths()[key]
        for key in ("stdlib", "platstdlib", "purelib", "platlib")
    )
    standard_paths = [os.path.realpath(p) for p in paths if p]
    return standard_paths + _distribution_owned_paths(standard_paths)


_distribution_paths_cache: Dict[Tuple[Any, ...], List[str]] = {}


def _distribution_owned_paths(standard_paths: List[str]) -> List[str]:
    """The packages and modules that installed distributions own outside the standard
    directories, like the targets of ``pip install --target`` and the directories on PYTHONPATH.
    Only the files that a distribution owns are included and not its whole directory, which can
    also hold the modules of the user. Editable installs are not included, because the project
    is the user's code."""
    key = (tuple(sys.path), os.getcwd() if "" in sys.path else None)
    if key not in _distribution_paths_cache:
        _distribution_paths_cache.clear()
        paths = set()
        try:
            distributions = list(importlib.metadata.distributions())
        except Exception:  # pragma: no cover
            distributions = []
        for dist in distributions:
            try:
                dist_path = getattr(dist, "_path", None)
                if dist_path is None or _is_editable_distribution(dist, str(dist_path)):
                    continue
                base = os.path.realpath(str(dist.locate_file("")))
                if any(
                    base == p or base.startswith(p + os.sep) for p in standard_paths
                ):
                    continue
                paths.update(_distribution_files(dist, base))
            except Exception:  # pragma: no cover
                continue
        _distribution_paths_cache[key] = list(paths)
    return _distribution_paths_cache[key]


def _distribution_files(dist: Any, base: str) -> List[str]:
    """The top-level packages and modules of a distribution in ``base``."""
    names = set()
    for file in dist.files or []:
        parts = file.parts
        if parts and parts[0] != "..":
            # a package directory, or a module
            names.add(parts[0])
    if not names:
        # no RECORD
        top_level = dist.read_text("top_level.txt")
        if top_level:
            names.update(top_level.split())
        else:
            name = dist.metadata["Name"]
            if name:
                names.update({name, name.replace("-", "_"), name.lower()})
    paths = []
    for name in names:
        # only the name of a module or package directory that exists
        for candidate in (name, name + ".py"):
            path = os.path.join(base, candidate)
            if os.path.exists(path) and not candidate.endswith(
                (".dist-info", ".egg-info")
            ):
                paths.append(os.path.realpath(path))
    return paths


def _is_editable_distribution(dist: Any, dist_path: str) -> bool:
    if dist_path.endswith(".egg-info"):
        # 'setup.py develop' installs have the .egg-info in the project directory. Installed
        # distributions have .dist-info directories.
        return True
    try:
        direct_url = dist.read_text("direct_url.json")
        return bool(
            direct_url and json.loads(direct_url).get("dir_info", {}).get("editable")
        )
    except Exception:  # pragma: no cover
        return False


def _is_local_module(
    module: Optional[types.ModuleType], installed_paths: List[str]
) -> bool:
    if (
        module is None
        or module.__name__ in ("__main__", "builtins")
        or module.__name__.split(".")[0] == "snowflake"
    ):
        return False
    path = getattr(module, "__file__", None)
    if path is None:
        return False
    path = os.path.realpath(path)
    return not any(path == p or path.startswith(p + os.sep) for p in installed_paths)


def _imported_paths(imports: Optional[Sequence[Any]]) -> List[str]:
    """The real paths of the local files and directories in the ``snowpark.imports`` option."""
    paths = []
    for entry in imports or []:
        if isinstance(entry, (tuple, list)):  # (path, import_path)
            entry = entry[0]
        if isinstance(entry, (str, os.PathLike)) and not str(entry).startswith("@"):
            paths.append(os.path.realpath(entry))
    return paths


def _local_modules_of(
    objects: List[Any], imports: Optional[Sequence[Any]] = None
) -> List[types.ModuleType]:
    """Returns the local (not installed) modules that define the classes of ``objects``, and the
    local modules they use. They are pickled by value, so that the UDTF can unpickle the reader
    and partitions without the user adding these modules to ``snowpark.imports``. The modules
    that the user uploads with ``snowpark.imports`` are pickled by reference."""
    # an installed package is not pickled by value, and neither is an uploaded module
    installed_paths = _installed_package_paths() + _imported_paths(imports)
    modules = {}
    seen = set()
    pending = []

    def add(module: Optional[types.ModuleType]) -> None:
        if module is None or module.__name__ in seen:
            return
        seen.add(module.__name__)
        if module.__name__ == "__main__":
            # cloudpickle already pickles __main__ by value, but the local modules it imports
            # are pickled by value only if they are registered
            pending.append(module)
        elif _is_local_module(module, installed_paths):
            modules[module.__name__] = module
            pending.append(module)

    visited = set()
    bound_hit = False

    def visit(value: Any, depth: int, is_root: bool = False) -> None:
        nonlocal bound_hit
        # a local module can also be used only by a value that the reader holds
        if isinstance(value, _PRIMITIVE_TYPES) and type(value).__module__ in (
            "builtins",
            "datetime",
            "decimal",
            "_decimal",
        ):
            return
        if depth > _MAX_STATE_DEPTH or id(value) in visited:
            return
        if len(visited) > _MAX_STATE_VALUES:
            bound_hit = True
            return
        visited.add(id(value))
        if isinstance(value, types.ModuleType):
            add(value)
        elif isinstance(value, (types.FunctionType, type)):
            add(sys.modules.get(value.__module__))
        elif isinstance(value, (functools.partial, functools.partialmethod)):
            visit(value.func, depth + 1)
            visit(value.args, depth + 1)
            visit(value.keywords, depth + 1)
        elif isinstance(value, types.MethodType):
            visit(value.__func__, depth + 1)
            visit(value.__self__, depth + 1)
        elif isinstance(value, (staticmethod, classmethod)):
            visit(value.__func__, depth + 1)
        elif isinstance(value, (list, tuple, set, frozenset)):
            # an instance of a subclass, like a NamedTuple, is defined in another module
            add(sys.modules.get(type(value).__module__))
            for item in list(value):
                visit(item, depth + 1)
        elif isinstance(value, dict):
            add(sys.modules.get(type(value).__module__))
            for key, item in list(value.items()):
                visit(key, depth + 1)
                visit(item, depth + 1)
        else:
            module_name = type(value).__module__
            add(sys.modules.get(module_name))
            # don't walk into the state of objects from installed packages
            if not (is_root or module_name in modules or module_name == "__main__"):
                return
            state = getattr(value, "__dict__", None)
            if isinstance(state, dict):
                visit(state, depth + 1)
            for cls in type(value).__mro__:
                for name in getattr(cls, "__slots__", ()):
                    if isinstance(name, str) and hasattr(value, name):
                        visit(getattr(value, name), depth + 1)

    for obj in objects:
        for cls in type(obj).__mro__:
            add(sys.modules.get(cls.__module__))
        visit(obj, 0, is_root=True)
    if bound_hit:
        logger.warning(
            "The state of %s is too large to search all of it for local modules, so local "
            "modules that only its later values use may be missed and not available in the UDTF. "
            "Upload them with the 'snowpark.imports' option.",
            type(objects[0]).__name__ if objects else "the reader",
        )
    # the functions and classes of a module are pickled by reference to the modules defining them
    while pending:
        for value in list(vars(pending.pop()).values()):
            if isinstance(value, types.ModuleType):
                add(value)
            elif isinstance(value, (types.FunctionType, type)):
                add(sys.modules.get(value.__module__))
    return list(modules.values())


@contextmanager
def _pickle_by_value(extra_modules: Sequence[types.ModuleType] = ()):
    if not all(
        hasattr(cloudpickle, name)
        for name in (
            "list_registry_pickle_by_value",
            "register_pickle_by_value",
            "unregister_pickle_by_value",
        )
    ):
        raise ImportError(
            "Server-side reads of custom data sources require cloudpickle>=2.0, "
            f"but cloudpickle {cloudpickle.__version__} is installed."
        )
    with _pickle_by_value_lock:
        # don't unregister the modules the user registered themselves
        registered = cloudpickle.list_registry_pickle_by_value()
        modules = [
            m
            for m in list(_PICKLE_BY_VALUE_MODULES) + list(extra_modules)
            if m.__name__ not in registered
        ]
        for module in modules:
            cloudpickle.register_pickle_by_value(module)
        try:
            yield
        finally:
            for module in modules:
                cloudpickle.unregister_pickle_by_value(module)


def _dumps(obj: Any, description: str) -> bytes:
    try:
        return cloudpickle.dumps(obj, protocol=pickle.HIGHEST_PROTOCOL)
    except Exception as exc:
        raise TypeError(
            f"The {description} of a custom data source must be picklable, but pickling "
            f"{obj!r} failed: {exc!r}. Avoid holding connections, clients, locks or open files "
            "as attributes or in module-level variables; create them inside "
            "DataSourceReader.read() instead."
        ) from exc


class _PartitionReadError(Exception):
    """Raised for a failure of the user's ``read()`` before any data of the partition was output.
    It is retried like any other exception, and names the partition in the final error."""


class _UserReadError(Exception):
    """Wraps an error raised by the user's ``DataSourceReader.read()``, to tell it apart from
    errors raised by Snowpark when it validates and converts the data that ``read()`` yielded.
    """


def _call_user_read(reader: Any, partition: Any, partition_idx: int) -> Iterator[Any]:
    try:
        result = reader.read(partition)
    except Exception as exc:
        raise _UserReadError() from exc
    iterator = iterate_read_result(result, partition_idx)
    while True:
        try:
            item = next(iterator)
        except StopIteration:
            return
        except Exception as exc:
            raise _UserReadError() from exc
        yield item


class CustomPartitionReader:
    """The reader used by ``local_ingestion`` workers. It reads a partition with the user's
    ``DataSourceReader`` and converts the data to Arrow tables with the staging column types."""

    def __init__(
        self, pickled_reader: bytes, schema: StructType, batch_size: int
    ) -> None:
        self.pickled_reader = pickled_reader
        self.schema = schema
        self.batch_size = batch_size
        self._partition_idx = None
        # whether a Parquet buffer of the current partition was already produced
        self._produced_buffer = False
        self._stop_event = None

    def set_stop_event(self, stop_event: Optional[threading.Event]) -> None:
        """Called by the worker, so that ``read()`` notices that another partition has failed
        after each item instead of after each batch."""
        self._stop_event = stop_event

    def read(self, partition: Tuple[int, bytes]) -> Iterator["pyarrow.Table"]:
        partition_idx, pickled_partition = partition
        self._partition_idx = partition_idx
        self._produced_buffer = False
        # like in PySpark, each partition and each retry gets a fresh reader, so state that read()
        # keeps on the reader doesn't leak between them, or across threads
        reader = cloudpickle.loads(self.pickled_reader)
        matcher = FieldMatcher(self.schema)
        input_partition = cloudpickle.loads(pickled_partition)
        produced_output = False
        rows = []
        try:
            for item in _call_user_read(reader, input_partition, partition_idx):
                if self._stop_event is not None and self._stop_event.is_set():
                    # another partition failed, and the main thread raises its error
                    return
                if is_arrow_data(item):
                    if rows:
                        produced_output = True
                        yield rows_to_arrow_table(rows, matcher, partition_idx)
                        rows = []
                    table = arrow_to_staged_table(item, matcher, partition_idx)
                    # empty tables are not staged, so they don't make a retry unsafe
                    produced_output = produced_output or table.num_rows > 0
                    yield table
                else:
                    rows.append(to_row_tuple(item, matcher))
                    if len(rows) >= self.batch_size:
                        produced_output = True
                        yield rows_to_arrow_table(rows, matcher, partition_idx)
                        rows = []
            if rows:
                produced_output = True
                yield rows_to_arrow_table(rows, matcher, partition_idx)
        except _UserReadError as user_error:
            exc = user_error.__cause__
            if produced_output:
                # part of this partition may already be loaded, so a retry could duplicate rows
                raise SnowparkDataframeReaderException(
                    f"Failed to read partition {partition_idx} of the custom data source after part of "
                    f"it was loaded: {exc!r}"
                ) from exc
            raise _PartitionReadError(
                f"Failed to read partition {partition_idx} of the custom data source: {exc!r}"
            ) from exc
        except SnowparkDataframeReaderException:
            raise
        except Exception as exc:
            # the data yielded by read() is invalid, retrying won't help
            raise SnowparkDataframeReaderException(
                f"Failed to read partition {partition_idx} of the custom data source: {exc!r}"
            ) from exc

    def data_to_parquet_bytesio(self, table: "pyarrow.Table") -> Optional[BytesIO]:
        try:
            buffer = arrow_table_to_parquet_bytesio(table)
        except Exception as exc:
            if self._produced_buffer:
                # earlier data of this partition may already be loaded, so a retry could duplicate rows
                raise SnowparkDataframeReaderException(
                    f"Failed to write the data of partition {self._partition_idx} of the custom data "
                    f"source to Parquet after part of it was loaded: {exc!r}"
                ) from exc
            raise
        self._produced_buffer = self._produced_buffer or buffer is not None
        return buffer


def read_custom_data_source(
    session: "snowflake.snowpark.Session",
    data_source_cls: Type[DataSourceLike],
    options: Dict[str, Any],
    user_schema: Optional[Union[StructType, str]],
    _emit_ast: bool = True,
) -> "snowflake.snowpark.DataFrame":
    from snowflake.snowpark._internal.data_source.datasource_partitioner import (
        DataSourcePartitioner,
    )
    from snowflake.snowpark.mock._connection import MockServerConnection

    if isinstance(session._conn, MockServerConnection):
        # fail before the data source is called
        session._conn.log_not_supported_error(
            external_feature_name="DataFrameReader.load for custom data sources",
            raise_error=NotImplementedError,
        )

    start_time = time.perf_counter()
    user_options, engine_options = split_options(options)
    ignored_options = ignored_server_side_options(engine_options)
    if ignored_options:
        logger.warning(
            "The options %s only apply to server-side reads, so they are ignored: read() runs on "
            "the client. Set 'snowpark.external_access_integration' to read inside Snowflake.",
            ignored_options,
        )
    is_pyspark_source = is_pyspark_class(data_source_cls)
    data_source = data_source_cls(user_options)

    schema = user_schema if user_schema is not None else data_source.schema()
    # the schema passed to reader(), a pyspark.sql.types.StructType for PySpark data sources
    reader_schema = None
    if is_pyspark_struct_type(schema):
        if is_pyspark_source:
            reader_schema = schema
        schema = pyspark_struct_type_to_snowpark(schema)
    elif isinstance(schema, str):
        if is_pyspark_source:
            ddl = schema
            try:
                schema = DataSourcePartitioner.formatting_custom_schema(
                    spark_ddl_to_snowflake_ddl(ddl)
                )
            except ValueError as exc:
                raise ValueError(
                    f"The DDL schema {ddl!r} of {data_source_cls.__name__} is not valid: {exc}"
                ) from exc
        else:
            schema = DataSourcePartitioner.formatting_custom_schema(schema)
        if is_pyspark_source:
            # only the DDL strings of PySpark data sources follow Spark: a Snowpark StructType is
            # used as given, and the types of a PySpark StructType are converted by their names
            schema = with_spark_timestamp_semantics(schema)
    elif not isinstance(schema, StructType):
        raise TypeError(
            f"{data_source_cls.__name__}.schema() must return a StructType or a DDL string, got {schema!r}."
        )
    if is_pyspark_source:
        # a TIMESTAMP of a Snowpark schema follows the TIMESTAMP_TYPE_MAPPING of the session, which
        # the reader's schema can't know without a query, so it is TIMESTAMP_NTZ, the default of
        # the parameter, for the column and the reader's schema
        schema = with_spark_timestamp_semantics(schema, TimestampTimeZone.NTZ)
    validate_schema(schema)
    if reader_schema is None:
        reader_schema = to_pyspark_struct_type(schema) if is_pyspark_source else schema

    try:
        reader = data_source.reader(reader_schema)
    except NotImplementedError as exc:
        # only the base class of PySpark raises it, user code may raise it for other reasons
        if not (is_pyspark_source and defines_reader_in_pyspark(data_source_cls)):
            raise
        message = (
            f"{data_source_cls.__name__}.reader() is not implemented. Snowpark only supports "
            "batch reads of PySpark data sources"
        )
        if defines_streaming_reader(data_source_cls):
            message += ", and this data source only has streaming readers"
        raise NotImplementedError(message + ".") from exc
    if not callable(getattr(reader, "read", None)):
        raise TypeError(
            f"{data_source_cls.__name__}.reader() must return a DataSourceReader, got {reader!r}."
        )
    partitions = _get_partitions(reader)

    telemetry_json_string = defaultdict()
    telemetry_json_string["function_name"] = DATA_SOURCE_CUSTOM_SIGNATURE
    telemetry_json_string["ingestion_mode"] = (
        "udtf_ingestion" if engine_options.use_udtf_ingestion else "local_ingestion"
    )
    telemetry_json_string["num_partitions"] = len(partitions)
    statement_params = {STATEMENT_PARAMS_DATA_SOURCE_CUSTOM: "1"}

    if engine_options.use_udtf_ingestion:
        df = _udtf_ingestion(
            session,
            reader,
            partitions,
            schema,
            engine_options,
            statement_params,
            requires_pyspark=is_pyspark_source,
            _emit_ast=_emit_ast,
        )
    else:
        df = _local_ingestion(
            session,
            reader,
            partitions,
            schema,
            engine_options,
            statement_params,
            telemetry_json_string,
            _emit_ast,
        )

    telemetry_json_string["end_to_end_duration"] = time.perf_counter() - start_time
    session._conn._telemetry_client.send_data_source_perf_telemetry(
        telemetry_json_string
    )
    set_api_call_source(df, DATA_SOURCE_CUSTOM_SIGNATURE)
    return df


def _get_partitions(reader: Any) -> List[Any]:
    """Returns the partitions of the reader. Like in PySpark, a reader that doesn't implement
    ``partitions()`` or returns no partitions has a single partition, and ``read()`` is called
    with ``None``."""
    partitions = getattr(reader, "partitions", None)
    if partitions is None:
        return [None]
    try:
        result = partitions()
        if result is None or isinstance(result, (str, bytes, dict)):
            raise TypeError(
                f"DataSourceReader.partitions() must return a list of InputPartition objects, got {result!r}."
            )
        try:
            result = list(result)
        except TypeError:
            raise TypeError(
                f"DataSourceReader.partitions() must return a list of InputPartition objects, got {result!r}."
            ) from None
    except NotImplementedError:
        return [None]
    for partition in result:
        if not (
            isinstance(partition, InputPartition)
            or is_pyspark_input_partition(partition)
        ):
            raise TypeError(
                "DataSourceReader.partitions() must return a list of InputPartition objects, "
                f"got an element {partition!r}."
            )
    return result or [None]


def _local_ingestion(
    session: "snowflake.snowpark.Session",
    reader: Any,
    partitions: List[Any],
    schema: StructType,
    engine_options: EngineOptions,
    statement_params: Dict[str, str],
    telemetry_json_string: Dict[str, Any],
    _emit_ast: bool,
) -> "snowflake.snowpark.DataFrame":
    from snowflake.snowpark._internal.options import installed_pyarrow

    if not installed_pyarrow:
        raise ImportError(
            "pyarrow is required to read custom data sources. Install it with "
            "'pip install \"snowflake-snowpark-python[pandas]\"'."
        )

    pickled_reader = _dumps(reader, "DataSourceReader")
    pickled_partitions = [
        (idx, _dumps(partition, "InputPartition"))
        for idx, partition in enumerate(partitions)
    ]

    snowflake_table_name = random_name_for_temp_object(TempObjectType.TABLE)
    snowflake_stage_name = random_name_for_temp_object(TempObjectType.STAGE)
    create_data_source_table_and_stage(
        session=session,
        schema=staging_schema(schema),
        snowflake_table_name=snowflake_table_name,
        snowflake_stage_name=snowflake_stage_name,
        statements_params_for_telemetry=statement_params,
    )
    local_ingestion(
        session=session,
        create_reader=functools.partial(
            CustomPartitionReader,
            pickled_reader,
            schema,
            engine_options.batch_size,
        ),
        partitions=pickled_partitions,
        max_workers=min(engine_options.max_workers, len(partitions)),
        snowflake_stage_name=snowflake_stage_name,
        snowflake_table_name=snowflake_table_name,
        statements_params_for_telemetry=statement_params,
        telemetry_json_string=telemetry_json_string,
        fetch_with_process=engine_options.fetch_with_process,
        _emit_ast=_emit_ast,
    )
    df = session.table(snowflake_table_name, _emit_ast=_emit_ast)
    return cast_staged_columns(df, schema, _emit_ast)


def _build_udtf_handler(
    pickled_reader: bytes, pickled_partitions: bytes, schema: StructType
) -> type:
    # The handler only references cloudpickle and the modules in _PICKLE_BY_VALUE_MODULES,
    # so that it can be unpickled with any Snowpark version in Snowflake.
    matcher = FieldMatcher(schema)
    converters = udtf_row_converters(schema)
    # the partitions are unpickled once per process. The cache belongs to this handler class, so
    # that other UDTFs in the same process don't share it.
    cache = {}

    def load(pickled: bytes) -> Any:
        try:
            return cloudpickle.loads(pickled)
        except ModuleNotFoundError as exc:
            # installed packages are pickled by reference, so they must be available in the UDTF
            raise ModuleNotFoundError(
                f"{exc}. The custom data source reader uses the package '{exc.name}', which is "
                "not available in the UDTF. If it is an installed package, add it to the "
                "'snowpark.packages' option (with 'snowpark.artifact_repository' for packages "
                "from PyPI). If it is a local module, upload it with the 'snowpark.imports' "
                "option.",
                name=exc.name,
            ) from exc

    class CustomDataSourceIngestion:
        def __init__(self) -> None:
            # unpickled here to fail early, and the reader is used for the first partition
            self._reader = load(pickled_reader)
            if "partitions" not in cache:
                cache["partitions"] = load(pickled_partitions)

        def process(self, partition_idx: int):
            # like in PySpark, each partition gets a fresh reader
            reader = self._reader if self._reader is not None else load(pickled_reader)
            self._reader = None
            try:
                # a copy, so that changes that read() makes to the partition don't leak into a
                # retry of the partition in the same process
                partition = copy.deepcopy(cache["partitions"][partition_idx])
                yield from udtf_rows(
                    iterate_read_result(reader.read(partition), partition_idx),
                    matcher,
                    converters,
                    partition_idx,
                )
            except Exception as exc:
                raise RuntimeError(
                    f"Failed to read partition {partition_idx} of the custom data source: {exc!r}"
                ) from exc

    return CustomDataSourceIngestion


def _resolve_udtf_packages(
    packages: Optional[List[str]], requires_pyspark: bool = False
) -> List[str]:
    packages = list(packages or [])
    names = {
        re.split(r"[\s<>=!~\[;]", p.strip(), maxsplit=1)[0].lower() for p in packages
    }
    required = [_SNOWPARK_PACKAGE] + ([PYSPARK_PACKAGE] if requires_pyspark else [])
    packages.extend(p for p in required if p not in names)
    return packages


def _dumps_reader_and_partitions(
    reader: Any, partitions: List[Any]
) -> Tuple[bytes, bytes]:
    """Pickles the reader, and all the partitions together, so that the definitions of their
    classes are in the pickle once and not once per partition."""
    pickled_reader = _dumps(reader, "DataSourceReader")
    try:
        pickled_partitions = cloudpickle.dumps(
            list(partitions), protocol=pickle.HIGHEST_PROTOCOL
        )
    except Exception:
        # pickle them one by one to name the partition that fails
        for idx, partition in enumerate(partitions):
            _dumps(partition, f"InputPartition at index {idx}")
        # every partition is picklable alone, but not together
        pickled_partitions = _dumps(list(partitions), "InputPartitions")
    size = len(pickled_reader) + len(pickled_partitions)
    if size > _MAX_PICKLED_STATE_BYTES:
        raise SnowparkDataframeReaderException(
            f"The pickled reader and partitions of the custom data source are {size} bytes, more "
            f"than the limit of {_MAX_PICKLED_STATE_BYTES} bytes of server-side reads. A partition "
            "should describe the data to read, such as file paths, page numbers or key ranges, "
            "rather than contain it. Read the data in DataSourceReader.read()."
        )
    return pickled_reader, pickled_partitions


def _udtf_ingestion(
    session: "snowflake.snowpark.Session",
    reader: Any,
    partitions: List[Any],
    schema: StructType,
    engine_options: EngineOptions,
    statement_params: Dict[str, str],
    requires_pyspark: bool = False,
    _emit_ast: bool = False,
) -> "snowflake.snowpark.DataFrame":
    # readers and partitions of PySpark data sources are unpickled with PySpark in the UDTF
    requires_pyspark = requires_pyspark or uses_pyspark([reader] + list(partitions))
    local_modules = _local_modules_of(
        [reader] + list(partitions), engine_options.imports
    )
    try:
        with _pickle_by_value(local_modules):
            pickled_reader, pickled_partitions = _dumps_reader_and_partitions(
                reader, partitions
            )
    except TypeError:
        if not local_modules:
            raise
        # a module-level variable of a local module may not be picklable by value, for
        # example a lock, so pickle the modules by reference, which requires uploading them
        # with 'snowpark.imports'
        try:
            with _pickle_by_value([]):
                pickled_reader, pickled_partitions = _dumps_reader_and_partitions(
                    reader, partitions
                )
        except TypeError:
            # pickling by reference fails too, so the reader or a partition is not picklable,
            # which the error of this attempt names
            raise
        logger.warning(
            "Pickling the local modules %s by value failed, so they are pickled by reference. "
            "Upload them with the 'snowpark.imports' option, so that they are available in the UDTF.",
            [m.__name__ for m in local_modules],
        )
        local_modules = []

    partitions_table = random_name_for_temp_object(TempObjectType.TABLE)
    session.create_dataframe(
        [[idx] for idx in range(len(partitions))],
        schema=StructType(
            [
                StructField(_PARTITION_IDX_COLUMN, LongType(), False),
            ]
        ),
        _emit_ast=False,
    ).write.save_as_table(
        partitions_table,
        table_type="temp",
        statement_params=statement_params,
        _emit_ast=False,
    )

    udtf_name = random_name_for_temp_object(TempObjectType.TABLE_FUNCTION)
    with _pickle_by_value(local_modules):
        session.udtf.register(
            _build_udtf_handler(pickled_reader, pickled_partitions, schema),
            output_schema=udtf_output_schema(schema),
            input_types=[LongType()],
            name=udtf_name,
            is_permanent=False,
            packages=_resolve_udtf_packages(engine_options.packages, requires_pyspark),
            # the local version of Snowpark, which is added here, may not be available in Snowflake
            # yet. Don't warn about it, unless the user lists packages that are checked too.
            _suppress_local_package_warnings=not engine_options.packages
            and not requires_pyspark,
            imports=engine_options.imports,
            artifact_repository=engine_options.artifact_repository,
            external_access_integrations=[engine_options.external_access_integration],
            secrets=engine_options.secrets,
            statement_params=statement_params,
            _emit_ast=False,
        )

    # qualified, because a column of the schema can be named like a column of the partitions table
    # quoted, so that columns named like keywords, such as ORDER, are valid
    columns = ", ".join(
        f"{_UDTF_ALIAS}.{quote_name(field.name)}" for field in schema.fields
    )
    query = (
        f"SELECT {columns} FROM {partitions_table} AS {_PARTITIONS_ALIAS}, "
        f"TABLE({udtf_name}({_PARTITIONS_ALIAS}.{_PARTITION_IDX_COLUMN}) "
        f"OVER (PARTITION BY {_PARTITIONS_ALIAS}.{_PARTITION_IDX_COLUMN})) AS {_UDTF_ALIAS} "
        f"{DATA_SOURCE_CUSTOM_SQL_COMMENT}"
    )
    df = cast_udtf_output_columns(
        session.sql(query, _emit_ast=_emit_ast), schema, _emit_ast
    )
    return BaseDriver.keep_nullable_attributes(df, schema)
