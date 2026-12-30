#!/usr/bin/env python3
#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import array
import contextlib
import datetime
import decimal
import functools
import hashlib
import heapq
import importlib.metadata
import io
import itertools
import logging
import numbers
import os
import platform
import random
import re
import string
import sys
import sysconfig
import time
import threading
import traceback
import uuid
import zipfile
from enum import Enum, IntEnum, auto, unique
from functools import lru_cache, wraps
from itertools import count
from json import JSONEncoder
from time import perf_counter
from random import Random
from types import ModuleType
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    Literal,
    NamedTuple,
    Optional,
    Set,
    Tuple,
    Type,
    Union,
    TypeVar,
)

import snowflake.snowpark
import snowflake.snowpark._internal.options as snowpark_options
from snowflake.connector.constants import FIELD_ID_TO_NAME
from snowflake.connector.cursor import ResultMetadata, SnowflakeCursor
from snowflake.connector.description import OPERATING_SYSTEM, PLATFORM
from snowflake.connector.version import VERSION as connector_version
from snowflake.snowpark._internal.error_message import SnowparkClientExceptionMessages
from snowflake.snowpark._internal.options import installed_pandas
from snowflake.snowpark.row import Row
from snowflake.snowpark.version import VERSION as snowpark_version

# Re-exported for MockedSnowflakeConnection and other existing callers.
IS_V5_DRIVER = snowpark_options.IS_V5_DRIVER


if TYPE_CHECKING:
    from snowflake.snowpark._internal.analyzer.snowflake_plan import (
        SnowflakePlan,
        Query,
        QueryLineInterval,
    )
    from snowflake.snowpark._internal.analyzer.select_statement import Selectable
    from snowflake.snowpark.types import TimestampTimeZone
    from snowflake.snowpark._internal.df_trace import TraceNode

    try:
        from snowflake.connector.cursor import ResultMetadataV2
    except ImportError:
        ResultMetadataV2 = ResultMetadata

_logger = logging.getLogger("snowflake.snowpark")

STAGE_PREFIX = "@"
SNOWURL_PREFIX = "snow://"
RELATIVE_PATH_PREFIX = "/"
SNOWFLAKE_PATH_PREFIXES = [
    STAGE_PREFIX,
    SNOWURL_PREFIX,
]
SNOWFLAKE_PATH_PREFIXES_FOR_GET = SNOWFLAKE_PATH_PREFIXES + [
    RELATIVE_PATH_PREFIX,
]

# Scala uses 3 but this can be larger. Consider allowing users to configure it.
QUERY_TAG_TRACEBACK_LIMIT = 3

# https://docs.snowflake.com/en/sql-reference/identifiers-syntax.html
SNOWFLAKE_UNQUOTED_ID_PATTERN = r"([a-zA-Z_][\w\$]{0,255})"
SNOWFLAKE_QUOTED_ID_PATTERN = '("([^"]|""){1,255}")'
SNOWFLAKE_ID_PATTERN = (
    f"({SNOWFLAKE_UNQUOTED_ID_PATTERN}|{SNOWFLAKE_QUOTED_ID_PATTERN})"
)
SNOWFLAKE_CASE_INSENSITIVE_QUOTED_ID_PATTERN = r'("([A-Z_][A-Z0-9_\$]{0,255})")'
SNOWFLAKE_CASE_INSENSITIVE_UNQUOTED_SUFFIX_PATTERN = r"([a-zA-Z0-9_\$]{0,255})"

# Valid name can be:
#   identifier
#   identifier.identifier
#   identifier.identifier.identifier
#   identifier..identifier
SNOWFLAKE_OBJECT_RE_PATTERN = re.compile(
    f"^(({SNOWFLAKE_ID_PATTERN}\\.){{0,2}}|({SNOWFLAKE_ID_PATTERN}\\.\\.)){SNOWFLAKE_ID_PATTERN}$"
)

SNOWFLAKE_CASE_INSENSITIVE_QUOTED_ID_RE_PATTERN = re.compile(
    SNOWFLAKE_CASE_INSENSITIVE_QUOTED_ID_PATTERN
)
SNOWFLAKE_CASE_INSENSITIVE_UNQUOTED_SUFFIX_RE_PATTERN = re.compile(
    SNOWFLAKE_CASE_INSENSITIVE_UNQUOTED_SUFFIX_PATTERN
)

# "%?" is for table stage
SNOWFLAKE_STAGE_NAME_PATTERN = f"(%?{SNOWFLAKE_ID_PATTERN})"

# Prefix for allowed temp object names in stored proc
TEMP_OBJECT_NAME_PREFIX = "SNOWPARK_TEMP_"
ALPHANUMERIC = string.digits + string.ascii_lowercase

# select and CTE (https://docs.snowflake.com/en/sql-reference/constructs/with.html) are select statements in Snowflake.
SNOWFLAKE_SELECT_SQL_PREFIX_PATTERN = re.compile(
    r"^(\s|\()*(select|with)", re.IGNORECASE
)

# Anonymous stored procedures: https://docs.snowflake.com/en/sql-reference/sql/call-with
SNOWFLAKE_ANONYMOUS_CALL_WITH_PATTERN = re.compile(
    r"^\s*with\s+\w+\s+as\s+procedure", re.IGNORECASE
)

# A set of widely-used packages,
# whose names in pypi are different from their package name
PACKAGE_NAME_TO_MODULE_NAME_MAP = {
    "absl-py": "absl",
    "async-timeout": "async_timeout",
    "attrs": "attr",
    "brotlipy": "brotli",
    "charset-normalizer": "charset_normalizer",
    "google-auth": "google.auth",
    "google-auth-oauthlib": "google_auth_oauthlib",
    "google-pasta": "pasta",
    "grpcio": "grpc",
    "importlib-metadata": "importlib_metadata",
    "ncurses": "curses",
    "py-xgboost": "xgboost",
    "pyasn1-modules": "pyasn1_modules",
    "pyjwt": "jwt",
    "pyopenssl": "OpenSSL",
    "pysocks": "socks",
    "python-dateutil": "dateutil",
    "python-flatbuffers": "flatbuffers",
    "pytorch": "torch",
    "pyyaml": "yaml",
    "requests-oauthlib": "requests_oauthlib",
    "scikit-learn": "sklearn",
    "sqlite": "sqlite3",
    "tensorboard-plugin-wit": "tensorboard_plugin_wit",
    "tensorflow-estimator": "tensorflow_estimator",
    "typing-extensions": "typing_extensions",
}

MODULE_NAME_TO_PACKAGE_NAME_MAP = {
    v: k for k, v in PACKAGE_NAME_TO_MODULE_NAME_MAP.items()
}


def module_to_requirement(module: ModuleType) -> str:
    """The requirement that pins the locally installed version of an imported module."""
    package_name = MODULE_NAME_TO_PACKAGE_NAME_MAP.get(module.__name__, module.__name__)
    return f"{package_name}=={importlib.metadata.version(package_name)}"


GENERATED_PY_FILE_EXT = (".pyc", ".pyo", ".pyd", ".pyi")

INFER_SCHEMA_FORMAT_TYPES = ("PARQUET", "ORC", "AVRO", "JSON", "CSV")

COPY_INTO_TABLE_COPY_OPTIONS = {
    "ON_ERROR",
    "SIZE_LIMIT",
    "PURGE",
    "RETURN_FAILED_ONLY",
    "MATCH_BY_COLUMN_NAME",
    "ENFORCE_LENGTH",
    "TRUNCATECOLUMNS",
    "FORCE",
    "LOAD_UNCERTAIN_FILES",
    "INCLUDE_METADATA",
    "LOAD_MODE",
    "INFER_NESTED_TYPES",
    "CLUSTER_AT_INGEST_TIME",
}

# Copy options of the reader that are ignored with a SELECT or a column list, as
# COPY INTO <table> rejects them there.
COPY_INTO_TABLE_READER_OPTIONS_IGNORED_WITH_SELECT = (
    "MATCH_BY_COLUMN_NAME",
    "INFER_NESTED_TYPES",
)

# Pairs of options that COPY INTO <table> rejects together, and whether it does so only
# if both are turned on. The other pairs set the same thing, so any two values conflict.
COPY_INTO_TABLE_CONFLICTING_OPTIONS = (
    ("SKIP_HEADER", "PARSE_HEADER", True),
    ("IGNORE_UTF8_ERRORS", "REPLACE_INVALID_CHARACTERS", True),
    ("COMPRESSION", "SNAPPY_COMPRESSION", False),
    ("TRUNCATECOLUMNS", "ENFORCE_LENGTH", False),
)

COPY_INTO_LOCATION_COPY_OPTIONS = {
    "OVERWRITE",
    "SINGLE",
    "MAX_FILE_SIZE",
    "INCLUDE_QUERY_ID",
    "DETAILED_OUTPUT",
}

NON_FORMAT_TYPE_OPTIONS = {
    "PATTERN",
    "VALIDATION_MODE",
    "FILE_FORMAT",
    "FORMAT_NAME",
    "FILES",
    # The following are not copy into SQL command options but client side options.
    "INFER_SCHEMA",
    "INFER_SCHEMA_OPTIONS",
    "SAMPLING_RATIO",
    "FORMAT_TYPE_OPTIONS",
    "TARGET_COLUMNS",
    "TRANSFORMATIONS",
    "COPY_OPTIONS",
    "ENFORCE_EXISTING_FILE_FORMAT",
    "TRY_CAST",
}

XML_ROW_TAG_STRING = "ROWTAG"
XML_ROW_DATA_COLUMN_NAME = "ROW_DATA"
XML_READER_FILE_PATH = os.path.join(os.path.dirname(__file__), "xml_reader.py")
XML_SCHEMA_INFERENCE_FILE_PATH = os.path.join(
    os.path.dirname(__file__), "xml_schema_inference.py"
)
XML_READER_API_SIGNATURE = "DataFrameReader.xml[rowTag]"
XML_READER_SQL_COMMENT = f"/* Python:snowflake.snowpark.{XML_READER_API_SIGNATURE} */"

# Map of XPath return types to handler function names
XPATH_HANDLER_MAP = {
    "array": "xpath_array_handler",
    "string": "xpath_string_handler",
    "boolean": "xpath_boolean_handler",
    "int": "xpath_int_handler",
    "float": "xpath_float_handler",
}
XPATH_HANDLERS_FILE_PATH = os.path.join(os.path.dirname(__file__), "xpath_handlers.py")

QUERY_TAG_STRING = "QUERY_TAG"
SKIP_LEVELS_TWO = (
    2  # limit traceback to return up to 2 stack trace entries from traceback object tb
)
SKIP_LEVELS_THREE = (
    3  # limit traceback to return up to 3 stack trace entries from traceback object tb
)
TEMPORARY_STRING = "TEMPORARY"
SCOPED_TEMPORARY_STRING = "SCOPED TEMPORARY"

SUPPORTED_TABLE_TYPES = ["temp", "temporary", "transient"]


class TempObjectType(Enum):
    TABLE = "TABLE"
    VIEW = "VIEW"
    STAGE = "STAGE"
    FUNCTION = "FUNCTION"
    FILE_FORMAT = "FILE_FORMAT"
    QUERY_TAG = "QUERY_TAG"
    COLUMN = "COLUMN"
    PROCEDURE = "PROCEDURE"
    TABLE_FUNCTION = "TABLE_FUNCTION"
    DYNAMIC_TABLE = "DYNAMIC_TABLE"
    AGGREGATE_FUNCTION = "AGGREGATE_FUNCTION"
    CTE = "CTE"


# More info about all allowed aliases here:
# https://docs.snowflake.com/en/sql-reference/functions-date-time#label-supported-date-time-parts

DATETIME_PART_TO_ALIASES = {
    "year": {"year", "y", "yy", "yyy", "yyyy", "yr", "years", "yrs"},
    "quarter": {"quarter", "q", "qtr", "qtrs", "quarters"},
    "month": {"month", "mm", "mon", "mons", "months"},
    "week": {"week", "w", "wk", "weekofyear", "woy", "wy"},
    "day": {"day", "d", "dd", "days", "dayofmonth"},
    "hour": {"hour", "h", "hh", "hr", "hours", "hrs"},
    "minute": {"minute", "m", "mi", "min", "minutes", "mins"},
    "second": {"second", "s", "sec", "seconds", "secs"},
    "millisecond": {"millisecond", "ms", "msec", "milliseconds"},
    "microsecond": {"microsecond", "us", "usec", "microseconds"},
    "nanosecond": {
        "nanosecond",
        "ns",
        "nsec",
        "nanosec",
        "nsecond",
        "nanoseconds",
        "nanosecs",
        "nseconds",
    },
    "dayofweek": {"dayofweek", "weekday", "dow", "dw"},
    "dayofweekiso": {"dayofweekiso", "weekday_iso", "dow_iso", "dw_iso"},
    "dayofyear": {"dayofyear", "yearday", "doy", "dy"},
    "weekiso": {"weekiso", "week_iso", "weekofyeariso", "weekofyear_iso"},
    "yearofweek": {"yearofweek"},
    "yearofweekiso": {"yearofweekiso"},
    "epoch_second": {"epoch_second", "epoch", "epoch_seconds"},
    "epoch_millisecond": {"epoch_millisecond", "epoch_milliseconds"},
    "epoch_microsecond": {"epoch_microsecond", "epoch_microseconds"},
    "epoch_nanosecond": {"epoch_nanosecond", "epoch_nanoseconds"},
    "timezone_hour": {"timezone_hour", "tzh"},
    "timezone_minute": {"timezone_minute", "tzm"},
}

DATETIME_PARTS = set(DATETIME_PART_TO_ALIASES.keys())
ALIASES_TO_DATETIME_PART = {
    v: k for k, l in DATETIME_PART_TO_ALIASES.items() for v in l
}
DATETIME_ALIASES = set(ALIASES_TO_DATETIME_PART.keys())


def unalias_datetime_part(part):
    lowered_part = part.lower()
    if lowered_part in DATETIME_ALIASES:
        return ALIASES_TO_DATETIME_PART[lowered_part]
    else:
        raise ValueError(f"{part} is not a recognized date or time part.")


def parse_duration_string(duration: str) -> Tuple[int, str]:
    length, unit = duration.split(" ")
    length = int(length)
    unit = unalias_datetime_part(unit)
    return length, unit


def validate_object_name(name: str):
    if not SNOWFLAKE_OBJECT_RE_PATTERN.match(name):
        raise SnowparkClientExceptionMessages.GENERAL_INVALID_OBJECT_NAME(name)


def validate_stage_location(stage_location: str) -> str:
    stage_location = stage_location.strip()
    if not stage_location:
        raise ValueError(
            "stage_location cannot be empty. It must be a full stage path with prefix and file name like @mystage/stage/prefix/filename"
        )
    if stage_location[-1] == "/":
        raise ValueError(
            "stage_location should end with target filename like @mystage/prefix/stage/filename"
        )
    return stage_location


@lru_cache
def get_version() -> str:
    return ".".join([str(d) for d in snowpark_version if d is not None])


@lru_cache
def get_python_version() -> str:
    return platform.python_version()


@lru_cache
def get_python_runtime_version() -> str:
    """Returns the Snowflake ``RUNTIME_VERSION`` matching this interpreter, e.g. ``3.13``, or ``3.14t`` for a
    free-threaded build."""
    # Keyed on the build rather than sys._is_gil_enabled(), which flips to True once any extension that is
    # not marked free-threading safe is imported.
    free_threaded_suffix = "t" if sysconfig.get_config_var("Py_GIL_DISABLED") else ""
    return f"{sys.version_info[0]}.{sys.version_info[1]}{free_threaded_suffix}"


@lru_cache
def is_interactive() -> bool:
    return hasattr(sys, "ps1") or sys.flags.interactive or "snowbook" in sys.modules


@lru_cache
def get_connector_version() -> str:
    return ".".join([str(d) for d in connector_version if d is not None])


@lru_cache
def get_os_name() -> str:
    return platform.system()


@lru_cache
def get_application_name() -> str:
    return "PythonSnowpark"


def is_single_quoted(name: str) -> bool:
    return name.startswith(SINGLE_QUOTE) and name.endswith(SINGLE_QUOTE)


def is_snowflake_quoted_id_case_insensitive(name: str) -> bool:
    return SNOWFLAKE_CASE_INSENSITIVE_QUOTED_ID_RE_PATTERN.fullmatch(name) is not None


def is_snowflake_unquoted_suffix_case_insensitive(name: str) -> bool:
    return (
        SNOWFLAKE_CASE_INSENSITIVE_UNQUOTED_SUFFIX_RE_PATTERN.fullmatch(name)
        is not None
    )


def unwrap_single_quote(name: str) -> str:
    new_name = name.strip()
    if is_single_quoted(new_name):
        new_name = new_name[1:-1]
    new_name = new_name.replace("\\'", "'")
    return new_name


def escape_single_quotes(input_str):
    return input_str.replace("'", r"\'")


def escape_quotes_and_backslashes(input_str: str) -> str:
    """Escape a value for embedding inside a single-quoted SQL string literal.

    Snowflake treats backslash as an escape character inside string literals, so
    escaping only single quotes is not enough: a value such as ``\\'`` would
    otherwise be emitted as ``\\\\'``, which decodes to a literal backslash
    followed by a quote that terminates the literal early and produces invalid
    SQL. We escape backslashes first (``\\`` -> ``\\\\``) and then single quotes
    by doubling them (``'`` -> ``''``) so the value is always emitted as literal
    data.

    A value that contains neither a backslash nor a single quote is returned
    unchanged, so values without special characters produce identical SQL to
    before.
    """
    return input_str.replace("\\", "\\\\").replace("'", "''")


# Matches a value in which every single quote is already doubled (''); every
# other character -- including backslash -- is treated as ordinary. A value that
# fully matches already follows the historical "double your own single quotes"
# contract for VARIANT/OBJECT subfield keys, so its quotes must not be doubled
# again.
_ALL_SINGLE_QUOTES_DOUBLED = re.compile(r"(?:[^']|'')*")


def escape_subfield_key(field: str) -> str:
    """Escape a VARIANT/OBJECT subfield key for a single-quoted SQL literal
    without breaking the historical "double your own single quotes" contract.

    ``Column.__getitem__`` previously emitted the key verbatim between single
    quotes, so callers were expected to double any single quote themselves (see
    ``tests/integ/scala/test_column_suite.py::test_subfield``). To keep that
    behavior working while still preventing an unescaped quote from terminating
    the literal early:

    * If every single quote in ``field`` is already doubled, the key is assumed
      to follow the historical contract; its quotes are left as-is and only
      backslashes are escaped (so ``\\t``/``\\n`` are applied literally rather
      than interpreted). This is byte-identical to the old output for such keys.
    * Otherwise the key contains a lone single quote -- previously this produced
      malformed SQL or allowed the literal to be terminated early -- and it is
      fully escaped via :func:`escape_quotes_and_backslashes`.

    Either way the emitted literal is well-formed, so a caller-controlled key can
    no longer break out of it.
    """
    if _ALL_SINGLE_QUOTES_DOUBLED.fullmatch(field):
        return field.replace("\\", "\\\\")
    return escape_quotes_and_backslashes(field)


def is_sql_select_statement(sql: str) -> bool:
    return (
        SNOWFLAKE_SELECT_SQL_PREFIX_PATTERN.match(sql) is not None
        and SNOWFLAKE_ANONYMOUS_CALL_WITH_PATTERN.match(sql) is None
    )


def normalize_path(path: str, is_local: bool) -> str:
    """
    Get a normalized path of a local file or remote stage location for PUT/GET commands.
    If there are any special characters including spaces in the path, it needs to be
    quoted with single quote. For example, 'file:///tmp/load data' for a path containing
    a directory named "load data". Therefore, if `path` is already wrapped by single quotes,
    we do nothing.
    """
    prefixes = ["file://"] if is_local else SNOWFLAKE_PATH_PREFIXES_FOR_GET
    if is_single_quoted(path):
        return path
    if is_local and OPERATING_SYSTEM == "Windows":
        path = path.replace("\\", "/")
    # Escape the backslash before the single quote so the path stays a single
    # Snowflake string literal; the reverse order would let an escaped quote
    # close the literal early and produce invalid SQL. Constants keep the
    # replacements readable (no Python escape double-counting).
    BACKSLASH = "\\"
    SINGLE_QUOTE = "'"
    path = (
        path.strip()
        .replace(BACKSLASH, BACKSLASH * 2)  # \  ->  \\
        .replace(SINGLE_QUOTE, BACKSLASH + SINGLE_QUOTE)  # '  ->  \'
    )
    if not any(path.startswith(prefix) for prefix in prefixes):
        path = f"{prefixes[0]}{path}"
    return f"'{path}'"


def is_cloud_path(path: str) -> bool:
    return (
        path.startswith("s3://")
        or path.startswith("s3china://")
        or path.startswith("s3gov://")
        or path.startswith("azure://")
        or path.startswith("gcs://")
    )


def warn_session_config_update_in_multithreaded_mode(config: str) -> None:
    if threading.active_count() > 1:
        _logger.warning(
            "You might have more than one threads sharing the Session object trying to update "
            f"{config}. Updating this while other tasks are running can potentially cause "
            "unexpected behavior. Please update the session configuration before starting the threads."
        )


def normalize_remote_file_or_dir(name: str) -> str:
    return normalize_path(name, is_local=False)


def normalize_local_file(file: str) -> str:
    return normalize_path(file, is_local=True)


def split_path(path: str) -> Tuple[str, str]:
    """Split a file path into directory and file name."""
    path = unwrap_single_quote(path)
    return path.rsplit("/", maxsplit=1)


def unwrap_stage_location_single_quote(name: str) -> str:
    new_name = unwrap_single_quote(name)
    if any(new_name.startswith(prefix) for prefix in SNOWFLAKE_PATH_PREFIXES_FOR_GET):
        return new_name
    return f"{STAGE_PREFIX}{new_name}"


def get_local_file_path(file: str) -> str:
    trim_file = file.strip()
    if is_single_quoted(trim_file):
        trim_file = trim_file[1:-1]  # remove the pair of single quotes
    if trim_file.startswith("file://"):
        return trim_file[7:]  # remove "file://"
    return trim_file


def get_udf_upload_prefix(udf_name: str) -> str:
    """Get the valid stage prefix when uploading a UDF."""
    if re.match("[\\w]+$", udf_name):
        return udf_name
    else:
        return "{}_{}".format(re.sub("\\W", "", udf_name), abs(hash(udf_name)))


def random_number() -> int:
    """Get a random unsigned integer."""
    return random.randint(0, 2**31)


@contextlib.contextmanager
def zip_file_or_directory_to_stream(
    path: str,
    leading_path: Optional[str] = None,
    add_init_py: bool = False,
    ignore_generated_py_file: bool = True,
) -> IO[bytes]:
    """Compresses the file or directory as a zip file to a binary stream.
    Args:
        path: The absolute path to a file or directory.
        leading_path: This argument is used to determine where directory should
            start in the zip file. Basically, this argument works as the role
            of `start` argument in os.path.relpath(path, start), i.e.,
            absolute path = [leading path]/[relative path]. For example,
            when the path is "/tmp/dir1/dir2/test.py", and the leading path
            is "/tmp/dir1", the generated filesystem structure in the zip file
            will be "dir2/test.py". The leading path will compose a namespace package
            that is used for zipimport on the server side.
        ignore_generated_py_file: Whether to ignore some generated python files
            in the directory.

    Returns:
        A byte stream.
    """
    if not os.path.exists(path):
        raise FileNotFoundError(f"{path} is not found")
    if leading_path and not path.startswith(leading_path):
        raise ValueError(f"{leading_path} doesn't lead to {path}")
    # if leading_path is not provided, just use the parent path,
    # and the compression will start from the parent directory
    start_path = leading_path if leading_path else os.path.join(path, "..")

    input_stream = io.BytesIO()
    with zipfile.ZipFile(
        input_stream, mode="w", compression=zipfile.ZIP_DEFLATED
    ) as zf:
        # Write the folders on the leading path to the zip file to build a namespace package
        cur_path = os.path.dirname(path)
        while os.path.realpath(cur_path) != os.path.realpath(start_path):
            # according to .zip file format specification, only / is valid
            zf.writestr(f"{os.path.relpath(cur_path, start_path)}/", "")
            cur_path = os.path.dirname(cur_path)

        if os.path.isdir(path):
            for dirname, _, files in os.walk(path):
                # ignore __pycache__
                if ignore_generated_py_file and "__pycache__" in dirname:
                    continue
                zf.write(dirname, os.path.relpath(dirname, start_path))
                for file in files:
                    # ignore generated python files
                    if ignore_generated_py_file and file.endswith(
                        GENERATED_PY_FILE_EXT
                    ):
                        continue
                    filename = os.path.join(dirname, file)
                    zf.write(filename, os.path.relpath(filename, start_path))
        else:
            zf.write(path, os.path.relpath(path, start_path))

    yield input_stream
    input_stream.close()


def parse_positional_args_to_list(*inputs: Any) -> List:
    """Convert the positional arguments to a list."""
    if len(inputs) == 1:
        return (
            [*inputs[0]] if isinstance(inputs[0], (list, tuple, set)) else [inputs[0]]
        )
    else:
        return [*inputs]


def parse_positional_args_to_list_variadic(*inputs: Any) -> Tuple[List, bool]:
    """Convert the positional arguments to a list, indicating whether to treat the argument list as a variadic list."""
    if len(inputs) == 1 and isinstance(inputs[0], (list, tuple, set)):
        return ([*inputs[0]], False)
    else:
        return ([*inputs], True)


def _hash_file(
    hash_algo: "hashlib._hashlib.HASH",
    path: str,
    chunk_size: int,
    whole_file_hash: bool,
):
    """
    Reads from a file and updates the given hash algorithm with the read text.

    Args:
        hash_algo: The hash algorithm to updated.
        path: The path to the file to be read.
        chunk_size: How much of the file to read at a time.
        whole_file_hash: When True the whole file is hashed rather than stopping after the first chunk.
    """
    with open(path, "rb") as f:
        data = f.read(chunk_size)
        hash_algo.update(data)
        while data and whole_file_hash:
            data = f.read(chunk_size)
            hash_algo.update(data)


def calculate_checksum(
    path: str,
    chunk_size: int = 8192,
    ignore_generated_py_file: bool = True,
    additional_info: Optional[str] = None,
    algorithm: str = "sha256",
    whole_file_hash: bool = False,
) -> str:
    """Calculates the checksum of a file or a directory.

    Args:
        path: the path to a local file or directory.
            If it points to a file, we read a small chunk from the file and
            calculate the checksum based on it.
            If it points to a directory, the names of all files and subdirectories
            in this directory will also be included for checksum computation.
        chunk_size: The size in byte we will read from the file/directory for
            checksum computation.
        ignore_generated_py_file: Whether to ignore some generated python files
            in the directory.
        additional_info: Any additional information we might want to include
            for checksum computation.
        algorithm: the hash algorithm.
        whole_file_hash: When set to True the files will be completely read while hashing.

    Returns:
        The result checksum.
    """
    if not os.path.exists(path):
        raise FileNotFoundError(f"{path} is not found")

    hash_algo = hashlib.new(algorithm)
    if os.path.isfile(path):
        _hash_file(hash_algo, path, chunk_size, whole_file_hash)
    elif os.path.isdir(path):
        current_size = 0
        for dirname, dirs, files in os.walk(path):
            # ignore __pycache__
            if ignore_generated_py_file and "__pycache__" in dirname:
                continue
            # sort dirs and files so the result is consistent across different os
            for dir in sorted(dirs):
                if ignore_generated_py_file and dir == "__pycache__":
                    continue
                hash_algo.update(dir.encode("utf8"))
            for file in sorted(files):
                # ignore generated python files
                if ignore_generated_py_file and file.endswith(GENERATED_PY_FILE_EXT):
                    continue

                hash_algo.update(file.encode("utf8"))

                filename = os.path.join(dirname, file)
                file_size = os.path.getsize(filename)

                if whole_file_hash:
                    _hash_file(hash_algo, filename, chunk_size, whole_file_hash)
                    current_size += file_size
                elif current_size < chunk_size:
                    read_size = min(file_size, chunk_size - current_size)
                    current_size += read_size
                    _hash_file(hash_algo, filename, read_size, False)
    else:
        raise ValueError(f"{algorithm} can only be calculated for a file or directory")

    if additional_info:
        hash_algo.update(additional_info.encode("utf8"))

    return hash_algo.hexdigest()


def str_to_enum(value: str, enum_class: Type[Enum], except_str: str) -> Enum:
    try:
        return enum_class(value)
    except ValueError:
        raise ValueError(
            f"{except_str} must be one of {', '.join([e.value for e in enum_class])}"
        )


def create_statement_query_tag(skip_levels: int = 0) -> str:
    stack = traceback.format_stack(limit=QUERY_TAG_TRACEBACK_LIMIT + skip_levels)
    return "".join(stack[:-skip_levels] if skip_levels else stack)


def create_or_update_statement_params_with_query_tag(
    statement_params: Optional[Dict[str, str]] = None,
    exists_session_query_tag: Optional[str] = None,
    skip_levels: int = 0,
    collect_stacktrace: bool = False,
) -> Dict[str, str]:
    if (
        exists_session_query_tag
        or (statement_params and QUERY_TAG_STRING in statement_params)
        or not collect_stacktrace
    ):
        return statement_params

    ret = statement_params or {}
    # as create_statement_query_tag is called by the method, skip_levels needs to +1 to skip the current call
    ret[QUERY_TAG_STRING] = create_statement_query_tag(skip_levels + 1)
    return ret


def get_stage_parts(
    stage_location: str, *, return_full_stage_name: bool = False
) -> tuple[str, str]:
    normalized = unwrap_stage_location_single_quote(stage_location)
    if not normalized.endswith("/"):
        normalized = f"{normalized}/"

    # Remove the first three characters from @~/...
    if normalized.startswith(f"{STAGE_PREFIX}~"):
        return "~", normalized[3:]

    is_quoted = False
    for i, c in enumerate(normalized):
        if c == '"':
            is_quoted = not is_quoted
        elif c == "/" and not is_quoted:
            # Find the first unquoted '/', then the stage name is before it,
            # the path is after it
            full_stage_name = normalized[:i]
            path = normalized[i + 1 :]
            if return_full_stage_name:
                return full_stage_name.removeprefix("@"), path

            # Find the last match of the first group, which should be the stage name.
            # If not found, the stage name should be invalid
            res = re.findall(SNOWFLAKE_STAGE_NAME_PATTERN, full_stage_name)
            if not res:
                break
            stage_name = res[-1][0]
            # For a table stage, stage name is not in the prefix,
            # so the prefix is path. Otherwise, the prefix is stageName + "/" + path
            return stage_name, path

    return None, None


def get_stage_file_prefix_length(stage_location: str) -> int:
    stage_name, path = get_stage_parts(stage_location)

    if stage_name == "~":
        return len(path)

    if stage_name:
        return (
            len(path)
            if stage_name.startswith("%")
            else len(path) + len(stage_name.strip('"')) + 1
        )

    raise ValueError(f"Invalid stage {stage_location}")


def is_in_stored_procedure():
    return PLATFORM == "XP"


def random_name_for_temp_object(object_type: TempObjectType) -> str:
    return f"{TEMP_OBJECT_NAME_PREFIX}{object_type.value}_{generate_random_alphanumeric().upper()}"


def generate_random_alphanumeric(length: int = 10) -> str:
    return "".join(Random().choice(ALPHANUMERIC) for _ in range(length))


def column_to_bool(col_):
    """A replacement to bool(col_) to check if ``col_`` is None or Empty.

    ``Column.__bool__` raises an exception to remind users to use &, |, ~ instead of and, or, not for logical operations.
    The side-effect is the implicit call like ``if col_`` also raises an exception.
    Our internal code sometimes needs to check an input column is None, "", or []. So this method will help it by writeint ``if column_to_bool(col_): ...``
    """
    if isinstance(col_, snowflake.snowpark.Column):
        return True
    return bool(col_)


def _parse_result_meta(
    result_meta: Union[List[ResultMetadata], List["ResultMetadataV2"]]
) -> Tuple[Optional[List[str]], Optional[List[Callable]]]:
    """
    Takes a list of result metadata objects and returns a list containing the names of all fields as
    well as a list of functions that wrap specific columns.

    A column type may need to be wrapped if the connector is unable to provide the columns data in
    an expected format. For example StructType columns are returned as dict objects, but are better
    represented as Row objects.
    """
    from snowflake.snowpark.context import _should_use_structured_type_semantics

    if not result_meta:
        return None, None
    col_names = []
    wrappers = []
    for col in result_meta:
        col_names.append(col.name)
        if (
            _should_use_structured_type_semantics()
            and FIELD_ID_TO_NAME[col.type_code] == "OBJECT"
            and col.fields is not None
        ):
            wrappers.append(lambda x: Row(**x))
        else:
            wrappers.append(None)
    return col_names, wrappers


def result_set_to_rows(
    result_set: List[Any],
    result_meta: Optional[Union[List[ResultMetadata], List["ResultMetadataV2"]]] = None,
    case_sensitive: bool = True,
) -> List[Row]:
    col_names, wrappers = _parse_result_meta(result_meta or [])
    rows = []
    row_struct = Row
    if col_names:
        row_struct = (
            Row._RowBuilder()
            .build(*col_names)
            .set_case_sensitive(case_sensitive)
            .to_row()
        )
    for data in result_set:
        if wrappers:
            data = [wrap(d) if wrap else d for wrap, d in zip(wrappers, data)]

        if data is None:
            raise ValueError("Result returned from Python connector is None")
        row = row_struct(*data)
        rows.append(row)
    return rows


def result_set_to_iter(
    result_set: SnowflakeCursor,
    result_meta: Optional[List[ResultMetadata]] = None,
    case_sensitive: bool = True,
) -> Iterator[Row]:
    col_names, wrappers = _parse_result_meta(result_meta)
    row_struct = Row
    if col_names:
        row_struct = (
            Row._RowBuilder()
            .build(*col_names)
            .set_case_sensitive(case_sensitive)
            .to_row()
        )
    for data in result_set:
        if data is None:
            raise ValueError("Result returned from Python connector is None")
        if wrappers:
            data = [wrap(d) if wrap else d for wrap, d in zip(wrappers, data)]
        row = row_struct(*data)
        yield row


class PythonObjJSONEncoder(JSONEncoder):
    """Converts common Python objects to json serializable objects."""

    def default(self, value):
        if isinstance(value, (bytes, bytearray)):
            return value.hex()
        elif isinstance(value, decimal.Decimal):
            return float(value)
        elif isinstance(value, (datetime.date, datetime.time, datetime.datetime)):
            return value.isoformat()
        elif isinstance(value, array.array):
            return value.tolist()
        else:
            return super().default(value)


class WarningHelper:
    def __init__(self, warning_times: int) -> None:
        self.warning_times = warning_times
        self.count = 0

    def warning(self, text: str) -> None:
        if self.count < self.warning_times:
            _logger.warning(text)
        self.count += 1


warning_dict: Dict[str, WarningHelper] = {}


def warning(name: str, text: str, warning_times: int = 1) -> None:
    if name not in warning_dict:
        warning_dict[name] = WarningHelper(warning_times)
    warning_dict[name].warning(text)


# TODO: SNOW-1720855: Remove DummyRLock and DummyThreadLocal after the rollout
class DummyRLock:
    """This is a dummy lock that is used in place of threading.Rlock when multithreading is
    disabled."""

    def __enter__(self):
        pass

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    def acquire(self, *args, **kwargs):
        pass  # pragma: no cover

    def release(self, *args, **kwargs):
        pass  # pragma: no cover


class DummyThreadLocal:
    """This is a dummy thread local class that is used in place of threading.local when
    multithreading is disabled."""

    pass


def create_thread_local(
    thread_safe_session_enabled: bool,
) -> Union[threading.local, DummyThreadLocal]:
    if thread_safe_session_enabled:
        return threading.local()
    return DummyThreadLocal()


def create_rlock(
    thread_safe_session_enabled: bool,
) -> Union[threading.RLock, DummyRLock]:
    if thread_safe_session_enabled:
        return threading.RLock()
    return DummyRLock()


@unique
class AstMode(IntEnum):
    """
    Describes the ast modes that instruct the client to send sql and/or dataframe AST to snowflake server.
    """

    SQL_ONLY = 0
    SQL_AND_AST = 1
    AST_ONLY = 2


@unique
class AstFlagSource(IntEnum):
    """
    Describes the source of the AST feature flag value. This is not just an annotation!
    The enum value determines the precedence of the value.
    """

    LOCAL = auto()
    """Some local criteria determined the value. This has the lowest precedence. Any other source can override it."""
    SERVER = auto()
    """The server set the value."""
    USER = auto()
    """The flag has been set by the user explicitly at their own risk."""
    TEST = auto()
    """
    Do not use this in production Snowpark code. Test code sets the value. This has the highest precedence.
    However, other test code can override previous settings.

    Do not misuse this flag source in production code, as it will lead to unpredictable behavior.
    """


@unique
class _AstFlagState(IntEnum):
    """
    Describes the state of the AST feature flag value.
    """

    NEW = auto()
    """The flag is initialized with a hard-coded default. No source has set the value."""
    TENTATIVE = auto()
    """The flag has been set by a source with lower precedence than SERVER. It can be overridden by SERVER."""
    SERVER_SET = auto()
    """The flag has been set by SERVER."""
    USER_SET = auto()
    """The flag has been set by USER."""
    FINALIZED = auto()
    """The flag state can only be changed by TEST sources."""


class _AstState:
    """
    Tracks the state of the ast_enabled feature flag. This class is thread-safe. The most important role of this
    class is to prevent the flag from flip-flopping. In particular, once the feature is disabled (for any reason),
    nothing can re-enable it.
    """

    def __init__(self) -> None:
        """Creates an instance of _AstState."""
        self._mutex = threading.Lock()
        # The only safe default value is True. If the default is False, the flag can never be enabled.
        # Consider a simple scenario:
        # Initialize Snowpark.
        # Create a few objects that are session-agnostic:
        # a = Col("a")
        # b = Col("b")
        # Initialize a Snowpark session, and try to use a and b with ast_enabled = True.
        # The objects got created with ast_enabled = False and are unusable.
        self._ast_enabled = True
        self._state = _AstFlagState.NEW

    @property
    def enabled(self) -> bool:
        """Gets the value of the ast_enabled feature flag."""
        with self._mutex:
            if self._state == _AstFlagState.NEW:
                # Nothing (test harness, local code, or explicit server setting) has set the value.
                # Transition to TENTATIVE state as if local code had set the value.
                _logger.info(
                    "AST state has not been set explicitly. Defaulting to ast_enabled = %s.",
                    self._ast_enabled,
                )
                self._state = _AstFlagState.TENTATIVE
            return self._ast_enabled

    def set_state(self, source: AstFlagSource, enable: bool) -> None:
        """
        Sets the value of the ast_enabled feature flag. The method may ignore the change request if the requested
        transition is unsafe, or if the flag was already set at a precedence level not greater than the precedence
        level of "source".

        Flip-flopping the flag (enabled -> disabled -> enabled) is unsafe.

        The AST feature can be disabled only once, and stays disabled no matter what happens afterward. The feature can
        be enabled transiently, and once something (server setting or test configuration) makes a final decision, that
        decision is permanent for the life of the process.

        Args:
            source: The source of the request. Using SERVER or TEST will finalize the flag.
            enable: The new value of the flag.
        """
        with self._mutex:
            _logger.debug(
                "Setting AST state. Current state: ast_enabled = %s, state = %s. Request: source = %s, enable = %s.",
                self._ast_enabled,
                self._state,
                source,
                enable,
            )
            if source == AstFlagSource.TEST:
                # TEST behaviors override everything.
                # If you see this code path running in production, the calling code is broken.
                self._state = _AstFlagState.FINALIZED
                self._ast_enabled = enable
                return
            if self._state == _AstFlagState.FINALIZED and self._ast_enabled != enable:
                _logger.warning(
                    "Cannot change AST state after it has been finalized. Frozen ast_enabled = %s. Ignoring value %s.",
                    self._ast_enabled,
                    enable,
                )
                return

            # User is allowed to make the disabled -> enabled transition which is considered unsafe.
            # This is only intended for case when the user wants to enable AST immediately after session
            # is initialized.
            if source == AstFlagSource.USER:
                # User is allowed to override the server setting if it is not
                # finalized by test.
                self._ast_enabled = enable
                self._state = _AstFlagState.USER_SET
                return

            # If the current state is TENTATIVE, and the value is transitioning from disabled -> enabled,
            # then the transition is unsafe.
            safe_transition: bool = not (
                self._state == _AstFlagState.TENTATIVE
                and not self._ast_enabled
                and enable
            )
            if source == AstFlagSource.SERVER:
                if safe_transition:
                    self._ast_enabled = enable
                else:
                    _logger.warning(
                        "Server cannot enable AST after treating it as disabled locally. Ignoring request."
                    )
                self._state = _AstFlagState.SERVER_SET
            elif source == AstFlagSource.LOCAL:
                if safe_transition:
                    self._ast_enabled = enable
                else:
                    _logger.warning(
                        "Cannot enable AST by local preference after treating it as disabled. Ignoring request."
                    )
                self._state = _AstFlagState.TENTATIVE
            else:
                raise NotImplementedError(
                    f"Unhandled transition. Current state: ast_enabled = {self._ast_enabled}, state = {self._state}. Request: source = {source}, enable = {enable}"
                )


_ast_state: _AstState = _AstState()


def is_ast_enabled() -> bool:
    """Gets the value of the ast_enabled feature flag."""
    global _ast_state
    return _ast_state.enabled


def set_ast_state(source: AstFlagSource, enabled: bool) -> None:
    """
    Sets the value of the ast_enabled feature flag.

    See _AstState.set_state for more information.
    """
    global _ast_state
    return _ast_state.set_state(source, enabled)


# When the minimum supported Python version is at least 3.10, the type
# annotations for publicapi should use typing.ParamSpec:
# P = ParamSpec("P")
# ReturnT = TypeVar("ReturnT")
# def publicapi(func: Callable[P, ReturnT]) -> Callable[P, ReturnT]:
#   ...
#   @functools.wraps(func)
#   def call_wrapper(*args: P.args, **kwargs: P.kwargs) -> ReturnT:
#     ...
#   ...
#   return call_wrapper
CallableT = TypeVar("CallableT", bound=Callable)


from snowflake.snowpark._internal import df_trace  # noqa: E402


def publicapi(func: CallableT) -> CallableT:
    """decorator to safeguard public APIs with global feature flags."""

    # Note that co_varnames also includes local variables. This can trigger false positives.
    has_emit_ast: bool = "_emit_ast" in func.__code__.co_varnames

    @functools.wraps(func)
    def call_wrapper(*args, **kwargs):
        # warning(func.__qualname__, warning_text)

        if has_emit_ast and "_emit_ast" not in kwargs:
            # TODO: Could modify internal docstring to display that users should not modify the _emit_ast parameter.
            kwargs["_emit_ast"] = is_ast_enabled()

        if not df_trace.tracing_flags_on():
            return func(*args, **kwargs)

        # The debug features record the outermost public API call in the dataframe trace: the
        # dataframes and functions used in its column arguments become inputs of the dataframes
        # it returns, and the nodes of the dataframes it created internally are removed from
        # the plans.
        state = df_trace._call_state
        depth = getattr(state, "depth", 0)
        state.depth = depth + 1
        if depth == 0:
            state.created, state.seeds = [], []
            state.trace_call_id = df_trace._next_node_id()
        try:
            result = func(*args, **kwargs)
        except BaseException:
            if depth == 0:
                state.created = state.seeds = None
            raise
        finally:
            state.depth = depth
            if depth == 0:
                state.trace_call_id = None
        if depth > 0:
            return result
        created, seeds = state.created or [], state.seeds
        state.created = state.seeds = None
        try:
            items = result if isinstance(result, (list, tuple)) else [result]
            returned = [i for i in items if getattr(i, "_trace_node", None) is not None]
            if not returned:
                return result

            from snowflake.snowpark._internal.analyzer.expression import (
                Expression,
                ScalarSubquery,
            )
            from snowflake.snowpark.column import Column
            from snowflake.snowpark.table_function import TableFunctionCall

            # The trace nodes referenced by the column arguments: dataframes used as subqueries and
            # functions (UDF, UDTF, UDAF) that carry the node of their registration.
            inputs = []
            for value in [*args, *kwargs.values()]:
                values = value if isinstance(value, (list, tuple)) else [value]
                if isinstance(value, dict):
                    values = [*value.keys(), *value.values()]
                for item in values:
                    # Only columns and table function calls: getattr on a DataFrame resolves
                    # column names.
                    if isinstance(item, TableFunctionCall):
                        node = getattr(item, "_df_trace_node", None)
                        if node is not None:
                            inputs.append(node)
                        continue
                    if not isinstance(item, Column):
                        continue
                    seen = set()
                    stack = [item._expression]
                    while stack and len(seen) < df_trace._MAX_EXPRESSION_NODES:
                        expr = stack.pop()
                        if id(expr) in seen:
                            continue
                        seen.add(id(expr))
                        node = getattr(expr, "_df_trace_node", None)
                        if node is not None:
                            inputs.append(node)
                        if isinstance(expr, ScalarSubquery):
                            inputs.extend(df_trace.collect_input_nodes(expr.plan))
                            continue
                        names = df_trace._attribute_names_by_class.get(type(expr))
                        if names is None:
                            names = tuple(vars(expr))
                            df_trace._attribute_names_by_class[type(expr)] = names
                        pending = [getattr(expr, name, None) for name in names]
                        while pending:
                            attr = pending.pop()
                            if isinstance(attr, Expression):
                                stack.append(attr)
                            elif isinstance(attr, (list, tuple)):
                                # e.g. the (condition, value) branches of CASE WHEN
                                pending.extend(attr)
                            elif isinstance(attr, dict):
                                pending.extend(attr.values())
            for df in returned:
                for node in inputs:
                    if node is not df._trace_node:
                        df_trace.add_parent(df._trace_node, node)

            # Only the returned dataframes are operations of the call; the AST never gave the
            # internal ones an id, so their nodes must not appear in the plans' lists either. The
            # lineage graph keeps them (their position is the one of the call).
            returned_nodes = {id(df._trace_node) for df in returned}
            internal = {
                id(df._trace_node)
                for df in created
                if df._trace_node is not None
                and id(df._trace_node) not in returned_nodes
            }
            if internal:
                for df in created:
                    for container in (df._plan, df._select_statement):
                        nodes = getattr(container, "df_trace_nodes", None)
                        if nodes:
                            nodes[:] = [n for n in nodes if id(n) not in internal]
                            if not nodes:
                                container.df_trace_nodes = None

            # A source api (create_dataframe, table, sql, readers) gets its AST id after the
            # dataframe is created, so the AST never seeds the plans of its construction: undo the
            # seeds unless a returned dataframe derives from an operation at another position.
            # Seeds of calls that raised stay: they carry the context of construction-time errors.
            if seeds:
                derived = False
                for df in returned:
                    node = df._trace_node
                    seen, stack = set(), list(node.parents)
                    while (
                        stack
                        and not derived
                        and len(seen) < df_trace._MAX_ANCESTOR_SEARCH
                    ):
                        cur = stack.pop()
                        if id(cur) in seen:
                            continue
                        seen.add(id(cur))
                        derived = cur.source_id != node.source_id
                        stack.extend(cur.parents)
                    if derived:
                        break
                if not derived:
                    for container, seeded in seeds:
                        if container.df_trace_nodes is seeded:
                            container.df_trace_nodes = None
        except Exception:
            # The trace is only debug information: never fail the user's call because of it.
            _logger.debug("Failed to record the dataframe trace", exc_info=True)
        return result

    return call_wrapper


def func_decorator(
    decorator_type: Literal[
        "deprecated", "experimental", "in private preview", "in public preview"
    ],
    *,
    version: str,
    extra_warning_text: str,
    extra_doc_string: str,
) -> Callable:
    def wrapper(func):
        warning_text = (
            f"{func.__qualname__}() is {decorator_type} since {version}. "
            f"{'Do not use it in production. ' if decorator_type in ('experimental', 'in private preview') else ''}"
            f"{extra_warning_text}"
        )
        doc_string_text = f"This function or method is {decorator_type} since {version}. {extra_doc_string} \n\n"
        doc = func.__doc__ or ""
        # Indented like the docstring body, or Sphinx renders the note as part of its last section.
        indent = min(
            (
                len(line) - len(line.lstrip())
                for line in doc.splitlines()[1:]
                if line.strip()
            ),
            default=0,
        )
        func.__doc__ = f"{doc}\n\n{' ' * indent}{doc_string_text}\n"

        @functools.wraps(func)
        def func_call_wrapper(*args, **kwargs):
            warning(func.__qualname__, warning_text)
            return func(*args, **kwargs)

        return func_call_wrapper

    return wrapper


def param_decorator(
    decorator_type: Literal["deprecated", "experimental", "in private preview"],
    *,
    version: str,
) -> Callable:
    def wrapper(param_setter_function):
        warning_text = (
            f"Parameter {param_setter_function.__name__} is {decorator_type} since {version}. "
            f"{'Do not use it in production. ' if decorator_type in ('experimental', 'in private preview') else ''}"
        )

        @functools.wraps(param_setter_function)
        def func_call_wrapper(*args, **kwargs):
            warning(param_setter_function.__name__, warning_text)
            return param_setter_function(*args, **kwargs)

        return func_call_wrapper

    return wrapper


def deprecated(
    *, version: str, extra_warning_text: str = "", extra_doc_string: str = ""
) -> Callable:
    return func_decorator(
        "deprecated",
        version=version,
        extra_warning_text=extra_warning_text,
        extra_doc_string=extra_doc_string,
    )


def experimental(
    *, version: str, extra_warning_text: str = "", extra_doc_string: str = ""
) -> Callable:
    return func_decorator(
        "experimental",
        version=version,
        extra_warning_text=extra_warning_text,
        extra_doc_string=extra_doc_string,
    )


def experimental_parameter(*, version: str) -> Callable:
    return param_decorator(
        "experimental",
        version=version,
    )


def private_preview(
    *, version: str, extra_warning_text: str = "", extra_doc_string: str = ""
) -> Callable:
    return func_decorator(
        "in private preview",
        version=version,
        extra_warning_text=extra_warning_text,
        extra_doc_string=extra_doc_string,
    )


def public_preview(
    *, version: str, extra_warning_text: str = "", extra_doc_string: str = ""
) -> Callable:
    return func_decorator(
        "in public preview",
        version=version,
        extra_warning_text=extra_warning_text,
        extra_doc_string=extra_doc_string,
    )


def get_temp_type_for_object(use_scoped_temp_objects: bool, is_generated: bool) -> str:
    return (
        SCOPED_TEMPORARY_STRING
        if use_scoped_temp_objects and is_generated
        else TEMPORARY_STRING
    )


def check_imports_type(
    imports: Optional[List[Union[str, Tuple[str, str]]]], name: str = ""
) -> None:
    """Check that import parameter adheres to type hint given, if not raises TypeError."""
    if not (
        imports is None
        or (
            isinstance(imports, list)
            and all(
                isinstance(imp, str)
                or (
                    isinstance(imp, tuple)
                    and len(imp) == 2
                    and isinstance(imp[0], str)
                    and isinstance(imp[1], str)
                )
                for imp in imports
            )
        )
    ):
        raise TypeError(
            f"{name} import can only be a file path (str) or a tuple of the file path (str) and the import path (str)"
        )


def check_output_schema_type(  # noqa: F821
    output_schema: Union[  # noqa: F821
        "StructType", Iterable[str], "PandasDataFrameType"  # noqa: F821
    ]  # noqa: F821
) -> None:
    """Helper function to ensure output_schema adheres to type hint."""

    from snowflake.snowpark.types import StructType

    if installed_pandas:
        from snowflake.snowpark.types import PandasDataFrameType
    else:
        PandasDataFrameType = int  # dummy type.

    if not (
        isinstance(output_schema, StructType)
        or (installed_pandas and isinstance(output_schema, PandasDataFrameType))
        or isinstance(output_schema, Iterable)
    ):
        raise ValueError(
            f"'output_schema' must be a list of column names or StructType or PandasDataFrameType instance to create a UDTF. Got {type(output_schema)}."
        )


def _get_options(
    options: Dict[str, Any], allowed_options: Set[str]
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Helper method that extracts common logic for getting options for
    COPY INTO TABLE and COPY INTO LOCATION command.
    """
    file_format_type_options = options.get("FORMAT_TYPE_OPTIONS", {})
    copy_options = options.get("COPY_OPTIONS", {})
    for k, v in options.items():
        if k in allowed_options:
            copy_options[k] = v
        elif k not in NON_FORMAT_TYPE_OPTIONS:
            file_format_type_options[k] = v
    return file_format_type_options, copy_options


def get_copy_into_table_options(
    options: Dict[str, Any]
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Method that extracts options for COPY INTO TABLE command into file
    format type options and copy options.
    """
    return _get_options(options, COPY_INTO_TABLE_COPY_OPTIONS)


def merge_copy_into_table_options(
    reader_options: Dict[str, Any],
    format_type_options: Optional[Dict[str, Any]],
    copy_options: Dict[str, Any],
    has_select_or_column_list: bool,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Merges the options of a DataFrameReader with the ``format_type_options`` and
    ``copy_options`` arguments of ``DataFrame.copy_into_table``, and returns the merged
    format type options and copy options.

    An argument replaces the same option of the reader, ignoring the case of the keys, and
    the option that conflicts with it. An argument that is None counts as not given.
    Raises ValueError if an argument is given twice, in different cases, with two values.
    """

    def normalize(options: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        return {k.upper(): v for k, v in (options or {}).items() if v is not None}

    def normalize_arguments(arguments: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        normalized = normalize(arguments)
        for key, value in (arguments or {}).items():
            if value is not None and value != normalized[key.upper()]:
                raise ValueError(f"Conflicting values are given for {key.upper()}.")
        return normalized

    def remove_replaced(options: Dict[str, Any], arguments: Dict[str, Any]) -> None:
        replaced = set(arguments)
        for first, second, only_if_on in COPY_INTO_TABLE_CONFLICTING_OPTIONS:
            for given, other in ((first, second), (second, first)):
                if given in arguments and (arguments[given] or not only_if_on):
                    replaced.add(other)
        for key in replaced:
            options.pop(key, None)

    reader_format, reader_copy = get_copy_into_table_options(reader_options)
    merged_format, merged_copy = normalize(reader_format), normalize(reader_copy)
    format_arguments = normalize_arguments(format_type_options)
    copy_arguments = normalize_arguments(copy_options)
    remove_replaced(merged_format, format_arguments)
    remove_replaced(merged_copy, copy_arguments)

    if has_select_or_column_list:
        for key in COPY_INTO_TABLE_READER_OPTIONS_IGNORED_WITH_SELECT:
            merged_copy.pop(key, None)
        # PARSE_HEADER is not allowed either, so only skip the header line, like read_file.
        # Other values, and a SKIP_HEADER next to it, are left for the server to reject
        parse_header = str(merged_format.get("PARSE_HEADER")).lower()
        if parse_header == "false":
            del merged_format["PARSE_HEADER"]
        elif parse_header == "true" and str(merged_format.get("SKIP_HEADER", 0)) == "0":
            del merged_format["PARSE_HEADER"]
            merged_format["SKIP_HEADER"] = 1

    merged_format.update(format_arguments)
    merged_copy.update(copy_arguments)

    # A named file format is used instead of the other format type options
    if "FORMAT_NAME" in format_arguments:
        # Not normalized: Snowflake combines a lower case format_name, which is sent like
        # any other option, with the other options in the argument
        merged_format = dict(format_type_options)
    elif reader_options.get("FORMAT_NAME") is not None:
        merged_format["FORMAT_NAME"] = reader_options["FORMAT_NAME"]
    return merged_format, merged_copy


def get_copy_into_location_options(
    options: Dict[str, Any]
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Method that extracts options for COPY INTO LOCATION command into file
    format type options and copy options.
    """
    return _get_options(options, COPY_INTO_LOCATION_COPY_OPTIONS)


def get_aliased_option_name(
    key: str,
    alias_map: Dict[str, str],
) -> str:
    """Method that takes a key and an option alias map as arguments and returns
    the aliased key if the key is present in the alias map. Also raise a warning
    if alias key is applied.
    """
    upper_key = key.strip().upper()
    aliased_key = alias_map.get(upper_key, upper_key)
    if aliased_key != upper_key:
        _logger.warning(
            f"Option '{key}' is aliased to '{aliased_key}'. You may see unexpected behavior."
            " Please refer to format specific options for more information"
        )

    return aliased_key


def strip_double_quotes_in_like_statement_in_table_name(table_name: str) -> str:
    """
    this function is used by method _table_exists to handle double quotes in table name when calling
    SHOW TABLES LIKE
    """
    if not table_name or len(table_name) < 2:
        return table_name

    # escape double quotes, e.g. users pass """a.b""" as table name:
    # df.write.save_as_table('"""a.b"""', mode="append")
    # and we should call SHOW TABLES LIKE '"a.b"'
    table_name = table_name.replace('""', '"')

    # if table_name == '"a.b"', then we should call SHOW TABLES LIKE 'a.b'
    return table_name[1:-1] if table_name[0] == table_name[-1] == '"' else table_name


def parse_table_name(table_name: str) -> List[str]:
    """
    This function implements the algorithm to parse a table name.

    We parse the table name according to the following rules:
    https://docs.snowflake.com/en/sql-reference/identifiers-syntax

    - Unquoted object identifiers:
        - Start with a letter (A-Z, a-z) or an underscore (“_”).
        - Contain only letters, underscores, decimal digits (0-9), and dollar signs (“$”).
        - Are stored and resolved as uppercase characters (e.g. id is stored and resolved as ID).

    - If you put double quotes around an identifier (e.g. “My identifier with blanks and punctuation.”),
        the following rules apply:
        - The case of the identifier is preserved when storing and resolving the identifier (e.g. "id" is
            stored and resolved as id).
        - The identifier can contain and start with ASCII, extended ASCII, and non-ASCII characters.
    """
    validate_object_name(table_name)
    str_len = len(table_name)
    ret = []

    in_double_quotes = False
    i = 0
    cur_word_start_idx = 0

    while i < str_len:
        cur_char = table_name[i]
        if cur_char == '"':
            if in_double_quotes:
                # we have to check whether this `"` is the ending of a double-quoted identifier
                # or it's an escaping double quote
                # to achieve this, we need to preload one more char
                if i < str_len - 1 and table_name[i + 1] == '"':
                    # two consecutive '"', this is an escaping double quotes
                    # the pointer just keeps moving forward
                    i += 1
                else:
                    # the double quotes indicates the ending of an identifier
                    in_double_quotes = False
                    # it should be followed by a '.' for splitting, or it should reach the end of the str
            else:
                # this is the beginning of another double-quoted identifier
                in_double_quotes = True
        elif cur_char == ".":
            if not in_double_quotes:
                # this dot is to split db.schema.database
                # we concatenate the processed chars into a string
                # and append the string to the return list, and set our cur_word_start_idx to position after the dot
                ret.append(table_name[cur_word_start_idx:i])
                cur_word_start_idx = i + 1
            # else dot is part of the table name
        # else cur_char is part of the name
        i += 1

    ret.append(table_name[cur_word_start_idx:i])
    return ret


EMPTY_STRING = ""
DOUBLE_QUOTE = '"'
SINGLE_QUOTE = "'"
# Quoted values may also include newlines, so '.' must match _everything_ within quotes
ALREADY_QUOTED = re.compile('^(".+")$', re.DOTALL)
UNQUOTED_CASE_INSENSITIVE = re.compile("^([_A-Za-z]+[_A-Za-z0-9$]*)$")


def quote_name(name: str, keep_case: bool = False) -> str:
    if ALREADY_QUOTED.match(name):
        return validate_quoted_name(name)
    elif UNQUOTED_CASE_INSENSITIVE.match(name) and not keep_case:
        return DOUBLE_QUOTE + escape_quotes(name.upper()) + DOUBLE_QUOTE
    else:
        return DOUBLE_QUOTE + escape_quotes(name) + DOUBLE_QUOTE


def validate_quoted_name(name: str) -> str:
    if DOUBLE_QUOTE in name[1:-1].replace(DOUBLE_QUOTE + DOUBLE_QUOTE, EMPTY_STRING):
        raise SnowparkClientExceptionMessages.PLAN_ANALYZER_INVALID_IDENTIFIER(name)
    else:
        return name


def escape_quotes(unescaped: str) -> str:
    return unescaped.replace(DOUBLE_QUOTE, DOUBLE_QUOTE + DOUBLE_QUOTE)


def split_snowflake_identifier_with_dot(s: str) -> list:
    """
    Splits the Snowflake identifier by dots that are not within double-quoted parts.
    Tokens that appear quoted in the input remain unchanged (quotes are kept).
    See details in https://docs.snowflake.com/en/sql-reference/identifiers-syntax.

    Examples:
      'foo.bar."hello.world".baz'
          -> ['foo', 'bar', '"hello.world"', 'baz']
      '"a.b".c."d.e.f".g'
          -> ['"a.b"', 'c', '"d.e.f"', 'g']
    """
    # ensures that dots inside quotes are not used for splitting.
    parts = re.compile(r'"(?:[^"]|"")*"|[^.]+').findall(s)
    return parts


# Define the full-width regex pattern, copied from Spark
full_width_regex = re.compile(
    r"[\u1100-\u115F"
    r"\u2E80-\uA4CF"
    r"\uAC00-\uD7A3"
    r"\uF900-\uFAFF"
    r"\uFE10-\uFE19"
    r"\uFE30-\uFE6F"
    r"\uFF00-\uFF60"
    r"\uFFE0-\uFFE6]"
)


def string_half_width(s: str) -> int:
    """
    Calculate the half-width of a string by adding 1 for each character
    and adding an extra 1 for each full-width character.

    :param s: The input string
    :return: The calculated width
    """
    if s is None:
        return 0
    full_width_count = len(full_width_regex.findall(s))
    return len(s) + full_width_count


def prepare_pivot_arguments(
    df: "snowflake.snowpark.DataFrame",
    df_name: str,
    pivot_col: "snowflake.snowpark._internal.type_utils.ColumnOrName",
    values: Optional[
        Union[
            Iterable["snowflake.snowpark._internal.type_utils.LiteralType"],
            "snowflake.snowpark.DataFrame",
        ]
    ],
    default_on_null: Optional["snowflake.snowpark._internal.type_utils.LiteralType"],
):
    """
    Prepare dataframe pivot arguments to use in the underlying pivot call.  This includes issuing any applicable
    warnings, ensuring column types and valid arguments.
    Returns:
        DateFrame, pivot column, pivot_values and default_on_null value.
    """
    from snowflake.snowpark.dataframe import DataFrame

    if values is not None and not values:
        raise ValueError("values cannot be empty")

    pc = df._convert_cols_to_exprs(f"{df_name}()", pivot_col)

    from snowflake.snowpark._internal.analyzer.expression import Literal, ScalarSubquery
    from snowflake.snowpark.column import Column

    if isinstance(values, Iterable):
        pivot_values = [
            v._expression if isinstance(v, Column) else Literal(v) for v in values
        ]
    else:
        if isinstance(values, DataFrame):
            pivot_values = ScalarSubquery(values._plan)
        else:
            pivot_values = None

        if len(df.queries.get("post_actions", [])) > 0:
            df = df.cache_result()

    if default_on_null is not None:
        default_on_null = (
            default_on_null._expression
            if isinstance(default_on_null, Column)
            else Literal(default_on_null)
        )

    return df, pc, pivot_values, default_on_null


def check_flatten_mode(mode: str) -> None:
    if not isinstance(mode, str) or mode.upper() not in ["OBJECT", "ARRAY", "BOTH"]:
        raise ValueError("mode must be one of ('OBJECT', 'ARRAY', 'BOTH')")


def check_create_map_parameter(*cols: Any) -> bool:
    """Helper function to check parameter cols for create_map function."""

    error_message = "The 'create_map' function requires an even number of parameters but the actual number is {}"

    # TODO SNOW-1790918: Keep error messages for now identical to current state, make more distinct by replacing text in blocks.
    if len(cols) == 1:
        cols = cols[0]
        if not isinstance(cols, (tuple, list)):
            raise ValueError(error_message.format(len(cols)))

    if not len(cols) % 2 == 0:
        raise ValueError(error_message.format(len(cols)))

    return len(cols) == 1 and isinstance(cols, (tuple, list))


def is_valid_tuple_for_agg(e: Union[list, tuple]) -> bool:
    from snowflake.snowpark import Column

    return len(e) == 2 and isinstance(e[0], (Column, str)) and isinstance(e[1], str)


def check_agg_exprs(
    exprs: Union[
        "snowflake.snowpark.Column",
        Tuple["snowflake.snowpark.ColumnOrName", str],
        Dict[str, str],
    ]
):
    """Helper function to raise exceptions when invalid exprs have been passed."""
    from snowflake.snowpark import Column

    exprs, _ = parse_positional_args_to_list_variadic(*exprs)

    # special case for single list or tuple
    if is_valid_tuple_for_agg(exprs):
        exprs = [exprs]

    if len(exprs) > 0 and isinstance(exprs[0], dict):
        for k, v in exprs[0].items():
            if not (isinstance(k, str) and isinstance(v, str)):
                raise TypeError(
                    "Dictionary passed to DataFrame.agg() or RelationalGroupedDataFrame.agg() "
                    f"should contain only strings: got key-value pair with types {type(k), type(v)}"
                )
    else:
        for e in exprs:
            if not (
                isinstance(e, Column)
                or (isinstance(e, (list, tuple)) and is_valid_tuple_for_agg(e))
            ):
                raise TypeError(
                    "List passed to DataFrame.agg() or RelationalGroupedDataFrame.agg() should "
                    "contain only Column objects, or pairs of Column object (or column name) and strings."
                )


class GlobalCounter:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counter: count[int] = itertools.count()

    def reset(self):
        with self._lock:
            self._counter = itertools.count()

    def next(self) -> int:
        with self._lock:
            return next(self._counter)


global_counter: GlobalCounter = GlobalCounter()


class ExprAliasUpdateDict(dict):
    """
    A specialized dictionary for mapping expressions (UUID keys) to alias names updates tracking.
    This is used to resolve ambiguous column names in join operations.

    This dictionary is designed to store aliases as string values while also tracking whether
    each alias was inherited from child DataFrame plan.
    The values are stored as tuples of the form `(alias: str, updated_from_inherited: bool)`, where:

    - `alias` (str): The alias name for the expression.
    - `updated_from_inheritance` (bool): A flag indicating whether the expr alias was updated
     because it's inherited from child plan (True) or not (False).

    Below is an example for resolving alias mapping:

    data = [25, 30]
    columns = ["age"]
    df1 = session.createDataFrame(data, columns)
    df2 = session.createDataFrame(data, columns)
    df3 = df1.join(df2)
    # in DF3:
    #    df1.age expr_id -> (age_alias_left, False)  # comes from df1 due to being disambiguated in the join condition
    #    df2.age expr_id -> (age_alias_right, False)  # comes from df2 due to being disambiguated in the join condition

    df4 = df3.select(df1.age.alias("age"))

    # in DF4:
    #    df1.age.expr_id -> (age, False)  # comes from df3 explict alias
    #    df2.age.expr_id -> (age_alias_right, False)  # unchanged, inherited from df3
    df5 = df1.join(df4, df1["age"] == df4["age"])

    # in the middle of df1.join(df2) operation, we have the following expr_to_alias mapping:
    #  DF4 intermediate expr_to_alias:
    #    df4.age.expr_id -> (age_alias_right2, False)  # comes from df4 due to being disambiguated in the join condition, note here df4.age is not the same as df1.age, it's a new attribute
    #    df1.age.expr_id -> (age_alias_right2, True)  # comes from df4, updated due to inheritance
    #  DF1 intermediate expr_to_alias:
    #    df1.age.expr_id -> (age_alias_left2, False)  # comes from df1 due to being disambiguated in the join condition

    # when executing merge_multiple_snowflake_plan_expr_to_alias, we drop df1.age.expr_id -> (age_alias_right2, True)

    # in DF5:
    #    df4.age.expr_id -> (age_alias_right2, False)
    #    df1.age.expr_id -> (age_alias_left2, False)
    """

    def __setitem__(
        self, key: Union[uuid.UUID, str], value: Union[Tuple[str, bool], str]
    ):
        """If a string value is provided, it is automatically stored as `(value, False)`.
        If a tuple `(str, bool)` is provided, it must conform to the expected format.
        """
        if isinstance(value, str):
            # if value is a string, we set inherit to False
            value = (value, False)
        if not (
            isinstance(value, tuple)
            and len(value) == 2
            and isinstance(value[0], str)
            and isinstance(value[1], bool)
        ):
            raise ValueError("Value must be a tuple of (str, bool)")
        super().__setitem__(key, value)

    def __getitem__(self, item) -> str:
        """Returns only the alias string (`str`), omitting the inheritance flag."""
        value = super().__getitem__(item)
        return value[0]

    def get(self, key, default=None) -> str:
        value = super().get(key, None)
        if value is not None:
            return value[0]
        return default

    def was_updated_due_to_inheritance(self, key):
        """Returns whether a key was inherited (`True` or `False`)."""
        value = super().get(key, None)
        if value is not None:
            return value[1]
        return False

    def items(self):
        """Return (key, str) pairs instead of (key, (str, bool)) pairs."""
        return ((key, value[0]) for key, value in super().items())

    def values(self) -> Iterable[str]:
        """Return only the string parts of the tuple in the dictionary values."""
        return (value[0] for value in super().values())

    def update(self, other):
        assert isinstance(other, ExprAliasUpdateDict)
        for k in other:
            self[k] = (other[k], other.was_updated_due_to_inheritance(k))

    def copy(self) -> "ExprAliasUpdateDict":
        """Return a shallow copy of the dictionary, preserving the (str, bool) tuple structure."""
        return self.__copy__()

    def __copy__(self) -> "ExprAliasUpdateDict":
        """Shallow copy implementation for copy.copy()"""
        new_copy = ExprAliasUpdateDict()
        new_copy.update(self)
        return new_copy

    def __deepcopy__(self, memo) -> "ExprAliasUpdateDict":
        """Deep copy implementation for copy.deepcopy()"""
        return self.__copy__()


def merge_multiple_snowflake_plan_expr_to_alias(
    snowflake_plans: List["SnowflakePlan"],
) -> ExprAliasUpdateDict:
    """
    Merges expression-to-alias mappings from multiple Snowflake plans, resolving conflicts where possible.
    The conflict resolution strategy is as follows:

    1) If they map to the same alias:
        * Retain the expression in the final expr_to_alias map.
    2) If they map to different aliases:
        a) If one appears in the output attributes of the plan and the other does not:
            * Retain the one present in the output attributes and discard the other. This is because
            I. The one that shows up in the output attribute can be referenced by users to perform dataframe column operations.
            II. The one that does not show up in the output is an intermediate alias mapping and can not be referenced directly by users.
        b) If both appear in the output attributes:
            * Discard both expressions as this constitutes a valid ambiguous case that cannot be resolved.
    3) If neither appears in the output attributes:
        * Discard both expressions since they will no longer be referenced.

    taking our example from the class docstring, the conflicting df1.age in df5:
    #    df1.age -> (age_alias_right2, True)  # comes from df4, updated due to inheritance
    #    df1.age -> (age_alias_left2, False)  # comes from df1 due to being disambiguated in the join condition

    we are going to:
    DROP: df1.age -> (age_alias_right2, True) because it's not directly in the output and can not be referenced
    KEEP: df1.age -> (age_alias_left2, False) is going to be kept because it's directly in the output and can be referenced

    Args:
        snowflake_plans (List[SnowflakePlan]): List of SnowflakePlan objects.

    Returns:
        Dict[Any, str]: Merged expression-to-alias mapping.
    """

    # Gather all expression-to-alias mappings
    all_expr_to_alias_dicts = [plan.expr_to_alias for plan in snowflake_plans]

    # Initialize the merged dictionary
    merged_dict = ExprAliasUpdateDict()

    # Collect all unique keys from all dictionaries
    all_expr_ids = set().union(*all_expr_to_alias_dicts)

    conflicted_expr_ids = {}

    for expr_id in all_expr_ids:
        values = list(
            {
                (d[expr_id], d.was_updated_due_to_inheritance(expr_id))
                for d in all_expr_to_alias_dicts
                if expr_id in d
            }
        )
        # Check if all aliases are identical
        if len(values) == 1:
            merged_dict[expr_id] = values[0]
        else:
            conflicted_expr_ids[expr_id] = values

    if not conflicted_expr_ids:
        return merged_dict

    for expr_id in conflicted_expr_ids:
        expr_id_alias_candidates = set()
        for plan in snowflake_plans:
            output_columns = []
            if plan.schema_query is not None:
                output_columns = [attr.name for attr in plan.output]
            tmp_alias_name, tmp_updated_due_to_inheritance = plan.expr_to_alias[
                expr_id
            ], plan.expr_to_alias.was_updated_due_to_inheritance(expr_id)
            if tmp_alias_name not in output_columns or tmp_updated_due_to_inheritance:
                # alias updated due to inheritance are not considered as they are not used in the output
                # check Analyzer.unary_expression_extractor functions
                continue
            if len(expr_id_alias_candidates) == 1:
                # Only one candidate so far
                candidate_name, candidate_updated_due_to_inheritance = next(
                    iter(expr_id_alias_candidates)
                )
                if candidate_name == tmp_alias_name:
                    # The candidate is the same as the current alias
                    # we keep the non-inherited bool information as our strategy is to keep alias
                    # that shows directly in the output column rather than updates because of inheritance
                    tmp_updated_due_to_inheritance = (
                        candidate_updated_due_to_inheritance
                        and tmp_updated_due_to_inheritance
                    )
                    expr_id_alias_candidates.pop()
            expr_id_alias_candidates.add(
                (tmp_alias_name, tmp_updated_due_to_inheritance)
            )
        # Add the candidate to the merged dictionary if resolved
        if len(expr_id_alias_candidates) == 1:
            merged_dict[expr_id] = expr_id_alias_candidates.pop()
        else:
            # No valid candidate found
            _logger.debug(
                f"Expression '{expr_id}' is associated with multiple aliases across different plans. "
                f"Unable to determine which alias to use. Conflicting values: {conflicted_expr_ids[expr_id]}"
            )

    return merged_dict


def str_contains_alphabet(ver):
    """Return True if ver contains alphabet, e.g., 1a1; otherwise, return False, e.g., 112"""
    return bool(re.search("[a-zA-Z]", ver))


def get_sorted_key_for_version(version_str):
    """Generate a key to sort versions. Note if a version component is not a number, e.g., "1a1", we will treat it as -1. E.g., 1.11.1a1 will be treated as 1.11.-1"""
    return tuple(
        -1 if str_contains_alphabet(num) else int(num) for num in version_str.split(".")
    )


def ttl_cache(ttl_seconds: float):
    """
    A decorator that caches function results with a time-to-live (TTL) expiration.
    The decorator expects the first argument to be the ttl_key which should be hashable.

    Args:
        ttl_seconds (float): Time-to-live in seconds for cached items
    """

    def decorator(func):
        cache = {}
        expiry_heap = []  # heap of (expiry_time, cache_key)
        cache_lock = threading.RLock()

        def _cleanup_expired(current_time: float):
            """Remove expired entries from cache and heap."""
            # Clean up expired entries from the heap and cache
            while expiry_heap:
                expiry_time, cache_key = expiry_heap[0]
                if expiry_time >= current_time:
                    break
                heapq.heappop(expiry_heap)
                if cache_key in cache:
                    del cache[cache_key]

        def _clear_cache():
            with cache_lock:
                cache.clear()
                expiry_heap.clear()

        @wraps(func)
        def wrapper(hashable_ttl_key, *args, **kwargs):
            cache_key = hash(hashable_ttl_key)
            current_time = time.time()

            with cache_lock:
                _cleanup_expired(current_time)

                if cache_key in cache:
                    return cache[cache_key]

                result = func(hashable_ttl_key, *args, **kwargs)

                cache[cache_key] = result
                expiry_time = current_time + ttl_seconds
                heapq.heappush(expiry_heap, (expiry_time, cache_key))

                return result

        # Exposes the cache for testing
        wrapper._cache = cache
        wrapper.clear_cache = _clear_cache

        return wrapper

    return decorator


def _split_uuid_comments(
    sql_query: str, uuids: List[str]
) -> List[Tuple[str, Optional[str]]]:
    """Split at exact ``format_uuid`` envelopes for known child IDs outside SQL
    literals and block comments. Concatenating the text pieces removes only the
    inserted ``\n-- <id>\n`` bytes, never adding or normalizing whitespace.
    That envelope is reserved for instrumentation in unquoted SQL; bare or
    truncated comment lines and unknown IDs are ordinary user text.
    """
    from snowflake.snowpark._internal.analyzer import analyzer_utils

    comment_placeholders = {
        analyzer_utils.format_uuid(uuid, with_new_line=False): uuid
        for uuid in uuids
        if uuid
    }
    if not comment_placeholders:
        return [(sql_query, None)]
    pieces = []
    last_end = 0
    offset = 0
    # Quoted SQL and ordinary comments are opaque, even when they contain the
    # exact marker text. Only remove the full envelope emitted by format_uuid.
    token = re.compile(
        r"'(?:''|\\[\s\S]|[^'\\])*(?:'|$)|\"(?:\"\"|[^\"])*(?:\"|$)|"
        r"[A-Za-z_][A-Za-z_0-9$]*|\$\$[\s\S]*?(?:\$\$|$)|/\*|(?:--|//)[^\n]*"
    )
    block_token = re.compile(r"/\*|\*/")
    while match := token.search(sql_query, offset):
        offset = match.end()
        if match.group() == "/*":
            depth = 1
            while depth and (block := block_token.search(sql_query, offset)):
                depth += 1 if block.group() == "/*" else -1
                offset = block.end()
            if depth:
                break
            continue
        child_uuid = comment_placeholders.get(match.group())
        if (
            child_uuid is not None
            and match.start() > last_end
            and sql_query[match.start() - 1] == "\n"
            and sql_query[offset : offset + 1] == "\n"
        ):
            pieces.append((sql_query[last_end : match.start() - 1], child_uuid))
            last_end = offset + 1
    pieces.append((sql_query[last_end:], None))
    return pieces


def remove_comments(sql_query: str, uuids: List[str]) -> str:
    """Removes comments associated with child uuids in a query"""
    return "".join(text for text, _ in _split_uuid_comments(sql_query, uuids))


def _validate_iceberg_named_version_ref(
    value: Optional[str], param_name: str
) -> Optional[str]:
    """Validate a non-empty Iceberg tag/branch/version-ref name."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(
            f"'{param_name}' must be a string Iceberg name, "
            f"got {type(value).__name__}."
        )
    stripped = value.strip()
    if not stripped:
        raise ValueError(f"'{param_name}' must be a non-empty Iceberg name.")
    return stripped


class TimeTravelConfig(NamedTuple):
    """Configuration for time travel operations."""

    time_travel_mode: str  # 'at' or 'before'
    statement: Optional[str] = None
    offset: Optional[int] = None
    timestamp: Optional[str] = None
    timestamp_type: Optional[str] = None
    stream: Optional[str] = None
    version: Optional[int] = None
    version_tag: Optional[str] = None
    version_ref: Optional[str] = None
    branch: Optional[str] = None
    changes: Optional[str] = None  # 'DEFAULT' or 'APPEND_ONLY'
    end_statement: Optional[str] = None
    end_offset: Optional[int] = None
    end_timestamp: Optional[str] = None
    end_timestamp_type: Optional[str] = None

    @staticmethod
    def _normalize_end_offset(end_offset: Optional[Union[int, str]]) -> Optional[int]:
        """Returns ``end_offset`` as an int, accepting integer strings."""
        if end_offset is None:
            return None
        if isinstance(end_offset, numbers.Integral) and not isinstance(
            end_offset, bool
        ):
            normalized = int(end_offset)
        elif isinstance(end_offset, str) and re.fullmatch(
            r"[-+]?[0-9]+", end_offset.strip()
        ):
            normalized = int(end_offset.strip())
        else:
            raise ValueError(
                f"'end_offset' must be an integer number of seconds, got {end_offset!r}."
            )
        if normalized > 0:
            raise ValueError(
                "'end_offset' must be zero or a negative number of seconds in the "
                f"past, got {normalized}."
            )
        return normalized

    @staticmethod
    def _normalize_timestamp(
        timestamp: Optional[Union[str, datetime.datetime]],
        timestamp_type: Optional[Union[str, "TimestampTimeZone"]],
        type_param_name: str,
    ) -> Tuple[Optional[str], Optional[str]]:
        """Returns the normalized ``(timestamp, timestamp_type)`` pair."""
        normalized_timestamp = None
        if timestamp is not None:
            normalized_timestamp = str(timestamp).strip()
            if isinstance(timestamp, datetime.datetime):
                if timestamp.tzinfo is not None and timestamp_type is None:
                    timestamp_type = "TZ"

        if timestamp_type is not None:
            if hasattr(timestamp_type, "value"):
                timestamp_type = (
                    timestamp_type.value.upper()
                    if timestamp_type.value != "default"
                    else "NTZ"
                )
            else:
                timestamp_type = timestamp_type.upper()

            if timestamp_type not in ["NTZ", "LTZ", "TZ"]:
                raise ValueError(
                    f"'{type_param_name}' value {timestamp_type} must be None or one of 'NTZ', 'LTZ', or 'TZ'."
                )
        return normalized_timestamp, timestamp_type

    @staticmethod
    def validate_and_normalize_params(
        time_travel_mode: Optional[Literal["at", "before"]] = None,
        statement: Optional[str] = None,
        offset: Optional[int] = None,
        timestamp: Optional[Union[str, datetime.datetime]] = None,
        timestamp_type: Optional[Union[str, "TimestampTimeZone"]] = None,
        stream: Optional[str] = None,
        version: Optional[int] = None,
        version_tag: Optional[str] = None,
        version_ref: Optional[str] = None,
        branch: Optional[str] = None,
        changes: Optional[Literal["default", "append_only"]] = None,
        end_statement: Optional[str] = None,
        end_offset: Optional[int] = None,
        end_timestamp: Optional[Union[str, datetime.datetime]] = None,
        end_timestamp_type: Optional[Union[str, "TimestampTimeZone"]] = None,
    ) -> Optional["TimeTravelConfig"]:
        """
        Validates and normalizes time travel parameters.

        timestamp_type handling:
            - datetime with timezone + timestamp_type NOT provided → auto-sets to 'TZ'
            - datetime with timezone + timestamp_type explicitly provided → uses provided timestamp_type
            - datetime without timezone (naive) + timestamp_type NOT provided → no casting, raw string (timestamp_type=None)
            - datetime without timezone (naive) + timestamp_type explicitly provided → uses provided timestamp_type
            - string timestamps + timestamp_type NOT provided → no casting, raw string (timestamp_type=None, Snowflake native handling)
            - string timestamps + timestamp_type explicitly provided → uses TO_TIMESTAMP_XXX casting

        This behavior preserves timezone information for datetime objects, provides sensible defaults
        for naive datetime objects, and lets Snowflake handle string timestamp formats natively unless
        explicit casting is requested.

        ``end_timestamp``/``end_timestamp_type`` are normalized the same way.

        ``changes`` ('default' or 'append_only', case-insensitive) adds a CHANGES clause
        and requires a time travel mode with exactly one of ``statement``, ``offset``,
        ``timestamp`` or ``stream``; the Iceberg selectors are rejected. The ``end_*``
        arguments add an END clause, require ``changes`` and are mutually exclusive.

        Returns:
            TimeTravelConfig if time travel is specified, None otherwise.
        Raises:
            ValueError: If parameters are invalid.
        """
        version_tag = _validate_iceberg_named_version_ref(version_tag, "version_tag")
        version_ref = _validate_iceberg_named_version_ref(version_ref, "version_ref")
        branch = _validate_iceberg_named_version_ref(branch, "branch")

        named_ref_count = sum(
            arg is not None for arg in (version_tag, version_ref, branch)
        )
        if named_ref_count > 1:
            raise ValueError(
                "Exactly one of 'version_tag', 'version_ref', or 'branch' may be "
                "provided for Iceberg named-ref time travel."
            )

        time_travel_arg_count = sum(
            arg is not None
            for arg in (
                statement,
                offset,
                timestamp,
                stream,
                version,
                version_tag,
                version_ref,
                branch,
            )
        )

        if changes is not None:
            if not isinstance(changes, str) or changes.upper() not in (
                "DEFAULT",
                "APPEND_ONLY",
            ):
                raise ValueError(
                    f"Invalid 'changes' value: {changes!r}. Must be 'default' or 'append_only'."
                )
            changes = changes.upper()
            if any(
                arg is not None for arg in (version, version_tag, version_ref, branch)
            ):
                raise ValueError(
                    "'changes' cannot be used with 'version', 'version_tag', "
                    "'version_ref' or 'branch'. It requires exactly one of "
                    "'statement', 'offset', 'timestamp' or 'stream'."
                )

        end_arg_count = sum(
            arg is not None for arg in (end_statement, end_offset, end_timestamp)
        )
        if end_arg_count > 1:
            raise ValueError(
                "At most one of 'end_statement', 'end_offset', or 'end_timestamp' "
                "may be provided."
            )
        if end_arg_count == 1 and changes is None:
            raise ValueError(
                "'end_statement', 'end_offset' and 'end_timestamp' can only be used "
                "together with 'changes'."
            )
        if end_timestamp_type is not None and end_timestamp is None:
            raise ValueError("'end_timestamp_type' requires 'end_timestamp'.")
        end_offset = TimeTravelConfig._normalize_end_offset(end_offset)

        # Validate mode
        if time_travel_mode is None:
            if changes is not None:
                raise ValueError(
                    "'changes' requires time travel mode 'at' or 'before' with exactly "
                    "one of 'statement', 'offset', 'timestamp' or 'stream'."
                )
            if time_travel_arg_count == 0:
                return None
            else:
                raise ValueError(
                    "Must specify time travel mode 'at' or 'before' if any other time travel parameter is provided."
                )

        if time_travel_mode.lower() not in ["at", "before"]:
            raise ValueError(
                f"Invalid time travel mode: {time_travel_mode}. Must be 'at' or 'before'."
            )

        # version (Iceberg snapshot id) only works with 'at' mode — matches
        # Snowflake's ``AT(VERSION => <id>)`` grammar and Spark Iceberg's
        # ``snapshot-id`` option semantics ("read snapshot N", not "before N").
        if version is not None and time_travel_mode.lower() != "at":
            raise ValueError(
                "Iceberg snapshot version time travel can only be used with "
                "time_travel_mode='at', not 'before'."
            )

        # Validate version type — snapshot IDs are 64-bit integers in Iceberg.
        # Reject bool explicitly because ``isinstance(True, int)`` is True in Python.
        if version is not None and (
            not isinstance(version, int) or isinstance(version, bool)
        ):
            raise ValueError(
                f"'version' must be an int Iceberg snapshot id, got {type(version).__name__}."
            )

        # Named Iceberg refs (tag / branch / version_ref) map to Snowflake's
        # ``AT(VERSION_REF => '<name>')`` grammar and only work with 'at' mode.
        for param_name, param_value in (
            ("version_tag", version_tag),
            ("version_ref", version_ref),
            ("branch", branch),
        ):
            if param_value is not None and time_travel_mode.lower() != "at":
                raise ValueError(
                    f"Iceberg {param_name} time travel can only be used with "
                    "time_travel_mode='at', not 'before'."
                )

        # Validate exactly one parameter is provided
        if time_travel_arg_count != 1 and changes is not None:
            raise ValueError(
                "'changes' requires time travel mode 'at' or 'before' with exactly "
                "one of 'statement', 'offset', 'timestamp' or 'stream'."
            )
        if time_travel_arg_count != 1:
            raise ValueError(
                "Exactly one of 'statement', 'offset', 'timestamp', 'stream', "
                "'version', 'version_tag', 'version_ref', or 'branch' must be "
                "provided."
            )

        normalized_timestamp, timestamp_type = TimeTravelConfig._normalize_timestamp(
            timestamp, timestamp_type, "timestamp_type"
        )
        (
            normalized_end_timestamp,
            end_timestamp_type,
        ) = TimeTravelConfig._normalize_timestamp(
            end_timestamp, end_timestamp_type, "end_timestamp_type"
        )

        return TimeTravelConfig(
            time_travel_mode=time_travel_mode,
            statement=statement,
            offset=offset,
            timestamp=normalized_timestamp,
            timestamp_type=timestamp_type,
            stream=stream,
            version=version,
            version_tag=version_tag,
            version_ref=version_ref,
            branch=branch,
            changes=changes,
            end_statement=end_statement,
            end_offset=end_offset,
            end_timestamp=normalized_end_timestamp,
            end_timestamp_type=end_timestamp_type,
        )

    def generate_sql_clause(self) -> str:
        """
        Generates the time travel SQL clause.
        Args:
            config: Time travel configuration.
        Returns:
            SQL clause like " AT (TIMESTAMP => TO_TIMESTAMP_NTZ('...'))",
            " CHANGES (INFORMATION => DEFAULT) AT (STATEMENT => '...') END (OFFSET => -1)"
            for change-tracking reads,
            " AT (VERSION => 1234567890)" for Iceberg snapshot id time travel,
            or " AT (VERSION_REF => 'audit-branch')" for Iceberg tag/branch
            time travel.

        Note on escaping: string-valued parameters (``statement``,
        ``stream``, ``version_tag``, ``version_ref``, ``branch``,
        ``timestamp``) are embedded inside
        single-quoted SQL literals via the existing ``str_to_sql``
        helper in ``analyzer.datatype_mapper`` so embedded ``'``, ``\\``
        and newline characters are properly escaped. This keeps the
        emission consistent with the rest of Snowpark Python's SQL
        generation and avoids both broken SQL and injection surface
        (e.g. ``x'); DROP TABLE foo; --``). Numeric parameters
        (``offset``, ``version``) are not quoted and don't need
        escaping.

        ``str_to_sql`` is imported lazily here because
        ``analyzer.datatype_mapper`` imports from this module at top
        level — same pattern used elsewhere in this file for analyzer
        cross-references.
        """
        from snowflake.snowpark._internal.analyzer.datatype_mapper import str_to_sql

        def timestamp_to_sql(timestamp: str, timestamp_type: Optional[str]) -> str:
            if timestamp_type is None:
                return str_to_sql(timestamp)
            func_name = {
                "NTZ": "TO_TIMESTAMP_NTZ",
                "LTZ": "TO_TIMESTAMP_LTZ",
                "TZ": "TO_TIMESTAMP_TZ",
            }.get(timestamp_type.upper(), "TO_TIMESTAMP")
            return f"{func_name}({str_to_sql(timestamp)})"

        clause = (
            f" CHANGES (INFORMATION => {self.changes})"
            if self.changes is not None
            else ""
        )
        clause += f" {self.time_travel_mode.upper()} "

        if self.statement is not None:
            clause += f"(STATEMENT => {str_to_sql(self.statement)})"
        elif self.offset is not None:
            clause += f"(OFFSET => {self.offset})"
        elif self.stream is not None:
            clause += f"(STREAM => {str_to_sql(self.stream)})"
        elif self.version is not None:
            clause += f"(VERSION => {self.version})"
        elif self.version_ref is not None:
            clause += f"(VERSION_REF => {str_to_sql(self.version_ref)})"
        elif self.branch is not None:
            clause += f"(VERSION_REF => {str_to_sql(self.branch)})"
        elif self.version_tag is not None:
            clause += f"(VERSION_REF => {str_to_sql(self.version_tag)})"
        elif self.timestamp is not None:
            clause += f"(TIMESTAMP => {timestamp_to_sql(self.timestamp, self.timestamp_type)})"

        if self.end_statement is not None:
            clause += f" END (STATEMENT => {str_to_sql(self.end_statement)})"
        elif self.end_offset is not None:
            clause += f" END (OFFSET => {self.end_offset})"
        elif self.end_timestamp is not None:
            clause += f" END (TIMESTAMP => {timestamp_to_sql(self.end_timestamp, self.end_timestamp_type)})"

        return clause


class IcebergChangesConfig(NamedTuple):
    """Configuration for Iceberg incremental reads via ``SPARK_INCREMENTAL_READ``.

    Spark Iceberg exposes incremental reads through::

        spark.read.format("iceberg")
            .option("start-snapshot-id", S1)
            .option("end-snapshot-id", S2)  # optional
            .load("table")

    Snowflake translates this to::

        SELECT * FROM TABLE(
            SPARK_INCREMENTAL_READ('<table>', S1 [, S2])
        )

    When ``end_version`` is omitted, the third argument is omitted and
    Snowflake reads append-only changes through the current snapshot.
    """

    start_version: int
    end_version: Optional[int] = None
    information: str = "APPEND_ONLY"

    @staticmethod
    def _coerce_snapshot_id(value: object, option_name: str) -> int:
        if isinstance(value, bool):
            raise ValueError(
                f"'{option_name}' must be a 64-bit integer Iceberg snapshot id, "
                f"got {type(value).__name__}."
            )
        try:
            snapshot_id = int(value)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            raise ValueError(
                f"'{option_name}' must be a 64-bit integer Iceberg snapshot id, "
                f"got {value!r}."
            ) from None
        return snapshot_id

    @staticmethod
    def validate_and_normalize_params(
        start_snapshot_id: Optional[int] = None,
        end_snapshot_id: Optional[int] = None,
        information: str = "APPEND_ONLY",
    ) -> Optional["IcebergChangesConfig"]:
        if start_snapshot_id is None and end_snapshot_id is None:
            return None
        if start_snapshot_id is None:
            raise ValueError(
                "Iceberg incremental read requires 'start-snapshot-id'; "
                "'end-snapshot-id' cannot be used alone."
            )
        start = IcebergChangesConfig._coerce_snapshot_id(
            start_snapshot_id, "start-snapshot-id"
        )
        end = None
        if end_snapshot_id is not None:
            end = IcebergChangesConfig._coerce_snapshot_id(
                end_snapshot_id, "end-snapshot-id"
            )
        info = information.upper()
        if info not in ("APPEND_ONLY", "DEFAULT"):
            raise ValueError(
                "Iceberg incremental read 'information' must be 'APPEND_ONLY' "
                f"or 'DEFAULT', got {information!r}."
            )
        return IcebergChangesConfig(
            start_version=start, end_version=end, information=info
        )

    def generate_table_reference(self, table_name: str) -> str:
        """Return a ``TABLE(SPARK_INCREMENTAL_READ(...))`` source for *table_name*.

        ``SPARK_INCREMENTAL_READ`` takes the table as its first **VARCHAR**
        argument (not a SQL identifier), so we quote *table_name* with
        :func:`~snowflake.snowpark._internal.analyzer.datatype_mapper.str_to_sql`.
        The string is passed through unchanged from the Spark read path
        (``session.table(...)`` / ``DataFrameReader.load(...)``); callers that
        need a catalog-linked or multi-part name should supply the same FQN
        they would use in a ``CHANGES`` read (e.g. ``db.schema.table``).
        Snowflake resolves partial names inside the TVF using session context.
        """
        from snowflake.snowpark._internal.analyzer.datatype_mapper import str_to_sql

        args = f"{str_to_sql(table_name)}, {self.start_version}"
        if self.end_version is not None:
            args += f", {self.end_version}"
        return f"TABLE(SPARK_INCREMENTAL_READ({args}))"


def get_line_numbers(
    commented_sql_query: str,
    child_uuids: List[str],
    parent_uuid: str,
) -> List["QueryLineInterval"]:
    """Return ownership intervals in the SQL with exact UUID envelopes removed.

    The start/end lines are inclusive. Half-open character offsets distinguish
    inline children and parent text on the same line. ``child_offset`` records
    the offset of a piece within its owning child's SQL, including pieces after
    a nested marker. Newlines inside literals count just like all other newlines.
    """
    from snowflake.snowpark._internal.analyzer.snowflake_plan import QueryLineInterval

    # Offset ranges are half-open and refer to the byte-preserved SQL (Python
    # string offsets). Lines remain available for callers without a position.
    intervals = []
    offset = line = 0
    owners = [(parent_uuid, 0)]
    for text, child_uuid in _split_uuid_comments(commented_sql_query, child_uuids):
        end_line = line + text.count("\n")
        if text:
            owner, origin = owners[-1]
            intervals.append(
                QueryLineInterval(
                    line,
                    max(line, end_line - text.endswith("\n")),
                    owner,
                    start_offset=offset,
                    end_offset=offset + len(text),
                    child_offset=offset - origin,
                )
            )
        offset += len(text)
        line = end_line
        if child_uuid is not None:
            if owners[-1][0] == child_uuid:
                owners.pop()
            else:
                owners.append((child_uuid, offset))
    # The final empty line / EOF belongs to the enclosing query, not a child
    # whose closing marker precedes it.
    if not intervals or intervals[-1].end < line:
        intervals.append(
            QueryLineInterval(line, line, parent_uuid, offset, offset, offset)
        )
    return intervals


def create_prompt_column_from_template(
    template: str,
    placeholder_to_column: Union[
        Dict[str, "snowflake.snowpark.Column"], List["snowflake.snowpark.Column"]
    ],
    _emit_ast: bool = True,
) -> "snowflake.snowpark.Column":
    """
    Creates a prompt Column object from a template string with placeholders.

    Args:
        template: A string containing placeholders (either named like {name} or positional like {0})
        placeholder_to_column: Either:
            - A dict mapping placeholder names to Column objects
            - A list of Column objects for positional placeholders
        _emit_ast: Whether to emit AST

    Returns:
        A prompt Column object
    """
    from snowflake.snowpark.functions import prompt

    if isinstance(placeholder_to_column, dict):
        # Handle named placeholders
        # First validate that all provided columns are used in the template
        named_placeholders = set(re.findall(r"\{([^{}]+)\}", template))
        provided_keys = set(placeholder_to_column.keys())
        unused_columns = provided_keys - named_placeholders
        if unused_columns:
            raise ValueError(
                f"The following column placeholders were provided but not used in the template: {unused_columns}"
            )

        # Track which placeholders we've seen and their order
        seen_placeholders = []
        placeholder_positions = {}

        def replace_placeholder(match: "re.Match[str]") -> str:
            placeholder_name = match.group(1)
            if placeholder_name not in placeholder_to_column:
                raise ValueError(
                    f"Placeholder '{{{placeholder_name}}}' in template not found in provided columns. "
                    f"Available placeholders: {list(placeholder_to_column.keys())}"
                )

            # Assign position if not seen before
            if placeholder_name not in placeholder_positions:
                placeholder_positions[placeholder_name] = len(seen_placeholders)
                seen_placeholders.append(placeholder_name)

            return "{" + str(placeholder_positions[placeholder_name]) + "}"

        # Replace all named placeholders with positional ones
        rewritten_template = re.sub(r"\{([^{}]+)\}", replace_placeholder, template)

        # Build ordered list of columns based on the order they appeared in the template
        ordered_columns = [placeholder_to_column[name] for name in seen_placeholders]

        # Create and return the prompt Column
        return prompt(rewritten_template, *ordered_columns, _emit_ast=_emit_ast)

    elif isinstance(placeholder_to_column, list):
        # Handle positional placeholders
        # Find all positional placeholders
        positional_placeholders = re.findall(r"\{(\d+)\}", template)
        num_placeholders = len(
            set(positional_placeholders)
        )  # Count unique placeholders
        num_columns = len(placeholder_to_column)

        if num_placeholders == 0:
            # No placeholders found - auto-append them at the end
            placeholders_to_add = " ".join([f"{{{i}}}" for i in range(num_columns)])
            template = f"{template} {placeholders_to_add}"
        elif num_placeholders != num_columns:
            # Validate that number of placeholders matches number of columns
            raise ValueError(
                f"Number of positional placeholders ({num_placeholders}) does not match "
                f"number of columns provided ({num_columns}). "
                f"Found placeholders: {{{', '.join(sorted(set(positional_placeholders)))}}}"
            )

        # Create and return the prompt Column with the list of columns
        return prompt(template, *placeholder_to_column, _emit_ast=_emit_ast)

    else:
        raise TypeError(
            "placeholder_to_column must be a list of Columns or a dict mapping placeholder names to Columns"
        )


def get_plan_from_line_numbers(
    plan_node: Union["SnowflakePlan", "Selectable"],
    line_number: int,
    position: Optional[int] = None,
) -> Tuple["SnowflakePlan", Optional[List["TraceNode"]]]:
    """Return the owner of a SQL location and its effective trace nodes, using
    columns when available."""
    return _get_plan_from_sql_coordinates(plan_node, line_number, position)[:2]


def _get_plan_from_sql_coordinates(
    plan_node: Union["SnowflakePlan", "Selectable"],
    line_number: int,
    position: Optional[int],
) -> Tuple["SnowflakePlan", Optional[List["TraceNode"]], int, Optional[int]]:
    """Return the owning plan, its effective trace nodes and the coordinates
    relative to its unstripped SQL, without mutating the plan.

    A node without trace nodes inherits those of its nearest ancestor for this lookup only.
    Each parent node has a list of disjoint query line intervals, which are sorted by start line number,
    and each interval is associated with a plan node uuid. Exact offsets distinguish inline
    children; older line-only metadata retains the line-based lookup: if the parent is
    responsible for lines 0-10 and its descendants are responsible for lines 11-20 and we are
    searching for line 15, we will search the child for line 4.
    We raise ValueError if the location does not fall within any interval.
    """
    from snowflake.snowpark._internal.analyzer.select_statement import Selectable

    # we binary search for our line number because our intervals are sorted
    def find_interval_containing_line(intervals, line_number):
        left, right = 0, len(intervals) - 1
        while left <= right:
            mid = (left + right) // 2
            start, end = intervals[mid].start, intervals[mid].end

            if start <= line_number <= end:
                return mid
            elif line_number < start:
                right = mid - 1
            else:
                left = mid + 1
        return -1

    # traverse the plan tree to find the plan that contains the line number
    stack = [(plan_node, line_number, None)]
    while stack:
        node, line_number, df_trace_nodes = stack.pop()
        if isinstance(node, Selectable):
            node = node.get_snowflake_plan(skip_schema_query=False)
        if node.df_trace_nodes:
            df_trace_nodes = node.df_trace_nodes
        query_line_intervals = node.queries[-1].query_line_intervals
        offset = None
        if (
            position is not None
            and query_line_intervals
            and all(
                interval.start_offset is not None for interval in query_line_intervals
            )
        ):
            sql = node.queries[-1].sql
            lines = sql.split("\n")
            if not 0 <= line_number < len(lines) or not 0 <= position <= len(
                lines[line_number]
            ):
                raise ValueError("SQL error coordinates are outside the query")
            offset = sum(len(line) + 1 for line in lines[:line_number]) + position
            left, right = 0, len(query_line_intervals)
            while left < right:
                mid = (left + right) // 2
                if query_line_intervals[mid].start_offset <= offset:
                    left = mid + 1
                else:
                    right = mid
            idx = left - 1
            if idx < 0 or offset >= query_line_intervals[idx].end_offset:
                # EOF is owned by the query, rather than a child ending there.
                if offset == len(sql):
                    return node, df_trace_nodes, line_number, position
                raise ValueError("SQL error coordinates are outside the intervals")
        else:
            idx = find_interval_containing_line(query_line_intervals, line_number)
        if idx >= 0:
            uuid = query_line_intervals[idx].uuid
            # When the plan compiler regenerates a plan from its source selectable, the plan
            # takes the queries of the selectable, so its own lines carry the selectable's uuid.
            source_plan = getattr(node, "source_plan", None)
            if node.uuid == uuid or (
                isinstance(source_plan, Selectable) and source_plan.uuid == uuid
            ):
                return node, df_trace_nodes, line_number, position
            else:
                for child in node.children_plan_nodes:
                    if child.uuid == uuid:
                        child_line = line_number - query_line_intervals[idx].start
                        if offset is not None:
                            interval = query_line_intervals[idx]
                            child_sql = (
                                child.sql_query
                                if isinstance(child, Selectable)
                                else child.queries[-1].sql
                            )
                            child_offset = (
                                offset - interval.start_offset + interval.child_offset
                            )
                            child_line = child_sql.count("\n", 0, child_offset)
                            position = (
                                child_offset
                                - child_sql.rfind("\n", 0, child_offset)
                                - 1
                            )
                        stack.append((child, child_line, df_trace_nodes))
                        break
        else:
            raise ValueError(
                f"Line number {line_number} does not fall within any interval"
            )

    raise ValueError(f"Line number {line_number} does not fall within any interval")


def get_plan_from_pre_query_line_number(
    plan_node: Union["SnowflakePlan", "Selectable"],
    query: "Query",
    line_number: int,
) -> Optional[Tuple["SnowflakePlan", Optional[List["TraceNode"]]]]:
    """
    Like get_plan_from_line_numbers, but for a line of ``query``, a query that runs before
    the last query of ``plan_node`` (e.g. the statement of ``session.sql(<non-select>)``
    or the temp table creation of a large local relation). The plan node that owns the
    line can be anywhere below ``plan_node``, so we search the whole tree for it. The
    returned tuple contains the plan and its effective trace nodes, inherited from its
    closest ancestor if it has none, without mutating the plan.
    Returns None if the line or its owner is not found, e.g. for a query generated by
    large query breakdown, which is not owned by a node of the original plan.
    """
    from snowflake.snowpark._internal.analyzer.select_statement import Selectable

    uuid = next(
        (
            interval.uuid
            for interval in query.query_line_intervals
            if interval.start <= line_number <= interval.end
        ),
        None,
    )
    if uuid is None:
        return None
    stack = [(plan_node, None)]
    visited = set()
    while stack:
        node, df_trace_nodes = stack.pop()
        if id(node) in visited:
            continue
        visited.add(id(node))
        if node.df_trace_nodes:
            df_trace_nodes = node.df_trace_nodes
        # A selectable wrapping a snowflake plan (e.g. a large local relation) owns the
        # queries of that plan, which have the uuid of the wrapped plan.
        wrapped_plan = getattr(node, "_snowflake_plan", None)
        if node.uuid == uuid or (
            wrapped_plan is not None and wrapped_plan.uuid == uuid
        ):
            if isinstance(node, Selectable):
                node = node.get_snowflake_plan(skip_schema_query=False)
            return node, node.df_trace_nodes or df_trace_nodes
        stack.extend((child, df_trace_nodes) for child in node.children_plan_nodes)
    return None


@contextlib.contextmanager
def measure_time() -> Callable[[], float]:
    """
    A simple context manager that measures the time taken to execute a code block
    """
    start_time = end_time = perf_counter()
    yield lambda: end_time - start_time
    end_time = perf_counter()


def validate_sample_seed(seed: Optional[Any]) -> Optional[int]:
    """Returns ``seed`` as an ``int`` (or ``None`` if unset) after checking that Snowflake accepts it.

    The seed is embedded into the SAMPLE clause of the generated SQL, so it must be an
    integer in [0, 2147483647]. Integral floats (e.g. ``1.0``) and strings of ASCII digits
    (e.g. ``"7"``) are converted to ``int`` because they were accepted before this validation.
    ``bool`` is rejected even though it is an ``int`` subclass.
    """
    if seed is None:
        return None
    value = None
    if isinstance(seed, bool):
        pass
    elif isinstance(seed, numbers.Integral):
        value = int(seed)
    elif isinstance(seed, numbers.Real):
        if float(seed).is_integer():
            value = int(seed)
    elif isinstance(seed, str):
        stripped = seed.strip()
        if stripped.isascii() and stripped.isdigit():
            value = int(stripped)
    if value is None or not 0 <= value <= 2147483647:
        raise ValueError(
            f"'seed' must be an integer between 0 and 2147483647, got {seed!r}."
        )
    return value
