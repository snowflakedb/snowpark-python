#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import json
import os
import re
import time
from collections import defaultdict
from collections.abc import Iterable
from logging import getLogger
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    Literal,
    Optional,
    Tuple,
    Type,
    Union,
    Callable,
)
from datetime import datetime

import snowflake.snowpark
import snowflake.snowpark.context as context
import snowflake.snowpark._internal.proto.generated.ast_pb2 as proto
from snowflake.snowpark._internal.analyzer.analyzer_utils import (
    convert_value_to_sql_option,
    create_file_format_statement,
    drop_file_format_if_exists_statement,
    infer_schema_statement,
    quote_name_without_upper_casing,
    single_quote,
    unquote_if_quoted,
)
from snowflake.snowpark._internal.analyzer.expression import Attribute
from snowflake.snowpark._internal.analyzer.snowflake_plan_node import ReadFileNode
from snowflake.snowpark._internal.analyzer.unary_expression import Alias
from snowflake.snowpark._internal.ast.utils import (
    build_expr_from_python_val,
    build_proto_from_struct_type,
    build_table_name,
    with_src_position,
)
from snowflake.snowpark._internal import document_reader
from snowflake.snowpark._internal.data_source import JDBC
from snowflake.snowpark._internal.data_source.datasource_partitioner import (
    DataSourcePartitioner,
)
from snowflake.snowpark._internal.data_source.datasource_typing import Connection
from snowflake.snowpark._internal.data_source.utils import (
    STATEMENT_PARAMS_DATA_SOURCE,
    DATA_SOURCE_DBAPI_SIGNATURE,
    create_data_source_table_and_stage,
    local_ingestion,
    STATEMENT_PARAMS_DATA_SOURCE_JDBC,
    DATA_SOURCE_JDBC_SIGNATURE,
    get_jdbc_dbms,
)
from snowflake.snowpark._internal.error_message import SnowparkClientExceptionMessages
from snowflake.snowpark._internal.telemetry import TelemetryField, set_api_call_source
from snowflake.snowpark._internal.type_utils import (
    ColumnOrName,
    convert_sf_to_sp_type,
    convert_sp_to_sf_type,
    most_permissive_type,
    type_string_to_type_object,
    _parse_structured_type_str,
)
from snowflake.snowpark._internal.udf_utils import get_types_from_type_hints
from snowflake.snowpark._internal.utils import (
    SNOWURL_PREFIX,
    STAGE_PREFIX,
    XML_ROW_TAG_STRING,
    XML_ROW_DATA_COLUMN_NAME,
    XML_READER_FILE_PATH,
    XML_SCHEMA_INFERENCE_FILE_PATH,
    XML_READER_API_SIGNATURE,
    INFER_SCHEMA_FORMAT_TYPES,
    SNOWFLAKE_PATH_PREFIXES,
    TempObjectType,
    get_aliased_option_name,
    get_copy_into_table_options,
    get_stage_parts,
    is_in_stored_procedure,
    parse_positional_args_to_list_variadic,
    private_preview,
    publicapi,
    random_name_for_temp_object,
    warning,
    experimental,
    IcebergChangesConfig,
    TimeTravelConfig,
)
from snowflake.snowpark.column import METADATA_COLUMN_TYPES, Column, _to_col_if_str
from snowflake.snowpark.dataframe import DataFrame
from snowflake.snowpark.exceptions import (
    SnowparkSessionException,
    SnowparkDataframeReaderException,
)
from snowflake.snowpark.functions import (
    sql_expr,
    col,
    concat,
    lit,
    to_file,
    parse_json,
    ai_complete,
    table_function,
)
from snowflake.snowpark.mock._connection import MockServerConnection
from snowflake.snowpark.table import Table
from snowflake.snowpark.types import (
    ArrayType,
    MapType,
    StringType,
    StructType,
    TimestampTimeZone,
    VariantType,
    StructField,
)

if TYPE_CHECKING:
    from snowflake.snowpark.datasource import DataSourceLike

logger = getLogger(__name__)


_NOT_NULL_RE = re.compile(r"\s+NOT\s+NULL", re.IGNORECASE)


LOCAL_TESTING_SUPPORTED_FILE_FORMAT = ("JSON",)

# Time travel parameters that make a read a change-tracking (CHANGES) read.
_CHANGES_PARAMS = (
    "changes",
    "end_statement",
    "end_offset",
    "end_timestamp",
    "end_timestamp_type",
)

_TIME_TRAVEL_OPTIONS_PARAMS_MAP = {
    "TIME_TRAVEL_MODE": "time_travel_mode",
    "STATEMENT": "statement",
    "OFFSET": "offset",
    "TIMESTAMP": "timestamp",
    "TIMESTAMP_TYPE": "timestamp_type",
    "STREAM": "stream",
    **{param.upper(): param for param in _CHANGES_PARAMS},
}

READER_OPTIONS_ALIAS_MAP = {
    "DELIMITER": "FIELD_DELIMITER",
    "HEADER": "PARSE_HEADER",
    "PATHGLOBFILTER": "PATTERN",
    "FILENAMEPATTERN": "PATTERN",
    "INFERSCHEMA": "INFER_SCHEMA",
    "SAMPLINGRATIO": "SAMPLING_RATIO",
    "SEP": "FIELD_DELIMITER",
    "LINESEP": "RECORD_DELIMITER",
    "QUOTE": "FIELD_OPTIONALLY_ENCLOSED_BY",
    "NULLVALUE": "NULL_IF",
    "DATEFORMAT": "DATE_FORMAT",
    "TIMESTAMPFORMAT": "TIMESTAMP_FORMAT",
}

_MAX_RETRY_TIME = 3


def _validate_stage_path(path: str) -> str:
    stripped_path = path.strip("\"'")
    if not any(stripped_path.startswith(prefix) for prefix in SNOWFLAKE_PATH_PREFIXES):
        raise ValueError(
            f"'{path}' is an invalid Snowflake stage location. DataFrameReader can only read files from stage locations."
        )
    return path


def _extract_time_travel_from_options(options: dict) -> dict:
    """
    Extract time travel options from DataFrameReader options.

    Special handling for 'AS-OF-TIMESTAMP' (PySpark compatibility):
    - Automatically sets time_travel_mode to 'at'
    - Cannot be used with time_travel_mode='before' (raises error)
    - Cannot be mixed with regular 'timestamp' option (raises error)

    Special handling for 'SNAPSHOT-ID' / 'SNAPSHOT_ID' (Spark Iceberg
    compatibility) — both aliases map to the internal ``version`` time
    travel parameter:
    - Automatically set time_travel_mode to 'at'
      (Iceberg snapshot ids only support ``AT(VERSION => N)``, not ``BEFORE``)
    - Cannot be used with time_travel_mode='before' (raises error)

    Special handling for 'VERSION_TAG' / 'VERSION-TAG' (Iceberg tag name) —
    both aliases map to the internal ``version_tag`` time travel parameter
    and emit ``AT(VERSION_REF => '<name>')`` on the Snowflake side.

    Special handling for 'VERSION_REF' / 'VERSION-REF' (Iceberg tag or
    branch name) — maps to the internal ``version_ref`` parameter.

    Special handling for 'BRANCH' (Spark Iceberg WAP branch read) — maps
    to the internal ``branch`` parameter and emits
    ``AT(VERSION_REF => '<name>')``.

    Special handling for 'TAG' (Spark Iceberg ``SparkReadOptions.TAG``) —
    maps to the internal ``version_tag`` parameter.
    """
    result = {}
    excluded_keys = set()

    # Handle PySpark as-of-timestamp special case
    if "AS-OF-TIMESTAMP" in options:
        if (
            "TIME_TRAVEL_MODE" in options
            and options["TIME_TRAVEL_MODE"].lower() == "before"
        ):
            raise ValueError(
                "Cannot use 'as-of-timestamp' option with time_travel_mode='before'"
            )
        if "TIMESTAMP" in options:
            raise ValueError(
                "Cannot use both 'as-of-timestamp' and 'timestamp' options."
            )
        result["time_travel_mode"] = "at"
        result["timestamp"] = options["AS-OF-TIMESTAMP"]
        excluded_keys.add("TIMESTAMP")

    # Handle Iceberg snapshot id (Spark ``snapshot-id`` / ``snapshot_id``).
    # Auto-sets mode='at' since ``AT(VERSION => N)`` is the only valid form.
    snapshot_id_value = options.get("SNAPSHOT-ID")
    snapshot_id_source = "snapshot-id"
    if snapshot_id_value is None:
        snapshot_id_value = options.get("SNAPSHOT_ID")
        snapshot_id_source = "snapshot_id"
    if snapshot_id_value is not None:
        if (
            "TIME_TRAVEL_MODE" in options
            and options["TIME_TRAVEL_MODE"].lower() == "before"
        ):
            raise ValueError(
                f"Cannot use '{snapshot_id_source}' option with "
                "time_travel_mode='before'. Iceberg snapshot id time travel "
                "only supports time_travel_mode='at'."
            )
        # Coerce string snapshot ids (Spark accepts both string and long
        # literals via .option(); we normalize to int so the SQL emits an
        # unquoted long).
        try:
            result["version"] = int(snapshot_id_value)
        except (TypeError, ValueError):
            raise ValueError(
                f"'{snapshot_id_source}' must be a 64-bit integer Iceberg "
                f"snapshot id, got {snapshot_id_value!r}."
            )
        result["time_travel_mode"] = "at"

    def _set_named_ref_option(
        result: dict,
        *,
        param_name: str,
        option_source: str,
        raw_value: Any,
    ) -> None:
        if (
            "TIME_TRAVEL_MODE" in options
            and options["TIME_TRAVEL_MODE"].lower() == "before"
        ):
            raise ValueError(
                f"Cannot use '{option_source}' option with "
                "time_travel_mode='before'. Iceberg named-ref time travel "
                "only supports time_travel_mode='at'."
            )
        result[param_name] = str(raw_value)
        result["time_travel_mode"] = "at"

    # Handle Iceberg tag (``version_tag`` / ``version-tag`` / Spark ``tag``).
    version_tag_value = options.get("VERSION_TAG")
    version_tag_source = "version_tag"
    if version_tag_value is None:
        version_tag_value = options.get("VERSION-TAG")
        version_tag_source = "version-tag"
    if version_tag_value is None:
        version_tag_value = options.get("TAG")
        version_tag_source = "tag"
    if version_tag_value is not None:
        _set_named_ref_option(
            result,
            param_name="version_tag",
            option_source=version_tag_source,
            raw_value=version_tag_value,
        )

    version_ref_value = options.get("VERSION_REF")
    version_ref_source = "version_ref"
    if version_ref_value is None:
        version_ref_value = options.get("VERSION-REF")
        version_ref_source = "version-ref"
    if version_ref_value is not None:
        _set_named_ref_option(
            result,
            param_name="version_ref",
            option_source=version_ref_source,
            raw_value=version_ref_value,
        )

    branch_value = options.get("BRANCH")
    if branch_value is not None:
        _set_named_ref_option(
            result,
            param_name="branch",
            option_source="branch",
            raw_value=branch_value,
        )

    for option_key, param_name in _TIME_TRAVEL_OPTIONS_PARAMS_MAP.items():
        if option_key in options and option_key not in excluded_keys:
            result[param_name] = options[option_key]

    return result


def _get_reader_option(options: dict, *keys: str):
    """Case-insensitive lookup for a reader option key."""
    for key in keys:
        for option_key, value in options.items():
            if option_key.upper() == key.upper():
                return value
    return None


def _extract_iceberg_changes_from_options(options: dict) -> dict:
    """Extract Spark Iceberg incremental-read options from a reader dict.

    Maps ``start-snapshot-id`` / ``end-snapshot-id`` (and underscore
    variants) to internal ``start_snapshot_id`` / ``end_snapshot_id``
    kwargs consumed by :meth:`Session.table`.
    """
    start = _get_reader_option(options, "start-snapshot-id", "start_snapshot_id")
    end = _get_reader_option(options, "end-snapshot-id", "end_snapshot_id")
    if start is None and end is None:
        return {}
    if start is None:
        raise ValueError(
            "Iceberg incremental read requires 'start-snapshot-id'; "
            "'end-snapshot-id' cannot be used alone."
        )
    start_id = IcebergChangesConfig._coerce_snapshot_id(start, "start-snapshot-id")
    end_id = None
    if end is not None:
        end_id = IcebergChangesConfig._coerce_snapshot_id(end, "end-snapshot-id")
    return {"start_snapshot_id": start_id, "end_snapshot_id": end_id}


_CHANGES_OPTION_KEYS = {param.upper() for param in _CHANGES_PARAMS}

# Iceberg selectors that default the time travel mode to 'at'.
_ICEBERG_TIME_TRAVEL_PARAMS = {"version", "version_tag", "version_ref", "branch"}

# Direct time travel arguments that do not select the direct-argument path of
# DataFrameReader.table on their own; without a mode they fall through to the
# reader options.
_POINT_IN_TIME_PARAMS = {"statement", "offset", "timestamp", "timestamp_type", "stream"}

_OTHER_TIME_TRAVEL_OPTION_KEYS = (
    "AS-OF-TIMESTAMP",
    "SNAPSHOT-ID",
    "SNAPSHOT_ID",
    "VERSION_TAG",
    "VERSION-TAG",
    "TAG",
    "VERSION_REF",
    "VERSION-REF",
    "BRANCH",
)


def _time_travel_option_keys(options: dict) -> list[str]:
    """Return reader option keys that configure time travel."""
    return [
        key
        for key in options
        if key.upper() in _TIME_TRAVEL_OPTIONS_PARAMS_MAP
        or key.upper() in _OTHER_TIME_TRAVEL_OPTION_KEYS
    ]


class DataFrameReader:
    """Provides methods to load data in various supported formats from a Snowflake
    stage to a :class:`DataFrame`. The paths provided to the DataFrameReader must refer
    to Snowflake stages.

    To use this object:

    1. Access an instance of a :class:`DataFrameReader` by using the
    :attr:`Session.read` property.

    2. Specify any `format-specific options <https://docs.snowflake.com/en/sql-reference/sql/create-file-format.html#format-type-options-formattypeoptions>`_ and `copy options <https://docs.snowflake.com/en/sql-reference/sql/copy-into-table.html#copy-options-copyoptions>`_
    by calling the :func:`option` or :func:`options` method. These methods return a
    DataFrameReader that is configured with these options. (Note that although
    specifying copy options can make error handling more robust during the reading
    process, it may have an effect on performance.)

    3. Specify the schema of the data that you plan to load by constructing a
    :class:`types.StructType` object and passing it to the :func:`schema` method if the file format is CSV. Other file
    formats such as JSON, XML, Parquet, ORC, and AVRO don't accept a schema.
    This method returns a :class:`DataFrameReader` that is configured to read data that uses the specified schema.
    Currently, inferring schema is also supported for CSV and JSON formats as a preview feature open to all accounts.

    4. Specify the format of the data by calling the method named after the format
    (e.g. :func:`csv`, :func:`json`, etc.). These methods return a :class:`DataFrame`
    that is configured to load data in the specified format.

    5. Call a :class:`DataFrame` method that performs an action (e.g.
    :func:`DataFrame.collect`) to load the data from the file.

    The following examples demonstrate how to use a DataFrameReader.
            >>> # Create a temp stage to run the example code.
            >>> _ = session.sql("CREATE or REPLACE temp STAGE mystage").collect()

    Example 1:
        Loading the first two columns of a CSV file and skipping the first header line:

            >>> from snowflake.snowpark.types import StructType, StructField, IntegerType, StringType, FloatType
            >>> _ = session.file.put("tests/resources/testCSV.csv", "@mystage", auto_compress=False)
            >>> # Define the schema for the data in the CSV file.
            >>> user_schema = StructType([StructField("a", IntegerType()), StructField("b", StringType()), StructField("c", FloatType())])
            >>> # Create a DataFrame that is configured to load data from the CSV file.
            >>> df = session.read.options({"field_delimiter": ",", "skip_header": 1}).schema(user_schema).csv("@mystage/testCSV.csv")
            >>> # Load the data into the DataFrame and return an array of rows containing the results.
            >>> df.collect()
            [Row(A=2, B='two', C=2.2)]

    Example 2:
        Loading a gzip compressed json file:

            >>> _ = session.file.put("tests/resources/testJson.json", "@mystage", auto_compress=True)
            >>> # Create a DataFrame that is configured to load data from the gzipped JSON file.
            >>> json_df = session.read.option("compression", "gzip").json("@mystage/testJson.json.gz")
            >>> # Load the data into the DataFrame and return an array of rows containing the results.
            >>> json_df.show()
            -----------------------
            |"$1"                 |
            -----------------------
            |{                    |
            |  "color": "Red",    |
            |  "fruit": "Apple",  |
            |  "size": "Large"    |
            |}                    |
            -----------------------
            <BLANKLINE>


    In addition, if you want to load only a subset of files from the stage, you can use the
    `pattern <https://docs.snowflake.com/en/sql-reference/sql/copy-into-table.html#loading-using-pattern-matching>`_
    option to specify a regular expression that matches the files that you want to load.

    Example 3:
        Loading only the CSV files from a stage location:

            >>> from snowflake.snowpark.types import StructType, StructField, IntegerType, StringType
            >>> from snowflake.snowpark.functions import col
            >>> _ = session.file.put("tests/resources/*.csv", "@mystage", auto_compress=False)
            >>> # Define the schema for the data in the CSV files.
            >>> user_schema = StructType([StructField("a", IntegerType()), StructField("b", StringType()), StructField("c", FloatType())])
            >>> # Create a DataFrame that is configured to load data from the CSV files in the stage.
            >>> csv_df = session.read.option("pattern", ".*V[.]csv").schema(user_schema).csv("@mystage").sort(col("a"))
            >>> # Load the data into the DataFrame and return an array of rows containing the results.
            >>> csv_df.collect()
            [Row(A=1, B='one', C=1.2), Row(A=2, B='two', C=2.2), Row(A=3, B='three', C=3.3), Row(A=4, B='four', C=4.4)]

    To load Parquet, ORC and AVRO files, no schema is accepted because the schema will be automatically inferred.
    Inferring the schema can be disabled by setting option "infer_schema" to ``False``. Then you can use ``$1`` to access
    the column data as an OBJECT.

    Example 4:
        Loading a Parquet file with inferring the schema.
            >>> from snowflake.snowpark.functions import col
            >>> _ = session.file.put("tests/resources/test.parquet", "@mystage", auto_compress=False)
            >>> # Create a DataFrame that uses a DataFrameReader to load data from a file in a stage.
            >>> df = session.read.parquet("@mystage/test.parquet").where(col('"num"') == 2)
            >>> # Load the data into the DataFrame and return an array of rows containing the results.
            >>> df.collect()
            [Row(str='str2', num=2)]

    Example 5:
        Loading an ORC file and infer the schema:
            >>> from snowflake.snowpark.functions import col
            >>> _ = session.file.put("tests/resources/test.orc", "@mystage", auto_compress=False)
            >>> # Create a DataFrame that uses a DataFrameReader to load data from a file in a stage.
            >>> df = session.read.orc("@mystage/test.orc").where(col('"num"') == 2)
            >>> # Load the data into the DataFrame and return an array of rows containing the results.
            >>> df.collect()
            [Row(str='str2', num=2)]

    Example 6:
        Loading an AVRO file and infer the schema:
            >>> from snowflake.snowpark.functions import col
            >>> _ = session.file.put("tests/resources/test.avro", "@mystage", auto_compress=False)
            >>> # Create a DataFrame that uses a DataFrameReader to load data from a file in a stage.
            >>> df = session.read.avro("@mystage/test.avro").where(col('"num"') == 2)
            >>> # Load the data into the DataFrame and return an array of rows containing the results.
            >>> df.collect()
            [Row(str='str2', num=2)]

    Example 7:
        Loading a Parquet file without inferring the schema:
            >>> from snowflake.snowpark.functions import col
            >>> _ = session.file.put("tests/resources/test.parquet", "@mystage", auto_compress=False)
            >>> # Create a DataFrame that uses a DataFrameReader to load data from a file in a stage.
            >>> df = session.read.option("infer_schema", False).parquet("@mystage/test.parquet").where(col('$1')["num"] == 2)
            >>> # Load the data into the DataFrame and return an array of rows containing the results.
            >>> df.show()
            -------------------
            |"$1"             |
            -------------------
            |{                |
            |  "num": 2,      |
            |  "str": "str2"  |
            |}                |
            -------------------
            <BLANKLINE>

    Loading JSON and XML files doesn't support schema either. You also need to use ``$1`` to access the column data as an OBJECT.

    Example 8:
        Loading a JSON file:
            >>> from snowflake.snowpark.functions import col, lit
            >>> _ = session.file.put("tests/resources/testJson.json", "@mystage", auto_compress=False)
            >>> # Create a DataFrame that uses a DataFrameReader to load data from a file in a stage.
            >>> df = session.read.json("@mystage/testJson.json").where(col("$1")["fruit"] == lit("Apple"))
            >>> # Load the data into the DataFrame and return an array of rows containing the results.
            >>> df.show()
            -----------------------
            |"$1"                 |
            -----------------------
            |{                    |
            |  "color": "Red",    |
            |  "fruit": "Apple",  |
            |  "size": "Large"    |
            |}                    |
            |{                    |
            |  "color": "Red",    |
            |  "fruit": "Apple",  |
            |  "size": "Large"    |
            |}                    |
            -----------------------
            <BLANKLINE>

    Example 9:
        Loading an XML file:
            >>> _ = session.file.put("tests/resources/test.xml", "@mystage", auto_compress=False)
            >>> # Create a DataFrame that uses a DataFrameReader to load data from a file in a stage.
            >>> df = session.read.xml("@mystage/test.xml")
            >>> # Load the data into the DataFrame and return an array of rows containing the results.
            >>> df.show()
            ---------------------
            |"$1"               |
            ---------------------
            |<test>             |
            |  <num>1</num>     |
            |  <str>str1</str>  |
            |</test>            |
            |<test>             |
            |  <num>2</num>     |
            |  <str>str2</str>  |
            |</test>            |
            ---------------------
            <BLANKLINE>

    Example 10:
        Loading a CSV file with an already existing FILE_FORMAT:
            >>> from snowflake.snowpark.types import StructType, StructField, IntegerType, StringType
            >>> _ = session.sql("create file format if not exists csv_format type=csv skip_header=1 null_if='none';").collect()
            >>> _ = session.file.put("tests/resources/testCSVspecialFormat.csv", "@mystage", auto_compress=False)
            >>> # Define the schema for the data in the CSV files.
            >>> schema = StructType([StructField("ID", IntegerType()),StructField("USERNAME", StringType()),StructField("FIRSTNAME", StringType()),StructField("LASTNAME", StringType())])
            >>> # Create a DataFrame that is configured to load data from the CSV files in the stage.
            >>> df = session.read.schema(schema).option("format_name", "csv_format").csv("@mystage/testCSVspecialFormat.csv")
            >>> # Load the data into the DataFrame and return an array of rows containing the results.
            >>> df.collect()
            [Row(ID=0, USERNAME='admin', FIRSTNAME=None, LASTNAME=None), Row(ID=1, USERNAME='test_user', FIRSTNAME='test', LASTNAME='user')]

    Example 11:
        Querying metadata for staged files:
            >>> from snowflake.snowpark.column import METADATA_FILENAME, METADATA_FILE_ROW_NUMBER
            >>> df = session.read.with_metadata(METADATA_FILENAME, METADATA_FILE_ROW_NUMBER.as_("ROW NUMBER")).schema(user_schema).csv("@mystage/testCSV.csv")
            >>> # Load the data into the DataFrame and return an array of rows containing the results.
            >>> df.show()
            --------------------------------------------------------
            |"METADATA$FILENAME"  |"ROW NUMBER"  |"A"  |"B"  |"C"  |
            --------------------------------------------------------
            |testCSV.csv          |1             |1    |one  |1.2  |
            |testCSV.csv          |2             |2    |two  |2.2  |
            --------------------------------------------------------
            <BLANKLINE>

    Example 12:
        Inferring schema for csv and json files (Preview Feature - Open):
            >>> # Read a csv file without a header
            >>> df = session.read.option("INFER_SCHEMA", True).csv("@mystage/testCSV.csv")
            >>> df.show()
            ----------------------
            |"c1"  |"c2"  |"c3"  |
            ----------------------
            |1     |one   |1.2   |
            |2     |two   |2.2   |
            ----------------------
            <BLANKLINE>

            >>> # Read a csv file with header and parse the header
            >>> _ = session.file.put("tests/resources/testCSVheader.csv", "@mystage", auto_compress=False)
            >>> df = session.read.option("INFER_SCHEMA", True).option("PARSE_HEADER", True).csv("@mystage/testCSVheader.csv")
            >>> df.show()
            ----------------------------
            |"id"  |"name"  |"rating"  |
            ----------------------------
            |1     |one     |1.2       |
            |2     |two     |2.2       |
            ----------------------------
            <BLANKLINE>

            >>> df = session.read.option("INFER_SCHEMA", True).json("@mystage/testJson.json")
            >>> df.show()
            ------------------------------
            |"color"  |"fruit"  |"size"  |
            ------------------------------
            |Red      |Apple    |Large   |
            |Red      |Apple    |Large   |
            ------------------------------
            <BLANKLINE>

    Example 13:
        Reading an XML file with a row tag
            >>> # Each XML record is extracted as a separate row,
            >>> # and each field within that record becomes a separate column of type VARIANT
            >>> _ = session.file.put("tests/resources/nested.xml", "@mystage", auto_compress=False)
            >>> df = session.read.option("rowTag", "tag").xml("@mystage/nested.xml")
            >>> df.show()
            -----------------------
            |"'test'"             |
            -----------------------
            |{                    |
            |  "num": "1",        |
            |  "obj": {           |
            |    "bool": "true",  |
            |    "str": "str2"    |
            |  },                 |
            |  "str": "str1"      |
            |}                    |
            -----------------------
            <BLANKLINE>

            >>> # Query nested fields using dot notation
            >>> from snowflake.snowpark.functions import col
            >>> df.select(
            ...     "'test'.num", "'test'.str", col("'test'.obj"), col("'test'.obj.bool")
            ... ).show()
            ------------------------------------------------------------------------------------------------------
            |\"\"\"'TEST'"":""NUM\"\"\"  |\"\"\"'TEST'"":""STR\"\"\"  |\"\"\"'TEST'"":""OBJ\"\"\"  |\"\"\"'TEST'"":""OBJ"".""BOOL\"\"\"  |
            ------------------------------------------------------------------------------------------------------
            |"1"                   |"str1"                |{                     |"true"                         |
            |                      |                      |  "bool": "true",     |                               |
            |                      |                      |  "str": "str2"       |                               |
            |                      |                      |}                     |                               |
            ------------------------------------------------------------------------------------------------------
            <BLANKLINE>
    """

    @publicapi
    def __init__(
        self, session: "snowflake.snowpark.session.Session", _emit_ast: bool = True
    ) -> None:
        self._session = session
        self._user_schema: Optional[StructType] = None
        self._cur_options: dict[str, Any] = {}
        self._file_path: Optional[str] = None
        self._file_type: Optional[str] = None
        self._metadata_cols: Optional[Iterable[ColumnOrName]] = None
        # Infer schema information
        self._infer_schema_transformations: Optional[
            List["snowflake.snowpark.column.Column"]
        ] = None
        self._infer_schema_target_columns: Optional[List[str]] = None
        self.__format: Optional[str] = None
        self._data_source_format = ["jdbc", "dbapi"]
        # options as set by the user, without upper-casing or aliasing, for custom data sources
        self._raw_options: Dict[str, Any] = {}
        self._custom_data_source_cls: Optional[Type["DataSourceLike"]] = None
        self._xml_inferred_schema: Optional[StructType] = None

        self._ast = None
        if _emit_ast:
            reader = proto.Expr()
            with_src_position(reader.dataframe_reader)
            self._ast = reader

    @property
    def _infer_schema(self):
        # let _cur_options to be the source of truth
        if self._file_type in INFER_SCHEMA_FORMAT_TYPES:
            return self._cur_options.get("INFER_SCHEMA", True)
        return False

    def _get_metadata_project_and_schema(self) -> Tuple[List[str], List[Attribute]]:
        if self._metadata_cols:
            metadata_project = [
                self._session._analyzer.analyze(col._expression, {})
                for col in self._metadata_cols
            ]
        else:
            metadata_project = []

        metadata_schema = []

        def _get_unaliased_name(unaliased: ColumnOrName) -> str:
            if isinstance(unaliased, Column):
                if isinstance(unaliased._expression, Alias):
                    return unaliased._expression.child.sql
                return unaliased._named().name
            return unaliased

        try:
            metadata_schema = [
                Attribute(
                    metadata_col._named().name,
                    METADATA_COLUMN_TYPES[_get_unaliased_name(metadata_col).upper()],
                )
                for metadata_col in self._metadata_cols or []
            ]
        except KeyError:
            raise ValueError(
                f"Metadata column name is not supported. Supported {METADATA_COLUMN_TYPES.keys()}, Got {metadata_project}"
            )

        return metadata_project, metadata_schema

    @publicapi
    def table(
        self,
        name: Union[str, Iterable[str]],
        _emit_ast: bool = True,
        *,
        time_travel_mode: Optional[Literal["at", "before"]] = None,
        statement: Optional[str] = None,
        offset: Optional[int] = None,
        timestamp: Optional[Union[str, datetime]] = None,
        timestamp_type: Optional[Union[str, TimestampTimeZone]] = None,
        stream: Optional[str] = None,
        changes: Optional[Literal["default", "append_only"]] = None,
        end_statement: Optional[str] = None,
        end_offset: Optional[int] = None,
        end_timestamp: Optional[Union[str, datetime]] = None,
        end_timestamp_type: Optional[Union[str, TimestampTimeZone]] = None,
        **kwargs,
    ) -> Table:
        """Returns a Table that points to the specified table.

        This method is an alias of :meth:`~snowflake.snowpark.session.Session.table` with
        additional support for setting time travel options via the :meth:`option` method.

        Args:
            name: Name of the table to use.
            time_travel_mode: Time travel mode, either 'at' or 'before'. Can also be set via
                ``option("time_travel_mode", "at")``.
            statement: Query ID for time travel. Can also be set via ``option("statement", "query_id")``.
            offset: Negative integer representing seconds in the past for time travel.
                Can also be set via ``option("offset", -60)``.
            timestamp: Timestamp string or datetime object for time travel.
                Can also be set via ``option("timestamp", "2023-01-01 12:00:00")`` or
                ``option("as-of-timestamp", "2023-01-01 12:00:00")``.
            timestamp_type: Type of timestamp interpretation ('NTZ', 'LTZ', or 'TZ').
                Can also be set via ``option("timestamp_type", "LTZ")``.
            stream: Stream name for time travel. Can also be set via ``option("stream", "stream_name")``.
            changes: ``'default'`` or ``'append_only'`` to read the changes of a table with change tracking
                enabled (``CHANGES (INFORMATION => ...)``). Requires ``time_travel_mode`` and exactly one of
                statement, offset, timestamp or stream. Can also be set via ``option("changes", "default")``.
                See :meth:`Session.table`.
            end_statement: Query ID that sets the end of the changes. Requires ``changes``.
                At most one of ``end_statement``, ``end_offset`` and ``end_timestamp`` can be given.
                Can also be set via ``option("end_statement", "query_id")``.
            end_offset: Zero or a negative integer representing seconds in the past that sets the end of the changes.
                Requires ``changes``. Can also be set via ``option("end_offset", -60)``.
            end_timestamp: Timestamp string or datetime object that sets the end of the changes.
                Requires ``changes``. Can also be set via ``option("end_timestamp", "2023-01-01 12:00:00")``.
                A string or naive datetime is not interpreted in the session time zone, so pass
                ``end_timestamp_type`` or a tz-aware datetime to be explicit.
            end_timestamp_type: Type of ``end_timestamp`` interpretation ('NTZ', 'LTZ', or 'TZ').
                Can also be set via ``option("end_timestamp_type", "LTZ")``.

        Note:
            Time travel options can be set either as direct parameters or via the
            :meth:`option` method, but NOT both. If any direct time travel parameter
            is provided, all time travel options will be ignored to avoid conflicts.
            The exception is ``changes`` and the ``end_*`` parameters: if any of them is
            used, mixing direct parameters and options raises a ``ValueError``.

            PySpark Compatibility: The ``as-of-timestamp`` option automatically sets
            ``time_travel_mode="at"`` and cannot be used with ``time_travel_mode="before"``.

        Examples::

            # Using direct parameters
            >>> table = session.read.table("my_table", time_travel_mode="at", offset=-3600)  # doctest: +SKIP

            # Using options (recommended for chaining)
            >>> table = (session.read  # doctest: +SKIP
            ...     .option("time_travel_mode", "at")
            ...     .option("offset", -3600)
            ...     .table("my_table"))

            # PySpark-style as-of-timestamp (automatically sets mode to "at")
            >>> table = session.read.option("as-of-timestamp", "2023-01-01 12:00:00").table("my_table")  # doctest: +SKIP

            # Read the changes of a table with change tracking enabled
            >>> table = (session.read  # doctest: +SKIP
            ...     .option("changes", "default")
            ...     .option("time_travel_mode", "at")
            ...     .option("statement", "01234567-abcd-1234-5678-123456789012")
            ...     .option("end_offset", -60)
            ...     .table("my_table"))

            # timestamp_type automatically set to "TZ" due to timezone info
            >>> import datetime, pytz  # doctest: +SKIP
            >>> tz_aware = datetime.datetime(2023, 1, 1, 12, 0, 0, tzinfo=pytz.UTC)  # doctest: +SKIP
            >>> table1 = session.read.table("my_table", time_travel_mode="at", timestamp=tz_aware)  # doctest: +SKIP

            # timestamp_type remains "NTZ" (user's explicit choice respected)
            >>> table2 = session.read.table("my_table", time_travel_mode="at", timestamp=tz_aware, timestamp_type="NTZ")  # doctest: +SKIP

            # Mixing options and parameters (direct parameters completely override options)
            >>> table = (session.read  # doctest: +SKIP
            ...     .option("time_travel_mode", "before")  # This will be IGNORED
            ...     .option("offset", -60)                 # This will be IGNORED
            ...     .table("my_table", time_travel_mode="at", offset=-3600))  # Only this is used
        """
        # ``version`` (Iceberg snapshot id) and ``version_tag`` (Iceberg tag
        # name) are intentionally not in the public signature — they are
        # consumed by Snowpark Connect and may be removed once a first-class
        # API lands. Accept them through **kwargs so direct callers can
        # still pass them without us advertising the surface.
        version = kwargs.pop("version", None)
        version_tag = kwargs.pop("version_tag", None)
        start_snapshot_id = kwargs.pop("start_snapshot_id", None)
        end_snapshot_id = kwargs.pop("end_snapshot_id", None)
        version_ref = kwargs.pop("version_ref", None)
        branch = kwargs.pop("branch", None)
        if kwargs:
            raise TypeError(
                f"table() got unexpected keyword arguments: {sorted(kwargs)}"
            )

        # Reader options set to None count as unset.
        options = {k: v for k, v in self._cur_options.items() if v is not None}
        direct_time_travel_params = {
            "time_travel_mode": time_travel_mode,
            "statement": statement,
            "offset": offset,
            "timestamp": timestamp,
            "timestamp_type": timestamp_type,
            "stream": stream,
            "version": version,
            "version_tag": version_tag,
            "version_ref": version_ref,
            "branch": branch,
            "changes": changes,
            "end_statement": end_statement,
            "end_offset": end_offset,
            "end_timestamp": end_timestamp,
            "end_timestamp_type": end_timestamp_type,
        }
        direct_time_travel_args = [
            param
            for param, value in direct_time_travel_params.items()
            if value is not None
        ]
        time_travel_option_keys = _time_travel_option_keys(options)

        incremental_read_options = _extract_iceberg_changes_from_options(options)
        if (
            start_snapshot_id is not None
            or end_snapshot_id is not None
            or incremental_read_options
        ):
            # The incremental read path ignores time travel settings. Plain time
            # travel has always been ignored there, but dropping `changes` or an
            # `end_*` setting would silently turn a CHANGES read into a different
            # read, so reject those.
            conflicting = [
                arg for arg in direct_time_travel_args if arg in _CHANGES_PARAMS
            ] + [
                key.lower()
                for key in time_travel_option_keys
                if key.upper() in _CHANGES_OPTION_KEYS
            ]
            if conflicting:
                raise ValueError(
                    "Cannot combine an Iceberg incremental read (start/end snapshot "
                    "id) with 'changes' or 'end_*' time travel settings on the same "
                    f"read; found {conflicting!r}."
                )
            if start_snapshot_id is None:
                start_snapshot_id = incremental_read_options.get("start_snapshot_id")
            if end_snapshot_id is None:
                end_snapshot_id = incremental_read_options.get("end_snapshot_id")

        # Direct time travel arguments override reader options. For a CHANGES
        # read that would silently drop part of the settings, so all of them
        # must come from one source.
        if (
            direct_time_travel_args
            and time_travel_option_keys
            and any(
                arg_name.upper() in _CHANGES_OPTION_KEYS
                for arg_name in direct_time_travel_args + time_travel_option_keys
            )
        ):
            raise ValueError(
                "Cannot mix time travel arguments of table() "
                f"({', '.join(direct_time_travel_args)}) with time travel reader "
                f"options ({', '.join(k.lower() for k in time_travel_option_keys)}) "
                "when 'changes' or an 'end_*' setting is used. Pass all time travel "
                "settings either as arguments to table() or as reader options."
            )

        # AST.
        stmt = None
        if _emit_ast and self._ast is not None:
            # The AST stores end_offset as an int, so normalize integer strings
            # first. Invalid values raise the usual ValueError.
            end_offset = TimeTravelConfig._normalize_end_offset(end_offset)
            stmt = self._session._ast_batch.bind()
            ast = with_src_position(stmt.expr.read_table, stmt)
            ast.reader.CopyFrom(self._ast)
            build_table_name(ast.name, name)
            if time_travel_mode is not None:
                ast.time_travel_mode.value = time_travel_mode
            if statement is not None:
                ast.statement.value = statement
            if offset is not None:
                ast.offset.value = offset
            if timestamp is not None:
                build_expr_from_python_val(ast.timestamp, timestamp)
            if timestamp_type is not None:
                ast.timestamp_type.value = str(timestamp_type)
            if stream is not None:
                ast.stream.value = stream
            if changes is not None:
                ast.changes.value = changes
            if end_statement is not None:
                ast.end_statement.value = end_statement
            if end_offset is not None:
                ast.end_offset.value = end_offset
            if end_timestamp is not None:
                build_expr_from_python_val(ast.end_timestamp, end_timestamp)
            if end_timestamp_type is not None:
                ast.end_timestamp_type.value = str(end_timestamp_type)

        if (
            start_snapshot_id is not None
            or end_snapshot_id is not None
            or incremental_read_options
        ):
            table = self._session.table(
                name,
                _emit_ast=False,
                start_snapshot_id=start_snapshot_id,
                end_snapshot_id=end_snapshot_id,
            )
        elif set(direct_time_travel_args) - _POINT_IN_TIME_PARAMS:
            # If version / named-ref params are provided without mode,
            # default to 'at'.
            effective_mode = (
                time_travel_mode
                if time_travel_mode
                else (
                    "at"
                    if _ICEBERG_TIME_TRAVEL_PARAMS.intersection(direct_time_travel_args)
                    else None
                )
            )
            time_travel_params = {
                **direct_time_travel_params,
                "time_travel_mode": effective_mode,
            }
            table = self._session.table(name, _emit_ast=False, **time_travel_params)
        else:
            # if time_travel_mode is not provided, extract time travel config from options
            time_travel_params = _extract_time_travel_from_options(options)
            table = self._session.table(name, _emit_ast=False, **time_travel_params)

        if _emit_ast and stmt is not None:
            table._ast_id = stmt.uid

        return table

    @publicapi
    def schema(
        self, schema: Union[StructType, str], _emit_ast: bool = True
    ) -> "DataFrameReader":
        """Define the schema for CSV, JSON, Parquet, or XML files that you want to read,
        or for a custom data source.

        Args:
            schema: Schema configuration for the file to be read. A DDL string such as
                ``"id INT, name STRING"`` is also accepted. It uses Snowflake data types and
                identifier rules, like the names passed to ``StructField``: a double-quoted name
                is case-sensitive, and an unquoted name is case-insensitive, except that JSON,
                Parquet and XML reads match it exactly as written. ``TIMESTAMP`` follows the
                ``TIMESTAMP_TYPE_MAPPING`` of the session, and ``COMMENT '...'`` after a
                column is accepted.

                The type names in a DDL string map to Snowpark types as follows:

                - ``INT``, ``INTEGER``: :class:`~snowflake.snowpark.types.IntegerType`
                - ``SMALLINT``: :class:`~snowflake.snowpark.types.ShortType`
                - ``TINYINT``, ``BYTEINT``: :class:`~snowflake.snowpark.types.ByteType`
                - ``BIGINT``: :class:`~snowflake.snowpark.types.LongType`
                - ``NUMBER``, ``NUMERIC``, ``DECIMAL``, ``DEC``: :class:`~snowflake.snowpark.types.DecimalType`, ``(38, 0)`` by default
                - ``FLOAT``, ``FLOAT4``: :class:`~snowflake.snowpark.types.FloatType`. Snowflake defines these as 64-bit floating-point numbers, the same as ``DOUBLE``.
                - ``FLOAT8``, ``DOUBLE``, ``REAL``: :class:`~snowflake.snowpark.types.DoubleType`
                - ``CHAR``, ``CHARACTER``: :class:`~snowflake.snowpark.types.StringType` of length 1, unless a length is given
                - ``VARCHAR``, ``STRING``: :class:`~snowflake.snowpark.types.StringType`

        Returns:
            a :class:`DataFrameReader` instance with the specified schema configuration for the data to be read.
        """
        if isinstance(schema, str):
            schema = DataSourcePartitioner.formatting_custom_schema(schema)

        # AST.
        if _emit_ast and self._ast is not None:
            build_proto_from_struct_type(schema, self._ast.dataframe_reader.schema)

        self._user_schema = schema
        return self

    @publicapi
    def with_metadata(
        self, *metadata_cols: Iterable[ColumnOrName], _emit_ast: bool = True
    ) -> "DataFrameReader":
        """Define the metadata columns that need to be selected from stage files.

        Returns:
            a :class:`DataFrameReader` instance with metadata columns to read.

        See Also:
            https://docs.snowflake.com/en/user-guide/querying-metadata
        """
        if isinstance(self._session._conn, MockServerConnection):
            self._session._conn.log_not_supported_error(
                external_feature_name="DataFrameReader.with_metadata",
                raise_error=NotImplementedError,
            )

        # AST.
        if _emit_ast and self._ast is not None:
            col_names, is_variadic = parse_positional_args_to_list_variadic(
                *metadata_cols
            )
            self._ast.dataframe_reader.metadata_columns.variadic = is_variadic
            for e in col_names:
                build_expr_from_python_val(
                    self._ast.dataframe_reader.metadata_columns.args.add(), e
                )

        self._metadata_cols = [
            _to_col_if_str(col, "DataFrameReader.with_metadata")
            for col in metadata_cols
        ]
        return self

    @property
    def _format(self) -> Optional[str]:
        return self.__format

    @_format.setter
    def _format(self, value: str) -> None:
        canon_format = value.strip().lower()
        allowed_formats = [
            "csv",
            "json",
            "avro",
            "parquet",
            "orc",
            "xml",
        ]
        allowed_formats.extend(self._data_source_format)
        if canon_format in allowed_formats:
            self._custom_data_source_cls = None
            self.__format = canon_format
            return
        custom_data_source_cls = self._session.datasource._get(canon_format)
        if custom_data_source_cls is None:
            registered = self._session.datasource.registered_names()
            raise ValueError(
                f"Invalid format '{value}'. Supported formats are {allowed_formats}"
                + (
                    f", and the registered custom data sources {registered}."
                    if registered
                    else ". Register a custom data source with session.datasource.register()."
                )
            )
        self._custom_data_source_cls = custom_data_source_cls
        self.__format = canon_format

    @publicapi
    def format(
        self,
        format: Union[
            Literal["csv", "json", "avro", "parquet", "orc", "xml", "dbapi", "jdbc"],
            str,
            Type["DataSourceLike"],
        ],
        _emit_ast: bool = True,
    ) -> "DataFrameReader":
        """Specify the format of the file(s) to load.

        Args:
            format: The format of the file(s) to load. Supported formats are csv, json, avro, parquet, orc, and xml.
                Snowpark data source type is also supported, currently support dbapi and jdbc.
                It can also be the name of a custom data source registered with
                :attr:`Session.datasource <snowflake.snowpark.Session.datasource>`, or a
                subclass of :class:`~snowflake.snowpark.datasource.DataSource`. See
                :mod:`snowflake.snowpark.datasource` for details.

        Returns:
            a :class:`DataFrameReader` instance that is set up to load data from the specified file format in a Snowflake stage.
        """
        if isinstance(format, type):
            from snowflake.snowpark.datasource import _validate_data_source_class

            self.__format = _validate_data_source_class(format, allow_reserved=True)
            self._custom_data_source_cls = format
        else:
            self._format = format
        # AST.
        if _emit_ast and self._ast is not None:
            self._ast.dataframe_reader.format.value = self._format
        return self

    @publicapi
    def load(self, path: Optional[str] = None, _emit_ast: bool = True) -> DataFrame:
        """Specify the path of the file(s) to load.

        Args:
            path: The stage location of a file, or a stage location that has files.
             This parameter is required for all formats except dbapi and custom data sources.
             For a custom data source, it is optional and is passed to the data source as the ``path`` option.
             Custom data sources are not supported in local testing, where this method raises ``NotImplementedError``.

        Returns:
            a :class:`DataFrame` that is set up to load data from the specified file(s) in a Snowflake stage.
        """
        if self._format is None:
            raise ValueError(
                "Please specify the format of the file(s) to load using the format() method."
            )

        if self._custom_data_source_cls is not None:
            return self._load_custom_data_source(path, _emit_ast=_emit_ast)

        format_str = self._format.lower()
        if format_str in self._data_source_format and path is not None:
            raise ValueError(
                f"The 'path' parameter is not supported for the {format_str} format. Please omit this parameter when calling."
            )
        if format_str not in self._data_source_format and path is None:
            raise TypeError(
                "DataFrameReader.load() missing 1 required positional argument: 'path'"
            )
        if format_str == "dbapi":
            return self.dbapi(**{k.lower(): v for k, v in self._cur_options.items()})
        if format_str == "jdbc":
            return self.jdbc(**{k.lower(): v for k, v in self._cur_options.items()})

        loader = getattr(self, self._format, None)
        if loader is not None:
            res = loader(path, _emit_ast=False)
            # AST.
            if _emit_ast and self._ast is not None:
                stmt = self._session._ast_batch.bind()
                ast = with_src_position(stmt.expr.read_load, stmt)
                ast.path = path
                ast.reader.CopyFrom(self._ast)
                res._ast_id = stmt.uid
            return res

        raise ValueError(f"Invalid format '{self._format}'.")

    @publicapi
    def csv(self, path: str, _emit_ast: bool = True) -> DataFrame:
        """Specify the path of the CSV file(s) to load.

        Configure the reader with :meth:`option`, :meth:`options`, and
        :meth:`schema` before calling ``csv``. Options are not keyword
        arguments of this method. Common CSV format options include
        ``FIELD_DELIMITER``, ``SKIP_HEADER``, and
        ``FIELD_OPTIONALLY_ENCLOSED_BY``. See the
        `CSV format options
        <https://docs.snowflake.com/en/sql-reference/sql/create-file-format#type-csv>`_
        for their accepted values.

        Provide a schema explicitly or enable the reader's ``INFER_SCHEMA``
        option. Schema inference can issue queries while constructing the
        DataFrame and is not supported for CSV in local testing mode.

        Example (requires an existing stage containing a header row and two
        comma-separated columns)::

            >>> from snowflake.snowpark.types import StructType, StructField, IntegerType, StringType
            >>> schema = StructType([StructField("id", IntegerType()), StructField("name", StringType())])
            >>> df = session.read.schema(schema).option("SKIP_HEADER", 1).csv("@my_stage/people.csv")  # doctest: +SKIP

        Args:
            path: The stage location of a CSV file, or a stage location that has CSV files.

        Returns:
            a :class:`DataFrame` that is set up to load data from the specified CSV file(s) in a Snowflake stage.
        """
        path = _validate_stage_path(path)
        self._file_path = path
        self._file_type = "CSV"

        schema_to_cast, transformations = None, None
        # this parameter determine whether generate schema_to_cast and transformations when user schema exist
        # schema_to_cast and transformations is needed to apply try_cast to data
        user_schema_with_try_cast = False

        if not self._user_schema:
            if not self._infer_schema:
                raise SnowparkClientExceptionMessages.DF_MUST_PROVIDE_SCHEMA_FOR_READING_FILE()

            if isinstance(self._session._conn, MockServerConnection):
                self._session._conn.log_not_supported_error(
                    external_feature_name="Read option 'INFER_SCHEMA of value 'TRUE' for file format 'csv'",
                    internal_feature_name="DataFrameReader.csv",
                    parameters_info={
                        "format": "csv",
                        "option": "INFER_SCHEMA",
                        "option_value": "TRUE",
                    },
                    raise_error=NotImplementedError,
                )
            (
                schema,
                schema_to_cast,
                transformations,
                exception,
            ) = self._infer_schema_for_file_format(path, "CSV")
            if exception is not None:
                if isinstance(exception, FileNotFoundError):
                    raise exception
                # if infer schema query fails, use $1, VariantType as schema
                logger.warning(
                    f"Could not infer csv schema due to exception: {exception}. "
                    "\nUsing schema (C1, VariantType()) instead. Please use DataFrameReader.schema() "
                    "to specify user schema for the file."
                )
                schema = [Attribute('"C1"', VariantType(), True)]
                schema_to_cast = [("$1", "C1")]
                transformations = []
        else:
            self._cur_options["INFER_SCHEMA"] = False
            try_cast = self._cur_options.get("TRY_CAST", False)
            (
                schema,
                schema_to_cast,
                transformations,
            ) = self._get_schema_from_csv_user_input(self._user_schema, try_cast)
            user_schema_with_try_cast = try_cast

        metadata_project, metadata_schema = self._get_metadata_project_and_schema()

        # AST.
        stmt = None
        if _emit_ast and self._ast is not None:
            stmt = self._session._ast_batch.bind()
            ast = with_src_position(stmt.expr.read_csv, stmt)
            ast.path = path
            ast.reader.CopyFrom(self._ast)

        if self._session.sql_simplifier_enabled:
            df = DataFrame(
                self._session,
                self._session._analyzer.create_select_statement(
                    from_=self._session._analyzer.create_select_snowflake_plan(
                        ReadFileNode(
                            path,
                            self._file_type,
                            self._cur_options,
                            schema,
                            schema_to_cast=schema_to_cast,
                            transformations=transformations,
                            metadata_project=metadata_project,
                            metadata_schema=metadata_schema,
                            use_user_schema=user_schema_with_try_cast,
                        ),
                        analyzer=self._session._analyzer,
                    ),
                    analyzer=self._session._analyzer,
                ),
                _ast_stmt=stmt,
                _emit_ast=_emit_ast,
            )
        else:
            df = DataFrame(
                self._session,
                ReadFileNode(
                    path,
                    self._file_type,
                    self._cur_options,
                    schema,
                    schema_to_cast=schema_to_cast,
                    transformations=transformations,
                    metadata_project=metadata_project,
                    metadata_schema=metadata_schema,
                    use_user_schema=user_schema_with_try_cast,
                ),
                _ast_stmt=stmt,
                _emit_ast=_emit_ast,
            )
        df._reader = self
        set_api_call_source(df, "DataFrameReader.csv")

        return df

    @publicapi
    def json(self, path: str, _emit_ast: bool = True) -> DataFrame:
        """Specify the path of the JSON file(s) to load.

        Args:
            path: The stage location of a JSON file, or a stage location that has JSON files.

        Returns:
            a :class:`DataFrame` that is set up to load data from the specified JSON file(s) in a Snowflake stage.
        """
        # infer_schema is set to false by default for JSON
        if "INFER_SCHEMA" not in self._cur_options:
            self._cur_options["INFER_SCHEMA"] = False
        df = self._read_semi_structured_file(path, "JSON")

        # AST.
        if _emit_ast and self._ast is not None:
            stmt = self._session._ast_batch.bind()
            ast = with_src_position(stmt.expr.read_json, stmt)
            ast.path = path
            ast.reader.CopyFrom(self._ast)
            df._ast_id = stmt.uid

        return df

    @publicapi
    def avro(self, path: str, _emit_ast: bool = True) -> DataFrame:
        """Specify the path of the AVRO file(s) to load.

        Args:
            path: The stage location of an AVRO file, or a stage location that has AVRO files.

        Note:
            When using :meth:`DataFrame.select`, quote the column names to select the desired columns.
            This is needed because converting from AVRO to `class`:`DataFrame` does not capitalize the
            column names from the original columns and a :meth:`DataFrame.select` without quote looks for
            capitalized column names.

        Returns:
            a :class:`DataFrame` that is set up to load data from the specified AVRO file(s) in a Snowflake stage.
        """
        df = self._read_semi_structured_file(path, "AVRO")

        # AST.
        if _emit_ast and self._ast is not None:
            stmt = self._session._ast_batch.bind()
            ast = with_src_position(stmt.expr.read_avro, stmt)
            ast.path = path
            ast.reader.CopyFrom(self._ast)
            df._ast_id = stmt.uid

        return df

    @publicapi
    def parquet(self, path: str, _emit_ast: bool = True) -> DataFrame:
        """Specify the path of the PARQUET file(s) to load.

        Args:
            path: The stage location of a PARQUET file, or a stage location that has PARQUET files.

        Note:
            When using :meth:`DataFrame.select`, quote the column names to select the desired columns.
            This is needed because converting from PARQUET to `class`:`DataFrame` does not capitalize the
            column names from the original columns and a :meth:`DataFrame.select` without quote looks for
            capitalized column names.

        Returns:
            a :class:`DataFrame` that is set up to load data from the specified PARQUET file(s) in a Snowflake stage.
        """

        df = self._read_semi_structured_file(path, "PARQUET")

        # AST.
        if _emit_ast and self._ast is not None:
            stmt = self._session._ast_batch.bind()
            ast = with_src_position(stmt.expr.read_parquet, stmt)
            ast.path = path
            ast.reader.CopyFrom(self._ast)
            df._ast_id = stmt.uid

        return df

    @publicapi
    def orc(self, path: str, _emit_ast: bool = True) -> DataFrame:
        """Specify the path of the ORC file(s) to load.

        Args:
            path: The stage location of a ORC file, or a stage location that has ORC files.

        Note:
            When using :meth:`DataFrame.select`, quote the column names to select the desired columns.
            This is needed because converting from ORC to `class`:`DataFrame` does not capitalize the
            column names from the original columns and a :meth:`DataFrame.select` without quote looks for
            capitalized column names.

        Returns:
            a :class:`DataFrame` that is set up to load data from the specified ORC file(s) in a Snowflake stage.
        """
        df = self._read_semi_structured_file(path, "ORC")

        # AST.
        if _emit_ast and self._ast is not None:
            stmt = self._session._ast_batch.bind()
            ast = with_src_position(stmt.expr.read_orc, stmt)
            ast.path = path
            ast.reader.CopyFrom(self._ast)
            df._ast_id = stmt.uid

        return df

    @publicapi
    def xml(self, path: str, _emit_ast: bool = True) -> DataFrame:
        """Specify the path of the XML file(s) to load.

        Args:
            path: The stage location of an XML file, or a stage location that has XML files.

        Returns:
            a :class:`DataFrame` that is set up to load data from the specified XML file(s) in a Snowflake stage.

        Notes about reading XML files using a row tag:

            - We support reading XML by specifying the element tag that represents a single record using the ``rowTag``
              option. See Example 13 in :class:`DataFrameReader`.

            - Each XML record is flattened into a single row, with each XML element or attribute mapped to a column.
              All columns are represented with the variant type to accommodate heterogeneous or nested data. Therefore,
              every column value has a size limit due to the variant type.

            - The column names are derived from the XML element names. It will always be wrapped by single quotes.

            - To parse the nested XML under a row tag, you can use dot notation ``.`` to query the nested fields in
              a DataFrame. See Example 13 in :class:`DataFrameReader`.

            - ``compression`` is not supported for XML files when ``rowTag`` is specified.

            - When ``rowTag`` is specified, the following options are supported for reading XML files
              via :meth:`option()` or :meth:`options()`:

              + ``mode``: Specifies the mode for dealing with corrupt XML records. The default value is ``PERMISSIVE``. The supported values are:

                  - ``PERMISSIVE``: When it encounters a corrupt record, it sets all fields to null and includes a `columnNameOfCorruptRecord` column.

                  - ``DROPMALFORMED``: Ignores the whole record that cannot be parsed correctly.

                  - ``FAILFAST``: When it encounters a corrupt record, it raises an exception immediately.

              + ``columnNameOfCorruptRecord``: Specifies the name of the column that contains the corrupt record.
                The default value is '_corrupt_record'.

              + ``ignoreNamespace``: remove namespace prefixes from XML element names when constructing result column names.
                The default value is ``True``. Parsing uses recovery mode to tolerate malformed records (e.g., undefined
                namespace prefixes in attributes such as ``diffgr:id`` or ``msdata:rowOrder``). When this option is enabled,
                element name prefixes are stripped where resolvable; if a prefix isn't declared on the row tag element,
                it cannot be resolved and will be left intact (i.e. this setting is ignored for that element).
                For example, for the following XML data with a row tag ``abc:def``:
                ```
                <abc:def><abc:xyz>0</abc:xyz></abc:def>
                ```
                the result column name is ``abc:xyz`` where ``abc`` is not stripped.

              + ``attributePrefix``: The prefix to add to the attribute names. The default value is ``_``.

              + ``excludeAttributes``: Whether to exclude attributes from the XML element. The default value is ``False``.

              + ``valueTag``: The column name used for the value when there are attributes in an element that has no child elements.
                The default value is ``_VALUE``.

              + ``nullValue``: The value to treat as a null value. The default value is ``""``.

              + ``charset``: The character encoding of the XML file. The default value is ``utf-8``.

              + ``ignoreSurroundingWhitespace``: Whether or not whitespaces surrounding values should be skipped.
                The default value is ``False``.

              + ``rowValidationXSDPath``: The Snowflake stage path to the XSD file used for row validation.
                Rows that do not match the XSD schema will be considered corrupt records and handled according to
                the specified ``mode`` option.

              + ``cacheResult``: Whether to cache the result DataFrame of the XML reader to a temporary table after calling :meth:`xml`.
                When set to ``True`` (default), the result is cached and all subsequent operations on the DataFrame are performed on the cached data.
                This means the actual computation occurs before :meth:`DataFrame.collect` is called.
                When set to ``False``, the DataFrame is computed lazily and the actual computation occurs when :meth:`DataFrame.collect` is called.
        """
        df = self._read_semi_structured_file(path, "XML")
        # AST.
        if _emit_ast and self._ast is not None:
            stmt = self._session._ast_batch.bind()
            ast = with_src_position(stmt.expr.read_xml, stmt)
            ast.path = path
            ast.reader.CopyFrom(self._ast)
            df._ast_id = stmt.uid

        # xml_reader returns VARIANT DataFrame, cast to custom or inferred schema type
        effective_schema = self._user_schema or self._xml_inferred_schema
        if effective_schema is not None:
            return self._apply_xml_schema(df, effective_schema)
        else:
            return df

    def _apply_xml_schema(self, df: DataFrame, schema: StructType) -> DataFrame:
        """Apply an XML schema to a VARIANT DataFrame"""
        cols = []
        for field in schema.fields:
            # TODO: SNOW-2923003: remove single quote after server side BCR is done
            col = df[single_quote(field._name)]
            if isinstance(field.datatype, (StructType, ArrayType, MapType)):
                # Complex types: keep as VARIANT to prevent structured cast errors
                cols.append(col.alias(quote_name_without_upper_casing(field._name)))
            else:
                # Primitive types: cast to the inferred datatype
                cols.append(
                    col.cast(field.datatype).alias(
                        quote_name_without_upper_casing(field._name)
                    )
                )

        # In PERMISSIVE mode, append the StringType column for the corrupt record if it
        # exists in the DataFrame emitted by the UDTF on malformed or corrupted records.
        mode = self._cur_options.get("MODE", "PERMISSIVE").upper()
        corrupt_col_name = self._cur_options.get(
            "COLUMNNAMEOFCORRUPTRECORD", "_corrupt_record"
        )
        if mode == "PERMISSIVE":
            df_columns = {c.strip('"').strip("'") for c in df.columns}
            if corrupt_col_name in df_columns:
                corrupt_ref = df[single_quote(corrupt_col_name)]
                cols.append(
                    corrupt_ref.cast(StringType()).alias(
                        quote_name_without_upper_casing(corrupt_col_name)
                    )
                )
                if self._xml_inferred_schema is not None:
                    self._xml_inferred_schema.fields.append(
                        StructField(corrupt_col_name, StringType())
                    )

        result = df.select(cols)
        return result

    @private_preview(version="1.56.0")
    @publicapi
    def documents(self, path: str, _emit_ast: bool = True) -> DataFrame:
        """Specify the path of the document(s) to read. Each document is read as text,
        or, with a ``schema`` or a ``prompt``, structured values or an answer are
        extracted from it.

        One call turns a folder of documents into a DataFrame, with one row per
        document. The reader takes care of the pipeline steps:

            - With a ``schema``, it splits long PDFs into page ranges that fit the
              model's limits and puts the results back together.
            - It processes the files in parallel.
            - It records a failed document in its own row instead of failing the whole
              read.

        The result is a Snowpark DataFrame, so you can join it with other tables or save
        it with :meth:`DataFrameWriter.save_as_table`.

        Options set with :meth:`option` or :meth:`options` (names are case-insensitive,
        any other option is ignored):

            - ``schema``: the fields to extract. A JSON Schema dict (with a ``properties``
              dict), a dict of ``{field: question}``, or a list of field names or
              ``"field: question"`` strings. The result has one column per field,
              named in upper case.
            - ``prompt``: instructions for the extraction. With a ``schema`` it guides
              how the fields are extracted. Without one, the answer to the prompt is
              returned as text.

        The returned DataFrame has one row per document. Its columns, in order, depend on
        whether the read parses or extracts:

            - Parsing (no ``schema`` or ``prompt``): ``SOURCE_FILE`` (``FileType``),
              ``TOTAL_PAGES`` (``LongType``), ``CONTENT`` (``StringType``, the text of
              the whole document) and ``"_document_error"``.
            - Extraction (``schema``): ``SOURCE_FILE`` (``FileType``), one column per
              top-level schema field, ``EXTRACTION_SCORES`` (``VariantType``),
              ``INPUT_TOKENS`` and ``OUTPUT_TOKENS`` (``LongType``) and
              ``"_document_error"``. A field's column is typed by its ``type``:
              ``"string"`` is ``StringType``, ``"number"`` is ``DoubleType``,
              ``"integer"`` is ``LongType`` and ``"boolean"`` is ``BooleanType``;
              arrays, objects and fields without a type are ``VariantType``.
              ``EXTRACTION_SCORES`` maps each top-level field to a confidence score
              between 0 and 1 for its extracted value (one score for a whole array or
              object field). With a ``prompt`` and no ``schema``, ``RESPONSE``
              (``StringType``), the model's answer, takes the place of the field
              columns and ``EXTRACTION_SCORES``.

        ``INPUT_TOKENS`` and ``OUTPUT_TOKENS`` are the token usage AI_COMPLETE reports
        for the document. Input
        tokens cover everything sent to the model for it (the document, the prompt and
        the schema). Use them as a cost estimate: billing can be higher, for example when
        Snowflake retries a model call internally, and the billed usage is in
        ``SNOWFLAKE.ACCOUNT_USAGE.CORTEX_AI_FUNCTIONS_USAGE_HISTORY``. The counts are
        ``NULL`` when no usage was reported for the document, for example when its file
        type is not supported. Parsing is billed per page, which ``TOTAL_PAGES``
        reports. A schema field cannot be named like one of these columns.

        Every read also has a case-sensitive ``"_document_error"`` column
        (``ArrayType``; quote the name when you select it). A document that fails does
        not fail the read: its row holds an array of ``{stage, message}`` entries
        describing what went wrong, and ``NULL`` when the document succeeded. A read
        stops early with an error when most of its documents fail, or when document
        extraction is not available to the account.

        Note:
            When ``documents()`` is called from inside a stored procedure, that
            procedure must run with caller's rights (``execute_as="caller"``).

        Note:
            The read is lazy: the documents are read (and billed) when an action such as
            ``collect()`` or ``show()`` runs, and every action runs the whole read again.
            To use the result more than once, call ``df.cache_result()`` or write the
            DataFrame to a table first.

        Note:
            We recommend raising the warehouse's ``MAX_CONCURRENCY_LEVEL`` so that more
            document reads run at the same time. Each file extraction results in one or
            more calls, and a higher concurrency level lets more of those calls run in
            parallel.
            Increasing the warehouse size doesn't help throughput, since the model runs
            remotely and the warehouse only issues calls and waits for them. The default
            is 8; see `MAX_CONCURRENCY_LEVEL
            <https://docs.snowflake.com/en/sql-reference/parameters#max_concurrency_level>`_.
            To raise it, run this with a role that can modify the warehouse::

                session.sql("ALTER WAREHOUSE my_wh SET MAX_CONCURRENCY_LEVEL = 32").collect()

        Note:
            With a ``schema``, the supported file types are ``.txt``, ``.md``, ``.pdf``,
            ``.doc``, ``.docx``, ``.xls``, ``.xlsx``, ``.csv`` and ``.xhtml``, and the
            images ``.jpg``, ``.jpeg``, ``.png``, ``.gif``, ``.webp``, ``.heic`` and
            ``.heif``. A HEIC or HEIF image, the format phones save photos in, is
            converted to a JPEG on the session stage first, since the model does not
            read HEIC, and the JPEG is shrunk to fit the model's image size limit.
            Other files in the path are not read; each gets an error in its
            ``_document_error``. A
            very large file of a type other than PDF can fail as a whole, and an image
            over the model's size limit gets an error. With a ``prompt`` only, or with
            neither, every file in the path is read, and a file that cannot be read gets
            an error in its ``_document_error``. A read with neither also parses
            ``.jpg``, ``.jpeg``, ``.png`` and ``.tiff`` images.

        Note:
            The documents must be on a stage. Files from other systems, such as
            SharePoint, have to be copied to a stage first. A stage path ending in
            ``/`` reads every file under that path. Without a trailing ``/``, the path
            is matched as a prefix, so ``@mystage/doc`` also reads ``doc2.pdf`` and the
            files under ``docs/``.

        Args:
            path: The stage location of a document, or a stage location that has documents.

        Example::

            >>> # Parse every document in a stage to text.
            >>> df = session.read.documents("@mystage/docs/")  # doctest: +SKIP
            >>> df.select("SOURCE_FILE", "TOTAL_PAGES", "CONTENT").show()  # doctest: +SKIP

            >>> # Extract the same fields from every call transcript and save them to a
            >>> # table. Each field's description is its question to the model. The
            >>> # prompt gives context that applies to every field.
            >>> schema = {  # doctest: +SKIP
            ...     "type": "object",
            ...     "properties": {
            ...         "call_type": {
            ...             "type": "string",
            ...             "enum": ["billing", "service", "outage", "other"],
            ...             "description": "Why the customer called.",
            ...         },
            ...         "sentiment": {
            ...             "type": "string",
            ...             "enum": ["positive", "neutral", "negative"],
            ...             "description": "The customer's sentiment at the end of the call.",
            ...         },
            ...         "resolved": {
            ...             "type": "boolean",
            ...             "description": "Whether the customer's issue was resolved during the call.",
            ...         },
            ...     },
            ... }
            >>> df = (  # doctest: +SKIP
            ...     session.read.option("schema", schema)
            ...     .option("prompt", "Each file is a transcript of a call between a representative and a customer.")
            ...     .documents("@mystage/transcripts/")
            ... )
            >>> df.write.save_as_table("calls_extracted", mode="overwrite")  # doctest: +SKIP
            >>> session.table("calls_extracted").select(  # doctest: +SKIP
            ...     "SOURCE_FILE", "CALL_TYPE", "SENTIMENT", "RESOLVED",
            ...     "INPUT_TOKENS", "OUTPUT_TOKENS", '"_document_error"',
            ... ).show()
        """
        if isinstance(self._session._conn, MockServerConnection):
            self._session._conn.log_not_supported_error(
                external_feature_name="DataFrameReader.documents",
                raise_error=NotImplementedError,
            )
        path = _validate_stage_path(path)
        options = document_reader.DocumentReaderOptions.from_reader_options(
            self._cur_options,
            token_usage=getattr(self._session, "_documents_token_usage", True),
            external_stages=getattr(self._session, "_documents_external_stages", True),
            heic_conversion=getattr(self._session, "_documents_heic_conversion", True),
        )
        df = document_reader.read_documents(self._session, path, options)

        set_api_call_source(
            df,
            "DataFrameReader.documents",
            {TelemetryField.KEY_READ_TYPE.value: options.read_type},
        )
        return df

    def _documents(self, path: str) -> DataFrame:
        """Kept so callers of the earlier private name keep working; use
        :meth:`documents`."""
        return self.documents(path)

    @publicapi
    def option(self, key: str, value: Any, _emit_ast: bool = True) -> "DataFrameReader":
        """Sets the specified option in the DataFrameReader.

        Use this method to configure any
        `format-specific options <https://docs.snowflake.com/en/sql-reference/sql/create-file-format.html#format-type-options-formattypeoptions>`_,
        `copy options <https://docs.snowflake.com/en/sql-reference/sql/copy-into-table.html#copy-options-copyoptions>`_,
        and `time travel options <https://docs.snowflake.com/en/sql-reference/constructs/at-before>`_.
        (Note that although specifying copy options can make error handling more robust during the
        reading process, it may have an effect on performance.)

        Time travel options can be used with ``table()`` method:
            - ``time_travel_mode``: Either "at" or "before"
            - ``statement``: Query ID for statement-based time travel
            - ``offset``: Seconds to go back in time (negative integer)
            - ``timestamp``: Specific timestamp for time travel
            - ``timestamp_type``: Type of timestamp interpretation ('NTZ', 'LTZ', or 'TZ').
            - ``stream``: Stream name for time travel.
            - ``changes``: ``'default'`` or ``'append_only'`` to read the changes of a table with
              change tracking enabled.
            - ``end_statement``: Query ID that sets the end of the changes.
            - ``end_offset``: Seconds to go back in time that set the end of the changes (zero or a negative integer).
            - ``end_timestamp``: Timestamp that sets the end of the changes.
            - ``end_timestamp_type``: Type of ``end_timestamp`` interpretation ('NTZ', 'LTZ', or 'TZ').

        Special PySpark compatibility option:
            - ``as-of-timestamp``: Automatically sets ``time_travel_mode`` to "at" and uses the
              provided timestamp. Cannot be used with ``time_travel_mode="before"``.

        For a custom data source, all options are passed to the data source (case-insensitive),
        except options starting with ``snowpark.``, which configure the read.

        Args:
            key: Name of the option (e.g. ``compression``, ``skip_header``, ``time_travel_mode``, etc.).
            value: Value of the option.
        """

        # AST.
        if _emit_ast and self._ast is not None:
            t = self._ast.dataframe_reader.options.add()
            t._1 = key
            build_expr_from_python_val(
                t._2, str(value) if isinstance(value, TimestampTimeZone) else value
            )

        aliased_key = get_aliased_option_name(key, READER_OPTIONS_ALIAS_MAP)
        self._cur_options[aliased_key] = value
        # custom data source options are case-insensitive, so the last value of a name wins
        for existing in [k for k in self._raw_options if k.lower() == key.lower()]:
            del self._raw_options[existing]
        self._raw_options[key] = value
        return self

    def _load_custom_data_source(
        self, path: Optional[str], _emit_ast: bool = True
    ) -> DataFrame:
        from snowflake.snowpark._internal.data_source.custom.ingestion import (
            read_custom_data_source,
        )

        options = dict(self._raw_options)
        if path is not None:
            # follows PySpark, which passes the path to the data source as the "path" option
            options["path"] = path
        return read_custom_data_source(
            self._session,
            self._custom_data_source_cls,
            options,
            self._user_schema,
            # Like for session.read.dbapi, the AST is a session.table call on the temporary table
            # that the data was ingested into, because the custom data source is not known to the
            # server. UDTF ingestion emits a session.sql call on the UDTF instead.
            _emit_ast=_emit_ast,
        )

    @publicapi
    def options(
        self, configs: Optional[Dict] = None, _emit_ast: bool = True, **kwargs
    ) -> "DataFrameReader":
        """Sets multiple specified options in the DataFrameReader.

        This method is the same as the :meth:`option` except that you can set multiple options in one call.

        Args:
            configs: Dictionary of the names of options (e.g. ``compression``,
                ``skip_header``, etc.) and their corresponding values.
        """
        if configs and kwargs:
            raise ValueError(
                "Cannot set options with both a dictionary and keyword arguments. Please use one or the other."
            )
        if configs is None:
            if not kwargs:
                raise ValueError("No options were provided")
            configs = kwargs

        for k, v in configs.items():
            self.option(k, v, _emit_ast=_emit_ast)
        return self

    def _infer_schema_for_file_format(
        self,
        path: str,
        format: str,
    ) -> Tuple[List, List, List, Exception]:
        format_type_options, _ = get_copy_into_table_options(self._cur_options)

        temp_file_format_name = self._session.get_fully_qualified_name_if_possible(
            random_name_for_temp_object(TempObjectType.FILE_FORMAT)
        )
        drop_tmp_file_format_if_exists_query: Optional[str] = None
        use_temp_file_format = "FORMAT_NAME" not in self._cur_options
        file_format_name = self._cur_options.get("FORMAT_NAME", temp_file_format_name)
        infer_schema_options = self._cur_options.get("INFER_SCHEMA_OPTIONS", {})

        # When use_relaxed_types is true then ignore length or precision of infered types.
        # Eg StringType(5) -> StringType or ShortType -> DoubleType
        use_relaxed_types = infer_schema_options.pop("USE_RELAXED_TYPES", False)

        # When try_cast is true attempt add try_cast to the schema_to_cast string so
        # that files aren't dropped if individual rows fail to parse.
        try_cast = self._cur_options.get("TRY_CAST", False)

        # When pattern is set we should only consider files that match the pattern during schema inference
        # If no files match or the filepaths are not parseable fallback to trying to read all files.
        # snow:// paths are not yet supported
        infer_path = path
        fallback_path = infer_path
        should_fallback = False
        if (
            (pattern := self._cur_options.get("PATTERN", None))
            and "FILES" not in infer_schema_options
            and not path.startswith(SNOWURL_PREFIX)
        ):
            # matches has schema (name, size, md5, last_modified)
            # Name is fully qualified with stage path
            # Use proper SQL escaping to prevent SQL injection
            escaped_pattern = convert_value_to_sql_option(pattern)
            matches = self._session._conn.run_query(
                f"list {path} pattern = {escaped_pattern}"
            )["data"]

            if len(matches):
                try:
                    # Use fully qualified stage name to describe if available
                    stage, _ = get_stage_parts(path)
                    fully_qualified_stage, _ = get_stage_parts(
                        path, return_full_stage_name=True
                    )

                    stage_description = self._session._conn.run_query(
                        f"describe stage {fully_qualified_stage}"
                    )["data"]

                    stage_locations_json = [
                        x for x in stage_description if x[0] == "STAGE_LOCATION"
                    ][0][3]

                    # If stage locations is available then the stage is external
                    # and stage prefixes will include CSP specific prefix information.
                    stage_locations = (
                        json.loads(stage_locations_json)
                        if stage_locations_json
                        else [stage]
                    )

                    # Compile prefixes are case insensitive regexes because
                    # casing is not consistent in bucket describe query.
                    regexes = [
                        re.compile(f"^{re.escape(location)}", re.IGNORECASE)
                        for location in stage_locations
                    ]

                    files = []
                    # Construct a list of file prefixes not including the stage
                    for match in matches:
                        prefix = match[0]
                        for regex in regexes:
                            prefix = regex.sub("", prefix)
                        files.append(prefix.lstrip("/"))
                    infer_schema_options["FILES"] = files

                    # Reconstruct path using just stage and any qualifiers
                    infer_path = (
                        path.partition(fully_qualified_stage)[0] + fully_qualified_stage
                    )
                    should_fallback = True
                except Exception as e:
                    warning(
                        "infer_schema_pattern_matching",
                        f"Failed to infer schema for provided pattern {pattern} with error:\n{e}",
                    )

        infer_schema_query = infer_schema_statement(
            infer_path, file_format_name, infer_schema_options or None
        )

        try:
            if use_temp_file_format:
                self._session._conn.run_query(
                    create_file_format_statement(
                        file_format_name,
                        format,
                        format_type_options,
                        temp=True,
                        if_not_exist=True,
                        use_scoped_temp_objects=self._session._use_scoped_temp_objects,
                        is_generated=True,
                    ),
                    is_ddl_on_temp_object=True,
                )
                drop_tmp_file_format_if_exists_query = (
                    drop_file_format_if_exists_statement(file_format_name)
                )

            try:
                # SNOW-1628625: Schema inference should be done lazily
                results = self._session._conn.run_query(infer_schema_query)["data"]
            except Exception as e:
                if should_fallback:
                    infer_schema_query = infer_schema_statement(
                        fallback_path, file_format_name, None
                    )
                    results = self._session._conn.run_query(infer_schema_query)["data"]
                else:
                    raise e

            if len(results) == 0:
                # Zero rows can mean the path is empty/missing, or that file
                # format options (PARSE_HEADER, SKIP_HEADER, ON_ERROR=CONTINUE)
                # silently filtered everything out.
                hints = [
                    f"{k}={format_type_options.get(k, infer_schema_options.get(k))}"
                    for k in ("PARSE_HEADER", "SKIP_HEADER", "ON_ERROR")
                    if k in format_type_options or k in infer_schema_options
                ]
                suffix = f" Applied options: {', '.join(hints)}." if hints else ""
                raise FileNotFoundError(
                    f"Given path: '{path}' returned no results from INFER_SCHEMA. "
                    "The path may be empty/missing, or file format options may "
                    "have filtered every row/header. Check the file contents and "
                    "file format options." + suffix
                )
            new_schema = []
            schema_to_cast = []
            transformations: List["snowflake.snowpark.column.Column"] = []
            read_file_transformations = None
            use_structured_type_infer_schema = (
                self._session._use_structured_type_infer_schema
            )
            for r in results:
                # Columns for r [column_name, type, nullable, expression, filenames, order_id]
                column_name, type, nullable, expression = r[0], r[1], r[2], r[3]
                name = quote_name_without_upper_casing(column_name)
                # Parse the type returned by infer_schema command.
                if use_structured_type_infer_schema:
                    # handles both simple types and structured
                    # types (OBJECT, MAP, ARRAY with inner details).
                    datatype = _parse_structured_type_str(
                        type, self._session._conn.max_string_size
                    )
                else:
                    data_type_parts = type.split("(")
                    parts_length = len(data_type_parts)
                    if parts_length == 1:
                        data_type = type
                        precision = 0
                        scale = 0
                    else:
                        data_type = data_type_parts[0]
                        precision = int(data_type_parts[1].split(",")[0])
                        scale = int(data_type_parts[1].split(",")[1][:-1])
                    datatype = convert_sf_to_sp_type(
                        data_type,
                        precision,
                        scale,
                        0,
                        self._session._conn.max_string_size,
                    )

                if use_relaxed_types:
                    datatype = most_permissive_type(datatype)
                new_schema.append(
                    Attribute(
                        name,
                        datatype,
                        nullable=nullable,
                    )
                )

                if try_cast:
                    id = expression.split(":")[0]
                    identifier = f"TRY_CAST({id} AS {convert_sp_to_sf_type(datatype)})"
                elif format == "CSV":
                    identifier = expression
                elif format == "PARQUET" and expression.upper().startswith(
                    "GET_IGNORE_CASE"
                ):
                    identifier = expression
                elif (
                    format.lower() in ("parquet", "json")
                    and use_structured_type_infer_schema
                ):
                    if isinstance(datatype, VariantType):
                        # Bare structured keyword was returned by the backend
                        # (no inner details).  Skip the cast — $1:{name}
                        # extracts as variant and lets callers handle
                        # structured-type discovery.
                        identifier = f"$1:{name}"
                    elif use_relaxed_types:
                        identifier = f"$1:{name}::{convert_sp_to_sf_type(datatype)}"
                    else:
                        # INFER_SCHEMA may return NOT NULL annotations in
                        # structured type strings (e.g.,
                        # "ARRAY(NUMBER(10,0) NOT NULL)"). Strip them before
                        # embedding in SQL — nullable info is already captured
                        # in the parsed DataType objects.
                        cast_type = _NOT_NULL_RE.sub("", type)
                        identifier = f"$1:{name}::{cast_type}"
                else:
                    identifier = f"$1:{name}::{convert_sp_to_sf_type(datatype) if use_relaxed_types else type}"

                schema_to_cast.append((identifier, column_name))
                transformations.append(sql_expr(identifier))
            self._user_schema = StructType._from_attributes(new_schema)
            # If the user sets transformations, we should not override this
            self._infer_schema_transformations = transformations
            self._infer_schema_target_columns = self._user_schema.names
            read_file_transformations = [t._expression.sql for t in transformations]
        except Exception as e:
            return None, None, None, e
        finally:
            # Clean up the file format we created
            if drop_tmp_file_format_if_exists_query is not None:
                self._session._conn.run_query(
                    drop_tmp_file_format_if_exists_query, is_ddl_on_temp_object=True
                )

        return new_schema, schema_to_cast, read_file_transformations, None

    def _get_schema_from_csv_user_input(
        self, user_schema: StructType, try_cast: bool
    ) -> Tuple[List, Optional[List], Optional[List]]:
        """
        This function accept a user input structtype and return schemas needed for reading CSV file.
        CSV files are processed differently than semi-structured file so need a different helper function.
        """
        schema_to_cast = []
        transformations = []
        new_schema = []
        for index, field in enumerate(user_schema.fields, start=1):
            new_schema.append(
                Attribute(
                    field.column_identifier.quoted_name,
                    field.datatype,
                    field.nullable,
                )
            )
            sf_type = convert_sp_to_sf_type(field.datatype)
            # TODO: SNOW-3324409 Support relaxed schema when read csv in copy mode
            if try_cast:
                identifier = f"TRY_CAST(${index} AS {sf_type})"
                schema_to_cast.append((identifier, unquote_if_quoted(field.name)))
                transformations.append(sql_expr(identifier))

        read_file_transformations = [t._expression.sql for t in transformations]
        # schema_to_cast and read_file_transformations should only exist when try_cast is True
        # this is meant to not break the current behavior
        if not try_cast:
            return new_schema, None, None
        return new_schema, schema_to_cast, read_file_transformations

    def _get_schema_from_user_input(
        self, user_schema: StructType
    ) -> Tuple[List, List, List]:
        """This function accept a user input structtype and return schemas needed for reading semi-structured file"""
        schema_to_cast = []
        transformations = []
        new_schema = []
        for field in user_schema.fields:
            name = quote_name_without_upper_casing(field._name)
            new_schema.append(
                Attribute(
                    name,
                    field.datatype,
                    field.nullable,
                )
            )
            identifier = f"$1:{name}::{convert_sp_to_sf_type(field.datatype)}"
            schema_to_cast.append((identifier, field._name))
            transformations.append(sql_expr(identifier))
        self._infer_schema_transformations = transformations
        self._infer_schema_target_columns = StructType._from_attributes(
            new_schema
        ).names
        read_file_transformations = [t._expression.sql for t in transformations]
        return new_schema, schema_to_cast, read_file_transformations

    def _register_xml_udtf(
        self,
        local_file_path: str,
        handler_name: str,
        output_schema: StructType,
    ):
        """Register a session-scoped XML UDTF with a deterministic fully-qualified
        name, cached per session and schema"""
        if is_in_stored_procedure():  # pragma: no cover
            # Use TEMPORARY instead of SCOPED TEMPORARY session stage
            import_stage_name = self._session.get_fully_qualified_name_if_possible(
                "SNOWPARK_TEMP_STAGE_XMLIMPORTS"
            )
            self._session._run_query(
                f"CREATE TEMPORARY STAGE IF NOT EXISTS {import_stage_name}",
                is_ddl_on_temp_object=True,
            )
            import_stage = f"{STAGE_PREFIX}{import_stage_name}"
            self._session._conn.upload_file(
                local_file_path,
                import_stage,
                compress_data=False,
                overwrite=True,
                skip_upload_on_content_match=True,
            )
            python_file_path = f"{import_stage}/{os.path.basename(local_file_path)}"
        else:
            python_file_path = local_file_path

        _, input_types = get_types_from_type_hints(
            (local_file_path, handler_name), TempObjectType.TABLE_FUNCTION
        )

        udtf_name = self._session.get_fully_qualified_name_if_possible(
            f"SNOWPARK_TEMP_TABLE_FUNCTION_{handler_name.upper()}"
        )

        return self._session.udtf.register_from_file(
            python_file_path,
            handler_name,
            name=udtf_name,
            output_schema=output_schema,
            input_types=input_types,
            packages=["snowflake-snowpark-python", "lxml<7"],
            if_not_exists=True,
            skip_upload_on_content_match=True,
            _suppress_local_package_warnings=True,
        )

    def _infer_schema_for_xml(
        self, path: str, string_types_only: bool = False
    ) -> Optional[StructType]:
        # Imported here because these modules import lxml, which re-enables the GIL on free-threaded builds.
        from snowflake.snowpark._internal.xml_reader import DEFAULT_CHUNK_SIZE
        from snowflake.snowpark._internal.xml_schema_inference import (
            merge_struct_types,
            canonicalize_type,
        )

        schema_udtf = self._register_xml_udtf(
            XML_SCHEMA_INFERENCE_FILE_PATH,
            "XMLSchemaInference",
            StructType([StructField("SCHEMA_VALUE", StringType(), True)]),
        )

        # Determine number of workers
        try:
            file_size = int(
                self._session.sql(f"ls {path}", _emit_ast=False).collect(
                    _emit_ast=False
                )[0]["size"]
            )
        except IndexError:
            raise ValueError(f"{path} does not exist")

        num_workers = min(16, file_size // DEFAULT_CHUNK_SIZE + 1)

        row_tag = self._cur_options[XML_ROW_TAG_STRING]
        sampling_ratio = float(self._cur_options.get("SAMPLING_RATIO", 1.0))
        if sampling_ratio <= 0:
            raise ValueError(
                f"samplingRatio ({sampling_ratio}) should be greater than 0"
            )
        ignore_namespace = self._cur_options.get("IGNORENAMESPACE", True)
        attribute_prefix = self._cur_options.get("ATTRIBUTEPREFIX", "_")
        exclude_attributes = self._cur_options.get("EXCLUDEATTRIBUTES", False)
        value_tag = self._cur_options.get("VALUETAG", "_VALUE")
        charset = self._cur_options.get("CHARSET", "utf-8")
        ignore_surrounding_whitespace = self._cur_options.get(
            "IGNORESURROUNDINGWHITESPACE", False
        )

        # Create range DataFrame and apply UDTF
        worker_col = "WORKER"
        df = self._session.range(num_workers).to_df(worker_col)
        df = df.select(
            schema_udtf(
                lit(path),
                lit(num_workers),
                lit(row_tag),
                col(worker_col),
                lit(sampling_ratio),
                lit(ignore_namespace),
                lit(attribute_prefix),
                lit(exclude_attributes),
                lit(value_tag),
                lit(charset),
                lit(ignore_surrounding_whitespace),
                lit(file_size),
                lit(string_types_only),
            )
        )

        # Collect and merge schema results from all workers
        results = df.collect(_emit_ast=False)
        merged_schema: Optional[StructType] = None

        for row in results:
            schema_str = row[0]
            if schema_str is None or schema_str == "":
                continue
            try:
                partial_schema = type_string_to_type_object(schema_str)
            except Exception:
                continue
            if not isinstance(partial_schema, StructType):
                partial_schema = StructType(
                    [StructField(value_tag, partial_schema, nullable=True)]
                )
            if merged_schema is None:
                merged_schema = partial_schema
            else:
                merged_schema = merge_struct_types(
                    merged_schema, partial_schema, value_tag
                )

        if merged_schema is None:
            return None

        # Canonicalize: NullType -> StringType, remove empty structs
        canonical = canonicalize_type(merged_schema)
        if canonical is None or not isinstance(canonical, StructType):
            return None

        def _strip_outer_quotes(name: str) -> str:
            """Strip one layer of double quotes added by _case_preserving_simple_string()"""
            if len(name) >= 2 and name[0] == '"' and name[-1] == '"':
                return name[1:-1]
            return name

        def _clean_schema_field_names(dt):
            """Strip outer double quotes from field names.

            _case_preserving_simple_string wraps colon-containing names in
            double quotes so the parser can split name:type correctly.
            type_string_to_type_object keeps those quotes as part of the name.
            Strip them here so downstream quote_name_without_upper_casing
            doesn't produce triple-quoted identifiers.
            """
            if isinstance(dt, StructType):
                return StructType(
                    [
                        StructField(
                            _strip_outer_quotes(f._name),
                            _clean_schema_field_names(f.datatype),
                            f.nullable,
                        )
                        for f in dt.fields
                    ]
                )
            if isinstance(dt, ArrayType):
                return ArrayType(
                    _clean_schema_field_names(dt.element_type), dt.contains_null
                )
            if isinstance(dt, MapType):
                return MapType(
                    _clean_schema_field_names(dt.key_type),
                    _clean_schema_field_names(dt.value_type),
                    dt.value_contains_null,
                )
            return dt

        inferred_schema = _clean_schema_field_names(canonical)
        return inferred_schema

    def _read_semi_structured_file(self, path: str, format: str) -> DataFrame:
        if isinstance(self._session._conn, MockServerConnection):
            if self._session._conn.is_closed():
                raise SnowparkSessionException(
                    "Cannot perform this operation because the session has been closed.",
                    error_code="1404",
                )
            if format not in LOCAL_TESTING_SUPPORTED_FILE_FORMAT:
                self._session._conn.log_not_supported_error(
                    external_feature_name=f"Read semi structured {format} file",
                    internal_feature_name="DataFrameReader._read_semi_structured_file",
                    parameters_info={"format": str(format)},
                    raise_error=NotImplementedError,
                )

        if self._user_schema and format.lower() not in ["json", "xml", "parquet"]:
            raise ValueError(f"Read {format} does not support user schema")
        if (
            self._user_schema
            and format.lower() == "xml"
            and XML_ROW_TAG_STRING not in self._cur_options
        ):
            raise ValueError("When reading XML with user schema, rowtag must be set.")
        path = _validate_stage_path(path)
        self._file_path = path
        self._file_type = format

        schema = [Attribute('"$1"', VariantType())]
        read_file_transformations = None
        schema_to_cast = None
        use_user_schema = False

        if self._user_schema:
            (
                new_schema,
                schema_to_cast,
                read_file_transformations,
            ) = self._get_schema_from_user_input(self._user_schema)
            schema = new_schema
            self._cur_options["INFER_SCHEMA"] = False
            use_user_schema = True

        elif self._infer_schema:
            if not isinstance(self._session._conn, MockServerConnection):
                (
                    new_schema,
                    schema_to_cast,
                    read_file_transformations,
                    infer_schema_exception,
                ) = self._infer_schema_for_file_format(path, format)
                if new_schema:
                    schema = new_schema
                elif infer_schema_exception is not None:
                    if isinstance(infer_schema_exception, FileNotFoundError):
                        raise infer_schema_exception
                    logger.warning(
                        f"Could not infer schema for {format} file due to exception: "
                        f"{infer_schema_exception}. "
                        "\nFalling back to $1 VARIANT schema. "
                        "Please use DataFrameReader.schema() to specify a user schema for the file."
                    )
                    self._cur_options["INFER_SCHEMA"] = False

        metadata_project, metadata_schema = self._get_metadata_project_and_schema()

        xml_inferred_schema = None
        if format == "XML" and XML_ROW_TAG_STRING in self._cur_options:
            # Internal flag set by SCOS to skip the inference pass when a user schema
            # is already present, maintaining 1-pass reading when user schema is provided.
            skip_inference = self._cur_options.get("_XML_SKIP_INFERENCE", False)
            if (
                context._is_snowpark_connect_compatible_mode
                and not self._user_schema
                and not skip_inference
            ):
                string_types_only = not self._cur_options.get("INFER_SCHEMA", True)
                xml_inferred_schema = self._infer_schema_for_xml(
                    path, string_types_only
                )
                if xml_inferred_schema is not None:
                    self._xml_inferred_schema = xml_inferred_schema
                    schema = [
                        Attribute(
                            quote_name_without_upper_casing(f._name),
                            f.datatype,
                            f.nullable,
                        )
                        for f in xml_inferred_schema.fields
                    ]
                    use_user_schema = True

            xml_reader_udtf = self._register_xml_udtf(
                XML_READER_FILE_PATH,
                "XMLReader",
                StructType(
                    [StructField(XML_ROW_DATA_COLUMN_NAME, VariantType(), True)]
                ),
            )
        else:
            xml_reader_udtf = None

        if self._session.sql_simplifier_enabled:
            df = DataFrame(
                self._session,
                self._session._analyzer.create_select_statement(
                    from_=self._session._analyzer.create_select_snowflake_plan(
                        ReadFileNode(
                            path,
                            format,
                            self._cur_options,
                            schema,
                            schema_to_cast=schema_to_cast,
                            transformations=read_file_transformations,
                            metadata_project=metadata_project,
                            metadata_schema=metadata_schema,
                            use_user_schema=use_user_schema,
                            xml_reader_udtf=xml_reader_udtf,
                        ),
                        analyzer=self._session._analyzer,
                    ),
                    analyzer=self._session._analyzer,
                ),
                _emit_ast=False,
            )
        else:
            df = DataFrame(
                self._session,
                ReadFileNode(
                    path,
                    format,
                    self._cur_options,
                    schema,
                    schema_to_cast=schema_to_cast,
                    transformations=read_file_transformations,
                    metadata_project=metadata_project,
                    metadata_schema=metadata_schema,
                    use_user_schema=use_user_schema,
                    xml_reader_udtf=xml_reader_udtf,
                ),
                _emit_ast=False,
            )
        df._reader = self
        if xml_reader_udtf:
            set_api_call_source(df, XML_READER_API_SIGNATURE)
            if self._cur_options.get("CACHERESULT", True):
                df = df.cache_result()
                if xml_inferred_schema is None and not self._user_schema:
                    df._all_variant_cols = True
        else:
            set_api_call_source(df, f"DataFrameReader.{format.lower()}")
        return df

    @private_preview(version="1.38.0")
    @publicapi
    def jdbc(
        self,
        url: str,
        udtf_configs: dict,
        *,
        properties: Optional[dict] = None,
        table: Optional[str] = None,
        query: Optional[str] = None,
        column: Optional[str] = None,
        lower_bound: Optional[Union[str, int]] = None,
        upper_bound: Optional[Union[str, int]] = None,
        num_partitions: Optional[int] = None,
        query_timeout: Optional[int] = 0,
        fetch_size: Optional[int] = 0,
        custom_schema: Optional[Union[str, StructType]] = None,
        predicates: Optional[List[str]] = None,
        session_init_statement: Optional[Union[str, List[str]]] = None,
        _emit_ast: bool = True,
    ) -> DataFrame:
        """
        Reads data from a database table or query into a DataFrame using a JDBC connection string,
        with support for optional partitioning, parallel processing, and query customization.

        Unconstrained Oracle ``NUMBER`` and PostgreSQL ``numeric`` columns are
        inferred as ``DECIMAL(38,18)``: up to 20 integer digits and 18 fractional
        digits. Additional fractional digits are rounded; values outside that
        integer range raise an error. Use ``custom_schema`` to choose another
        precision/scale or ``STRING`` to retain the source decimal text. Oracle
        ``FLOAT(p)`` is inferred as ``DOUBLE`` and may lose decimal precision.

        The result may contain at most 500 columns (the Snowflake UDTF limit).
        For wider tables, use ``query`` to select fewer columns.

        There are multiple methods to partition data and accelerate ingestion.
        These methods can be combined to achieve optimal performance:

        1.Use column, lower_bound, upper_bound and num_partitions at the same time when you need to split large tables into smaller partitions for parallel processing.
        These must all be specified together, otherwise error will be raised.
        2.Set max_workers to a proper positive integer.
        This defines the maximum number of processes and threads used for parallel execution.
        3.Adjusting fetch_size can optimize performance by reducing the number of round trips to the database.
        4.Use predicates to defining WHERE conditions for partitions,
        predicates will be ignored if column is specified to generate partition.
        5.Set custom_schema to avoid snowpark infer schema, custom_schema must have a matched
        column name with table in external data source.

        Args:
            url: A connection string used to establish connections to external data source with JDBC driver.
                Please do not include any secrets in this parameter. Secret in connection string will be removed and ignored.
            udtf_configs: A dictionary containing configuration parameters for ingesting external data using a Snowflake UDTF.
                This parameter is required for jdbc.

                The dictionary may include the following keys:

                - external_access_integration (str, required): The name of the external access integration,
                    which allows the UDTF to access external endpoints.

                - secret (str, required): The name of the snowflake secret that contain username and password of
                    external data source.

                - imports (List[str], required): A list of stage file names to import into the UDTF.
                    Please include Jar file of jdbc driver to establish connection to external data source.
                    Download the driver JAR from the database vendor and upload it to a Snowflake stage
                    before referencing it here.

                - java_version (int, optional): A integer that indicate the java runtime version of udtf.
                    By default, we use java 17.

            properties: A dictionary containing key-value pair that is needed during establishing connection with external data source.
                Please do not include any secrets in this parameter.

            table: The name of the table in the external data source.
                This parameter cannot be used together with the `query` parameter.
            query: A valid SQL query to be used as the data source in the FROM clause.
                This parameter cannot be used together with the `table` parameter.
                Trailing semicolons and comments are accepted. The query must be valid
                inside a subquery. In SQL Server, an ``ORDER BY`` requires ``TOP``,
                ``OFFSET`` (for example, ``OFFSET 0 ROWS``), or ``FOR XML``.
                Source ordering does not guarantee the returned DataFrame's order.
            column: The column name used for partitioning the table. Partitions will be retrieved in parallel.
                The column must be numeric, date, or timestamp. Use a double-quoted
                exact source name for case-sensitive or special-character identifiers;
                the name is escaped using the source database's identifier syntax.
                When specifying `column`, `lower_bound`, `upper_bound`, and `num_partitions` must also be provided.
            lower_bound: lower bound of partition, decide the stride of partition along with `upper_bound`.
                Timestamp bounds retain microseconds. Include an explicit UTC offset for
                TZ/LTZ columns; omit offsets for NTZ columns (including Oracle DATE).
                This parameter does not filter out data. It must be provided when `column` is specified.
            upper_bound: upper bound of partition, decide the stride of partition along with `lower_bound`.
                This parameter does not filter out data. It must be provided when `column` is specified.
            num_partitions: number of partitions to create when reading in parallel from multiple processes and threads.
                It must be provided when `column` is specified.
            query_timeout: The timeout (in seconds) for each query execution. Must be a non-boolean
                integer between 0 and 2147483647, or ``None``. A value of ``0`` (the default) or
                ``None`` means the query will never time out. The timeout behavior can also be configured within
                the `create_connection` method when establishing the database connection, depending on the capabilities
                of the DBMS and its driver.
            fetch_size: The number of rows to fetch per batch from the external data source.
                This determines how many rows are retrieved in each round trip,
                which can improve performance for drivers with a low default fetch size.
            custom_schema: a custom snowflake table schema to read data from external data source,
                the column names should be identical to corresponded column names external data source.
                This can be a schema string, for example: "id INTEGER, int_col INTEGER, text_col STRING",
                or StructType, for example: StructType([StructField("ID", IntegerType(), False), StructField("INT_COL", IntegerType(), False), StructField("TEXT_COL", StringType(), False)])
            predicates: A list of expressions suitable for inclusion in WHERE clauses, where each expression defines a partition.
                Partitions will be retrieved in parallel.
                If both `column` and `predicates` are specified, `column` takes precedence.
            session_init_statement: One or more SQL statements executed before fetching data from
                the external data source.
                This can be used for session initialization tasks such as setting configurations.
                For example, `"SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED"` can be used in SQL Server
                to avoid row locks and improve read performance.
                The `session_init_statement` is executed only once at the beginning of each partition read.

        Example::
            .. code-block:: python

                udtf_configs={
                        "external_access_integration": ...,
                        "secret": ...,
                        "imports": [...],
                    }
                df = session.read.jdbc(
                    url=...,
                    udtf_configs=udtf_configs,
                    query=...,
                )

        Example::
            .. code-block:: python

                udtf_configs={
                    "external_access_integration": ...,
                    "secret": ...,
                    "imports": [...],
                }
                df = (
                    session.read.format("jdbc")
                    .option("url", ...)
                    .option("udtf_configs", udtf_configs)
                    .option("query", ...)
                    .load()
                )
        """
        if (not table and not query) or (table and query):
            raise SnowparkDataframeReaderException(
                "Either 'table' or 'query' must be provided, but not both."
            )
        external_access_integration = udtf_configs.get(
            "external_access_integration", None
        )
        imports = udtf_configs.get("imports", None)
        # JDBC copies the list before adding the required Snowpark package.
        packages = udtf_configs.get("packages", ["com.snowflake:snowpark:latest"])
        java_version = udtf_configs.get("java_version", 17)
        secret = udtf_configs.get("secret", None)

        if external_access_integration is None or imports is None or secret is None:
            raise ValueError(
                "external_access_integration, secret and imports must be specified in udtf configs"
            )
        partition_options = (column, lower_bound, upper_bound, num_partitions)
        if any(value is not None for value in partition_options) and any(
            value is None for value in partition_options
        ):
            raise ValueError(
                "column, lower_bound, upper_bound and num_partitions must be specified together"
            )
        if query_timeout is None:
            query_timeout = 0
        if (
            isinstance(query_timeout, bool)
            or not isinstance(query_timeout, int)
            or not 0 <= query_timeout <= 2147483647
        ):
            raise ValueError(
                "query_timeout must be an integer between 0 and 2147483647, or None"
            )
        query_timeout = int(query_timeout)

        telemetry_json_string = defaultdict()
        telemetry_json_string["function_name"] = DATA_SOURCE_JDBC_SIGNATURE
        telemetry_json_string["ingestion_mode"] = "udtf_ingestion"
        telemetry_json_string["dbms_type"] = get_jdbc_dbms(url)
        telemetry_json_string["imports"] = imports
        statements_params_for_telemetry = {STATEMENT_PARAMS_DATA_SOURCE_JDBC: "1"}

        start_time = time.perf_counter()
        logger.debug(f"ingestion start at: {start_time}")

        if session_init_statement and isinstance(session_init_statement, str):
            session_init_statement = [session_init_statement]

        jdbc_client = JDBC(
            session=self._session,
            url=url,
            external_access_integration=external_access_integration,
            properties=properties,
            imports=imports,
            packages=packages,
            java_version=java_version,
            table_or_query=table or query,
            is_query=True if query is not None else False,
            secret=secret,
            column=column,
            lower_bound=lower_bound,
            upper_bound=upper_bound,
            num_partitions=num_partitions,
            query_timeout=query_timeout,
            fetch_size=fetch_size,
            custom_schema=custom_schema,
            predicates=predicates,
            session_init_statement=session_init_statement,
            _emit_ast=_emit_ast,
        )

        partitions = jdbc_client.partitions

        partitions_table = random_name_for_temp_object(TempObjectType.TABLE)
        self._session.create_dataframe(
            [[query] for query in partitions], schema=["partition"]
        ).write.save_as_table(
            partitions_table,
            table_type="temp",
            statement_params=statements_params_for_telemetry,
        )

        df = jdbc_client.read(partitions_table)
        res_df = jdbc_client.to_result_snowpark_df(
            df, jdbc_client.schema, _emit_ast=_emit_ast
        )
        end_time = time.perf_counter()
        telemetry_json_string["end_to_end_duration"] = end_time - start_time
        telemetry_json_string["schema"] = res_df.schema.simple_string()
        self._session._conn._telemetry_client.send_data_source_perf_telemetry(
            telemetry_json_string
        )
        set_api_call_source(res_df, DATA_SOURCE_JDBC_SIGNATURE)
        return res_df

    @publicapi
    def dbapi(
        self,
        create_connection: Callable[..., "Connection"],
        *,
        table: Optional[str] = None,
        query: Optional[str] = None,
        column: Optional[str] = None,
        lower_bound: Optional[Union[str, int]] = None,
        upper_bound: Optional[Union[str, int]] = None,
        num_partitions: Optional[int] = None,
        max_workers: Optional[int] = None,
        query_timeout: Optional[int] = 0,
        fetch_size: Optional[int] = 100000,
        custom_schema: Optional[Union[str, StructType]] = None,
        predicates: Optional[List[str]] = None,
        session_init_statement: Optional[Union[str, List[str]]] = None,
        udtf_configs: Optional[dict] = None,
        fetch_merge_count: int = 1,
        fetch_with_process: bool = False,
        connection_parameters: Optional[dict] = None,
        _emit_ast: bool = True,
    ) -> DataFrame:
        """
        Reads data from a database table or query into a DataFrame using a DBAPI connection,
        with support for optional partitioning, parallel processing, and query customization.

        Usage Notes:
            - Ingestion performance tuning:
                - **Partitioning**: Use ``column``, ``lower_bound``, ``upper_bound``, and ``num_partitions``
                  together to split large tables into smaller partitions for parallel processing.
                  All four parameters must be specified together, otherwise an error will be raised.
                - **Parallel execution**: Set ``max_workers`` to control the maximum number of processes
                  and threads used for parallel execution.
                - **Fetch optimization**: Adjust ``fetch_size`` to optimize performance by reducing
                  the number of round trips to the database.
                - **Partition filtering**: Use ``predicates`` to define WHERE conditions for partitions.
                  Note that ``predicates`` will be ignored if ``column`` is specified for partitioning.
                - **Schema specification**: Set ``custom_schema`` to skip schema inference. The custom schema
                  must have matching column names with the table in the external data source.
            - Execution timing and error handling:
                - **UDTF Ingestion**: Uses lazy evaluation. Errors are reported as ``SnowparkSQLException``
                  during DataFrame actions (e.g., ``DataFrame.collect()``).
                - **Local Ingestion**: Uses eager execution. Errors are reported immediately as
                  ``SnowparkDataFrameReaderException`` when this method is called.

        Args:
            create_connection: A callable that returns a DB-API compatible database connection.
                The callable can optionally accept keyword arguments via `**kwargs`.
                If connection_parameters is provided, those will be passed as keyword arguments to this callable.
                The callable must be picklable, as it will be passed to and executed in child processes.
            table: The name of the table in the external data source.
                This parameter cannot be used together with the `query` parameter.
            query: A valid SQL query to be used as the data source in the FROM clause.
                This parameter cannot be used together with the `table` parameter.
            column: The column name used for partitioning the table. Partitions will be retrieved in parallel.
                The column must be of a numeric type (e.g., int or float) or a date type.
                When specifying `column`, `lower_bound`, `upper_bound`, and `num_partitions` must also be provided.
            lower_bound: lower bound of partition, decide the stride of partition along with `upper_bound`.
                This parameter does not filter out data. It must be provided when `column` is specified.
            upper_bound: upper bound of partition, decide the stride of partition along with `lower_bound`.
                This parameter does not filter out data. It must be provided when `column` is specified.
            num_partitions: number of partitions to create when reading in parallel from multiple processes and threads.
                It must be provided when `column` is specified.
            max_workers: number of processes and threads used for parallelism.
            query_timeout: The timeout (in seconds) for each query execution. A default value of `0` means
                the query will never time out. The timeout behavior can also be configured within
                the `create_connection` method when establishing the database connection, depending on the capabilities
                of the DBMS and its driver.
            fetch_size: The number of rows to fetch per batch from the external data source.
                This determines how many rows are retrieved in each round trip,
                which can improve performance for drivers with a low default fetch size.
            custom_schema: a custom snowflake table schema to read data from external data source,
                the column names should be identical to corresponded column names external data source.
                This can be a schema string, for example: "id INTEGER, int_col INTEGER, text_col STRING",
                or StructType, for example: StructType([StructField("ID", IntegerType(), False), StructField("INT_COL", IntegerType(), False), StructField("TEXT_COL", StringType(), False)])
            predicates: A list of expressions suitable for inclusion in WHERE clauses, where each expression defines a partition.
                Partitions will be retrieved in parallel.
                If both `column` and `predicates` are specified, `column` takes precedence.
            session_init_statement: One or more SQL statements executed before fetching data from
                the external data source.
                This can be used for session initialization tasks such as setting configurations.
                For example, `"SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED"` can be used in SQL Server
                to avoid row locks and improve read performance.
                The `session_init_statement` is executed only once at the beginning of each partition read.
            udtf_configs: A dictionary containing configuration parameters for ingesting external data using a Snowflake UDTF.
                If this parameter is provided, the workload will be executed within a Snowflake UDTF context.

                The dictionary may include the following keys:

                - external_access_integration (str, required): The name of the external access integration,
                    which allows the UDTF to access external endpoints.

                - imports (List[str], optional): A list of stage file names to import into the UDTF.
                    Use this to include any private packages required by your `create_connection()` function.

                - packages (List[str], optional): A list of package names (with optional version numbers)
                    required as dependencies for your `create_connection()` function.
            fetch_merge_count: The number of fetched batches to merge into a single Parquet file
                before uploading it. This improves performance by reducing the number of
                small Parquet files. Defaults to 1, meaning each `fetch_size` batch is written to its own
                Parquet file and uploaded separately.
            fetch_with_process: Whether to use multiprocessing for data fetching and Parquet file generation in local ingestion.
                Default to `False`, which means multithreading is used to fetch data in parallel.
                Setting this to `True` enables multiprocessing, which may improve performance for CPU-bound tasks
                like Parquet file generation. When using multiprocessing, guard your script with
                `if __name__ == "__main__":` and call `multiprocessing.freeze_support()` on Windows if needed.
                This parameter has no effect in UDFT ingestion.
            connection_parameters: Optional dictionary of parameters to pass to the create_connection callable.
                If provided, these parameters will be unpacked and passed as keyword arguments
                to create_connection(`**connection_parameters`).
                This allows for flexible connection configuration without hardcoding values in the callable.
                Example: {"timeout": 30, "isolation_level": "READ_UNCOMMITTED"}

        Example::
            .. code-block:: python

                import oracledb
                def create_oracledb_connection():
                    connection = oracledb.connect(...)
                    return connection

                df = session.read.dbapi(create_oracledb_connection, table=...)

        Example::
            .. code-block:: python

                import oracledb
                def create_oracledb_connection():
                    connection = oracledb.connect(...)
                    return connection

                df = session.read.dbapi(create_oracledb_connection, table=..., fetch_with_process=True)

        Example::
            .. code-block:: python

                import sqlite3
                def create_sqlite_connection(timeout=5.0, isolation_level=None, **kwargs):
                    connection = sqlite3.connect(
                        database=":memory:",
                        timeout=timeout,
                        isolation_level=isolation_level
                    )
                    return connection

                connection_params = {"timeout": 30.0, "isolation_level": "DEFERRED"}
                df = session.read.dbapi(
                    create_sqlite_connection,
                    table=...,
                    connection_parameters=connection_params
                )

        Example::
            .. code-block:: python

                import oracledb
                def create_oracledb_connection():
                    connection = oracledb.connect(...)
                    return connection

                # pull data from target table with parallelism using partition column
                df_local_par_column = session.read.dbapi(
                    create_oracledb_connection,
                    table="target_table",
                    fetch_size=100000,
                    num_partitions=4,
                    column="ID",  # swap with the column you want your partition based on
                    upper_bound=10000,
                    lower_bound=0
                )

        Example::
            .. code-block:: python

                import oracledb
                def create_oracledb_connection():
                    connection = oracledb.connect(...)
                    return connection

                # pull data from target table with parallelism using predicates
                df_local_predicates = session.read.dbapi(
                    create_oracledb_connection,
                    table="target_table",
                    fetch_size=100000,
                    predicates=[
                        "ID < 3",
                        "ID >= 3"
                    ]
                )

        Example::
            .. code-block:: python

                import oracledb
                def create_oracledb_connection():
                    connection = oracledb.connect(...)
                    return connection
                udtf_configs = {
                    "external_access_integration": "<your external access integration>"
                }

                # pull data from target table with udtf ingestion

                df_udtf_basic = session.read.dbapi(
                    create_oracledb_connection,
                    table="target_table",
                    udtf_configs=udtf_configs
                )

        Example::
            .. code-block:: python

                import oracledb
                def create_oracledb_connection():
                    connection = oracledb.connect(...)
                    return connection
                udtf_configs = {
                    "external_access_integration": "<your external access integration>"
                }

                # pull data from target table with udtf ingestion with parallelism using partition column

                df_udtf_par_column = session.read.dbapi(
                    create_oracledb_connection,
                    table="target_table",
                    udtf_configs=udtf_configs,
                    fetch_size=100000,
                    num_partitions=4,
                    column="ID",  # swap with the column you want your partition based on
                    upper_bound=10000,
                    lower_bound=0
                )

        Example::
            .. code-block:: python

                import oracledb
                def create_oracledb_connection():
                    connection = oracledb.connect(...)
                    return connection
                udtf_configs = {
                    "external_access_integration": "<your external access integration>"
                }

                # pull data from target table with udtf ingestion with parallelism using partition column

                df_udtf_predicates = session.read.dbapi(
                    create_oracledb_connection,
                    table="target_table",
                    udtf_configs=udtf_configs,
                    fetch_size=100000,
                    predicates=[
                        "ID < 3",
                        "ID >= 3"
                    ]
                )

        """
        if (not table and not query) or (table and query):
            raise SnowparkDataframeReaderException(
                "Either 'table' or 'query' must be provided, but not both."
            )

        telemetry_json_string = defaultdict()
        telemetry_json_string["function_name"] = DATA_SOURCE_DBAPI_SIGNATURE
        telemetry_json_string["ingestion_mode"] = (
            "udtf_ingestion" if udtf_configs is not None else "local_ingestion"
        )

        table_or_query = table or query
        is_query = True if table is None else False
        statements_params_for_telemetry = {STATEMENT_PARAMS_DATA_SOURCE: "1"}
        start_time = time.perf_counter()
        logger.debug(f"ingestion start at: {start_time}")
        if session_init_statement and isinstance(session_init_statement, str):
            session_init_statement = [session_init_statement]
        partitioner = DataSourcePartitioner(
            create_connection,
            table_or_query,
            is_query,
            column,
            lower_bound,
            upper_bound,
            num_partitions,
            query_timeout,
            fetch_size,
            custom_schema,
            predicates,
            session_init_statement,
            fetch_merge_count,
            connection_parameters,
        )
        struct_schema = partitioner.schema
        partitioned_queries = partitioner.partitions
        telemetry_json_string["dbms_type"] = partitioner.dbms_type.value
        telemetry_json_string["driver_type"] = partitioner.driver_type.value

        # udtf ingestion
        if udtf_configs is not None:
            if "external_access_integration" not in udtf_configs:
                raise ValueError(
                    "external_access_integration cannot be None when udtf ingestion is used. Please refer to https://docs.snowflake.com/en/sql-reference/sql/create-external-access-integration to create external access integration"
                )
            partitions_table = random_name_for_temp_object(TempObjectType.TABLE)
            self._session.create_dataframe(
                [[query] for query in partitioned_queries], schema=["partition"]
            ).write.save_as_table(
                partitions_table,
                table_type="temp",
                statement_params=statements_params_for_telemetry,
            )
            df = partitioner._udtf_ingestion(
                self._session,
                struct_schema,
                partitions_table,
                udtf_configs["external_access_integration"],
                fetch_size=fetch_size,
                imports=udtf_configs.get("imports", None),
                packages=udtf_configs.get("packages", None),
                artifact_repository=udtf_configs.get("artifact_repository", None),
                session_init_statement=session_init_statement,
                query_timeout=query_timeout,
                statement_params=statements_params_for_telemetry,
                _emit_ast=False,  # internal API, no need to emit AST
            )
            end_time = time.perf_counter()
            telemetry_json_string["end_to_end_duration"] = end_time - start_time
            logger.debug(
                f"ingestion end at: {end_time}, total time: {end_time - start_time}"
            )

            self._session._conn._telemetry_client.send_data_source_perf_telemetry(
                telemetry_json_string
            )
            set_api_call_source(df, DATA_SOURCE_DBAPI_SIGNATURE)
            return df

        # create table and stage for data source
        snowflake_table_name = random_name_for_temp_object(TempObjectType.TABLE)
        snowflake_stage_name = random_name_for_temp_object(TempObjectType.STAGE)
        create_data_source_table_and_stage(
            session=self._session,
            schema=struct_schema,
            snowflake_table_name=snowflake_table_name,
            snowflake_stage_name=snowflake_stage_name,
            statements_params_for_telemetry=statements_params_for_telemetry,
        )

        # parquet ingestion, ingestion external data source into temporary table

        local_ingestion(
            session=self._session,
            create_reader=partitioner.reader,
            partitions=partitioned_queries,
            max_workers=max_workers,
            fetch_with_process=fetch_with_process,
            snowflake_stage_name=snowflake_stage_name,
            snowflake_table_name=snowflake_table_name,
            statements_params_for_telemetry=statements_params_for_telemetry,
            telemetry_json_string=telemetry_json_string,
            _emit_ast=_emit_ast,
        )

        end_time = time.perf_counter()
        telemetry_json_string["end_to_end_duration"] = end_time - start_time

        # Knowingly generating AST for `session.read.dbapi` calls as simply `session.read.table` calls
        # with the new name for the temporary table into which the external db data was ingressed.
        # Leaving this functionality as client-side only means capturing an AST specifically for
        # this API in a new entity is not valuable from a server-side execution or AST perspective.
        res_df = partitioner.driver.to_result_snowpark_df(
            self, snowflake_table_name, struct_schema, _emit_ast=_emit_ast
        )
        telemetry_json_string["schema"] = res_df.schema.simple_string()
        self._session._conn._telemetry_client.send_data_source_perf_telemetry(
            telemetry_json_string
        )
        logger.debug(
            f"ingestion end at: {end_time}, total time: {end_time - start_time}"
        )
        logger.debug(f"recorded telemetry: {json.dumps(telemetry_json_string)}")
        set_api_call_source(res_df, DATA_SOURCE_DBAPI_SIGNATURE)
        return res_df

    @publicapi
    @experimental(version="1.37.0")
    def file(self, path: str, _emit_ast: bool = True) -> DataFrame:
        """
        Returns a DataFrame with a single column ``FILE`` containing a list of files
        in the specified Snowflake stage location (either internal or external).

        Args:
            path: The stage location to list files from (e.g., "@mystage", "@mystage/path/").

        Example::

            >>> # Create a temp stage and upload some test files
            >>> _ = session.sql("CREATE OR REPLACE TEMP STAGE mystage").collect()
            >>> _ = session.file.put("tests/resources/testCSV.csv", "@mystage", auto_compress=False)
            >>> _ = session.file.put("tests/resources/testCSVheader.csv", "@mystage", auto_compress=False)
            >>> _ = session.file.put("tests/resources/testJson.json", "@mystage", auto_compress=False)

            >>> # List all files in the stage
            >>> df = session.read.file("@mystage")
            >>> df.count()
            3

            >>> # List files matching a pattern (only CSV files)
            >>> df = session.read.option("pattern", ".*\\.csv").file("@mystage")
            >>> df.count()
            2

            >>> # List files with a more specific pattern
            >>> df = session.read.option("pattern", ".*header.*").file("@mystage")
            >>> df.count()
            1
        """
        path = _validate_stage_path(path)

        # Build the LIST command
        list_query = f"LIST {path}"

        # Add pattern option if specified
        if "PATTERN" in self._cur_options:
            pattern = self._cur_options["PATTERN"]
            # Use proper SQL escaping to prevent SQL injection
            escaped_pattern = convert_value_to_sql_option(pattern)
            list_query += f" PATTERN = {escaped_pattern}"

        # Execute the LIST command and create DataFrame
        # LIST returns columns: name, size, md5, last_modified
        # We only want the 'name' column renamed to 'FILE'
        df = self._session.sql(list_query, _emit_ast=_emit_ast).select(
            to_file(concat(lit("@"), col('"name"'))).alias("file")
        )

        set_api_call_source(df, "DataFrameReader.file")
        return df

    def directory(self, stage_name: str, _emit_ast: bool = True) -> DataFrame:
        """
        Returns a DataFrame representing the results of a directory table query on the specified stage.

        This method is an alias of :meth:`~snowflake.snowpark.session.Session.directory`.

        Args:
            stage_name: The name of the stage to query. The stage name should not include the '@' prefix
                as it will be added automatically.

        Returns:
            A DataFrame containing metadata about files in the stage with the following columns:

            - ``RELATIVE_PATH``: Path to the files to access using the file URL
            - ``SIZE``: Size of the file in bytes
            - ``LAST_MODIFIED``: Timestamp when the file was last updated in the stage
            - ``MD5``: MD5 checksum for the file
            - ``ETAG``: ETag header for the file
            - ``FILE_URL``: Snowflake file URL to access the file

        """
        # AST.
        stmt = None
        if _emit_ast and self._ast is not None:
            stmt = self._session._ast_batch.bind()
            ast = with_src_position(stmt.expr.read_directory, stmt)
            ast.reader.CopyFrom(self._ast)
            ast.stage_name = stage_name

        dataframe = self._session.directory(stage_name, _emit_ast=False)

        if _emit_ast and stmt is not None:
            dataframe._ast_id = stmt.uid

        return dataframe

    # -----------------------------------------------------------------------
    # Unstructured document reader
    # -----------------------------------------------------------------------

    @publicapi
    @experimental(version="1.40.0")
    def documents(
        self,
        path: str,
        schema: Optional[Dict[str, Any]] = None,
        _emit_ast: bool = True,
    ) -> DataFrame:
        """Parse unstructured documents (PDF, DOCX, images, …) from a stage into
        a structured :class:`DataFrame`.

        Output columns depend on ``split_by_page``:

        * **split_by_page=True** (default) — one row per page:
          ``SOURCE_FILE``, ``PAGE_INDEX``, ``TOTAL_PAGES``, ``PAGE_TEXT``,
          one column per *schema* field, ``CONFIDENCE``
        * **split_by_page=False** — one row per document:
          ``SOURCE_FILE``, ``TOTAL_PAGES``, ``DOC_TEXT``,
          one column per *schema* field, ``CONFIDENCE``

        Options (set via :meth:`option`):

        * ``document_mode``   — ``"layout"`` (default) | ``"ocr"`` | ``"text"``

          * ``"layout"``  uses ``AI_PARSE_DOCUMENT(mode=>'LAYOUT')`` — structure-aware
            (markdown tables, headings, figure refs).  Best for complex PDFs.
          * ``"ocr"``     uses ``AI_PARSE_DOCUMENT(mode=>'OCR')`` — fast plain-text
            extraction, ~35× faster than layout.  Best for simple single-column docs.
          * ``"text"``    uses ``pdfminer`` client-side (eager, no Snowflake AI cost).
            Best for born-digital PDFs where deterministic extraction suffices and
            you want to run the schema extraction later or separately.

        * ``split_by_page``   — ``True`` (default) | ``False``.
          When ``False``, all pages of a document are concatenated and extraction
          runs at document level.  Use when schema fields span multiple pages
          (e.g. contract start date on page 1, termination clause on page 3).
        * ``model``           — AI model for schema extraction (default: ``"claude-4-sonnet"``).
          Only applies when *schema* is provided.
        * ``prompt``          — Optional free-text guidance injected into the extraction
          prompt alongside the schema field descriptions.

        Args:
            path: Stage location — a single file (``@stage/a.pdf``) or a prefix
                (``@stage/contracts/``).  Must start with ``@`` or ``snow://``.
            schema: Optional extraction schema in Snowflake ``AI_COMPLETE``
                ``response_format`` shape::

                    {
                        "type": "json",
                        "schema": {
                            "type": "object",
                            "properties": {
                                "vendor_name": {"type": "string"},
                                "start_date":  {"type": "string",
                                                "description": "YYYY-MM-DD"},
                                ...
                            }
                        }
                    }

                When provided, one column is added per property.  A ``confidence``
                property is injected automatically if absent.  When *schema* is
                ``None`` the DataFrame contains only the fixed provenance/text columns.

        Returns:
            :class:`DataFrame` with one row per page.

        Example::

            invoice_schema = {
                "type": "json",
                "schema": {
                    "type": "object",
                    "properties": {
                        "vendor_name":  {"type": "string"},
                        "total_amount": {"type": "string",
                                         "description": "number only"},
                    },
                },
            }

            df = (session.read
                    .option("document_mode", "layout")
                    .option("model",         "claude-4-sonnet")
                    .option("prompt",        "Focus on financial terms")
                    .documents("@my_stage/invoices/", schema=invoice_schema))

        .. note::
            ``document_mode="text"`` triggers *eager* client-side PDF extraction via
            ``pdfminer`` and requires ``pdfminer.six`` to be installed.  The other
            modes are lazy (pure Snowflake SQL plan).

        .. note::
            ``AI_PARSE_DOCUMENT`` is subject to Snowflake's Cortex AI usage limits.
            Use ``document_mode="ocr"`` or ``document_mode="text"`` for high-volume
            pipelines where cost matters more than layout fidelity.
        """
        path = _validate_stage_path(path)

        document_mode = str(self._cur_options.get("DOCUMENT_MODE", "layout")).lower()
        model = str(self._cur_options.get("MODEL", "claude-4-sonnet"))
        prompt = str(self._cur_options.get("PROMPT", ""))
        split_by_page = (
            str(self._cur_options.get("SPLIT_BY_PAGE", "true")).lower() != "false"
        )
        extract_images = (
            str(self._cur_options.get("EXTRACT_IMAGES", "false")).lower() == "true"
        )

        if document_mode == "text":
            return self._documents_text_mode(path, schema, model, prompt, split_by_page)
        else:
            parse_mode = "OCR" if document_mode == "ocr" else "LAYOUT"
            return self._documents_ai_mode(
                path, schema, model, prompt, parse_mode, split_by_page, extract_images
            )

    # -- extension routing ---------------------------------------------------

    # page_split=True is supported only for these formats (Snowflake constraint).
    _DOCS_PAGE_SPLIT_EXTS = frozenset({".pdf", ".pptx", ".docx"})

    # All formats AI_PARSE_DOCUMENT accepts.
    _DOCS_AI_PARSE_EXTS = frozenset(
        {
            ".pdf",
            ".png",
            ".pptx",
            ".ppt",
            ".eml",
            ".doc",
            ".docx",
            ".jpeg",
            ".jpg",
            ".htm",
            ".html",
            ".text",
            ".txt",
            ".tif",
            ".tiff",
            ".bmp",
            ".gif",
            ".webp",
            ".md",
        }
    )

    # Formats handled by text-mode (pdfminer / python-docx / direct read).
    _DOCS_TEXT_MODE_EXTS = frozenset(
        {
            ".pdf",
            ".docx",
            ".doc",
            ".txt",
            ".text",
            ".md",
            ".html",
            ".htm",
        }
    )

    # -- helpers -------------------------------------------------------------

    def _documents_build_response_format(
        self, schema: Optional[Dict[str, Any]], split_by_page: bool = True
    ) -> Optional[Dict[str, Any]]:
        """Clone schema and inject a numeric confidence field if absent."""
        if schema is None:
            return None
        import copy

        fmt = copy.deepcopy(schema)
        props: Dict = (
            fmt["schema"]["properties"]
            if "schema" in fmt and "properties" in fmt["schema"]
            else fmt.get("properties", {})
        )
        if "confidence" not in props:
            scope = "this page" if split_by_page else "this document"
            props["confidence"] = {
                "type": "number",
                "description": (
                    f"0.0 to 1.0 — how completely the above fields could be "
                    f"extracted from {scope}"
                ),
            }
        return fmt

    def _documents_build_prompt(
        self,
        schema: Optional[Dict[str, Any]],
        user_prompt: str,
        split_by_page: bool = True,
    ) -> str:
        """Build the extraction prompt from schema field descriptions."""
        scope = "this document page" if split_by_page else "this document"
        lines = [
            f"Extract the following fields from {scope}.",
            "Write null for fields not present.",
        ]
        if schema is not None:
            props: Dict = (
                schema["schema"]["properties"]
                if "schema" in schema and "properties" in schema["schema"]
                else schema.get("properties", {})
            )
            for field, defn in props.items():
                if field == "confidence":
                    continue
                desc = defn.get("description", f"Extract {field}")
                lines.append(f"- {field}: {desc}")
        if user_prompt:
            lines.append(f"\nAdditional guidance: {user_prompt}")
        lines.append("\nPAGE CONTENT:\n")
        return "\n".join(lines)

    def _documents_schema_columns(self, schema: Optional[Dict[str, Any]]) -> List:
        """Return select expressions for each schema field + confidence."""
        if schema is None:
            return []
        props: Dict = (
            schema["schema"]["properties"]
            if "schema" in schema and "properties" in schema["schema"]
            else schema.get("properties", {})
        )
        cols = [
            col("_EXTRACTED_JSON")[k].cast("string").alias(k.upper())
            for k in props
            if k != "confidence"
        ]
        cols.append(
            col("_EXTRACTED_JSON")["confidence"].cast("float").alias("CONFIDENCE")
        )
        return cols

    def _documents_ai_mode(
        self,
        path: str,
        schema: Optional[Dict[str, Any]],
        model: str,
        user_prompt: str,
        parse_mode: str,  # "OCR" or "LAYOUT"
        split_by_page: bool = True,
        extract_images: bool = False,
    ) -> DataFrame:
        """Server-side path: AI_PARSE_DOCUMENT → normalize to per-page rows → AI_COMPLETE.

        File-type routing:
          PDF / DOCX / PPTX  — page_split=True supported → one row per page
          TXT / HTML / MD / images — page_split not supported → one row per document
              (treated as PAGE_INDEX=0, TOTAL_PAGES=1)

        extract_images=True (LAYOUT mode only) — adds IMAGES_JSON column containing
          the ``images`` array from AI_PARSE_DOCUMENT with base64-encoded figure crops.
        """
        from snowflake.snowpark.functions import listagg, lower as sf_lower

        flatten = table_function("flatten")

        # FILE type cannot be cast to string — get string SOURCE_FILE from LIST.
        all_files = self._session.sql(f"LIST {path}").select(
            concat(lit("@"), col('"name"')).alias("_source_file"),
            to_file(concat(lit("@"), col('"name"'))).alias("FILE"),
        )

        # Partition by whether the format supports page_split.
        # page_split=True: PDF, DOCX, PPTX  — returns {"pages": [...]}
        # page_split=False: TXT, HTML, MD, images — returns {"content": "..."}
        def _ends_with_any(exts):
            """Build OR filter for a set of extensions."""
            from functools import reduce
            from snowflake.snowpark.functions import col as _col

            conds = [sf_lower(_col("_source_file")).endswith(ext) for ext in exts]
            return reduce(lambda a, b: a | b, conds)

        page_split_files = all_files.filter(_ends_with_any(self._DOCS_PAGE_SPLIT_EXTS))
        flat_files = all_files.filter(
            ~_ends_with_any(self._DOCS_PAGE_SPLIT_EXTS)
            & _ends_with_any(self._DOCS_AI_PARSE_EXTS)
        )

        parse_kwargs: Dict[str, Any] = {"mode": parse_mode}
        if extract_images and parse_mode == "LAYOUT":
            parse_kwargs["extract_images"] = True

        parts = []

        # ── page-splittable formats (PDF / DOCX / PPTX) ──────────────────
        paged_parsed = page_split_files.ai.parse_document(
            "FILE", output_column="_parsed_json", page_split=True, **parse_kwargs
        ).drop("FILE")
        paged_rows = (
            paged_parsed.join_table_function(
                flatten(parse_json(col("_PARSED_JSON")["pages"]))
            ).select(
                col("_source_file").alias("SOURCE_FILE"),
                col("VALUE")["index"].cast("int").alias("PAGE_INDEX"),
                parse_json(col("_PARSED_JSON")["metadata"])["pageCount"]
                .cast("int")
                .alias("TOTAL_PAGES"),
                col("VALUE")["content"].cast("string").alias("PAGE_TEXT"),
                *(
                    [col("_PARSED_JSON")["images"].alias("IMAGES_JSON")]
                    if extract_images
                    else []
                ),
            )
            # Materialize BEFORE union: two ai_parse_document calls sharing a CTE in a
            # single UNION ALL SQL causes Snowflake to drop rows from one branch.
            # cache_result() forces each path to execute independently as a temp table.
            .cache_result()
        )
        parts.append(paged_rows)

        # ── non-page-split formats (TXT / HTML / MD / images) ────────────
        flat_parsed = flat_files.ai.parse_document(
            "FILE", output_column="_parsed_json", **parse_kwargs
        ).drop("FILE")
        flat_rows = flat_parsed.select(
            col("_source_file").alias("SOURCE_FILE"),
            lit(0).cast("int").alias("PAGE_INDEX"),
            lit(1).cast("int").alias("TOTAL_PAGES"),
            col("_PARSED_JSON")["content"].cast("string").alias("PAGE_TEXT"),
            *(
                [col("_PARSED_JSON")["images"].alias("IMAGES_JSON")]
                if extract_images
                else []
            ),
        ).cache_result()  # see note on paged_rows above
        parts.append(flat_rows)

        pages_df = parts[0].union_all(parts[1]).cache_result()

        # ── split_by_page=False: aggregate per document ───────────────────
        if not split_by_page:
            from snowflake.snowpark.functions import max as sf_max

            agg_cols = [
                sf_max("TOTAL_PAGES").alias("TOTAL_PAGES"),
                listagg(col("PAGE_TEXT"), "\n\n---\n\n")
                .within_group(col("PAGE_INDEX").asc())
                .alias("DOC_TEXT"),
            ]
            doc_df = pages_df.group_by("SOURCE_FILE").agg(*agg_cols)
            if schema is None:
                return doc_df
            extraction_prompt = self._documents_build_prompt(schema, user_prompt, False)
            response_format = self._documents_build_response_format(schema, False)
            extracted_df = doc_df.with_column(
                "_EXTRACTED_JSON",
                ai_complete(
                    model,
                    concat(lit(extraction_prompt), col("DOC_TEXT")),
                    response_format=response_format,
                ),
            )
            return extracted_df.select(
                "SOURCE_FILE",
                "TOTAL_PAGES",
                "DOC_TEXT",
                *self._documents_schema_columns(schema),
            )

        # ── split_by_page=True (default) ──────────────────────────────────
        if schema is None:
            return pages_df

        extraction_prompt = self._documents_build_prompt(schema, user_prompt, True)
        response_format = self._documents_build_response_format(schema, True)
        extracted_df = pages_df.with_column(
            "_EXTRACTED_JSON",
            ai_complete(
                model,
                concat(lit(extraction_prompt), col("PAGE_TEXT")),
                response_format=response_format,
            ),
        )
        base_cols = ["SOURCE_FILE", "PAGE_INDEX", "TOTAL_PAGES", "PAGE_TEXT"]
        if extract_images:
            base_cols.append("IMAGES_JSON")
        return extracted_df.select(*base_cols, *self._documents_schema_columns(schema))

    # How many lines of a TXT/MD file constitute one "page" in text mode.
    _DOCS_TEXT_LINES_PER_PAGE = 100

    def _documents_extract_pdf_pages(self, local_path: str):
        """Extract (page_idx, total_pages, text) tuples from a PDF via pdfminer."""
        from pdfminer.high_level import extract_pages
        from pdfminer.layout import LTTextContainer

        all_pages = list(extract_pages(local_path))
        total = len(all_pages)
        for page_layout in all_pages:
            parts = [
                el.get_text() for el in page_layout if isinstance(el, LTTextContainer)
            ]
            yield page_layout.pageid - 1, total, "".join(parts).strip()

    def _documents_extract_docx_pages(self, local_path: str, split_by_page: bool):
        """Extract sections from a DOCX via python-docx.

        Mimics Unstructured's partition_docx: groups paragraphs between headings.
        Each heading-delimited section becomes one "page" (split_by_page=True),
        or the whole doc is one unit (split_by_page=False).
        """
        try:
            import docx
        except ImportError:
            raise ImportError(
                "Parsing DOCX in text mode requires python-docx. "
                "Install it with: pip install python-docx"
            )
        doc = docx.Document(local_path)
        if not split_by_page:
            text = "\n".join(p.text for p in doc.paragraphs if p.text.strip())
            yield 0, 1, text
            return

        # Group by headings — each section becomes one page (like Unstructured chunk_by_title)
        sections: list = []
        current: list = []
        for para in doc.paragraphs:
            if not para.text.strip():
                continue
            if para.style.name.startswith("Heading"):
                if current:
                    sections.append("\n".join(current))
                current = [para.text]
            else:
                current.append(para.text)
        if current:
            sections.append("\n".join(current))
        total = len(sections) or 1
        for i, section_text in enumerate(sections):
            yield i, total, section_text

    def _documents_extract_text_pages(self, local_path: str, split_by_page: bool):
        """Extract text from TXT / MD files, splitting every N lines."""
        with open(local_path, encoding="utf-8", errors="replace") as fh:
            all_lines = fh.readlines()
        if not split_by_page:
            yield 0, 1, "".join(all_lines).strip()
            return
        n = self._DOCS_TEXT_LINES_PER_PAGE
        chunks = [all_lines[i : i + n] for i in range(0, max(len(all_lines), 1), n)]
        total = len(chunks)
        for i, chunk in enumerate(chunks):
            yield i, total, "".join(chunk).strip()

    def _documents_text_mode(
        self,
        path: str,
        schema: Optional[Dict[str, Any]],
        model: str,
        user_prompt: str,
        split_by_page: bool = True,
    ) -> DataFrame:
        """Client-side extraction → in-memory DataFrame → AI_COMPLETE.

        Format routing (mirrors Unstructured's per-type partitioners):
          PDF   → pdfminer  (requires ``pdfminer.six``)
          DOCX  → python-docx, split by headings  (requires ``python-docx``)
          TXT / MD → direct read, split every 100 lines

        This mode is *eager* — files are downloaded locally and processed before
        a Snowpark DataFrame is created from the results.
        """
        import tempfile

        rows = []
        with tempfile.TemporaryDirectory() as tmpdir:
            # Download all supported file types in one GET call per extension group.
            # pdfminer.six needed for PDF; python-docx for DOCX; built-in for TXT/MD.
            get_results = self._session.file.get(
                path,
                tmpdir,
                pattern=r".*\.(pdf|docx|doc|txt|text|md)$",
            )
            for gr in get_results:
                local_path = os.path.join(tmpdir, gr.file)
                ext = os.path.splitext(gr.file)[1].lower()
                source_file = (
                    f"{path.rstrip('/')}/{gr.file}"
                    if not path.endswith(gr.file)
                    else path
                )
                try:
                    if ext == ".pdf":
                        pages = list(self._documents_extract_pdf_pages(local_path))
                    elif ext in (".docx", ".doc"):
                        pages = list(
                            self._documents_extract_docx_pages(
                                local_path, split_by_page
                            )
                        )
                    elif ext in (".txt", ".text", ".md"):
                        pages = list(
                            self._documents_extract_text_pages(
                                local_path, split_by_page
                            )
                        )
                    else:
                        continue
                except Exception:
                    continue
                for page_idx, total_pages, page_text in pages:
                    rows.append((source_file, page_idx, total_pages, page_text))

        if not rows:
            empty_schema = StructType(
                [
                    StructField("SOURCE_FILE", StringType()),
                    StructField("PAGE_INDEX", StringType()),
                    StructField("TOTAL_PAGES", StringType()),
                    StructField("PAGE_TEXT", StringType()),
                ]
            )
            return self._session.create_dataframe([], schema=empty_schema)

        pages_df = self._session.create_dataframe(
            rows,
            schema=["SOURCE_FILE", "PAGE_INDEX", "TOTAL_PAGES", "PAGE_TEXT"],
        ).cache_result()

        if not split_by_page:
            # Aggregate rows to one-row-per-doc before returning / extracting.
            from snowflake.snowpark.functions import max as sf_max, listagg

            doc_df = pages_df.group_by("SOURCE_FILE").agg(
                sf_max("TOTAL_PAGES").alias("TOTAL_PAGES"),
                listagg(col("PAGE_TEXT"), "\n\n---\n\n")
                .within_group(col("PAGE_INDEX").asc())
                .alias("DOC_TEXT"),
            )
            if schema is None:
                return doc_df

            extraction_prompt = self._documents_build_prompt(
                schema, user_prompt, split_by_page=False
            )
            response_format = self._documents_build_response_format(
                schema, split_by_page=False
            )
            extracted_df = doc_df.with_column(
                "_EXTRACTED_JSON",
                ai_complete(
                    model,
                    concat(lit(extraction_prompt), col("DOC_TEXT")),
                    response_format=response_format,
                ),
            )
            schema_cols = self._documents_schema_columns(schema)
            return extracted_df.select(
                "SOURCE_FILE", "TOTAL_PAGES", "DOC_TEXT", *schema_cols
            )

        if schema is None:
            return pages_df

        extraction_prompt = self._documents_build_prompt(
            schema, user_prompt, split_by_page=True
        )
        response_format = self._documents_build_response_format(
            schema, split_by_page=True
        )
        extracted_df = pages_df.with_column(
            "_EXTRACTED_JSON",
            ai_complete(
                model,
                concat(lit(extraction_prompt), col("PAGE_TEXT")),
                response_format=response_format,
            ),
        )
        schema_cols = self._documents_schema_columns(schema)
        return extracted_df.select(
            "SOURCE_FILE",
            "PAGE_INDEX",
            "TOTAL_PAGES",
            "PAGE_TEXT",
            *schema_cols,
        )
