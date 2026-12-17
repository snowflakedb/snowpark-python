#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import datetime
import decimal
from collections import defaultdict
from functools import cached_property
from typing import Optional, Union, List, Callable, Dict
import logging
import pytz
from dateutil import parser

from snowflake.snowpark._internal.data_source.dbms_dialects import BaseDialect
from snowflake.snowpark._internal.data_source.drivers import BaseDriver
from snowflake.snowpark._internal.data_source.utils import (
    detect_dbms,
    DBMS_MAP,
    DRIVER_MAP,
)

from snowflake.snowpark._internal.data_source.datasource_reader import DataSourceReader
from snowflake.snowpark._internal.type_utils import type_string_to_type_object
from snowflake.snowpark._internal.data_source.datasource_typing import Connection
from snowflake.snowpark._internal.utils import generate_random_alphanumeric
from snowflake.snowpark.exceptions import SnowparkDataframeReaderException
from snowflake.snowpark.types import (
    StructType,
    _NumericType,
    DateType,
    DataType,
    TimestampType,
    TimestampTimeZone,
)
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import snowflake.snowpark

logger = logging.getLogger(__name__)


class DataSourcePartitioner:
    def __init__(
        self,
        create_connection: Callable[..., "Connection"],
        table_or_query: str,
        is_query: bool,
        column: Optional[str] = None,
        lower_bound: Optional[Union[str, int]] = None,
        upper_bound: Optional[Union[str, int]] = None,
        num_partitions: Optional[int] = None,
        query_timeout: Optional[int] = 0,
        fetch_size: Optional[int] = 0,
        custom_schema: Optional[Union[str, StructType]] = None,
        predicates: Optional[List[str]] = None,
        session_init_statement: Optional[List[str]] = None,
        fetch_merge_count: Optional[int] = 1,
        connection_parameters: Optional[dict] = None,
    ) -> None:
        self.create_connection = create_connection
        self.table_or_query = table_or_query
        self.is_query = is_query
        self.column = column
        self.lower_bound = lower_bound
        self.upper_bound = upper_bound
        self.num_partitions = num_partitions
        self.query_timeout = query_timeout
        self.fetch_size = fetch_size
        self.custom_schema = custom_schema
        self.predicates = predicates
        self.session_init_statement = session_init_statement
        self.fetch_merge_count = fetch_merge_count
        self.connection_parameters = connection_parameters
        conn = (
            create_connection(**connection_parameters)
            if connection_parameters
            else create_connection()
        )
        dbms_type, driver_type = detect_dbms(conn)
        self.driver_type = driver_type
        self.dbms_type = dbms_type
        self.dialect_class = DBMS_MAP.get(dbms_type, BaseDialect)
        self.driver_class = DRIVER_MAP.get(driver_type, BaseDriver)
        self.dialect = self.dialect_class()
        self.driver = self.driver_class(
            create_connection, dbms_type, connection_parameters
        )

        self._query_input_alias = (
            f"SNOWPARK_DBAPI_QUERY_INPUT_ALIAS_{generate_random_alphanumeric(5).upper()}"
            if is_query
            else None
        )

    def reader(self) -> DataSourceReader:
        return DataSourceReader(
            self.driver_class,
            self.create_connection,
            self.schema,
            self.dbms_type,
            self.fetch_size,
            self.query_timeout,
            self.session_init_statement,
            self.fetch_merge_count,
            self.connection_parameters,
        )

    @cached_property
    def schema(self) -> StructType:
        auto_infer_successful = True

        # we infer schema in all condition and combine it with custom schema to match the behavior of pyspark
        # however, we used to support ingestion with only custom schema(no auto infer underlying), the try-except is
        # meant to maintain this behavior and use custom schema only when auto infer fails (such as access an unknon
        # DBMS).
        try:
            auto_infer_schema = (
                self.driver.infer_schema_from_description_with_error_control(
                    self.table_or_query, self.is_query, self._query_input_alias
                )
            )
        except (NotImplementedError, SnowparkDataframeReaderException):
            if self.custom_schema is None:
                raise
            auto_infer_successful = False
        except Exception:
            raise
        # scenario that access an unknown DBMS while custom_schema is not specified is handled above,
        # it is safe to return auto_infer_schema here
        if self.custom_schema is None:
            return auto_infer_schema
        else:
            custom_schema = DataSourcePartitioner.formatting_custom_schema(
                self.custom_schema
            )

            if not auto_infer_successful:
                return custom_schema

            # generate final schema with auto infer schema and custom schema
            custom_schema_name_to_field = defaultdict()
            for field in custom_schema.fields:
                if field.name.lower() in custom_schema_name_to_field:
                    raise ValueError(
                        f"Invalid schema: {self.custom_schema}. "
                        f"Schema contains duplicate column: {field.name.lower()}. "
                        "Please choose another name or rename the existing column "
                    )
                custom_schema_name_to_field[field.name.lower()] = field
            final_fields = []
            for field in auto_infer_schema.fields:
                final_fields.append(
                    custom_schema_name_to_field.get(field.name.lower(), field)
                )

            return StructType(final_fields)

    @cached_property
    def partitions(self) -> List[str]:
        select_query = self.dialect.generate_select_query(
            self.table_or_query,
            self.schema,
            self.driver.raw_schema,
            self.is_query,
            self._query_input_alias,
        )
        logger.debug(f"Generated select query: {select_query}")

        return DataSourcePartitioner.generate_partitions(
            select_query,
            self.schema,
            self.predicates,
            self.column,
            self.lower_bound,
            self.upper_bound,
            self.num_partitions,
        )

    def _udtf_ingestion(
        self,
        session: "snowflake.snowpark.Session",
        schema: StructType,
        partition_table: str,
        external_access_integrations: str,
        fetch_size: int = 1000,
        imports: Optional[List[str]] = None,
        packages: Optional[List[str]] = None,
        artifact_repository: Optional[str] = None,
        session_init_statement: Optional[List[str]] = None,
        query_timeout: Optional[int] = 0,
        statement_params: Optional[Dict[str, str]] = None,
        _emit_ast: bool = True,
    ) -> "snowflake.snowpark.DataFrame":
        return self.driver.udtf_ingestion(
            session,
            schema,
            partition_table,
            external_access_integrations,
            fetch_size,
            imports,
            packages,
            artifact_repository,
            session_init_statement,
            query_timeout,
            statement_params,
            _emit_ast,
        )

    @staticmethod
    def generate_partitions(
        select_query: str,
        schema: StructType,
        predicates: Optional[List[str]] = None,
        column: Optional[str] = None,
        lower_bound: Optional[Union[str, int]] = None,
        upper_bound: Optional[Union[str, int]] = None,
        num_partitions: Optional[int] = None,
        allow_timestamp_column: bool = False,
        bound_literal: Optional[Callable[[datetime.datetime], str]] = None,
        column_sql: Optional[str] = None,
    ):
        """Generate the partition queries.

        ``allow_timestamp_column`` also accepts a timestamp partition column, and
        ``bound_literal`` renders a date or timestamp bound as a SQL literal for the
        source database; by default the bound is a quoted string. ``column_sql``
        optionally supplies the dialect-quoted source identifier after schema lookup.
        """
        if column is None:
            if (
                lower_bound is not None
                or upper_bound is not None
                or num_partitions is not None
            ):
                raise ValueError(
                    "when column is not specified, lower_bound, upper_bound, num_partitions are expected to be None"
                )
            if predicates is None:
                partitioned_queries = [select_query]
            else:
                partitioned_queries = (
                    DataSourcePartitioner.generate_partition_with_predicates(
                        select_query, predicates
                    )
                )
        else:
            if lower_bound is None or upper_bound is None or num_partitions is None:
                raise ValueError(
                    "when column is specified, lower_bound, upper_bound, num_partitions must be specified"
                )

            column_type = None
            for field in schema.fields:
                col = (
                    column if column[0] == '"' and column[-1] == '"' else column.upper()
                )
                if field.name == col:
                    column_type = field.datatype
                    break
            if column_type is None:
                raise ValueError(f"Specified column {column} does not exist")

            supported_types = (
                (_NumericType, DateType, TimestampType)
                if allow_timestamp_column
                else (_NumericType, DateType)
            )
            if not isinstance(column_type, supported_types):
                raise ValueError(
                    f"unsupported type {column_type}, column must be a numeric type like int and float, or date type"
                    + (" or timestamp type" if allow_timestamp_column else "")
                )
            partitioned_queries = (
                DataSourcePartitioner.generate_partition_with_column_name(
                    select_query,
                    column_type,
                    column_sql if column_sql is not None else column,
                    lower_bound,
                    upper_bound,
                    num_partitions,
                    bound_literal,
                )
            )
        return partitioned_queries

    @staticmethod
    def generate_partition_with_column_name(
        select_query: str,
        column_type: DataType,
        column: str,
        lower_bound: Optional[Union[str, int]] = None,
        upper_bound: Optional[Union[str, int]] = None,
        num_partitions: Optional[int] = None,
        bound_literal: Optional[Callable[[datetime.datetime], str]] = None,
    ) -> List[str]:
        def to_literal(value: int) -> str:
            external_value = to_external_value(value, column_type)
            if bound_literal is not None and not isinstance(column_type, _NumericType):
                if isinstance(column_type, DateType):
                    external_value = external_value.replace(tzinfo=None)
                return bound_literal(external_value)
            return f"'{external_value}'"

        processed_lower_bound = to_internal_value(lower_bound, column_type)
        processed_upper_bound = to_internal_value(upper_bound, column_type)
        if processed_lower_bound > processed_upper_bound:
            raise ValueError("lower_bound cannot be greater than upper_bound")

        if processed_upper_bound - processed_lower_bound <= 1 or num_partitions <= 1:
            return [select_query]

        if (processed_upper_bound - processed_lower_bound) >= num_partitions or (
            processed_upper_bound - processed_lower_bound
        ) < 0:
            actual_num_partitions = num_partitions
        else:
            actual_num_partitions = processed_upper_bound - processed_lower_bound
            logger.warning(
                "The number of partitions is reduced because the specified number of partitions is less than the difference between upper bound and lower bound."
            )

        # decide stride length
        # Timestamp bounds use microseconds, requiring more than the default
        # decimal context's 28 digits when retaining 18 fractional stride digits.
        with decimal.localcontext() as context:
            context.prec = max(context.prec, 50)
            upper_stride = (
                processed_upper_bound / decimal.Decimal(actual_num_partitions)
            ).quantize(decimal.Decimal("1e-18"), rounding=decimal.ROUND_HALF_EVEN)
            lower_stride = (
                processed_lower_bound / decimal.Decimal(actual_num_partitions)
            ).quantize(decimal.Decimal("1e-18"), rounding=decimal.ROUND_HALF_EVEN)
        precise_stride = upper_stride - lower_stride
        stride = int(precise_stride)

        lost_num_of_strides = (
            (precise_stride - decimal.Decimal(stride))
            * decimal.Decimal(actual_num_partitions)
            / decimal.Decimal(stride)
        )
        lower_bound_with_stride_alignment = processed_lower_bound + int(
            (lost_num_of_strides / 2 * decimal.Decimal(stride)).quantize(
                decimal.Decimal("1"), rounding=decimal.ROUND_HALF_UP
            )
        )

        current_value = lower_bound_with_stride_alignment

        partition_queries = []
        for i in range(actual_num_partitions):
            l_bound = f"{column} >= {to_literal(current_value)}" if i != 0 else ""
            current_value += stride
            u_bound = (
                f"{column} < {to_literal(current_value)}"
                if i != actual_num_partitions - 1
                else ""
            )

            if u_bound == "":
                where_clause = l_bound
            elif l_bound == "":
                where_clause = f"{u_bound} OR {column} is null"
            else:
                where_clause = f"{l_bound} AND {u_bound}"

            partition_queries.append(select_query + f" WHERE {where_clause}")

        return partition_queries

    @staticmethod
    def generate_partition_with_predicates(
        select_query: str, predicates: List[str]
    ) -> List[str]:
        return [select_query + f" WHERE {predicate}" for predicate in predicates]

    @staticmethod
    def formatting_custom_schema(custom_schema: Union[str, StructType]) -> StructType:
        if isinstance(custom_schema, str):
            schema = type_string_to_type_object(custom_schema)
            if not isinstance(schema, StructType):
                raise ValueError(
                    f"Invalid schema string: {custom_schema}. "
                    f"You should provide a valid schema string representing a struct type."
                    'For example: "id INTEGER, int_col INTEGER, text_col STRING".'
                )
        elif isinstance(custom_schema, StructType):
            schema = custom_schema
        else:
            raise ValueError(
                f"Invalid schema type: {type(custom_schema)}."
                'The schema should be either a valid schema string, for example: "id INTEGER, int_col INTEGER, text_col STRING".'
                'or a valid StructType, for example: StructType([StructField("ID", IntegerType(), False)])'
            )
        return schema


def to_internal_value(value: Union[int, str, float], column_type: DataType):
    if isinstance(column_type, _NumericType):
        return int(value)
    elif isinstance(column_type, TimestampType):
        dt = parser.parse(value)
        aware = column_type.tz in (TimestampTimeZone.TZ, TimestampTimeZone.LTZ)
        if aware != (dt.utcoffset() is not None):
            raise ValueError(
                "Timestamp partition bounds must include an offset for TZ/LTZ "
                "columns and must not include an offset for NTZ columns."
            )
        epoch = datetime.datetime(
            1970, 1, 1, tzinfo=datetime.timezone.utc if aware else None
        )
        delta = dt - epoch
        return (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds
    else:
        # TODO: SNOW-1909315: support timezone
        dt = parser.parse(value)
        return int(dt.replace(tzinfo=pytz.UTC).timestamp())


def to_external_value(value: Union[int, str, float], column_type: DataType):
    if isinstance(column_type, _NumericType):
        return value
    elif isinstance(column_type, TimestampType):
        aware = column_type.tz in (TimestampTimeZone.TZ, TimestampTimeZone.LTZ)
        epoch = datetime.datetime(
            1970, 1, 1, tzinfo=datetime.timezone.utc if aware else None
        )
        return epoch + datetime.timedelta(microseconds=value)
    else:
        # TODO: SNOW-1909315: support timezone
        return datetime.datetime.fromtimestamp(value, tz=pytz.UTC)
