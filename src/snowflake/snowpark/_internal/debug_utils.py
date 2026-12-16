#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

from functools import cached_property
import os
import sys
import textwrap
import tokenize
from typing import Dict, List, Optional, Set, Tuple, Union
import itertools
import re
from typing import TYPE_CHECKING
import snowflake.connector
import snowflake.snowpark
from snowflake.snowpark._internal.df_trace import SrcPosition, TraceNode
from ast import literal_eval

if TYPE_CHECKING:
    from snowflake.snowpark._internal.analyzer.select_statement import SelectStatement
    from snowflake.snowpark._internal.analyzer.snowflake_plan import (
        PlanQueryType,
        Query,
        SnowflakePlan,
    )
    from snowflake.snowpark._internal.analyzer.select_statement import Selectable

UNKNOWN_FILE = "__UNKNOWN_FILE__"
SNOWPARK_PYTHON_DATAFRAME_TRANSFORM_TRACE_LENGTH = (
    "SNOWPARK_PYTHON_DATAFRAME_TRANSFORM_TRACE_LENGTH"
)


class DataFrameTraceNode:
    """A node representing a dataframe operation in the DAG that represents the lineage of a DataFrame."""

    def __init__(self, trace_node: TraceNode) -> None:
        self.trace_node = trace_node

    @cached_property
    def children(self) -> List[TraceNode]:
        """Returns the trace nodes of the dataframes this node was built from."""
        return self.trace_node.parents

    def get_src(self) -> Optional[SrcPosition]:
        """The source position of the user code that created the DataFrame."""
        return self.trace_node.src

    def _read_file(
        self, filename, start_line, end_line, start_column, end_column
    ) -> str:
        """Read the relevant code snippets of where the DataFrame was created. The filename given here
        must have read permissions for the executing user."""
        with open(filename) as f:
            code_lines = []
            if sys.version_info >= (3, 11):
                # Skip to start_line and read only the required lines
                lines = itertools.islice(f, start_line - 1, end_line)
                code_lines = list(lines)
                if start_line == end_line:
                    code_lines[0] = code_lines[0][start_column:end_column]
                else:
                    code_lines[0] = code_lines[0][start_column:]
                    code_lines[-1] = code_lines[-1][:end_column]
            else:
                # For python 3.10, we do not extract the end line from the source code
                # so we just read the start line and return.
                for line in itertools.islice(f, start_line - 1, start_line):
                    code_lines.append(line)

            code_lines = [line.rstrip() for line in code_lines]
            return "\n".join(code_lines)

    @cached_property
    def source_id(self) -> str:
        """Unique identifier of the location of the DataFrame creation in the source code."""
        src = self.get_src()
        if src is None:  # pragma: no cover
            return ""

        return self.trace_node.source_id

    def get_source_snippet(self) -> str:
        """Read the source file and extract the snippet where the dataframe is created."""
        src = self.get_src()
        if src is None:  # pragma: no cover
            return "No source"

        filename = src.filename or UNKNOWN_FILE

        start_line = src.start_line
        end_line = src.end_line
        start_column = src.start_column
        end_column = src.end_column

        # Build the code identifier to find the operations where the DataFrame was created
        if sys.version_info >= (3, 11):
            code_identifier = (
                f"{filename}|{start_line}:{start_column}-{end_line}:{end_column}"
            )
        else:
            code_identifier = f"{filename}|{start_line}"

        if filename != UNKNOWN_FILE and os.access(filename, os.R_OK):
            # If the file is readable, read the code snippet
            code = self._read_file(
                filename, start_line, end_line, start_column, end_column
            )
            return f"{code_identifier}: {code}"
        return code_identifier  # pragma: no cover


def _get_df_transform_trace(
    root: TraceNode,
) -> List[DataFrameTraceNode]:
    """Helper function to get the transform trace of the dataframe involved in the exception.
    It gathers the lineage in the following way:

    1. Start by creating a DataFrameTraceNode for the given trace node.
    2. We use BFS to traverse the lineage using the node created in 1. as the first layer.
    3. During each iteration, we check if the node's source_id has been visited. If not,
        we add it to the visited set and append its source format to the trace. This step
        is needed to avoid source_id added multiple times in lineage due to loops.
    4. We then explore the next layer by adding the parents of the current node to the
        next layer. We check if the parent has been visited and if not, we add it to the
        visited set and append the DataFrameTraceNode for it to the next layer.
    5. We repeat this process until there are no more nodes to explore.

    Args:
        root: The trace node of the dataframe involved in the exception.

    Returns:
        A list of DataFrameTraceNode objects representing the transform trace of the dataframe.
    """
    visited_nodes = {id(root)}
    visited_source_id = set()

    curr = [DataFrameTraceNode(root)]
    lineage = []

    while curr:
        next: List[DataFrameTraceNode] = []
        for node in curr:
            # tracing updates
            source_id = node.source_id
            if source_id not in visited_source_id:
                visited_source_id.add(source_id)
                lineage.append(node)

            # explore next layer
            for child in node.children:
                if id(child) in visited_nodes:
                    continue
                visited_nodes.add(id(child))
                next.append(DataFrameTraceNode(child))

        curr = next

    return lineage


def get_df_transform_trace_message(root: TraceNode) -> str:
    """Get the transform trace message for the dataframe involved in the exception.

    Args:
        root: The trace node of the dataframe involved in the exception.

    Returns:
        A string representing the transform trace message, empty if the dataframe is not found.
    """
    df_transform_trace_nodes = _get_df_transform_trace(root)
    if len(df_transform_trace_nodes) == 0:  # pragma: no cover
        return ""

    df_transform_trace_length = len(df_transform_trace_nodes)
    show_trace_length = int(
        os.environ.get(SNOWPARK_PYTHON_DATAFRAME_TRANSFORM_TRACE_LENGTH, 5)
    )

    debug_info_lines = [
        f"Trace of the most recent dataframe operations associated with the error (total {df_transform_trace_length}):\n",
    ]
    for node in df_transform_trace_nodes[:show_trace_length]:
        debug_info_lines.append(node.get_source_snippet())
    if df_transform_trace_length > show_trace_length:
        debug_info_lines.append(
            f"... and {df_transform_trace_length - show_trace_length} more.\nYou can increase "
            f"the lineage length by setting {SNOWPARK_PYTHON_DATAFRAME_TRANSFORM_TRACE_LENGTH} "
            "environment variable."
        )
    return "\n".join(debug_info_lines)


def _format_source_location(
    src: Optional[SrcPosition], *, traceback_style: bool = False
) -> str:
    """Helper function to format source location information."""
    if src is None:
        return ""

    # if we cannot find the file, we use a placeholder
    filename = src.filename or "UNKNOWN_FILE"
    lines_info = f"line {src.start_line}"
    if src.end_line > src.start_line:
        lines_info = f"lines {src.start_line}-{src.end_line}"
    if traceback_style:
        return f'  File "{filename}", {lines_info}'
    return f"{filename}: {lines_info}"


def _format_sql_error_sources(source_locations: List[SrcPosition]) -> str:
    """Render related source locations, keeping them even if excerpts cannot be read."""
    entries = []
    seen = set()
    for src in source_locations:
        location = _format_source_location(src, traceback_style=True)
        if location in seen:
            continue
        seen.add(location)
        entries.append(location + "\n")
        if not src.filename or src.start_line < 1:
            continue
        try:
            # Python source may declare an encoding. Read whole lines, not the
            # byte-based expression columns, and preserve their relative indentation.
            with tokenize.open(src.filename) as source_file:
                snippet = "".join(
                    itertools.islice(
                        source_file,
                        src.start_line - 1,
                        max(src.start_line, src.end_line),
                    )
                )
            snippet = textwrap.dedent(snippet).rstrip("\r\n")
            if snippet:
                entries.append(textwrap.indent(snippet, "    ") + "\n")
        except (OSError, SyntaxError, LookupError, ValueError):
            # Source retrieval is best effort and must not hide the SQL error.
            pass
    return (
        "\nDataFrame operation that produced the failing SQL:\n" + "".join(entries)
        if entries
        else ""
    )


def _get_own_trace_nodes(
    plan: "SnowflakePlan",
    strict: bool = False,
    trace_nodes: Optional[List[TraceNode]] = None,
) -> List[TraceNode]:
    """
    Return the trace nodes of the DataFrame operations that produced this plan's
    own SQL text, leaving out the ones it inherited from the subqueries it wraps.

    A plan copies the trace nodes of its child plans when it wraps them, so its
    list also holds every upstream operation. The SQL lines of those child plans
    are mapped to the child plans themselves, so their nodes are dropped here.
    The nodes of a ``SelectSQL`` child are not inherited but copied down from the
    plan (``SnowflakePlan.add_df_trace_node``), so they are kept.
    If nothing is left (e.g. the plan only re-wraps its child), the full list is
    returned, or an empty list if ``strict`` is set.
    """
    from snowflake.snowpark._internal.analyzer.select_statement import SelectSQL

    if trace_nodes is None:
        trace_nodes = plan.df_trace_nodes or []
    inherited_ids = set()
    for child in plan.children_plan_nodes:
        if isinstance(child, SelectSQL):
            continue
        for node in getattr(child, "df_trace_nodes", None) or []:
            inherited_ids.add(id(node))
    own_nodes = [node for node in trace_nodes if id(node) not in inherited_ids]
    return own_nodes if strict else own_nodes or trace_nodes


def _extract_source_locations_from_plan(
    plan: "SnowflakePlan",
    own_only: bool = False,
    trace_nodes: Optional[List[TraceNode]] = None,
) -> List[SrcPosition]:
    """
    Extract source locations from the trace nodes of a SnowflakePlan.

    Args:
        plan: The SnowflakePlan object to extract source locations from
        own_only: Only use the trace nodes of the operations that produced the plan's
            own SQL text (see ``_get_own_trace_nodes``).
        trace_nodes: Effective trace nodes from a line lookup, if different from the plan's.

    Returns:
        List of source positions, unique by filename and displayed line range.
    """
    source_locations = []
    found_locations = set()

    if trace_nodes is None:
        trace_nodes = plan.df_trace_nodes or []
    if own_only:
        trace_nodes = _get_own_trace_nodes(plan, trace_nodes=trace_nodes)
    for trace_node in trace_nodes:
        location = _format_source_location(trace_node.src)
        if trace_node.src is not None and location not in found_locations:
            found_locations.add(location)
            source_locations.append(trace_node.src)

    return source_locations


_PLACEHOLDER = re.compile(
    r'(?:"[^"]*"\.){0,2}temp_name_placeholder_[A-Za-z0-9]+|query_id_place_holder_[A-Za-z0-9]+'
)


def snapshot_async_plan(
    top_plan: "SnowflakePlan",
    execution_queries: Dict["PlanQueryType", List["Query"]],
) -> "SnowflakePlan":
    """Keep diagnostic plan metadata for one submission, without recompiling it.

    Plan copy hooks rebuild SQL and its intervals. Copy their stored state instead,
    preserving UUIDs, cached SQL, and clause provenance. Session/expressions/data
    remain shared; the plan graph, queries, and diagnostic containers do not.
    """
    from snowflake.snowpark._internal.analyzer.snowflake_plan import (
        CteSegment,
        Query,
        QueryLineInterval,
        SnowflakePlan,
    )
    from snowflake.snowpark._internal.analyzer.snowflake_plan_node import LogicalPlan

    from snowflake.snowpark import context

    trace_flags = (
        context._enable_trace_sql_errors_to_dataframe,
        context._enable_dataframe_trace_on_error,
    )
    memo = {}
    states = {}
    tuples = {}
    pending = [top_plan, execution_queries]
    plan_types = (LogicalPlan, Query, QueryLineInterval, CteSegment)
    shared_fields = ("rows", "data", "params")

    # Allocate shells before filling them. Work is bounded by the stored graph,
    # not the Python call stack, and shared nodes/cycles retain their identity.
    while pending:
        value = pending.pop()
        identity = id(value)
        if identity in memo or identity in tuples:
            continue
        if isinstance(value, plan_types):
            result = object.__new__(type(value))
            state = {
                key: item
                for key, item in value.__dict__.items()
                if key != "_last_execution_queries"
            }
            result.__dict__ = state.copy()
            if isinstance(result, SnowflakePlan):
                result._last_execution_queries = None
            state = {
                key: item for key, item in state.items() if key not in shared_fields
            }
        elif isinstance(value, list):
            result, state = [], list(value)
        elif isinstance(value, dict):
            result = value.copy()
            # Use stored values, not subclass views/update hooks: alias maps
            # expose strings but store (alias, inherited) pairs.
            state = dict(dict.items(value))
        elif isinstance(value, tuple):
            tuples[identity] = value
            pending.extend(value)
            continue
        else:
            continue
        memo[identity] = result
        states[identity] = state
        pending.extend(state.values() if isinstance(state, dict) else state)

    # Tuples can reference mutable shells before those shells are populated.
    # Resolve tuple-only dependencies iteratively, including shared tuples.
    pending_tuples: List[Tuple[Tuple[object, ...], bool]] = [
        (value, False) for value in tuples.values()
    ]
    while pending_tuples:
        value, ready = pending_tuples.pop()
        if id(value) in memo:
            continue
        if ready:
            memo[id(value)] = tuple(memo.get(id(item), item) for item in value)
        else:
            pending_tuples.append((value, True))
            pending_tuples.extend(
                (item, False)
                for item in value
                if isinstance(item, tuple) and id(item) not in memo
            )

    for identity, state in states.items():
        result = memo[identity]
        if isinstance(result, list):
            result.extend(memo.get(id(item), item) for item in state)
        else:
            target = result.__dict__ if isinstance(result, plan_types) else result
            for key, item in state.items():
                dict.__setitem__(target, key, memo.get(id(item), item))

    result = memo[id(top_plan)]
    result._last_execution_queries = memo[id(execution_queries)]
    result._async_trace_flags = trace_flags
    return result


def _same_query(executed: str, sql: str) -> bool:
    """Whether ``executed`` is ``sql`` as it was sent: stripped, and with the names of the temp
    objects and the ids of the queries it depends on (e.g. ``RESULT_SCAN`` of a ``SHOW`` query) in
    place of their placeholders."""
    sql = sql.strip()
    if executed == sql:
        return True
    parts = _PLACEHOLDER.split(sql)
    if len(parts) == 1:
        return False
    pattern = r"[0-9A-Za-z_$.\"-]+".join(re.escape(part) for part in parts)
    return re.fullmatch(pattern, executed) is not None


def _original_query_offset(executed: str, sql: str, offset: int) -> Optional[int]:
    """Map a submitted offset back through placeholder expansion in stripped SQL.

    Only unchanged text and replacement boundaries have exact source coordinates.
    A position inside a replacement cannot be mapped character-for-character.
    """
    sql = sql.strip()
    if executed == sql:
        return offset
    placeholders = list(_PLACEHOLDER.finditer(sql))
    if not placeholders:
        return None
    pattern = r'([0-9A-Za-z_$."-]+)'.join(
        re.escape(part) for part in _PLACEHOLDER.split(sql)
    )
    match = re.fullmatch(pattern, executed)
    if match is None:
        return None
    adjustment = 0
    for index, placeholder in enumerate(placeholders, 1):
        start, end = match.span(index)
        if offset <= start:
            break
        if offset < end:
            return None
        adjustment += placeholder.end() - placeholder.start() - (end - start)
    return offset + adjustment


def _resolve_error_line(
    top_plan: "SnowflakePlan",
    sql_line_number: int,
    position: int,
    executed_sql: Optional[str],
) -> Optional[
    Tuple[
        "SnowflakePlan",
        Optional[int],
        int,
        bool,
        Optional[List[TraceNode]],
        bool,
    ]
]:
    """Returns the plan whose line intervals describe the line of the executed sql that has the
    error, the line number and position relative to its sql, whether it was resolved
    against schema SQL, and its effective trace nodes, or None if the line cannot be
    mapped reliably. The line number is None when the returned plan is the one responsible for the line. The final
    boolean requires cached-only traversal of the matched execution segment, independent
    of later replacements of the shared execution cache.

    The line intervals of ``top_plan`` describe the sql it generated itself. When the executed sql
    is different, because the plan compiler rewrote it (a WITH clause for CTE optimization, or the
    query was split by large query breakdown), they must not be used: a line of the compiled sql
    is mapped through the part of the compiled query it is in instead. A query that runs before
    the last one (e.g. the statement of ``session.sql(<non-select>)``) is mapped through its own
    line intervals, and an error of a query whose parts are unknown is not mapped.
    """
    coordinate_sql = (
        executed_sql if executed_sql is not None else top_plan.queries[-1].sql
    )
    lines = coordinate_sql.strip().split("\n")
    if not 0 <= sql_line_number < len(lines) or not 0 <= position <= len(
        lines[sql_line_number]
    ):
        return None
    if executed_sql is None:
        return (
            top_plan,
            sql_line_number,
            position,
            False,
            top_plan.df_trace_nodes,
            False,
        )
    # The sql is stripped before it is sent.
    executed = executed_sql.strip()
    executed_offset = sum(len(line) + 1 for line in lines[:sql_line_number]) + position
    original_sql = top_plan.queries[-1].sql.strip()
    original_offset = _original_query_offset(executed, original_sql, executed_offset)
    if original_offset is not None:
        return (
            top_plan,
            original_sql.count("\n", 0, original_offset),
            original_offset - original_sql.rfind("\n", 0, original_offset) - 1,
            False,
            top_plan.df_trace_nodes,
            False,
        )
    if _same_query(executed, original_sql):
        # The error is inside substituted text, not an original SQL character.
        return None
    if top_plan.schema_query is not None and _same_query(
        executed, top_plan.schema_query
    ):
        from snowflake.snowpark._internal.analyzer.select_statement import Selectable

        # Schema builders can replace child queries with metadata values. Follow
        # only verbatim cached schema SQL, never execution coordinates or queries.
        plan, line_number = top_plan, sql_line_number
        while True:
            sql = plan.schema_query
            if sql is None or not 0 <= line_number < len(sql.split("\n")):
                return None
            interval = next(
                (
                    interval
                    for interval in plan._schema_query_line_intervals
                    if interval.start <= line_number <= interval.end
                ),
                None,
            )
            if interval is None:
                return None
            if interval.uuid == plan.uuid:
                return plan, None, position, True, plan.df_trace_nodes, False
            child = next(
                (
                    child
                    for child in plan.children_plan_nodes
                    if child.uuid == interval.uuid
                ),
                None,
            )
            if isinstance(child, Selectable):
                child = child._snowflake_plan
            if child is None or child.schema_query is None:
                return None
            if sql.split("\n")[
                interval.start : interval.end + 1
            ] != child.schema_query.split("\n"):
                return None
            plan, line_number = child, line_number - interval.start

    compiled = top_plan._last_execution_queries or {}
    compiled_query = None
    for queries in compiled.values():
        for query in queries:
            if _same_query(executed, query.sql):
                compiled_query = query
                break
        if compiled_query is not None:
            break
    if compiled_query is None:
        return None
    compiled_sql, segments = compiled_query.sql, compiled_query.cte_segments
    if not segments:
        # A query that runs before the last one, e.g. a pre-action: its line intervals are
        # owned by a node of the plan. Queries generated by large query breakdown have
        # segments, except a partition that references CTEs: its line intervals are
        # cleared by the query generator, so it is not mapped.
        from snowflake.snowpark._internal.analyzer.snowflake_plan import PlanQueryType
        from snowflake.snowpark._internal.utils import (
            get_plan_from_pre_query_line_number,
        )

        main_queries = compiled.get(PlanQueryType.QUERIES, [])
        if not any(query is compiled_query for query in main_queries[:-1]):
            return None
        owner = get_plan_from_pre_query_line_number(
            top_plan, compiled_query, sql_line_number
        )
        return (
            None
            if owner is None
            else (owner[0], None, position, False, owner[1], False)
        )

    original_offset = _original_query_offset(executed, compiled_sql, executed_offset)
    if original_offset is None:
        return None
    leading = len(compiled_sql) - len(compiled_sql.lstrip())
    offset = leading + original_offset
    for segment in segments:
        if segment.start <= offset < segment.end:
            local_line = compiled_sql.count("\n", segment.start, offset)
            line_start = compiled_sql.rfind("\n", segment.start, offset) + 1
            local_position = offset - max(segment.start, line_start)
            segment_sql = compiled_sql[segment.start : segment.end]
            leading_text = segment_sql[: len(segment_sql) - len(segment_sql.lstrip())]
            local_line -= leading_text.count("\n")
            if local_line == 0:
                local_position -= len(leading_text.rsplit("\n", 1)[-1])
            return (
                segment.plan,
                local_line,
                local_position,
                False,
                segment.plan.df_trace_nodes,
                segment.cached_only,
            )
    return None


_CLAUSE_TOKEN = re.compile(
    r"\s+|(?:--|//)[^\n]*(?:\n|$)|/\*.*?\*/|\$\$.*?\$\$|"
    r"'(?:''|\\.|[^'\\])*'|\"(?:\"\"|[^\"])*\"|"
    r"[A-Za-z_][A-Za-z_0-9$]*|[0-9]+(?:\.[0-9]+)?|[(),.\[\]+*/%<>=!|&^~?:$-]",
    re.DOTALL,
)


def _clause_tokens(sql: str) -> List[Tuple[str, int, int, int]]:
    """Lex cached SQL, keeping quoted text opaque and checking delimiter balance."""
    tokens = []
    stack = []
    offset = 0
    while offset < len(sql):
        match = _CLAUSE_TOKEN.match(sql, offset)
        if match is None:
            raise ValueError("Unrecognized SQL token")
        text = match.group()
        if (sql.startswith("/*", offset) and not text.startswith("/*")) or (
            sql.startswith("$$", offset) and not text.startswith("$$")
        ):
            raise ValueError("Unterminated SQL comment or literal")
        start, offset = offset, match.end()
        if text.isspace() or text.startswith(("--", "//")):
            continue
        if text.startswith("/*"):
            if "/*" in text[2:]:
                raise ValueError("Nested SQL comment")
            continue
        if text in (")", "]"):
            if not stack or stack.pop() != {")": "(", "]": "["}[text]:
                raise ValueError("Unbalanced SQL delimiters")
        depth = len(stack)
        if text in ("(", "["):
            stack.append(text)
        # Quoted identifiers and literals must never be interpreted as keywords.
        word = "" if text.startswith(("'", '"', "$$")) else text.upper()
        tokens.append((word, start, offset, depth))
    if stack:
        raise ValueError("Unbalanced SQL delimiters")
    return tokens


def _select_clause_spans(
    statement: "SelectStatement",
    sql: Optional[str] = None,
    *,
    schema_query: bool = False,
) -> Optional[Tuple[List[Tuple[int, int, TraceNode]], int, int]]:
    """Read clause provenance against cached SQL only; never re-analyze a failed query.

    This recognizes SELECT clause boundaries, not arbitrary SQL grammar. Unknown layouts,
    expanded projections, or inconsistent metadata fall back to the plan's operations.
    """
    from snowflake.snowpark._internal.analyzer.binary_expression import And
    from snowflake.snowpark._internal.analyzer.expression import Star
    from snowflake.snowpark._internal.analyzer.unary_expression import (
        Alias,
        UnresolvedAlias,
    )

    if sql is None:
        sql = getattr(statement, "_sql_query", None)
    if not isinstance(sql, str) or not sql:
        return None
    try:
        tokens = _clause_tokens(sql)
        if not tokens or tokens[0][0] != "SELECT":
            return None
        clauses: List[Tuple[str, int, int]] = [("SELECT", 0, 1)]
        names = ["SELECT", "FROM", "WHERE", "ORDER", "LIMIT", "OFFSET"]
        for index, (word, _, _, depth) in enumerate(tokens[1:], 1):
            if depth:
                continue
            if word in names:
                if names.index(word) <= names.index(clauses[-1][0]):
                    return None
                after = index + 1
                if word == "ORDER":
                    if tokens[after][0] != "BY":
                        return None
                    after += 1
                clauses.append((word, index, after))
            elif word in {
                "WITH",
                "GROUP",
                "HAVING",
                "QUALIFY",
                "UNION",
                "INTERSECT",
                "EXCEPT",
                "MINUS",
                "WINDOW",
                "FETCH",
                "TOP",
                "INTO",
            }:
                return None
        if len(clauses) < 2 or clauses[1][0] != "FROM":
            return None
        ranges = {}
        for index, (name, _, start) in enumerate(clauses):
            end = clauses[index + 1][1] if index + 1 < len(clauses) else len(tokens)
            if name == "SELECT" and tokens[start][0] == "DISTINCT":
                start += 1
            if start >= end:
                return None
            ranges[name] = (start, end)
            if name in ("LIMIT", "OFFSET") and (
                end != start + 1 or not tokens[start][0].isdigit()
            ):
                return None
        if schema_query:
            # SelectStatement.schema_query renders only the cached projection and
            # schema FROM, not the execution statement's WHERE or ORDER BY clauses.
            projection = getattr(statement, "_projection_in_str", None)
            cached_schema = getattr(statement, "_schema_query", None)
            if (
                not projection
                or not isinstance(cached_schema, str)
                or sql.strip() != cached_schema.strip()
                or not sql.lstrip().startswith(f"SELECT {projection} FROM (")
                or list(ranges) != ["SELECT", "FROM"]
            ):
                return None
        elif ("WHERE" in ranges) != (statement.where is not None) or (
            "ORDER" in ranges
        ) != bool(statement.order_by):
            return None

        spans = []

        def add(start, end, slot):
            if isinstance(slot, TraceNode):
                spans.append((tokens[start][1], tokens[end - 1][2], slot))

        def list_spans(name, expressions, provenance):
            if name not in ranges:
                return
            start, end = ranges[name]
            separators = [
                index
                for index in range(start, end)
                if tokens[index][0] == "," and tokens[index][3] == 0
            ]
            parts = list(
                zip([start] + [index + 1 for index in separators], separators + [end])
            )
            if any(left >= right for left, right in parts):
                raise ValueError("Empty SQL list item")
            if not expressions:
                # A statement with no explicit projection renders an implicit star.
                if name != "SELECT" or end != start + 1 or tokens[start][0] != "*":
                    raise ValueError("SQL list without expressions")
                return
            if len(parts) != len(expressions):
                raise ValueError("Expanded SQL list")
            for expression in expressions:
                while isinstance(expression, (Alias, UnresolvedAlias)):
                    expression = expression.child
                if isinstance(expression, Star):
                    raise ValueError("Expanded star")
            if provenance is None or provenance[0] is not expressions:
                return
            if len(provenance[1]) != len(parts):
                raise ValueError("Inconsistent SQL list provenance")
            for (left, right), slot in zip(parts, provenance[1]):
                # Raw SQL stars also have an unknown expansion. A multiply inside an
                # expression is not a wildcard; COUNT(*) is nested and remains atomic.
                if any(
                    tokens[index][0] == "*"
                    and tokens[index][3] == 0
                    and (index == left or tokens[index - 1][0] == ".")
                    for index in range(left, right)
                ):
                    raise ValueError("SQL wildcard")
                add(left, right, slot)

        list_spans("SELECT", statement.projection, statement._projection_nodes)
        list_spans("ORDER", statement.order_by, statement._order_by_nodes)
        provenance = statement._where_nodes
        if (
            provenance is not None
            and provenance[0] is statement.where
            and "WHERE" in ranges
        ):
            owners = {}
            for predicate, slot in provenance[1]:
                key = id(predicate)
                # Reusing a predicate in different filters does not identify its owner.
                owners[key] = slot if key not in owners or owners[key] is slot else None

            def where_spans(expression, start, end):
                if start >= end:
                    raise ValueError("Empty predicate")
                if id(expression) in owners:
                    add(start, end, owners[id(expression)])
                    return
                if not isinstance(expression, And):
                    raise ValueError("Unknown predicate provenance")
                depth = tokens[start][3]
                if (
                    tokens[start][0] != "("
                    or tokens[end - 1][0] != ")"
                    or tokens[end - 1][3] != depth
                ):
                    raise ValueError("Unknown conjunction layout")
                if any(
                    tokens[index][3] <= depth for index in range(start + 1, end - 1)
                ):
                    raise ValueError("Conjunction wrapper ends early")
                if any(
                    tokens[index][0] in {"OR", "BETWEEN", "CASE", "SELECT"}
                    and tokens[index][3] == depth + 1
                    for index in range(start + 1, end - 1)
                ):
                    raise ValueError("Not a generated conjunction")
                operators = [
                    index
                    for index in range(start + 1, end - 1)
                    if tokens[index][0] == "AND" and tokens[index][3] == depth + 1
                ]
                if len(operators) != 1:
                    raise ValueError("Ambiguous conjunction")
                operator = operators[0]
                where_spans(expression.left, start + 1, operator)
                where_spans(expression.right, operator + 1, end - 1)

            where_spans(statement.where, *ranges["WHERE"])
        from_start, from_end = ranges["FROM"]
        return spans, tokens[from_start - 1][2], tokens[from_end - 1][2]
    except (ValueError, TypeError, IndexError, AttributeError, RecursionError):
        # Diagnostic parsing must not replace the original compilation error.
        return None


def _get_clause_trace_node(
    plan: "SnowflakePlan",
    position: int,
    executed_line: str,
    line_number: Optional[int] = None,
    *,
    schema_query: bool = False,
) -> Optional[TraceNode]:
    """
    The trace node of the DataFrame operation that wrote the part of the SQL at the error, when
    the SQL simplifier flattened several operations into the SELECT statement of ``plan``.

    ``executed_line`` is the line of the executed SQL with the error, and ``position`` the
    position of the error in it. Returns None, so that all of the plan's own operations are
    reported, unless the line is exactly one line of the statement and the error position is
    in exactly one part written by a known operation.
    """
    from snowflake.snowpark._internal.analyzer.select_statement import SelectStatement

    statement = getattr(plan, "source_plan", None)
    if not isinstance(statement, SelectStatement):
        return None
    if not 0 <= position < len(executed_line):
        return None
    if schema_query:
        # The schema owner was resolved through schema intervals. Never compare
        # its error line with a cached execution layout, even if the text matches.
        schema_sql = plan.schema_query
        if not isinstance(schema_sql, str):
            return None
        candidates = [schema_sql.strip() if line_number is not None else schema_sql]
    else:
        # Tracing generates commented_sql, so only the plan SQL may be cached. A nested
        # statement can also have a cached single-line layout without the line breaks left
        # by UUID comment removal. Lex each available layout in its own coordinate system.
        candidates = [
            getattr(statement, "_commented_sql", None),
            getattr(statement, "_sql_query", None),
        ]
        # A compiled WITH query contains other statements; its coordinates are already
        # resolved by _resolve_error_line. Read the owning statement's cached layout instead.
        plan_sql = plan.queries[-1].sql
        if not plan_sql.lstrip().upper().startswith("WITH "):
            candidates.append(plan_sql)
        if plan_sql.lstrip().upper().startswith("WITH "):
            line_number = None
        if line_number is not None:
            # The caller verified this is the executed query: use its exact coordinates,
            # not text matching, which is ambiguous when inner and outer clauses repeat.
            candidates = [plan_sql.strip()]

    def line_offsets(sql: str) -> List[int]:
        offsets = []
        start = 0
        for index, line in enumerate(sql.split("\n")):
            if line_number is not None and index != line_number:
                start += len(line) + 1
                continue
            if line == executed_line:
                offsets.append(start + position)
            elif index == 0 and line.lstrip() == executed_line:
                offsets.append(start + position + len(line) - len(executed_line))
            start += len(line) + 1
        return offsets

    owner = None
    for sql in candidates:
        if not isinstance(sql, str) or not sql:
            continue
        offsets = line_offsets(sql)
        if not offsets:
            continue
        if len(offsets) != 1:
            return None
        clause_spans = _select_clause_spans(statement, sql, schema_query=schema_query)
        if not clause_spans:
            return None
        spans, from_start, from_end = clause_spans
        offset = offsets[0]
        if from_start <= offset < from_end:
            return None
        nodes = [node for start, end, node in spans if start <= offset < end]
        if len(nodes) != 1 or (owner is not None and owner is not nodes[0]):
            return None
        owner = nodes[0]
    return owner


def _cached_sql(plan: Union["SnowflakePlan", "Selectable"]) -> Optional[str]:
    """The cached SQL of a plan, without resolving it or generating SQL."""
    from snowflake.snowpark._internal.analyzer.select_statement import Selectable

    if isinstance(plan, Selectable):
        cached = plan._snowflake_plan or getattr(plan, "_sql_error_plan", None)
        if cached is None:
            return getattr(plan, "_sql_query", None)
        return cached.queries[-1].sql
    return plan.queries[-1].sql


def _get_cached_plan_from_line_number(
    plan: Union["SnowflakePlan", "Selectable"],
    line_number: int,
    position: Optional[int] = None,
) -> Optional[Tuple["SnowflakePlan", Optional[List[TraceNode]]]]:
    """Return the cached owner and effective trace nodes without mutating either.

    An LQB SetStatement can have cached SQL but no SnowflakePlan. Its operands
    already have cached SQL; validate their exact placement before descending.
    Missing or inconsistent metadata means no attribution, not a parent guess.
    Like get_plan_from_line_numbers, intervals with offsets are matched by the
    column, since an inline child shares its line with the parent's SQL.
    """
    from snowflake.snowpark._internal.analyzer.binary_plan_node import SetOperation
    from snowflake.snowpark._internal.analyzer.select_statement import (
        Selectable,
        SetStatement,
    )

    from snowflake.snowpark._internal.analyzer.snowflake_plan import SnowflakePlan
    from snowflake.snowpark._internal.analyzer.snowflake_plan_node import Limit
    from snowflake.snowpark._internal.analyzer.unary_plan_node import Sort

    trace_nodes = None
    while True:
        if plan.df_trace_nodes:
            trace_nodes = plan.df_trace_nodes
        if isinstance(plan, Selectable):
            cached: Optional["SnowflakePlan"] = plan._snowflake_plan or getattr(
                plan, "_sql_error_plan", None
            )
            if cached is not None:
                plan = cached
                if plan.df_trace_nodes:
                    trace_nodes = plan.df_trace_nodes
            elif isinstance(plan, SetStatement):
                sql = plan._sql_query
                if sql is None:
                    return None
                cursor = 0
                selected = None
                for index, operand in enumerate(plan.set_operands):
                    child = operand.selectable
                    child_sql = _cached_sql(child)
                    # The first operand's operator is not rendered: a nested set
                    # operation, e.g. union then except, has one on its first operand.
                    prefix = ((operand.operator or "") if index else "") + "(\n"
                    if child_sql is None or not sql.startswith(prefix, cursor):
                        return None
                    cursor += len(prefix)
                    if not sql.startswith(child_sql, cursor):
                        return None
                    start_line = sql.count("\n", 0, cursor)
                    end_line = start_line + child_sql.count("\n")
                    if start_line <= line_number <= end_line:
                        selected = child, line_number - start_line
                    cursor += len(child_sql)
                    if not sql.startswith("\n)", cursor):
                        return None
                    cursor += 2
                if cursor != len(sql) or selected is None:
                    return None
                plan, line_number = selected
                continue
            else:
                return None
        sql = plan.queries[-1].sql
        intervals = plan.queries[-1].query_line_intervals
        offset = None
        if (
            position is not None
            and intervals
            and all(interval.start_offset is not None for interval in intervals)
        ):
            lines = sql.split("\n")
            if not 0 <= line_number < len(lines) or not 0 <= position <= len(
                lines[line_number]
            ):
                return None
            offset = sum(len(line) + 1 for line in lines[:line_number]) + position
        interval = next(
            (
                interval
                for interval in intervals
                if (
                    interval.start <= line_number <= interval.end
                    if offset is None
                    else interval.start_offset is not None
                    and interval.end_offset is not None
                    and interval.start_offset <= offset < interval.end_offset
                )
            ),
            None,
        )
        # EOF is owned by the query, rather than a child ending there.
        if interval is None and offset != len(sql):
            return None
        source = plan.source_plan
        if isinstance(source, SetOperation):
            # These renderers do not emit child UUID intervals. A self-owned
            # interval cannot identify which operand caused the error.
            return None
        if (
            isinstance(source, Limit)
            and (
                source.is_limit_append
                or (
                    isinstance(source.child, SnowflakePlan)
                    and isinstance(source.child.source_plan, Sort)
                )
            )
        ) or (isinstance(source, Sort) and source.is_order_by_append):
            # Append renderers omit child markers, so even a self-owned interval
            # includes child SQL. Descend only through its exact cached prefix.
            children = plan.children_plan_nodes
            if len(children) != 1:
                return None
            child = children[0]
            child_sql = _cached_sql(child)
            if not child_sql or not plan.queries[-1].sql.startswith(child_sql):
                return None
            child_end_line = child_sql.count("\n")
            if line_number < child_end_line or (
                line_number == child_end_line
                and plan.queries[-1].sql[len(child_sql) :].startswith("\n")
            ):
                plan = child
                continue
            if line_number == child_end_line:
                # LIMIT may share the child's last line. Without column offsets
                # neither owner is proven, even when the prefix matches.
                return None
        if (
            interval is None
            or interval.uuid == plan.uuid
            or (isinstance(source, Selectable) and interval.uuid == source.uuid)
        ):
            return plan, trace_nodes
        child = next(
            (
                child
                for child in plan.children_plan_nodes
                if child.uuid == interval.uuid
            ),
            None,
        )
        if child is None:
            return None
        child_sql = _cached_sql(child)
        if child_sql is None:
            return None
        start, end = interval.start_offset, interval.end_offset
        if offset is None or start is None or end is None:
            # The child's intervals are valid only when its cached layout is verbatim.
            if sql.split("\n")[interval.start : interval.end + 1] != child_sql.split(
                "\n"
            ):
                return None
            plan, line_number = child, line_number - interval.start
            continue
        # An inline piece is valid only when it is verbatim at its child offset;
        # it may end with the separator whitespace after the child's SQL.
        piece = sql[start:end]
        verbatim = child_sql[interval.child_offset : interval.child_offset + len(piece)]
        child_offset = offset - start + interval.child_offset
        if (
            not piece.startswith(verbatim)
            or piece[len(verbatim) :].strip()
            or child_offset >= len(child_sql)
        ):
            return None
        plan = child
        line_number = child_sql.count("\n", 0, child_offset)
        position = child_offset - child_sql.rfind("\n", 0, child_offset) - 1


def get_python_source_from_sql_error(
    top_plan: "SnowflakePlan", error_msg: str, executed_sql: Optional[str] = None
) -> str:
    """
    Extract SQL error line number and map it back to Python source code. We use the
    helper function get_plan_from_line_numbers to get the plan from the line number
    found in the SQL compilation error message. We then extract the source lines
    and columns using the trace nodes associated with the plan. We return a message with
    the affected Python lines if found, otherwise an empty string.

    In the tested LF/CRLF-separated diagnostic entries and blocks, only the first
    coordinate diagnostic immediately following the leading compilation header is
    considered; invalid first entries do not recover to later entries or blocks.
    This is not a general first-header guarantee: the regex can backtrack past a
    malformed header to a later valid header on the same line. Matching SQL and
    in-bounds coordinates do not themselves establish caller versus SQL-UDF-body
    origin (SNOW-4672568). Generalized block selection remains unsupported until
    that origin can be established; this is not an origin validator.

    Args:
        plan: The top level SnowflakePlan object that contains the SQL compilation error.
        error_msg: The error message from the SQL compilation error.
        executed_sql: The sql that failed, if known. When it differs from the sql of the plan
            (the plan compiler rewrote it), the line is mapped through the compiled query.
            When the line is a line of the sql of a plan, only the operations that
            produced it are reported.

    Returns:
        Error message with the affected Python lines numbers if found, otherwise an empty string.
    """
    sql_compilation_error_regex = re.compile(
        r"""[^'"\r\n]*?SQL compilation error:[ \t]*(?:\r?\n[ \t]*)?"""
        r"""(?:[A-Za-z]+[ \t]+)*?error line (\d+) at position (\d+)(?=\s|$)""",
    )
    match = sql_compilation_error_regex.match(error_msg)
    if not match:
        return ""

    sql_line_number = int(match.group(1)) - 1
    resolved = _resolve_error_line(
        top_plan, sql_line_number, int(match.group(2)), executed_sql
    )
    if resolved is None:
        return ""
    # Keep the routing decision with the resolved owner: another thread can
    # replace the schema cache before this diagnostic is formatted.
    (
        plan_root,
        line_number,
        local_position,
        schema_error,
        trace_nodes,
        cached_only,
    ) = resolved
    own_only = executed_sql is not None and (
        schema_error
        or plan_root is not top_plan
        or _same_query(executed_sql.strip(), top_plan.queries[-1].sql)
    )

    from snowflake.snowpark._internal.utils import (
        _get_plan_from_sql_coordinates,
    )

    owner_line: Optional[int] = None
    owner_position: Optional[int] = None
    if line_number is None:
        plan = plan_root
    else:
        # Submission strips outer whitespace; interval offsets refer to the
        # original SQL, including its leading spaces and newlines.
        root_sql = plan_root.queries[-1].sql
        leading_text = root_sql[: len(root_sql) - len(root_sql.lstrip())]
        root_line = line_number + leading_text.count("\n")
        root_position = local_position
        if line_number == 0:
            root_position += len(leading_text.rsplit("\n", 1)[-1])
        if cached_only:
            cached = _get_cached_plan_from_line_number(
                plan_root, root_line, root_position
            )
            if cached is None:
                return ""
            plan, trace_nodes = cached
        else:
            (
                plan,
                trace_nodes,
                owner_line,
                owner_position,
            ) = _get_plan_from_sql_coordinates(plan_root, root_line, root_position)
    if plan is None:
        return ""
    if schema_error:
        from snowflake.snowpark._internal.analyzer.select_statement import (
            SelectStatement,
        )

        # SelectStatement schema SQL can reuse or embed unmarked child SQL. An
        # interval assigned to this plan therefore does not prove exclusive
        # ownership; retain inherited context until schema provenance can narrow it.
        if isinstance(plan.source_plan, SelectStatement):
            own_only = False
    # An error in a SELECT statement that flattens several operations is mapped to the one
    # that wrote the part of the statement with the error, found from the executed line.
    if (own_only or schema_error) and executed_sql is not None:
        clause = None
        if owner_line is not None and owner_position is not None:
            # Interval offsets locate the error in the owner's own SQL.
            owner_sql = plan.queries[-1].sql
            leading_text = owner_sql[: len(owner_sql) - len(owner_sql.lstrip())]
            owner_line -= leading_text.count("\n")
            if owner_line == 0:
                owner_position -= len(leading_text.rsplit("\n", 1)[-1])
            owner_lines = owner_sql.strip().split("\n")
            if 0 <= owner_line < len(owner_lines):
                clause = owner_position, owner_lines[owner_line], owner_line
        else:
            # Schema intervals require conservative fallback, but independently verified
            # projection provenance can still identify one operation.
            owner_sql = plan.schema_query if schema_error else plan.queries[-1].sql
            clause = (
                int(match.group(2)),
                executed_sql.strip().split("\n")[sql_line_number],
                sql_line_number
                if owner_sql is not None
                and _same_query(executed_sql.strip(), owner_sql)
                else None,
            )
        if clause is not None:
            clause_node = _get_clause_trace_node(
                plan,
                *clause,
                schema_query=schema_error,
            )
            if clause_node is not None:
                location = _format_source_location(clause_node.src)
                # Lifted clauses can belong to an inherited operation. Its provenance
                # must still identify an operation present in this plan's trace nodes.
                if clause_node.src is not None and location in {
                    _format_source_location(src)
                    for src in _extract_source_locations_from_plan(
                        plan, trace_nodes=trace_nodes
                    )
                }:
                    return _format_sql_error_sources([clause_node.src])
    source_locations = _extract_source_locations_from_plan(
        plan, own_only=own_only, trace_nodes=trace_nodes
    )

    return _format_sql_error_sources(source_locations)


# The number of describe queries a SQL compilation error without a line number may issue to
# find the operation that caused it.
_MAX_LINE_LESS_ERROR_DESCRIBES = 32


def get_line_less_error_context(
    top_plan: "SnowflakePlan",
    error: "snowflake.connector.errors.ProgrammingError",
    executed_sql: Optional[str] = None,
) -> str:
    """
    Map a SQL compilation error that has no line number to the DataFrame operations that
    caused it.

    The SQL of the child plans is compiled with describe queries (no data is read), starting
    from the top plan: a plan whose own SQL fails with the same error while the SQL of all
    its children compiles is the cause, and the operations that generated its own SQL are
    reported. Nothing is reported unless every step is verified by the server, e.g. when a
    child fails with another error, needs queries that run before it, or the number of
    describe queries reaches ``_MAX_LINE_LESS_ERROR_DESCRIBES``.

    Args:
        top_plan: The top level SnowflakePlan object that contains the SQL compilation error.
        error: The SQL compilation error.
        executed_sql: The SQL that failed. Only an unambiguous failure of the plan's
            own single query is supported, not pre-actions or compiler rewrites (CTE
            optimization or large query breakdown). A schema-query failure requires
            verifying the plan's own query within the same describe budget.

    Returns:
        Error message with the affected Python lines numbers if found, otherwise an empty string.
    """
    from snowflake.snowpark._internal.analyzer.select_statement import Selectable
    from snowflake.snowpark._internal.analyzer.snowflake_plan import PlanQueryType

    # A matching error message from a child does not prove that the root query failed.
    # In particular, an execution-time pre-action can fail before that query is sent.
    if not executed_sql or len(top_plan.queries) != 1:
        return ""
    executed = executed_sql.strip()
    main_query_failed = _same_query(executed, top_plan.queries[0].sql)
    if not main_query_failed and (
        top_plan._last_execution_queries is not None
        or top_plan.schema_query is None
        or not _same_query(executed, top_plan.schema_query)
    ):
        return ""
    if any(_same_query(executed, query.sql) for query in top_plan.post_actions):
        return ""
    compiled = top_plan._last_execution_queries
    if compiled is not None:
        main_queries = compiled.get(PlanQueryType.QUERIES, [])
        if (
            len(main_queries) != 1
            or not _same_query(executed, main_queries[0].sql)
            or any(
                _same_query(executed, query.sql)
                for query in compiled.get(PlanQueryType.POST_ACTIONS, [])
            )
        ):
            return ""

    def signature(err: "snowflake.connector.errors.ProgrammingError") -> Tuple:
        return err.errno, " ".join(
            (err.msg or "").split("SQL compilation error:")[-1].split()
        )

    target = signature(error)
    describes = 0
    source_locations: List[SrcPosition] = []

    if not main_query_failed:
        query = top_plan.queries[0]
        if (
            _PLACEHOLDER.search(query.sql)
            or describes >= _MAX_LINE_LESS_ERROR_DESCRIBES
        ):
            return ""
        describes += 1
        try:
            top_plan.session._get_result_attributes(query.sql, query.params)
        except snowflake.connector.errors.ProgrammingError as main_error:
            if signature(main_error) != target:
                return ""
        else:
            return ""

    def visit(node, owner_trace_nodes: List[TraceNode]) -> bool:
        nonlocal describes
        plan = node.snowflake_plan if isinstance(node, Selectable) else node
        if plan.df_trace_nodes:
            # A plan that only re-wraps its child has no operation of its own: it is not
            # known which operation generated its SQL.
            owner_trace_nodes = _get_own_trace_nodes(plan, strict=True)
            if not owner_trace_nodes:
                return False
        elif not (
            getattr(node, "_df_trace_call_id", None) is not None
            and any(
                trace_node.trace_call_id == node._df_trace_call_id
                for trace_node in owner_trace_nodes
            )
        ):
            # Missing traces can mean tracing was disabled, not an internal operation.
            # Only inherit from the public call that actually created this node.
            return False
        failing_children = []
        for child in node.children_plan_nodes:
            child_plan = (
                child.snowflake_plan if isinstance(child, Selectable) else child
            )
            queries = child_plan.queries
            if (
                len(queries) != 1
                or _PLACEHOLDER.search(queries[0].sql)
                or describes >= _MAX_LINE_LESS_ERROR_DESCRIBES
            ):
                return False
            describes += 1
            try:
                top_plan.session._get_result_attributes(
                    queries[0].sql, queries[0].params
                )
            except snowflake.connector.errors.ProgrammingError as child_error:
                if signature(child_error) != target:
                    return False
                failing_children.append(child)
        if failing_children:
            return all(visit(child, owner_trace_nodes) for child in failing_children)
        if not owner_trace_nodes:
            return False
        for trace_node in owner_trace_nodes:
            if trace_node.src is not None:
                source_locations.append(trace_node.src)
        return True

    if not visit(top_plan, []) or not source_locations:
        return ""
    return _format_sql_error_sources(source_locations)


_MAX_MISSING_OBJECT_NODES = 2000


def get_missing_object_context(top_plan: "SnowflakePlan", error_msg: str) -> str:
    """
    Locate a unique named reference using cached plans and invocation traces only.

    Raw SQL, view-internal objects, ambiguous references, incomplete provenance,
    and traversals exceeding the node budget deliberately produce no attribution.

    Args:
        top_plan (SnowflakePlan): The top-level SnowflakePlan object that contains the SQL
            compilation error.
        error_msg (str): The raw error message from the SQL compilation error. Expected to contain
            the pattern "Object 'name' does not exist or not authorized".

    Returns:
        Error message with the affected Python lines numbers if found, otherwise an empty string.

    """
    sql_compilation_error_regex = re.compile(
        r"""SQL compilation error:\s*Object '(.+)' does not exist or not authorized(?:\.|$)""",
        re.DOTALL,
    )
    match = sql_compilation_error_regex.search(error_msg)
    if not match:
        return ""

    # Extract the object name from the error message
    object_name = match.group(1)

    from snowflake.snowpark._internal.analyzer.select_statement import (
        Selectable,
        SelectableEntity,
        SelectSQL,
    )
    from snowflake.snowpark._internal.analyzer.snowflake_plan import SnowflakePlan
    from snowflake.snowpark._internal.analyzer.snowflake_plan_node import SnowflakeTable
    from snowflake.snowpark._internal.utils import parse_table_name, quote_name
    from snowflake.snowpark.exceptions import SnowparkInvalidObjectNameException

    try:
        target_name = tuple(quote_name(part) for part in parse_table_name(object_name))
    except SnowparkInvalidObjectNameException:
        return ""

    # Read only cached plans and traces. Resolving a Selectable here can issue a
    # describe query (and recursively fail while diagnosing the original error).
    stack: List[Union[SnowflakePlan, Selectable, TraceNode]] = [top_plan]
    visited = set()
    references = set()
    traces = {}
    while stack:
        node = stack.pop()
        if id(node) in visited:
            continue
        visited.add(id(node))
        if len(visited) > _MAX_MISSING_OBJECT_NODES:
            return ""
        children: List[Union[SnowflakePlan, Selectable, TraceNode]]
        if isinstance(node, TraceNode):
            if node.trace_call_id is not None:
                traces.setdefault(node.trace_call_id, []).append(node)
            children = list(node.parents)
        elif isinstance(node, (SnowflakePlan, Selectable)):
            if isinstance(node, SelectSQL):
                # Raw SQL may hide another reference to the same object. Neither
                # parsing SQL nor expanding view definitions belongs in this lookup.
                return ""
            source = getattr(node, "source_plan", None)
            entity = node.entity if isinstance(node, SelectableEntity) else source
            reference_trace = None
            if isinstance(entity, SnowflakeTable):
                try:
                    recorded_name = tuple(
                        quote_name(part) for part in parse_table_name(entity.name)
                    )
                except SnowparkInvalidObjectNameException:
                    return ""
                # Preserve quoted case and every explicit qualifier. A last-part
                # match is allowed only when one recorded spelling is unqualified.
                if recorded_name == target_name or (
                    min(len(recorded_name), len(target_name)) == 1
                    and recorded_name[-1] == target_name[-1]
                ):
                    reference_trace = getattr(entity, "_df_trace_reference", None)
                    call_id = (
                        reference_trace.trace_call_id
                        if reference_trace is not None
                        else node._df_trace_call_id
                    )
                    if call_id is None:
                        return ""
                    references.add(call_id)
            if isinstance(node, SnowflakePlan) and source is None:
                return ""
            children = list(node.children_plan_nodes)
            if reference_trace is not None:
                children.append(reference_trace)
            if isinstance(source, Selectable):
                children.append(source)
            cached_plan = getattr(node, "_snowflake_plan", None)
            if cached_plan is not None:
                children.append(cached_plan)
            children.extend(node.df_trace_nodes or [])
        else:
            return ""
        if len(stack) + len(children) > _MAX_MISSING_OBJECT_NODES:
            return ""
        stack.extend(reversed(children))

    # A shared/self-joined reference has one invocation ID. Distinct calls that
    # match the server spelling are ambiguous even if they occur on the same line.
    if len(references) != 1:
        return ""
    found_locations = {
        location
        for trace_node in traces.get(next(iter(references)), [])
        if (location := _format_source_location(trace_node.src))
    }
    if len(found_locations) == 1:
        return f"\nMissing object '{object_name}' corresponds to Python source at {next(iter(found_locations))}.\n"
    return ""


def object_name_matches(recorded_name: str, target_name: str) -> bool:
    """Compare identifiers, preserving quoted case and all explicit qualifiers.

    A last-part match is allowed only when one name is unqualified. This compares
    recorded spellings, not server object identity across changes of database/schema.
    """
    from snowflake.snowpark._internal.utils import parse_table_name, quote_name
    from snowflake.snowpark.exceptions import SnowparkInvalidObjectNameException

    try:
        recorded = tuple(quote_name(part) for part in parse_table_name(recorded_name))
        target = tuple(quote_name(part) for part in parse_table_name(target_name))
    except SnowparkInvalidObjectNameException:
        return False
    return recorded == target or (
        min(len(recorded), len(target)) == 1 and recorded[-1] == target[-1]
    )


# Only inspect an initial CREATE target, never text inside a SQL string or comment.
_SQL_IDENTIFIER = r'(?:"(?:[^"]|"")+"|[a-zA-Z_][a-zA-Z0-9_$]*)'
_CREATE_OBJECT = re.compile(
    r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?"
    r"(?:(?:LOCAL\s+|GLOBAL\s+)?TEMP(?:ORARY)?\s+|VOLATILE\s+|"
    r"TRANSIENT\s+|DYNAMIC\s+|ICEBERG\s+|SECURE\s+|MATERIALIZED\s+)*"
    r"(?:TABLE|VIEW)\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    rf"({_SQL_IDENTIFIER}(?:\.(?:{_SQL_IDENTIFIER})?){{0,2}})(?=\s|\(|;|$)",
    re.IGNORECASE,
)


def created_object_name(sql: str) -> Optional[str]:
    """Return a supported CREATE TABLE/VIEW target without executing the SQL."""
    match = _CREATE_OBJECT.match(sql)
    if not match:
        return None
    name = match.group(1)
    if name.upper() == "IDENTIFIER":
        # IDENTIFIER(<string or bind>) is a target expression, not the object
        # token IDENTIFIER followed by column definitions. Do not parse comments.
        suffix = sql[match.end() :]
        if re.match(r"\s*(?:/\*|--)", suffix):
            return None
        if re.match(r"\s*\(", suffix) and not re.match(
            rf"\s*\(\s*{_SQL_IDENTIFIER}\s+[a-zA-Z_]", suffix
        ):
            return None
    return name


def _existing_object_sql_name(server_name: str) -> Optional[str]:
    """Convert a uniquely parseable server rendering to a SQL identifier.

    Already-exists messages wrap special names in quotes but do not double
    embedded quotes. Thus a rendered '"a"."b"' could be two components or a
    single name containing quotes and a dot. Never choose between such parses.
    """
    candidates = []

    def parse(start: int, parts: Tuple[str, ...]) -> None:
        if len(candidates) > 1 or len(parts) == 3:
            return
        if server_name[start : start + 1] == '"':
            ends = [
                index + 1
                for index in range(start + 2, len(server_name))
                if server_name[index] == '"'
                and (index + 1 == len(server_name) or server_name[index + 1] == ".")
            ]
        else:
            match = re.match(r"[a-zA-Z_][a-zA-Z0-9_$]*", server_name[start:])
            ends = [start + match.end()] if match else []
            if len(parts) == 1 and server_name[start : start + 1] == ".":
                ends = [start]  # Preserve the omitted schema in DB..TABLE.
        for end in ends:
            part = server_name[start:end]
            if part.startswith('"'):
                part = '"' + part[1:-1].replace('"', '""') + '"'
            parsed = (*parts, part)
            if end == len(server_name):
                candidates.append(".".join(parsed))
            elif server_name[end] == ".":
                parse(end + 1, parsed)
            if len(candidates) > 1:
                return

    parse(0, ())
    return candidates[0] if len(candidates) == 1 else None


def get_existing_object_context(top_plan: "SnowflakePlan", error_msg: str) -> str:
    """Find an earlier recorded reference, not proof of successful object creation.

    Invocation IDs distinguish repeated calls at the same source location. The
    failing plan's construction call is the cutoff, rather than its later collect()
    call: SQL DataFrames can be constructed and executed in a different order.
    """
    match = re.search(
        r"SQL compilation error:\s*Object '(.+)' already exists", error_msg
    )
    if not match:
        return ""
    object_name = match.group(1)
    server_sql_name = _existing_object_sql_name(object_name)
    if server_sql_name is None:
        return ""
    registry = getattr(top_plan.session, "_df_trace_registry", None)
    call_id = getattr(top_plan, "_df_trace_call_id", None)
    if registry is None or call_id is None:
        return ""

    def reference_name(creation) -> Optional[str]:
        if creation.kind == "sql":
            return created_object_name(creation.name_or_query)
        if creation.kind in ("table", "view"):
            return creation.name_or_query
        return None

    entries = registry.items()
    current_names = [
        (index, name)
        for index, creation in enumerate(entries)
        if creation.trace_call_id == call_id
        and (name := reference_name(creation))
        and object_name_matches(name, server_sql_name)
    ]
    # Do not infer a cutoff from an unrelated plan's construction call. The
    # current record also preserves qualifiers omitted from a server message.
    if len(current_names) != 1:
        return ""
    current_index, target_name = current_names[0]
    for creation in entries[:current_index]:
        if creation.trace_call_id is None or creation.trace_call_id >= call_id:
            continue
        name = reference_name(creation)
        if (
            name
            and object_name_matches(name, server_sql_name)
            and object_name_matches(name, target_name)
        ):
            location = _format_source_location(creation.src)
            if location:
                return (
                    f"\nObject '{object_name}' has an earlier recorded reference at {location}.\n"
                    "Recorded calls may be lazy or unsuccessful.\n"
                )
    return ""


class QueryProfiler:
    """
    A class for profiling Snowflake queries and analyzing operator statistics.
    It can generate tree visualizations and output tables of operator statistics.
    """

    def __init__(
        self, session: "snowflake.snowpark.Session", output_file: Optional[str] = None
    ) -> None:
        self.session = session
        if output_file:
            self.file_handle = open(output_file, "a", encoding="utf-8")
        else:
            self.file_handle = None

    def _get_node_info(self, row: Dict) -> Dict:
        parent_operators = row.get("PARENT_OPERATORS")
        parent_operators = (
            str(parent_operators) if parent_operators is not None else None
        )
        node_info = {
            "id": row.get("OPERATOR_ID") or 0,
            "parent_operators": parent_operators,
            "type": row.get("OPERATOR_TYPE") or "N/A",
            "input_rows": row.get("INPUT_ROWS") or 0,
            "output_rows": row.get("OUTPUT_ROWS") or 0,
            "row_multiple": row.get("ROW_MULTIPLE") or 0,
            "exec_time": row.get("OVERALL_PERCENTAGE") or 0,
            "attributes": row.get("OPERATOR_ATTRIBUTES") or "N/A",
        }
        return node_info

    def build_operator_tree(self, operators_data: List[Dict]) -> Tuple[Dict, Dict, Set]:
        """
        Build a tree structure from raw operator data for query profiling.

        Args:
            operators_data (List[Dict]): A list of dictionaries containing operator statistics.
            The keys include operator id, operator type, parent operators, input rows, output rows,
            row multiple, overall percentage, and operator attributes.

        Returns:
            Tuple[Dict, Dict, Set]: A tuple containing:
                - nodes (Dict[int, Dict]): Dictionary mapping operator IDs to node information
                - children (Dict[int, List[int]]): Dictionary mapping operator IDs to lists of child operator IDs
                - root_nodes (Set[int]): Set of operator IDs that are root nodes (have no parents)

        """

        nodes = {}
        children = {}
        root_nodes = set()
        for row in operators_data:
            node_info = self._get_node_info(row)

            nodes[node_info["id"]] = node_info
            children[node_info["id"]] = []

            if node_info["parent_operators"] is None:
                root_nodes.add(node_info["id"])
            else:
                # parse parent_operators, which is a string like "[1, 2, 3]" to a list
                x = literal_eval(node_info["parent_operators"])
                for parent_id in x:
                    if parent_id not in children:
                        children[parent_id] = []
                    children[parent_id].append(node_info["id"])

        return nodes, children, root_nodes

    def _write_output(self, message: str) -> None:
        """Helper function to write output to either console or file."""
        if self.file_handle:
            self.file_handle.write(message + "\n")
        else:
            sys.stdout.write(message + "\n")

    def close(self) -> None:
        """Close the file handle if it exists."""
        if self.file_handle:
            self.file_handle.close()

    def print_operator_tree(
        self,
        nodes: Dict[int, Dict],
        children: Dict[int, List[int]],
        node_id: int,
        prefix: str = "",
        is_last: bool = True,
    ) -> None:
        """
        Print a visual tree representation of query operators with their statistics.

        Args:
            nodes (Dict[int, Dict]): Dictionary mapping operator IDs to node information.
            children (Dict[int, List[int]]): Dictionary mapping operator IDs to lists of child operator IDs.
            node_id (int): The ID of the current operator node to print.
            prefix (str, optional): String prefix for tree formatting (used for indentation).
                Defaults to "".
            is_last (bool, optional): Whether this node is the last child of its parent.
                Used for proper tree connector formatting. Defaults to True.

        Returns:
            None: This function writes output to a file or prints and doesn't return a value.

        """
        node = nodes[node_id]

        connector = "└── " if is_last else "├── "

        node_info = (
            f"[{node['id']}] {node['type']} "
            f"(In: {node['input_rows']:,}, Out: {node['output_rows']:,}, "
            f"Mult: {float(node['row_multiple']):.2f}, Time: {float(node['exec_time']):.2f}%)"
        )

        self._write_output(f"{prefix}{connector}{node_info}")

        extension = "    " if is_last else "│   "
        new_prefix = prefix + extension

        child_list = children.get(node_id, [])
        for i, child_id in enumerate(child_list):
            is_last_child = i == len(child_list) - 1
            self.print_operator_tree(
                nodes, children, child_id, new_prefix, is_last_child
            )

    def print_describe_queries(self, describe_queries: List[Tuple[str, float]]) -> None:
        """
        Prints sql queries and time taken for descrisbe queries
        """
        self._write_output(f"\n{'='*80}")
        self._write_output("DESCRIBE QUERY INFORMATION")
        self._write_output(f"{'='*80}")
        for query, time in describe_queries:
            self._write_output(f"Query: {query}")
            self._write_output(f"Time: {time:.3f} seconds\n")

    def profile_query(
        self,
        query_id: str,
        verbose: bool = False,
    ) -> None:
        """
        Profile a query and save the results to a file.

        Args:
            query_id: The query ID to profile
            verbose: Whether to print the full query text

        Returns:
            None - output either to the console or to the file specified by output_file
        """
        execution_time_ms = None
        sql_text = "N/A"
        start_time = None
        end_time = None
        query_info_sql = f"""
            SELECT
                query_text,
                total_elapsed_time,
                start_time,
                end_time
            FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY())
            WHERE query_id = '{query_id}'
            LIMIT 1
        """

        cursor = self.session._conn._conn.cursor()
        cursor.execute(query_info_sql)
        result = cursor.fetchone()

        if result:
            sql_text = result[0] if result[0] else "N/A"
            execution_time_ms = result[1] if result[1] is not None else None
            start_time = result[2] if result[2] else None
            end_time = result[3] if result[3] else None

        stats_query = f"""
            SELECT
                operator_id,
                operator_type,
                operator_attributes,
                operator_statistics:input_rows::number as input_rows,
                operator_statistics:output_rows::number as output_rows,
                CASE
                    WHEN operator_statistics:input_rows::number > 0
                    THEN operator_statistics:output_rows::number / operator_statistics:input_rows::number
                    ELSE NULL
                END as row_multiple,
                execution_time_breakdown:overall_percentage::number as overall_percentage
            FROM TABLE(get_query_operator_stats('{query_id}'))
            ORDER BY step_id, operator_id
            """
        stats_connection = self.session._conn._conn.cursor()
        stats_connection.execute(stats_query)
        raw_results = stats_connection.fetchall()

        column_names = [desc[0] for desc in stats_connection.description]
        stats_result = [dict(zip(column_names, row)) for row in raw_results]

        nodes, children, root_nodes = self.build_operator_tree(stats_result)

        self._write_output(f"\n=== Analyzing Query {query_id} ===")

        self._write_output(f"\n{'='*80}")
        self._write_output("QUERY EXECUTION INFORMATION")
        self._write_output(f"{'='*80}")

        if execution_time_ms is not None:
            self._write_output(
                f"Query Execution Time: {float(execution_time_ms)/1000:.3f} seconds"
            )
        else:
            self._write_output("Query Execution Time: N/A")

        if start_time and end_time:
            self._write_output(f"Query Start Time: {start_time}")
            self._write_output(f"Query End Time: {end_time}")

        self._write_output("\nQuery Text:")
        formatted_sql = (
            str(sql_text).strip() if str(sql_text) != "N/A" else str(sql_text)
        )
        if len(formatted_sql) > 500 and not verbose:
            self._write_output(f"{formatted_sql[:500]}...")
            self._write_output(
                "(Query truncated for display - set verbose = True to see full output)"
            )
        else:
            self._write_output(formatted_sql)

        if len(stats_result) > 0:
            self._write_output(f"\n{'='*80}")
            self._write_output("QUERY OPERATOR TREE")
            self._write_output(f"{'='*80}")

            root_list = sorted(list(root_nodes))
            for i, root_id in enumerate(root_list):
                is_last_root = i == len(root_list) - 1
                self.print_operator_tree(nodes, children, root_id, "", is_last_root)

            self._write_output(f"\n{'='*160}")
            self._write_output("DETAILED OPERATOR STATISTICS")
            self._write_output(f"{'='*160}")
            self._write_output(
                f"{'Operator':<15} {'Type':<15} {'Input Rows':<12} {'Output Rows':<12} {'Row Multiple':<12} {'Overall %':<12} {'Attributes':<50}",
            )
            self._write_output(f"{'='*160}")

            for row in stats_result:
                node_info = self._get_node_info(row)
                operator_attrs = (
                    node_info["attributes"].replace("\n", " ").replace("  ", " ")
                )

                self._write_output(
                    f"{node_info['id']:<15} {node_info['type']:<15} {node_info['input_rows']:<12} {node_info['output_rows']:<12} {float(node_info['row_multiple']):<12.2f} {node_info['exec_time']:<12} {operator_attrs:<50}",
                )

            self._write_output(f"{'='*160}")
