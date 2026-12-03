#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

from functools import cached_property
import os
import sys
from typing import Dict, List, NamedTuple, Optional, Set, Tuple, Union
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
        QueryLineInterval,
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


def _format_source_location(src: Optional[SrcPosition]) -> str:
    """Helper function to format source location information."""
    if src is None:
        return ""

    # if we cannot find the file, we use a placeholder
    filename = src.filename or "UNKNOWN_FILE"
    lines_info = f"{filename}: line {src.start_line}"
    if src.end_line > src.start_line:
        lines_info = f"{filename}: lines {src.start_line}-{src.end_line}"
    return lines_info


def _get_own_trace_nodes(
    plan: "SnowflakePlan", strict: bool = False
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
    plan: "SnowflakePlan", own_only: bool = False
) -> List[str]:
    """
    Extract source locations from the trace nodes of a SnowflakePlan.

    Args:
        plan: The SnowflakePlan object to extract source locations from
        own_only: Only use the trace nodes of the operations that produced the plan's
            own SQL text (see ``_get_own_trace_nodes``).

    Returns:
        List of unique source location strings (e.g., "file.py: line 42")
    """
    source_locations = []
    found_locations = set()

    if plan.df_trace_nodes is not None:
        trace_nodes = _get_own_trace_nodes(plan) if own_only else plan.df_trace_nodes
        for trace_node in trace_nodes:
            location = _format_source_location(trace_node.src)
            if location and location not in found_locations:
                found_locations.add(location)
                source_locations.append(location)

    return source_locations


_PLACEHOLDER = re.compile(
    r'(?:"[^"]*"\.){0,2}temp_name_placeholder_[A-Za-z0-9]+|query_id_place_holder_[A-Za-z0-9]+'
)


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


class _ResolvedErrorLine(NamedTuple):
    plan: "SnowflakePlan"
    line_number: Optional[int]
    cached_only: bool = False


def _resolve_error_line(
    top_plan: "SnowflakePlan",
    sql_line_number: int,
    position: int,
    executed_sql: Optional[str],
) -> Optional[_ResolvedErrorLine]:
    """Returns the plan whose line intervals describe the line of the executed sql that has the
    error, and the line number relative to the sql of that plan, or None if the line cannot be
    mapped reliably. The line number is None when the returned plan is the one responsible for
    the line. The cached-only traversal requirement belongs to the same resolved segment;
    callers must not infer it by rereading the shared last-execution cache.

    The line intervals of ``top_plan`` describe the sql it generated itself. When the executed sql
    is different, because the plan compiler rewrote it (a WITH clause for CTE optimization, or the
    query was split by large query breakdown), they must not be used: a line of the compiled sql
    is mapped through the part of the compiled query it is in instead. A query that runs before
    the last one (e.g. the statement of ``session.sql(<non-select>)``) is mapped through its own
    line intervals, and an error of a query whose parts are unknown is not mapped.
    """
    if executed_sql is None:
        return _ResolvedErrorLine(top_plan, sql_line_number)
    # The sql is stripped before it is sent.
    executed = executed_sql.strip()
    if _same_query(executed, top_plan.queries[-1].sql) or (
        top_plan.schema_query is not None
        and _same_query(executed, top_plan.schema_query)
    ):
        return _ResolvedErrorLine(top_plan, sql_line_number)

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
        return None if owner is None else _ResolvedErrorLine(owner, None)

    # The lines of the compiled sql: filling in query ids does not change the line breaks.
    lines = compiled_sql.strip().split("\n")
    if sql_line_number >= len(lines):
        return None
    leading = len(compiled_sql) - len(compiled_sql.lstrip())
    offset = leading + sum(len(line) + 1 for line in lines[:sql_line_number]) + position
    for segment in segments:
        if segment.start <= offset < segment.end:
            local_line = compiled_sql.count("\n", segment.start, offset)
            return _ResolvedErrorLine(segment.plan, local_line, segment.cached_only)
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
        if ("WHERE" in ranges) != (statement.where is not None) or (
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
        clause_spans = _select_clause_spans(statement, sql)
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


def _renders_verbatim(
    parent_sql: str,
    child: Union["SnowflakePlan", "Selectable"],
    interval: "QueryLineInterval",
) -> bool:
    """Whether the cached SQL of the child is the SQL at the lines of its interval.

    The SQL of a child can be rendered with another layout, e.g. single-line SQL
    embedded in multiline SQL. Its intervals do not locate lines of the child then.
    """
    child_sql = _cached_sql(child)
    return child_sql is not None and parent_sql.split("\n")[
        interval.start : interval.end + 1
    ] == child_sql.split("\n")


def _get_cached_plan_from_line_number(
    plan: Union["SnowflakePlan", "Selectable"], line_number: int
) -> Optional["SnowflakePlan"]:
    """Descend a compiled query without resolving plans or generating SQL.

    An LQB SetStatement can have cached SQL but no SnowflakePlan. Its operands
    already have cached SQL; validate their exact placement before descending.
    Missing or inconsistent metadata means no attribution, not a parent guess.
    """
    from snowflake.snowpark._internal.analyzer.binary_plan_node import SetOperation
    from snowflake.snowpark._internal.analyzer.select_statement import (
        Selectable,
        SetStatement,
    )

    while True:
        if isinstance(plan, Selectable):
            cached: Optional["SnowflakePlan"] = plan._snowflake_plan or getattr(
                plan, "_sql_error_plan", None
            )
            if cached is not None:
                plan = cached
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
        interval = next(
            (
                interval
                for interval in plan.queries[-1].query_line_intervals
                if interval.start <= line_number <= interval.end
            ),
            None,
        )
        if interval is None:
            return None
        source = plan.source_plan
        if isinstance(source, SetOperation):
            # These renderers do not emit child UUID intervals. A self-owned
            # interval cannot identify which operand caused the error.
            return None
        if interval.uuid == plan.uuid or (
            isinstance(source, Selectable) and interval.uuid == source.uuid
        ):
            return plan
        child = next(
            (
                child
                for child in plan.children_plan_nodes
                if child.uuid == interval.uuid
            ),
            None,
        )
        if child is None or not _renders_verbatim(
            plan.queries[-1].sql, child, interval
        ):
            return None
        plan, line_number = child, line_number - interval.start


def get_python_source_from_sql_error(
    top_plan: "SnowflakePlan", error_msg: str, executed_sql: Optional[str] = None
) -> str:
    """
    Extract SQL error line number and map it back to Python source code. We use the
    helper function get_plan_from_line_numbers to get the plan from the line number
    found in the SQL compilation error message. We then extract the source lines
    and columns using the trace nodes associated with the plan. We return a message with
    the affected Python lines if found, otherwise an empty string.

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
        r""".*SQL compilation error:\s*error line (\d+) at position (\d+).*""",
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
    plan_root, line_number, cached_only = resolved
    # The line intervals describe the sql of the plan. A line of another query of the plan
    # (its schema query) only identifies the plan, so all of its operations are reported.
    own_only = executed_sql is not None and (
        plan_root is not top_plan
        or _same_query(executed_sql.strip(), top_plan.queries[-1].sql)
    )

    from snowflake.snowpark._internal.utils import (
        get_plan_from_line_numbers,
    )

    plan = (
        plan_root
        if line_number is None
        else (
            _get_cached_plan_from_line_number(plan_root, line_number)
            if cached_only
            else get_plan_from_line_numbers(plan_root, line_number)
        )
    )
    if plan is None:
        return ""
    # An error in a SELECT statement that flattens several operations is mapped to the one
    # that wrote the part of the statement with the error, found from the executed line.
    if own_only and executed_sql is not None:
        executed_lines = executed_sql.strip().split("\n")
        if sql_line_number < len(executed_lines):
            clause_node = _get_clause_trace_node(
                plan,
                int(match.group(2)),
                executed_lines[sql_line_number],
                sql_line_number
                if _same_query(executed_sql.strip(), plan.queries[-1].sql)
                else None,
            )
            if clause_node is not None:
                location = _format_source_location(clause_node.src)
                # Lifted clauses can belong to an inherited operation. Its provenance
                # must still identify an operation present in this plan's trace nodes.
                if location and location in _extract_source_locations_from_plan(plan):
                    return f"\nSQL compilation error corresponds to Python source at {location}.\n"
    source_locations = _extract_source_locations_from_plan(plan, own_only=own_only)

    if source_locations:
        if len(source_locations) == 1:
            return f"\nSQL compilation error corresponds to Python source at {source_locations[0]}.\n"
        else:
            locations_str = "\n  - ".join(source_locations)
            return f"\nSQL compilation error corresponds to Python sources at:\n  - {locations_str}\n"
    return ""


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
    source_locations: List[str] = []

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
            location = _format_source_location(trace_node.src)
            if location and location not in source_locations:
                source_locations.append(location)
        return True

    if not visit(top_plan, []) or not source_locations:
        return ""
    if len(source_locations) == 1:
        return f"\nSQL compilation error corresponds to Python source at {source_locations[0]}.\n"
    locations_str = "\n  - ".join(source_locations)
    return f"\nSQL compilation error corresponds to Python sources at:\n  - {locations_str}\n"


def get_missing_object_context(top_plan: "SnowflakePlan", error_msg: str) -> str:
    """
    Extract Python source location context for missing object errors.

    Args:
        top_plan (SnowflakePlan): The top-level SnowflakePlan object that contains the SQL
            compilation error.
        error_msg (str): The raw error message from the SQL compilation error. Expected to contain
            the pattern "Object 'name' does not exist or not authorized".

    Returns:
        Error message with the affected Python lines numbers if found, otherwise an empty string.

    """
    sql_compilation_error_regex = re.compile(
        r""".*SQL compilation error:\s*Object '([^']+)' does not exist or not authorized.*""",
    )
    match = sql_compilation_error_regex.match(error_msg)
    if not match:
        return ""

    # Extract the object name from the error message
    object_name = match.group(1)

    # For missing object errors, the compilation error is at the top level
    # (with query like select * from non_existent_table), so we use the top plan directly
    found_locations = {}
    if top_plan.df_trace_nodes is not None:
        for trace_node in top_plan.df_trace_nodes:
            location = _format_source_location(trace_node.src)
            if location != "":
                found_locations[location] = None
    if found_locations:
        if len(found_locations) == 1:
            return f"\nMissing object '{object_name}' corresponds to Python source at {list(found_locations.keys())[0]}.\n"
        else:
            locations_str = "\n  - ".join(list(found_locations.keys()))
            return f"\nMissing object '{object_name}' corresponds to Python sources at:\n  - {locations_str}\n"
    return ""


def get_existing_object_context(top_plan: "SnowflakePlan", error_msg: str) -> str:
    """
    Extract table/object name from error messages like 'Object "TABLE" already exists'
    and return information about where that table was referenced in the Python source code.

    Args:
        top_plan: The top level SnowflakePlan object that contains the error.
        error_msg: The error message containing the object/table name.

    Returns:
        Error message with the Python source locations where the table was referenced,
        otherwise an empty string.
    """
    sql_compilation_error_regex = re.compile(
        r""".*SQL compilation error:\s*Object '([^']+)' already exists.*""",
    )
    match = sql_compilation_error_regex.match(error_msg)
    if not match:
        return ""

    object_name = match.group(1)

    def normalize_sql_identifier(name: str) -> str:
        """Normalize SQL identifier by removing quotes and converting to uppercase."""
        return name.strip('"').strip("'").upper()

    def object_name_match(extracted_name: str, error_object_name: str) -> bool:
        """Check if two object names match exactly, accounting for schema prefixes."""
        extracted_norm = normalize_sql_identifier(extracted_name)
        error_norm = normalize_sql_identifier(error_object_name)
        return error_norm in extracted_norm or extracted_norm in error_norm

    def sql_contains_object_creation(sql_query: str, target_object: str) -> bool:
        """Check if SQL query contains a CREATE statement for the target object."""
        query_upper = sql_query.upper()
        target_upper = normalize_sql_identifier(target_object)

        # Extract just the table name from the qualified name
        # target_object could be "DB.SCHEMA.TABLE" or just "TABLE"
        table_name_parts = target_upper.split(".")
        table_name = table_name_parts[-1]  # Get the last part (table name)

        # Pattern to match SQL identifiers that can be quoted or unquoted
        # Matches: identifier, "identifier", 'identifier'
        identifier_pattern = r'(?:["\']?[^"\'\s.]+["\']?)'

        create_patterns = [
            # Simple table name: CREATE TABLE table_name
            rf"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP\s+|TEMPORARY\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?['\"]?{re.escape(table_name)}['\"]?\b",
            rf"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP\s+|TEMPORARY\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?['\"]?{re.escape(table_name)}['\"]?\b",
            # Schema-qualified: CREATE TABLE schema.table_name or "schema".table_name
            rf"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP\s+|TEMPORARY\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?{identifier_pattern}\.{re.escape(table_name)}\b",
            rf"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP\s+|TEMPORARY\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?{identifier_pattern}\.{re.escape(table_name)}\b",
            # Database-qualified: CREATE TABLE database.schema.table_name or "database"."schema".table_name
            rf"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP\s+|TEMPORARY\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?{identifier_pattern}\.{identifier_pattern}\.{re.escape(table_name)}\b",
            rf"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP\s+|TEMPORARY\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?{identifier_pattern}\.{identifier_pattern}\.{re.escape(table_name)}\b",
        ]

        for pattern in create_patterns:
            if re.search(pattern, query_upper):
                return True
        return False

    registry = getattr(top_plan.session, "_df_trace_registry", None)
    if registry is None:
        return ""

    for creation in registry.items():
        if creation.kind in ("table", "view"):
            # case when we create an object by using .save_as_table(), create_temp_view(),
            # create_or_replace_view() or create_or_replace_temp_view()
            if creation.name_or_query and object_name_match(
                creation.name_or_query, object_name
            ):
                location = _format_source_location(creation.src)
                if location:
                    return f"\nObject '{object_name}' was first referenced at {location}.\n"
        elif creation.kind == "sql":
            # case when we create an object by using session.sql()
            if sql_contains_object_creation(creation.name_or_query, object_name):
                location = _format_source_location(creation.src)
                if location:
                    return f"\nObject '{object_name}' was first referenced at {location}.\n"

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
