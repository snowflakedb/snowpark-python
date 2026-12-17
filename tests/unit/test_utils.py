#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
from collections import defaultdict
from unittest import mock
from snowflake.snowpark.functions import col

import pytest
import uuid
import copy
import time
from datetime import datetime
from snowflake.snowpark._internal.utils import (
    create_prompt_column_from_template,
    ExprAliasUpdateDict,
    str_contains_alphabet,
    get_sorted_key_for_version,
    ttl_cache,
    remove_comments,
    _split_uuid_comments,
    get_line_numbers,
    get_plan_from_line_numbers,
    TimeTravelConfig,
    IcebergChangesConfig,
)
from snowflake.snowpark._internal.analyzer.snowflake_plan import (
    SnowflakePlan,
    QueryLineInterval,
)


def test_expr_alias_update_dict():
    expr_dict = ExprAliasUpdateDict()
    key1, key2, key3 = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()

    # Test setting and getting values
    expr_dict[key1] = "alias1"
    assert (
        expr_dict[key1] == "alias1"
        and expr_dict.was_updated_due_to_inheritance(key1) is False
    )
    expr_dict[key2] = ("alias2", True)
    assert (
        expr_dict[key2] == "alias2"
        and expr_dict.was_updated_due_to_inheritance(key2) is True
    )
    expr_dict[key3] = ("alias3", False)
    assert (
        expr_dict[key3] == "alias3"
        and expr_dict.was_updated_due_to_inheritance(key3) is False
    )

    # Test invalid value
    with pytest.raises(ValueError, match=r"Value must be a tuple of \(str, bool\)"):
        expr_dict[key1] = ("alias3", "not a bool")

    # Test get with default
    new_key = uuid.uuid4()
    assert expr_dict.get(new_key, "default_alias") == "default_alias"
    assert expr_dict.was_updated_due_to_inheritance(new_key) is False

    # Test items and values
    expr_dict[key1] = "alias4"
    items = dict(expr_dict.items())
    assert items[key1] == "alias4"
    assert set(expr_dict.values()) == {"alias3", "alias4", "alias2"}

    # Test update
    dict2 = ExprAliasUpdateDict()
    key3 = uuid.uuid4()
    dict2[key3] = ("alias5", True)
    expr_dict.update(dict2)
    assert expr_dict[key3] == "alias5"
    assert expr_dict.was_updated_due_to_inheritance(key3) is True

    # Test copy and deepcopy
    copied_dict = expr_dict.copy()
    deep_copied_dict = copy.deepcopy(expr_dict)
    assert (
        copied_dict[key3] == "alias5"
        and copied_dict.was_updated_due_to_inheritance(key3) is True
    )
    assert (
        deep_copied_dict[key3] == "alias5"
        and deep_copied_dict.was_updated_due_to_inheritance(key3) is True
    )
    assert copied_dict is not expr_dict
    assert deep_copied_dict is not expr_dict

    # Test defaultdict update behavior
    df_alias_dict1, df_alias_dict2 = defaultdict(ExprAliasUpdateDict), defaultdict(
        ExprAliasUpdateDict
    )
    df_alias_1, df_alias_2 = "df_1", "df_2"
    col_key_1, col_key_2 = "col_1", "col_2"

    df_alias_dict1[df_alias_1][col_key_1] = ("alias1", True)
    df_alias_dict1[df_alias_1][col_key_2] = ("alias2", True)

    # only 1 df alias with 2 col aliases in the df_alias_dict1
    assert len(df_alias_dict1) == 1 and len(df_alias_dict1[df_alias_1]) == 2

    df_alias_dict2[df_alias_2][col_key_1] = ("alias3", False)
    df_alias_dict2[df_alias_1][col_key_2] = ("alias4", False)

    df_alias_dict1.update(df_alias_dict2)

    # after update, there should be 2 df alias replacing the previous one
    assert (
        len(df_alias_dict1) == 2
        and len(df_alias_dict1[df_alias_1]) == 1
        and len(df_alias_dict1[df_alias_2]) == 1
    )
    assert (
        df_alias_dict1[df_alias_1][col_key_2] == "alias4"
        and df_alias_dict1[df_alias_1].was_updated_due_to_inheritance(col_key_2)
        is False
        and df_alias_dict1[df_alias_2][col_key_1] == "alias3"
        and df_alias_dict1[df_alias_2].was_updated_due_to_inheritance(col_key_1)
        is False
    )


def test_str_contains_alphabet():
    assert str_contains_alphabet("1a1") is True
    assert str_contains_alphabet("abc") is True
    assert str_contains_alphabet("123") is False
    assert str_contains_alphabet("12b34") is True
    assert str_contains_alphabet(".") is False
    assert str_contains_alphabet("1.2.3") is False


def test_get_sorted_key_for_version():
    assert get_sorted_key_for_version("1.11.1a1") == (1, 11, -1)
    assert get_sorted_key_for_version("1.2.3") == (1, 2, 3)
    assert get_sorted_key_for_version("2.0.0") == (2, 0, 0)
    assert get_sorted_key_for_version("3.4a.5") == (3, -1, 5)
    assert get_sorted_key_for_version("10.20.30") == (10, 20, 30)
    assert get_sorted_key_for_version("4.5.6b7") == (4, 5, -1)
    assert get_sorted_key_for_version("7.8.9c") == (7, 8, -1)


def test_ttl_cache():
    calls = {"long": 0, "no": 0}

    @ttl_cache(ttl_seconds=60 * 60 * 24)  # 24 hours
    def sum_two_long(a, b):
        calls["long"] += 1
        return a + b

    @ttl_cache(ttl_seconds=0)  # Effectively no cache
    def sum_two_short(a, b):
        calls["no"] += 1
        return a + b

    # After one call each should have executed once
    sum_two_long(1, 1)
    sum_two_short(1, 1)
    assert calls["long"] == 1
    assert calls["no"] == 1

    # Windows has a 16ms time resolution so wait at least a second to make sure
    # the short cache ages out.
    time.sleep(1)

    # After a second call the long cache should use the cached result
    # The no-cache result should have executed again
    sum_two_long(1, 1)
    sum_two_short(1, 1)
    assert calls["long"] == 1
    assert calls["no"] == 2

    # Each of the caches should have one item
    assert len(sum_two_long._cache) == 1
    assert len(sum_two_short._cache) == 1

    time.sleep(1)

    # The long cache should have a second item
    # The no-cache should have aged out the previous call when adding the new one
    sum_two_long(2, 2)
    sum_two_short(2, 2)
    assert len(sum_two_long._cache) == 2
    assert len(sum_two_short._cache) == 1


def test_remove_comments():
    # Test with one uuid
    sql_query = """SELECT * FROM table1
-- uuid-1
WHERE column1 = 'value'
-- uuid-1
ORDER BY column2"""

    uuids = ["uuid-1"]
    expected = """SELECT * FROM table1
WHERE column1 = 'value'
ORDER BY column2"""

    # The fixture's standalone markers predate the exact-envelope contract.
    # Supply the newlines that belong to SQL separately from format_uuid.
    for child_id in uuids:
        sql_query = sql_query.replace(f"\n-- {child_id}\n", f"\n\n-- {child_id}\n")
    result = remove_comments(sql_query, uuids)
    assert result == expected

    # Test when no comments match
    sql_query = """SELECT * FROM table1
-- uuid-3
WHERE column1 = 'value'
-- uuid-3"""

    uuids = ["uuid-1", "uuid-2"]

    result = remove_comments(sql_query, uuids)
    assert result == sql_query  # Should be unchanged

    # Test with empty SQL query
    sql_query = ""
    uuids = ["uuid-1"]

    result = remove_comments(sql_query, uuids)
    assert result == ""

    # Test with empty UUID list
    sql_query = """SELECT * FROM table1
-- uuid-1
WHERE column1 = 'value'
-- uuid-1"""

    uuids = []

    result = remove_comments(sql_query, uuids)
    assert result == sql_query

    # Test with multiple UUIDs
    sql_query = """(
-- uuid-1
 SELECT
    "_1" AS "ID",
    "_2" AS "NAME",
    "_3" AS "VALUE"
 FROM (
 SELECT $1 AS "_1", $2 AS "_2", $3 AS "_3" FROM  VALUES (1 :: INT, 'A' :: STRING, 100 :: INT), (2 :: INT, 'B' :: STRING, 200 :: INT)
)
-- uuid-1
) UNION (
-- uuid-2
 SELECT
    "_1" AS "ID",
    "_2" AS "NAME",
    "_3" AS "VALUE"
 FROM (
 SELECT $1 AS "_1", $2 AS "_2", $3 AS "_3" FROM  VALUES (3 :: INT, 'C' :: STRING, 300 :: INT), (4 :: INT, 'D' :: STRING, 400 :: INT)
)
-- uuid-2
)"""

    uuids = ["uuid-1", "uuid-2"]
    expected = """(
 SELECT
    "_1" AS "ID",
    "_2" AS "NAME",
    "_3" AS "VALUE"
 FROM (
 SELECT $1 AS "_1", $2 AS "_2", $3 AS "_3" FROM  VALUES (1 :: INT, 'A' :: STRING, 100 :: INT), (2 :: INT, 'B' :: STRING, 200 :: INT)
)
) UNION (
 SELECT
    "_1" AS "ID",
    "_2" AS "NAME",
    "_3" AS "VALUE"
 FROM (
 SELECT $1 AS "_1", $2 AS "_2", $3 AS "_3" FROM  VALUES (3 :: INT, 'C' :: STRING, 300 :: INT), (4 :: INT, 'D' :: STRING, 400 :: INT)
)
)"""

    # The fixture's standalone markers predate the exact-envelope contract.
    # Supply the newlines that belong to SQL separately from format_uuid.
    for child_id in uuids:
        sql_query = sql_query.replace(f"\n-- {child_id}\n", f"\n\n-- {child_id}\n")
    result = remove_comments(sql_query, uuids)
    assert result == expected


def test_get_line_numbers():
    # Test basic line number mapping with child UUIDs
    sql_query = """SELECT col1
FROM
-- child-uuid-1
table1
-- child-uuid-1
WHERE col1 > 0
-- child-uuid-2
ORDER BY col1
-- child-uuid-2"""

    child_uuids = ["child-uuid-1", "child-uuid-2"]
    parent_uuid = "parent-uuid"

    for child_id in child_uuids:
        sql_query = sql_query.replace(f"\n-- {child_id}\n", f"\n\n-- {child_id}\n")
        if sql_query.endswith(f"\n-- {child_id}"):
            sql_query += "\n"
    result = get_line_numbers(sql_query, child_uuids, parent_uuid)

    expected = [
        QueryLineInterval(0, 1, "parent-uuid"),
        QueryLineInterval(2, 2, "child-uuid-1"),
        QueryLineInterval(3, 3, "parent-uuid"),
        QueryLineInterval(4, 4, "child-uuid-2"),
    ]

    assert len(result) == len(expected)
    for i, a in enumerate(result):
        assert repr(a) == repr(expected[i])

    # Test when there are no child UUIDs
    sql_query = """SELECT col1
FROM table1
WHERE col1 > 0"""

    child_uuids = []
    parent_uuid = "parent-uuid"

    for child_id in child_uuids:
        sql_query = sql_query.replace(f"\n-- {child_id}\n", f"\n\n-- {child_id}\n")
        if sql_query.endswith(f"\n-- {child_id}"):
            sql_query += "\n"
    result = get_line_numbers(sql_query, child_uuids, parent_uuid)

    expected = [QueryLineInterval(0, 2, "parent-uuid")]

    assert len(result) == 1
    assert repr(result[0]) == repr(expected[0])

    # Test with query containing multiple UUIDs
    sql_query = """(
-- uuid-1
 SELECT
    "_1" AS "ID",
    "_2" AS "NAME",
    "_3" AS "VALUE"
 FROM (
 SELECT $1 AS "_1", $2 AS "_2", $3 AS "_3" FROM  VALUES (1 :: INT, 'A' :: STRING, 100 :: INT), (2 :: INT, 'B' :: STRING, 200 :: INT)
)
-- uuid-1
) UNION (
-- uuid-2
 SELECT
    "_1" AS "ID",
    "_2" AS "NAME",
    "_3" AS "VALUE"
 FROM (
 SELECT $1 AS "_1", $2 AS "_2", $3 AS "_3" FROM  VALUES (3 :: INT, 'C' :: STRING, 300 :: INT), (4 :: INT, 'D' :: STRING, 400 :: INT)
)
-- uuid-2
)"""

    child_uuids = ["uuid-1", "uuid-2"]
    parent_uuid = "parent-uuid"

    for child_id in child_uuids:
        sql_query = sql_query.replace(f"\n-- {child_id}\n", f"\n\n-- {child_id}\n")
        if sql_query.endswith(f"\n-- {child_id}"):
            sql_query += "\n"
    result = get_line_numbers(sql_query, child_uuids, parent_uuid)

    expected = [
        QueryLineInterval(0, 0, "parent-uuid"),
        QueryLineInterval(1, 7, "uuid-1"),
        QueryLineInterval(8, 8, "parent-uuid"),
        QueryLineInterval(9, 15, "uuid-2"),
        QueryLineInterval(16, 16, "parent-uuid"),
    ]

    assert len(result) == len(expected)
    for i, a in enumerate(result):
        assert repr(a) == repr(expected[i])


@pytest.mark.parametrize(
    "child_sql",
    [
        "SELECT 'a\n\nb' AS s",
        'SELECT 1 AS "x\n\ny"',
        "SELECT 1\n",
        "SELECT 1 -- trailing comment",
    ],
    ids=["literal", "quoted_identifier", "trailing_new_line", "ending_in_comment"],
)
def test_remove_comments_keeps_sql_without_comments(child_sql):
    from snowflake.snowpark._internal.analyzer.analyzer_utils import format_uuid

    def generate(uuid_1, uuid_2):
        # Exercise nested and adjacent envelopes for SQL reconstruction.
        nested = (
            f"SELECT * FROM (\n{format_uuid(uuid_2)}{child_sql}\n{format_uuid(uuid_2)})"
        )
        return (
            f"(\n{format_uuid(uuid_1)}{nested}\n{format_uuid(uuid_1)})"
            f"\n{format_uuid(uuid_1)}{child_sql}\n{format_uuid(uuid_1)}"
            f"{format_uuid(uuid_2)}{child_sql}\n{format_uuid(uuid_2)}"
        )

    sql = generate(None, None)
    commented_sql = generate("uuid-1", "uuid-2")
    assert remove_comments(commented_sql, ["uuid-1", "uuid-2"]) == sql

    # The intervals count every new line of the sql, as the server does
    result = get_line_numbers(commented_sql, ["uuid-1", "uuid-2"], "parent-uuid")
    assert result[-1].end == sql.count("\n")


def test_remove_comments_single_line_sql():
    from snowflake.snowpark._internal.analyzer.analyzer_utils import format_uuid

    child_sql = "SELECT 'a\n\nb' AS s"
    commented_sql = (
        f"SELECT * FROM ({format_uuid('uuid-1')}{child_sql}{format_uuid('uuid-1')})"
    )
    assert remove_comments(commented_sql, ["uuid-1"]) == f"SELECT * FROM ({child_sql})"
    result = get_line_numbers(commented_sql, ["uuid-1"], "parent-uuid")
    expected = [
        QueryLineInterval(0, 0, "parent-uuid"),
        QueryLineInterval(0, 2, "uuid-1"),
        QueryLineInterval(2, 2, "parent-uuid"),
    ]
    assert [repr(a) for a in result] == [repr(e) for e in expected]


@pytest.mark.parametrize(
    "prefix,suffix",
    [("", ""), ("", "\n)"), ("(\n", ""), ("(\n", "\n)")],
    ids=["both_boundaries", "start", "end", "interior"],
)
@pytest.mark.parametrize("child_sql", ["SELECT 1", "SELECT 'a\n\nb'", "SELECT 1\n"])
def test_uuid_comments_at_query_boundaries(prefix, suffix, child_sql):
    from snowflake.snowpark._internal.analyzer.analyzer_utils import format_uuid

    marker = format_uuid("uuid-1")
    commented_sql = f"{prefix}{marker}{child_sql}{marker}{suffix}"
    assert remove_comments(commented_sql, ["uuid-1"]) == prefix + child_sql + suffix
    start = prefix.count("\n")
    end = start + child_sql.count("\n") - child_sql.endswith("\n")
    expected = []
    if prefix:
        expected.append(QueryLineInterval(0, start - 1, "parent"))
    expected.append(QueryLineInterval(start, end, "uuid-1"))
    last_line = (prefix + child_sql + suffix).count("\n")
    if end < last_line:
        expected.append(
            QueryLineInterval(start + child_sql.count("\n"), last_line, "parent")
        )
    result = get_line_numbers(commented_sql, ["uuid-1"], "parent")
    assert [repr(interval) for interval in result] == [repr(i) for i in expected]


@pytest.mark.parametrize("separator", ["", "\n"])
def test_adjacent_uuid_comments_preserve_empty_piece_state(separator):
    from snowflake.snowpark._internal.analyzer.analyzer_utils import format_uuid

    first, second = format_uuid("uuid-1"), format_uuid("uuid-2")
    commented_sql = f"{first}SELECT 1{separator}{first}{second}SELECT 2{second}"
    # The empty piece at the next child's opening marker must not reset either
    # the previous character or the line-counting state.
    assert _split_uuid_comments(commented_sql, ["uuid-1", "uuid-2"]) == [
        ("", "uuid-1"),
        ("SELECT 1" + separator, "uuid-1"),
        ("", "uuid-2"),
        ("SELECT 2", "uuid-2"),
        ("", None),
    ]
    assert (
        remove_comments(commented_sql, ["uuid-1", "uuid-2"])
        == "SELECT 1" + separator + "SELECT 2"
    )
    result = get_line_numbers(commented_sql, ["uuid-1", "uuid-2"], "parent")
    assert [repr(interval) for interval in result] == [
        repr(QueryLineInterval(0, 0, "uuid-1")),
        repr(QueryLineInterval(int(bool(separator)), int(bool(separator)), "uuid-2")),
    ]


@pytest.mark.parametrize(
    "user_sql",
    [
        "-- 01234567-89ab-cdef-0123-456789abcdef\n\nSELECT 1",
        "SELECT '\n-- 01234567-89ab-cdef-0123-456789abcdef\n\n'",
        "-- uuid-1-extra\n-- uuid-1 \n -- uuid-1\nSELECT '-- uuid-1'",
        "-- ordinary user comment\n\nSELECT 1\n-- uuid-2",
    ],
)
def test_uuid_comments_preserve_unknown_comments_and_user_text(user_sql):
    from snowflake.snowpark._internal.analyzer.analyzer_utils import format_uuid

    marker = format_uuid("uuid-1")
    assert remove_comments(user_sql, ["uuid-1"]) == user_sql
    commented_sql = marker + user_sql + marker
    assert remove_comments(commented_sql, ["uuid-1"]) == user_sql
    result = get_line_numbers(commented_sql, ["uuid-1"], "parent")
    assert [repr(interval) for interval in result] == [
        repr(QueryLineInterval(0, user_sql.count("\n"), "uuid-1"))
    ]


@pytest.mark.parametrize(
    "commented_sql,expected",
    [
        ("-- unknown\n-- uuid-1\nSELECT 1", "-- unknownSELECT 1"),
        ("SELECT 1\n-- uuid-1\n-- unknown", "SELECT 1-- unknown"),
        ("-- unknown\n\n-- uuid-1\nSELECT 1", "-- unknown\nSELECT 1"),
        ("SELECT 1\n-- uuid-1\n\n-- unknown", "SELECT 1\n-- unknown"),
        ("-- uuid-1\nSELECT 1\n-- uuid-1", "-- uuid-1\nSELECT 1\n-- uuid-1"),
        ("\n-- uuid-1\n\n-- uuid-1\n", ""),
    ],
)
def test_uuid_comment_envelopes(commented_sql, expected):
    assert remove_comments(commented_sql, ["uuid-1"]) == expected


@pytest.mark.parametrize("child_uuid", ["uuid-1", "child.[1]+(test)"])
def test_uuid_comments_match_child_ids_literally(child_uuid):
    from snowflake.snowpark._internal.analyzer.analyzer_utils import format_uuid

    marker = format_uuid(child_uuid)
    assert remove_comments(marker + "SELECT 1" + marker, [child_uuid]) == "SELECT 1"


def test_get_line_numbers_counts_new_lines_in_literals():
    from snowflake.snowpark._internal.analyzer.analyzer_utils import format_uuid

    commented_sql = (
        f"SELECT * FROM (\n{format_uuid('uuid-1')}SELECT 'a\n\nb' AS s"
        f"\n{format_uuid('uuid-1')})"
    )
    result = get_line_numbers(commented_sql, ["uuid-1"], "parent-uuid")
    expected = [
        QueryLineInterval(0, 0, "parent-uuid"),
        QueryLineInterval(1, 3, "uuid-1"),
        QueryLineInterval(4, 4, "parent-uuid"),
    ]
    assert [repr(a) for a in result] == [repr(e) for e in expected]


def test_get_plan_from_line_numbers():
    # Test finding plan for a line number in simple case
    intervals = [QueryLineInterval(0, 5, "plan-uuid-123")]
    simple_query = """SELECT
    id,
    name
FROM users
WHERE active = true
ORDER BY name"""

    with mock.patch("uuid.uuid4", return_value=mock.Mock(hex="plan-uuid-123")):
        mock_query = mock.Mock()
        mock_query.sql = simple_query
        mock_query.query_line_intervals = intervals

        plan = mock.Mock(spec=SnowflakePlan)
        plan.uuid = "plan-uuid-123"
        plan.children_plan_nodes = []
        plan.queries = [mock_query]
        plan.df_ast_ids = None
        plan.df_trace_nodes = None

    result, trace_nodes = get_plan_from_line_numbers(plan, 3)
    assert result.uuid == "plan-uuid-123"
    assert trace_nodes is None

    # Test finding plan with child plans
    child_intervals = [QueryLineInterval(0, 2, "child-uuid-456")]
    child_query = """SELECT *
FROM orders
WHERE status = 'pending'"""

    with mock.patch("uuid.uuid4", return_value=mock.Mock(hex="child-uuid-456")):
        child_mock_query = mock.Mock()
        child_mock_query.sql = child_query
        child_mock_query.query_line_intervals = child_intervals

        child_plan = mock.Mock(spec=SnowflakePlan)
        child_plan.uuid = "child-uuid-456"
        child_plan.children_plan_nodes = []
        child_plan.queries = [child_mock_query]
        child_plan.df_ast_ids = None
        child_plan.df_trace_nodes = None

    parent_intervals = [
        QueryLineInterval(0, 2, "parent-uuid-789"),
        QueryLineInterval(3, 5, "child-uuid-456"),
        QueryLineInterval(6, 8, "parent-uuid-789"),
    ]
    parent_query = """SELECT u.name, COUNT(pending_orders.total) as pending_count
FROM users u
LEFT JOIN (
SELECT *
FROM orders
WHERE status = 'pending'
) pending_orders ON u.id = pending_orders.user_id
GROUP BY u.name"""

    with mock.patch("uuid.uuid4", return_value=mock.Mock(hex="parent-uuid-789")):
        parent_mock_query = mock.Mock()
        parent_mock_query.sql = parent_query
        parent_mock_query.query_line_intervals = parent_intervals

        parent_plan = mock.Mock(spec=SnowflakePlan)
        parent_plan.uuid = "parent-uuid-789"
        parent_plan.children_plan_nodes = [child_plan]
        parent_plan.queries = [parent_mock_query]
        parent_plan.df_ast_ids = None
        parent_plan.df_trace_nodes = None

    result, trace_nodes = get_plan_from_line_numbers(parent_plan, 3)
    assert result.uuid == "child-uuid-456"
    assert trace_nodes is None

    # Test error when line number doesn't fall in any interval
    intervals = [QueryLineInterval(0, 3, "interval-plan-uuid-222")]
    interval_query = """SELECT
    category,
    AVG(price)
FROM products GROUP BY category"""

    with mock.patch("uuid.uuid4", return_value=mock.Mock(hex="interval-plan-uuid-222")):
        interval_mock_query = mock.Mock()
        interval_mock_query.sql = interval_query
        interval_mock_query.query_line_intervals = intervals

        interval_plan = mock.Mock(spec=SnowflakePlan)
        interval_plan.uuid = "interval-plan-uuid-222"
        interval_plan.children_plan_nodes = []
        interval_plan.queries = [interval_mock_query]
        interval_plan.df_ast_ids = None
        interval_plan.df_trace_nodes = None

    with pytest.raises(
        ValueError, match="Line number 10 does not fall within any interval"
    ):
        get_plan_from_line_numbers(interval_plan, 10)

    # Test finding plan where children have descendants
    grandchild_intervals = [QueryLineInterval(0, 1, "grandchild-uuid-999")]
    grandchild_query = """SELECT product_id
FROM inventory"""

    with mock.patch("uuid.uuid4", return_value=mock.Mock(hex="grandchild-uuid-999")):
        grandchild_mock_query = mock.Mock()
        grandchild_mock_query.sql = grandchild_query
        grandchild_mock_query.query_line_intervals = grandchild_intervals

        grandchild_plan = mock.Mock(spec=SnowflakePlan)
        grandchild_plan.uuid = "grandchild-uuid-999"
        grandchild_plan.children_plan_nodes = []
        grandchild_plan.queries = [grandchild_mock_query]
        grandchild_plan.df_ast_ids = None
        grandchild_plan.df_trace_nodes = None

    child_with_desc_intervals = [
        QueryLineInterval(0, 1, "child-desc-uuid-888"),
        QueryLineInterval(2, 3, "grandchild-uuid-999"),  # Points to grandchild
        QueryLineInterval(4, 5, "child-desc-uuid-888"),
    ]
    child_with_desc_query = """SELECT p.name, inv.product_id
FROM products p
JOIN (
SELECT product_id
FROM inventory
) inv ON p.id = inv.product_id"""

    with mock.patch("uuid.uuid4", return_value=mock.Mock(hex="child-desc-uuid-888")):
        child_with_desc_mock_query = mock.Mock()
        child_with_desc_mock_query.sql = child_with_desc_query
        child_with_desc_mock_query.query_line_intervals = child_with_desc_intervals

        child_with_desc_plan = mock.Mock(spec=SnowflakePlan)
        child_with_desc_plan.uuid = "child-desc-uuid-888"
        child_with_desc_plan.children_plan_nodes = [grandchild_plan]
        child_with_desc_plan.queries = [child_with_desc_mock_query]
        child_with_desc_plan.df_ast_ids = None
        child_with_desc_plan.df_trace_nodes = None

    grandparent_intervals = [
        QueryLineInterval(0, 2, "grandparent-uuid-777"),
        QueryLineInterval(3, 8, "child-desc-uuid-888"),
        QueryLineInterval(9, 10, "grandparent-uuid-777"),
    ]
    grandparent_query = """SELECT c.name, product_info.name as product_name
FROM customers c
JOIN (
SELECT p.name, inv.product_id
FROM products p
JOIN (
SELECT product_id
FROM inventory
) inv ON p.id = inv.product_id
) product_info ON c.preferred_product = product_info.product_id
ORDER BY c.name"""

    with mock.patch("uuid.uuid4", return_value=mock.Mock(hex="grandparent-uuid-777")):
        grandparent_mock_query = mock.Mock()
        grandparent_mock_query.sql = grandparent_query
        grandparent_mock_query.query_line_intervals = grandparent_intervals

        grandparent_plan = mock.Mock(spec=SnowflakePlan)
        grandparent_plan.uuid = "grandparent-uuid-777"
        grandparent_plan.children_plan_nodes = [child_with_desc_plan]
        grandparent_plan.queries = [grandparent_mock_query]
        grandparent_plan.df_ast_ids = None
        grandparent_plan.df_trace_nodes = None

    result, trace_nodes = get_plan_from_line_numbers(grandparent_plan, 6)
    assert result.uuid == "grandchild-uuid-999"
    assert trace_nodes is None

    result, trace_nodes = get_plan_from_line_numbers(grandparent_plan, 4)
    assert result.uuid == "child-desc-uuid-888"
    assert trace_nodes is None

    result, trace_nodes = get_plan_from_line_numbers(grandparent_plan, 1)
    assert result.uuid == "grandparent-uuid-777"
    assert trace_nodes is None


def test_get_plan_from_line_numbers_no_matching_child():
    """Test that get_plan_from_line_numbers raises ValueError when interval points to non-existent child."""
    orphan_intervals = [
        QueryLineInterval(0, 2, "parent-uuid-123"),
        QueryLineInterval(3, 5, "nonexistent-child-uuid-999"),
        QueryLineInterval(6, 8, "parent-uuid-123"),
    ]

    orphan_query = """SELECT u.name, COUNT(orders.total) as order_count
FROM users u
LEFT JOIN (
SELECT *
FROM orders
WHERE status = 'completed'
) orders ON u.id = orders.user_id
GROUP BY u.name"""

    with mock.patch("uuid.uuid4", return_value=mock.Mock(hex="parent-uuid-123")):
        orphan_mock_query = mock.Mock()
        orphan_mock_query.sql = orphan_query
        orphan_mock_query.query_line_intervals = orphan_intervals

        orphan_plan = mock.Mock(spec=SnowflakePlan)
        orphan_plan.uuid = "parent-uuid-123"
        orphan_plan.children_plan_nodes = []
        orphan_plan.queries = [orphan_mock_query]
        orphan_plan.df_ast_ids = None
        orphan_plan.df_trace_nodes = None

    with pytest.raises(
        ValueError, match="Line number 4 does not fall within any interval"
    ):
        get_plan_from_line_numbers(orphan_plan, 4)


def test_create_prompt_column_from_template():
    # Mock the prompt function to capture its calls
    with mock.patch("snowflake.snowpark.functions.prompt") as mock_prompt:
        mock_prompt.return_value = mock.Mock(name="prompt_column")

        # Test: Dict with named placeholders - all placeholders used
        template = "Analyze {review} with rating {rating}"
        columns_dict = {"review": col("review_col"), "rating": col("rating_col")}
        _ = create_prompt_column_from_template(template, columns_dict)

        # Check that prompt was called with positional template
        mock_prompt.assert_called()
        call_args = mock_prompt.call_args
        assert "{0}" in call_args[0][0] and "{1}" in call_args[0][0]
        assert len(call_args[0]) == 3  # template + 2 columns

        # Test: Dict with unused columns - should raise error
        template = "Analyze {review} and {rating}"
        columns_dict = {
            "review": col("review_col"),
            "rating": col("rating_col"),
            "unused": col("unused_col"),
        }
        with pytest.raises(ValueError, match="not used in the template.*unused"):
            create_prompt_column_from_template(template, columns_dict)

        # Test: Dict with missing placeholder - should raise error
        template = "Analyze {review} and {sentiment}"
        columns_dict = {"review": col("review_col")}
        with pytest.raises(ValueError, match="Placeholder.*sentiment.*not found"):
            create_prompt_column_from_template(template, columns_dict)

        # Test: List with matching positional placeholders
        mock_prompt.reset_mock()
        template = "Analyze {0} with rating {1}"
        columns_list = [col("review_col"), col("rating_col")]
        _ = create_prompt_column_from_template(template, columns_list)

        # Check that prompt was called with the original template
        mock_prompt.assert_called_once()
        call_args = mock_prompt.call_args
        assert call_args[0][0] == template
        assert len(call_args[0]) == 3  # template + 2 columns

        # Test: List with no placeholders - should auto-append
        mock_prompt.reset_mock()
        template = "Analyze this review and rating:"
        columns_list = [col("review_col"), col("rating_col")]
        _ = create_prompt_column_from_template(template, columns_list)

        # Check that placeholders were appended
        mock_prompt.assert_called_once()
        call_args = mock_prompt.call_args
        expected_template = "Analyze this review and rating: {0} {1}"
        assert call_args[0][0] == expected_template

        # Test: List with mismatched placeholder count - should raise error
        template = "Analyze {0} with rating {1}"
        columns_list = [col("review_col"), col("rating_col"), col("extra_col")]
        with pytest.raises(
            ValueError, match="Number of positional placeholders.*2.*does not match.*3"
        ):
            create_prompt_column_from_template(template, columns_list)

        # Test: Invalid input type - should raise error
        template = "Some template"
        invalid_input = "not_a_dict_or_list"
        with pytest.raises(TypeError, match="must be a list of Columns or a dict"):
            create_prompt_column_from_template(template, invalid_input)

        # Test: List with single column and no placeholder
        mock_prompt.reset_mock()
        template = "Process this:"
        columns_list = [col("data_col")]
        _ = create_prompt_column_from_template(template, columns_list)

        mock_prompt.assert_called_once()
        call_args = mock_prompt.call_args
        expected_template = "Process this: {0}"
        assert call_args[0][0] == expected_template

        # Test: Dict with repeated placeholders
        mock_prompt.reset_mock()
        template = "Compare {value} with {value} and rate {rating}"
        columns_dict = {"value": col("value_col"), "rating": col("rating_col")}
        _ = create_prompt_column_from_template(template, columns_dict)

        # Should work fine, using same column twice
        mock_prompt.assert_called()
        call_args = mock_prompt.call_args
        # Should have converted to "{0} with {0} and rate {1}"
        assert call_args[0][0].count("{0}") == 2
        assert "{1}" in call_args[0][0]

        # Test: Empty list - should just append placeholders
        mock_prompt.reset_mock()
        template = "No placeholders here"
        columns_list = []
        _ = create_prompt_column_from_template(template, columns_list)

        mock_prompt.assert_called_once()
        call_args = mock_prompt.call_args
        # With no columns, template should remain unchanged (no placeholders to add)
        assert call_args[0][0] == "No placeholders here "

        # Test: List with duplicate placeholders
        template = "Compare {0} with {0} and {1}"
        columns_list = [col("first_col"), col("second_col")]
        _ = create_prompt_column_from_template(template, columns_list)

        # Should work - {0} appears twice but we still have 2 unique placeholders
        mock_prompt.assert_called()

        # Test: List with out-of-order placeholders
        mock_prompt.reset_mock()
        template = "First: {2}, Second: {0}, Third: {1}"
        columns_list = [col("col_0"), col("col_1"), col("col_2")]
        _ = create_prompt_column_from_template(template, columns_list)

        mock_prompt.assert_called_once()
        call_args = mock_prompt.call_args
        assert call_args[0][0] == template  # Should keep original template


def test_time_travel_config():
    """Test TimeTravelConfig NamedTuple creation."""
    config = TimeTravelConfig(time_travel_mode="at", statement="query_123")
    assert config.time_travel_mode == "at"
    assert config.statement == "query_123"
    assert config.timestamp_type is None


def test_validate_and_normalize_time_travel_params():
    """Test time travel parameter validation and normalization."""
    # Test no time travel
    assert TimeTravelConfig.validate_and_normalize_params() is None
    assert TimeTravelConfig.validate_and_normalize_params(time_travel_mode=None) is None

    # Test valid cases
    config = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", statement="query_123"
    )
    assert config.time_travel_mode == "at" and config.statement == "query_123"

    config = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="before", offset=-3600
    )
    assert config.time_travel_mode == "before" and config.offset == -3600

    # Test datetime object normalization
    dt = datetime(2023, 1, 1, 12, 0, 0)
    config = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", timestamp=dt
    )
    assert "2023-01-01 12:00:00" in config.timestamp

    # Test error cases
    with pytest.raises(ValueError, match="Must specify time travel mode"):
        TimeTravelConfig.validate_and_normalize_params(statement="query_123")

    with pytest.raises(ValueError, match="Invalid time travel mode"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="invalid", statement="query_123"
        )

    with pytest.raises(ValueError, match="Exactly one of"):
        TimeTravelConfig.validate_and_normalize_params(time_travel_mode="at")

    with pytest.raises(ValueError, match="Exactly one of"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", statement="q1", offset=-60
        )

    with pytest.raises(
        ValueError, match="'timestamp_type' value .* must be None or one of"
    ):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", timestamp="2023-01-01 12:00:00", timestamp_type="UTC"
        )


@pytest.mark.parametrize("info", ["default", "DEFAULT", "Default"])
def test_changes_clause_default(info):
    config = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", statement="q1", changes=info
    )
    assert (
        config.generate_sql_clause()
        == " CHANGES (INFORMATION => DEFAULT) AT (STATEMENT => 'q1')"
    )


@pytest.mark.parametrize("info", ["append_only", "APPEND_ONLY", "Append_Only"])
def test_changes_clause_append_only(info):
    config = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="before", offset=-60, changes=info
    )
    assert (
        config.generate_sql_clause()
        == " CHANGES (INFORMATION => APPEND_ONLY) BEFORE (OFFSET => -60)"
    )


def test_changes_clause_end_variants():
    base = {"time_travel_mode": "at", "statement": "q1", "changes": "default"}
    prefix = " CHANGES (INFORMATION => DEFAULT) AT (STATEMENT => 'q1')"

    def clause(**kwargs):
        config = TimeTravelConfig.validate_and_normalize_params(**base, **kwargs)
        return config.generate_sql_clause()

    assert clause(end_statement="q2") == prefix + " END (STATEMENT => 'q2')"
    assert clause(end_offset=-5) == prefix + " END (OFFSET => -5)"
    assert (
        clause(end_timestamp="2023-01-01 12:00:00")
        == prefix + " END (TIMESTAMP => '2023-01-01 12:00:00')"
    )
    assert (
        clause(end_timestamp="2023-01-01 12:00:00", end_timestamp_type="ltz")
        == prefix + " END (TIMESTAMP => TO_TIMESTAMP_LTZ('2023-01-01 12:00:00'))"
    )
    assert (
        clause(end_timestamp=datetime(2023, 1, 1, 12, 0, 0))
        == prefix + " END (TIMESTAMP => '2023-01-01 12:00:00')"
    )
    # tz-aware datetime defaults to TZ, like `timestamp`
    from datetime import timezone

    aware = datetime(2023, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    config = TimeTravelConfig.validate_and_normalize_params(**base, end_timestamp=aware)
    assert config.end_timestamp_type == "TZ"
    assert config.generate_sql_clause().startswith(
        prefix + " END (TIMESTAMP => TO_TIMESTAMP_TZ('2023-01-01 12:00:00+00:00'))"
    )
    # quotes are escaped
    assert clause(end_statement="x'); DROP TABLE t; --") == (
        prefix + " END (STATEMENT => 'x''); DROP TABLE t; --')"
    )


def test_changes_validation_errors():
    with pytest.raises(ValueError, match="Invalid 'changes' value"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", statement="q1", changes="bogus"
        )
    # changes requires a time travel mode with exactly one argument
    with pytest.raises(ValueError, match="'changes' requires time travel mode"):
        TimeTravelConfig.validate_and_normalize_params(changes="default")
    with pytest.raises(ValueError, match="'changes' requires time travel mode"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", changes="default"
        )
    with pytest.raises(ValueError, match="'changes' requires time travel mode"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", statement="q1", offset=-1, changes="default"
        )
    # END requires changes
    for end_kwargs in (
        {"end_statement": "q2"},
        {"end_offset": -1},
        {"end_timestamp": "2023-01-01 12:00:00"},
    ):
        with pytest.raises(
            ValueError, match="can only be used together with 'changes'"
        ):
            TimeTravelConfig.validate_and_normalize_params(
                time_travel_mode="at", statement="q1", **end_kwargs
            )
    # at most one END argument
    with pytest.raises(ValueError, match="At most one of 'end_statement'"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at",
            statement="q1",
            changes="default",
            end_statement="q2",
            end_offset=-1,
        )
    with pytest.raises(ValueError, match="At most one of 'end_statement'"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at",
            statement="q1",
            changes="default",
            end_offset=-1,
            end_timestamp="2023-01-01 12:00:00",
        )
    # invalid end_timestamp_type
    with pytest.raises(ValueError, match="timestamp_type"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at",
            statement="q1",
            changes="default",
            end_timestamp="2023-01-01 12:00:00",
            end_timestamp_type="UTC",
        )


@pytest.mark.parametrize(
    "iceberg_kwargs",
    [
        {"version": 123},
        {"version_tag": "t1"},
        {"version_ref": "r1"},
        {"branch": "b1"},
        {"statement": "q1", "version": 123},
    ],
)
def test_changes_rejects_iceberg_selectors(iceberg_kwargs):
    with pytest.raises(
        ValueError,
        match="'changes' cannot be used with 'version', 'version_tag', "
        "'version_ref' or 'branch'",
    ):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", changes="default", **iceberg_kwargs
        )


def test_changes_requires_exactly_one_start_argument_message():
    for kwargs in ({}, {"statement": "q1", "offset": -1}):
        with pytest.raises(
            ValueError,
            match="exactly one of 'statement', 'offset', 'timestamp' or 'stream'\\.$",
        ):
            TimeTravelConfig.validate_and_normalize_params(
                time_travel_mode="at", changes="default", **kwargs
            )


def test_changes_passes_through_other_combinations():
    # BEFORE with TIMESTAMP is left for Snowflake to validate
    config = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="before",
        timestamp="2023-01-01 12:00:00",
        changes="append_only",
    )
    assert config.generate_sql_clause() == (
        " CHANGES (INFORMATION => APPEND_ONLY) BEFORE (TIMESTAMP => '2023-01-01 12:00:00')"
    )


@pytest.mark.parametrize("end_offset", [-1, "-1", " -1 "])
def test_changes_end_offset_accepted(end_offset):
    config = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", statement="q1", changes="default", end_offset=end_offset
    )
    assert type(config.end_offset) is int and config.end_offset == -1
    assert config.generate_sql_clause().endswith(" END (OFFSET => -1)")


def test_changes_end_offset_numpy_int():
    np = pytest.importorskip("numpy")
    config = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at",
        statement="q1",
        changes="default",
        end_offset=np.int64(-1),
    )
    assert type(config.end_offset) is int and config.end_offset == -1


@pytest.mark.parametrize("end_offset", [-1.7, 1.0, "abc", "1.5", "", True, False])
def test_changes_end_offset_rejected(end_offset):
    with pytest.raises(ValueError, match="(?i)end_offset"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at",
            statement="q1",
            changes="default",
            end_offset=end_offset,
        )


@pytest.mark.parametrize("end_offset", [0, "0"])
def test_changes_end_offset_zero_accepted(end_offset):
    config = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", statement="q1", changes="default", end_offset=end_offset
    )
    assert config.generate_sql_clause().endswith(" END (OFFSET => 0)")


@pytest.mark.parametrize("end_offset", [5, "5", "+5"])
def test_changes_end_offset_positive_rejected(end_offset):
    with pytest.raises(
        ValueError, match="'end_offset' must be zero or a negative number"
    ):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at",
            statement="q1",
            changes="default",
            end_offset=end_offset,
        )


def test_changes_end_offset_rejects_numpy_bool():
    np = pytest.importorskip("numpy")
    with pytest.raises(ValueError, match="(?i)end_offset"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at",
            statement="q1",
            changes="default",
            end_offset=np.bool_(True),
        )


def test_normalize_timestamp():
    """Test timestamp and timestamp_type handling."""
    # timestamp_type handling - various timezone sources
    import pytz
    from datetime import timezone, timedelta

    timezones_to_test = [
        pytz.UTC,  # UTC
        pytz.timezone("US/Eastern"),  # EST/EDT
        pytz.timezone("Europe/London"),  # GMT/BST
        pytz.timezone("Asia/Tokyo"),  # JST
        timezone.utc,  # UTC
        timezone(timedelta(hours=5, minutes=30)),  # +05:30 (India)
        timezone(timedelta(hours=-8)),  # -08:00 (PST)
    ]

    from snowflake.snowpark.types import TimestampTimeZone

    for tz in timezones_to_test:
        ts_with_tz = datetime(2023, 6, 15, 14, 30, 0, tzinfo=tz)

        config = TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", timestamp=ts_with_tz
        )
        assert config.timestamp_type == "TZ"
        assert any(indicator in config.timestamp for indicator in ["+", "-", "UTC"])

        # Respect explicit timestamp_type choice
        for explicit_type in ["NTZ", "LTZ"]:
            config_explicit = TimeTravelConfig.validate_and_normalize_params(
                time_travel_mode="at",
                timestamp=ts_with_tz,
                timestamp_type=explicit_type,
            )
            assert config_explicit.timestamp_type == explicit_type

        for enum_type in [
            TimestampTimeZone.NTZ,
            TimestampTimeZone.LTZ,
            TimestampTimeZone.TZ,
        ]:
            config_enum = TimeTravelConfig.validate_and_normalize_params(
                time_travel_mode="at", timestamp=ts_with_tz, timestamp_type=enum_type
            )
            assert config_enum.timestamp_type == enum_type.value.upper()

    ts_naive = datetime(2023, 1, 1, 12, 0, 0)
    config_naive = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", timestamp=ts_naive
    )
    assert config_naive.timestamp_type is None

    config_naive_explicit = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", timestamp=ts_naive, timestamp_type="LTZ"
    )
    assert config_naive_explicit.timestamp_type == "LTZ"

    config_string_no_type = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", timestamp="2023-01-01 12:00:00+05:30"
    )
    assert config_string_no_type.timestamp_type is None

    config_string_explicit = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at",
        timestamp="2023-01-01 12:00:00+05:30",
        timestamp_type="TZ",
    )
    assert config_string_explicit.timestamp_type == "TZ"

    # TimestampTimeZone.DEFAULT handling
    config_default = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at",
        timestamp="2023-01-01 12:00:00",
        timestamp_type=TimestampTimeZone.DEFAULT,
    )
    assert config_default.timestamp_type == "NTZ"


def test_generate_time_travel_sql_clause():
    """Test SQL clause generation."""
    test_cases = [
        (
            TimeTravelConfig(time_travel_mode="AT", statement="q123"),
            " AT (STATEMENT => 'q123')",
        ),
        (
            TimeTravelConfig(time_travel_mode="BEFORE", offset=-3600),
            " BEFORE (OFFSET => -3600)",
        ),
        (
            TimeTravelConfig(time_travel_mode="AT", stream="stream1"),
            " AT (STREAM => 'stream1')",
        ),
        (
            TimeTravelConfig(
                time_travel_mode="AT",
                timestamp="2023-01-01 12:00:00",
                timestamp_type="NTZ",
            ),
            " AT (TIMESTAMP => TO_TIMESTAMP_NTZ('2023-01-01 12:00:00'))",
        ),
        (
            TimeTravelConfig(
                time_travel_mode="BEFORE",
                timestamp="2023-01-01 12:00:00",
                timestamp_type="LTZ",
            ),
            " BEFORE (TIMESTAMP => TO_TIMESTAMP_LTZ('2023-01-01 12:00:00'))",
        ),
        (
            TimeTravelConfig(
                time_travel_mode="at",
                timestamp="2023-01-01 12:00:00",
                timestamp_type="UNKNOWN",
            ),
            " AT (TIMESTAMP => TO_TIMESTAMP('2023-01-01 12:00:00'))",
        ),  # fallback uses generic TO_TIMESTAMP
        (
            TimeTravelConfig(
                time_travel_mode="before",
                timestamp="2023-01-01 12:00:00",
                timestamp_type=None,
            ),
            " BEFORE (TIMESTAMP => '2023-01-01 12:00:00')",
        ),
    ]

    for config, expected in test_cases:
        assert config.generate_sql_clause() == expected

    config = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", statement="abc123"
    )
    sql_clause = config.generate_sql_clause()
    assert sql_clause == " AT (STATEMENT => 'abc123')"


def test_time_travel_version_snapshot_id():
    """Test Iceberg snapshot id time travel via ``version`` parameter.

    Covers SQL generation, validation, and the ``mode='at'``-only restriction.
    Verifies the SQL matches the Snowflake AT(VERSION => N) grammar for
    Iceberg snapshot id time travel — unquoted long literal, no casting.
    """
    # Valid: large int64 snapshot id emits unquoted long literal.
    snapshot_id = 5129038471029384756
    config = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", version=snapshot_id
    )
    assert config.version == snapshot_id
    assert config.time_travel_mode == "at"
    assert config.generate_sql_clause() == f" AT (VERSION => {snapshot_id})"

    # Negative snapshot ids are allowed (Iceberg occasionally uses negative
    # hash-derived ids); validation is on type, not sign.
    config_neg = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", version=-1
    )
    assert config_neg.generate_sql_clause() == " AT (VERSION => -1)"

    # Direct construction also generates the right SQL.
    direct = TimeTravelConfig(time_travel_mode="AT", version=42)
    assert direct.generate_sql_clause() == " AT (VERSION => 42)"

    # version + 'before' is invalid (Snowflake only supports AT(VERSION => ...)).
    with pytest.raises(
        ValueError,
        match=r"Iceberg snapshot version time travel can only be used with time_travel_mode='at'",
    ):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="before", version=snapshot_id
        )

    # version + another time-travel param is invalid (must pick one).
    with pytest.raises(ValueError, match="Exactly one of"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", version=snapshot_id, offset=-3600
        )
    with pytest.raises(ValueError, match="Exactly one of"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at",
            version=snapshot_id,
            timestamp="2023-01-01 12:00:00",
        )

    # Non-int version is rejected.
    with pytest.raises(
        ValueError, match="'version' must be an int Iceberg snapshot id"
    ):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", version="abc"
        )

    # bool is explicitly rejected (isinstance(True, int) is True in Python).
    with pytest.raises(
        ValueError, match="'version' must be an int Iceberg snapshot id"
    ):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", version=True
        )

    # version alone (no mode) requires mode.
    with pytest.raises(ValueError, match="Must specify time travel mode"):
        TimeTravelConfig.validate_and_normalize_params(version=snapshot_id)


def test_extract_time_travel_snapshot_id_option():
    """Test Iceberg snapshot id option extraction for the reader API.

    The Spark-compat aliases ``snapshot-id`` / ``snapshot_id`` map to the
    internal ``version`` time-travel parameter and auto-set
    ``time_travel_mode='at'`` (``AT(VERSION => N)`` is the only valid form
    for Iceberg snapshot id time travel).
    """
    from snowflake.snowpark.dataframe_reader import _extract_time_travel_from_options

    # Long int via SNAPSHOT-ID (Spark canonical key)
    result = _extract_time_travel_from_options({"SNAPSHOT-ID": 5129038471029384756})
    assert result == {
        "time_travel_mode": "at",
        "version": 5129038471029384756,
    }

    # Underscore variant
    result = _extract_time_travel_from_options({"SNAPSHOT_ID": 42})
    assert result == {"time_travel_mode": "at", "version": 42}

    # String snapshot ids coerced to int (Spark accepts both via .option())
    result = _extract_time_travel_from_options({"SNAPSHOT-ID": "10963874102873"})
    assert result == {"time_travel_mode": "at", "version": 10963874102873}

    # snapshot-id + time_travel_mode='before' is rejected
    with pytest.raises(
        ValueError,
        match=r"Cannot use 'snapshot-id' option with time_travel_mode='before'",
    ):
        _extract_time_travel_from_options(
            {"SNAPSHOT-ID": 1, "TIME_TRAVEL_MODE": "before"}
        )

    # Non-numeric snapshot-id is rejected
    with pytest.raises(
        ValueError, match="'snapshot-id' must be a 64-bit integer Iceberg snapshot id"
    ):
        _extract_time_travel_from_options({"SNAPSHOT-ID": "not-a-number"})


def test_time_travel_version_tag():
    """Test Iceberg tag time travel via ``version_tag`` parameter.

    Covers SQL generation, validation, and the ``mode='at'``-only restriction.
    Verifies the SQL matches the Snowflake ``AT(VERSION_REF => '<name>')``
    grammar — the released tag-only form of Iceberg time travel (Spark
    Iceberg's ``VERSION AS OF '<tag_name>'`` for tag reads).
    """
    # Valid: typical tag name.
    config = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", version_tag="release_v1"
    )
    assert config.version_tag == "release_v1"
    assert config.time_travel_mode == "at"
    assert config.generate_sql_clause() == " AT (VERSION_REF => 'release_v1')"

    # Hyphens and dots in tag names round-trip through the SQL clause —
    # Iceberg allows these in tag names (e.g. ``snapshot-2023-01-01``,
    # ``v1.2.3``).
    config_hyphen = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", version_tag="audit-tag"
    )
    assert config_hyphen.generate_sql_clause() == " AT (VERSION_REF => 'audit-tag')"

    config_dotted = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", version_tag="snapshot-2023-01-01"
    )
    assert (
        config_dotted.generate_sql_clause()
        == " AT (VERSION_REF => 'snapshot-2023-01-01')"
    )

    # Direct construction also generates the right SQL.
    direct = TimeTravelConfig(time_travel_mode="AT", version_tag="EOM_JULY_2025")
    assert direct.generate_sql_clause() == " AT (VERSION_REF => 'EOM_JULY_2025')"

    # version_tag + 'before' is invalid (tag reads are positional — bound
    # to a specific snapshot — not range-of-time).
    with pytest.raises(
        ValueError,
        match=r"Iceberg version_tag time travel can only be used with time_travel_mode='at'",
    ):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="before", version_tag="release_v1"
        )

    # version_tag + another time-travel param is invalid (must pick one).
    with pytest.raises(ValueError, match="Exactly one of"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", version_tag="release_v1", offset=-3600
        )
    with pytest.raises(ValueError, match="Exactly one of"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at",
            version_tag="release_v1",
            timestamp="2023-01-01 12:00:00",
        )
    # version_tag + version (snapshot-id) is invalid — the user must pick
    # the tag form or the snapshot-id form, not both.
    with pytest.raises(ValueError, match="Exactly one of"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at",
            version_tag="release_v1",
            version=5129038471029384756,
        )

    # Non-string version_tag is rejected.
    with pytest.raises(ValueError, match="'version_tag' must be a string Iceberg name"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", version_tag=123
        )

    # Empty version_tag is rejected (Iceberg tag names are non-empty strings).
    with pytest.raises(ValueError, match="'version_tag' must be a non-empty"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", version_tag=""
        )

    # version_tag alone (no mode) requires mode (same shape as version=).
    with pytest.raises(ValueError, match="Must specify time travel mode"):
        TimeTravelConfig.validate_and_normalize_params(version_tag="release_v1")


def test_time_travel_string_literal_escaping():
    """SQL literals embedded in time-travel clauses (``statement``,
    ``stream``, ``version_tag``, string-form ``timestamp``) are
    emitted via ``analyzer.datatype_mapper.str_to_sql``, the shared
    Snowpark Python helper that escapes embedded single quotes
    (``'`` → ``''``), backslashes (``\\`` → ``\\\\``), and newlines
    (``\\n`` → literal ``\\n``) before wrapping in single quotes.

    Pinned via this test rather than only at the call sites because
    the four parameters share one code path in ``generate_sql_clause``;
    a regression in any one of them — or in ``str_to_sql`` itself —
    would fail here.
    """
    # version_tag — the parameter introduced by this PR.
    config = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", version_tag="release_'s"
    )
    assert config.generate_sql_clause() == " AT (VERSION_REF => 'release_''s')"

    # An attempted injection payload — the closing quote and the
    # injected DROP must be fully neutralized by the doubled quotes.
    config_injection = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", version_tag="x'); DROP TABLE foo; --"
    )
    assert (
        config_injection.generate_sql_clause()
        == " AT (VERSION_REF => 'x''); DROP TABLE foo; --')"
    )

    # statement — same escape applies (pre-existing pattern hardened
    # while we're here; raised in PR #4211 review).
    stmt_config = TimeTravelConfig(time_travel_mode="AT", statement="01a' OR '1'='1")
    assert (
        stmt_config.generate_sql_clause() == " AT (STATEMENT => '01a'' OR ''1''=''1')"
    )

    # stream — same escape applies.
    stream_config = TimeTravelConfig(time_travel_mode="AT", stream="my_stream'); --")
    assert stream_config.generate_sql_clause() == " AT (STREAM => 'my_stream''); --')"

    # timestamp (string form, no timestamp_type) — same escape.
    ts_config = TimeTravelConfig(time_travel_mode="AT", timestamp="2024-01-01'); --")
    assert ts_config.generate_sql_clause() == " AT (TIMESTAMP => '2024-01-01''); --')"

    # timestamp (with typed TO_TIMESTAMP_*) — same escape inside the
    # function-call argument.
    ts_typed = TimeTravelConfig(
        time_travel_mode="AT",
        timestamp="2024-01-01'); --",
        timestamp_type="NTZ",
    )
    assert (
        ts_typed.generate_sql_clause()
        == " AT (TIMESTAMP => TO_TIMESTAMP_NTZ('2024-01-01''); --'))"
    )

    # ``str_to_sql`` also escapes backslashes and newlines — pin that
    # so a future change to the shared helper that affects
    # time-travel emission fails here rather than silently producing
    # broken SQL.
    config_backslash = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", version_tag="weird\\name"
    )
    # Single backslash in the input → doubled in the SQL.
    assert (
        config_backslash.generate_sql_clause() == " AT (VERSION_REF => 'weird\\\\name')"
    )

    config_newline = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", version_tag="line1\nline2"
    )
    # Real newline in the input → literal ``\n`` two-char sequence in
    # the SQL text (so the literal stays on one line for Snowflake's
    # parser).
    assert (
        config_newline.generate_sql_clause() == " AT (VERSION_REF => 'line1\\nline2')"
    )


def test_extract_time_travel_version_tag_option():
    """Test Iceberg tag option extraction for the reader API.

    Both ``version_tag`` and ``version-tag`` aliases map to the internal
    ``version_tag`` time-travel parameter and auto-set
    ``time_travel_mode='at'`` (``AT(VERSION_REF => '<name>')`` is the unified
    named-ref form for tag reads).
    """
    from snowflake.snowpark.dataframe_reader import _extract_time_travel_from_options

    # Canonical underscore form
    result = _extract_time_travel_from_options({"VERSION_TAG": "release_v1"})
    assert result == {"time_travel_mode": "at", "version_tag": "release_v1"}

    # Hyphen form (matches the ``snapshot-id`` style)
    result = _extract_time_travel_from_options({"VERSION-TAG": "audit-tag"})
    assert result == {"time_travel_mode": "at", "version_tag": "audit-tag"}

    # Numeric-looking tag names are coerced to string (Iceberg tag names
    # can be numeric strings).
    result = _extract_time_travel_from_options({"VERSION_TAG": 42})
    assert result == {"time_travel_mode": "at", "version_tag": "42"}

    # version_tag + time_travel_mode='before' is rejected
    with pytest.raises(
        ValueError,
        match=r"Cannot use 'version_tag' option with time_travel_mode='before'",
    ):
        _extract_time_travel_from_options(
            {"VERSION_TAG": "release_v1", "TIME_TRAVEL_MODE": "before"}
        )
    # Same for the hyphen alias — error message reflects the alias the user
    # actually typed.
    with pytest.raises(
        ValueError,
        match=r"Cannot use 'version-tag' option with time_travel_mode='before'",
    ):
        _extract_time_travel_from_options(
            {"VERSION-TAG": "release_v1", "TIME_TRAVEL_MODE": "before"}
        )


def test_iceberg_changes_config_generate_table_reference_with_end():
    config = IcebergChangesConfig(start_version=111, end_version=222)
    assert (
        config.generate_table_reference("db.schema.t")
        == "TABLE(SPARK_INCREMENTAL_READ('db.schema.t', 111, 222))"
    )


def test_iceberg_changes_config_generate_table_reference_without_end():
    config = IcebergChangesConfig(start_version=111)
    assert (
        config.generate_table_reference("db.schema.t")
        == "TABLE(SPARK_INCREMENTAL_READ('db.schema.t', 111))"
    )


def test_iceberg_changes_config_generate_table_reference_escapes_table_name():
    config = IcebergChangesConfig(start_version=1, end_version=2)
    assert (
        config.generate_table_reference("db.schema.t'inject")
        == "TABLE(SPARK_INCREMENTAL_READ('db.schema.t''inject', 1, 2))"
    )


def test_iceberg_changes_config_generate_table_reference_unqualified_name():
    """Unqualified names are passed through as a VARCHAR arg; Snowflake resolves them."""
    config = IcebergChangesConfig(start_version=111)
    assert (
        config.generate_table_reference("my_table")
        == "TABLE(SPARK_INCREMENTAL_READ('my_table', 111))"
    )


def test_iceberg_changes_config_validate_requires_start():
    with pytest.raises(ValueError, match="requires 'start-snapshot-id'"):
        IcebergChangesConfig.validate_and_normalize_params(end_snapshot_id=42)


def test_iceberg_changes_config_validate_rejects_non_integer():
    with pytest.raises(ValueError, match="start-snapshot-id"):
        IcebergChangesConfig.validate_and_normalize_params(start_snapshot_id="abc")


def test_extract_iceberg_changes_from_options():
    from snowflake.snowpark.dataframe_reader import (
        _extract_iceberg_changes_from_options,
    )

    assert _extract_iceberg_changes_from_options(
        {"start-snapshot-id": "1", "end-snapshot-id": "2"}
    ) == {"start_snapshot_id": 1, "end_snapshot_id": 2}
    assert _extract_iceberg_changes_from_options({"start-snapshot-id": "5"}) == {
        "start_snapshot_id": 5,
        "end_snapshot_id": None,
    }
    assert _extract_iceberg_changes_from_options({}) == {}


def test_extract_iceberg_changes_from_options_rejects_bool_snapshot_id():
    from snowflake.snowpark.dataframe_reader import (
        _extract_iceberg_changes_from_options,
    )

    with pytest.raises(ValueError, match="start-snapshot-id"):
        _extract_iceberg_changes_from_options({"start-snapshot-id": True})


def test_time_travel_version_ref_and_branch():
    """Iceberg tag/branch reads emit Snowflake ``AT(VERSION_REF => ...)``."""
    config_ref = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", version_ref="historical-snapshot"
    )
    assert config_ref.version_ref == "historical-snapshot"
    assert (
        config_ref.generate_sql_clause() == " AT (VERSION_REF => 'historical-snapshot')"
    )

    config_branch = TimeTravelConfig.validate_and_normalize_params(
        time_travel_mode="at", branch="audit-branch"
    )
    assert config_branch.branch == "audit-branch"
    assert config_branch.generate_sql_clause() == " AT (VERSION_REF => 'audit-branch')"

    with pytest.raises(
        ValueError,
        match="Exactly one of 'version_tag', 'version_ref', or 'branch'",
    ):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at",
            version_tag="tag1",
            branch="audit-branch",
        )


def test_extract_time_travel_branch_and_version_ref_options():
    from snowflake.snowpark.dataframe_reader import _extract_time_travel_from_options

    assert _extract_time_travel_from_options({"BRANCH": "audit-branch"}) == {
        "time_travel_mode": "at",
        "branch": "audit-branch",
    }
    assert _extract_time_travel_from_options({"TAG": "release_v1"}) == {
        "time_travel_mode": "at",
        "version_tag": "release_v1",
    }
    assert _extract_time_travel_from_options({"VERSION_REF": "wap_ref"}) == {
        "time_travel_mode": "at",
        "version_ref": "wap_ref",
    }
    assert _extract_time_travel_from_options({"VERSION-REF": "wap_ref"}) == {
        "time_travel_mode": "at",
        "version_ref": "wap_ref",
    }

    with pytest.raises(
        ValueError,
        match=r"Cannot use 'branch' option with time_travel_mode='before'",
    ):
        _extract_time_travel_from_options(
            {"BRANCH": "audit-branch", "TIME_TRAVEL_MODE": "before"}
        )


def test_time_travel_version_ref_validation():
    with pytest.raises(ValueError, match="'version_ref' must be a non-empty"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", version_ref=""
        )
    with pytest.raises(ValueError, match="'branch' must be a string Iceberg name"):
        TimeTravelConfig.validate_and_normalize_params(
            time_travel_mode="at", branch=123
        )


def test_get_plan_from_line_numbers_lines_of_the_source_selectable():
    """The plan compiler regenerates a plan from its source selectable, so the plan's own lines
    carry the uuid of the selectable."""
    from snowflake.snowpark._internal.analyzer.select_statement import SelectStatement

    selectable = mock.Mock(spec=SelectStatement)
    selectable.uuid = "selectable-uuid"
    query = mock.Mock()
    query.query_line_intervals = [QueryLineInterval(0, 3, "selectable-uuid")]
    plan = mock.Mock(spec=SnowflakePlan)
    plan.uuid = "plan-uuid"
    plan.source_plan = selectable
    plan.children_plan_nodes = []
    plan.queries = [query]
    plan.df_trace_nodes = ["node"]
    owner, trace_nodes = get_plan_from_line_numbers(plan, 2)
    assert owner is plan
    assert trace_nodes is plan.df_trace_nodes

    # an interval of an unknown uuid is still not attributed to the plan
    query.query_line_intervals = [QueryLineInterval(0, 3, "unknown-uuid")]
    with pytest.raises(ValueError):
        get_plan_from_line_numbers(plan, 2)
