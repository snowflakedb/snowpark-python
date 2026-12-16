#!/usr/bin/env python3
#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import pytest

from snowflake.snowpark.exceptions import SnowparkSQLException
from snowflake.snowpark.functions import (
    col,
    connect_by_root,
    level,
    prior,
    sys_connect_by_path,
)

# name, manager
EMPLOYEES = [
    ("Alice", None),
    ("Bob", "Alice"),
    ("Carol", "Bob"),
    ("Dave", "Alice"),
    ("Erin", None),
    ("Frank", "Erin"),
]

pytestmark = [
    pytest.mark.skipif(
        "config.getoption('local_testing_mode', default=False)",
        reason="CONNECT BY is not supported in Local Testing",
    ),
    pytest.mark.skipif(
        "config.getoption('enable_ast', default=False)",
        reason="connect_by doesn't support AST yet",
    ),
]


@pytest.fixture(scope="module")
def employees(session):
    return session.create_dataframe(EMPLOYEES, schema=["name", "manager"])


@pytest.fixture(params=[True, False], ids=["simplifier_on", "simplifier_off"])
def simplifier(request, session):
    original = session.sql_simplifier_enabled
    session.sql_simplifier_enabled = request.param
    try:
        yield request.param
    finally:
        session.sql_simplifier_enabled = original


def rows(df):
    return [tuple(r) for r in df.collect()]


def test_connect_by_level_root_and_path(employees, simplifier):
    df = employees.connect_by(
        prior(col("name")) == col("manager"),
        start_with=col("manager").is_null(),
        extra_columns={
            "lvl": level(),
            "root": connect_by_root(col("name")),
            "path": sys_connect_by_path(col("name"), "/"),
        },
    ).sort("lvl", "name")
    assert df.columns == ["NAME", "MANAGER", "LVL", "ROOT", "PATH"]
    assert rows(df) == [
        ("Alice", None, 1, "Alice", "/Alice"),
        ("Erin", None, 1, "Erin", "/Erin"),
        ("Bob", "Alice", 2, "Alice", "/Alice/Bob"),
        ("Dave", "Alice", 2, "Alice", "/Alice/Dave"),
        ("Frank", "Erin", 2, "Erin", "/Erin/Frank"),
        ("Carol", "Bob", 3, "Alice", "/Alice/Bob/Carol"),
    ]


def test_connect_by_start_with_subtree(employees, simplifier):
    df = employees.connect_by(
        prior("name") == col("manager"), start_with=col("name") == "Bob"
    ).sort("name")
    assert rows(df) == [("Bob", "Alice"), ("Carol", "Bob")]


def test_connect_by_upwards(employees, simplifier):
    # PRIOR on the other side walks from a row up to its ancestors.
    df = employees.connect_by(
        col("name") == prior(col("manager")),
        start_with=col("name") == "Carol",
        extra_columns={"lvl": level()},
    ).sort("lvl")
    assert rows(df) == [("Carol", "Bob", 1), ("Bob", "Alice", 2), ("Alice", None, 3)]


def test_connect_by_without_start_with(employees, simplifier):
    df = employees.connect_by(
        prior("name") == col("manager"), extra_columns={"lvl": level()}
    ).filter(col("lvl") == 3)
    assert rows(df) == [("Carol", "Bob", 3)]


def test_connect_by_chained_transformations(employees, simplifier):
    df = (
        employees.filter(col("name") != "Dave")
        .connect_by(
            prior("name") == col("manager"),
            start_with=col("manager").is_null(),
            extra_columns={"lvl": level()},
        )
        .filter(col("lvl") > 1)
        .select("name", "lvl")
        .sort("name")
    )
    assert rows(df) == [("Bob", 2), ("Carol", 3), ("Frank", 2)]


def test_connect_by_self_join_and_union(employees, simplifier):
    tree = employees.connect_by(
        prior("name") == col("manager"), start_with=col("name") == "Erin"
    )
    assert rows(tree.union_all(tree).sort("name")) == [
        ("Erin", None),
        ("Erin", None),
        ("Frank", "Erin"),
        ("Frank", "Erin"),
    ]
    joined = tree.select("name").join(
        employees.select(col("name").alias("n2")), col("name") == col("n2")
    )
    assert joined.count() == 2


def test_connect_by_cte_optimization(session, employees):
    original = session.cte_optimization_enabled
    session.cte_optimization_enabled = True
    try:
        tree = employees.connect_by(
            prior("name") == col("manager"), start_with=col("name") == "Alice"
        )
        df = tree.union_all(tree)
        assert df.count() == 2 * 4
        assert df.sort("name").collect()[0]["NAME"] == "Alice"
    finally:
        session.cte_optimization_enabled = original


def test_connect_by_invalid_sql_raises(employees):
    with pytest.raises(SnowparkSQLException):
        employees.connect_by(col("name") == col("manager")).collect()
